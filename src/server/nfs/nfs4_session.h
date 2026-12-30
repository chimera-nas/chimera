// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/export.h"

#include "common/thread.h"
#include <stdatomic.h>
#include <stdbool.h>
#include <time.h>
#include <uthash.h>

#include "common/platform.h"
#include "nfs4_xdr.h"
#include "nfs_internal.h"
#include "evpl/evpl.h"
#include "evpl/evpl_rpc2_gss.h"

struct evpl_rpc2_conn;
struct chimera_vfs_thread;
struct nfs_client;
struct nfs_state_table;
struct nfs_request;
struct evpl_iovec;

/* RPC slot table caps (NFS4.1 SEQUENCE replay cache).  These are *server*
 * ceilings on what a client can negotiate at CREATE_SESSION; the negotiated
 * value is min(client_request, server_cap). */
#define NFS4_MAX_REPLY_CACHE_SLOTS    64u
#define NFS4_MAX_CACHED_RESPONSE_SIZE (64u * 1024u)
#define NFS4_MAX_REPLY_CACHE_BYTES    (4u * 1024u * 1024u)

/* Fore-channel ceilings CREATE_SESSION applies to ca_maxrequestsize,
 * ca_maxresponsesize and ca_maxoperations.  Size: the largest RPC message
 * dispatch accepts (the evpl rpc2 message size set in the daemon: transfer
 * size plus RPC overhead).  Operations: dispatch decodes an unbounded
 * argarray, so this is a server-chosen bound, enforced by SEQUENCE on the
 * session's COMPOUNDs (a COMPOUND without SEQUENCE, such as EXCHANGE_ID or
 * CREATE_SESSION, is not bounded by it). */
#define NFS4_MAX_FORE_MESSAGE_SIZE    ((uint32_t) (CHIMERA_NFS_MAX_XFER + CHIMERA_NFS_RPC_OVERHEAD))
#define NFS4_MAX_OPS_PER_COMPOUND     64u

enum nfs4_slot_state {
    NFS4_SLOT_UNUSED      = 0,
    NFS4_SLOT_IN_PROGRESS = 1,
    NFS4_SLOT_CACHED      = 2, /* completed; cachethis=true; bytes held */
    NFS4_SLOT_COMPLETED   = 3, /* completed; cachethis=false; no bytes */
    NFS4_SLOT_RESYNC      = 4, /* restored; seqid unknown until the client's
                                * first request */
    NFS4_SLOT_RESYNCING   = 5, /* the resync in flight, between the claim of
                                * a RESYNC slot and its COMPLETED store,
                                * while the principal is recorded; every
                                * reader treats it as in progress */
};

/* Set on req->replay_action by the SEQUENCE handler so the compound
 * dispatcher knows whether to execute the compound normally or to
 * short-circuit and replay a cached reply. */
#define NFS4_REPLAY_ACTION_NONE       0
#define NFS4_REPLAY_ACTION_NEW        1
#define NFS4_REPLAY_ACTION_FROM_CACHE 2

/*
 * Per-slot state lives in a single atomic word so the SEQUENCE hot path needs
 * no per-session lock: bits [2:0] hold enum nfs4_slot_state, bits [34:3] hold
 * the 32-bit seqid (the in-flight seqid while IN_PROGRESS or RESYNCING,
 * otherwise the last completed seqid).  calloc() zero-init == (seqid 0,
 * NFS4_SLOT_UNUSED).  A restored session's slots start as (seqid 0,
 * NFS4_SLOT_RESYNC) and leave it only through the CAS in
 * nfs4_replay_slot_acquire (to RESYNCING, then COMPLETED; not before the
 * reply scan has finished, see NFS4_SESSION_HYDRATING) or
 * the one in nfs4_drc_repopulate_slot (to IN_PROGRESS, then CACHED, or
 * COMPLETED when the record's bytes cannot be kept; while the scan runs, a
 * newer record takes over a slot the scan filled the same way).
 *
 * Distinct slots are independent (RFC 5661: a client has at most one
 * outstanding request per slot id), so concurrent SEQUENCEs touch different
 * words and never contend.  A same-slot race has two sources: a retransmit
 * arriving on another connection/thread, arbitrated by the CAS in
 * nfs4_replay_slot_acquire, and the hydrate's reply scan filling a restored
 * slot, arbitrated by the CAS in nfs4_drc_repopulate_slot.  The (rare)
 * cachethis capture path writes cached_buf/cached_len on the owning thread,
 * published via the release store in nfs4_replay_slot_finalize;
 * nfs4_drc_repopulate_slot also writes them, on the scan's thread under its
 * own IN_PROGRESS claim, published by its CACHED store.  A retransmit that
 * replays those bytes first claims the slot CACHED -> IN_PROGRESS with the
 * acquire CAS (restored by nfs4_replay_slot_replay_done after the send):
 * holding IN_PROGRESS excludes a concurrent advance (seqid+1) from freeing
 * cached_buf mid-replay, so the buffer is only ever read or freed by the
 * single thread that owns the slot.
 */
struct nfs4_replay_slot {
    _Atomic uint64_t state_word;       /* (seqid << NFS4_SLOT_SEQID_SHIFT) | state */
    uint32_t         cached_len;       /* bytes in cached_buf (CACHED only) */
    void            *cached_buf;       /* RPC reply (header+body); malloc'd */
    /* The KV store holds a reply record for the current seqid; it outlives a
     * demotion to COMPLETED and is retired when the slot advances. */
    bool             persisted;
    /* A held reply's record write is outstanding (nfs4_replay_hold_reply): the
     * slot is CACHED, but the reply has not been sent and is not durable yet,
     * so a retransmit of this seqid is answered NFS4ERR_DELAY and not replayed
     * from memory.  Set before the CACHED publish, cleared with release (after
     * `persisted` is settled) once the reply is sent. */
    _Atomic bool     persist_pending;
    /* Who sent the request this slot holds.  RFC 8881 Section 2.10.6.1.3.1: a
     * retry "that uses a different principal in the RPC request's credential
     * field that translates to a different user" is a false retry, and "if the
     * replier determines the users are different between the original request
     * and a retry, then the replier MUST return NFS4ERR_SEQ_FALSE_RETRY".
     * Without it, one user's reply answers another's request.  Written by the
     * thread that owns the slot, under the same IN_PROGRESS exclusion as
     * cached_buf (on the resync path, under RESYNCING instead). */
    uint64_t         principal;
    /* Diagnostics for a wedged compound: when the slot entered IN_PROGRESS
     * and when a stuck-slot report was last logged for it.  Written only by
     * the CAS winner / the retry path observing it, both monotonic-seconds;
     * plain (non-atomic) is fine for a rate-limited log. */
    time_t           in_progress_since;
    time_t           last_stuck_report;
};

#define NFS4_SLOT_STATE_MASK  0x7u
#define NFS4_SLOT_SEQID_SHIFT 3

/* Coarse monotonic seconds for the slot-stuck diagnostics; off every hot
 * comparison except the IN_PROGRESS transitions and the already-failing
 * retry path. */
static inline time_t
nfs4_slot_now(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
    return ts.tv_sec;
} /* nfs4_slot_now */

static inline uint64_t
nfs4_slot_word(
    uint32_t             seqid,
    enum nfs4_slot_state state)
{
    return ((uint64_t) seqid << NFS4_SLOT_SEQID_SHIFT) | (uint64_t) state;
} /* nfs4_slot_word */

static inline enum nfs4_slot_state
nfs4_slot_state(struct nfs4_replay_slot *slot)
{
    return (enum nfs4_slot_state) (atomic_load_explicit(&slot->state_word,
                                                        memory_order_acquire) &
                                   NFS4_SLOT_STATE_MASK);
} /* nfs4_slot_state */

static inline uint32_t
nfs4_slot_seqid(struct nfs4_replay_slot *slot)
{
    return (uint32_t) (atomic_load_explicit(&slot->state_word,
                                            memory_order_acquire) >>
                       NFS4_SLOT_SEQID_SHIFT);
} /* nfs4_slot_seqid */

/* Magic stored in nfs4_session.magic so that a connection's private_data
 * (which may hold either an nlm_client* or an nfs4_session*) can be safely
 * type-checked in the disconnect handler.  Must match the layout of
 * nlm_client (uint32_t magic at offset 0). */
#define NFS4_SESSION_MAGIC 0x4E465353U /* "NFSS" */

/* Identity of the RPC principal that established a client record, captured at
 * EXCHANGE_ID time.  Used for the RFC 8881 §18.35.4 record-matching cases,
 * which distinguish callers by principal as well as by boot verifier. */
struct nfs4_client_principal {
    uint32_t    flavor;
    uint32_t    uid;
    uint32_t    gid;
    const char *machinename;
    uint32_t    machinename_len;
    const char *acceptor;   /* RPCSEC_GSS acceptor; NULL or "" for none */
};

/* SP4_MACH_CRED enforcement: 1 if `p` may operate on client `c` (no protection,
 * or the bound machine principal matches); 0 -> reject with NFS4ERR_WRONG_CRED. */
struct nfs4_client;
SYMBOL_EXPORT int
nfs4_client_mach_cred_ok(
    const struct nfs4_client           *c,
    const struct nfs4_client_principal *p);

/* The key a client owner is stored under: the owner itself when there is no
 * acceptor, else owner || acceptor || be16(len) || 0xA5 0xC3, so two clients
 * that send the same owner to two server principals get two records.  `out`
 * holds NFS4_OPAQUE_LIMIT bytes.  Returns 0, or -1 when the result would not
 * fit: under an acceptor, an owner longer than NFS4_OPAQUE_LIMIT - (acceptor
 * length + 4) bytes, and without one, an owner that reads as such a key.
 * SETCLIENTID and EXCHANGE_ID refuse both with NFS4ERR_INVAL. */
int
nfs4_client_owner_scope(
    uint8_t    *out,
    uint32_t   *out_len,
    const void *owner,
    uint32_t    owner_len,
    const char *acceptor);

/* 1 if a request under `acceptor` may manage client `c`: c is NULL, c has no
 * acceptor, or the acceptors are equal (nfs_acceptor_may_manage). */
SYMBOL_EXPORT int
nfs4_client_acceptor_ok(
    const struct nfs4_client *c,
    const char               *acceptor);

/* The answer of nfs4_clientid_acceptor_check. */
enum nfs4_acceptor_check {
    NFS4_ACCEPTOR_OK,
    NFS4_ACCEPTOR_WRONG,
    NFS4_ACCEPTOR_NO_CLIENT,
};

struct nfs4_client {
    uint64_t              nfs4_client_id;
    uint32_t              nfs4_client_owner_len;
    uint32_t              nfs4_client_refcnt;
    uint32_t              nfs4_client_proto;
    uint64_t              nfs4_client_verifier;
    struct UT_hash_handle nfs4_client_hh_by_owner;
    struct UT_hash_handle nfs4_client_hh_by_id;
    uint8_t               nfs4_client_owner[NFS4_OPAQUE_LIMIT];
    char                  nfs4_client_domain[NFS4_OPAQUE_LIMIT];
    char                  nfs4_client_name[NFS4_OPAQUE_LIMIT];
    /* RFC 8881 §18.35: a record is "unconfirmed" until the client proves
     * possession of the clientid via a successful CREATE_SESSION; only then
     * is it "confirmed". */
    uint8_t               nfs4_client_confirmed;
    /* Whether this record currently occupies the by-owner hash slot.  A
     * superseding (reboot) registration lives in the by-id table only until
     * it is confirmed; removal paths must not HASH_DELETE a record from a
     * table it was never added to (uthash corruption). */
    uint8_t               nfs4_client_in_owner_table;
    /* Principal that created the record (see nfs4_client_principal).  Under
     * SP4_MACH_CRED this is the bound "machine credential": state-management
     * operations must be issued with this same (RPCSEC_GSS) principal. */
    uint32_t              nfs4_client_princ_flavor;
    uint32_t              nfs4_client_princ_uid;
    uint32_t              nfs4_client_princ_gid;
    uint32_t              nfs4_client_princ_mach_len;
    char                  nfs4_client_princ_mach[NFS4_OPAQUE_LIMIT];
    /* The RPCSEC_GSS acceptor the record was created under ("" for none).
     * Part of the record's identity: it scopes the owner (see
     * nfs4_client_owner_scope) and is compared by nfs4_principal_matches. */
    char                  nfs4_client_acceptor[EVPL_RPC2_GSS_PRINCIPAL_MAX];
    /* Negotiated state-protection mode (RFC 8881 §2.10.8.3): SP4_NONE (0,
     * default), SP4_MACH_CRED, or SP4_SSV.  When SP4_MACH_CRED, the enforced
     * state-management ops require the bound principal above. */
    uint32_t              nfs4_client_sp_how;
    /* Client-reboot (RFC 8881 §18.35.4 case 5): when a confirmed record is
     * replaced by a new EXCHANGE_ID from the same principal with a new boot
     * verifier, the new (unconfirmed) record records the old clientid here.
     * The old record stays live until this new one is confirmed at
     * CREATE_SESSION, at which point the old record and its sessions are torn
     * down.  0 means "supersedes nothing". */
    uint64_t              nfs4_client_supersedes_id;
    /* CREATE_SESSION sequencing + single-entry reply cache (RFC 8881
     * §18.36.4).  cs_seqid is the last csa_sequence processed, initialised to
     * eir_sequenceid - 1 (= 0).  When cs_have_reply is set, the cached fields
     * below reproduce the reply for a retransmit of cs_seqid. */
    uint32_t              nfs4_client_cs_seqid;
    uint8_t               nfs4_client_cs_have_reply;
    nfsstat4              nfs4_client_cs_reply_status;
    uint8_t               nfs4_client_cs_reply_sessionid[NFS4_SESSIONID_SIZE];
    uint32_t              nfs4_client_cs_reply_sequence;
    uint32_t              nfs4_client_cs_reply_flags;
    /* Negotiated channel attrs.  Stored with ca_rdma_ird cleared (the pointer
     * would otherwise dangle once the session is freed); the RDMA ird is not
     * preserved across a CREATE_SESSION retransmit, which no client relies on. */
    struct channel_attrs4 nfs4_client_cs_reply_fore;
    struct channel_attrs4 nfs4_client_cs_reply_back;
    /* Set once the client has issued RECLAIM_COMPLETE; a second one is
     * NFS4ERR_COMPLETE_ALREADY (RFC 8881 §18.51.4). */
    uint8_t               nfs4_client_reclaim_complete;
    /* A client that failed over from a dead peer and is asked to reclaim (see
     * nfs4_client_mark_failover) has reclaim_complete cleared so its
     * CLAIM_PREVIOUS is accepted.  This records whether it had already sent
     * RECLAIM_COMPLETE before the failover (persisted evidence on its session
     * record), so its non-reclaim OPENs are not held back waiting for a second
     * one it may never send. */
    uint8_t               nfs4_client_recovered;
    /* Set by the first nfs4_client_mark_failover: each of the client's
     * sessions is rebuilt, and may decide on the failover, separately. */
    uint8_t               nfs4_client_failover_marked;
    /* NFSv4.0 SETCLIENTID/SETCLIENTID_CONFIRM handshake (RFC 7530 §16.33/16.34).
     * When a SETCLIENTID leaves a confirm pending on this record, the 8-byte
     * verifier the client must echo back is stored here and scid_confirm_valid
     * is set.  For a *confirmed* record, scid_pending_id names a separate
     * superseding unconfirmed record (a reboot with a new verifier created a
     * new clientid); 0 = none. */
    uint8_t               nfs4_client_scid_confirm[NFS4_VERIFIER_SIZE];
    uint8_t               nfs4_client_scid_confirm_valid;
    uint64_t              nfs4_client_scid_pending_id;
    /* Callback path (cb_client4) carried by a SETCLIENTID that has not been
     * confirmed yet.  RFC 7530 §16.33.5: the update "is only confirmed if
     * followed up by a SETCLIENTID_CONFIRM", so it is staged here instead of
     * being applied to the live unified record -- a stray or never-confirmed
     * SETCLIENTID must not disturb a confirmed client's working back-channel.
     * Committed and cleared by nfs4_client_commit_cb_path.  The two buffers
     * are sized to match nfs4_cb_path's cb_netid/cb_addr. */
    uint8_t               nfs4_client_scid_cb_valid;
    uint32_t              nfs4_client_scid_cb_program;
    uint32_t              nfs4_client_scid_cb_ident;
    uint32_t              nfs4_client_scid_cb_netid_len;
    uint32_t              nfs4_client_scid_cb_addr_len;
    char                  nfs4_client_scid_cb_netid[8];
    char                  nfs4_client_scid_cb_addr[64];
    /* Nonzero once the record's lease was cancelled and it was fenced (see
     * nfs4_client_fence_locked): monotonic ns the tombstone's hold started.
     * A fenced record is out of the by-owner table for good. */
    uint64_t              nfs4_client_fenced_ns;
    /* Unified state hierarchy.  Created when this nfs4_client is first
     * registered; freed when the nfs4_client is unregistered or the table
     * is torn down.  See nfs4_state.h. */
    struct nfs_client    *unified;
};

/* Outcome of the EXCHANGE_ID record-matching state machine.  The handler acts
 * on `status`; on NFS4_OK it returns `clientid`/`confirmed` to the client.
 * `destroy_unified`, if non-NULL, is a superseded client's state hierarchy the
 * caller must tear down with nfs_client_destroy AFTER dropping the table lock
 * (nfs4_client_exchange_id only unhashes/frees the bookkeeping struct). */
struct nfs4_exchange_id_result {
    nfsstat4           status;
    uint64_t           clientid;
    uint32_t           confirmed;
    /* eir_sequenceid: the csa_sequence the client must send next. */
    uint32_t           sequenceid;
    struct nfs_client *destroy_unified;
    /* A second hierarchy to tear down: replacing a principal-mismatched
     * confirmed record also destroys its in-flight superseding record. */
    struct nfs_client *destroy_unified2;
    /* Set (with status NFS4ERR_DELAY) when the RFC case needs a fresh client
     * ID but the caller supplied none.  Nothing was changed in that case. */
    bool               need_id;
};

/* Session lifecycle.  HYDRATING: rebuilt from the KV store, reply scan not yet
 * finished.  ACTIVE: serving requests.  RETIRING: unhashed from the table,
 * no new work.  RECLAIMABLE: retired and nothing admitted.  Freed is the last
 * nfs4_session_put.  Legal edges: HYDRATING->ACTIVE, HYDRATING->RETIRING,
 * ACTIVE->RETIRING, RETIRING->RECLAIMABLE.  Values are ordered so that
 * "state >= NFS4_SESSION_RETIRING" means the session is on its way out. */
enum nfs4_session_state {
    NFS4_SESSION_HYDRATING   = 0,
    NFS4_SESSION_ACTIVE      = 1,
    NFS4_SESSION_RETIRING    = 2,
    NFS4_SESSION_RECLAIMABLE = 3,
};

/* The number of states: sizes every per-state array. */
#define NFS4_SESSION_NSTATES 4

_Static_assert(NFS4_SESSION_NSTATES == NFS4_SESSION_RECLAIMABLE + 1,
               "NFS4_SESSION_NSTATES must follow the last session state");

/* Name of a session state ("HYDRATING", ...), and its by-state gauge label
 * ("hydrating", ...), both from one table.  A value outside the enum reads
 * "UNKNOWN" / "unknown". */
const char * nfs4_session_state_name(
    uint32_t state);

const char * nfs4_session_state_label(
    uint32_t state);

/*
 * Every holder of a session reference belongs to exactly one of these classes,
 * named at the get and at the put (nfs4_session_get_for/nfs4_session_put_for).
 * The invariant is
 *
 *     refcount == (in table ? 1 : 0) + (conn bound ? 1 : 0) + request refs
 *
 * and the server has four more holders than those three, so the classes are:
 *
 *   TABLE         the client table's ref, from create until the reclaim cleanup
 *                 (or shutdown) drops it.
 *   ASSOC         the ref one connection-session association holds
 *                 (struct nfs4_assoc) while it is on the session's list, taken
 *                 when it is created and dropped when its connection's thread
 *                 frees it.
 *   ASSOC_QUEUE   the same association's ref once retirement has detached it
 *                 and queued its removal to its connection's thread (the
 *                 detach moves it from ASSOC under the session's lock), so the
 *                 session outlives the queued removal.  Exactly one of ASSOC or
 *                 ASSOC_QUEUE per association.
 *   REQ_SESSION   req->session.
 *   REQ_REPLAY    req->replay_session (the slot's session).
 *   REQ_ADMITTED  req->admitted_session (held across the admission).
 *   CALLER        the +1 a function holds in a local variable: returned by
 *                 nfs4_create_session, nfs4_session_lookup and
 *                 nfs4_session_find_by_clientid, dropped by that function.
 *   CB_CHAN       nfs4_cb_client.session, the 4.1 backchannel's ref.
 *   RC_CTX        the RECLAIM_COMPLETE persist context (nfs4_drc_rc_ctx).
 *   REPLY_HOLD    a persistent-session reply hold whose deadline sent the
 *                 reply while the record write was outstanding: kept until
 *                 the write completes so it can delete a record that landed
 *                 after the client advanced (nfs4_hold_write_done).
 *
 * There is no unclassified get or put: the plain functions are gone, so a new
 * holder does not compile until it names its class, and in a debug build
 * (NDEBUG unset) a put of a class that holds no ref aborts and the checks in
 * nfs4_session_refs_check compare refcount with the sum of the classes.
 * Release builds drop the class: the typed calls are the old get and put.
 */
enum nfs4_session_ref_kind {
    NFS4_REF_TABLE,
    NFS4_REF_ASSOC,
    NFS4_REF_ASSOC_QUEUE,
    NFS4_REF_REQ_SESSION,
    NFS4_REF_REQ_REPLAY,
    NFS4_REF_REQ_ADMITTED,
    NFS4_REF_CALLER,
    NFS4_REF_CB_CHAN,
    NFS4_REF_RC_CTX,
    NFS4_REF_REPLY_HOLD,
    NFS4_REF_NKINDS
};

/*
 * Connection-session associations (RFC 8881 section 2.10.3.1).
 *
 * One struct nfs4_assoc exists per (connection, session) pair.  It is linked
 * into two lists:
 *
 *   the connection's list (struct nfs4_conn_assocs): touched only by the
 *   thread that owns the connection, no lock; every change calls
 *   nfs4_session_assert_conn_thread.
 *   the session's list (nfs4_session_assocs): protected by
 *   nfs4_session_assoc_lock, held only to link, unlink or walk; nothing blocks
 *   under it.
 *
 * Ownership: the object belongs to its connection's list.  Only the owning
 * connection's thread frees it, and only after it is off the session's list.
 * The session's list holds an intrusive link, not ownership.  The association
 * holds exactly one NFS4_REF_ASSOC reference on the session.
 *
 * queued: session retirement unlinked the association from the session's list
 * and left its removal to the connection's thread.  Read and written under the
 * session's lock.  An association is on the session's list exactly when it is
 * not queued.
 *
 * The queued removal (nfs4_session_assoc_detach_all) is the association itself,
 * linked on its owner thread's cb_assoc_queue: it is allocated with the
 * association, so queueing it under the session's lock cannot fail, block or
 * be done twice (only an association still on the session's list is queued,
 * and queueing takes it off).  It is safe against the connection and the
 * session going away because:
 *
 *   - it is on the owner's queue only while it is on its connection's list
 *     (rq_linked implies conn_next/conn_prev membership), and the connection's
 *     disconnect walk, which runs on the owner thread before libevpl frees the
 *     connection, takes it off the queue (under cb_recall_lock) before it frees
 *     it.  The only other taker is the owner's drain, on the same thread, which
 *     pops one entry at a time under the same lock.  So whichever runs first
 *     removes it and the other cannot see it: a queued removal never outlives
 *     its connection's list, and it reaches the connection only through `ca`
 *     and never dereferences `conn`;
 *   - the owner thread outlives every connection it owns (its connections are
 *     disconnected before nfs4_cb_thread_destroy), and the producer finds it
 *     through the association while holding the session's lock, under which
 *     the association is still on the session's list and so its connection's
 *     walk has not passed it;
 *   - while queued it holds NFS4_REF_ASSOC_QUEUE, so the session, and the
 *     `session` pointer the removal frees against, outlive it.
 */
enum nfs4_assoc_dir {
    NFS4_ASSOC_DIR_INVALID = 0, /* never stored; failure value of the mapping */
    NFS4_ASSOC_FORE        = 1,
    NFS4_ASSOC_BACK        = 2,
    NFS4_ASSOC_BOTH        = 3 /* FORE | BACK */
};

struct nfs4_assoc {
    struct evpl_rpc2_conn            *conn;       /* owner thread only */
    struct nfs4_conn_assocs          *ca;         /* the connection's registry, owner thread only */
    /* The thread that owns conn, set at creation and never changed: read by
     * other threads only under the session lock while on the session's list. */
    struct chimera_server_nfs_thread *owner;
    struct nfs4_session              *session;    /* holds one NFS4_REF_ASSOC (or _QUEUE) reference */
    uint8_t                           dir;        /* enum nfs4_assoc_dir; session lock readers on other threads hold the session lock */
    bool                              queued;     /* session lock */
    bool                              rq_linked;  /* on owner->cb_assoc_queue; owner's cb_recall_lock */
    uint64_t                          back_stamp; /* session lock; per-session monotonic, 0 for FORE */
    struct nfs4_assoc                *conn_next, *conn_prev;
    struct nfs4_assoc                *sess_next, *sess_prev;
    struct nfs4_assoc                *rq_next, *rq_prev; /* owner's cb_recall_lock */
};

/* What a connection's private_data points at.  magic MUST be the first member:
 * private_data is shared with NLM and the 4.0 callback client, told apart by
 * the first four bytes (see NFS4_SESSION_MAGIC). */
struct nfs4_conn_assocs {
    uint32_t           magic; /* NFS4_SESSION_MAGIC */
    bool               closing; /* disconnect walk begun; owner thread only */
    /* Length of the list, owner thread only; the unit tests check it. */
    uint32_t           count;
    /* The associations of this connection that are not retired: what the
     * state dump reports as the connection's session count.  Atomic because
     * the dump reads it from any thread, under a session's lock, through an
     * association on that session's list (the connection's registry outlives
     * every association on a session list).  Moved by the owner thread, and
     * by retirement under the session lock when it queues the removal: the
     * queued association stays in `count` until the owner drains it, but no
     * longer counts here.  Raised under the session lock, before the
     * association is linked there, so a reader never finds it uncounted. */
    _Atomic uint32_t   live;
    struct nfs4_assoc *head;
    /* The association most recently bound through nfs4_conn_bind, which a
     * compound that names no session starts out on (see nfs4_proc_compound.c).
     * Not a reference: the association holds the session reference, and
     * nfs4_assoc_conn_free clears this when it frees that association.  It
     * answers nothing about association: every check uses nfs4_assoc_find. */
    struct nfs4_assoc *cur;
};

struct nfs4_session {
    /* magic MUST be the first member -- see NFS4_SESSION_MAGIC comment. */
    uint32_t                  magic;
    /* Cached pointer to the owning client's unified state hierarchy, set at
     * session creation.  The session holds a reference on it (nfs_client_get),
     * dropped when the session is freed, so it stays readable after the
     * client's record is retired or superseded; by then the client reads as
     * cancelled (nfs_client_destroy marks it expired). */
    struct nfs_client        *client_unified;
    _Atomic uint32_t          refcount;
#ifndef NDEBUG
    /* Debug-only exact reference accounting, see nfs4_session_ref_kind.
     * refs_lock serializes every get/put (refcount and the class counter move
     * together) with nfs4_session_refs_check, so the check sees them equal. */
    _Atomic uint32_t          refs_lock;
    int32_t                   refs_by_kind[NFS4_REF_NKINDS];
#endif /* ifndef NDEBUG */
    /* enum nfs4_session_state; changed only inside nfs4_session.c.  A session
     * rebuilt from the KV store (a restore_sessionid passed to
     * nfs4_create_session) is HYDRATING until the hydrate's reply scan has
     * finished (nfs4_session_hydrate_done).  While it is, a request on a
     * RESYNC slot is answered NFS4ERR_DELAY: the scan may still install that
     * slot's reply record. */
    _Atomic uint32_t          state;
    /* Compounds admitted on this session and not yet finished. */
    _Atomic uint32_t          admitted;
    uint8_t                   nfs4_session_id[NFS4_SESSIONID_SIZE];
    uint64_t                  nfs4_session_clientid;
    uint32_t                  nfs4_session_implicit;
    struct channel_attrs4     nfs4_session_fore_attrs;
    struct channel_attrs4     nfs4_session_back_attrs;
    uint32_t                  nfs4_session_fore_attrs_rdma_ird;
    uint32_t                  nfs4_session_back_attrs_rdma_ird;
    /* NFS4.1 SEQUENCE replay cache (per-session slot table).  Distinct
     * mechanism from the 4.0 per-owner replay in nfs_open_owner.replay /
     * nfs_lock_owner.replay -- the two coexist by minor version.  Implicit
     * sessions (4.0 SETCLIENTID path) leave replay_max_slots = 0. */
    uint32_t                  replay_max_slots;
    uint32_t                  replay_maxresp_cached;
    _Atomic size_t            replay_bytes_in_use;
    struct nfs4_replay_slot  *replay_slots;
    /* NFSv4.1 backchannel for delegation recalls (RFC 8881 §2.10.3.1).
     * cb_program and the cb_sec_* callback security (csa_sec_parms) belong to
     * the session: CREATE_SESSION records them whether or not it asks for a
     * backchannel, and BACKCHANNEL_CTL replaces them, so a backchannel bound
     * later (BIND_CONN_TO_SESSION) carries them.  The back channel itself is
     * the session's most recently bound BACK or BOTH association
     * (nfs4_session_assoc_select_back). */
    uint32_t                  nfs4_session_cb_program;
    uint32_t                  nfs4_session_cb_sec_flavor;
    uint32_t                  nfs4_session_cb_sec_uid;
    uint32_t                  nfs4_session_cb_sec_gid;
    /* Next CB_SEQUENCE slot-0 sequence id, scoped to this session and kept
     * across callback-channel rebuilds / connection rebinds. */
    _Atomic uint32_t          nfs4_session_cb_seq;
    /* Associations with connections (struct nfs4_assoc), under the lock:
     * the session's list, and the counter that orders back channels by when
     * they were bound (back_stamp). */
    evpl_mutex_t              nfs4_session_assoc_lock;
    struct nfs4_assoc        *nfs4_session_assocs;
    uint64_t                  nfs4_session_back_seq;
    /* BACK or BOTH associations in the list, and whether the session has ever
     * had one.  Written only under the lock, with the list; read without it
     * on every SEQUENCE, which would otherwise take the lock per request on
     * each of the client's connections. */
    _Atomic uint32_t          nfs4_session_back_count;
    _Atomic bool              nfs4_session_back_ever;
    /* CREATE_SESSION4_FLAG_PERSIST was advertised for this session
     * (server.protocols.nfs.versions.4.drc on AND client requested it): the
     * per-slot reply cache is written through to the KV store so retransmits
     * replay across a restart. */
    bool                      nfs4_session_persist;
    struct UT_hash_handle     nfs4_session_hh;
    /* Link on nfs4_ct_reclaim (table lock). */
    struct nfs4_session      *nfs4_session_reclaim_next;
    /* The table this session was hashed into; NULL until then.  Read by the
     * state-count bookkeeping (nfs4_session_state_moved) and by the last
     * unadmit of a retiring session. */
    struct nfs4_client_table *nfs4_session_table;
    /* Links on nfs4_ct_retiring (table lock) while RETIRING with work still
     * admitted: the only way to find such a session, which is no longer
     * hashed.  nfs4_session_retiring_listed is true while linked. */
    struct nfs4_session      *nfs4_session_retiring_prev;
    struct nfs4_session      *nfs4_session_retiring_next;
    bool                      nfs4_session_retiring_listed;
    /* When it joined that list (nfs_lease_now_ns), and whether the lease sweep
     * has already reported it as stuck. */
    uint64_t                  nfs4_session_retiring_since_ns;
    bool                      nfs4_session_retiring_warned;
};

/* A sessionid by value, for lists of them. */
struct nfs4_sessionid {
    uint8_t id[NFS4_SESSIONID_SIZE];
};

struct nfs4_pending_exchange;

struct nfs4_client_table {
    struct nfs4_client           *nfs4_ct_clients_by_owner;
    struct nfs4_client           *nfs4_ct_clients_by_id;
    struct nfs4_session          *nfs4_ct_sessions;
    /* In-flight registrations waiting for the client ID allocator, keyed by
     * the exact opaque owner bytes (never the XID or the verifier).  See
     * nfs4_client_reg_begin. */
    struct nfs4_pending_exchange *nfs4_ct_pending;
    uint64_t                      nfs4_ct_pending_token;
    /* High 32 bits of every setclientid_confirm verifier, derived from the
     * boot epoch so a confirm retransmitted from before a restart never
     * matches a record of the new boot. */
    uint32_t                      nfs4_ct_confirm_boot;
    /* Low 32 bits of the next setclientid_confirm verifier; starts at a
     * random value every boot. */
    uint64_t                      nfs4_ct_next_confirm;
    /* Sessions that retired with nothing admitted (RETIRING -> RECLAIMABLE
     * under the lock) and still owe their cleanup, which cannot run under the
     * lock and needs a thread.  Linked through nfs4_session_reclaim_next; each
     * entry carries the table's reference.  The lease sweep and
     * DESTROY_SESSION drain it outside the lock
     * (nfs4_client_take_reclaimable_locked, nfs4_session_reclaim_run). */
    struct nfs4_session          *nfs4_ct_reclaim;
    /* Sessions RETIRING with compounds still admitted (table lock), so the
     * state report can see them. */
    struct nfs4_session          *nfs4_ct_retiring;
    /* Sessions by lifecycle state, indexed by enum nfs4_session_state, kept
     * at every transition.  Atomic: transitions run on any thread.  The lease
     * sweep copies them to the metrics gauges, which only it writes. */
    _Atomic int64_t               nfs4_ct_state_count[NFS4_SESSION_NSTATES];
    evpl_mutex_t                  nfs4_ct_lock;
};

/* Client IDs are minted only by the client ID allocator
 * (clientid_allocator.h) and are opaque everywhere else: registration,
 * hydration, failover, recovery, reply caches and request handling treat the
 * full 64-bit value as a key and never read its bits (clientid_format.h).
 *
 * setclientid_confirm verifiers stay in this layer: (client ID, confirm) is
 * unique because client IDs are, and a confirm value never repeats for one
 * client ID within a run. */
#define NFS4_CONFIRM_SEQ_MASK 0xFFFFFFFFULL

void
nfs4_client_table_init(
    struct nfs4_client_table *table);

/* Fold this boot's epoch (nfs_recovery.current_boot_id) into every
 * setclientid_confirm verifier minted from here on.  Called once the
 * recovery load has settled the epoch and before any listener is bound;
 * nfs4_client_table_init stamps a provisional one from the clock. */
void
nfs4_client_table_set_boot(
    struct nfs4_client_table *table,
    uint64_t                  boot_id);

void
nfs4_client_table_free(
    struct nfs4_client_table *table);

/* Walk all clients in the table and tear down each one's `unified` state
 * hierarchy via nfs_client_destroy.  Must be called while the VFS thread is
 * still live (handles get released through it).  After this returns, every
 * client->unified pointer is NULL and the state slot table is empty. */
void
nfs4_client_table_destroy_unified(
    struct nfs4_client_table  *table,
    struct nfs_state_table    *state_table,
    struct chimera_vfs_thread *vfs_thread);

/* True when a record other than `skip` still holds a live (not expired) unified
 * client with this claim session id: a superseded or reconnected record has
 * the same owner and verifier, and so the same id. */
bool
nfs4_client_table_claim_session_live(
    struct nfs4_client_table *table,
    uint64_t                  session_id,
    const struct nfs_client  *skip);

/* The hook the server installs on its state table: end `client`'s claim
 * session in the VFS backend unless another live record uses it.  `ctx` is the
 * struct nfs4_client_table. */
void
nfs4_claim_session_end(
    void                      *ctx,
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_client         *client);

/* Register (or find) a confirmed-style record for `owner` under the supplied
 * client ID.  Test helper; protocol registration goes through
 * nfs4_client_reg_begin. */
uint64_t
nfs4_client_register(
    struct nfs4_client_table *table,
    uint64_t                  clientid,
    const void               *owner,
    int                       owner_len,
    uint64_t                  verifier,
    uint32_t                  proto,
    const char               *nii_domain,
    const char               *nii_name);

/* Outcome of the NFSv4.0 SETCLIENTID record-matching state machine
 * (RFC 7530 §16.33.5).  On NFS4_OK the handler returns `clientid` and the
 * `confirm` verifier the client must echo in SETCLIENTID_CONFIRM. */
struct nfs4_setclientid_result {
    nfsstat4           status;
    uint64_t           clientid;
    uint8_t            confirm[NFS4_VERIFIER_SIZE];
    /* A replaced unconfirmed record's state hierarchy, to be torn down with
     * nfs_client_destroy after the table lock is dropped (NULL if none). */
    struct nfs_client *destroy_unified;
    /* See nfs4_exchange_id_result.need_id. */
    bool               need_id;
};

/* RFC 7530 §16.33.5 SETCLIENTID record matching.  Records (or updates) an
 * unconfirmed record for the client owner and fills *out.  May return
 * NFS4ERR_CLID_INUSE when a confirmed record owned by a different principal
 * still holds open/lock state.  A new record takes `candidate` as its client
 * ID; if one is needed and `candidate` is 0, no record is created or replaced
 * and *out says need_id (status NFS4ERR_DELAY).  The one change made even
 * then is fencing a confirmed record whose lease was cancelled (RFC 7530
 * §9.6.3.2), which any later classification would do anyway. */
void
nfs4_client_setclientid(
    struct nfs4_client_table           *table,
    const void                         *owner,
    int                                 owner_len,
    uint64_t                            verifier,
    const struct nfs4_client_principal *principal,
    uint8_t                             minorversion,
    uint64_t                            candidate,
    struct nfs4_setclientid_result     *out);

/* RFC 7530 §16.34 SETCLIENTID_CONFIRM.  Confirms the (unconfirmed) record
 * named by `clientid`/`confirm`.  On a client reboot this promotes the
 * superseding record and tears the old one down, returning its unified state
 * hierarchy via *destroy_unified for teardown outside the table lock.
 * `principal` is the confirming request's principal, which §16.34.5 requires
 * to be the one that created the record.  Returns NFS4ERR_STALE_CLIENTID (no
 * such clientid, or no record awaiting this confirm verifier) or
 * NFS4ERR_CLID_INUSE (principal mismatch) on failure. */
nfsstat4
nfs4_client_setclientid_confirm(
    struct nfs4_client_table           *table,
    uint64_t                            clientid,
    const uint8_t                      *confirm,
    const struct nfs4_client_principal *principal,
    struct nfs_client                 **destroy_unified);

/* RFC 8881 §18.35.4 EXCHANGE_ID client-record matching state machine.  Runs
 * entirely under the table lock and fills *out (see nfs4_exchange_id_result).
 * `update` reflects EXCHGID4_FLAG_UPD_CONFIRMED_REC_A.  `candidate` as for
 * nfs4_client_setclientid. */
void
nfs4_client_exchange_id(
    struct nfs4_client_table           *table,
    const void                         *owner,
    int                                 owner_len,
    uint64_t                            verifier,
    const struct nfs4_client_principal *principal,
    bool                                update,
    uint8_t                             minorversion,
    uint64_t                            candidate,
    struct nfs4_exchange_id_result     *out);

/* ------------------------------------------------------------------ *
 *  Asynchronous registration (SETCLIENTID / EXCHANGE_ID)             *
 * ------------------------------------------------------------------ *
 *
 * A registration that needs a fresh client ID reserves its owner, asks the
 * allocator, and is classified again (with the new ID as candidate) when the
 * allocator answers, because the state may have changed meanwhile.  While the
 * owner is reserved:
 *   - an identical request (same kind, verifier, principal, minor version and
 *     callback arguments for v4.0 or flags and state-protection mode for
 *     v4.1) is coalesced: it waits and gets the same reply.  Without an XID
 *     it cannot be told from a retransmission, and answering both alike is
 *     what a reply cache would do;
 *   - any other request for the owner gets NFS4ERR_DELAY.
 * The reservation is removed once the registration is finalized, before any
 * reply, so Linux's second EXCHANGE_ID (sent only after the first reply)
 * finds none and gets RFC 8881 Case 4. */

#define NFS4_REG_MAX_WAITERS    4   /* coalesced requests besides the original */
#define NFS4_REG_MAX_COLLISIONS 3   /* allocated IDs already in use before giving up */

enum nfs4_reg_kind {
    NFS4_REG_SETCLIENTID,
    NFS4_REG_EXCHANGE_ID,
};

struct nfs4_reg_args {
    enum nfs4_reg_kind kind;
    const void                  *owner;
    int                          owner_len;
    uint64_t                     verifier;
    struct nfs4_client_principal principal;
    uint8_t                      minorversion;
    /* EXCHANGE_ID */
    bool                         update;
    uint32_t                     eia_flags;
    uint32_t                     spa_how;
    /* SETCLIENTID callback arguments */
    uint32_t                     cb_program;
    uint32_t                     cb_ident;
    const char                  *cb_netid;
    int                          cb_netid_len;
    const char                  *cb_addr;
    int                          cb_addr_len;
};

struct chimera_server_nfs_thread;
struct nfs_request;

struct nfs4_reg_waiter {
    struct chimera_server_nfs_thread *thread;
    struct nfs_request               *req;
    void                             *argop;
    void                             *resop;
};

struct nfs4_reg_outcome {
    struct nfs4_setclientid_result scid;
    struct nfs4_exchange_id_result eid;
};

enum nfs4_reg_begin {
    NFS4_REG_DONE,      /* *out holds the result; reply now */
    NFS4_REG_WAITING,   /* coalesced; the original's completion replies */
    NFS4_REG_ALLOCATE,  /* owner reserved; ask the allocator, then commit */
};

SYMBOL_EXPORT enum nfs4_reg_begin
nfs4_client_reg_begin(
    struct nfs4_client_table     *table,
    const struct nfs4_reg_args   *args,
    const struct nfs4_reg_waiter *self,
    struct nfs4_reg_outcome      *out,
    uint64_t                     *token);

enum nfs4_reg_commit {
    NFS4_REG_COMMITTED, /* *out holds the result; finalize, then finish */
    NFS4_REG_RETRY,     /* the ID was already in use; allocate again */
    NFS4_REG_STALE,     /* no such reservation (must not happen) */
};

/* Apply the allocator's answer to the reservation `token` for `owner`. */
SYMBOL_EXPORT enum nfs4_reg_commit
nfs4_client_reg_commit(
    struct nfs4_client_table *table,
    const void               *owner,
    int                       owner_len,
    uint64_t                  token,
    int                       alloc_status,
    uint64_t                  candidate,
    struct nfs4_reg_outcome  *out);

/* Remove the reservation and return its waiters (the original first). */
SYMBOL_EXPORT int
nfs4_client_reg_finish(
    struct nfs4_client_table *table,
    const void               *owner,
    int                       owner_len,
    uint64_t                  token,
    struct nfs4_reg_waiter   *waiters,
    int                       max_waiters);

/* Allocator status -> NFS status: transient -> NFS4ERR_DELAY, permanent ->
 * NFS4ERR_SERVERFAULT (both are valid for SETCLIENTID and EXCHANGE_ID). */
SYMBOL_EXPORT nfsstat4
nfs4_clientid_alloc_status_to_nfs(
    int status);

/* CREATE_SESSION sequencing decision (RFC 8881 §18.36.4). */
enum nfs4_cs_action {
    NFS4_CS_NEW,    /* fresh request -- caller creates the session */
    NFS4_CS_REPLAY, /* retransmit -- caller replays the cached reply */
    NFS4_CS_ERROR,  /* sequencing error -- caller returns `status` (uncached) */
};

struct nfs4_cs_classify {
    enum nfs4_cs_action   action;
    nfsstat4              status;   /* ERROR status, or REPLAY cached status */
    uint32_t              confirmed; /* record confirmed? (NEW only) */
    uint32_t              principal_ok; /* current principal matches record? (NEW only) */
    /* REPLAY cached reply fields. */
    uint8_t               sessionid[NFS4_SESSIONID_SIZE];
    uint32_t              sequence;
    uint32_t              flags;
    struct channel_attrs4 fore;
    struct channel_attrs4 back;
};

/* Classify an incoming CREATE_SESSION against the client's sequence state and
 * reply cache.  Looks up `client_id`; on NFS4_CS_NEW it also reports whether
 * the record is confirmed and whether `principal` matches the record's
 * principal so the caller can apply the RFC 8881 §18.36.4 principal rule. */
void
nfs4_client_create_session_classify(
    struct nfs4_client_table           *table,
    uint64_t                            client_id,
    uint32_t                            csa_sequence,
    const struct nfs4_client_principal *principal,
    struct nfs4_cs_classify            *out);

/* Record the reply for the just-processed CREATE_SESSION (advances cs_seqid
 * and populates the reply cache).  `status` is the op result; the resok fields
 * are ignored when status != NFS4_OK. */
void
nfs4_client_create_session_cache(
    struct nfs4_client_table    *table,
    uint64_t                     client_id,
    uint32_t                     csa_sequence,
    nfsstat4                     status,
    const uint8_t               *sessionid,
    uint32_t                     sequence,
    uint32_t                     flags,
    const struct channel_attrs4 *fore,
    const struct channel_attrs4 *back);

/* Mark a client's RECLAIM_COMPLETE.  Returns true if the client had already
 * completed reclaim (caller returns NFS4ERR_COMPLETE_ALREADY), false on the
 * first call (now recorded). */
bool
nfs4_client_mark_reclaim_complete(
    struct nfs4_client_table *table,
    uint64_t                  client_id);

bool
nfs4_client_reclaim_complete(
    struct nfs4_client_table *table,
    uint64_t                  client_id);

/* True while the client owes a RECLAIM_COMPLETE before its non-reclaim OPENs
 * are served: it has not sent one, and it is not a failed-over client known
 * to have sent one before the failover. */
bool
nfs4_client_needs_reclaim_complete(
    struct nfs4_client_table *table,
    uint64_t                  client_id);

/* A client rebuilt from its session record after its node died: clear
 * reclaim_complete so it may reclaim here, recording in `recovered` whether
 * it had completed reclaim before.  Only the first call per client does so; a
 * later one (another of its sessions) keeps what that reclaim has reached. */
void
nfs4_client_mark_failover(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    bool                      recovered);

/*
 * DESTROY_CLIENTID (RFC 8881 §18.50): returns NFS4ERR_STALE_CLIENTID if no
 * such client, NFS4ERR_CLIENTID_BUSY if it still owns sessions or any leased
 * state (opens, locks, delegations, layouts) per §18.50.3, else removes the
 * record (tearing down its unified state hierarchy) and returns NFS4_OK.
 */
nfsstat4
nfs4_client_destroy_clientid(
    struct nfs4_client_table  *table,
    struct nfs_state_table    *state_table,
    struct chimera_vfs_thread *vfs_thread,
    uint64_t                   client_id);

/* Mark a client record confirmed (first successful CREATE_SESSION).  If the
 * record supersedes an older one (client reboot), the older record and its
 * sessions are torn down and its state hierarchy is returned via
 * *destroy_unified for teardown outside the table lock.  Returns false when no
 * such client exists (caller maps to NFS4ERR_STALE_CLIENTID). */
struct nfs_open_owner;

SYMBOL_EXPORT nfsstat4
nfs4_clients_check_io_denied(
    struct nfs4_client_table *table,
    const uint8_t            *fh,
    uint16_t                  fh_len,
    uint32_t                  requested_access);

/* Asynchronous share test for an operation with no open state (a special
 * stateid): tests the file's local share claims and the backend share
 * records, then calls `resume(req, status)` on the request's thread with
 * NFS4_OK, NFS4ERR_LOCKED or NFS4ERR_DELAY.  The caller must return right
 * after calling this. */
struct nfs_request;
typedef void (*nfs4_share_test_resume_t)(
    struct nfs_request *req,
    nfsstat4            status);

SYMBOL_EXPORT void
nfs4_clients_check_io_share_test(
    struct nfs_request      *req,
    const uint8_t           *fh,
    uint16_t                 fh_len,
    uint32_t                 requested_access,
    nfs4_share_test_resume_t resume,
    void                    *resume_private);

/* True if any client holds `fh` open; keeps a removed-but-open file's
 * handle valid regardless of which connection issues the PUTFH. */
SYMBOL_EXPORT bool
nfs4_clients_have_open_state(
    struct nfs4_client_table *table,
    const uint8_t            *fh,
    uint16_t                  fh_len);
/* Recover an NFSv4 lock-owner byte-string from the (clientid, XXH3 owner
 * hash) the VFS range-lease layer records, for a LOCK/LOCKT DENIED reply.
 * Returns true and fills out_owner/out_len on a hit. */
SYMBOL_EXPORT bool
nfs4_client_lookup_lock_owner(
    struct nfs4_client_table *table,
    uint64_t                  clientid,
    uint64_t                  owner_hash,
    uint8_t                  *out_owner,
    uint32_t                  out_cap,
    uint32_t                 *out_len);

/* Fill a LOCK4denied / LOCKT4res owner from a by-value claim conflict.
 * For an NFSv4 conflict the clientid and (reconstructed) owner byte-string
 * name the holder (RFC 7530 §16.10.5 / §16.11.5); a non-NFSv4 conflict has
 * no NFSv4 lock-owner, so the owner is left empty but the clientid still
 * reflects the holder's client_key.  `dbuf` allocates the owner copy from
 * the reply buffer. */
struct chimera_vfs_claim_conflict;
struct state_owner4;
struct xdr_dbuf;
void
nfs4_fill_denied_owner(
    struct nfs4_client_table                *table,
    const struct chimera_vfs_claim_conflict *conflict,
    struct state_owner4                     *denied_owner,
    struct xdr_dbuf                         *dbuf);

bool
nfs4_client_confirm(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    struct nfs_client       **destroy_unified);

/* Has this confirmed record's lease been cancelled?  Such a client must
 * establish a new clientid (RFC 7530 §9.6.3.2), so the record is to be fenced
 * (nfs4_client_fence_locked) and no longer matches its owner at SETCLIENTID /
 * EXCHANGE_ID.  True before the fence has run; nfs4_client_fenced_ns says
 * whether it has. */
bool
nfs4_client_needs_fence(
    const struct nfs4_client *c);

/* Caller holds the table lock.  Fence a record whose lease was cancelled:
 * idempotent; see the definition for what it does. */
void
nfs4_client_fence_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c);

/* Caller holds the table lock.  Detach and return the list of sessions
 * awaiting cleanup (linked by nfs4_session_reclaim_next, NULL-terminated).
 * Run each outside the lock with nfs4_session_reclaim_run. */
struct nfs4_session *
nfs4_client_take_reclaimable_locked(
    struct nfs4_client_table *table);

/* Lease sweep (caller holds the table lock): report, once each, the sessions
 * that have been RETIRING with work still admitted for longer than
 * `limit_ns`.  Such a session pins its KV records and the table's reference
 * until that work finishes.  Returns the number reported now. */
int nfs4_session_retiring_stuck_check_locked(
    struct nfs4_client_table *table,
    uint64_t                  now_ns,
    uint64_t                  limit_ns);

/* True while a session with this id is retired but its cleanup has not run
 * (on nfs4_ct_retiring or nfs4_ct_reclaim).  Its records are still to be
 * deleted, so it must not be rebuilt from them. */
bool nfs4_session_is_draining(
    struct nfs4_client_table *table,
    const uint8_t            *sessionid);

/* The state report for one session: lifecycle state name and admitted count.
 * Finds hashed sessions and sessions RETIRING with work still admitted.
 * Returns 0 if found, -1 if not.  Takes the table lock briefly. */
int nfs4_session_report_lookup(
    struct nfs4_client_table *table,
    const uint8_t            *sessionid,
    const char              **state,
    uint32_t                 *admitted);

/* Run the cleanup of every session on a list returned by
 * nfs4_client_take_reclaimable_locked.  Consumes the table's reference of each.
 * thread may be NULL only where no server thread exists (unit tests,
 * shutdown): the KV deletion is then skipped.  The associations are detached
 * either way (at shutdown the connections are gone and there are none). */
void nfs4_session_reclaim_run(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *list);

/* Caller holds the table lock.  Retire a fenced record's tombstone and return
 * its state hierarchy for nfs_client_destroy once the lock is dropped. */
struct nfs_client *
nfs4_client_retire_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c);

/* Unregister a client and tear down its unified state hierarchy.
 *
 * `state_table` and `vfs_thread` may be NULL only when the caller has
 * already invoked nfs4_client_table_destroy_unified (e.g. at shutdown);
 * otherwise both must be valid so that any state slots / dup'd VFS
 * handles still rooted under client->unified are released. */
void
nfs4_client_unregister(
    struct nfs4_client_table  *table,
    struct nfs_state_table    *state_table,
    struct chimera_vfs_thread *vfs_thread,
    uint64_t                   client_id);

struct nfs4_session *
nfs4_create_session(
    struct nfs4_client_table    *table,
    uint64_t                     client_id,
    uint32_t                     implicit,
    uint32_t                     replay_max_slots,
    uint32_t                     replay_maxresp_cached,
    const struct channel_attrs4 *fore_attrs,
    const struct channel_attrs4 *back_attrs,
    const uint8_t               *restore_sessionid,
    bool                         persist);

/* The hydrate's reply scan for a restored session has finished (on success or
 * error): its RESYNC slots may now take the client's seqid.  Moves the
 * session HYDRATING -> ACTIVE with a seq_cst transition, so a request that
 * sees it past HYDRATING also sees every slot the scan installed. */
void
nfs4_session_hydrate_done(
    struct nfs4_session *session);

/* SEQUENCE replay slot state machine.  See plan in
 * /root/.claude/plans/lets-plan-out-the-steady-steele.md for the full
 * state diagram.  Returns NFS4_OK on success (NEW request or REPLAY hit),
 * otherwise an NFS4ERR_* code (BADSLOT / SEQ_MISORDERED / RETRY_UNCACHED_REP).
 * On NFS4_OK with *out_is_replay=true the caller must short-circuit the
 * compound and replay slot->cached_buf.
 *
 * On NFS4_OK the slot pointer and slot id are stashed on req for the
 * compound dispatcher to consume at finalize time.  cachethis is recorded
 * for the in-flight request and consulted only at finalize. */
/* A digest of the identity a request was made under, for the comparison
 * above.  Two credentials that translate to the same user may still digest
 * differently -- squashing happens later, per export -- which costs a
 * false-retry error where a replay would have done, and never the reverse. */
uint64_t nfs4_replay_principal_digest(
    const struct nfs_request *req);

nfsstat4 nfs4_replay_slot_acquire(
    struct nfs4_session *session,
    uint32_t             slotid,
    uint32_t             seqid,
    bool                 cachethis,
    struct nfs_request  *req,
    bool                *out_is_replay);

/* The size above which the reply of req will not be cached, or 0 if its reply
 * is not being captured or the session sets no limit.  The unit is the one
 * nfs4_replay_capture_reply measures: the COMPOUND4res as encoded. */
uint32_t nfs4_replay_capture_limit(
    const struct nfs_request *req);

/* Called by the compound dispatcher just before sending the reply.  In
 * Phase 1 this advances IN_PROGRESS -> COMPLETED.  Phase 2 will optionally
 * capture the encoded reply bytes and transition to CACHED. */
void nfs4_replay_slot_finalize(
    struct nfs_request *req);

/* Persistent-session reply hold: a cachethis reply on a persistent
 * session is sent only after its record is written.  The dispatcher calls
 * nfs4_replay_hold_begin before encoding; if it returns true the capture hook
 * is disarmed and the dispatcher encodes the COMPOUND4res itself and passes the
 * message to nfs4_replay_hold_reply.  That returns true when it kept the
 * request (the reply goes out later, and the request is freed, from here; the
 * caller must not touch it again) and false when the reply is the caller's to
 * send right now (an allocation failure or a cap race after the encode; see
 * the dispatcher), followed by finalize.
 *
 * nfs4_replay_hold_possible is the cheap test, with no encoding or measuring:
 * a cachethis request that owns its slot, on a persistent session that may
 * cache, on a thread that is not shutting down.  The dispatcher measures the
 * COMPOUND4res body (marshall_length_COMPOUND4res) only when it is true, so
 * replies that can never be held do not pay for the walk.
 *
 * nfs4_replay_hold_begin takes that length and answers false, before anything
 * is encoded, when the reply would not be stored: over replay_maxresp_cached or
 * over the per-session byte cap.  The dispatcher then takes the ordinary
 * generated send, which keeps the write chunk. */
bool nfs4_replay_hold_possible(
    struct nfs_request *req);

bool nfs4_replay_hold_begin(
    struct nfs_request *req,
    int                 body_length);

bool nfs4_replay_hold_reply(
    struct nfs_request *req,
    struct evpl_iovec  *msg_iov,
    int                 msg_niov,
    int                 length);

/* Server shutdown: release every held request without sending. */
void nfs4_replay_hold_thread_destroy(
    struct chimera_server_nfs_thread *thread);

/* Called by the compound dispatcher after a cached reply has been replayed for
 * a retransmit.  Releases the slot the retransmit path claimed (CACHED ->
 * IN_PROGRESS) back to CACHED, keeping its seqid and cached buffer so the
 * buffer stays pinned for the whole replay and no concurrent advance can free
 * it mid-send. */
void nfs4_replay_slot_replay_done(
    struct nfs_request *req);

/* As nfs4_replay_slot_replay_done, for a cached reply that could not be
 * re-sent: drops the bytes, releases the slot as COMPLETED, and shapes
 * res_compound as an uncached retry (RFC 8881 2.10.6.1.3).  Returns the
 * COMPOUND status. */
nfsstat4 nfs4_replay_slot_replay_failed(
    struct nfs_request *req);

/* Record the delegation callback path on a client's unified state record.
 * 4.0 supplies a full cb_client4 (program + netid/addr); 4.1 supplies only
 * the program (netid/addr empty -- the backchannel rides the fore conn).
 * Resets the CB_NULL probe state so the path is re-validated before the next
 * delegation grant. */
void
nfs4_client_set_cb_path(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    uint32_t                  cb_program,
    uint32_t                  cb_ident,
    uint8_t                   minorversion,
    const char               *netid,
    int                       netid_len,
    const char               *addr,
    int                       addr_len);

/* Stage a 4.0 SETCLIENTID's callback path on the client record without
 * touching the live one, and commit a staged path once the matching
 * SETCLIENTID_CONFIRM lands (RFC 7530 §16.33.5/§16.34.5).  Committing is a
 * one-shot: a retransmitted SETCLIENTID_CONFIRM finds nothing staged and
 * leaves the path (and any channel already built on it) alone. */
void
nfs4_client_stage_cb_path(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    uint32_t                  cb_program,
    uint32_t                  cb_ident,
    const char               *netid,
    int                       netid_len,
    const char               *addr,
    int                       addr_len);

void
nfs4_client_commit_cb_path(
    struct nfs4_client_table *table,
    uint64_t                  client_id);

/* Record the callback-channel RPC auth (CREATE_SESSION csa_sec_parms /
 * BACKCHANNEL_CTL).  flavor is an ONC RPC flavor (AUTH_NONE=0, AUTH_SYS=1);
 * uid/gid apply to AUTH_SYS.  cb_program, if non-zero, updates the program. */
void
nfs4_client_set_cb_sec(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    uint32_t                  cb_program,
    uint32_t                  flavor,
    uint32_t                  uid,
    uint32_t                  gid);

/* A 4.1 backchannel bound after CREATE_SESSION (BIND_CONN_TO_SESSION with a
 * back direction): record on the session's client the minor version the
 * backchannel speaks, the session's callback program unless it is zero, and
 * the session's callback security.  The path's state is left to the caller,
 * which rebuilds the channel and so re-probes it. */
void
nfs4_client_note_backchannel(
    struct nfs4_client_table  *table,
    const struct nfs4_session *session,
    uint8_t                    minorversion);

/* The callback security a client asked for in CREATE_SESSION's csa_sec_parms
 * or BACKCHANNEL_CTL's bca_sec_parms: the first entry's flavor, with its
 * uid/gid for AUTH_SYS; AUTH_NONE when the list is empty. */
static inline void
nfs4_cb_sec_from_parms(
    const struct callback_sec_parms4 *parms,
    uint32_t                          nparms,
    uint32_t                         *flavor,
    uint32_t                         *uid,
    uint32_t                         *gid)
{
    *flavor = AUTH_NONE;
    *uid    = 0;
    *gid    = 0;
    if (nparms > 0) {
        *flavor = parms[0].cb_secflavor;
        if (*flavor == AUTH_SYS) {
            *uid = parms[0].cbsp_sys_cred.uid;
            *gid = parms[0].cbsp_sys_cred.gid;
        }
    }
} /* nfs4_cb_sec_from_parms */

struct nfs4_session *
nfs4_session_lookup(
    struct nfs4_client_table *table,
    const void               *sessionid);

void
nfs4_destroy_session(
    struct nfs4_client_table *table,
    const void               *session_id);

struct nfs4_session *
nfs4_session_find_by_clientid(
    struct nfs4_client_table *table,
    uint64_t                  client_id);

/*
 * Reference counting for nfs4_session.
 *
 * Every holder of a reference is listed, by class, at enum
 * nfs4_session_ref_kind.  Two to keep in mind:
 *   - the client table's ref outlives retirement: retirement unhashes the
 *     session but keeps this ref until the session is RECLAIMABLE, when the
 *     cleanup (nfs4_session_reclaim_cleanup) drops it, exactly once.  Shutdown
 *     (nfs4_client_table_free) drops it directly.
 *   - an association's ref is taken by nfs4_assoc_bind and dropped when the
 *     connection's thread frees the association: in the disconnect notify, or
 *     in the removal retirement queued to that thread.
 *
 * nfs4_session_lookup() and nfs4_session_find_by_clientid() both return
 * a session with +1 ref.  Callers must release that ref with
 * nfs4_session_put_for(NFS4_REF_CALLER) (either directly, or by binding it to a
 * conn and then putting the lookup ref).
 *
 * nfs4_assoc_bind() takes its own +1 ref for a new association; it does NOT
 * consume the caller's ref.
 */
void nfs4_session_get_for(
    struct nfs4_session       *session,
    enum nfs4_session_ref_kind kind);
void nfs4_session_put_for(
    struct nfs4_session       *session,
    enum nfs4_session_ref_kind kind);

/* Debug builds: abort unless refcount equals the sum of the per-class counts
 * and the table class holds exactly one ref, with the get/put lock held so no
 * get or put is half done.  `where` names the call site in the abort.  The
 * caller must hold a reference or the table lock so the session cannot be
 * freed meanwhile.  Release builds: nothing. */
#ifndef NDEBUG
void nfs4_session_refs_check(
    const struct nfs4_session *session,
    const char                *where);
#else  /* ifndef NDEBUG */
#define nfs4_session_refs_check(session, where) ((void) 0)
#endif /* ifndef NDEBUG */

/* --- Association registry (see struct nfs4_assoc) --- */

enum nfs4_assoc_bind_result {
    NFS4_ASSOC_BIND_OK,              /* linked, widened, or already so */
    NFS4_ASSOC_BIND_SESSION_RETIRED, /* session retired, nothing changed */
    NFS4_ASSOC_BIND_CONN_CLOSING,    /* connection closing, nothing changed */
    NFS4_ASSOC_BIND_NOMEM,
    NFS4_ASSOC_BIND_BAD_DIR          /* dir is not FORE, BACK or BOTH */
};

/* BIND_CONN_TO_SESSION direction mapping: FORE -> FORE, BACK -> BACK,
 * FORE_OR_BOTH and BACK_OR_BOTH -> BOTH.  `bcts_dir` is a
 * channel_dir_from_client4 value (CDFC4_*).  Returns NFS4_ASSOC_DIR_INVALID (0)
 * for a value outside the enum, which nfs4_assoc_bind refuses. */
enum nfs4_assoc_dir nfs4_assoc_dir_from_bcts(
    uint32_t bcts_dir);

/* BIND_CONN_TO_SESSION on a connection whose association with the session is
 * `cur` (NFS4_ASSOC_DIR_INVALID: none).  Returns the direction to bind, or
 * NFS4_ASSOC_DIR_INVALID when the request is refused with NFS4ERR_INVAL.  With
 * no association this is nfs4_assoc_dir_from_bcts.  On an existing one the
 * request may not change the set of channels (RFC 8881 Section 18.34.3), as in
 * Linux nfsd: FORE and BACK only when equal to the association, FORE_OR_BOTH
 * when it has the fore channel (binds both, adding the back channel),
 * BACK_OR_BOTH when it has the back channel (binds it as it is). */
enum nfs4_assoc_dir nfs4_assoc_dir_for_bind(
    enum nfs4_assoc_dir cur,
    uint32_t            bcts_dir);

void nfs4_conn_assocs_init(
    struct nfs4_conn_assocs *ca);

/* Owner thread only.  The connection's registry, or NULL when it has none
 * yet (nothing bound) or its private data belongs to another user of the slot.
 * After the connection's disconnect walk this is the shared closed registry. */
struct nfs4_conn_assocs * nfs4_conn_assocs_get(
    const struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn                  *conn);

/* The registry a connection is left with once its disconnect walk is done:
 * closing, no associations, one static instance shared by every such
 * connection, never written and never freed.  A request still executing on the
 * connection then reads "closing" at its next bind instead of finding no
 * registry and creating one nothing would ever free. */
struct nfs4_conn_assocs * nfs4_conn_assocs_closed(
    void);
bool nfs4_conn_assocs_is_closed(
    const struct nfs4_conn_assocs *ca);

/* Owner thread only.  nfs4_assoc_bind on the connection's registry, allocating
 * the registry on the first bind.  Refused, nothing changed, with
 * NFS4_ASSOC_BIND_CONN_CLOSING when the connection is not open any more or its
 * disconnect walk has run.  On success, when `dir` includes the fore channel,
 * the association becomes the connection's current one.  Aborts if the
 * connection's private data holds another protocol's client (NLM or the 4.0
 * callback client). */
enum nfs4_assoc_bind_result nfs4_conn_bind(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_session              *session,
    enum nfs4_assoc_dir               dir);

/* Owner thread only.  The direction of the connection's association with
 * session, or NFS4_ASSOC_DIR_INVALID when it has none. */
enum nfs4_assoc_dir nfs4_conn_assoc_dir(
    const struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn                  *conn,
    const struct nfs4_session              *session);

/* Owner thread only.  The live session the connection last bound, or NULL. */
struct nfs4_session * nfs4_conn_current_session(
    const struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn                  *conn);

/* The NFS error a failed bind is answered with, where the caller has none of
 * its own: retired session BADSESSION, closing connection DELAY (the
 * connection is going away and the client retries on another), BAD_DIR INVAL,
 * out of memory SERVERFAULT. */
nfsstat4 nfs4_assoc_bind_status(
    enum nfs4_assoc_bind_result rc);

/* Owner thread only.  Associate conn with session in direction `dir`:
 * a new direction widens the existing association, a different session adds
 * an association (one NFS4_REF_ASSOC reference).  Every bind whose `dir`
 * includes BACK gives the association a new back_stamp, so it becomes the
 * session's selected back channel (nfs4_session_assoc_select_back), also when
 * it already was a back channel; the back count changes only when it newly
 * becomes one.  A FORE bind on an existing association changes at most its
 * direction, never its back_stamp.
 * Refused, with nothing changed, when the connection is closing (the
 * closing-connection guard) or, checked under the session's lock, the session
 * has been retired (the retired-session guard).  The caller holds a reference
 * on session. */
enum nfs4_assoc_bind_result nfs4_assoc_bind(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_conn_assocs          *ca,
    struct nfs4_session              *session,
    enum nfs4_assoc_dir               dir);

/* Owner thread only, no lock: the association of this connection with
 * session, or NULL. */
struct nfs4_assoc * nfs4_assoc_find(
    const struct nfs4_conn_assocs *ca,
    const struct nfs4_session     *session);

/* Owner thread only.  Remove one association: unlink it from the session's list
 * under the lock (unless retirement already did), unlink it from the
 * connection's list, free it, drop its reference.  When the session is left
 * with no BACK or BOTH association in its list while this one was a back
 * channel in it, and, re-checked under the lock just before the call, it still
 * has none (a back channel bound in between cancels the call), `lost` (may be
 * NULL) is called with the session, before the reference is dropped.  The
 * lock is not held during the call.  A back channel can still be bound after
 * the re-check, so `lost` must itself derive the callback path from the
 * registry rather than latch "down". */
void nfs4_assoc_conn_remove(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_conn_assocs          *ca,
    struct nfs4_assoc                *assoc,
    void (                           *lost )(struct nfs4_session *,
                                             void *),
    void                             *arg);

/* Owner thread only.  The disconnect walk: set the closing bit (the
 * closing-connection guard), then remove every association as
 * nfs4_assoc_conn_remove does, including those retirement queued, whose queued
 * removal it takes off the thread's queue so it never runs (the queued-removal
 * cancel). */
void nfs4_assoc_conn_close(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_conn_assocs          *ca,
    void (                           *lost )(struct nfs4_session *,
                                             void *),
    void                             *arg);

/* Any thread.  Retirement, session side (run by nfs4_session_reclaim_cleanup,
 * outside every lock): the session must already be retired (aborts otherwise).  Under the session's
 * lock unlink every association from the session's list, mark it queued, move
 * its reference from NFS4_REF_ASSOC to NFS4_REF_ASSOC_QUEUE and queue its
 * removal to the thread that owns its connection (see struct nfs4_assoc for
 * why that is safe).  Returns the number detached; *had_back (may be NULL) says
 * whether one of them was a back channel. */
uint32_t nfs4_session_assoc_detach_all(
    struct nfs4_session *session,
    bool                *had_back);

/* Owner thread only, from its callback doorbell: run the queued removals,
 * popping one at a time under cb_recall_lock (so a disconnect walk on this
 * thread can still take any not yet run).  Each one unlinks its association
 * from its connection's list, frees it and drops its NFS4_REF_ASSOC_QUEUE
 * reference.  Returns the number run. */
uint32_t nfs4_assoc_drain_queue(
    struct chimera_server_nfs_thread *thread);

/* A back channel selection, taken under the session lock. */
struct nfs4_assoc_sel {
    struct evpl_rpc2_conn            *conn;
    struct evpl_rpc2_thread          *owner;      /* conn->thread, read under the lock */
    struct chimera_server_nfs_thread *nfs_thread; /* the NFS thread owning conn */
    uint64_t                          back_stamp;
};

/* Any thread.  Select the most recently bound BACK or BOTH association
 * (highest back_stamp: the latest bind that asked for the back channel, see
 * nfs4_assoc_bind).  Returns false when there is none.  The connection can
 * close, and the association be removed, as soon as the lock is released, so
 * callers MUST NOT use sel->conn directly: send the work to sel->owner and
 * there call nfs4_assoc_still_selected with the connection's own list before
 * using the connection (revalidate on the connection's own thread). */
bool nfs4_session_assoc_select_back(
    struct nfs4_session   *session,
    struct nfs4_assoc_sel *sel);

/* Owner thread only.  Whether the connection still has the association the
 * selection saw: in its list, same back_stamp, still a back channel, and not
 * queued for removal. */
bool nfs4_assoc_still_selected(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_conn_assocs          *ca,
    struct nfs4_session              *session,
    uint64_t                          back_stamp);

/* Any thread, no lock.  Whether the session has a BACK or BOTH association in
 * its list, from the count kept with the list: a snapshot that a bind or close
 * on another thread can change at once, so fit for reporting (SEQUENCE's
 * SEQ4_STATUS_CB_PATH_DOWN_SESSION) and not for deciding anything that must
 * not race a bind; nfs4_session_has_back_locked is for that. */
bool nfs4_session_has_back(
    struct nfs4_session *session);

/* Any thread.  The same, decided under the session's association lock from
 * the list itself, which it also checks the count against. */
bool nfs4_session_has_back_locked(
    struct nfs4_session *session);

/* Any thread, no lock.  Whether the session has ever had a BACK or BOTH
 * association: a session that never asked for a back channel is not told its
 * back channel is down. */
bool nfs4_session_back_ever(
    struct nfs4_session *session);

/* Any thread.  Record that the session had a back channel before this
 * instance knew it: a session rebuilt from its persisted record after a
 * restart or failover (nfs4_drc_reconstruct_session) has no associations, so
 * nothing here would set the latch, and its client would never be told the
 * back channel it had is gone. */
void nfs4_session_note_back_ever(
    struct nfs4_session *session);

/* The state report of a session's associations: the counts by direction and,
 * for each association on the session's list, the number of sessions that
 * association's connection is associated with (retired sessions excluded).
 * Fills up to `max` entries of conn_sessions and sets *nconn to the number of
 * associations (which may exceed max).  Returns 0 if the session exists
 * (hashed, or RETIRING with work still admitted), -1 if not.  Any thread.
 * Takes the table lock only to find the session; the session's association
 * lock is taken with it released. */
int nfs4_session_report_assocs(
    struct nfs4_client_table *table,
    const uint8_t            *sessionid,
    uint32_t                 *fore,
    uint32_t                 *back,
    uint32_t                 *both,
    uint32_t                 *conn_sessions,
    uint32_t                  max,
    uint32_t                 *nconn);

/* Any thread.  Associations in the session's list by direction. */
void nfs4_session_assoc_counts(
    struct nfs4_session *session,
    uint32_t            *fore,
    uint32_t            *back,
    uint32_t            *both);

/* A connection's private_data (its association registry) is read and written
 * without a lock because only the thread that owns the connection touches it.
 * Abort if thread is not that thread. */
void nfs4_session_assert_conn_thread(
    const struct chimera_server_nfs_thread *thread,
    const struct evpl_rpc2_conn            *conn,
    const char                             *where);

/* SP4_MACH_CRED for an operation on a session: whether its client negotiated
 * it (and so has connection association enforced), and whether `p` is the
 * client's machine credential.  Both look the client record up by the
 * session's client id, as CREATE_SESSION and DESTROY_CLIENTID do: a session
 * holds no pointer to the record, which can be retired while it lives.  An
 * absent record reads as no protection. */
bool nfs4_session_mach_cred_enforced(
    struct nfs4_client_table  *table,
    const struct nfs4_session *session);
bool nfs4_session_mach_cred_ok(
    struct nfs4_client_table           *table,
    const struct nfs4_session          *session,
    const struct nfs4_client_principal *p);

static inline uint32_t
nfs4_session_state(const struct nfs4_session *session)
{
    return atomic_load_explicit(&((struct nfs4_session *) session)->state,
                                memory_order_seq_cst);
} // nfs4_session_state

static inline bool
nfs4_session_is_hydrating(const struct nfs4_session *session)
{
    return nfs4_session_state(session) == NFS4_SESSION_HYDRATING;
} // nfs4_session_is_hydrating

/* True once the session has been retired (RETIRING or RECLAIMABLE). */
static inline bool
nfs4_session_is_retired(const struct nfs4_session *session)
{
    return nfs4_session_state(session) >= NFS4_SESSION_RETIRING;
} // nfs4_session_is_retired

/* Admission (concurrency contract).
 *
 * admitted counts compounds that passed nfs4_session_admit and have not yet
 * nfs4_session_unadmit.  Admission and retirement race on two words, and every
 * access to both is seq_cst so there is one total order over them:
 *
 *   admit  (any connection thread): fetch_add(admitted); then load(state).
 *   retire (any thread, under nfs4_ct_lock): CAS state ->RETIRING; then
 *          load(admitted) (nfs4_session_retire_locked).
 *
 * In the total order either the admitter's load sees RETIRING (it backs out and
 * answers BADSESSION), or the retirer's load sees the admitter's increment (the
 * count is nonzero, so the last unadmit does the RETIRING->RECLAIMABLE move).
 * Both cannot miss each other, so no compound is admitted after a retire that
 * saw count zero.  Whoever drops the count to zero (unadmit, or the back-out in
 * a refused admit) re-reads state; if it is RETIRING it attempts the
 * ->RECLAIMABLE CAS.  nfs4_session_transition returns true for exactly one
 * caller, so the cleanup hook runs once even when several threads reach zero
 * and race with the retirer. */

/* NFS4_OK: admitted, caller must unadmit exactly once.  NFS4ERR_DELAY: the
 * session is HYDRATING.  NFS4ERR_BADSESSION: retired.  Nothing is held on a
 * refusal. */
nfsstat4 nfs4_session_admit(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *session);

/* Pairs with a successful nfs4_session_admit.  `thread` is the calling server
 * thread (it runs the cleanup if this is the last unadmit of a retired
 * session); NULL only in unit tests. */
void nfs4_session_unadmit(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *session);

/* Admit req on session and record it, with its own session reference, so that
 * nfs4_request_release_sessions unadmits exactly once whatever happens to
 * req->session meanwhile.  At most one admission per request. */
nfsstat4 nfs4_request_admit(
    struct nfs_request  *req,
    struct nfs4_session *session);

/* True while a reply may be cached or persisted for the session: ACTIVE only.
 * The single cache/persist gate. */
static inline bool
nfs4_session_may_cache(const struct nfs4_session *session)
{
    return nfs4_session_state(session) == NFS4_SESSION_ACTIVE;
} // nfs4_session_may_cache

/* Whether a request under `acceptor` may use client `clientid`:
 * NFS4_ACCEPTOR_OK when the request or the client record has no acceptor or
 * both have the same one (nfs_acceptor_may_use), NFS4_ACCEPTOR_WRONG when they
 * differ (answer NFS4ERR_WRONG_CRED), and
 * NFS4_ACCEPTOR_NO_CLIENT when there is no record to check against, which
 * is refused too.  The NFSv4.0 operations that name a client id check it this
 * way; 4.1 checks it once per compound, in SEQUENCE. */
SYMBOL_EXPORT enum nfs4_acceptor_check
nfs4_clientid_acceptor_check(
    struct nfs4_client_table *table,
    uint64_t                  clientid,
    const char               *acceptor);

/* nfs4_clientid_acceptor_check as the status an NFSv4.0 operation answers:
 * NFS4_OK, NFS4ERR_WRONG_CRED, or NFS4ERR_STALE_CLIENTID when the record is
 * gone. */
static inline nfsstat4
nfs4_clientid_acceptor_status(
    struct nfs4_client_table *table,
    uint64_t                  clientid,
    const char               *acceptor)
{
    switch (nfs4_clientid_acceptor_check(table, clientid, acceptor)) {
        case NFS4_ACCEPTOR_OK:
            return NFS4_OK;
        case NFS4_ACCEPTOR_WRONG:
            return NFS4ERR_WRONG_CRED;
        default:
            return NFS4ERR_STALE_CLIENTID;
    } /* switch */
} /* nfs4_clientid_acceptor_status */

/* As nfs4_clientid_acceptor_check, for the client record `session` was
 * created under.  SEQUENCE runs it on every compound, so it takes no lock: it
 * reads the scope the session's state client carries, which the caller's
 * session reference keeps alive.  A session whose record is gone is refused
 * (NFS4_ACCEPTOR_NO_CLIENT): the record is removed before its sessions only
 * while the client is retired, so SEQUENCE answers NFS4ERR_BADSESSION. */
enum nfs4_acceptor_check
nfs4_session_acceptor_check(
    const struct nfs4_session *session,
    const char                *acceptor);

/* Whether a request under `acceptor` may bind a connection to `session`,
 * change its callback channel or destroy it (nfs_acceptor_may_manage).  False is
 * NFS4ERR_WRONG_CRED.  True when the client record is gone: the acceptor is not
 * what is wrong then. */
bool
nfs4_session_may_manage(
    const struct nfs4_session *session,
    const char                *acceptor);

/* A session that has not been retired.  A HYDRATING session counts as live
 * (it is hashed and answers, with DELAY where it must). */
static inline bool
nfs4_session_is_live(struct nfs4_session *session)
{
    return session &&
           session->magic == NFS4_SESSION_MAGIC &&
           !nfs4_session_is_retired(session);
} // nfs4_session_is_live
