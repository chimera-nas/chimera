// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/thread.h"
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

#include <uthash.h>
#include <utlist.h>

#include "nfs4_xdr.h"
#include "evpl/evpl.h"
#include "evpl/evpl_rpc2_gss.h"
#include "nfs4_stateid.h"
#include "nfs4_lease.h"

struct nfs_request;
#include "vfs/vfs.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_ref.h"
#include "common/macros.h"

struct nfs4_regrant;

/* One held NFSv4 byte-range, tracked so it can be released on LOCKU or
 * cascaded at lock_state teardown.  The claim core coordinates the range
 * across NLM and SMB; the claim lives here for the lock_state's lifetime. */
struct nfs4_range_lease {
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct chimera_vfs_file_state     *file_state;
    struct nfs4_range_lease           *next;
    /* Backend range records this lease holds besides its claim's own token:
     * those of the grants it absorbed in a merge, or in a re-lock of part of
     * them in the same mode.  Merge re-takes the reshaped extent node-locally,
     * so these records are what keeps the backend holding the bytes.  Each
     * covers only bytes of this lease, in its mode.  Released when the lease
     * is released, cut, or re-locked. */
    uint64_t                          *carried;
    uint32_t                           n_carried;
    /* Set while a re-lock in the other mode or a partial unlock gives this
     * remainder its own backend record; see struct nfs4_regrant. */
    struct nfs4_regrant               *regrant;
    bool                               regrant_failed;
    /* Held here without a record of its own: the backend refused one, so the
     * bytes rely on the lock state's kept records.  Survives merges and cuts
     * until a record is confirmed for them or they are no longer held. */
    bool                               unbacked;
};

struct nfs_lock_state;

/* Byte-range lock interval management (POSIX merge on LOCK / split on LOCKU).
 * Defined in nfs4_state.c.  `cb_private` is the owning nfs_client, wired onto
 * the claim's courtesy callbacks (is_alive/revoked). */
SYMBOL_EXPORT struct nfs4_range_lease *
nfs4_range_lease_insert(
    struct chimera_vfs_state         *vfs_state,
    struct nfs_lock_state            *lock_state,
    struct chimera_vfs_file_state    *file_state,
    const struct chimera_claim_owner *owner,
    bool                              exclusive,
    uint64_t                          start,
    uint64_t                          end,
    void                             *cb_private);

void
nfs4_range_lease_free(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *rl);

/* Take ownership of a backend RANGE token that `dst` must keep holding,
 * released with its other carried records. */
SYMBOL_EXPORT void
nfs4_range_lease_adopt(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *dst,
    uint64_t                  token);

/* Move the backend records `src` holds onto `dst`: the ones it carries and,
 * with `own`, the one behind its own claim, which then no longer releases it.
 * `dst` may be `src`, to turn its own record into a carried one before its
 * claim is re-taken at a new extent. */
void
nfs4_range_lease_carry(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *dst,
    struct nfs4_range_lease  *src,
    bool                      own);

/* Release every backend record `rl` carries. */
void
nfs4_range_lease_drop_carried(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *rl);

/* As nfs4_range_lease_drop_carried, with each release counted against `wait`. */
void
nfs4_range_lease_drop_carried_wait(
    struct chimera_vfs_state        *vfs_state,
    struct nfs4_range_lease         *rl,
    struct chimera_vfs_release_wait *wait);

/* A change to an owner's coverage that leaves remainders needing records of
 * their own: a LOCK over part of grants of the other mode, or a partial LOCKU
 * (every remainder of the intervals the unlock cuts).  The backend records of
 * the old grants still name the whole old extent, and the remainders are held
 * node-locally until they have records of their own.  So each remainder is
 * confirmed with the backend in place, and the old records are released only
 * once every one of them holds one.  A refused remainder stays held, unbacked,
 * and the old records move to the lock state's kept list: no held byte is ever
 * left without a backend record.  The caller replies after
 * nfs4_regrant_finish. */
struct nfs4_regrant {
    struct chimera_vfs_thread *vfs_thread;
    struct chimera_vfs_state  *vfs_state;
    struct nfs_lock_state     *lock_state;
    /* Remainders that need a backend record of their own. */
    struct nfs4_range_lease  **piece;
    int                        n_piece;
    /* Old backend records, released once every remainder holds its own. */
    uint64_t                  *retire;
    int                        n_retire;
    /* Projections still in flight, plus a guard held while they start. */
    int                        pending;
    /* Called once, on any thread, when every projection has answered. */
    void                       (                    *done )(
        struct nfs4_regrant *g,
        void                *arg);
    void                      *done_arg;
};

/* A regrant with room for `n_piece_max` remainders, or NULL when out of memory. */
SYMBOL_EXPORT struct nfs4_regrant *
nfs4_regrant_new(
    struct chimera_vfs_thread *vfs_thread,
    struct chimera_vfs_state  *vfs_state,
    struct nfs_lock_state     *lock_state,
    int                        n_piece_max);

SYMBOL_EXPORT void
nfs4_regrant_free(
    struct nfs4_regrant *g);

/* Queue an old backend record for release at the finish.  False when out of
 * memory, and the caller keeps the record. */
SYMBOL_EXPORT bool
nfs4_regrant_retire(
    struct nfs4_regrant *g,
    uint64_t             token);

/* Confirm every remainder with the backend, then call g->done. */
SYMBOL_EXPORT void
nfs4_regrant_start(
    struct nfs4_regrant *g);

/* Run once g->done has fired, on the thread that replies.  Releases the old
 * records, or moves them to the lock state's kept list when a remainder was
 * refused, and releases the kept list once no lease is unbacked.  Releases are
 * counted against `wait` when one is given.  Frees `g`. */
SYMBOL_EXPORT void
nfs4_regrant_finish(
    struct nfs4_regrant             *g,
    struct chimera_vfs_release_wait *wait);

/* Unlock [start, end) (end == UINT64_MAX => to EOF) from every interval of the
 * lock-state's owner it overlaps, without leaving a byte unbacked: each
 * remainder gets a backend record of its own before the old one is released.
 * The caller holds the LOCKU pin of the lock state.  Backend releases of
 * wholly unlocked intervals are counted against `wait`.
 *
 * Returns NULL when nothing is left to confirm.  Otherwise the caller sets
 * g->done, calls nfs4_regrant_start, and calls nfs4_regrant_finish when done
 * has fired. */
SYMBOL_EXPORT struct nfs4_regrant *
nfs4_range_unlock(
    struct chimera_vfs_thread       *vfs_thread,
    struct chimera_vfs_state        *vfs_state,
    struct nfs_lock_state           *lock_state,
    uint64_t                         start,
    uint64_t                         end,
    struct chimera_vfs_release_wait *wait);

/* Give `rl`, a granted and backend-confirmed range not yet on the list, the
 * bytes it covers: the lock-owner's older intervals it overlaps are carved.
 * Backend releases of records that are no longer needed are counted against
 * `wait`.  The caller holds the LOCK pin of the lock state.
 *
 * Returns NULL when nothing is left to confirm.  Otherwise the caller sets
 * g->done, calls nfs4_regrant_start, and calls nfs4_regrant_finish when done
 * has fired. */
SYMBOL_EXPORT struct nfs4_regrant *
nfs4_range_replace(
    struct chimera_vfs_thread       *vfs_thread,
    struct chimera_vfs_state        *vfs_state,
    struct nfs_lock_state           *lock_state,
    struct nfs4_range_lease         *rl,
    struct chimera_vfs_release_wait *wait);

/* Coalesce `rl` with the lock-owner's same-mode intervals it abuts, and link
 * it onto lock_state->range_leases.  Follows nfs4_range_replace and, when
 * that returned one, nfs4_regrant_finish. */
SYMBOL_EXPORT void
nfs4_range_merge(
    struct chimera_vfs_thread *vfs_thread,
    struct chimera_vfs_state  *vfs_state,
    struct nfs_lock_state     *lock_state,
    struct nfs4_range_lease   *rl);

/*
 * Unified NFSv4 state model.
 *
 * Shape is independent of minor version.  4.0 uses the seqid/replay fields
 * on the owners; 4.1+ leaves them at zero (its DRC lives on nfs4_session).
 * stateid.other is decoded through nfs_state_table (see nfs4_stateid.h),
 * not through any session.
 *
 * Hierarchy:
 *   nfs_client
 *     ├── nfs_open_owner            (per {client, owner_string})
 *     │     └── nfs_open_state      (per {open_owner, fh})
 *     │                  ↑
 *     │   nfs_lock_state ┘          (anchored to its open_state)
 *     │           ↑
 *     └── nfs_lock_owner            (per {client, lock_owner_string};
 *                                    holds locks that may span multiple
 *                                    open_owners — RFC 7530 §9.1.4)
 *
 * State objects allocate a slot in the global nfs_state_table; the slot
 * index and generation are embedded in stateid.other.  Slot reuse advances
 * the generation, so stale stateids return NFS4ERR_STALE_STATEID.
 */

struct nfs_client;
struct nfs_open_owner;
struct nfs_open_state;
struct nfs_lock_owner;
struct nfs_lock_state;
struct nfs_layout_state;
struct nfs_state_table;
struct nfs_delegation;
struct nfs4_cb_client;
struct chimera_vfs_thread;

/*
 * NFSv4 delegation callback path (RFC 7530 §10 / RFC 8881 §20).
 *
 * The server reaches the client's callback service to deliver CB_RECALL.
 * For 4.0 this is a separate connection to the address the client gave in
 * SETCLIENTID (cb_client4); for 4.1+ it rides the session backchannel on the
 * fore connection.  cb_state gates delegation grants on a successful CB_NULL
 * probe -- the server does not hand out a delegation until it has confirmed
 * the path is usable (RFC 7530 §10.1).
 */
#define NFS4_CB_UNINIT  0 /* no callback path captured yet            */
#define NFS4_CB_PROBING 1 /* CB_NULL probe in flight                  */
#define NFS4_CB_UP      2  /* probe succeeded; delegations may issue   */
#define NFS4_CB_DOWN    3  /* probe/recall failed; do not delegate     */

struct nfs4_cb_path {
    uint32_t               cb_program;       /* client's callback program number */
    uint32_t               cb_ident;         /* 4.0 callback_ident               */
    uint8_t                cb_minorversion;  /* NFSv4 minor version (0/1/2)      */
    char                   cb_netid[8];      /* "tcp" / "tcp6"                   */
    char                   cb_addr[64];      /* universal address h.h.h.h.p.p    */
    _Atomic uint8_t        cb_state;         /* NFS4_CB_*                        */
    /* RPC auth the client asked the server to use on the callback channel
     * (CREATE_SESSION csa_sec_parms / BACKCHANNEL_CTL).  cb_sec_flavor is an
     * ONC RPC flavor (AUTH_NONE=0, AUTH_SYS=1); uid/gid apply to AUTH_SYS. */
    uint32_t               cb_sec_flavor;
    uint32_t               cb_sec_uid;
    uint32_t               cb_sec_gid;
    /* Lazily-established outbound channel (4.0) or borrowed backchannel (4.1).
     * Owned/serviced by a single NFS thread; see nfs4_callback.c. */
    struct nfs4_cb_client *cb_client;
    /* The session a 4.1 channel rides (its chan->session, as an address),
     * published beside cb_client so nfs4_cb_backchannel_lost, which runs on
     * the disconnecting connection's thread, need not dereference a channel
     * another thread may be tearing down.  Compared, never dereferenced; 0 for
     * a 4.0 channel and while none is open. */
    _Atomic uintptr_t      cb_session;
    /* OPENs deferred while a 4.0 CB_NULL probe is in flight: the very first
     * delegation-wanting OPEN flips UNINIT->PROBING and skips the grant
     * (current behavior); a second OPEN that arrives during PROBING parks
     * here instead of skipping, and nfs4_cb_null_complete resumes them all
     * with the final cb_state.  Linked via nfs_request->probe_next.  Owned
     * by chan->owner_thread; no extra synchronization needed. */
    struct nfs_request    *probe_waiters;
};

/*
 * Per-owner replay cache.  RFC 7530 §9.1.7: when an owner-sequenced op is
 * retransmitted with the same seqid, the server must return the original
 * reply.  Phase 4 caches the structured fields most clients depend on
 * (status + stateid).  A fully byte-perfect replay (cinfo, attrset, ...)
 * is deferred; in practice Linux clients re-fetch those via GETATTR.
 */
struct nfs4_replay_cache {
    uint32_t        seqid;     /* seqid this entry replies to */
    uint32_t        op;        /* nfs_opnum4 of the cached op  */
    nfsstat4        status;
    struct stateid4 stateid;   /* for OPEN/CLOSE/LOCK/LOCKU/etc. responses */
    /* OPEN4_RESULT_* of a cached OPEN reply.  OPEN4_RESULT_CONFIRM is the one
     * bit a client may act on, so replaying it verbatim matters; zeroed by
     * nfs4_replay_record and filled in by the OPEN completion path. */
    uint32_t        rflags;
    uint8_t         valid;
};

/*
 * RFC 7530 §9.1.7 seqid classification result.
 *   NFS4_SEQID_NEW       : seqid == owner.seqid + 1 (or owner.seqid == 0
 *                          and seqid == 1); caller should execute and
 *                          record the reply on completion.
 *   NFS4_SEQID_REPLAY    : seqid == owner.seqid; caller should return the
 *                          cached reply directly.
 *   NFS4_SEQID_BAD       : anything else; return NFS4ERR_BAD_SEQID.
 */
#define NFS4_SEQID_NEW    0
#define NFS4_SEQID_REPLAY 1
#define NFS4_SEQID_BAD    2

static inline int
nfs4_owner_seqid_classify(
    uint32_t                        owner_seqid,
    const struct nfs4_replay_cache *replay,
    uint32_t                        incoming)
{
    /* RFC 7530 §9.1.7: the first state-modifying op against a freshly
     * created open_owner/lock_owner uses whatever seqid the client picks --
     * the Linux client picks 0.  Detect "fresh" by an empty replay cache:
     * the completion wrapper seeds owner.seqid and replay together on the
     * first advancing outcome, so a populated replay implies the owner has
     * already been observed by the server. */
    if (replay && !replay->valid) {
        return NFS4_SEQID_NEW;
    }
    if (incoming == owner_seqid + 1) {
        return NFS4_SEQID_NEW;
    }
    if (replay && replay->valid && replay->seqid == incoming) {
        /* A reply of NFS4ERR_DELAY does not consume the operation: the client
         * is expected to retry it.  Treat the duplicate seqid as a new
         * attempt so the retry re-executes instead of replaying the delay. */
        if (replay->status == NFS4ERR_DELAY) {
            return NFS4_SEQID_NEW;
        }
        return NFS4_SEQID_REPLAY;
    }
    return NFS4_SEQID_BAD;
} /* nfs4_owner_seqid_classify */

static inline void
nfs4_replay_record(
    struct nfs4_replay_cache *replay,
    uint32_t                  seqid,
    uint32_t                  op,
    nfsstat4                  status,
    const struct stateid4    *stateid)
{
    replay->seqid  = seqid;
    replay->op     = op;
    replay->status = status;
    replay->rflags = 0;
    if (stateid) {
        replay->stateid = *stateid;
    } else {
        memset(&replay->stateid, 0, sizeof(replay->stateid));
    }
    replay->valid = 1;
} /* nfs4_replay_record */

/*
 * RFC 7530 §9.1.7: the owner-seqid is advanced and the replay cache is
 * updated for almost every outcome of an owner-sequenced op.  The only
 * exceptions are these "infrastructure" errors -- the request hasn't
 * really been "consumed" by the owner state machine, so the seqid is
 * left untouched and the client retries with the same seqid.  Every other
 * status, including NFS4ERR_DELAY, advances the seqid and caches the reply:
 * the client retries with the next seqid.
 */
static inline bool
nfs4_seqid_should_advance(nfsstat4 status)
{
    switch (status) {
        case NFS4ERR_STALE_CLIENTID:
        case NFS4ERR_STALE_STATEID:
        case NFS4ERR_BAD_STATEID:
        case NFS4ERR_BAD_SEQID:
        case NFS4ERR_BADXDR:
        case NFS4ERR_RESOURCE:
        case NFS4ERR_NOFILEHANDLE:
        case NFS4ERR_MOVED:
            return false;
        default:
            return true;
    } // switch
} /* nfs4_seqid_should_advance */

struct nfs_client {
    uint64_t                 client_id;
    uint64_t                 verifier;
    uint64_t                 boot_id;
    /* The claim session this client's range claims belong to: a hash of the
     * owner string and verifier, computed once in nfs_client_alloc.  Stable
     * for a client that reconnects with the same owner and verifier, new for
     * one that rebooted.  Never 0. */
    uint64_t                 claim_session_id;
    /* Set the first time the claim session end is sent for this record, so a
     * lease expiry followed by a retire sends it once. */
    _Atomic uint8_t          claim_session_end_sent;
    uint8_t                  owner_string[NFS4_OPAQUE_LIMIT];
    uint16_t                 owner_len;
    /* Not a bitfield: it is set under the client table lock or with no lock
     * at all and read by the recovery writer without one, while the flags
     * below share a byte and change under the client lock. */
    _Atomic uint8_t          confirmed;
    uint8_t                  expired       : 1;
    uint8_t                  recovering    : 1;
    uint8_t                  soft_revoked  : 1;
    /* 0/1/2, 0 once the client has sent SETCLIENTID; read without its lock */
    _Atomic uint8_t          minor;
    /* Courteous-server state: the lease has lapsed but the client's locks,
     * opens and delegations are retained ("courtesy") rather than revoked, so
     * the client resumes seamlessly if it returns (revive clears this).  While
     * courtesy is set, the client's VFS leases report is_alive_cb()==false, so
     * a conflicting request from another client reclaims them on demand.  The
     * sweep reaps a courtesy client outright once courtesy_deadline_ns passes.
     * Read relaxed cross-thread from is_alive_cb, so make it atomic. */
    _Atomic uint8_t          courtesy;
    uint64_t                 courtesy_deadline_ns;
    /* Set (by a vfs_state revoked_cb) when a conflicting acquire reclaimed
     * one of this courtesy client's leases.  The client has lost its lease;
     * the next lease sweep tears its state down (tombstoning its stateids).
     * A reclaimed client is not revived by a returning op. */
    _Atomic uint8_t          reclaim_pending;
    /* Set when the client record lets go of this state client, which sessions
     * may still name: SEQUENCE then refuses the session as a bad one, without
     * looking the record up, and no new state is added to the client. */
    _Atomic uint8_t          record_gone;
    uint64_t                 last_touch_ns;
    /* Monotonic ns of the last time this client's recovery record was written
     * to the KV store (nfs_recovery_persist).  Read by the lease sweeper to
     * decide when the record's renewal stamp is due a refresh. */
    _Atomic uint64_t         recovery_stamp_ns;

    /* The scope of the client record: the RPCSEC_GSS acceptor it was created
     * under ("" for none).  Copied from the record before the client is
     * published and never changed, so it is read without a lock by whoever
     * keeps the client alive. */
    char                     scope_acceptor[EVPL_RPC2_GSS_PRINCIPAL_MAX];

    /* Owners are hashed by their byte string. */
    struct nfs_open_owner   *open_owners_by_str;
    struct nfs_lock_owner   *lock_owners_by_str;

    /* Delegations granted to this client (utlist via next_in_client),
     * protected by client->lock.  Walked at client teardown to revoke
     * every outstanding delegation. */
    struct nfs_delegation   *delegations;

    /* Callback path for delegation recalls.  Populated at SETCLIENTID
     * (4.0) / CREATE_SESSION (4.1); see struct nfs4_cb_path. */
    struct nfs4_cb_path      cb_path;

    /* Count of this client's delegations that have been force-revoked and not
     * yet FREE_STATEID'd.  Drives SEQ4_STATUS_RECALLABLE_STATE_REVOKED. */
    _Atomic uint32_t         revoked_deleg_count;

    /* Failed over from a dead node and owes a reclaim: every session's
     * SEQUENCE raises SEQ4_STATUS_RESTART_RECLAIM_NEEDED until the client's
     * RECLAIM_COMPLETE. */
    _Atomic bool             reclaim_needed;

    /* pNFS layouts held by this client, hashed by file handle (NFSv4.1+).
     * Cascade-freed in nfs_client_destroy on lease expiry / DESTROY_CLIENTID.
     * Recalls reach the client over the shared cb_path (see nfs4_callback.c). */
    struct nfs_layout_state *layouts_by_fh;

    UT_hash_handle           hh_by_owner;
    UT_hash_handle           hh_by_id;

    /* One reference for the nfs4_client record, one per session naming the
     * client (see nfs_client_get / nfs_client_put). */
    _Atomic uint32_t         refcount;
    evpl_mutex_t             lock;
};

/* Stamp a claim owner with its client's claim session id and, for a reclaim,
 * the reclaim bit.  The bit is set or cleared so the caller can reuse an owner. */
static inline void
nfs_claim_owner_set_session(
    struct chimera_claim_owner *owner,
    uint64_t                    session_id,
    bool                        reclaim)
{
    owner->session_id = session_id;
    if (reclaim) {
        owner->flags |= CHIMERA_CLAIM_OWNER_RECLAIM;
    } else {
        owner->flags &= (uint8_t) ~CHIMERA_CLAIM_OWNER_RECLAIM;
    }
} /* nfs_claim_owner_set_session */

struct nfs_open_owner {
    struct nfs_client       *client;       /* borrowed; client outlives owners */
    uint8_t                  owner[NFS4_OPAQUE_LIMIT];
    uint16_t                 owner_len;
    uint32_t                 seqid;        /* 4.0 RFC 7530 §9.1.7; 4.1+ unused */
    bool                     confirmed;    /* 4.0 OPEN_CONFIRM gate */
    struct nfs4_replay_cache replay;       /* 4.0 only */
    struct nfs_open_state   *states_by_fh; /* uthash keyed on {fh, fh_len} */
    UT_hash_handle           hh;
    evpl_mutex_t             lock;

    /* Lifetime: starts at 1 for the hash-table slot.  find_or_create returns
     * the owner with one extra caller ref (taken under client->lock, the only
     * point serialized against teardown's HASH_DELETE); an in-flight OPEN that
     * borrows the owner across an async VFS round-trip holds that ref.  Client
     * teardown HASH_DELETEs the owner and drops the slot ref; the last put()
     * destroys the lock and frees the struct. */
    _Atomic uint32_t         refcount;
};

struct nfs_open_state {
    struct nfs_open_owner           *owner;
    uint32_t                         principal_flavor;
    uint32_t                         principal_machinename_len;
    char                             principal_machinename[NFS4_OPAQUE_LIMIT];
    uint64_t                         acceptor_hash;     /* nfs_acceptor_hash */
    uint8_t                          fh[NFS4_FHSIZE];
    uint16_t                         fh_len;
    uint32_t                         share_access;      /* OPEN4_SHARE_ACCESS_* */
    uint32_t                         share_deny;        /* OPEN4_SHARE_DENY_*   */
    /* Set of (share_access, share_deny) pairs this open-owner has OPENed on
     * this file, one bit per (access<<2 | deny) combo.  OPEN_DOWNGRADE must
     * land on the union of some subset of these events (RFC 7530 §16.19.4),
     * not merely a subset of the current bits, so the two dimensions must be
     * checked jointly -- an independent per-dimension history cannot tell
     * "OPEN(READ,NONE)+OPEN(WRITE,WRITE)" from "OPEN(READ,WRITE)+OPEN(WRITE,NONE)". */
    uint16_t                         share_combos;
    uint32_t                         seqid;             /* stateid.seqid */

    /* Slot identity (decoded from stateid.other). */
    uint8_t                          shard;
    uint32_t                         slot_idx;
    uint32_t                         generation;

    struct chimera_vfs_open_handle  *handle;            /* +1 via chimera_vfs_dup_handle */

    /* Retained companion handle after an access upgrade.  In-flight I/O may
     * still use it; when the primary is write-only, reads use this handle.
     * Two complementary handles cover the complete READ|WRITE union. */
    struct chimera_vfs_open_handle  *handle_superseded;

    struct nfs_lock_state           *locks;             /* utlist via next_in_open */
    UT_hash_handle                   hh;                /* by fh in owner->states_by_fh */

    /* Claim-core ACCESS reservation (NFS4_OPEN construct) for cross-protocol
     * (NLM/SMB) share-mode coordination.  Held while the open_state is alive;
     * released in open_state_cleanup. */
    struct chimera_vfs_claim         share_claim;
    struct chimera_vfs_file_state   *share_file_state;
    bool                             share_claim_held;
    /* A share-record operation of this open is in flight (the first acquire,
     * a coalesced widening update, or a downgrade's shrink).  Protected by the
     * owner lock.  A concurrent coalescing OPEN waits in share_waiters and an
     * OPEN_DOWNGRADE answers NFS4ERR_DELAY, rather than racing the open
     * state's masks or installing onto a state the in-flight acquire may yet
     * destroy.  nfs4_open_share_settled ends both. */
    uint8_t                          share_pending;
    struct nfs_request              *share_waiters;     /* via open_share_next */
    /* Set by the server-shutdown teardown (nfs_client_destroy_keep_claims)
     * before this state's lifetime reference is dropped; open_state_cleanup
     * then keeps its share record at the backend for reclaim, as lock states
     * keep their range claims. */
    uint8_t                          keep_claims;

    /* A CLOSE waiting for this state's backend releases.  Set with a hold on
     * the wait before the lifetime reference is dropped; open_state_cleanup
     * counts its releases against it and puts the hold. */
    struct chimera_vfs_release_wait *close_wait;

    /* For an NFSv4 named-attribute (stream) open: a stream_holder taken on the
     * BASE file's vfs_state so a cross-protocol base delete-on-close defers while
     * this stream is open (the NFSv4 analogue of the SMB ADS stream holder).
     * NULL for an ordinary file open; released in open_state_cleanup. */
    struct chimera_vfs_file_state   *base_stream_file_state;

    /* Lifetime: starts at 1 for the state's slot; each acquire bumps it.
     * destroy() flips `destroyed` and drops the +1.  When refcount reaches
     * zero AND destroyed is set, the handle is released and the struct
     * freed by the last release. */
    _Atomic uint32_t                 refcount;
    _Atomic uint8_t                  destroyed;
};

struct nfs_lock_owner {
    struct nfs_client       *client;       /* borrowed */
    uint8_t                  owner[NFS4_OPAQUE_LIMIT];
    uint16_t                 owner_len;
    uint32_t                 seqid;        /* 4.0 */
    struct nfs4_replay_cache replay;       /* 4.0 only */
    struct nfs_lock_state   *states;       /* utlist via next_in_owner */
    UT_hash_handle           hh;
    evpl_mutex_t             lock;

    /* Lifetime: same refcount contract as nfs_open_owner (see above). */
    _Atomic uint32_t         refcount;
};

struct nfs_lock_state {
    struct nfs_lock_owner           *lock_owner;
    struct nfs_open_state           *open_state;
    uint32_t                         seqid;

    uint8_t                          shard;
    uint32_t                         slot_idx;
    uint32_t                         generation;

    struct chimera_vfs_open_handle  *handle;            /* +1 distinct dup */

    /* vfs_state RANGE leases held by this lock_state, one per locked
     * byte-range.  LOCK appends, LOCKU removes the matching range, and
     * lock_state_cleanup drains the remainder. */
    struct nfs4_range_lease         *range_leases;

    /* Old backend records that unbacked leases still rely on, released once
     * no lease is unbacked.  Holding them may refuse other nodes more than is
     * held here, never less.  kept_file is a reference on the file they are
     * on, set while there are any. */
    uint64_t                        *kept;
    uint32_t                         n_kept;
    struct chimera_vfs_file_state   *kept_file;

    /* LOCKs whose range claim is dispatched and not yet completed
     * (nfs_lock_state_lock_begin/_end).  Protected by lock_owner->lock.
     * While nonzero, FREE_STATEID answers NFS4ERR_DELAY rather than destroy
     * a state a LOCK is about to link a range onto, and a further LOCK cannot
     * pin: at most one LOCK carves range_leases at a time, regrant included. */
    uint32_t                         locks_inflight;

    /* Set while a LOCKU walks range_leases (nfs_lock_state_locku_begin/_end).
     * Protected by lock_owner->lock.  Excludes LOCK and LOCKU in both
     * directions: a LOCK cannot pin while it is set, and a LOCKU cannot start
     * while locks_inflight is nonzero, so a LOCK's carve and regrant never run
     * beside the walk. */
    bool                             locku_inflight;

    /* utlist LL chains.  *_in_open is rooted on open_state->locks (CLOSE
     * cascade); *_in_owner is rooted on lock_owner->states (RELEASE_LOCKOWNER
     * cascade, wired up in Phase 4). */
    struct nfs_lock_state           *next_in_open;
    struct nfs_lock_state           *next_in_owner;

    /* Linked-state flags, protected by open_state->owner->lock and
     * lock_owner->lock respectively.  Two destroyers can race (LOCKU vs the
     * expire/CLOSE cascade); the destroyed CAS makes the slot/ref phase
     * idempotent, and these flags make the LIST unlinks idempotent too --
     * without them the loser deletes an already-removed node and corrupts
     * the utlist. */
    uint8_t                          on_open_list;
    uint8_t                          on_owner_list;

    /* Set by the server-shutdown teardown (nfs_client_destroy_keep_claims)
     * before this state's lifetime reference is dropped, and read by
     * lock_state_cleanup on the last reference: the range claims of a claim
     * session are then dropped from this process without telling the VFS
     * backend, so it can keep them for the client to reclaim. */
    uint8_t                          keep_claims;

    /* As nfs_open_state.close_wait, for the releases of the ranges and read
     * by lock_state_cleanup. */
    struct chimera_vfs_release_wait *close_wait;

    _Atomic uint32_t                 refcount;
    _Atomic uint8_t                  destroyed;
};

/* Delegation recall lifecycle (cb_recall_state). */
#define NFS4_DELEG_ACTIVE    0  /* granted, no recall in progress           */
#define NFS4_DELEG_RECALLING 1  /* CB_RECALL queued/sent, awaiting return    */
#define NFS4_DELEG_RETURNED  2  /* DELEGRETURN'd or revoked; being torn down */

/*
 * An NFSv4 OPEN delegation (RFC 7530 §10).  Modeled as a cache-class claim
 * (DELEG_R/DELEG_W construct) so conflicting opens/IO from any protocol drive
 * a recall through the shared break machinery.  Created during OPEN when
 * delegations are enabled and the callback path is up; carries its own stateid
 * (slot type NFS4_SLOT_TYPE_DELEG) returned to the client and presented back
 * at DELEGRETURN.
 *
 * Lifetime: created with refcount 1 (its slot's lifetime ref).  The break_cb
 * may take a transient ref while a recall is in flight.  destroy() flips
 * `destroyed` and drops the lifetime ref; the last release frees the struct
 * after releasing the claim.
 */
struct nfs_delegation {
    struct nfs_client             *client;        /* borrowed; lists this deleg */
    uint8_t                        type;          /* OPEN_DELEGATE_READ / WRITE */

    uint8_t                        fh[NFS4_FHSIZE];
    uint16_t                       fh_len;
    uint64_t                       fh_hash;
    /* Export the file belongs to, so the (internal, unwrapped) fh above can be
     * re-wrapped to the client's on-wire form when sent in a CB_RECALL /
     * CB_GETATTR callback. */
    uint16_t                       export_id;

    /* Slot identity (decoded from stateid.other). */
    uint8_t                        shard;
    uint32_t                       slot_idx;
    uint32_t                       generation;
    uint32_t                       seqid;          /* stateid.seqid */

    /* Claim-core cache claim that backs the delegation (NFSv4 keeps its
     * hand-rolled one-deleg-per-(client,fh); the grant machinery is not
     * used).  Conflicting acquirers break it, invoking
     * nfs4_delegation_break_cb. */
    struct chimera_vfs_claim       claim;
    struct chimera_vfs_file_state *file_state;
    bool                           lease_held;

    /* An OPEN parked until the backend confirms the delegation's record.
     * open_phase says whether a break reached the delegation meanwhile. */
    struct nfs_request            *open_req;
    struct stateid4                open_stateid;
    struct chimera_vfs_thread_call open_call;
    uint8_t                        open_outcome;
    _Atomic uint8_t                open_phase;

    /*
     * RFC 7530/8881 §10.4.3 server-side change-attribute combine state.  The
     * server caches the file's NFSv4 change attribute at grant time (`sc`) and,
     * on each peer GETATTR that runs CB_GETATTR, compares the holder's reported
     * value (`cc`) against `sc`:
     *   cc == sc  -> the holder has not modified; the server returns its own
     *                LOCAL change/time_metadata/time_modify (NOT the holder's).
     *   cc != sc  -> the holder has modified; the server synthesises
     *                time_metadata/time_modify from the current time, computes a
     *                new server change value nsc >= sc + 1, returns nsc, replaces
     *                the cached sc with nsc, and guarantees each returned nsc
     *                STRICTLY exceeds the previously returned one (monotonicity).
     * `combine_lock` guards these fields, which may be read/updated from any
     * requester thread that runs a peer GETATTR against this delegation.
     */
    evpl_mutex_t           combine_lock;
    uint64_t               combine_sc;              /* cached change attr (sc) */
    uint64_t               combine_last;            /* last nsc returned to a peer */
    bool                   combine_valid;           /* sc captured at grant     */

    _Atomic uint8_t        cb_recall_state;         /* NFS4_DELEG_* */
    /* Count of CB_RECALL retransmits attempted because the client's callback
     * session was not yet usable (CB_SEQUENCE returned NFS4ERR_BADSESSION right
     * after a CREATE_SESSION, before the client finished registering the new
     * session).  Bounds the retransmit loop below the recall deadline. */
    _Atomic uint8_t        cb_recall_retries;
    /* Set when the delegation was force-revoked (recall unanswered /
     * conflicting access) rather than returned.  A revoked stateid resolves to
     * NFS4ERR_DELEG_REVOKED until the client FREE_STATEIDs it. */
    _Atomic uint8_t        revoked;

    struct nfs_delegation *next_in_client;          /* utlist on client->delegations */
    /* Single-link queue for cross-thread recall marshalling (owner thread's
     * doorbell drains it); see nfs4_callback.c. */
    struct nfs_delegation *recall_qnext;

    _Atomic uint32_t       refcount;
    _Atomic uint8_t        destroyed;
};

/*
 * pNFS layout state (NFSv4.1+), one per {client, file handle}.
 *
 * Unlike open/lock stateids, the layout stateid's seqid is advanced by the
 * SERVER on each successful LAYOUTGET and LAYOUTRETURN (RFC 8881 §12.5.3); the
 * client must echo the most recent value.  v1 tracks a single whole-file
 * layout per file and does not implement recall, so the record exists mainly
 * to mint and validate the layout stateid and to be torn down with the client.
 */
struct nfs_layout_table;

struct nfs_layout_state {
    struct nfs_client              *client; /* borrowed; client outlives the layout */
    uint8_t                         fh[NFS4_FHSIZE];
    uint16_t                        fh_len;
    uint16_t                        export_id; /* to re-wrap fh for CB_LAYOUTRECALL */
    uint32_t                        seqid; /* server-incremented layout stateid seqid */
    uint32_t                        iomode; /* current LAYOUTIOMODE4 */

    /* layouttype4 granted for this file (RFC 8881 3.3.13): flex-files, block
     * or SCSI.  CB_LAYOUTRECALL must echo it -- the client matches a recall by
     * {layout type, fh, iomode, range} and answers NFS4ERR_NOMATCHING_LAYOUT
     * otherwise.  Set by LAYOUTGET; 0 means "not yet granted". */
    uint32_t                        layout_type;

    /* Set, under the layout table's shard lock, once a recall has snapshotted
     * this holder.  A later batch of the same recall, or an overlapping recall
     * of the same file, skips it, so a holder is sent one CB_LAYOUTRECALL and
     * is never on a cb_layoutrecall_queue twice. */
    uint8_t                         recall_snapped;

    /* When that recall snapshotted it (nfs_lease_now_ns clock, set with
     * recall_snapped under the shard lock).  The lease sweeper revokes a
     * recalled layout still held two lease periods later (RFC 8881 12.5.5.2
     * lets the server revoke a layout whose recall is not honoured). */
    uint64_t                        recall_snapped_ns;

    /* CB_LAYOUTRECALL re-sends so far (the client answered NFS4ERR_DELAY or
     * the call failed); sets the delay before the next one. */
    uint32_t                        recall_retries;

    uint8_t                         shard;
    uint32_t                        slot_idx;
    uint32_t                        generation;
    /* stateid.other epoch, fixed at creation from the state table's epoch --
    * the same one OPEN, LOCK and delegation stateids carry, so generic
    * stateid validation (TEST_STATEID, FREE_STATEID) recognises the layout.
    * It is never derived from the client ID, which is an opaque identity. */
    uint32_t                        stateid_epoch;

    /* Membership in the server-wide layout table (keyed by fh): the table this
     * layout is registered in, and the next holder of the same file. */
    struct nfs_layout_table        *global_table;
    struct nfs_layout_state        *global_next;

    UT_hash_handle                  hh; /* by fh in client->layouts_by_fh */

    /* The layout's reference on the file: the open handle LAYOUTGET took, kept
     * until the layout is returned, revoked or its client torn down, so the
     * file's data lives as long as any layout does.  Registered with the VFS
     * as recallable (`recall`), so the VFS asks for it back, through
     * nfs4_layout_vfs_recall, once an unlinked file has no real open left.
     * NULL for a layout made without a VFS (the unit tests). */
    struct chimera_vfs_open_handle *handle;
    struct chimera_vfs_recallable   recall;

    /* Link on an owner thread's cb_layoutrecall_queue while a CB_LAYOUTRECALL
     * is being marshalled cross-thread (see nfs4_cb_recall_holder). */
    struct nfs_layout_state        *recall_qnext;

    _Atomic uint32_t                refcount;
    _Atomic uint8_t                 destroyed;
};

/* Refcount helpers for pinning a layout across a recall (the table snapshots
 * holders under its shard lock, then the recaller works with them unlocked). */
void nfs_layout_state_get(
    struct nfs_layout_state *st);
void nfs_layout_state_put(
    struct nfs_layout_state *st);

/*
 * Slot table.
 *
 * Each shard owns a dense slot array indexed by 24-bit slot_idx.  The slot
 * carries the state pointer, a type discriminator, and a generation counter
 * incremented on every (re)use to detect stale stateids (ABA).
 */

#define NFS4_SLOT_TYPE_FREE    0
#define NFS4_SLOT_TYPE_OPEN    1
#define NFS4_SLOT_TYPE_LOCK    2
/* A slot whose state was torn down because the owning client was purged
 * (lease expiry / reboot / DESTROY_CLIENTID).  Distinct from FREE so a stateid
 * minted by the purged client resolves to NFS4ERR_EXPIRED rather than
 * NFS4ERR_BAD_STATEID (RFC 7530 §8.1.3).  The slot is on the free list and
 * reverts to a normal type when reallocated. */
#define NFS4_SLOT_TYPE_EXPIRED 3
/* An OPEN/WRITE delegation's stateid slot. */
#define NFS4_SLOT_TYPE_DELEG   4
/* A pNFS layout's stateid slot. */
#define NFS4_SLOT_TYPE_LAYOUT  5

struct nfs_state_slot {
    void                    *state;
    uint32_t                 generation;
    uint8_t                  type;
    uint32_t                 replay_generation;
    struct nfs4_replay_cache replay;
    /* nfs_acceptor_hash of the request that created the state.  It outlives
     * the state, for a replay and for an EXPIRED mark. */
    uint64_t                 acceptor_hash;
};

struct nfs_state_shard {
    evpl_rwlock_t          lock;
    struct nfs_state_slot *slots;
    uint32_t               slots_capacity;
    uint32_t               slots_used;       /* high-water of allocated entries */
    uint32_t              *free_idx;
    uint32_t               free_count;
    uint32_t               free_capacity;
};

/* Called, outside every state lock, when a running server drops a client whose
 * claim session may have range claims in the VFS backend.  The server installs
 * it; unit tests install a counter.  `ctx` is whatever was installed with it. */
typedef void (*nfs_claim_session_end_fn)(
    void                      *ctx,
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_client         *client);

struct nfs_state_table {
    struct nfs_state_shard   shards[NFS_STATE_NUM_SHARDS];
    /* Per-server-instance epoch stamped into every stateid; see
     * nfs4_stateid.h.  Set once at nfs_state_table_init. */
    uint32_t                 epoch;
    nfs_claim_session_end_fn claim_session_end;
    void                    *claim_session_ctx;
};

/* Select backend access from the open's retained handles, including after a
 * lock was created before a later OPEN broadened its parent's access. */
static inline struct chimera_vfs_open_handle *
nfs_state_io_handle(
    void    *state,
    uint8_t  type,
    uint32_t access)
{
    struct nfs_open_state *open;

    if (!state) {
        return NULL;
    }
    if (type == NFS4_SLOT_TYPE_OPEN) {
        open = state;
    } else if (type == NFS4_SLOT_TYPE_LOCK) {
        open = ((struct nfs_lock_state *) state)->open_state;
    } else {
        return NULL;
    }
    if (access == OPEN4_SHARE_ACCESS_READ && open->handle &&
        open->handle->access_mode == CHIMERA_VFS_ACCESS_MODE_WO &&
        open->handle_superseded) {
        return open->handle_superseded;
    }
    return open->handle;
} /* nfs_state_io_handle */

/*
 * A client registers with one credential and may send its file operations with
 * another: a host with a keytab registers under Kerberos and then uses AUTH_SYS
 * on a sec=sys mount, and a host without one registers under AUTH_SYS while its
 * users have tickets.  So a request with no acceptor is not one with a wrong
 * acceptor.  NULL and "" both mean none.
 */

/* May a request under `acceptor` manage a record created under `rec_acceptor`,
 * that is create, bind, change or destroy its sessions, or destroy it?  These
 * use the credential the client registered with. */
static inline bool
nfs_acceptor_may_manage(
    const char *rec_acceptor,
    const char *acceptor)
{
    return rec_acceptor[0] == '\0' ||
           strcmp(rec_acceptor, acceptor ? acceptor : "") == 0;
} /* nfs_acceptor_may_manage */

/* May it use the record, that is send operations on its sessions or name its
 * client id?  Only another acceptor is refused. */
static inline bool
nfs_acceptor_may_use(
    const char *rec_acceptor,
    const char *acceptor)
{
    return !acceptor || acceptor[0] == '\0' ||
           nfs_acceptor_may_manage(rec_acceptor, acceptor);
} /* nfs_acceptor_may_use */

/*
 * What a request presents a stateid under.
 *
 * On 4.1 and later the session names the client, and a stateid is usable only
 * by the client it was issued to (RFC 8881 8.2.4).  A 4.0 request names no
 * client, so what is left to compare is its acceptor with that of the request
 * that created the state: they must be equal, and none equals only none.
 */
struct nfs_state_scope {
    const char              *acceptor;
    bool                     has_session;    /* 4.1 and later */
    const struct nfs_client *session_client; /* with has_session */
};

static inline struct nfs_client *
nfs_state_owner_client(
    void   *state,
    uint8_t type)
{
    switch (type) {
        case NFS4_SLOT_TYPE_OPEN:
            return ((struct nfs_open_state *) state)->owner->client;
        case NFS4_SLOT_TYPE_LOCK:
            return ((struct nfs_lock_state *) state)->lock_owner->client;
        case NFS4_SLOT_TYPE_DELEG:
            return ((struct nfs_delegation *) state)->client;
        case NFS4_SLOT_TYPE_LAYOUT:
            return ((struct nfs_layout_state *) state)->client;
        default:
            return NULL;
    } // switch
} /* nfs_state_owner_client */

/*
 * A stateid belongs to the client that created it, so it designates no state
 * for any other client and using it from one is NFS4ERR_BAD_STATEID -- RFC
 * 8881 15.1.5.2 defines that error as "a stateid does not properly designate
 * any valid state", which is exactly this case.  NFS4ERR_ACCESS would be
 * wrong twice over: it claims the caller lacks permission on the object, and
 * it sends the client into permission recovery when the state-recovery path
 * (RFC 8881 8.2.4 / 8.4) is the one that applies.
 *
 * `client` is NULL on 4.0, where a COMPOUND carries no identity of its own:
 * the stateid is the only client binding, so there is nothing to compare it
 * against and the check does not apply.
 */
static inline nfsstat4
nfs_state_check_client(
    void              *state,
    uint8_t            type,
    struct nfs_client *client)
{
    struct nfs_client *owner = nfs_state_owner_client(state, type);

    if (!owner) {
        return NFS4ERR_BAD_STATEID;
    }

    if (!client) {
        return NFS4_OK;
    }

    if (owner != client) {
        return NFS4ERR_BAD_STATEID;
    }

    return NFS4_OK;
} /* nfs_state_check_client */

static inline bool
nfs_open_state_check_principal(
    const struct nfs_open_state *state,
    uint32_t                     flavor,
    const char                  *machinename,
    uint32_t                     machinename_len)
{
    if (state->principal_flavor != flavor ||
        state->principal_machinename_len != machinename_len) {
        return false;
    }

    if (machinename_len == 0) {
        return true;
    }

    return machinename &&
           memcmp(state->principal_machinename, machinename,
                  machinename_len) == 0;
} /* nfs_open_state_check_principal */

/*
 * Validate a stateid that authorizes I/O against a given filehandle.
 *
 * Returns NFS4ERR_BAD_STATEID unless `state` names an open (directly, or the
 * open a lock state is anchored to) of the object `fh` names -- required by
 * RFC 7530 sec 9.1.4.3 / RFC 8881 sec 8.2.4 -- and NFS4ERR_OPENMODE if that
 * open does not carry `want_access` (an OPEN4_SHARE_ACCESS_* bit).
 *
 * The filehandle half matters beyond conformance: any access check the server
 * makes against the current filehandle is only meaningful if the operation
 * actually acts on that filehandle.  An op that instead mutated some other
 * handle carried by its stateid would slip past such a check entirely.  The
 * per-export read-only gate (nfs4_rofs_gate) is exactly such a check, and
 * relies on this one to stay a dispatch-time decision.
 *
 * Delegation and layout stateids are rejected rather than misinterpreted:
 * neither carries an open_state, and callers that support them (see WRITE)
 * must handle them before calling this.
 */
static inline nfsstat4
nfs_state_check_access_for_fh(
    void          *state,
    uint8_t        type,
    const uint8_t *fh,
    uint32_t       fh_len,
    uint32_t       want_access)
{
    const struct nfs_open_state *open_state;

    switch (type) {
        case NFS4_SLOT_TYPE_OPEN:
            open_state = state;
            break;
        case NFS4_SLOT_TYPE_LOCK:
            open_state = ((struct nfs_lock_state *) state)->open_state;
            break;
        default:
            return NFS4ERR_BAD_STATEID;
    } /* switch */

    if (!open_state ||
        open_state->fh_len != fh_len ||
        memcmp(open_state->fh, fh, fh_len) != 0) {
        return NFS4ERR_BAD_STATEID;
    }

    if ((open_state->share_access & want_access) == 0) {
        return NFS4ERR_OPENMODE;
    }

    return NFS4_OK;
} /* nfs_state_check_access_for_fh */

/* A stateid that authorizes a mutation of the current filehandle. */
static inline nfsstat4
nfs_state_check_write_for_fh(
    void          *state,
    uint8_t        type,
    const uint8_t *fh,
    uint32_t       fh_len)
{
    return nfs_state_check_access_for_fh(state, type, fh, fh_len,
                                         OPEN4_SHARE_ACCESS_WRITE);
} /* nfs_state_check_write_for_fh */

/* A stateid that authorizes reading a given filehandle -- COPY's source, which
 * is the SAVED filehandle rather than the current one. */
static inline nfsstat4
nfs_state_check_read_for_fh(
    void          *state,
    uint8_t        type,
    const uint8_t *fh,
    uint32_t       fh_len)
{
    return nfs_state_check_access_for_fh(state, type, fh, fh_len,
                                         OPEN4_SHARE_ACCESS_READ);
} /* nfs_state_check_read_for_fh */

/*
 * Judge a delegation stateid presented for I/O on the filehandle `fh`.
 *
 * A delegation stateid is what a Linux client sends for READ, WRITE,
 * SETATTR, READ_PLUS, ALLOCATE, DEALLOCATE and COPY while it holds a
 * delegation on the file and no POSIX lock (nfs4_select_rw_stateid falls
 * back to it before the open stateid; nfs4_do_setattr copies it for every
 * SETATTR under a write delegation).  It carries no open handle, so the
 * callers that accept it open the filehandle on the fly; this check is what
 * they share.  It is deliberately separate from nfs_state_check_access_for_fh,
 * which must keep answering NFS4ERR_BAD_STATEID for a delegation on behalf of
 * the callers that cannot open on the fly (a delegation carries no
 * open_state, and reading one as such was a type confusion).
 *
 * Returns NFS4ERR_BAD_STATEID when the delegation is on another file (it
 * designates no state for this one), NFS4ERR_OPENMODE when `want_access`
 * carries the WRITE bit and the delegation is a read delegation (it grants
 * no write, exactly as a read-only open), and NFS4_OK otherwise.  Either
 * delegation type grants a read.
 */
static inline nfsstat4
nfs_delegation_check_io_for_fh(
    const struct nfs_delegation *deleg,
    const uint8_t               *fh,
    uint32_t                     fh_len,
    uint32_t                     want_access)
{
    if (deleg->fh_len != fh_len ||
        memcmp(deleg->fh, fh, fh_len) != 0) {
        return NFS4ERR_BAD_STATEID;
    }

    if ((want_access & OPEN4_SHARE_ACCESS_WRITE) &&
        deleg->type != OPEN_DELEGATE_WRITE) {
        return NFS4ERR_OPENMODE;
    }

    return NFS4_OK;
} /* nfs_delegation_check_io_for_fh */

/*
 * Public API.
 */

SYMBOL_EXPORT void nfs_state_table_init(
    struct nfs_state_table *table,
    uint16_t                node_id);
SYMBOL_EXPORT void nfs_state_table_free(
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* An acceptor as a state and its slot keep it: 0 for none. */
SYMBOL_EXPORT uint64_t nfs_acceptor_hash(
    const char *acceptor);

/* Allocate a slot for state created by a request whose acceptor hashes to
 * `acceptor_hash`, returning shard / slot_idx / generation.  Caller fills in
 * the state pointer via nfs_state_table_install. */
SYMBOL_EXPORT int nfs_state_table_alloc(
    struct nfs_state_table *table,
    uint8_t                 type,
    uint64_t                acceptor_hash,
    uint8_t                *out_shard,
    uint32_t               *out_slot_idx,
    uint32_t               *out_generation);

/* Install a state pointer into a pre-allocated slot. */
SYMBOL_EXPORT void nfs_state_table_install(
    struct nfs_state_table *table,
    uint8_t                 shard,
    uint32_t                slot_idx,
    uint8_t                 type,
    void                   *state);

/* Release a slot back to the pool (advances generation, clears type). */
SYMBOL_EXPORT void nfs_state_table_free_slot(
    struct nfs_state_table *table,
    uint8_t                 shard,
    uint32_t                slot_idx);

/* Like free_slot but marks the slot EXPIRED (client purged); see
 * NFS4_SLOT_TYPE_EXPIRED. */
SYMBOL_EXPORT void nfs_state_table_expire_slot(
    struct nfs_state_table *table,
    uint8_t                 shard,
    uint32_t                slot_idx);

/* Hot-path lookup + ref.  Returns NFS4_OK with the state pointer and type
 * filled in, having bumped refcount.  Caller must invoke
 * nfs_state_table_release() when done.  On error returns NFS4ERR_BAD_STATEID
 * or NFS4ERR_STALE_STATEID and leaves the outputs untouched. */
SYMBOL_EXPORT nfsstat4 nfs_state_table_acquire(
    struct nfs_state_table *table,
    const struct stateid4  *sid,
    uint8_t                 want_type,                     /* 0 = ANY */
    void                  **out_state,
    uint8_t                *out_type);

/* nfs_state_table_acquire for a stateid a request presented.  State outside
 * `scope` does not exist for the request: the answer is
 * NFS4ERR_BAD_STATEID, with no reference taken and no lease renewed.  The
 * compare runs under the shard lock the lookup holds anyway and takes no
 * other.  The plain acquire is for stateids the server made up itself. */
SYMBOL_EXPORT nfsstat4 nfs_state_table_acquire_scoped(
    struct nfs_state_table       *table,
    const struct nfs_state_scope *scope,
    const struct stateid4        *sid,
    uint8_t                       want_type,               /* 0 = ANY */
    void                        **out_state,
    uint8_t                      *out_type);

/* Lookup a replay tombstone left by a just-destroyed state slot.  This is
 * intentionally narrow: NFSv4.0 CLOSE retransmits can arrive after the
 * original CLOSE invalidated the stateid, but must still receive the cached
 * owner-seqid reply.  Only a request under the acceptor of the open gets it. */
SYMBOL_EXPORT nfsstat4 nfs_state_table_lookup_replay(
    struct nfs_state_table       *table,
    const struct nfs_state_scope *scope,
    const struct stateid4        *sid,
    uint32_t                      op,
    uint32_t                      seqid,
    struct nfs4_replay_cache     *out_replay);

/* Drop the ref taken by acquire.  If this was the last ref and the state has
 * been marked destroyed, performs cleanup (releases the VFS handle, frees
 * the struct). */
SYMBOL_EXPORT void nfs_state_table_release(
    struct nfs_state_table    *table,
    void                      *state,
    uint8_t                    type,
    struct chimera_vfs_thread *vfs_thread);

/* Validate without acquiring: the slot the stateid names is live and of the
 * current generation.  Says nothing about whose state it is or which seqid was
 * presented. */
SYMBOL_EXPORT nfsstat4 nfs_state_table_validate(
    struct nfs_state_table *table,
    const struct stateid4  *sid);

/*
 * TEST_STATEID's verdict on one stateid (RFC 8881 §18.48.3): the status the
 * stateid would draw if `client`, the client of the current session, used it
 * in an operation.  Beyond nfs_state_table_validate this refuses another
 * client's stateid (NFS4ERR_BAD_STATEID) and judges the presented seqid
 * (NFS4ERR_OLD_STATEID for a superseded one, NFS4ERR_BAD_STATEID for one never
 * issued).  Takes no reference and renews no lease.  A NULL `client` skips the
 * ownership test.
 */
SYMBOL_EXPORT nfsstat4 nfs_state_table_test(
    struct nfs_state_table *table,
    const struct stateid4  *sid,
    struct nfs_client      *client);

/*
 * Lifecycle API for client / owner / state objects.  Phase 2 callers use
 * these in place of the old session-slot allocator.
 */

SYMBOL_EXPORT struct nfs_client *
nfs_client_alloc(
    uint64_t    client_id,
    const void *owner_string,
    uint16_t    owner_len,
    uint64_t    verifier,
    uint8_t     minor);

/* The claim session id of a client: a hash of its owner string and verifier,
 * never zero.  nfs_client_alloc and the reclaim-complete hook both derive it
 * here, so the id a client was given and the id its record names agree. */
SYMBOL_EXPORT uint64_t
nfs_claim_session_id(
    const char *owner,
    uint32_t    owner_len,
    uint64_t    verifier);

/* Give a new state client the scope of its record, before publishing it. */
SYMBOL_EXPORT void
nfs_client_set_scope(
    struct nfs_client *client,
    const char        *acceptor);

/* Reference counting.  nfs_client_alloc returns the client with the one
 * reference its nfs4_client record owns, which nfs_client_destroy drops.  Each
 * session that names the client in client_unified holds another, so a request
 * still running on a session never reads a freed client.  The last put frees
 * the struct.  Both tolerate NULL; get returns its argument so a field can
 * take the reference in one assignment. */
SYMBOL_EXPORT struct nfs_client *
nfs_client_get(
    struct nfs_client *client);

SYMBOL_EXPORT void
nfs_client_put(
    struct nfs_client *client);

/* Tear down everything underneath a client (owners → states → locks),
 * releasing every dup'd VFS handle via vfs_thread, mark it expired, and drop
 * the record's reference; the struct is freed once no session names it.
 * Call once per client; safe on a fully-empty client. */
SYMBOL_EXPORT void
nfs_client_destroy(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread,
    bool                       synchronous);

/* The server-shutdown form of nfs_client_destroy: synchronous, and the range
 * claims of a claim session are not released through the VFS backend
 * (chimera_vfs_claim_release_keep).  Only nfs4_client_table_destroy_unified
 * calls it. */
SYMBOL_EXPORT void
nfs_client_destroy_keep_claims(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* Expire all state underneath a client, but keep the client record itself as
 * an expired tombstone so later clientid operations can return EXPIRED. */
SYMBOL_EXPORT void
nfs_client_expire_state(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* Find an existing open_owner under `client` by byte-string, or create one.
 * Sets *out_created = true if a new one was allocated.  Returns the owner with
 * one caller-owned reference held (taken under client->lock); the caller must
 * release it with nfs_open_owner_put() when done, or transfer it onto a request
 * that borrows the owner across an async VFS round-trip. */
SYMBOL_EXPORT struct nfs_open_owner *
nfs_open_owner_find_or_create(
    struct nfs_client *client,
    const void        *owner_bytes,
    uint16_t           owner_len,
    bool              *out_created);

/* Like nfs_open_owner_find_or_create, but if the owner is not published and
 * `adopt` is non-NULL, re-publishes `adopt` (a still-pinned owner that a
 * mid-flight lease sweep unpublished) instead of creating a fresh struct, so
 * 4.0 seqid/replay state stays on a single object.  The caller must
 * hold a reference on `adopt`.  Returns the owner with one caller-owned
 * reference held, exactly like find_or_create. */
SYMBOL_EXPORT struct nfs_open_owner *
nfs_open_owner_find_or_adopt(
    struct nfs_client     *client,
    struct nfs_open_owner *adopt,
    const void            *owner_bytes,
    uint16_t               owner_len,
    bool                  *out_created);

/* Refcount helpers for pinning an open_owner across an async operation that
 * borrowed it, so the lease sweeper cannot free it out from under an in-flight
 * request.  get() bumps; put() drops and, on the last reference,
 * destroys the lock and frees the struct.  Both abort on underflow /
 * get-after-free, matching the sibling state objects. */
SYMBOL_EXPORT void
nfs_open_owner_get(
    struct nfs_open_owner *owner);
SYMBOL_EXPORT void
nfs_open_owner_put(
    struct nfs_open_owner *owner);

/* Find an existing open_state on `owner` whose FH matches.  Returns NULL if
 * none.  The returned state holds a reference which the caller must drop with
 * nfs_state_table_release(..., NFS4_SLOT_TYPE_OPEN, ...). */
SYMBOL_EXPORT struct nfs_open_state *
nfs_open_owner_find_state(
    struct nfs_open_owner *owner,
    const uint8_t         *fh,
    uint16_t               fh_len);

/* Create a new open_state under `owner`.  `handle_dup` must already be a
 * dup'd reference (caller invoked chimera_vfs_dup_handle).  Allocates a slot
 * in `table` and writes the encoded stateid to `out_stateid`.
 *
 * Installation is serialized against client teardown under client->lock:
 * returns NULL (nothing installed; the caller still owns `handle_dup` and
 * typically fails the OPEN with NFS4ERR_EXPIRED) if the owner was already
 * unpublished by lease expiry, or if the owner has an open_state for the file
 * already.
 *
 * The returned state has refcount = 1 (its lifetime ref) and holds its own
 * pin on the owner. */
SYMBOL_EXPORT struct nfs_open_state *
nfs_open_state_create(
    struct nfs_open_owner          *owner,
    uint32_t                        principal_flavor,
    const char                     *principal_machinename,
    uint32_t                        principal_machinename_len,
    const char                     *acceptor,
    const uint8_t                  *fh,
    uint16_t                        fh_len,
    uint32_t                        share_access,
    uint32_t                        share_deny,
    struct chimera_vfs_open_handle *handle_dup,
    struct nfs_state_table         *table,
    struct stateid4                *out_stateid);

/* As nfs_open_state_create, with share_pending set before the state is
 * published: the OPEN that creates it has not yet confirmed its cross-node
 * share record, so a same-owner OPEN that finds it must not coalesce yet.
 * `exists` is set when NULL is returned because the owner has an open_state for
 * the file already: the caller looks it up and joins it. */
SYMBOL_EXPORT struct nfs_open_state *
nfs_open_state_create_pending(
    struct nfs_open_owner          *owner,
    uint32_t                        principal_flavor,
    const char                     *principal_machinename,
    uint32_t                        principal_machinename_len,
    const char                     *acceptor,
    const uint8_t                  *fh,
    uint16_t                        fh_len,
    uint32_t                        share_access,
    uint32_t                        share_deny,
    struct chimera_vfs_open_handle *handle_dup,
    struct nfs_state_table         *table,
    struct stateid4                *out_stateid,
    bool                           *exists);

/* Pin a live open_state across an async operation.  Release the reference with
 * nfs_state_table_release(..., NFS4_SLOT_TYPE_OPEN, ...). */
SYMBOL_EXPORT void
nfs_open_state_get(
    struct nfs_open_state *state);

/* RFC 7530 §9.10 share-mode conflict check.  Walks every open_owner
 * on `client` other than `requesting_owner` looking for a state on
 * `fh`.  Returns NFS4ERR_SHARE_DENIED if any peer state has access bits
 * the new OPEN is trying to deny (or vice versa), else NFS4_OK.
 *
 * NOTE: there is a brief TOCTOU window between this check returning OK
 * and the subsequent nfs_open_state_create()/_coalesce() call -- a
 * concurrent OPEN from a different owner against the same fh could
 * slip in.  In practice this requires two distinct clients/owners
 * racing on the same file within microseconds.  The common-case
 * Windows-via-NFS / Samba-on-NFS workload is correctly served. */
SYMBOL_EXPORT nfsstat4
nfs_client_check_share_conflict(
    struct nfs_client     *client,
    struct nfs_open_owner *requesting_owner,
    const uint8_t         *fh,
    uint16_t               fh_len,
    uint32_t               requested_access,
    uint32_t               requested_deny);

/* Check whether I/O through `requesting_state` conflicts with another
 * open_owner's deny bits on the same file.  Returns NFS4ERR_LOCKED for
 * denied READ/WRITE operations, as required by RFC 7530 §16.25. */
SYMBOL_EXPORT nfsstat4
nfs_open_state_check_io_denied(
    struct nfs_open_state *requesting_state,
    uint32_t               requested_access);

SYMBOL_EXPORT nfsstat4
nfs_client_check_io_denied(
    struct nfs_client     *client,
    struct nfs_open_owner *requesting_owner,
    const uint8_t         *fh,
    uint16_t               fh_len,
    uint32_t               requested_access);

/* True if `client` holds any open state keyed by `fh` (i.e. it has this file
 * open).  Used to keep a filehandle valid after its last link is removed
 * while an open still references the inode (RFC 7530 §16.26.5). */
SYMBOL_EXPORT bool
nfs_client_has_open_state_for_fh(
    struct nfs_client *client,
    const uint8_t     *fh,
    uint16_t           fh_len);

/* True if `client` holds any leased state -- opens, locks, delegations or
 * layouts.  DESTROY_CLIENTID must return NFS4ERR_CLIENTID_BUSY while it does
 * (RFC 8881 §18.50.3).  Note this looks past the open/lock-owner hashes to the
 * state they contain: an owner record outlives its last CLOSE. */
SYMBOL_EXPORT bool
nfs_client_has_leased_state(
    struct nfs_client *client);

/* One bit identifying a (share_access, share_deny) OPEN event for
 * nfs_open_state.share_combos.  access and deny are each 2-bit masks. */
static inline uint16_t
nfs_open_combo_bit(
    uint32_t share_access,
    uint32_t share_deny)
{
    return (uint16_t) (1u << (((share_access & 0x3) << 2) | (share_deny & 0x3)));
} /* nfs_open_combo_bit */

/* RFC 7530 §16.19.4: is (share_access, share_deny) expressible as the union
 * of some subset of the OPEN events recorded in `combos`?  Equivalently, the
 * OR of every recorded event that fits jointly within the target equals the
 * target (a subset that excluded a fitting event could only fall short). */
static inline bool
nfs_open_downgrade_expressible(
    uint16_t combos,
    uint32_t share_access,
    uint32_t share_deny)
{
    uint32_t acc = 0, den = 0;

    for (uint32_t a = 0; a <= 3; a++) {
        for (uint32_t d = 0; d <= 3; d++) {
            if ((combos & (1u << ((a << 2) | d))) &&
                (a & ~share_access) == 0 &&
                (d & ~share_deny) == 0) {
                acc |= a;
                den |= d;
            }
        }
    }
    return acc == share_access && den == share_deny;
} /* nfs_open_downgrade_expressible */

/* Re-open: merge share bits onto an existing state, bump its seqid, and
 * write the (now-updated) stateid to `out_stateid`. */
SYMBOL_EXPORT void
nfs_open_state_coalesce(
    struct nfs_open_state  *state,
    uint32_t                share_access,
    uint32_t                share_deny,
    struct nfs_state_table *table,
    struct stateid4        *out_stateid);

/* Mark a state for destruction and drop the lifetime ref.  Any walks
 * already holding an acquire-ref will complete their work; the actual
 * cleanup (VFS release, struct free) happens on the last release. */
SYMBOL_EXPORT void
nfs_open_state_destroy(
    struct nfs_open_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* CLOSE: destroy the open state, then drop the acquire ref the caller holds.
 * The caller also holds the owner's lock, which this releases: no OPEN may join
 * the state between the check of the stateid and its end.
 * The backend releases of the open and of its lock states are counted against
 * `wait`, including those made later, when another request drops the last
 * reference to one of the states. */
SYMBOL_EXPORT void
nfs_open_state_close(
    struct nfs_open_state           *state,
    struct nfs_state_table          *table,
    struct chimera_vfs_thread       *vfs_thread,
    struct chimera_vfs_release_wait *wait);

/* Lock-owner / lock-state equivalents.  find_or_create returns the lock_owner
* with one caller-owned reference held (see nfs_open_owner_find_or_create). */
SYMBOL_EXPORT struct nfs_lock_owner *
nfs_lock_owner_find_or_create(
    struct nfs_client *client,
    const void        *owner_bytes,
    uint16_t           owner_len,
    bool              *out_created);

SYMBOL_EXPORT void
nfs_lock_owner_get(
    struct nfs_lock_owner *owner);
SYMBOL_EXPORT void
nfs_lock_owner_put(
    struct nfs_lock_owner *owner);

/* Create a lock_state linking `lock_owner` and `open_state`.  Installation is
 * serialized against client teardown under client->lock: if the lock_owner
 * was already unpublished by lease expiry, or the open_state destroyed,
 * returns NULL (caller fails the LOCK, typically NFS4ERR_EXPIRED) instead of
 * installing state no teardown path would ever visit.  On success
 * the state holds its own pin on the lock_owner. */
SYMBOL_EXPORT struct nfs_lock_state *
nfs_lock_state_create(
    struct nfs_lock_owner          *lock_owner,
    struct nfs_open_state          *open_state,
    struct chimera_vfs_open_handle *handle_dup,
    struct nfs_state_table         *table,
    struct stateid4                *out_stateid);

SYMBOL_EXPORT void
nfs_lock_state_destroy(
    struct nfs_lock_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* Pin `state` for a LOCK whose range claim is about to be dispatched, so a
 * concurrent FREE_STATEID cannot destroy it before the LOCK completes.  The
 * pin covers the whole LOCK, regrant included.  Returns false, and takes no
 * pin, if the state is being torn down or a LOCKU is walking it.  Every
 * successful begin is paired with one nfs_lock_state_lock_end. */
SYMBOL_EXPORT bool
nfs_lock_state_lock_begin(
    struct nfs_lock_state *state);

SYMBOL_EXPORT void
nfs_lock_state_lock_end(
    struct nfs_lock_state *state);

/* Gate `state` for a LOCKU's walk of range_leases.  Returns false, and takes
 * no gate, while a LOCK holds a pin on it: the LOCK's carve and regrant run
 * under that pin.  Every successful begin is paired with one
 * nfs_lock_state_locku_end. */
SYMBOL_EXPORT bool
nfs_lock_state_locku_begin(
    struct nfs_lock_state *state);

SYMBOL_EXPORT void
nfs_lock_state_locku_end(
    struct nfs_lock_state *state);

/* Drop a LOCK's acquire ref on `state` when the LOCK establishes no lock (a
 * refused nfs_lock_state_lock_begin, DENIED, or an INVAL / RESOURCE failure).
 * If this LOCK `created` the state, it is torn down first, through
 * nfs_lock_state_free, unless another LOCK has pinned it or linked a range
 * onto it since.  Safe when a CLOSE, expiry or FREE_STATEID teardown has
 * already dropped the lifetime ref. */
SYMBOL_EXPORT void
nfs_lock_state_lock_abandon(
    struct nfs_lock_state     *state,
    bool                       created,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* FREE_STATEID of a lock stateid presented with `sid_seqid` (RFC 8881
 * 18.38).  Decided under lock_owner->lock, in this order: a state already
 * being torn down is NFS4ERR_BAD_STATEID; a superseded or never-issued seqid
 * is NFS4ERR_OLD_STATEID / NFS4ERR_BAD_STATEID (8.2.2, 0 means current); a
 * LOCK in flight is NFS4ERR_DELAY; held ranges are NFS4ERR_LOCKS_HELD.
 * Otherwise the state is destroyed and NFS4_OK returned.  The caller holds
 * an acquire ref on `state` and drops it afterwards. */
SYMBOL_EXPORT nfsstat4
nfs_lock_state_free(
    struct nfs_lock_state     *state,
    uint32_t                   sid_seqid,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* Create a delegation for `client` on `fh` of type OPEN_DELEGATE_READ/WRITE.
 * Allocates a NFS4_SLOT_TYPE_DELEG slot, links the deleg onto the client, and
 * writes the encoded stateid to `out_stateid`.  The backing cache claim is
 * the caller's responsibility (so the break_cb closure is wired before the
 * claim becomes visible to conflicting acquirers).  Returns refcount-1, or
 * NULL when the client has been torn down. */
SYMBOL_EXPORT struct nfs_delegation *
nfs_delegation_create(
    struct nfs_client      *client,
    const char             *acceptor,
    uint8_t                 deleg_type,
    const uint8_t          *fh,
    uint16_t                fh_len,
    uint64_t                fh_hash,
    uint16_t                export_id,
    struct nfs_state_table *table,
    struct stateid4        *out_stateid);

/* Mark a delegation destroyed, unlink it from its client, free its slot, and
 * release the backing claim on the last ref.  Idempotent. */
SYMBOL_EXPORT void
nfs_delegation_destroy(
    struct nfs_delegation     *deleg,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* Like nfs_delegation_destroy, for a server shutdown: when the claim belongs
 * to a claim session on a module that keeps claims, the claim is dropped from
 * this process and the module is not told. */
SYMBOL_EXPORT void
nfs_delegation_destroy_keep(
    struct nfs_delegation     *deleg,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* The phases of a delegation whose record the backend has not yet confirmed.
 * The client has no stateid for it until the OPEN replies, so a break that
 * arrives in PENDING must not send a recall: it moves the phase to BROKEN
 * and the OPEN then declines the delegation. */
#define NFS4_DELEG_OPEN_NONE    0
#define NFS4_DELEG_OPEN_PENDING 1
#define NFS4_DELEG_OPEN_BROKEN  2

/* How a new delegation is confirmed by the backend behind its file. */
enum chimera_nfs4_confirm {
    CHIMERA_NFS4_CONFIRM_DONE,    /* nothing to wait for: grant now */
    CHIMERA_NFS4_CONFIRM_PENDING, /* cb fires once, on any thread */
    CHIMERA_NFS4_CONFIRM_REFUSED, /* no delegation on this file */
};

SYMBOL_EXPORT enum chimera_nfs4_confirm
chimera_nfs4_deleg_confirm(
    struct chimera_vfs_thread     *vfs_thread,
    struct chimera_vfs_state      *vfs_state,
    struct chimera_vfs_file_state *file_state,
    struct nfs_delegation         *deleg,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data);

/* A write OPEN fires the WRITE trigger on the file: read delegations are
 * recalled, the opener's own included.  A read-only OPEN fires nothing. */
SYMBOL_EXPORT void
chimera_nfs4_open_fire_write_trigger(
    struct chimera_vfs_state             *vfs_state,
    const struct chimera_vfs_open_handle *handle,
    const struct chimera_claim_owner     *owner,
    uint8_t                               granted);

/* The two halves of an OPEN on a backend with a token.  cover_start parks the
 * OPEN until the token covers its access (the handle is the +1 reference the
 * VFS open returned; the parent handle stays on req->handle); the wait's answer
 * then runs install_and_finish, or answers and releases both handles.
 * install_and_finish is the tail the OPEN also runs without a wait. */
SYMBOL_EXPORT void
chimera_nfs4_open_cover_start(
    struct nfs_request             *req,
    struct chimera_vfs_open_handle *handle,
    const struct chimera_vfs_attrs *attr,
    bool                            file_created);

SYMBOL_EXPORT void
chimera_nfs4_open_install_and_finish(
    struct nfs_request *req);

/* Start reclaiming the delegation a CLAIM_PREVIOUS names.  `flags` are the VFS
 * open flags the OPEN goes on with.  Returns true when the OPEN is parked or
 * ended, false when there is no delegation to reclaim. */
SYMBOL_EXPORT bool
chimera_nfs4_open_reclaim_begin(
    struct nfs_request *req,
    unsigned int        flags);

/* True when an OPEN adds write access to an open state that held `held`. */
SYMBOL_EXPORT bool
chimera_nfs4_open_adds_write(
    uint32_t held_share_access,
    uint32_t share_access);

/* True while the OPEN that created `deleg` has not yet queued its reply: the
 * client has no stateid for it, so no recall may name it. */
SYMBOL_EXPORT bool
chimera_nfs4_deleg_open_unsent(
    struct nfs_delegation *deleg);

/* A break reached `deleg`.  True when it was swallowed because the OPEN reply
 * is still to be sent: no recall is due, the OPEN declines the delegation. */
SYMBOL_EXPORT bool
chimera_nfs4_deleg_break_pending(
    struct nfs_delegation *deleg);

/* The backend answered `outcome` for a pending delegation.  Returns the
 * outcome the OPEN acts on: GRANTED only when the delegation is still whole
 * (no break, revoke or destroy since the ask).  Does not end the pending
 * phase: the reply is not out yet. */
SYMBOL_EXPORT uint8_t
chimera_nfs4_deleg_settle(
    struct nfs_delegation *deleg,
    uint8_t                outcome);

/* The OPEN reply is being queued: end the pending phase.  True when a break
 * reached the delegation since the ask, so the reply must decline it. */
SYMBOL_EXPORT bool
chimera_nfs4_deleg_open_end(
    struct nfs_delegation *deleg);

/* What an OPEN that reclaims a delegation does with the backend's answer. */
enum chimera_nfs4_reclaim_action {
    CHIMERA_NFS4_RECLAIM_LIVE,      /* hand the delegation back as it is */
    CHIMERA_NFS4_RECLAIM_RECALL,    /* hand it back with the recall flag */
    CHIMERA_NFS4_RECLAIM_DELAY      /* answer NFS4ERR_DELAY, the client retries */
};

/* Ask the backend to confirm the reclaimed delegation's record before any
 * token.  `cb` fires once, on `vfs_thread`.  The claim must be linked and have
 * reclaim_first set. */
SYMBOL_EXPORT void
chimera_nfs4_deleg_reclaim(
    struct chimera_vfs_thread     *vfs_thread,
    struct chimera_vfs_state      *vfs_state,
    struct chimera_vfs_file_state *file_state,
    struct nfs_delegation         *deleg,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data);

/* Map the backend's answer to what the OPEN does.  A refusal arms the recall
 * clock.  A grant for a delegation that was broken meanwhile is a recall with
 * the record still held; one that was revoked or destroyed is a delay. */
SYMBOL_EXPORT enum chimera_nfs4_reclaim_action
chimera_nfs4_deleg_reclaim_settle(
    struct nfs_delegation *deleg,
    uint8_t                outcome);

/* The cover wait for the token ended with `cover`.  OK: live.  Anything else:
 * the record is released with the ordinary release, the claim stays linked,
 * and the delegation is handed back with the recall flag. */
SYMBOL_EXPORT enum chimera_nfs4_reclaim_action
chimera_nfs4_deleg_reclaim_covered(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_delegation     *deleg,
    enum chimera_vfs_error     cover);

/* A reclaimed delegation was broken while its OPEN was pending: it is handed
 * back with the recall flag; the record stays held and the revoke clock runs. */
SYMBOL_EXPORT void
chimera_nfs4_deleg_reclaim_broken(
    struct nfs_delegation *deleg);

/* Claim revoked_cb for delegation claims; marks the delegation revoked. */
SYMBOL_EXPORT void
nfs_delegation_revoked_cb(
    struct chimera_vfs_claim *claim,
    void                     *private_data);

/* Take a reference on a delegation only while it has one.  False means its
 * last reference was dropped and its cleanup is under way.  Takes no lock. */
SYMBOL_EXPORT bool
nfs_delegation_try_get(
    struct nfs_delegation *deleg);

/* Claim hold_cb / unhold_cb for delegation claims (private_data is the
 * delegation).  The hold is a try-get; the unhold is the matching release, and
 * when it is the last reference of a destroyed delegation it runs the cleanup
 * with the VFS state it is given. */
SYMBOL_EXPORT bool
nfs_delegation_hold(
    struct chimera_vfs_claim *claim,
    void                     *private_data);

SYMBOL_EXPORT void
nfs_delegation_unhold(
    struct chimera_vfs_state *state,
    struct chimera_vfs_claim *claim,
    void                     *private_data);

/* Claim is_alive_cb for a claim owned by an nfs_client (private_data is the
 * struct nfs_client *).  Reports the client dead while it is in courtesy state
 * (lease lapsed), so a conflicting acquire reclaims the claim on demand. */
SYMBOL_EXPORT bool
nfs_client_lease_alive(
    const struct chimera_vfs_claim *claim,
    void                           *private_data);

/* Claim revoked_cb for an nfs_client's lock/share claims (private_data is
 * the struct nfs_client *).  Flags the courtesy client reclaimed so the lease
 * sweep tears it down (its stateids then report NFS4ERR_EXPIRED). */
SYMBOL_EXPORT void
nfs_client_lease_revoked_cb(
    struct chimera_vfs_claim *claim,
    void                     *private_data);

/* Claim is_alive_cb for delegation claims (private_data is the struct
 * nfs_delegation *); reports the owning client dead while in courtesy. */
SYMBOL_EXPORT bool
nfs_delegation_lease_alive(
    const struct chimera_vfs_claim *claim,
    void                           *private_data);

/* DELEGRETURN's claim step: mark the delegation RETURNED, then release the
 * claim, in that order. */
SYMBOL_EXPORT void
chimera_nfs4_deleg_return_claim(
    struct chimera_vfs_state *vfs_state,
    struct nfs_delegation    *deleg);

struct chimera_server_nfs_shared;

/* Wire a delegation's claim (already initialised for its owner) to the
 * server: the recall deadline, the break, liveness, revoke, hold and unhold
 * callbacks, the callback argument and the client's claim session.  The grant
 * path and the tests use this one function. */
SYMBOL_EXPORT void
chimera_nfs4_deleg_claim_wire(
    struct nfs_delegation                  *deleg,
    const struct chimera_server_nfs_shared *shared,
    const struct nfs_client                *client);

/* FREE_STATEID: free a force-revoked delegation named by `sid`.  Returns
 * NFS4_OK on success, NFS4ERR_LOCKS_HELD for a live state, or a BAD/STALE/
 * EXPIRED stateid error; a delegation outside `scope` is a BAD stateid. */
SYMBOL_EXPORT nfsstat4
nfs_state_table_free_revoked_deleg(
    struct nfs_state_table       *table,
    const struct nfs_state_scope *scope,
    const struct stateid4        *sid,
    struct chimera_vfs_thread    *vfs_thread);

/* Find an existing layout_state on `client` for `fh`, or NULL.  No ref taken;
 * caller holds no lock (acquires client->lock internally). */
SYMBOL_EXPORT struct nfs_layout_state *
nfs_layout_state_find(
    struct nfs_client *client,
    const uint8_t     *fh,
    uint16_t           fh_len);

/* Create a layout_state for {client, fh}, allocate a slot, and write the
 * encoded layout stateid (seqid = 1) to out_stateid.  Lifetime ref = 1.
 *
 * `*handle`, when non-NULL, is the caller's open reference on the file
 * (`vfs_thread` is the caller's).  The layout takes it over, as a recallable
 * reference, before it is registered.  On success `*handle` is cleared: the
 * layout owns it.  Returns NULL with *status set otherwise:
 *   NFS4ERR_STALE            the file's purge has been decided;
 *   NFS4ERR_LAYOUTUNAVAILABLE  the caller's open is the file's last real
 *                            reference on an unlinked file;
 *   NFS4ERR_RECALLCONFLICT   a recall is outstanding on the file;
 *   NFS4ERR_LAYOUTUNAVAILABLE  the client has been torn down.
 * For the first two *handle is left with the caller, who releases it; for the
 * last two the layout had already taken it and has released it, so *handle is
 * cleared there too. */
SYMBOL_EXPORT struct nfs_layout_state *
nfs_layout_state_create(
    struct nfs_client               *client,
    const uint8_t                   *fh,
    uint16_t                         fh_len,
    uint16_t                         export_id,
    uint32_t                         iomode,
    struct nfs_state_table          *table,
    struct nfs_layout_table         *layout_table,
    struct stateid4                 *out_stateid,
    struct chimera_vfs_thread       *vfs_thread,
    struct chimera_vfs_open_handle **handle,
    nfsstat4                        *status);

/* Advance the layout stateid seqid and re-encode (subsequent LAYOUTGET /
 * LAYOUTRETURN on an existing layout).  NFS4ERR_RECALLCONFLICT, nothing
 * changed, while a recall is outstanding on the file. */
SYMBOL_EXPORT nfsstat4
nfs_layout_state_bump(
    struct nfs_layout_state *state,
    struct stateid4         *out_stateid);

/* Tear down a layout_state (LAYOUTRETURN / client teardown). */
SYMBOL_EXPORT void
nfs_layout_state_destroy(
    struct nfs_layout_state   *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* Tear down every layout_state a client holds (LAYOUTRETURN4_ALL). */
SYMBOL_EXPORT void
nfs_layout_state_destroy_all(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* Touch a client's lease.  Cheap relaxed store; called from any op that
 * counts as renewal evidence (state acquire, SEQUENCE, RENEW).  Phase 3. */
static inline void
nfs_client_touch(struct nfs_client *client)
{
    if (!client) {
        return;
    }
    if (client->expired) {
        return;
    }
    /* A reclaimed courtesy client has already lost its lease to a conflicting
     * acquirer; do not revive it.  The lease sweep tears it down and its
     * stateids report EXPIRED. */
    if (atomic_load_explicit(&client->reclaim_pending, memory_order_acquire)) {
        return;
    }
    /* Courteous-server revival (RFC 8881 §8.3 courtesy): a client that returns
     * within the courtesy window resumes its retained locks/opens/delegations
     * as if the lease never lapsed. */
    if (atomic_load_explicit(&client->courtesy, memory_order_relaxed)) {
        atomic_store_explicit(&client->courtesy, 0, memory_order_relaxed);
    }
    atomic_store_explicit((_Atomic uint64_t *) &client->last_touch_ns,
                          nfs_lease_now_ns(), memory_order_relaxed);
} /* nfs_client_touch */

/* The client's lease is gone for good: the sweep reaped it, or a conflicting
 * acquirer reclaimed its courtesy state.  Neither flag is ever cleared, so the
 * client can only go on under a new clientid (RFC 7530 §9.6.3.2). */
static inline bool
nfs_client_lease_cancelled(struct nfs_client *client)
{
    return client->expired ||
           atomic_load_explicit(&client->reclaim_pending, memory_order_acquire);
} /* nfs_client_lease_cancelled */
