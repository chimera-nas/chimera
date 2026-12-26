// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/thread.h"
#include "common/export.h"
#include <stdbool.h>
#include <stdint.h>

#include <uthash.h>

#include "nfs4_xdr.h"

/*
 * Server-reboot recovery + grace period.
 *
 * On startup the server loads any persistently-stored "confirmed client"
 * records from the KV store (nfs_recovery_persist writes them at confirm time)
 * and enters a grace window of `grace_time_s` during which:
 *   - OPENs with CLAIM_PREVIOUS from clients in the to_reclaim set are
 *     allowed (the reclaim path).
 *   - All other OPENs return NFS4ERR_GRACE.
 *
 * Grace ends when:
 *   - Every loaded client has issued RECLAIM_COMPLETE, OR
 *   - `grace_end_ns` is reached, whichever comes first.
 *
 * When the configured KV module is non-persistent (memkv) the load finds
 * nothing, to_reclaim is empty, and grace short-circuits to in_grace = false --
 * matching the prior in-memory-only behavior.  The KV scan runs synchronously
 * from the NFS protocol start hook (nfs_recovery_cold_start), before any
 * listener is bound, so no request ever races it.
 */

struct nfs_recovery_record {
    char           owner_string[NFS4_OPAQUE_LIMIT];
    uint16_t       owner_len;
    uint64_t       client_id_hint; /* not authoritative; just a sticky ID */
    uint64_t       verifier;
    uint64_t       boot_id;
    /* CLOCK_REALTIME ns of the client's last lease renewal as of the last
     * persist (see nfs_recovery_persist / the lease sweeper refresh).  0 for a
     * record written before the stamp existed, which the loader treats as
     * "unknown, keep". */
    uint64_t       last_renew_ns;
    /* The node that owns the client: the one that last persisted the record
     * (it is carried in the value, the key being fleet-wide).  Decides who
     * reloads the record at boot and who may delete it. */
    uint16_t       owner_node;
    /* Read from the fleet-wide 0x0A band, keyed by owner alone, rather than
     * the per-client-and-node 0x0B band. */
    bool           legacy;
    bool           reclaimed;
    bool           returned;  /* re-established this boot (its record was re-persisted) */
    bool           done_sent; /* the backend was told the client finished reclaiming */
    /* nfs_lease_now_ns() when the client last entered the recovery set: the
     * cold start load, or the latest import that found it (replacing the
     * record or not). */
    uint64_t       entered_ns;
    UT_hash_handle hh;
};

/* A peer's heartbeat as this node last read it.  Only this node's monotonic
 * clock measures time: the peer's written_at is only compared with its own
 * earlier values. */
struct nfs_recovery_peer_watch {
    uint16_t       node;
    uint64_t       boot_id;
    uint64_t       written_at;
    uint64_t       since_ns;   /* when this boot_id/written_at was first read */
    uint64_t       checked_ns; /* the last read; 0 = never read */
    /* Clients waiting on this peer (nfs_recovery_check_owner); the poll reads
     * the peer only while there are some. */
    uint32_t       waiters;
    bool           importing;  /* the poll's import of the peer is in flight */
    UT_hash_handle hh;
};

/* How often nfs_recovery_peer_poll reads the epoch of each peer that clients
 * wait on. */
#define NFS_RECOVERY_PEER_POLL_S    5

/* The most records of one client the owner scan returns: a client has one on
 * each node it registered with, so a handful at most. */
#define NFS_RECOVERY_OWNER_RECS_MAX 16

/*
 * Cold-start load progresses IDLE -> RUNNING -> READY.  nfs_recovery_cold_start
 * drives the whole transition synchronously from nfs_server_start, before the
 * RPC listeners exist, so RUNNING is never observable by a request.  The gates
 * that consult it (EXCHANGE_ID / CREATE_SESSION DELAY, the in-grace treatment
 * in nfs_recovery_op_check) remain as a defence against a future caller that
 * starts serving before the load.
 */
enum nfs_recovery_load_state {
    NFS_REC_LOAD_IDLE    = 0,
    NFS_REC_LOAD_RUNNING = 1,
    NFS_REC_LOAD_READY   = 2,
};

/* Another node's record of a pending client, and the boot that wrote it
 * (0 = unknown).  Settled once a poll of that node decides it. */
struct nfs_recovery_pending_peer {
    uint16_t node;
    bool     settled;
    uint64_t boot_id;
};

/* A client that registered here while another node holds a record of it:
 * whether it failed over from that node is being decided
 * (nfs_recovery_check_owner).  Its reclaims get NFS4ERR_DELAY meanwhile.  It
 * waits on the watch of each node in peers[] until every one is settled. */
struct nfs_recovery_pending {
    char                             owner[NFS4_OPAQUE_LIMIT];
    uint16_t                         owner_len;
    uint64_t                         since_ns;    /* monotonic: when the decision began */
    bool                             scanning;    /* its owner scan is in flight */
    bool                             scan_failed; /* rescanned at the next poll */
    bool                             rc_seen;     /* the client sent RECLAIM_COMPLETE meanwhile */
    uint32_t                         npeers;
    struct nfs_recovery_pending_peer peers[NFS_RECOVERY_OWNER_RECS_MAX];
    struct nfs_recovery_pending     *next;        /* on a list of decided entries */
    UT_hash_handle                   hh;
};

struct chimera_vfs;
struct chimera_vfs_thread;
struct chimera_server_nfs_thread;

struct nfs_recovery {
    evpl_mutex_t                       lock;
    struct nfs_recovery_record        *to_reclaim; /* uthash by owner_string */
    uint32_t                           pending_reclaim; /* count of !reclaimed records */
    uint64_t                           current_boot_id;
    uint64_t                           grace_end_ns;
    bool                               in_grace;
    /* nfs_lease_now_ns() until which a backend's kept claims may be lost
     * (nfs_recovery_claims_lost); 0 = never reported.  Under lock. */
    uint64_t                           claims_lost_until_ns;
    /* Persistence wiring (see nfs4_recovery.c). */
    struct chimera_vfs                *vfs;          /* for the cold-start load */
    uint16_t                           node_id;      /* scopes our records in a shared store */
    uint32_t                           grace_time_s; /* captured for deferred begin */
    uint32_t                           lease_time_s; /* refresh + heartbeat cadence, stale test */
    /* Monotonic ns at which the next epoch heartbeat is due; claimed by CAS so
     * exactly one sweeper thread writes it per interval. */
    _Atomic uint64_t                   next_heartbeat_ns;
    bool                               persistence_disabled;/* kv_module is non-persistent */
    bool                               nfs4_drc;     /* reply-cache persistence on   */
    _Atomic int                        load_state;   /* enum nfs_recovery_load_state */
    uint32_t                           stale_purged; /* records skipped + deleted at cold start */
    uint32_t                           unreclaimed_purged; /* records deleted at grace end, cumulative */
    uint32_t                           store_errors; /* KV reads that failed during the cold start */
    uint32_t                           failover_imported; /* peer records imported, cumulative */
    uint32_t                           imports_in_flight; /* peer scans still adding to to_reclaim */
    /* Peers whose records were imported this boot, by the boot of theirs that
     * died: a peer that restarts and dies again is scanned again. */
    struct nfs_recovery_imported_peer *imported_peers;
    /* Peers' heartbeats as last read here, by node; under lock. */
    struct nfs_recovery_peer_watch    *peer_watch;
    /* Clients whose failover is being decided, by owner; under lock. */
    struct nfs_recovery_pending       *pending;
    /* Monotonic ns at which the next peer poll is due; claimed by CAS so one
     * sweeper thread polls per interval (nfs_recovery_peer_poll). */
    _Atomic uint64_t                   next_peer_poll_ns;
    /* Monotonic ns at which the owners of pending imported records are next
     * re-read (nfs_recovery_sweep_once). */
    _Atomic uint64_t                   next_owner_check_ns;
    /* Heartbeat and client-record writes that failed, cumulative, and when
     * the next failure may be logged. */
    _Atomic uint32_t                   write_errors;
    _Atomic uint64_t                   next_write_error_log_ns;
    /* When the next retry turned into NFS4ERR_RECLAIM_CONFLICT may be logged
     * (nfs_recovery_reclaim_window_passed). */
    _Atomic uint64_t                   next_reclaim_conflict_log_ns;
    /* CLOCK_REALTIME ns of the previous instance's last epoch heartbeat, read
     * by the cold start (0 = none on record).  Written before load_state turns
     * READY, so a reader that saw READY sees it.  The NSM cold start ages its
     * monitor records against it (nfs_recovery_prev_alive_s). */
    uint64_t                           prev_alive_ns;
};

struct nfs_client;

/*
 * Initialize recovery state at shared init.  Records `vfs`, `lease_time_s`
 * (refresh cadence and stale bound) and `grace_time_s` for the cold-start
 * load, detects whether the configured KV module is persistent (memkv is not
 * -> persistence_disabled + a warning), and leaves load_state = IDLE.  The KV
 * scan itself runs in nfs_recovery_cold_start.
 */
int
nfs_recovery_load(
    struct nfs_recovery *rec,
    struct chimera_vfs  *vfs,
    uint16_t             node_id,
    uint32_t             lease_time_s,
    uint32_t             grace_time_s,
    bool                 nfs4_drc);

void
nfs_recovery_free(
    struct nfs_recovery *rec);

/*
 * Run-once cold-start load.  Called from nfs_server_start on the main thread
 * BEFORE the RPC listeners are bound: reads the boot epoch, bumps and rewrites
 * it, loads the client records this node owns from the fleet-wide band into
 * to_reclaim (moving any left in its legacy per-node band there), opens the
 * grace window iff any were loaded, and flips load_state to READY -- all on a
 * private evpl loop, so it returns only when the store has answered.  A
 * non-persistent backend (memkv) settles to READY at once.
 */
void
nfs_recovery_cold_start(
    struct nfs_recovery *rec);

/*
 * Record a KV read that failed during the cold-start load (`error` is the
 * enum chimera_vfs_error the callback received; a missing key is not an
 * error).  Logged at once and counted, so the completion line can say the
 * store failed -- a failed scan must not read as "nothing was persisted",
 * because a client owed a reclaim then meets a closed window.
 */
void
nfs_recovery_note_store_error(
    struct nfs_recovery *rec,
    const char          *what,
    int                  error);

/*
 * True while the persistent cold-start load (recovery records + DRC session
 * reconstruction) is still in flight.  EXCHANGE_ID / CREATE_SESSION return
 * NFS4ERR_DELAY in this window; since the load completes before the listeners
 * start, that is a defensive gate rather than a path clients hit.  Always
 * false when persistence is disabled (memkv).
 */
bool
nfs_recovery_loading(
    struct nfs_recovery *rec);

/*
 * The previous instance's last heartbeat in CLOCK_REALTIME seconds, as read by
 * the cold start: the last time this node was known to be alive.  0 when it is
 * unknown (no epoch record, a failed read, a non-persistent backend) or the
 * cold start has not finished; check nfs_recovery_loading first.
 */
uint64_t
nfs_recovery_prev_alive_s(
    const struct nfs_recovery *rec);

/*
 * Begin the grace window.  If to_reclaim is empty (the persistence stub
 * loads nothing), short-circuits to in_grace = false so callers see no
 * behavioral change.  Otherwise stamps grace_end_ns.
 */
void
nfs_recovery_begin_grace(
    struct nfs_recovery *rec,
    uint32_t             grace_time_s);

/*
 * End the grace window early.  Idempotent.
 */
void
nfs_recovery_end_grace(
    struct nfs_recovery *rec);

/*
 * A backend reported, at reported_ns (nfs_lease_now_ns() clock), that claims
 * it kept may have been lost (chimera_vfs_claims_maybe_lost): open the
 * claims-lost window until reported_ns + grace_time_s, or extend an open one
 * (it never shortens).  A report a grace time old or more opens nothing.  While it
 * is open every non-reclaim LOCK and LOCKT is refused, whatever the file's
 * backend and in grace or not, and so is a conflict one meets
 * (nfs_recovery_op_check, nfs_recovery_conflict_is_grace).
 * Grace itself is not touched.  Any thread.
 */
void
nfs_recovery_claims_lost(
    struct nfs_recovery *rec,
    uint64_t             reported_ns);

/*
 * True while the grace window is open, or while the cold-start load is still
 * in flight (which every grace decision treats as open): the window that
 * nfs_recovery_op_check and nfs_recovery_conflict_is_grace apply.
 */
bool
nfs_recovery_in_grace(
    struct nfs_recovery *rec);

/*
 * How long, in milliseconds, a backend keeps a restarted client's claims.  Zero
 * when the recovery store is the in-memory one: nothing survives a restart
 * then, so a kept claim could never be reclaimed and would only block other
 * clients until its timer ran out.  The grace window otherwise.
 */
uint32_t
nfs_recovery_session_keep_ms(
    const struct nfs_recovery *rec,
    uint32_t                   grace_time_s);

/*
 * Persist a newly-confirmed client's recovery record to the KV store
 * (fire-and-forget).  No-op when persistence is disabled (memkv backend) or
 * client is NULL.  Safe to call from any NFSv4 compound (uses vfs_thread).
 * Stamps client->recovery_stamp_ns so the lease sweeper knows when the record
 * is due a refresh.
 */
void
nfs_recovery_persist(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    struct nfs_client         *client);

/*
 * Lease-sweeper cadence.  A live, confirmed client's record is re-persisted
 * once per half lease so its last_renew_ns stays within half a lease of the
 * truth; the epoch record is rewritten on the same cadence so its written_at
 * field records when this instance was last alive.  Together they let the
 * next boot tell a client that was alive at the crash from one whose lease had
 * already lapsed (nfs_recovery_record_stale).  The interval floors at 1 s.
 */
bool
nfs_recovery_persist_due(
    const struct nfs_recovery *rec,
    const struct nfs_client   *client,
    uint64_t                   now_ns);

/* Claims the current heartbeat slot; true for exactly one caller per interval. */
bool
nfs_recovery_heartbeat_due(
    struct nfs_recovery *rec,
    uint64_t             now_ns);

/* Rewrites the epoch record if a heartbeat is due.  Fire-and-forget. */
void
nfs_recovery_heartbeat(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread);

/*
 * Forget a record (DESTROY_CLIENTID / lease teardown): delete it from the KV
 * store and drop any matching to_reclaim entry.  Takes the raw owner bytes so
 * it is safe to call after the owning nfs_client has been freed.  The stored
 * record is deleted only while this node still owns it: a client that has
 * since moved to a peer keeps the record that peer wrote.
 */
void
nfs_recovery_forget(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    const void                *owner,
    uint16_t                   owner_len);

/*
 * Failover import.  `owner`'s 4.1 session is being rebuilt here (see
 * nfs4_drc_session_hydrate) and its stored record names `peer` as its owner.
 * Liveness is judged by this node's own clock (struct nfs_recovery_peer_watch):
 * the peer's epoch heartbeat is alive once it changes between two reads, the
 * first of them after `decision_since_ns` (monotonic: when the caller's
 * decision began), and dead once it has stayed the same for one lease.
 * The result:
 *   NOT_FAILOVER      `peer` is this node, or its heartbeat has moved.
 *   LIVENESS_PENDING  not yet seen to move or to stop: a node that has just
 *                     died looks the same.  Retry later.
 *   STORE_ERROR       the epoch record cannot be read or decoded, or the scan
 *                     for the peer's records failed.  Retry later.
 *   FAILOVER          its heartbeat has stopped, or it has none: `peer` is
 *                     dead, and `owner` is owed a reclaim here (its record is
 *                     in the open window's set, not yet reclaimed).  Also when
 *                     the heartbeat is from a later boot than `record_boot_id`
 *                     (the boot that wrote owner's record; 0 = unknown):
 *                     `peer` restarted and lost that state, so only records
 *                     from its earlier boots are imported.
 * On a dead peer, the grace window is opened before the scan and every record
 * it owns is loaded into to_reclaim (once per boot of that peer; a failed scan
 * is retried on the next call).  Once no import is in flight and nobody is owed
 * a reclaim, the window closes again.  Nothing is imported for the other
 * results.  Asynchronous on vfs_thread; done may run before this returns.
 */
enum nfs_recovery_failover {
    NFS_RECOVERY_NOT_FAILOVER = 0,
    NFS_RECOVERY_FAILOVER,
    NFS_RECOVERY_STORE_ERROR,
    NFS_RECOVERY_LIVENESS_PENDING,
};

void
nfs_recovery_import_peer(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    uint16_t                   peer,
    const void                *owner,
    uint16_t                   owner_len,
    uint64_t                   record_boot_id,
    uint64_t                   decision_since_ns,
    void (                    *done )(
        enum nfs_recovery_failover result,
        void                      *arg),
    void                      *arg);

/*
 * Look up which node last wrote a recovery record of `owner` (the most
 * recently renewed of the nodes' records), and which boot of it wrote the
 * record.  A record that
 * cannot be read or decoded is OWNER_ERROR, not OWNER_ABSENT: the caller must
 * not treat it as a client with no previous node.  Persistence off is
 * OWNER_ABSENT.  Asynchronous on vfs_thread.
 */
enum nfs_recovery_owner {
    NFS_RECOVERY_OWNER_ABSENT = 0,
    NFS_RECOVERY_OWNER_FOUND,
    NFS_RECOVERY_OWNER_ERROR,
};

void
nfs_recovery_lookup_owner(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    const void                *owner,
    uint16_t                   owner_len,
    void (                    *done )(
        enum nfs_recovery_owner result,
        uint16_t                node,
        uint64_t                boot_id,
        void                   *arg),
    void                      *arg);

/* What a request asks of the grace window (nfs_recovery_op_check). */
enum nfs_recovery_op {
    NFS_RECOVERY_OP_OPEN,
    NFS_RECOVERY_OP_LOCK,
    NFS_RECOVERY_OP_LOCKT,
    NFS_RECOVERY_OP_IO, /* READ, WRITE, size-changing SETATTR */
};

/*
 * Grace gate for a request (RFC 7530 §9.6, RFC 8881 §8.4.2).  While the
 * cold-start load is still in flight the node acts as in grace, so a reclaim
 * that races its record load is not refused.
 *   is_reclaim, and nfs_recovery_check_owner is still deciding about the
 *   client                               -> NFS4ERR_DELAY
 *   claims-lost window open (nfs_recovery_claims_lost), a non-reclaim LOCK
 *     or LOCKT, in grace or not, any backend
 *                                        -> NFS4ERR_GRACE
 *   in grace, not a reclaim              -> NFS4ERR_GRACE, except that a
 *     session backend (session_backend: the file's module declares
 *     CHIMERA_VFS_CAP_CLAIM_SESSION) holds byte-range conflicts across nodes
 *     and serves LOCK, LOCKT and IO: NFS4_OK.  OPEN is refused for both.
 *   not in grace, a reclaim              -> NFS4ERR_NO_GRACE
 *   in grace, a reclaim from a client this node owes none to
 *                                        -> NFS4ERR_RECLAIM_BAD
 *   in grace, a reclaim after the client's RECLAIM_COMPLETE
 *                                        -> NFS4ERR_NO_GRACE
 *   otherwise                            -> NFS4_OK
 * client may be NULL for an op that carries no reclaim flag.
 */
nfsstat4
nfs_recovery_op_check(
    struct nfs_recovery     *rec,
    const struct nfs_client *client,
    enum nfs_recovery_op     op,
    bool                     is_reclaim,
    bool                     session_backend);

/*
 * Whether a conflict a non-reclaim LOCK or LOCKT runs into is answered
 * NFS4ERR_GRACE rather than NFS4ERR_DENIED: true for a session backend while
 * the node is in grace (or its cold-start load is in flight), and for any
 * backend while the claims-lost window is open.  The holder may be a range
 * nobody reclaims that is gone once grace ends, so the client is told to ask
 * again rather than to give up.
 */
bool
nfs_recovery_conflict_is_grace(
    struct nfs_recovery *rec,
    bool                 session_backend);

/*
 * Whether `window_s` seconds have passed since `client` entered the recovery
 * set: a backend's retry to the client's reclaim is then answered
 * NFS4ERR_RECLAIM_CONFLICT.  Every client enters the set after its server
 * stopped, so a retry past the backend's window comes from a live holder.
 * False with no window (0), and for a client not in the set (NULL included).
 */
bool
nfs_recovery_reclaim_window_passed(
    struct nfs_recovery     *rec,
    const struct nfs_client *client,
    uint32_t                 window_s);

/*
 * Mark `client` as having completed reclaim.  When the pending_reclaim
 * count drops to zero the grace window ends early.  A client that came back
 * with a new verifier also has its old claim session ended here.  A client
 * imported from a failed peer is now this node's: the peer's record of it is
 * deleted, while it still names the boot that was imported (vfs_thread may be
 * NULL in tests: bookkeeping only).  Exported so a test that links the server
 * library can drive it.
 */
SYMBOL_EXPORT void
nfs_recovery_reclaim_complete(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread,
    const struct nfs_client   *client);

/*
 * A client has registered here (EXCHANGE_ID, SETCLIENTID_CONFIRM).  If this
 * node does not already owe it a reclaim, search once for other nodes' records
 * of it and decide, in the background, whether it failed over from one of
 * them.  The client waits on a watch of each such node, which
 * nfs_recovery_peer_poll reads:
 *   - no other node's record: nothing to do;
 *   - the node is alive: nothing to do, and its record is left alone;
 *   - the node is dead, or has restarted since it wrote the record: its
 *     clients are imported and the grace window opens;
 *   - not decided yet: the client's reclaims get NFS4ERR_DELAY
 *     (nfs_recovery_op_check), its other operations are served, and it
 *     waits for the next poll.  After two leases without a decision, the
 *     client is treated as not failed over.
 * The caller has already written this node's own record of the client.  No-op
 * when persistence is disabled.
 */
void
nfs_recovery_check_owner(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    const void                *owner,
    uint16_t                   owner_len);

/* True while nfs_recovery_check_owner is deciding about `owner`. */
bool
nfs_recovery_owner_pending(
    struct nfs_recovery *rec,
    const void          *owner,
    uint16_t             owner_len);

/*
 * Called from nfs_recovery_sweep_once.  One caller per NFS_RECOVERY_PEER_POLL_S
 * (a watch that gains its first waiter makes the next one due at once) reads
 * the epoch of each peer that clients wait on, once for all of them, and
 * settles the clients that read decides; a dead or restarted peer's records
 * are imported (once per boot of it).  It also gives up on clients undecided
 * for two leases and retries owner scans that failed.  Asynchronous on
 * vfs_thread.
 */
void
nfs_recovery_peer_poll(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread);

/*
 * Called from the lease sweeper at 1Hz with the sweeping thread's vfs_thread.
 * Ends the grace window when grace_end_ns has been reached or the to_reclaim
 * set is fully reclaimed; on the deadline, deletes the records of clients that
 * neither reclaimed nor returned (vfs_thread may be NULL in tests: bookkeeping
 * only).  Every refresh interval it also re-reads the records of imported
 * clients still owed a reclaim, and retires those another node has taken over
 * since: with several survivors, a client reclaims on only one of them.  With
 * a vfs_thread, it also runs nfs_recovery_peer_poll.
 */
SYMBOL_EXPORT void
nfs_recovery_sweep_once(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread);

/*
 * Mark a reloaded record as belonging to a client that has re-established
 * itself this boot.  nfs_recovery_persist calls it; such a record is kept when
 * the window closes even if the client has not yet sent RECLAIM_COMPLETE.
 */
void
nfs_recovery_note_returned(
    struct nfs_recovery     *rec,
    const struct nfs_client *client);

/* ----------------------------------------------------------------------- *
*  Record (de)serialization -- exposed for unit tests (test_nfs_persist).  *
*  The wire layout is documented in nfs4_recovery.c.                       *
* ----------------------------------------------------------------------- */

struct nfs_client;

/* `boot_id` is the boot of the node writing the record. */
uint32_t
nfs_recovery_serialize(
    uint8_t                 *buf,
    uint32_t                 buf_size,
    const struct nfs_client *c,
    uint16_t                 owner_node,
    uint64_t                 boot_id);

/* Deserialize a recovery value.  A legacy value (NFR1/NFR2) carries no owning
 * node and comes back with owner_node = `legacy_owner`. */
int
nfs_recovery_deserialize(
    const uint8_t              *buf,
    uint32_t                    len,
    struct nfs_recovery_record *out,
    uint16_t                    legacy_owner);

/*
 * True when the record's client had provably lost its lease before the
 * previous instance's last heartbeat (last_alive_ns, the epoch record's
 * written_at).  The persisted stamp lags the real renewal by at most half a
 * lease, so a gap above 1.5 leases means the lease had lapsed before the
 * crash.  Unstamped (legacy) records and a store with no epoch are never
 * stale.  Exposed for unit tests.
 */
bool
nfs_recovery_record_stale(
    const struct nfs_recovery        *rec,
    const struct nfs_recovery_record *r,
    uint64_t                          last_alive_ns);

uint32_t
nfs_recovery_epoch_serialize(
    uint8_t *buf,
    uint64_t boot_id);

int
nfs_recovery_epoch_deserialize(
    const uint8_t *buf,
    uint32_t       len,
    uint64_t      *out_boot_id,
    uint64_t      *out_written_ns);
