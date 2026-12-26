// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/thread.h"
#include <utlist.h>
#include "common/chimera_rcu.h"

#include "nfs.h"
#include "nfs_internal.h"
#include "nfs_fh_wrap.h"
#include "nfs_fh_keyring.h"
#include "evpl/evpl_rpc2.h"
#include "portmap_xdr.h"
#include "vfs/vfs.h"
#include "vfs/sdk/vfs_cred.h"
#include "nfs_gss.h"
#include "nfs_gss_metrics.h"
#include "nfs_mount_xdr.h"
#include "nfs3_xdr.h"
#include "nfs4_xdr.h"
#include "nlm4_xdr.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "nfs4_layout_table.h"
#include "nfs4_cb.h"
#include "nfs4_recovery.h"
#include "nfs3_drc.h"
#include "nfs4_v40_drc.h"
#include "nfs_nlm_state.h"
#include "nfs_nsm_state.h"
#include "sm_inter_xdr.h"

#include "common/tcp_flavor.h"

/*
 * Transport for server-initiated callbacks: the NLM GRANTED delivery and the
 * NSM reboot notify, both of which connect *out* to a peer.  They run from
 * contexts that carry no config pointer, and the flavor is a process-wide
 * setting, so it is cached at server init in the same spirit as
 * portmap_set_nlm_port().
 *
 * Over the socket transports these dial the client's own address.  Under the
 * in-process transport there is no such address -- so they resolve to the
 * port-derived name, which in a single-process test lands on this server's own
 * portmap and NLM.  That is exactly what happened over loopback before, where
 * "the client's portmap at 127.0.0.1:111" was in fact this server's.
 */
void nfs_set_callback_tcp_flavor(
    enum chimera_tcp_flavor flavor);

enum chimera_tcp_flavor nfs_callback_tcp_flavor(
    void);

/* Port of the portmapper on a client we call back (NSM reboot notify, NLM
 * GRANTED).  Unit tests redefine it to a loopback port they own. */
#ifndef NFS_PEER_PORTMAP_PORT
#define NFS_PEER_PORTMAP_PORT 111
#endif /* ifndef NFS_PEER_PORTMAP_PORT */

struct chimera_server_nfs_thread;

/*
 * pNFS device cache for backend-SOURCED layouts (CHIMERA_VFS_CAP_LAYOUT_SOURCE).
 *
 * A sourcing backend mints deviceids and returns their descriptors alongside
 * the layout in chimera_vfs_get_layout().  GETDEVICEINFO arrives later with only
 * a deviceid (no file handle), so LAYOUTGET caches each returned descriptor here
 * and GETDEVICEINFO answers from the cache.  Bounded and fixed-size: the device
 * population is tiny and stable.  (Orchestrated flex devices live in the
 * chimera_vfs_pnfs table instead and never enter this cache.)
 */
#define NFS_PNFS_DEVCACHE_MAX 64

struct nfs_pnfs_devcache_entry {
    uint8_t                          deviceid[CHIMERA_VFS_DEVICEID_SIZE];
    uint8_t                          valid;
    struct chimera_vfs_layout_device device;
};

struct nfs_pnfs_devcache {
    evpl_mutex_t                   lock;
    uint32_t                       count;
    struct nfs_pnfs_devcache_entry entries[NFS_PNFS_DEVCACHE_MAX];
};
struct nfs4_range_lease;

struct nfs_nfs3_readdir_cursor {
    uint64_t       count;
    struct entry3 *entries;
    struct entry3 *last;
};

struct nfs_nfs3_readdirplus_cursor {
    uint64_t           count;
    uint64_t           dircount;
    struct entryplus3 *entries;
    struct entryplus3 *last;
};

struct nfs_nfs4_readdir_cursor {
    uint64_t       count;
    struct entry4 *entries;
    struct entry4 *last;
    /* An entry's attributes (or its ACL) were withheld and the client did not
     * ask for RDATTR_ERROR, so the READDIR fails with this nfsstat4:
     * NFS4ERR_ACCESS for withheld attributes, NFS4ERR_DELAY for a withheld
     * ACL.  Zero while nothing failed. */
    uint32_t       denied;
};

struct nfs_request;
struct chimera_server_nfs_thread;

/* Continuation for nfs4_root_junction_check: at_root_export is nonzero when
 * the request's current filehandle is the root of the "/" export. */
typedef void (*nfs4_root_junction_resume_t)(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    int                               at_root_export);

/* What a delegation adds to an OPEN result over the OPEN_DELEGATE_NONE_EXT the
 * size table counts: a write delegation is the type 4, a stateid 16, recall 4,
 * space limit 12 and an ACE of type, flag, mask 12 + name length 4 + the name,
 * at most CHIMERA_IDMAP_WHO_MAX (256) = 308, against the 12 the table counts. */
#define NFS4_OPEN_DELEG_EXTRA_BYTES 296

struct nfs_open_state;

enum nfs4_open_install_tail {
    NFS4_OPEN_TAIL_NONE = 0,
    NFS4_OPEN_TAIL_FINISH, /* delegation allowed, change attr in req */
    NFS4_OPEN_TAIL_FH,     /* delegation allowed, no change attr */
    NFS4_OPEN_TAIL_STREAM, /* no delegation, the base handle was released */
};

struct nfs_request {
    struct chimera_server_nfs_thread *thread;
    struct nfs4_session              *session;
    /* The session this request is admitted on (nfs4_request_admit), holding
     * its own reference; NULL when not admitted.  Separate from req->session,
     * which later operations may repoint. */
    struct nfs4_session              *admitted_session;
    struct otel_span                  otel;        /* compound (aggregate) span */
    struct otel_span                  op_otel;     /* current op span, child of otel */
    uint8_t                           op_span_active;
    struct chimera_vfs_cred           cred;
    /* The caller's credential as mapped from the RPC auth, before any export
     * squash.  req->cred is recomputed from this each time a file handle is
     * decoded, so squashing is not applied cumulatively when an NFSv4 compound
     * switches between exports with different policies. */
    struct chimera_vfs_cred           orig_cred;
    /* RPC principal of the caller, captured at compound entry for EXCHANGE_ID
     * client-record matching (RFC 8881 §18.35.4).  machinename points into the
     * request message buffer, valid for the lifetime of the request. */
    uint32_t                          principal_flavor;
    /* RPCSEC_GSS service of this request (EVPL_RPC2_GSS_SVC_*), 0 for any other
     * flavor: krb5i and krb5p wrap the reply after the size check. */
    uint32_t                          gss_service;
    uint32_t                          principal_uid;
    uint32_t                          principal_gid;
    const char                       *principal_machinename;
    uint32_t                          principal_machinename_len;
    /* The acceptor name of the RPCSEC_GSS context the request arrived under:
     * the server principal whose key accepted it.  NULL for any other flavor
     * or when the mechanism named none.  Points into the RPC request, valid
     * for the lifetime of the request. */
    const char                       *acceptor_principal;
    uint8_t                           fh[NFS4_FHSIZE];
    int                               fhlen;
    uint8_t                           saved_fh[NFS4_FHSIZE];
    int                               saved_fhlen;
    /* Export the current/saved file handle belongs to, recovered from the
     * wire handle on receive (and inherited by child handles minted in the
     * reply).  Drives per-request squash attribution and is re-stamped into
     * every wire handle this request emits.  0 = none (e.g. the NFSv4 pseudo
     * root). */
    uint16_t                          export_id;
    uint16_t                          saved_export_id;
    /* Set by the resume of an op that needs the answer of
     * chimera_nfs_export_root_check after the check -- the check itself does
     * not write it.  NFSv4 LOOKUPP stores whether the current filehandle is
     * the root of a subdirectory export; NFSv3 READDIRPLUS stores whether the
     * directory's ".." entry goes out bare (see nfs3_proc_readdirplus.c).
     * Meaningless outside that op; NFSv3 LOOKUP does not use it. */
    uint8_t                           at_export_root;
    /* The request's RPC security flavor as a CHIMERA_NFS_SEC_* bit, derived
     * from the RPC credential at request entry.  Checked against the target
     * export's sec_allowed mask. */
    uint32_t                          sec_bit;
    struct chimera_vfs_open_handle   *handle;
    int                               index;
    uint8_t                           minorversion;     /* COMPOUND4args.minorversion */
    bool                              seen_sequence;    /* set once OP_SEQUENCE has run in this compound */
    /* NFS4.1 "current stateid" (RFC 8881 §16.2.3.1.2): a per-COMPOUND value
     * set by stateid-returning ops (OPEN/LOCK/...) and substituted into
     * later ops that present the special current-stateid value. */
    bool                              current_stateid_valid;
    struct stateid4                   current_stateid;
    /* SAVEFH/RESTOREFH save and restore the current stateid alongside the
     * current filehandle (RFC 8881 §16.2.3.1.2). */
    bool                              saved_current_stateid_valid;
    struct stateid4                   saved_current_stateid;
    /* In-flight state ref for ops that acquire from the unified state table.
     * Released by the completion handler.  Phase 2.  Type is one of
     * NFS4_SLOT_TYPE_OPEN / NFS4_SLOT_TYPE_LOCK. */
    void                             *nfs_state_ref;
    uint8_t                           nfs_state_type;
    /* Set when an I/O-class op (READ, WRITE, READ_PLUS, WRITE_SAME, a
     * size-changing SETATTR) is authorized by state of a client, or when an
     * attribute-only SETATTR can name its sending client: the VFS call
     * carries that client's claim actor (io_owner_client_id in client_key,
     * the file's hash in owner_lo -- the owner the delegation claim was
     * created with at OPEN), so the VFS does not treat the client's own
     * operation as a foreign actor and recall the client's own delegation.
     * Anonymous-stateid and pNFS-DS I/O leave it unset and keep the
     * implicit claim, which still recalls other clients' conflicting
     * claims. */
    bool                              io_owner_valid;
    uint64_t                          io_owner_client_id;
    /* In-flight vfs_state byte-range lease for an async NFSv4 LOCK.
     * Allocated at lock dispatch, linked onto the lock_state on grant,
     * freed on denial.  See nfs4_proc_lock.c. */
    struct nfs4_range_lease          *nfs_inflight_range;
    /* Per-owner seqid bookkeeping for the 4.0 OPEN flow.  Populated at
     * entry to chimera_nfs4_open after the seqid is classified NEW; nil on
     * 4.1+ and on replay/bad-seqid short-circuits.  All OPEN response
     * paths route through chimera_nfs4_open_complete, which advances the
     * owner seqid + caches the reply iff this is non-NULL and the status
     * is in nfs4_seqid_should_advance(). */
    struct nfs_open_owner            *open_4_0_owner;
    /* An OPEN/UNCHECKED of an existing file asked for size 0.  The truncate
     * is held back until the share reservation is granted (see
     * chimera_nfs4_open_complete) so a denied OPEN cannot destroy the
     * file's contents. */
    bool                              open_trunc_pending;
    /* The delegation this OPEN offers while its record is confirmed; kept
     * until the reply is queued (see chimera_nfs4_open_finish). */
    struct nfs_delegation            *open_deleg;
    /* This OPEN reclaims `open_deleg`: the client named it with CLAIM_PREVIOUS.
     * open_reclaim_recall is set when it is handed back with the recall flag;
     * open_reclaim_flags is the access the OPEN asked for. */
    bool                              open_reclaim;
    bool                              open_reclaim_recall;
    unsigned int                      open_reclaim_flags;
    struct chimera_vfs_attrs          open_trunc_attr;
    /* An OPEN on a backend with a token waits for the token to cover its access
     * before it installs any state (see chimera_nfs4_open_cover_start).  What the
     * rest of the OPEN needs from the VFS callback it was parked out of: the
     * opened handle, a copy of the file attributes without their pointers, and
     * the trace parent the wait's carrier request consumed. */
    struct chimera_vfs_open_handle   *open_cover_handle;
    uint64_t                          open_cover_change;
    struct otel_span                 *open_cover_otel;
    bool                              open_cover_change_valid;
    bool                              open_cover_created; /* the VFS open created the file */
    bool                              open_cover_token;   /* this OPEN went through the cover wait */
    bool                              open_cover_no_deleg; /* offer no delegation (see the back half) */
    /* An OPEN parked while its share record confirms (the install_state
     * pending path): what the resume needs to finish it. */
    uint8_t                           open_install_tail;
    bool                              open_install_coalesce;
    bool                              open_share_inline;
    bool                              open_share_called;
    uint8_t                           open_share_outcome;
    uint32_t                          open_install_rflags;
    uint64_t                          open_install_change;
    bool                              open_install_change_valid;
    struct nfs_open_state            *open_install_state;
    struct nfs_open_owner            *open_install_owner;
    struct chimera_vfs_open_handle   *open_install_handle;
    /* Next OPEN waiting for the same open state's share record
     * (nfs_open_state.share_waiters), and what installs it afterwards. */
    struct nfs_request               *open_share_next;
    void                              (*open_share_retry)(
        void *req);
    /* A special-stateid I/O op parked while the share test answers. */
    nfs4_share_test_resume_t          share_test_resume;
    struct chimera_vfs_file_state    *share_test_file;
    void                             *share_test_private;
    /* Per-owner seqid bookkeeping for the 4.0 LOCK flow.  For
     * new_lock_owner=true both open_owner (open_seqid) and lock_owner
     * (lock_seqid) advance; for new_lock_owner=false only the lock_owner
     * advances.  Set in chimera_nfs4_lock after classification; consumed
     * by chimera_nfs4_lock_finish. */
    struct nfs_open_owner            *lock_4_0_open_owner;
    struct nfs_lock_owner            *lock_4_0_lock_owner;
    /* A new_lock_owner (open_to_lock_owner) LOCK that re-establishes an
     * existing but emptied lock stateid reuses that stateid rather than
     * minting a fresh one (RFC 7530 §9.1.4.2: the stateid "other" is stable
     * for its life).  When set, the LOCK's error/seqid paths treat the
     * lock_state as pre-existing (bump its seqid, do not destroy it) even
     * though new_lock_owner is true. */
    bool                              lock_reused;
    struct evpl_rpc2_conn            *conn;
    struct evpl_rpc2_encoding        *encoding;
    struct nlm_lock_entry            *nlm_pending_entry; /* in-flight NLM lock/test */
    /* NFS4.1 SEQUENCE replay slot tracking.  Set by chimera_nfs4_sequence
     * when a SEQUENCE op is processed; consumed by the compound dispatcher
     * at completion time (nfs4_replay_slot_finalize) and on replay
     * short-circuit. */
    struct nfs4_replay_slot          *replay_slot;
    /* The session that owns replay_slot.  Distinct from req->session, which
     * a CREATE_SESSION later in the same compound reassigns to the session
     * it creates -- the reply capture and slot finalize must keep charging
     * the slot's owner. */
    struct nfs4_session              *replay_session;
    uint32_t                          replay_slot_id;
    /* Set when an executed state-changing operation's result overflowed the
     * session's cached-reply size (nfs4_compound_reply_cap): the result was
     * kept, and since the reply cannot be cached the rest of the COMPOUND is
     * left as it is. */
    bool                              replay_over_limit;
    /* Bytes of cached-reply room left after the OPEN being dispatched has been
     * given its size-table bound, or -1 when its reply is not being captured.
     * Set by nfs4_compound_reply_precheck for an OPEN; the delegation code
     * declines a delegation whose result would not fit in it. */
    int32_t                           reply_room;
    /* The client's loga_maxcount when the reply-size check lowered it, else 0. */
    uint32_t                          layoutget_maxcount_asked;
    uint8_t                           replay_action;
    /* Continuation parked while nfs4_root_junction_check resolves the "/"
     * export's root FH asynchronously; NULL outside that window. */
    nfs4_root_junction_resume_t       root_junction_resume;
    struct nfs_request               *next;
    /* Park slot used while this request is awaiting a 4.0 callback-channel
     * CB_NULL probe completion (see nfs4_callback.c probe-defer path).
     * Owned by chan->owner_thread; no extra synchronization needed. */
    struct nfs_request               *probe_next;
    union {
        struct mountargs3       *args_mount;
        struct ACCESS3args      *args_access;
        struct LOOKUP3args      *args_lookup;
        struct CREATE3args      *args_create;
        struct GETATTR3args     *args_getattr;
        struct FSSTAT3args      *args_fsstat;
        struct READ3args        *args_read;
        struct READDIR3args     *args_readdir;
        struct READDIRPLUS3args *args_readdirplus;
        struct FSINFO3args      *args_fsinfo;
        struct WRITE3args       *args_write;
        struct COMMIT3args      *args_commit;
        struct RMDIR3args       *args_rmdir;
        struct REMOVE3args      *args_remove;
        struct RENAME3args      *args_rename;
        struct MKDIR3args       *args_mkdir;
        struct SYMLINK3args     *args_symlink;
        struct SETATTR3args     *args_setattr;
        struct READLINK3args    *args_readlink;
        struct MKNOD3args       *args_mknod;
        struct WRITE4args       *args_write4;
    };
    struct COMPOUND4args *args_compound;
    union {
        struct READLINK3res    res_readlink;
        struct READDIR3res     res_readdir;
        struct READDIRPLUS3res res_readdirplus;
        struct COMPOUND4res    res_compound;
    };
    union {
        struct nfs_nfs3_readdir_cursor     readdir3_cursor;
        struct nfs_nfs3_readdirplus_cursor readdirplus3_cursor;
        struct nfs_nfs4_readdir_cursor     readdir4_cursor;
    };

};

/*
 * Per-export access-control options.
 *
 * access  : RO/RW access mode (CHIMERA_NFS_EXPORT_ACCESS_*).
 * squash  : credential squashing policy (CHIMERA_NFS_SQUASH_*).  Default is
 *           SQUASH_NONE (no squashing), preserving chimera's historical
 *           pass-through behavior; root_squash / all_squash are opt-in.
 * anonuid/anongid : identity that squashed callers are mapped to.
 * id      : stable 16-bit identifier embedded into every wire file handle minted
 *           for this export, so each request can be re-attributed to its export
 *           (and thus its squash policy) without trusting client-supplied paths.
 *
 * Per-client (IP/network) access control is tracked separately (issue #69).
 *
 * The CHIMERA_NFS_EXPORT_ACCESS_* / CHIMERA_NFS_SQUASH_* constants are
 * declared in the public nfs.h (included below) so the daemon config parser can
 * reach them.
 */
struct chimera_nfs_export {
    char                       name[CHIMERA_VFS_NAME_MAX];
    char                       path[CHIMERA_VFS_PATH_MAX];
    uint16_t                   id;
    uint32_t                   access;
    uint32_t                   squash;
    uint32_t                   anonuid;
    uint32_t                   anongid;
    uint32_t                   sec_allowed;  /* CHIMERA_NFS_SEC_* mask; 0 = any */
    char                       acceptor[CHIMERA_NFS_ACCEPTOR_MAX]; /* "" = any */
    /* Deferred-reclaim head: request threads reach an export locklessly via
     * exports_by_id[], so a removal must wait out a grace period before the
     * struct is freed. */
    chimera_rcu_head           rcu;
    struct chimera_nfs_export *prev;
    struct chimera_nfs_export *next;
};

/*
 * In-memory rmtab-style mount-entry table (RFC 1813 App. I).  MOUNTPROC3_MNT
 * records an entry, UMNT/UMNTALL remove them, and DUMP enumerates them
 * (showmount -a/-d).  Advisory only and not persisted across restart.
 * hostname is the caller's address (port stripped); directory is the
 * client-requested export path.
 */
struct chimera_nfs_mount_entry {
    char                            hostname[64];
    char                            directory[MNTPATHLEN + 1];
    struct chimera_nfs_mount_entry *prev;
    struct chimera_nfs_mount_entry *next;
};

/* Prometheus instances for the NFS4.1 SEQUENCE replay cache.  All
 * counters are best-effort (not atomic); contention is low because
 * SEQUENCE handling is per-session under that session's lock. */
struct nfs4_replay_metrics {
    struct prometheus_counter          *counter;
    struct prometheus_counter_series   *hit_series;
    struct prometheus_counter_series   *seq_misordered_series;
    struct prometheus_counter_series   *bad_slot_series;
    struct prometheus_counter_series   *retry_uncached_series;
    struct prometheus_counter_series   *demoted_series;
    /* Replies held for their persistence write (nfs4_replay_hold_reply): how
     * many, the summed wait in microseconds (mean = sum / held), writes that
     * failed, and holds that ended on the deadline instead.  Counters, not a
     * histogram: this family has none. */
    struct prometheus_counter_series   *persist_held_series;
    struct prometheus_counter_series   *persist_wait_us_series;
    struct prometheus_counter_series   *persist_failed_series;
    struct prometheus_counter_series   *persist_deadline_series;
    struct prometheus_counter_instance *hit;
    struct prometheus_counter_instance *seq_misordered;
    struct prometheus_counter_instance *bad_slot;
    struct prometheus_counter_instance *retry_uncached;
    struct prometheus_counter_instance *demoted;
    struct prometheus_counter_instance *persist_held;
    struct prometheus_counter_instance *persist_wait_us;
    struct prometheus_counter_instance *persist_failed;
    struct prometheus_counter_instance *persist_deadline;
    struct prometheus_gauge            *bytes_gauge;
    struct prometheus_gauge_series     *bytes_series;
    struct prometheus_gauge_instance   *bytes_in_use;
};

/* Running totals for the NFSv4 client table: how many clients and sessions the
 * server holds right now.  One number each per process, so the cardinality is
 * fixed; per-client detail is not a metric.  The lease sweeper refreshes them
 * once per sweep, so they lag by at most one sweep interval. */
struct nfs4_table_metrics {
    struct prometheus_gauge          *clients_gauge;
    struct prometheus_gauge_series   *clients_series;
    struct prometheus_gauge_instance *clients;
    struct prometheus_gauge          *sessions_gauge;
    struct prometheus_gauge_series   *sessions_series;
    struct prometheus_gauge_instance *sessions;
    /* Sessions by lifecycle state, one series per state (HYDRATING, ACTIVE,
     * RETIRING, RECLAIMABLE), so a session stuck retiring shows up. */
    struct prometheus_gauge          *by_state_gauge;
    struct prometheus_gauge_series   *by_state_series[NFS4_SESSION_NSTATES];
    struct prometheus_gauge_instance *by_state[NFS4_SESSION_NSTATES];
};

/* Whether NFSv4 is offered, and the client ID allocator's counters (one
 * gauge, labelled by stat; see nfs_clientid_metrics_update).  5 plain stats
 * plus rejected_<status> and failed_<status> for the 6 closed-set statuses. */
#define NFS4_CLIENTID_METRIC_COUNT 17

struct nfs4_clientid_metrics {
    struct prometheus_gauge          *offered_gauge;
    struct prometheus_gauge_series   *offered_series;
    struct prometheus_gauge_instance *offered;
    struct prometheus_gauge          *alloc_gauge;
    struct prometheus_gauge_series   *alloc_series[NFS4_CLIENTID_METRIC_COUNT];
    struct prometheus_gauge_instance *alloc[NFS4_CLIENTID_METRIC_COUNT];
};

/* The NFSv4.0 reply cache is keyed per connection; see nfs4_v40_drc.{c,h}.
 * The NFSv3 DRC (struct nfs3_drc) is keyed by client address, which is the only
 * client identity NFSv3 has. */

/* uthash-tracked in-flight 4.1 session hydrate (defined in nfs4_drc.c). */
struct nfs4_drc_hydra;

struct clientid_allocator;
struct json_t;

struct chimera_server_nfs_shared {

    const struct chimera_server_config *config;
    struct chimera_vfs                 *vfs;

    /* Resolved once by nfs_clientid_resolve_config() (NULL unless the
     * allocator is configured for Type 2, "node + epoch"), and reused when
     * the allocator is actually created. */
    int                                 (*clientid_epoch_source)(
        void *,
        uint64_t *);
    void                               *clientid_epoch_source_private;

    char                                portmap_hostname[16];

    struct PORTMAP_V2                   portmap_v2;
    struct PORTMAP_V3                   portmap_v3;
    struct PORTMAP_V4                   portmap_v4;
    struct NFS_MOUNT_V3                 mount_v3;
    struct NFS_V3                       nfs_v3;
    struct NFS_V4                       nfs_v4;
    struct NFS_V4_CB                    nfs_v4_cb;
    struct NLM_V4                       nlm_v4;
    struct nlm_state                    nlm_state;
    struct SM_INTER_V1                  nsm_v1;
    struct nsm_state                    nsm_state;
    /* Set first thing in nfs_server_stop: from then on a client connection
     * that closes is the server going down, not the client going away, so
     * its persisted NSM monitor record must survive for the next instance to
     * notify. */
    _Atomic int                         stopping;
    /* Outbound NLM_GRANTED callback engine (RFC 1813 blocking-lock grant
     * delivery).  Lazily created on the first deferred grant; owns its own
     * evpl_thread, so grant delivery + retransmit never touch a core loop.
     * Forward-declared in nfs_nlm_granted.h. */
    struct nlm_granter                 *nlm_granter;

    struct chimera_nfs_export          *exports;
    evpl_mutex_t                        exports_lock;
    int                                 num_exports;
    /* Concurrent-export count cap, snapshotted from the server config
     * (server.protocols.nfs.max_exports) at init; enforced in
     * chimera_nfs_add_export(). */
    uint32_t                            max_exports;
    /* Direct id -> export index for O(1) per-request attribution.  Sized by
     * the wire-format id space (16-bit id in every file handle), not by the
     * count cap, so any id in 1..CHIMERA_NFS_EXPORT_ID_MAX may be pinned.
     * Slot 0 is unused (id 0 is reserved as "invalid"); ids are assigned
     * sequentially starting at 1.  Reads on the request hot path are lockless
     * (entries are stable once published; removal is a rare REST operation
     * guarded by exports_lock). */
    uint16_t                            next_export_id;
    struct chimera_nfs_export          *exports_by_id[CHIMERA_NFS_EXPORT_ID_MAX + 1];

    /* Root ("/") export state.  When a "/" export exists the NFSv4 namespace
     * root is that export's real backend directory rather than the synthetic
     * pseudo-root, and sibling exports are grafted over it as junctions at
     * LOOKUP (the NFS-Ganesha Pseudo="/" model).
     *
     * root_export_id is the live "/" export's id (0 = none).  Written under
     * exports_lock; read locklessly on the LOOKUP/LOOKUPP/SECINFO fast path
     * under the same publication rules as exports_by_id.
     *
     * root_export_fh is the resolved backend root FH for that export, primed
     * by PUTROOTFH (and the lazy resolve in nfs4_root_export_fh_get) and used
     * to recognize "the current FH is the namespace root".  Valid only while
     * root_export_fh_id == root_export_id; all three fields are guarded by
     * exports_lock. */
    uint16_t                            root_export_id;
    uint16_t                            root_export_fh_id;
    uint32_t                            root_export_fh_len;
    uint8_t                             root_export_fh[CHIMERA_VFS_FH_SIZE];

    /* File-handle signing.  fh_sign gates the SipHash MAC appended to every
     * wire file handle (default on); fh_key is the 128-bit server secret used
     * for that MAC, generated once and persisted under state_dir so handles
     * survive a restart (a config-supplied key overrides). */
    int                                 fh_sign;
    uint8_t                             fh_key[16];
    /* Fleet-wide V2 signing keys; handles are minted V2 once it is ready. */
    struct nfs_fh_keyring_state         nfs_fh_keyring;

    /* True once the RPCSEC_GSS (Kerberos) acceptor is installed, snapshotted
     * from server.protocols.nfs.auth.kerberos_enabled at init.
     * Security-flavor advertisement consults it so we never offer a flavor
     * the RPC layer cannot accept. */
    int                                 gss_enabled;

    struct chimera_nfs_mount_entry     *mount_entries;
    evpl_mutex_t                        mount_entries_lock;
    int                                 num_mount_entries;
    struct evpl_endpoint               *nfs_endpoint;
    struct evpl_endpoint               *mount_endpoint;
    struct evpl_endpoint               *portmap_endpoint;
    struct evpl_endpoint               *nfs_rdma_endpoint;
    struct evpl_endpoint               *nlm_endpoint;
    struct evpl_endpoint               *nsm_endpoint;

    struct evpl_rpc2_server            *portmap_server;
    struct evpl_rpc2_server            *mount_server;
    struct evpl_rpc2_server            *nfs_server;
    struct evpl_rpc2_server            *nfs_rdma_server;
    struct evpl_rpc2_server            *nlm_server;
    struct evpl_rpc2_server            *nsm_server;

    uint64_t                            nfs_verifier;

    /* Stable identity of this server instance among any peers sharing the same
     * backing KV store.  Namespaces every persisted record and the stateid
     * epoch so N instances over one store never collide and each reloads only
     * its own state.  From server.protocols.nfs.node_id, else derived from
     * the machine name (see nfs_server_init).  Range 1..0xFFFE.  Client IDs
     * are not namespaced by it: they come from the client ID allocator's
     * grant, and the Type 1 CHIMERA_NODE_ID (1..1023) is a different,
     * unrelated node id. */
    uint16_t                            node_id;

    /* NFSv4.1 server identity returned by EXCHANGE_ID.  Opaque, up to 1024
     * bytes each (RFC 8881).  Equal major IDs mean shared client ID state, so a
     * server that does not share state must have a distinct major.  Default
     * from the machine ID; overridden by server.protocols.nfs.server_scope and
     * .owner_major, which are independent of each other and of node_id.  The
     * owner minor ID is node_id. */
    uint32_t                            server_scope_len;
    uint8_t                             server_scope[CHIMERA_NFS_IDENTITY_MAX];
    uint32_t                            owner_major_len;
    uint8_t                             owner_major[CHIMERA_NFS_IDENTITY_MAX];

    /* Lease management (Phase 3).  Set from defaults at init; future
     * config knobs would override these in nfs_server_init. */
    uint32_t                            nfs_lease_time_s;
    uint32_t                            nfs_grace_time_s;
    uint32_t                            nfs_courtesy_time_s;
    /* Fore-channel slot cap: what CREATE_SESSION grants and a rebuilt session
     * keeps. */
    uint32_t                            nfs4_max_slots;

    struct nfs4_client_table            nfs4_shared_clients;
    /* NFSv4 client ID allocator (clientid_allocator.h): the resolved
     * configuration from nfs_server_init, the allocator itself from
     * nfs_server_start.  nfs4_offered is 0 when the configuration was
     * rejected, in which case the NFSv4 program is never registered. */
    struct clientid_allocator          *clientid_alloc;
    struct json_t                      *clientid_config;
    int                                 nfs4_offered;
    struct nfs_state_table              nfs4_state_table;
    struct nfs_layout_table             nfs4_layout_table;   /* fh -> layout holders */
    struct nfs_pnfs_devcache            nfs4_pnfs_devcache;  /* sourced deviceid -> descriptor */
    /* Server threads whose callback doorbell is armed.  A producer on another
     * thread may only touch a thread's cb_assoc_queue while holding this lock
     * and finding the thread listed, because the thread unlists itself before
     * it is freed.  See nfs4_session_assoc_detach_all. */
    evpl_mutex_t                        cb_threads_lock;
    struct chimera_server_nfs_thread   *cb_threads;
    struct nfs_recovery                 nfs4_recovery;
    /* Feeds a backend's "kept claims may be lost" report into nfs4_recovery
     * (nfs_recovery_claims_lost). */
    struct chimera_vfs_claims_lost_cb   claims_lost_cb;

    struct prometheus_histogram        *op_histogram;
    struct prometheus_metrics          *metrics;
    struct nfs4_replay_metrics          replay_metrics;
    struct nfs4_table_metrics           table_metrics;
    /* Kerberos context table series; set up only with Kerberos enabled, and
     * refreshed once a second from one thread's timer (gss_stats_claimed). */
    struct nfs_gss_metrics              gss_metrics;
    _Atomic int                         gss_stats_claimed;
    struct nfs4_layout_metrics          layout_metrics;
    struct nfs4_clientid_metrics        clientid_metrics;
    /* Refreshes clientid_metrics from an allocator stats snapshot; set by
     * the server (nfs.c), called by the lease sweeper.  NULL in unit tests
     * that build the sweeper without the server. */
    void                                (*clientid_metrics_update)(
        struct chimera_server_nfs_shared *shared);
    struct nfs4_v40_drc                 v40_drc;
    struct nfs3_drc                     nfs3_drc;

    /* Dedup / negative-cache for in-flight lazy 4.1 session hydrates, keyed by
     * sessionid (see nfs4_drc_session_hydrate). */
    evpl_mutex_t                        nfs4_drc_hydra_lock;
    struct nfs4_drc_hydra              *nfs4_drc_hydra;
    _Atomic uint32_t                    nfs4_drc_hydrating; /* hydrates not yet settled */
};

/* Forward decl for the per-thread lease sweeper (defined in nfs4_lease.h). */
struct nfs_lease_sweeper;

struct nlm_lock_resume;

struct chimera_server_nfs_thread {
    struct evpl_rpc2_thread          *rpc2_thread;
    struct chimera_server_nfs_shared *shared;
    struct chimera_vfs_thread        *vfs_thread;
    struct chimera_vfs               *vfs;
    struct evpl                      *evpl;
    struct nfs_lease_sweeper         *lease_sweeper;
    struct evpl_timer                 gss_stats_timer;
    int                               gss_stats_timer_armed;
    struct evpl_rpc2_thread          *nfs_server_thread;
    struct evpl_rpc2_thread          *mount_server_thread;
    struct evpl_rpc2_thread          *portmap_server_thread;
    int                               active;
    int                               again;
    int                               active_requests;
    struct nfs_request               *free_requests;

    /* Delegation callback recall marshalling.  A recall is triggered by a
     * conflicting op on an arbitrary thread, but the callback connection is
     * owned by one thread's evpl and evpl sends are not cross-thread safe.
     * break_cb pushes the delegation onto the owner thread's queue (under
     * cb_recall_lock) and rings cb_doorbell; the owner thread drains the
     * queue and sends CB_RECALL.  See nfs4_callback.c. */
    struct evpl_doorbell              cb_doorbell;
    evpl_mutex_t                      cb_recall_lock;
    struct nfs_delegation            *cb_recall_queue; /* via deleg->recall_qnext */
    /* Cross-thread pNFS CB_LAYOUTRECALL marshalling (same rationale as
     * cb_recall_queue, but for layout holders).  Via layout->recall_qnext. */
    struct nfs_layout_state          *cb_layoutrecall_queue;
    /* CB_LAYOUTRECALL re-sends waiting on their timer (nfs4_cb.c); only this
     * thread touches the list. */
    struct nfs4_cb_layout_retry      *cb_layout_retries;
    /* Deferred-op resumes bounced back to their home thread: a layout recall
     * completes (LAYOUTRETURN) on the backchannel owner thread, but the deferred
     * op's request/iovecs are owned by the thread that received it.  See
     * nfs4_cb_resume_bounce / nfs4_cb_drain_resume_queue in nfs4_cb.c. */
    struct nfs4_cb_resume_ctx        *cb_resume_queue;
    /* Cross-thread CB_GETATTR work (request to the deleg holder's thread, and
     * the response back to the requester's thread).  Protected by
     * cb_recall_lock and drained by cb_doorbell.  See nfs4_callback.c. */
    struct nfs4_cb_getattr           *cb_getattr_queue;
    /* Callback channels whose last reference was dropped off the owner thread
     * (e.g. the lease sweeper expiring a client).  The owner thread frees them
     * from the cb_doorbell drain so the free cannot race in-flight CB reply
     * handling on this thread.  Linked via nfs4_cb_client->teardown_next,
     * protected by cb_recall_lock.  See nfs4_callback.c. */
    struct nfs4_cb_client            *cb_teardown_queue;
    /* Associations of this thread's connections whose session retired: their
     * removal from the connection's list, which only this thread may change
     * (nfs4_session_assoc_detach_all, nfs4_assoc_drain_queue).  The queue
     * entry is the association itself, linked via rq_next/rq_prev under
     * cb_recall_lock; the connection's disconnect walk unlinks any entry of
     * its own still here.  Registered in shared->cb_threads while the thread
     * is alive (cb_threads_next, shared->cb_threads_lock). */
    struct nfs4_assoc                *cb_assoc_queue;
    struct chimera_server_nfs_thread *cb_threads_next;
    uint8_t                           cb_doorbell_armed;

    /* NLM deferred lock-acquire completions bounced back to their home
     * thread.  A blocking LOCK's grant lands on whichever thread released
     * the conflict (or on the claim core's service thread), but the reply
     * rides the connection's evpl and the teardown uses this thread's VFS
     * thread -- neither is cross-thread safe.  Its own doorbell rather than
     * cb_doorbell, so NLM does not pull the NFSv4 callback machinery into
     * targets that link one without the other.  See nfs_nlm.c. */
    struct evpl_doorbell              nlm_doorbell;
    evpl_mutex_t                      nlm_resume_lock;
    struct nlm_lock_resume           *nlm_resume_queue;
    uint8_t                           nlm_doorbell_armed;

    /* NFSv3 DRC retransmits held while their original executes.  The original
     * may complete on any thread, but a held request can only be answered or
     * released on the thread that owns its connection.  Completion moves the
     * waiter to this thread's mailbox (under drc_mbox_lock) and rings
     * drc_doorbell; drc_held lists every waiter this thread owns, for the
     * hold-deadline timer and for disconnect.  See nfs3_drc.c. */
    struct evpl_doorbell              drc_doorbell;
    struct evpl_timer                 drc_timer;  /* one-shot, only while held */
    evpl_mutex_t                      drc_mbox_lock;
    struct nfs3_drc_waiter           *drc_mbox;   /* via waiter->qnext */
    struct nfs3_drc_waiter           *drc_held;   /* via waiter->tprev/tnext */
    struct nfs3_drc_delay_ctx        *drc_parked; /* test delay only */
    struct nfs4_compound_gate_ctx    *compound_parked; /* test gate only */
    struct nfs4_drc_delayed_put      *drc_put_parked;  /* test hooks only */
    struct nfs4_reply_hold           *drc_reply_held;  /* replies held for their KV write */
    bool                              drc_hold_closed; /* thread teardown began: no new holds */
    uint8_t                           drc_armed;
    uint8_t                           drc_timer_armed;
};

struct nfs_request;

/* The request owns one reference on each session it points at (req->session,
 * req->replay_session, req->admitted_session).  The setter moves req->session
 * to a new session; the release unadmits the request if it was admitted, then
 * drops all three references, and is called from nfs_request_free. */
void nfs4_request_set_session(
    struct nfs_request  *req,
    struct nfs4_session *session);
void nfs4_request_release_sessions(
    struct nfs_request *req);

static inline struct nfs_request *
nfs_request_alloc(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct evpl_rpc2_encoding        *encoding)
{
    struct nfs_request *req;

    if (thread->free_requests) {
        req = thread->free_requests;
        LL_DELETE(thread->free_requests, req);
    } else {
        req         = calloc(1, sizeof(*req));
        req->thread = thread;
    }


    req->conn     = conn;
    req->encoding = encoding;

    req->session                  = NULL;
    req->admitted_session         = NULL;
    req->replay_slot              = NULL;
    req->replay_session           = NULL;
    req->replay_slot_id           = 0;
    req->replay_over_limit        = false;
    req->gss_service              = 0;
    req->reply_room               = -1;
    req->layoutget_maxcount_asked = 0;
    req->replay_action            = NFS4_REPLAY_ACTION_NONE;

    /* Root span for this NFS request (a single NFSv3 op, or a whole NFSv4
     * COMPOUND).  Parent the VFS ops it issues under it; propagation in
     * chimera_vfs_complete keeps the linkage across the request's async ops. */
    otel_span_start(&req->otel, "nfs", OTEL_SPAN_SERVER);
    thread->vfs_thread->otel_parent = &req->otel;

    thread->active_requests++;

    return req;
} /* nfs_request_alloc */

static inline void
nfs_request_free(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req)
{
    /* End the request span and drop the trace parent so a later VFS op cannot
     * attach to this (now recycled) request's span. */
    otel_span_end(&req->otel);
    thread->vfs_thread->otel_parent = NULL;

    /* Every exit path funnels here; the release also undoes any admission. */
    nfs4_request_release_sessions(req);

    thread->active_requests--;
    LL_PREPEND(thread->free_requests, req);
} /* nfs_request_free */

/*
 * Map RPC2 credentials to VFS credentials.
 *
 * This converts the protocol-specific evpl_rpc2_cred to the
 * protocol-independent chimera_vfs_cred used by the VFS layer.
 *
 * For AUTH_SYS, UNIX credentials are extracted directly.
 * For AUTH_NONE or unknown, anonymous credentials are used.
 *
 * @param vfs_cred    Output VFS credentials
 * @param rpc_cred    Input RPC credentials
 */
static inline void
chimera_nfs_map_cred(
    struct chimera_vfs_cred     *vfs_cred,
    const struct evpl_rpc2_cred *rpc_cred)
{
    if (!rpc_cred || rpc_cred->flavor == EVPL_RPC2_AUTH_NONE) {
        /* Anonymous credentials */
        chimera_vfs_cred_init_anonymous(vfs_cred,
                                        CHIMERA_VFS_ANON_UID,
                                        CHIMERA_VFS_ANON_GID);
    } else if (rpc_cred->flavor == EVPL_RPC2_AUTH_SYS) {
        /* UNIX credentials */
        chimera_vfs_cred_init_unix(vfs_cred,
                                   rpc_cred->authsys.uid,
                                   rpc_cred->authsys.gid,
                                   rpc_cred->authsys.num_gids,
                                   rpc_cred->authsys.gids);
    } else if (rpc_cred->flavor == EVPL_RPC2_AUTH_RPCSEC_GSS) {
        /* RPCSEC_GSS: map the authenticated principal to a UNIX identity. */
        chimera_nfs_gss_map_principal(rpc_cred->gss.principal,
                                      rpc_cred->gss.acceptor, vfs_cred);
    } else {
        /* Unknown auth flavor - use anonymous */
        chimera_vfs_cred_init_anonymous(vfs_cred,
                                        CHIMERA_VFS_ANON_UID,
                                        CHIMERA_VFS_ANON_GID);
    }

    /* NFS callers are stateless remote clients: their open(2)s happened on
     * machines this server never saw, so the engine's per-op data gates
     * apply the nfsd-style owner override for them (see the flag's comment
     * in vfs_cred.h). */
    vfs_cred->flags |= CHIMERA_VFS_CRED_FLAG_OWNER_OVERRIDE;
} /* chimera_nfs_map_cred */

/*
 * Classify an RPC credential into a CHIMERA_NFS_SEC_* bit for per-export
 * security-flavor policy.  AUTH_SYS and AUTH_NONE both map to "sys";
 * RPCSEC_GSS maps to krb5 / krb5i / krb5p by its negotiated GSS service.
 */
static inline uint32_t
chimera_nfs_sec_bit(const struct evpl_rpc2_cred *rpc_cred)
{
    if (rpc_cred && rpc_cred->flavor == EVPL_RPC2_AUTH_RPCSEC_GSS) {
        switch (rpc_cred->gss.service) {
            case EVPL_RPC2_GSS_SVC_INTEGRITY:
                return CHIMERA_NFS_SEC_KRB5I;
            case EVPL_RPC2_GSS_SVC_PRIVACY:
                return CHIMERA_NFS_SEC_KRB5P;
            default:
                return CHIMERA_NFS_SEC_KRB5;
        } /* switch */
    }
    return CHIMERA_NFS_SEC_SYS;
} /* chimera_nfs_sec_bit */

enum chimera_nfs_sec_result {
    CHIMERA_NFS_SEC_PERMIT = 0,
    CHIMERA_NFS_SEC_WRONG_FLAVOR,   /* answer WRONGSEC: the client renegotiates */
    CHIMERA_NFS_SEC_WRONG_ACCEPTOR, /* answer ACCESS: no flavor would help */
};

/*
 * Whether an export admits a request: its security flavor, and the acceptor
 * of its RPCSEC_GSS context.  An export with no flavor policy (sec_allowed ==
 * 0) permits every flavor; one with no acceptor ("") permits every acceptor.
 * An export that names an acceptor admits only a request whose context that
 * server principal accepted, so a caller without RPCSEC_GSS is refused too.
 * The flavor is checked first, so a caller on the wrong flavor still learns
 * to renegotiate.
 */
static inline enum chimera_nfs_sec_result
chimera_nfs_export_sec_check(
    const struct chimera_nfs_export *export,
    const struct nfs_request *req)
{
    if (!export) {
        return CHIMERA_NFS_SEC_PERMIT;
    }
    if (export->sec_allowed != 0 && (export->sec_allowed & req->sec_bit) == 0) {
        return CHIMERA_NFS_SEC_WRONG_FLAVOR;
    }
    if (export->acceptor[0] &&
        (!req->acceptor_principal ||
         strcmp(export->acceptor, req->acceptor_principal) != 0)) {
        return CHIMERA_NFS_SEC_WRONG_ACCEPTOR;
    }
    return CHIMERA_NFS_SEC_PERMIT;
} /* chimera_nfs_export_sec_check */

/*
 * True iff export_id names a live export configured read-only.
 *
 * Export id 0 (pseudo-root / no export) returns false; the pseudo-root's own
 * immutability is enforced elsewhere.  An unknown id also returns false, which
 * is fail-open for this gate: the handle either fails at the VFS layer because
 * its mount is gone, or -- if the mount survives because another export still
 * references it -- is treated as unrestricted.  Removing an export unlinks only
 * the export record (chimera_nfs_remove_export) and unmounts nothing, so a
 * client holding handles minted under a deleted read-only export keeps them
 * usable.  The same fail-open applies to the squash and sec policies; closing
 * it means rejecting well-formed handles that name an unknown export at decode
 * time, not patching each policy check.
 */
static inline int
chimera_nfs_export_id_is_ro(
    struct chimera_server_nfs_shared *shared,
    uint16_t                          export_id)
{
    const struct chimera_nfs_export *export =
        chimera_nfs_get_export_by_id(shared, export_id);

    /* access is a CHIMERA_NFS_EXPORT_ACCESS_* bitmask (see nfs.h); test the RO
     * bit rather than comparing the whole mask so an over-set value such as
     * RO|RW fails closed instead of silently granting write access. */
    return export && (export->access & CHIMERA_NFS_EXPORT_ACCESS_RO) != 0;
} /* chimera_nfs_export_id_is_ro */

/*
 * Map the RPC credential into a request and snapshot it as the pre-squash
 * original.  Use this from every proc/compound entry instead of calling
 * chimera_nfs_map_cred directly so that file-handle decoding can recompute the
 * effective (squashed) credential from a stable baseline.
 */
static inline void
chimera_nfs_map_cred_req(
    struct nfs_request          *req,
    const struct evpl_rpc2_cred *rpc_cred)
{
    chimera_nfs_map_cred(&req->cred, rpc_cred);
    req->orig_cred          = req->cred;
    req->sec_bit            = chimera_nfs_sec_bit(rpc_cred);
    req->acceptor_principal =
        (rpc_cred && rpc_cred->flavor == EVPL_RPC2_AUTH_RPCSEC_GSS &&
         rpc_cred->gss.acceptor && rpc_cred->gss.acceptor[0]) ?
        rpc_cred->gss.acceptor : NULL;
} /* chimera_nfs_map_cred_req */

/*
 * Squash a credential according to an export's policy.
 *
 *   SQUASH_ALL  : every caller is mapped to the export's anon identity.
 *   SQUASH_ROOT : a UNIX uid 0 is mapped to anon; everyone else passes through.
 *   SQUASH_NONE : credentials pass through unchanged.
 *
 * chimera_vfs_cred_init_anonymous() also clears the supplementary groups, which
 * is the required behavior for a squashed caller.  It clears the flags too, so
 * the owner override chimera_nfs_map_cred stamped is carried across: a
 * squashed caller is still a stateless NFS client.
 */
static inline void
chimera_nfs_squash_cred(
    struct chimera_vfs_cred *cred,
    const struct chimera_nfs_export *export)
{
    uint32_t keep;

    if (!export) {
        return;
    }

    keep = cred->flags & CHIMERA_VFS_CRED_FLAG_OWNER_OVERRIDE;

    switch (export->squash) {
        case CHIMERA_NFS_SQUASH_ALL:
            chimera_vfs_cred_init_anonymous(cred, export->anonuid, export->anongid);
            cred->flags |= keep;
            break;
        case CHIMERA_NFS_SQUASH_ROOT:
            if (cred->flavor == CHIMERA_VFS_AUTH_UNIX && cred->uid == 0) {
                chimera_vfs_cred_init_anonymous(cred, export->anonuid, export->anongid);
                cred->flags |= keep;
            }
            break;
        case CHIMERA_NFS_SQUASH_NONE:
        default:
            break;
    } /* switch */
} /* chimera_nfs_squash_cred */

/*
 * Authenticate a wire handle without touching request state: V2 against the
 * fleet keyring once it is loaded, V1 against the per-server key (so handles
 * minted before the keyring existed keep working).  Used for the current fh
 * and for secondary handles (RENAME/LINK target directory, NLM lock handle).
 */
static inline int
chimera_nfs_fh_verify(
    struct chimera_server_nfs_shared *shared,
    const void                       *wire,
    int                               wirelen,
    uint16_t                         *export_id,
    uint8_t                          *vfs_fh,
    int                              *vfs_len)
{
    enum chimera_nfs_fh_authn_kind authn;

    return chimera_nfs_fh_unwrap_ring(wire, wirelen, export_id, vfs_fh, vfs_len,
                                      nfs_fh_keyring_ready(&shared->nfs_fh_keyring) ?
                                      &shared->nfs_fh_keyring.ring : NULL,
                                      shared->fh_key, shared->fh_sign, &authn);
} /* chimera_nfs_fh_verify */

/*
 * Decode an incoming wire file handle: authenticate it, recover the inner VFS
 * handle into vfs_fh/vfs_len and the owning export id into req->export_id, and
 * apply that export's squash policy to req->cred.
 *
 * Returns CHIMERA_NFS_FH_OK on success or CHIMERA_NFS_FH_BADHANDLE if the
 * handle is malformed or fails authentication.  A well-formed handle naming an
 * unknown export still succeeds (export_id is set, squash is a no-op); the VFS
 * layer rejects the inner handle with a stale error in that case.
 */
static inline int
chimera_nfs_fh_decode(
    struct nfs_request *req,
    const void         *wire,
    int                 wirelen,
    uint8_t            *vfs_fh,
    int                *vfs_len)
{
    struct chimera_server_nfs_shared *shared = req->thread->shared;
    const struct chimera_nfs_export *export;
    int                               rc;

    rc = chimera_nfs_fh_verify(shared, wire, wirelen, &req->export_id,
                               vfs_fh, vfs_len);

    if (rc != CHIMERA_NFS_FH_OK) {
        return rc;
    }

    /* Recompute the effective credential from the pre-squash original so that
     * switching exports within a compound applies the new export's policy
     * rather than stacking on a previous squash. */
    export = chimera_nfs_get_export_by_id(shared, req->export_id);

    /* Enforce the export's security policy, flavor first: a handle that
     * authenticates fine but arrives under a flavor the export does not permit
     * is rejected (NFS4ERR_WRONGSEC), which drives the client to renegotiate
     * via SECINFO.  Then the acceptor: a request under a Kerberos acceptor the
     * export does not name is refused with NFS4ERR_ACCESS, since no flavor
     * the client could switch to would help. */
    switch (chimera_nfs_export_sec_check(export, req)) {
        case CHIMERA_NFS_SEC_WRONG_FLAVOR:
            return CHIMERA_NFS_FH_WRONGSEC;
        case CHIMERA_NFS_SEC_WRONG_ACCEPTOR:
            return CHIMERA_NFS_FH_ACCESS;
        default:
            break;
    } /* switch */

    req->cred = req->orig_cred;
    chimera_nfs_squash_cred(&req->cred, export);

    return CHIMERA_NFS_FH_OK;
} /* chimera_nfs_fh_decode */

/*
 * True when ".." from `fh` must stay at `fh` because following it would leave
 * the request's export.  The VFS follows ".." from a mount's root to the
 * directory holding its mount point, as Linux does; like nfsd, the server
 * stops at the root of the mount the export sits on (or at any mount root
 * when the handle carries no export).  This covers mount roots only: the root
 * of an export whose path lies below its mount's root is an ordinary
 * directory, recognized by chimera_nfs_export_root_check().  See nfs.c.
 */
int
chimera_nfs_dotdot_stays(
    struct nfs_request *req,
    const uint8_t      *fh,
    int                 fhlen);

/*
 * True when `fh` is the root of the VFS mount it lies on, whatever export the
 * request carries.
 */
int
chimera_nfs_fh_is_mount_root(
    struct nfs_request *req,
    const uint8_t      *fh,
    int                 fhlen);

/* The answer of chimera_nfs_export_root_check. */
enum chimera_nfs_export_root {
    /* Not the root of a subdirectory export: ".." is the VFS's to answer. */
    CHIMERA_NFS_EXPORT_ROOT_NO = 0,
    /* The root of the request's export, an ordinary directory of its mount:
     * ".." would leave the export. */
    CHIMERA_NFS_EXPORT_ROOT_YES,
    /* The root of the request's export cannot be told, so neither can whether
     * ".." from this handle would leave it.  The caller refuses ".." rather
     * than answer either way. */
    CHIMERA_NFS_EXPORT_ROOT_UNKNOWN,
};

/* Continuation for chimera_nfs_export_root_check, with its answer. */
typedef void (*chimera_nfs_export_root_cb_t)(
    struct nfs_request          *req,
    enum chimera_nfs_export_root at);

/*
 * Ask whether `fh` is the root of the request's export where that root is an
 * ordinary directory, and continue via resume(req, at).  resume may run
 * synchronously.  `fh` is a VFS handle (the decoded form, not a wire handle);
 * it is copied, so it need only be valid for the call.
 *
 * The answer is YES when `fh` is the root of the request's export AND that
 * export sits below a mount root.
 *
 * It is UNKNOWN when the export's root cannot be found: a non-zero export id
 * with no export record (a removed export), an export path that does not
 * resolve for any reason (its directory renamed or removed, a backend error),
 * or a handle length outside [0, CHIMERA_VFS_FH_SIZE] that reaches the
 * resolve.  In that state the answer is UNKNOWN for every handle of the
 * export, not only for what was its root.
 *
 * It is NO for any other handle, for export id 0, for an export of the
 * namespace root, and for every handle on the mount of an export whose path
 * compares equal to that mount's -- including the export's root, which is a
 * mount root and belongs to chimera_nfs_dotdot_stays().  A caller needing "is
 * this any export root" must ask both.
 *
 * Unless one of the early answers above applies, the export's path is
 * resolved from the namespace root on every call, with a root credential.
 * Nothing is cached, so the root is whatever directory the path names now: a
 * handle to a directory that used to be the root and has been replaced at
 * that path is an ordinary handle, as is one renamed out of the export.  See
 * nfs.c.
 */
void
chimera_nfs_export_root_check(
    struct nfs_request          *req,
    const uint8_t               *fh,
    int                          fhlen,
    chimera_nfs_export_root_cb_t resume);

/*
 * chimera_nfs_find_export_path(), also reporting in *out_suffix_offset where
 * the client's part of the path begins in *out_full_path: the export's own
 * path lies before it (with the separating '/', when one was added) and the
 * client's suffix from it on -- an empty string when the client named the
 * export itself.  MOUNT resolves the two parts separately (nfs_mount.c).
 */
int
chimera_nfs_find_export_split(
    void                             *nfs_shared,
    const char                       *path,
    uint32_t                          path_len,
    char                            **out_full_path,
    size_t                           *out_suffix_offset,
    const struct chimera_nfs_export **out_export);

/*
 * Set the request's current export (when known directly, e.g. resolved by name
 * at the NFSv4 pseudo-fs or NFSv3 MOUNT) and apply its squash policy.  Child
 * handles minted in the reply inherit this export id.
 */
static inline void
chimera_nfs_set_export(
    struct nfs_request *req,
    const struct chimera_nfs_export *export)
{
    req->export_id = export ? export->id : 0;
    req->cred      = req->orig_cred;
    chimera_nfs_squash_cred(&req->cred, export);
} /* chimera_nfs_set_export */

/*
 * Encode a VFS file handle for the wire, stamped with `export_id`: V2 with the
 * fleet keyring once it is loaded, otherwise V1 with the per-server key (or
 * plain when signing is off).  For reply paths without a request (attribute
 * encoding, callbacks).  out must hold at least CHIMERA_NFS_FH_MAX bytes.
 */
static inline void
chimera_nfs_fh_encode_shared(
    struct chimera_server_nfs_shared *shared,
    uint16_t                          export_id,
    const uint8_t                    *vfs_fh,
    int                               vfs_len,
    uint8_t                          *out,
    int                              *outlen)
{
    if (shared->fh_sign && nfs_fh_keyring_ready(&shared->nfs_fh_keyring)) {
        /* No V1 fallback once the ring is loaded: peers could not verify it.
         * A bad length leaves *outlen 0, as V1 does; a missing key is a broken
         * load invariant. */
        if (chimera_nfs_fh_wrap_v2(out, outlen, export_id, vfs_fh, vfs_len,
                                   &shared->nfs_fh_keyring.ring) != CHIMERA_NFS_FH_OK) {
            chimera_nfs_abort_if(vfs_len >= 0 && vfs_len <= CHIMERA_VFS_FH_SIZE,
                                 "NFS FH keyring has no usable signing key");
        }
        return;
    }
    chimera_nfs_fh_wrap(out, outlen, export_id, vfs_fh, vfs_len,
                        shared->fh_key, shared->fh_sign);
} /* chimera_nfs_fh_encode_shared */

/*
 * Encode a VFS file handle for the wire, stamping it with the request's current
 * export id (inherited by child handles minted in a reply) and signing it if
 * enabled.  out must hold at least CHIMERA_NFS_FH_MAX bytes.
 */
static inline void
chimera_nfs_fh_encode(
    struct nfs_request *req,
    const uint8_t      *vfs_fh,
    int                 vfs_len,
    uint8_t            *out,
    int                *outlen)
{
    chimera_nfs_fh_encode_shared(req->thread->shared, req->export_id,
                                 vfs_fh, vfs_len, out, outlen);
} /* chimera_nfs_fh_encode */

/*
 * Populate `out` (capacity >= 4) with the secinfo4 entries advertising an
 * export's allowed security flavors.  An export with no explicit policy
 * (sec_allowed == 0) advertises everything chimera supports.  `gss_enabled` is
 * the server's live RPCSEC_GSS state (shared->gss_enabled).  Returns the
 * number of entries written, in the server's preference order.
 */
static inline int
chimera_nfs_fill_secinfo(
    struct secinfo4 *out,
    uint32_t         sec_allowed,
    int              gss_enabled)
{
    /* Kerberos v5 mechanism OID 1.2.840.113554.1.2.2 (RFC 1964). */
    static const uint8_t krb5_oid[9] = {
        0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02
    };
    uint32_t             mask = sec_allowed ? sec_allowed : CHIMERA_NFS_SEC_ALL;
    int                  n    = 0;

    /* *INDENT-OFF* */
    /* uncrustify oscillates on the column alignment of this initializer, so
     * format it by hand (see the same treatment of the OID tables in
     * nfs4_proc_exchange_id.c). */
    static const struct {
        uint32_t bit;
        uint32_t service;
    } gss_flavors[] = {
        { CHIMERA_NFS_SEC_KRB5,  RPC_GSS_SVC_NONE },
        { CHIMERA_NFS_SEC_KRB5I, RPC_GSS_SVC_INTEGRITY },
        { CHIMERA_NFS_SEC_KRB5P, RPC_GSS_SVC_PRIVACY },
    };
    /* *INDENT-ON* */
    unsigned i;

    /* RFC 7530 §3.2.1.1 / §16.31: SECINFO must report flavors the server will
     * actually accept.  Without the Kerberos acceptor installed (default:
     * server.protocols.nfs.auth.kerberos_enabled is off) an RPCSEC_GSS
     * client would be rejected at the RPC layer, so suppress the krb5 triples
     * -- but only when AUTH_SYS survives, since an export explicitly
     * configured for GSS alone must not be silently downgraded to an empty
     * (or AUTH_SYS) list. */
    if (!gss_enabled && (mask & CHIMERA_NFS_SEC_SYS)) {
        mask &= ~(CHIMERA_NFS_SEC_KRB5 | CHIMERA_NFS_SEC_KRB5I |
                  CHIMERA_NFS_SEC_KRB5P);
    }

    if (mask & CHIMERA_NFS_SEC_SYS) {
        out[n++].flavor = AUTH_SYS;
    }
    for (i = 0; i < sizeof(gss_flavors) / sizeof(gss_flavors[0]); i++) {
        if (mask & gss_flavors[i].bit) {
            out[n].flavor                   = RPCSEC_GSS;
            out[n].flavor_info.oid.oid.len  = sizeof(krb5_oid);
            out[n].flavor_info.oid.oid.data = (void *) krb5_oid;
            out[n].flavor_info.qop          = 0;
            out[n].flavor_info.service      = gss_flavors[i].service;
            n++;
        }
    }
    return n;
} /* chimera_nfs_fill_secinfo */
