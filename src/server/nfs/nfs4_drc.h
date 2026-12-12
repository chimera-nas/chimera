// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include <stdbool.h>
#include <stdint.h>

#include "nfs4_xdr.h"
#include "evpl/evpl.h"
#include "evpl/evpl_rpc2_gss.h"

struct chimera_vfs_thread;
struct chimera_server_nfs_thread;
struct chimera_server_nfs_shared;
struct nfs4_session;
struct nfs4_client_principal;

/*
 * Persistent NFSv4.1 reply cache (DRC), gated by
 * server.protocols.nfs.versions.4.drc.
 *
 * Write path (hot, write-only): when a persistent session caches a reply,
 * nfs4_drc_persist_reply write-throughs {sessionid,slot,seqid -> bytes} to the
 * KV store; nfs4_drc_delete_reply drops the prior seqid on slot advance.  A
 * session-metadata record (nfs4_drc_persist_session) lets a node rebuild the
 * session -- with its original sessionid -- and its owning client, so a
 * retransmit resolves and replays.  None of these read the KV store.
 *
 * The session + reply records are keyed by the (globally unique) sessionid, not
 * by node, so they follow a client across a failover.  Read path (lazy):
 * nfs4_drc_session_hydrate reconstructs one session's records on demand, the
 * first time a client presents an unknown sessionid to whatever node it
 * reconnects to (see nfs4_proc_sequence / nfs4_proc_bind_conn_to_session).
 * A rebuilt session's slots start in NFS4_SLOT_RESYNC; the reply scan moves
 * those with a record to CACHED, and once it has finished any other slot takes
 * the client's seqid on its first request (until then such a request is
 * answered NFS4ERR_DELAY).  RFC 8881 section 2.10.6.5 wants the slot table
 * persisted; the seqids of uncached slots are not, so they are recovered from
 * the client.  A stale record is deleted once the scan completes, so a later
 * restart cannot install it over a slot the client has moved past (a KEPT
 * record neither installs nor is deleted).
 */

/* Completion of a reply-record write: `error` is 0 (CHIMERA_VFS_OK) once the
 * record is stored, otherwise the VFS error (or a negative value when the write
 * was refused or dropped before it was issued).  Runs on the calling thread,
 * exactly once, and possibly BEFORE nfs4_drc_persist_reply returns, so the
 * caller must be ready for that.  The inline cases are: the argument check in
 * nfs4_drc_persist_reply, the test hooks' put_fail, the VFS refusing the put
 * before dispatch (no KV module or no KV capability: ESTALE / ENOTSUP), and a
 * backend that completes inside its dispatch (memkv). */
typedef void (*nfs4_drc_persist_done_t)(
    int   error,
    void *private_data);

/* How long a reply held for its record write waits before it is sent anyway
 * (nfs4_replay_hold_reply).  Compile-time on purpose: no configuration key. */
#define NFS4_DRC_PERSIST_DEADLINE_MS 5000

/* Write-through one cached reply (copies the bytes).  `done` may be NULL for
 * fire-and-forget; otherwise it is called exactly once, as described above
 * (the hold's reference count relies on that). */
void
nfs4_drc_persist_reply(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *session,
    uint32_t                          slotid,
    uint32_t                          seqid,
    const void                       *buf,
    uint32_t                          len,
    nfs4_drc_persist_done_t           done,
    void                             *private_data);

/* Server shutdown: drop every reply-record put still waiting on the test
 * hooks' delay, unissued (nfs4_drc_test_hooks.h). */
void
nfs4_drc_test_hooks_thread_destroy(
    struct chimera_server_nfs_thread *thread);

/* Delete one persisted reply (fire-and-forget). */
void
nfs4_drc_delete_reply(
    struct chimera_vfs_thread *vfs_thread,
    const uint8_t             *sessionid,
    uint32_t                   slotid,
    uint32_t                   seqid);

/* Persist a session's metadata so it can be reconstructed on demand.  Reads
 * owner/verifier/clientid from session->client_unified; principal and channel
 * attrs come from the CREATE_SESSION that established it.  `flags` are the
 * CREATE_SESSION flags, plus NFS4_DRC_SESSION_RECLAIM_COMPLETE. */
void
nfs4_drc_persist_session(
    struct chimera_vfs_thread          *vfs_thread,
    struct nfs4_session                *session,
    const struct nfs4_client_principal *principal,
    uint32_t                            cb_program,
    uint32_t                            flags);

/* Session-record flag (outside the CREATE_SESSION4_FLAG_* space): the client
 * had completed reclaim, so a node it fails over to does not wait for a second
 * RECLAIM_COMPLETE before serving its non-reclaim OPENs. */
#define NFS4_DRC_SESSION_RECLAIM_COMPLETE 0x80000000u

/* Set NFS4_DRC_SESSION_RECLAIM_COMPLETE on a persisted session record
 * (read-modify-write).  done(ok) reports whether the bit is durable: ok when
 * it was written or already set, and when there is no usable record for a node
 * to rebuild the session from; not ok when the store could not be read or
 * written.  The write takes its own reference on `session` until done runs; a
 * record rewritten after the session was destroyed is deleted again. */
void
nfs4_drc_persist_reclaim_complete(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs4_session       *session,
    void (                    *done )(
        bool  ok,
        void *arg),
    void                      *arg);

/* Delete only a session's metadata record (fire-and-forget). */
void
nfs4_drc_delete_session_record(
    struct chimera_vfs_thread *vfs_thread,
    const uint8_t             *sessionid);

/* Delete a session's metadata + all of its reply entries.  Called from the
 * session cleanup, for every kind of retirement. */
void
nfs4_drc_forget_session(
    struct chimera_vfs_thread *vfs_thread,
    const uint8_t             *sessionid);

/* The shared dedup/negative-cache table for in-flight session hydrates. */
void
nfs4_drc_hydra_init(
    struct chimera_server_nfs_shared *shared);
void
nfs4_drc_hydra_destroy(
    struct chimera_server_nfs_shared *shared);

/* Lazy per-session hydrate.  When a client presents a sessionid this node has
 * no in-memory record of, reconstruct that session (+ owning client + reply
 * slots) from the shared KV store -- the failover path where a client lands on
 * a node that never minted its session.
 *
 *   NFS4_DRC_HYDRATE_INFLIGHT  the KV scan was kicked off (or is already
 *                              running); the caller should reply NFS4ERR_DELAY,
 *                              and the client's retry will find the live session
 *   NFS4_DRC_HYDRATE_ABSENT    no such session is persisted; the caller should
 *                              reply NFS4ERR_BADSESSION
 *
 * Idempotent + deduplicated across concurrent callers; a genuinely unknown
 * sessionid is negatively cached so it is not rescanned on every retry. */
enum nfs4_drc_hydrate_result {
    NFS4_DRC_HYDRATE_INFLIGHT = 0,
    NFS4_DRC_HYDRATE_ABSENT   = 1,
};

enum nfs4_drc_hydrate_result
nfs4_drc_session_hydrate(
    struct chimera_server_nfs_thread *thread,
    const uint8_t                    *sessionid);

/* True when a hydrate of this sessionid has started and not yet published the
* session (scan running, or deferred and waiting for a request to restart it).
* A caller whose table lookup missed uses it to tell "not yet" from "never":
* the session may still appear, rebuilt from records that are still stored. */
bool
nfs4_drc_session_hydrate_pending(
    struct chimera_server_nfs_shared *shared,
    const uint8_t                    *sessionid);

/* A request found its session still HYDRATING (the state owns that answer,
 * NFS4ERR_DELAY).  A session whose reply scan failed is rescanned on `thread`
 * from here; otherwise this does nothing. */
void
nfs4_drc_session_hydrate_resume(
    struct chimera_server_nfs_thread *thread,
    const uint8_t                    *sessionid);

/* ----------------------------------------------------------------------- *
*  Session-record (de)serialization.  Exposed for unit tests; the wire     *
*  layout is documented in nfs4_drc.c.                                     *
* ----------------------------------------------------------------------- */

struct nfs4_drc_session_record {
    uint64_t              clientid;
    uint64_t              verifier;
    uint32_t              princ_flavor;
    uint32_t              princ_uid;
    uint32_t              princ_gid;
    uint32_t              replay_max_slots;
    uint32_t              replay_maxresp_cached;
    uint32_t              cb_program;
    uint32_t              flags;
    struct channel_attrs4 fore;            /* scalar ca_* fields only */
    struct channel_attrs4 back;
    uint16_t              mach_len;
    uint16_t              owner_len;
    uint8_t               mach[NFS4_OPAQUE_LIMIT];
    uint8_t               owner[NFS4_OPAQUE_LIMIT];
    uint16_t              acceptor_len;    /* 0: none, no trailer */
    char                  acceptor[EVPL_RPC2_GSS_PRINCIPAL_MAX];
};

uint32_t
nfs4_drc_session_record_len(
    const struct nfs4_drc_session_record *r);

/* Returns bytes written (0 on overflow). */
uint32_t
nfs4_drc_session_serialize(
    uint8_t                              *buf,
    uint32_t                              buf_size,
    const struct nfs4_drc_session_record *rec);

/* Returns 0 on success, -1 on a bad/short buffer. */
int
nfs4_drc_session_deserialize(
    const uint8_t                  *buf,
    uint32_t                        len,
    struct nfs4_drc_session_record *out);

/* Reply record: {seqid, len, bytes}.  serialize returns bytes written (0 on
 * overflow); parse returns 0 and points data at the in-buffer payload. */
uint32_t
nfs4_drc_reply_serialize(
    uint8_t    *buf,
    uint32_t    buf_size,
    uint32_t    seqid,
    const void *data,
    uint32_t    data_len);

int
nfs4_drc_reply_parse(
    const uint8_t  *buf,
    uint32_t        len,
    uint32_t       *out_seqid,
    const uint8_t **out_data,
    uint32_t       *out_data_len);

struct nfs4_client_table;

/* Reconstruct a persistent session (and its owning confirmed client, with the
 * persisted clientid) into `table`, keyed by the original `sessionid`.  Exposed
 * for the cold-start reload and for unit tests (test_nfs_persist).
 *
 * Returns the owning client with a reference the caller drops with
 * nfs_client_put, or NULL, with no session created, when the client must not
 * come back: its record here was fenced after a cancelled lease, or the
 * clientid is unknown and another record already holds its owner.  The
 * record's slot count is bounded by `max_slots`, the cap CREATE_SESSION
 * grants (nfs4_max_slots). */
struct nfs_client *
nfs4_drc_reconstruct_session(
    struct nfs4_client_table             *table,
    const uint8_t                        *sessionid,
    const struct nfs4_drc_session_record *rec,
    uint64_t                              boot_id,
    uint32_t                              max_slots);

enum nfs4_drc_repopulate_result {
    NFS4_DRC_REPOPULATE_INSTALLED, /* the slot holds the record's bytes, CACHED */
    NFS4_DRC_REPOPULATE_UNCACHED,  /* the slot holds the record's seqid as
                                    * COMPLETED: its bytes are empty, too
                                    * large or could not be allocated.  The
                                    * record stays in the store */
    NFS4_DRC_REPOPULATE_KEPT,      /* slot already at this seqid, CACHED or
                                    * IN_PROGRESS (or COMPLETED from this
                                    * scan): the record is the slot's own and
                                    * must stay in the store */
    NFS4_DRC_REPOPULATE_STALE      /* anything else that did not install:
                                    * the slot is at a newer seqid, or the
                                    * scan is over and the slot is at another
                                    * seqid or RESYNCING at this one, or the
                                    * slotid is out of range; the caller
                                    * deletes the record */
};

/* Fill one slot of a restored session from a persisted reply record so a
 * post-restart retransmit on {slotid,seqid} replays.  While the hydrate's
 * reply scan runs, each slot keeps its newest record (wrap-aware): a newer one
 * replaces one the scan installed, whose seqid is returned in *superseded
 * (else -1) for the caller to delete.  Once the scan is over, only a slot
 * still in RESYNC is filled.  See enum nfs4_drc_repopulate_result. */
enum nfs4_drc_repopulate_result
nfs4_drc_repopulate_slot(
    struct nfs4_session *session,
    uint32_t             slotid,
    uint32_t             seqid,
    const void          *data,
    uint32_t             len,
    int64_t             *superseded);
