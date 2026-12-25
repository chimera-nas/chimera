// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

#include "nfs4_xdr.h"
#include "common/export.h"

struct chimera_server_nfs_thread;
struct nfs_client;
struct nfs_delegation;
struct nfs_request;
struct nfs4_session;
struct nfs4_cb_path;
struct evpl;
struct evpl_doorbell;
struct evpl_rpc2_conn;
struct chimera_vfs_claim;

/* Marker stored at offset 0 of struct nfs4_cb_client and set as the
 * private_data of a 4.0 outbound callback connection, so the shared rpc2
 * disconnect notify can recognise the conn and invalidate the channel.  Shares
 * the offset-0 magic convention used by nfs4_session / nlm_client. */
#define NFS4_CB_CLIENT_MAGIC 0x4E464342U /* "NFCB" */

/*
 * NFSv4 delegation callback channel.
 *
 * Delivers CB_RECALL (and the CB_NULL liveness probe) to a client's callback
 * service.  For 4.0 this is a server-initiated connection to the address the
 * client gave in SETCLIENTID; for 4.1 it rides the session backchannel on the
 * fore connection.  A channel is owned by exactly one NFS thread (the one that
 * established it, which is also the thread that owns the client's fore
 * connection); all sends happen on that thread.  Recalls raised on other
 * threads are marshalled across via the owner thread's doorbell.
 */
struct nfs4_cb_client {
    /* Must be first: lets the rpc2 disconnect notify identify a 4.0 callback
     * conn from its private_data (offset-0 magic convention). */
    uint32_t                          magic;
    struct chimera_server_nfs_thread *owner_thread;
    /* 4.0: the server-owned outbound connection.  Set to NULL by
     * nfs4_cb_conn_lost() when the connection drops, so sends stop using a
     * freed conn.  Unused for 4.1 (see `session`). */
    struct evpl_rpc2_conn            *conn;
    /* 4.1: the session whose back channel carries the callbacks (a held
     * ref).  The connection is selected from the session's associations at
     * send time (nfs4_session_assoc_select_back) rather than cached, since
     * connections close and are bound at any time.  NULL for 4.0. */
    struct nfs4_session              *session;
    /* Back-pointer to the owning path so a connection loss can mark the path
     * NFS4_CB_DOWN (stops further grants). */
    struct nfs4_cb_path              *cb_path;
    /* Private copy of the NFS_V4_CB program with rpc2.program patched to the
     * client's transient callback program number (cb_program from
     * SETCLIENTID / CREATE_SESSION).  Heap-stable so async reply dispatch is
     * safe. */
    struct NFS_V4_CB                  cb_prog;
    uint8_t                           minorversion;
    uint8_t                           owns_conn;   /* 1 => 4.0 owned conn */
    uint32_t                          cb_ident;    /* 4.0 callback_ident */
    uint8_t                           sessionid[NFS4_SESSIONID_SIZE]; /* 4.1 */
    /* Lifetime: 1 reference for the owning cb_path plus one per in-flight CB
     * RPC (CB_RECALL / CB_GETATTR / CB_LAYOUTRECALL), each of which keeps
     * &cb_prog alive until its reply dispatches.  The path ref is dropped by
     * nfs4_cb_path_teardown(); RPC refs by their completions.  Whoever drops
     * the last ref frees the channel.  A 4.0 channel is freed on owner_thread,
     * which owns its conn (teardown marshals via cb_doorbell); a 4.1 channel is
     * freed on the thread whose completion dropped the last ref or, through
     * teardown, on owner_thread. */
    _Atomic uint32_t                  refcount;
    struct nfs4_cb_client            *teardown_next; /* cb_teardown_queue link */
};

/* Invalidate a 4.0 callback channel whose outbound connection has dropped.
 * Called from the rpc2 disconnect notify on the channel's owner thread (the
 * only thread that sends on it), so simply clearing the conn is race-free. */
void nfs4_cb_conn_lost(
    struct nfs4_cb_client *chan);

/* A 4.1 session's back channel connection has gone (closed, or detached by
 * the session's retirement).  If the client's callback channel rides that
 * session and the session has no back channel left in its association list,
 * store its path NFS4_CB_DOWN: no delegation is granted without a way to
 * recall it, and the client binds a backchannel again (SEQUENCE reports
 * SEQ4_STATUS_CB_PATH_DOWN for the session), which re-probes the path
 * (nfs4_cb_resend_recalls_on_rebind).  Any thread. */
void nfs4_cb_backchannel_lost(
    struct nfs4_session *session);

/* Whether the client's callback path is to be reported down (RENEW's
 * NFS4ERR_CB_PATH_DOWN): stored down, or registered with no callback program,
 * which no probe ever records -- nfs4_cb_probe_drive answers DOWN for it
 * without storing anything. */
bool nfs4_cb_path_reported_down(
    struct nfs_client *client);

struct nfs4_cb_path;

/* Tear down a client's callback channel (free the channel struct, disconnect a
 * 4.0 outbound connection).  Called from nfs_client_destroy.  When synchronous
 * is true (server shutdown) the channel is freed in-line because the owner
 * thread no longer exists; otherwise the free is marshaled to the owner thread
 * via its cb_doorbell. */
void nfs4_cb_path_teardown(
    struct nfs4_cb_path *cb,
    bool                 synchronous);

/* The thread a callback on chan is sent from right now: for 4.1 the one that
 * owns the session's selected back channel connection, else the channel's own
 * thread.  Any thread; a hint for where to queue work, which the send
 * re-checks on arrival. */
struct chimera_server_nfs_thread * nfs4_cb_chan_send_thread(
    struct nfs4_cb_client *chan);

/* Per-thread doorbell + recall queue setup/teardown. */
void nfs4_cb_thread_init(
    struct chimera_server_nfs_thread *thread);
void nfs4_cb_thread_destroy(
    struct chimera_server_nfs_thread *thread);

/* Drop the layout recall re-sends (nfs4_cb.c) still waiting on `thread`.
 * Called as the thread is torn down, while its evpl still works. */
void nfs4_cb_layout_retries_destroy(
    struct chimera_server_nfs_thread *thread);

/*
 * Ensure the calling client's callback path is usable, kicking a CB_NULL
 * probe if it has not been validated yet.  Must be called on the thread that
 * owns the client's fore connection (i.e. from the OPEN handler).  Returns
 * true only when the path is confirmed UP -- the OPEN handler grants a
 * delegation only in that case (RFC 7530 §10.1).
 */
bool nfs4_cb_ensure_probe(
    struct chimera_server_nfs_thread *thread,
    struct nfs_client                *client,
    struct nfs_request               *req);

/*
 * Tri-state grant decision: like nfs4_cb_ensure_probe, but distinguishes the
 * just-triggered-probe case (NO_PATH; current behavior — the OPEN proceeds
 * without a delegation) from someone-else-already-probing (DEFER; the OPEN
 * parks until the probe completes, then resumes via nfs4_cb_probe_resume_open).
 * Used by the OPEN delegation-grant path.
 */
enum nfs4_cb_grant_decision {
    NFS4_CB_GRANT_PATH_UP,   /* cb_state == UP: grant may proceed */
    NFS4_CB_GRANT_NO_PATH,   /* cb_state DOWN, or UNINIT->PROBING just kicked */
    NFS4_CB_GRANT_DEFER,     /* cb_state == PROBING: caller must park */
};

enum nfs4_cb_grant_decision nfs4_cb_grant_probe(
    struct chimera_server_nfs_thread *thread,
    struct nfs_client                *client,
    struct nfs_request               *req);

/*
 * Park `req` on `client`'s cb_path probe-waiters list, to be resumed when the
 * in-flight CB_NULL probe completes.  Must be called immediately after
 * nfs4_cb_grant_probe returns NFS4_CB_GRANT_DEFER, on the channel's owner
 * thread (the OPEN handler runs there).
 */
void nfs4_cb_probe_park(
    struct nfs_client  *client,
    struct nfs_request *req);

/*
 * Begin recalling `deleg` by sending CB_RECALL to its client.  Safe to call
 * from any thread; the work is marshalled to the channel's owner thread.
 * Takes a transient ref on `deleg` for the in-flight recall.  If no usable
 * callback path exists, the delegation's claim is revoked so the conflicting
 * acquirer can proceed.
 */
void nfs4_cb_recall(
    struct nfs_delegation *deleg);

/*
 * Move `deleg` from ACTIVE back to RECALLING so its recall can be sent again.
 * Only while the claim is held and breaking: a returned (RETURNED) or revoked
 * delegation is left as it is.  Returns whether the state moved; the caller
 * then queues the recall.
 */
SYMBOL_EXPORT bool nfs4_cb_recall_rearm(
    struct nfs_delegation *deleg);

/*
 * Re-drive any outstanding (un-returned) delegation recalls for `client` over
 * the backchannel `req->session` just bound by CREATE_SESSION, BIND_CONN_TO_SESSION
 * or BACKCHANNEL_CTL (RFC 8881 §20.4.1 -- a recall the client did not answer over
 * a now-destroyed session is re-sent over the new one).  Rebuilds the client's
 * callback channel against the target session first.  The CB_SEQUENCE slot-0
 * sequence is maintained on that session, so rebuilding a channel preserves it
 * without borrowing sequence state from a different session.
 * Must run on the thread that owns the new fore connection.
 */
void nfs4_cb_resend_recalls_on_rebind(
    struct chimera_server_nfs_thread *thread,
    struct nfs_client                *client,
    struct nfs_request               *req);

/* Claim break_cb wired onto every delegation's cache claim. */
SYMBOL_EXPORT void nfs4_delegation_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   needed_mode,
    void                     *private_data);

/*
 * CB_GETATTR (RFC 8881 §20.1): query the holder of a write delegation for the
 * file's current change/size during another client's GETATTR.  Resumed
 * asynchronously: `resume` is invoked on the REQUESTER's thread once the holder
 * has replied (or the query failed).  `status` is 0 on success.  The caller
 * passes a +1 ref on `deleg`; this module releases it when the query completes.
 */
typedef void (*nfs4_cb_getattr_resume_t)(
    void    *priv,
    int      status,
    bool     got_change,
    uint64_t change,
    bool     got_size,
    uint64_t size);

void nfs4_cb_getattr(
    struct chimera_server_nfs_thread *requester_thread,
    struct nfs_delegation            *deleg,
    void                             *priv,
    nfs4_cb_getattr_resume_t          resume);

/* Return the write delegation held on `fh` by a client other than
 * `querying_client_id` (with a +1 ref the caller must release via the state
 * table), or NULL if none.  Used by GETATTR to decide whether to CB_GETATTR. */
struct nfs_delegation *
nfs4_find_conflicting_write_deleg(
    struct chimera_server_nfs_thread *thread,
    const uint8_t                    *fh,
    uint16_t                          fh_len,
    uint64_t                          querying_client_id);


/* pNFS layout recall (CB_LAYOUTRECALL, RFC 8881 §20.3).  Sends
 * CB_COMPOUND{[CB_SEQUENCE,] CB_LAYOUTRECALL(LAYOUTRECALL4_FILE, fh,
 * layout_stateid)} on `client`'s callback channel -- the same path delegations
 * use.  `done(cb_status, arg)` runs on completion: cb_status is the callback
 * compound status (NFS4_OK => the client will LAYOUTRETURN), or a negative
 * value on transport failure.  Returns false WITHOUT calling done if it is not
 * sent from here: with *elsewhere set, the callback connection belongs to that
 * thread (the caller hands the recall there); with *elsewhere NULL, the client
 * has no usable callback channel.  `layout_type` is the layouttype4 that was
 * granted; the client matches the recall against its held layouts by type, so
 * it must be the granted one. */
bool
nfs4_cb_layoutrecall(
    struct chimera_server_nfs_thread  *thread,
    struct nfs_client                 *client,
    const uint8_t                     *fh,
    uint32_t                           fh_len,
    uint16_t                           export_id,
    uint32_t                           layout_type,
    const struct stateid4             *layout_stateid,
    void (                            *done )(
        int   cb_status,
        void *arg),
    void                              *arg,
    struct chimera_server_nfs_thread **elsewhere);
