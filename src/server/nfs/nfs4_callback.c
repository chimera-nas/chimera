// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */
#include <fcntl.h>
#include <xxhash.h>

#include "evpl/evpl.h"
#include "evpl/evpl_rpc2.h"

#include "nfs4_callback.h"
#include "nfs_peer_probe.h"
#include "nfs4_cb.h"
#include "nfs4_state.h"
#include "nfs4_session.h"
#include "nfs4_procs.h"
#include "nfs_common.h"
#include "nfs_internal.h"
#include "nfs4_assoc_test_gate.h"
#include "vfs/vfs_claim.h"

/*
 * Parse an RFC 1833 universal address "h1.h2.h3.h4.p1.p2" into a host string
 * and a TCP port (port = p1*256 + p2).  Handles IPv4 dotted-quad uaddrs (what
 * NFSv4.0 clients on a v4 transport send).  Returns 0 on success.
 */
static int
nfs4_cb_parse_uaddr(
    const char *uaddr,
    char       *host,
    size_t      hostsz,
    int        *out_port)
{
    char   buf[80];
    char  *last_dot, *second_dot;
    int    hi, lo;
    size_t hostlen;

    if (!uaddr || uaddr[0] == '\0') {
        return -1;
    }

    snprintf(buf, sizeof(buf), "%s", uaddr);

    last_dot = strrchr(buf, '.');
    if (!last_dot) {
        return -1;
    }
    *last_dot = '\0';
    lo        = atoi(last_dot + 1);

    second_dot = strrchr(buf, '.');
    if (!second_dot) {
        return -1;
    }
    *second_dot = '\0';
    hi          = atoi(second_dot + 1);

    hostlen = strlen(buf);
    if (hostlen == 0 || hostlen >= hostsz) {
        return -1;
    }
    memcpy(host, buf, hostlen + 1);
    *out_port = (hi << 8) | lo;
    return 0;
} /* nfs4_cb_parse_uaddr */

/* ---------------------------------------------------------------------- */
/* CB_NULL liveness probe                                                 */
/* ---------------------------------------------------------------------- */

struct nfs4_cb_probe_ctx {
    struct nfs_client *client;
};

static void
nfs4_cb_null_complete(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    int                          status,
    void                        *private_data)
{
    struct nfs4_cb_probe_ctx *ctx    = private_data;
    struct nfs_client        *client = ctx->client;
    struct nfs_request       *waiters;

    (void) evpl;
    (void) verf;

    if (status == 0) {
        atomic_store_explicit(&client->cb_path.cb_state, NFS4_CB_UP,
                              memory_order_release);
    } else {
        atomic_store_explicit(&client->cb_path.cb_state, NFS4_CB_DOWN,
                              memory_order_release);
        chimera_nfs_error("NFS4 callback path probe failed (status %d) for client 0x%016llx",
                          status, (unsigned long long) client->client_id);
    }

    /* Resume any OPENs that parked while the probe was in flight.  Runs on
     * the channel's owner thread (this completion fires from this thread's
     * evpl), the same thread the OPEN parked from, so the list mutation is
     * race-free without a lock. */
    waiters                       = client->cb_path.probe_waiters;
    client->cb_path.probe_waiters = NULL;
    while (waiters) {
        struct nfs_request *req = waiters;
        waiters         = req->probe_next;
        req->probe_next = NULL;
        chimera_nfs4_open_resume_after_probe(req);
    }

    free(ctx);
} /* nfs4_cb_null_complete */

/*
 * Establish the callback channel for `client` (if not already present) and
 * fire a CB_NULL probe.  Runs on `thread`, which owns the client's fore
 * connection.
 */
/*
 * Where a callback on chan goes, right now.  A 4.0 channel owns its connection,
 * opened on chan->owner_thread.  A 4.1 channel rides its session's back
 * channel: until callbacks are tracked per session that is the session's
 * most recently bound BACK or BOTH association, falling back to the next most
 * recent when it closes (nfs4_session_assoc_select_back).  Evpl sends are not
 * cross-thread safe, so a callback is sent from the thread that owns the
 * connection, and work raised elsewhere is queued to that thread.
 */
struct chimera_server_nfs_thread *
nfs4_cb_chan_send_thread(struct nfs4_cb_client *chan)
{
    struct nfs4_assoc_sel sel;

    if (!chan->owns_conn && chan->session &&
        nfs4_session_assoc_select_back(chan->session, &sel)) {
        return sel.nfs_thread;
    }
    /* 4.0, or no back channel now: the channel's own thread, where the send
     * finds no connection and the caller treats the path as down. */
    return chan->owner_thread;
} /* nfs4_cb_chan_send_thread */

#ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS
static bool
nfs4_cb_test_selected(
    struct nfs4_session   *session,
    struct evpl_rpc2_conn *conn)
{
    struct nfs4_assoc_sel sel;

    return nfs4_session_assoc_select_back(session, &sel) && sel.conn == conn;
} /* nfs4_cb_test_selected */

static void
nfs4_cb_test_route(
    int                    point,
    struct nfs4_session   *session,
    struct evpl_rpc2_conn *conn,
    bool                   cross_thread)
{
    chimera_nfs4_assoc_test_route_fn route = atomic_load_explicit(
        &chimera_nfs4_assoc_test_gate.route, memory_order_acquire);

    if (route) {
        route(point, session, conn, cross_thread, nfs4_cb_test_selected);
    }
} /* nfs4_cb_test_route */

static void
nfs4_cb_test_lost(
    int                  point,
    struct nfs4_session *session)
{
    chimera_nfs4_assoc_test_lost_fn lost = atomic_load_explicit(
        &chimera_nfs4_assoc_test_gate.lost, memory_order_acquire);

    if (lost) {
        lost(point, session);
    }
} /* nfs4_cb_test_lost */
#endif /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */

/*
 * The connection to send a callback on from `thread`, or NULL.  With NULL,
 * *elsewhere is the thread that owns the connection to use when that is
 * another thread (the caller hands the work there), or NULL when there is no
 * usable connection.
 *
 * 4.1: the selection is made under the
 * session's lock, but the connection can close, or retirement queue its
 * association for removal, as soon as the lock is released.  Only on the
 * thread that owns the connection is it safe to use: there it cannot be freed
 * while this runs, because its disconnect walk runs on this thread.  So the
 * selection is used only when it names this thread, and only after
 * nfs4_assoc_still_selected has confirmed, from the connection's own list,
 * that it is still the association selected (revalidation on the connection's
 * own thread).  If not, select again: a newer
 * back channel may be on another thread, or none may be left.
 */
static struct evpl_rpc2_conn *
nfs4_cb_route(
    struct chimera_server_nfs_thread  *thread,
    struct nfs4_cb_client             *chan,
    struct chimera_server_nfs_thread **elsewhere)
{
    struct nfs4_assoc_sel    sel;
    struct nfs4_conn_assocs *ca;
    int                      tries;

    *elsewhere = NULL;

    if (chan->owns_conn) {
        if (chan->owner_thread != thread) {
            *elsewhere = chan->owner_thread;
            return NULL;
        }
        return chan->conn;
    }

    if (!chan->session) {
        return NULL;
    }

    /* Each retry follows a bind, close or retirement that raced this one;
     * a few are plenty, and giving up only means "no path" for this send. */
    for (tries = 0; tries < 4; tries++) {
        if (!nfs4_session_assoc_select_back(chan->session, &sel)) {
            return NULL;
        }
#ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS
        nfs4_cb_test_route(NFS4_ASSOC_TEST_SELECTED, chan->session, sel.conn,
                           sel.owner != thread->rpc2_thread);
#endif /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */
        if (sel.owner != thread->rpc2_thread) {
            *elsewhere = sel.nfs_thread;
            return NULL;
        }
        ca = nfs4_conn_assocs_get(thread, sel.conn);
        if (ca && nfs4_assoc_still_selected(thread, sel.conn, ca,
                                            chan->session, sel.back_stamp)) {
            return sel.conn;
        }
    }
    /* Each try lost to a bind, close or retirement in between: the session's
     * back channels are churning.  The caller treats it as no path, as for a
     * session with none; logged so a recall dropped this way can be told from
     * one that never had a path. */
    chimera_nfs_debug("NFS4 callback: session %p: back channel selection "
                      "changed under each of %d tries; no path for this send",
                      (void *) chan->session, tries);
    return NULL;
} /* nfs4_cb_route */

/* ---------------------------------------------------------------------- */
/* Callback-channel lifetime (refcount)                                   */
/* ---------------------------------------------------------------------- */

/* Take a reference for an about-to-be-issued CB RPC; its completion drops it
 * via nfs4_cb_client_unref_complete().  Caller runs on the owner thread. */
static inline void
nfs4_cb_client_ref(struct nfs4_cb_client *chan)
{
    atomic_fetch_add_explicit(&chan->refcount, 1, memory_order_relaxed);
} /* nfs4_cb_client_ref */

/* Free a callback channel.  rpc2_gone says the owner's rpc2 thread has already
 * been destroyed: both true callers run after that, at server shutdown (main
 * thread, after the threadpool is gone) and from nfs4_cb_thread_destroy (after
 * evpl_rpc2_thread_destroy).  Otherwise a 4.0 channel MUST be freed on
 * chan->owner_thread, which owns chan->conn: the free clears the conn's
 * back-pointer, which the libevpl owner rule allows only on the conn's owner
 * thread.  A 4.1 channel is freed on the thread whose completion dropped the
 * last reference or, through nfs4_cb_path_teardown, on chan->owner_thread; it
 * owns no conn, and once a completion has dropped its reference nothing on the
 * sending thread reads cb_prog again.  Either way the free releases the 4.1
 * backchannel session ref and frees the struct.  Until this runs the conn's
 * private data still points at the (unlinked but live) channel, so a disconnect
 * notify in the meantime reaches nfs4_cb_conn_lost, which NULLs chan->conn.  A
 * non-NULL chan->conn here can still be a conn mid-disconnect, because a
 * CONN_LOST completion runs before the notify; its memory is still valid,
 * which is what clearing the private data needs. */
static void
nfs4_cb_client_destroy(
    struct nfs4_cb_client *chan,
    bool                   rpc2_gone)
{
    /* Skipped once the rpc2 thread is gone, and chan->conn is NULL by then:
     * the private data was still set during evpl_rpc2_thread_destroy, so the
     * DISCONNECTED notify reached nfs4_cb_conn_lost.  So the skip is
     * defensive, as is the chan->conn = NULL below, made just before the
     * channel is freed. */
    if (!rpc2_gone && chan->owns_conn && chan->conn) {
        evpl_rpc2_conn_set_private_data(chan->conn, NULL);
        chan->conn = NULL;
    }
    if (chan->session) {
        nfs4_session_put_for(chan->session, NFS4_REF_CB_CHAN);
    }
    free(chan);
} /* nfs4_cb_client_destroy */

/* Drop a reference; returns true iff it was the last (the caller must free). */
static inline bool
nfs4_cb_client_unref(struct nfs4_cb_client *chan)
{
    return atomic_fetch_sub_explicit(&chan->refcount, 1,
                                     memory_order_acq_rel) == 1;
} /* nfs4_cb_client_unref */

/* Drop an in-flight CB RPC's reference from its completion, freeing the
 * channel on the completing thread if it was the last (see
 * nfs4_cb_client_destroy for which thread a 4.0 channel needs). */
static void
nfs4_cb_client_unref_complete(struct nfs4_cb_client *chan)
{
    if (chan && nfs4_cb_client_unref(chan)) {
        nfs4_cb_client_destroy(chan, false);
    }
} /* nfs4_cb_client_unref_complete */

static void
nfs4_cb_channel_open(
    struct chimera_server_nfs_thread *thread,
    struct nfs_client                *client,
    struct nfs_request               *req)
{
    struct nfs4_cb_path      *cb = &client->cb_path;
    struct nfs4_cb_client    *chan;
    struct nfs4_cb_probe_ctx *ctx;

    chan               = calloc(1, sizeof(*chan));
    chan->magic        = NFS4_CB_CLIENT_MAGIC;
    chan->owner_thread = thread;
    chan->cb_path      = cb;
    chan->minorversion = cb->cb_minorversion;
    chan->cb_ident     = cb->cb_ident;

    /* Private program copy carrying the client's transient callback program
     * number; program_data must point at this stable copy for async reply
     * dispatch. */
    chan->cb_prog                   = thread->shared->nfs_v4_cb;
    chan->cb_prog.rpc2.program      = cb->cb_program;
    chan->cb_prog.rpc2.program_data = &chan->cb_prog;
    atomic_init(&chan->refcount, 1); /* the owning cb_path's reference */

    if (cb->cb_minorversion == 0) {
        char                  host[64];
        int                   port = 0;
        struct evpl_endpoint *ep;

        if (nfs4_cb_parse_uaddr(cb->cb_addr, host, sizeof(host), &port) != 0) {
            chimera_nfs_error("NFS4 callback: bad uaddr '%s' for client 0x%016llx",
                              cb->cb_addr, (unsigned long long) client->client_id);
            atomic_store_explicit(&cb->cb_state, NFS4_CB_DOWN,
                                  memory_order_release);
            free(chan);
            return;
        }

        /* A client that does not actually offer a callback service advertises
         * a null address (e.g. "0.0.0.0.0.0" -> 0.0.0.0:0).  Treat that as no
         * callback path -- no probe, no delegation. */
        if (port == 0 || strcmp(host, "0.0.0.0") == 0) {
            atomic_store_explicit(&cb->cb_state, NFS4_CB_DOWN,
                                  memory_order_release);
            free(chan);
            return;
        }

        /* The client's callback address is untrusted, so pre-flight it and
         * only hand off to evpl when the peer is reachable.  libevpl used to
         * abort the process on a refused connect(); it now reports the
         * failure as a disconnect and bounds the SYN wait, and the probe
         * stays as the first line of defence.  This runs on a core thread,
         * so the probe uses a zero timeout: it reports a refusal the kernel
         * already knows and otherwise never blocks.  A dead (blackholed)
         * callback address is therefore not detected on this path. */
        if (!nfs_peer_reachable(host, port, 0)) {
            atomic_store_explicit(&cb->cb_state, NFS4_CB_DOWN,
                                  memory_order_release);
            free(chan);
            return;
        }

        ep         = evpl_endpoint_create(host, port);
        chan->conn = evpl_rpc2_client_connect(thread->rpc2_thread,
                                              EVPL_STREAM_SOCKET_TCP,
                                              ep, NULL, 0, NULL);
        chan->owns_conn = 1;

        if (!chan->conn) {
            chimera_nfs_error("NFS4 callback: connect to %s:%d failed", host, port);
            atomic_store_explicit(&cb->cb_state, NFS4_CB_DOWN,
                                  memory_order_release);
            free(chan);
            return;
        }

        /* Tag the conn so the shared rpc2 disconnect notify can find this
         * channel and invalidate it if the conn drops (see nfs4_cb_conn_lost). */
        evpl_rpc2_conn_set_private_data(chan->conn, chan);
    } else {
        /* 4.1+: the backchannel rides one of the session's connections.  Hold
         * a ref on the session and select the connection at send time rather
         * than caching it, since connections close and are bound at any
         * time. */
        struct nfs4_session *session = req ? req->session : NULL;

        if (!session || !nfs4_session_has_back_locked(session)) {
            atomic_store_explicit(&cb->cb_state, NFS4_CB_DOWN,
                                  memory_order_release);
            free(chan);
            return;
        }
        nfs4_session_get_for(session, NFS4_REF_CB_CHAN);
        chan->session   = session;
        chan->owns_conn = 0;
        memcpy(chan->sessionid, session->nfs4_session_id, NFS4_SESSIONID_SIZE);
    }

    cb->cb_client = chan;
    atomic_store_explicit(&cb->cb_session, (uintptr_t) chan->session,
                          memory_order_release);

    if (cb->cb_minorversion >= 1) {
        /* 4.1+: the backchannel rides the session's fore connection and is
         * already bound at CREATE_SESSION (RFC 8881 §2.10.3.1), so the server
         * may deliver callbacks on it immediately -- no CB_NULL round trip is
         * required to validate it.  Mark the path usable now so the client's
         * very first delegation-wanting OPEN is served, rather than racing an
         * asynchronous probe.  Avoiding the per-session probe also keeps
         * many-client workloads cheap (pynfs COUR7 opens 1000 sessions; a
         * CB_NULL on each would swamp the single-threaded callback path).  A
         * backchannel that turns out to be dead is caught by the first real
         * CB_RECALL, which drives the path to NFS4_CB_DOWN and revokes. */
        atomic_store_explicit(&cb->cb_state, NFS4_CB_UP, memory_order_release);
        return;
    }

    atomic_store_explicit(&cb->cb_state, NFS4_CB_PROBING, memory_order_release);

    ctx         = calloc(1, sizeof(*ctx));
    ctx->client = client;

    /* 4.0 only (4.1 returned above): the connection just opened here. */
    chan->cb_prog.send_call_CB_NULL(&chan->cb_prog.rpc2,
                                    thread->evpl,
                                    chan->conn,
                                    NULL,
                                    0, 0, NULL, 0, 0,
                                    nfs4_cb_null_complete,
                                    ctx);
} /* nfs4_cb_channel_open */

/*
 * Internal driver.  Returns the post-action cb_state so callers can decide
 * what to do with it; also reports (via *triggered_out) whether THIS call
 * was the one that flipped UNINIT->PROBING.
 */
static uint8_t
nfs4_cb_probe_drive(
    struct chimera_server_nfs_thread *thread,
    struct nfs_client                *client,
    struct nfs_request               *req,
    bool                             *triggered_out)
{
    uint8_t state;

    if (triggered_out) {
        *triggered_out = false;
    }

    state = atomic_load_explicit(&client->cb_path.cb_state,
                                 memory_order_acquire);

    if (state != NFS4_CB_UNINIT) {
        return state;
    }

    /* No callback program captured at all -> client never asked to be able
     * to receive callbacks; report DOWN so callers skip delegation. */
    if (client->cb_path.cb_program == 0) {
        return NFS4_CB_DOWN;
    }

    /* Claim the one-time channel setup: only the thread that flips
     * UNINIT->PROBING opens the channel.  A concurrent OPEN that loses the
     * race sees the post-CAS state and reacts to that instead. */
    {
        uint8_t expect = NFS4_CB_UNINIT;

        if (!atomic_compare_exchange_strong_explicit(
                &client->cb_path.cb_state, &expect, NFS4_CB_PROBING,
                memory_order_acq_rel, memory_order_acquire)) {
            return expect;
        }
    }

    if (triggered_out) {
        *triggered_out = true;
    }

    nfs4_cb_channel_open(thread, client, req);

    /* 4.1+ binds the backchannel and marks the path UP synchronously (no
     * CB_NULL round trip).  4.0 fired an asynchronous CB_NULL and is still
     * PROBING here. */
    return atomic_load_explicit(&client->cb_path.cb_state,
                                memory_order_acquire);
} /* nfs4_cb_probe_drive */

void
nfs4_cb_backchannel_lost(struct nfs4_session *session)
{
    struct nfs_client *u = session->client_unified;

    if (!u) {
        return;
    }

    /* This runs on the disconnecting connection's thread or the retiring
     * thread, neither of which need own the channel: a rebind on another
     * thread can tear the channel down and its owner free it at any moment,
     * so the channel itself is never touched here, only the session it rides
     * as published on the path.  A rebind to another session racing this can
     * still cost a spurious or a missed DOWN, which the next rebind or recall
     * corrects. */
    if (atomic_load_explicit(&u->cb_path.cb_session,
                             memory_order_acquire) != (uintptr_t) session) {
        return;
    }

    /*
     * The path is down when the session has no back channel left, read from
     * the registry rather than assumed from the caller: a back channel can be
     * bound on another thread at any time, and the channel selects its
     * connection per send, so with one present it still works.  Both checks
     * decide under the session's lock (nfs4_session_has_back_locked), not from
     * the lock-free count SEQUENCE reads, so they order against the bind.
     */
    if (nfs4_session_has_back_locked(session)) {
        return;
    }

#ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS
    nfs4_cb_test_lost(NFS4_ASSOC_TEST_LOST_CHECKED, session);
#endif /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */

    /*
     * Only a path that is UP is marked down here.  UNINIT or PROBING means a
     * back channel was bound since the check above and the path is being
     * rebuilt (nfs4_cb_resend_recalls_on_rebind resets it to UNINIT, then
     * nfs4_cb_ensure_probe claims it): the rebuild decides UP or DOWN from the
     * registry itself (nfs4_cb_channel_open), so it is left alone.  Writing
     * DOWN over it, even briefly, could make that rebuild's probe find DOWN
     * and give up, and restoring UNINIT afterwards would leave the path
     * unbuilt with no one to build it.  A path already DOWN stays down.
     */
    uint8_t expected = NFS4_CB_UP;

    if (atomic_compare_exchange_strong_explicit(
            &u->cb_path.cb_state, &expected, NFS4_CB_DOWN,
            memory_order_acq_rel, memory_order_acquire)) {
#ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS
        nfs4_cb_test_lost(NFS4_ASSOC_TEST_LOST_MARKED, session);
#endif /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */

        /* A back channel bound between the check and the mark, whose rebuild
         * finished before the mark, was marked down by it: put the path back
         * UP.  If another thread has moved the state on since, leave it. */
        if (nfs4_session_has_back_locked(session)) {
            expected = NFS4_CB_DOWN;
            atomic_compare_exchange_strong_explicit(
                &u->cb_path.cb_state, &expected, NFS4_CB_UP,
                memory_order_acq_rel, memory_order_acquire);
            return;
        }
    } else if (expected != NFS4_CB_DOWN) {
        return;
    }
    chimera_nfs_info("NFS4 callback: client 0x%016llx lost its backchannel "
                     "connection; callback path down until it binds another",
                     (unsigned long long) u->client_id);
} /* nfs4_cb_backchannel_lost */

bool
nfs4_cb_path_reported_down(struct nfs_client *client)
{
    bool down;

    if (atomic_load_explicit(&client->cb_path.cb_state,
                             memory_order_acquire) == NFS4_CB_DOWN) {
        return true;
    }

    evpl_mutex_lock(&client->lock);
    down = client->cb_path.cb_program == 0;
    evpl_mutex_unlock(&client->lock);
    return down;
} /* nfs4_cb_path_reported_down */

bool
nfs4_cb_ensure_probe(
    struct chimera_server_nfs_thread *thread,
    struct nfs_client                *client,
    struct nfs_request               *req)
{
    if (!client) {
        return false;
    }
    return nfs4_cb_probe_drive(thread, client, req, NULL) == NFS4_CB_UP;
} /* nfs4_cb_ensure_probe */

enum nfs4_cb_grant_decision
nfs4_cb_grant_probe(
    struct chimera_server_nfs_thread *thread,
    struct nfs_client                *client,
    struct nfs_request               *req)
{
    uint8_t state;
    bool triggered = false;

    if (!client) {
        return NFS4_CB_GRANT_NO_PATH;
    }

    state = nfs4_cb_probe_drive(thread, client, req, &triggered);

    switch (state) {
        case NFS4_CB_UP:
            return NFS4_CB_GRANT_PATH_UP;
        case NFS4_CB_PROBING:
            /* If THIS call kicked the probe, preserve the historical
             * behavior: the kicking OPEN proceeds without a delegation.
             * (This is how chimera has always behaved on 4.0 -- the very
             * first delegation-wanting OPEN never gets a delegation, and a
             * follow-up OPEN is the one that lands it.  Changing that for
             * the kicking OPEN itself would also start handing out
             * delegations on OPENs that historically did not get them,
             * which some pynfs tests rely on -- e.g. DELEG15d sets up an
             * undelegated file via a plain c.create_file before requesting
             * a delegation on a different file.)  Only OPENs that find the
             * probe already in flight defer. */
            return triggered ? NFS4_CB_GRANT_NO_PATH : NFS4_CB_GRANT_DEFER;
        case NFS4_CB_DOWN:
        default:
            return NFS4_CB_GRANT_NO_PATH;
    } /* switch */
} /* nfs4_cb_grant_probe */

void
nfs4_cb_probe_park(
    struct nfs_client  *client,
    struct nfs_request *req)
{
    /* probe_waiters is owned by chan->owner_thread; the OPEN handler runs on
     * the same thread, and the only producer of completions (nfs4_cb_null_
     * complete) runs there too, so no lock is needed.  LIFO is fine -- the
     * order in which deferred OPENs resume doesn't affect correctness. */
    req->probe_next               = client->cb_path.probe_waiters;
    client->cb_path.probe_waiters = req;
} /* nfs4_cb_probe_park */

/* ---------------------------------------------------------------------- */
/* CB_RECALL                                                              */
/* ---------------------------------------------------------------------- */

struct nfs4_cb_recall_ctx {
    struct nfs_delegation            *deleg;
    struct chimera_server_nfs_thread *thread;
    struct nfs4_cb_client            *chan; /* ref held until this completes */
};

static void nfs4_cb_recall_enqueue(
    struct nfs_delegation *deleg);
static void nfs4_cb_recall_enqueue_to(
    struct nfs_delegation            *deleg,
    struct chimera_server_nfs_thread *owner);

/* Backchannel CB_RECALL retransmit (BADSESSION race).  A client that has just
 * CREATE_SESSION'd a new session may not have finished registering its
 * backchannel when the server re-drives a pending recall over it, so it rejects
 * the recall's CB_SEQUENCE with NFS4ERR_BADSESSION -- without consuming the
 * slot.  We reset the slot sequence and retransmit after a short delay until the
 * session becomes usable, bounded so a genuinely unreachable client still falls
 * through to the vfs_state recall deadline / lease-expiry revocation. */
#define NFS4_CB_RECALL_RETRY_DELAY_US 250000  /* 250ms between retransmits */
#define NFS4_CB_RECALL_RETRY_MAX      50      /* ~12.5s, under the 15s deadline */

struct nfs4_cb_recall_retry {
    struct evpl_timer                 timer;
    struct nfs_delegation            *deleg; /* ref held until the timer fires */
    struct chimera_server_nfs_thread *thread;
};

SYMBOL_EXPORT bool
nfs4_cb_recall_rearm(struct nfs_delegation *deleg)
{
    uint8_t expected = NFS4_DELEG_ACTIVE;

    /* Only from ACTIVE, and only while the claim is still held and
     * breaking.  RETURNED is never overwritten. */
    return deleg->lease_held &&
           deleg->claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
           atomic_compare_exchange_strong_explicit(
        &deleg->cb_recall_state, &expected, NFS4_DELEG_RECALLING,
        memory_order_acq_rel, memory_order_acquire);
} /* nfs4_cb_recall_rearm */

/* One-shot timer (owner thread): retransmit the recall over the client's
 * current callback channel. */
static void
nfs4_cb_recall_retry_fire(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct nfs4_cb_recall_retry      *r =
        (struct nfs4_cb_recall_retry *) ((char *) timer -
                                         offsetof(struct nfs4_cb_recall_retry, timer));
    struct nfs_delegation            *deleg  = r->deleg;
    struct chimera_server_nfs_thread *thread = r->thread;

    (void) evpl;

    /* The delegation may have been returned or revoked while the timer ran. */
    if (nfs4_cb_recall_rearm(deleg)) {
        nfs4_cb_recall_enqueue(deleg);
    }

    nfs_state_table_release(&thread->shared->nfs4_state_table, deleg,
                            NFS4_SLOT_TYPE_DELEG, thread->vfs_thread);
    free(r);
} /* nfs4_cb_recall_retry_fire */

static void
nfs4_cb_recall_complete(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct CB_COMPOUND4res      *reply,
    int                          status,
    void                        *private_data)
{
    struct nfs4_cb_recall_ctx        *ctx    = private_data;
    struct nfs_delegation            *deleg  = ctx->deleg;
    struct chimera_server_nfs_thread *thread = ctx->thread;

    (void) evpl;
    (void) verf;

    /* An RPC-level failure or a callback compound error means this recall
     * attempt did not land.  Do NOT revoke the delegation here: a 4.1 client may
     * have lost its backchannel (e.g. it destroyed the session mid-recall) and
     * will present a new one via CREATE_SESSION, at which point the recall is
     * re-driven (see nfs4_cb_resend_recalls_on_rebind).  Move the delegation
     * back to ACTIVE so the rebind path (and any fresh conflict) can re-arm the
     * one-shot recall.  The backing lease stays BREAKING with its bounded recall
     * deadline, so a stuck delegation is still revoked by the vfs_state deadline
     * (a conflicting acquirer's retry) or by client lease expiry -- nothing
     * leaks. */
    if (status != 0 || (reply && reply->status != NFS4_OK)) {
        bool    badsession = (status == 0 && reply &&
                              reply->status == NFS4ERR_BADSESSION);
        bool    same_chan = (ctx->chan == deleg->client->cb_path.cb_client);
        uint8_t expected  = NFS4_DELEG_RECALLING;

        atomic_compare_exchange_strong_explicit(
            &deleg->cb_recall_state, &expected, NFS4_DELEG_ACTIVE,
            memory_order_acq_rel, memory_order_acquire);

        if (badsession && same_chan && deleg->lease_held &&
            deleg->claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
            atomic_fetch_add_explicit(&deleg->cb_recall_retries, 1,
                                      memory_order_acq_rel) <
            NFS4_CB_RECALL_RETRY_MAX) {
            /* The client just created this session and rejected the recall's
            * CB_SEQUENCE with BADSESSION before its backchannel was usable --
            * the slot was not consumed.  Reset the slot-0 sequence and
            * retransmit over the same channel after a short delay (the path is
            * fine, the client is just catching up).  Do NOT mark it DOWN. */
            struct nfs4_cb_recall_retry *r = calloc(1, sizeof(*r));

            chimera_nfs_abort_if(r == NULL, "recall retry alloc failed");
            atomic_store_explicit(&ctx->chan->session->nfs4_session_cb_seq, 1,
                                  memory_order_release);
            r->deleg  = deleg;
            r->thread = thread;
            atomic_fetch_add_explicit(&deleg->refcount, 1, memory_order_acq_rel);
            evpl_add_oneshot_timer(thread->evpl, &r->timer,
                                   nfs4_cb_recall_retry_fire,
                                   NFS4_CB_RECALL_RETRY_DELAY_US);
        } else if (same_chan) {
            /* Non-retryable failure (or retry budget exhausted): the path is
             * unusable for granting new delegations.  Mark it DOWN only if this
             * channel is still the client's current one -- a stale completion
             * must not clobber a path a rebind already rebuilt UP. */
            atomic_store_explicit(&deleg->client->cb_path.cb_state,
                                  NFS4_CB_DOWN, memory_order_release);
        }
    }

    /* Drop the transient recall ref. */
    nfs_state_table_release(&thread->shared->nfs4_state_table, deleg,
                            NFS4_SLOT_TYPE_DELEG, thread->vfs_thread);

    /* Release this RPC's reference on the callback channel (runs on the
     * owner thread; frees the channel if the path was already torn down). */
    nfs4_cb_client_unref_complete(ctx->chan);
    free(ctx);
} /* nfs4_cb_recall_complete */

/* Build and send the CB_COMPOUND{[CB_SEQUENCE,] CB_RECALL} on the channel.
 * Runs on the channel's owner thread. */
static void
nfs4_cb_recall_send(
    struct chimera_server_nfs_thread *thread,
    struct nfs_delegation            *deleg)
{
    struct nfs4_cb_client            *chan      = deleg->client->cb_path.cb_client;
    struct chimera_server_nfs_thread *elsewhere = NULL;
    struct evpl_rpc2_conn            *conn      =
        chan ? nfs4_cb_route(thread, chan, &elsewhere) : NULL;
    struct nfs4_cb_recall_ctx        *ctx;
    struct CB_COMPOUND4args           args;
    struct nfs_cb_argop4              ops[2];
    struct stateid4                   sid;
    int                               nops = 0;
    uint8_t                           fhwire[CHIMERA_NFS_FH_MAX];
    int                               fhwire_len;

    if (elsewhere) {
        /* The connection this recall rides belongs to another thread: a bind
         * (BIND_CONN_TO_SESSION, CREATE_SESSION), the close of the newest back
         * channel, or a channel rebuild moved it after the recall was queued
         * here.  Hand it to that thread rather than send it from here.  The
         * enqueue takes its own reference; drop the one this queue held. */
        nfs4_cb_recall_enqueue_to(deleg, elsewhere);
        nfs_state_table_release(&thread->shared->nfs4_state_table, deleg,
                                NFS4_SLOT_TYPE_DELEG, thread->vfs_thread);
        return;
    }

    if (!conn) {
        /* The backchannel went away before this queued recall could be sent
         * (e.g. the client destroyed the session in the DESTROY/CREATE gap).
         * Do NOT revoke: move the delegation back to ACTIVE so a subsequent
         * CREATE_SESSION rebind re-drives the recall over the new backchannel.
         * The lease stays BREAKING under its recall deadline, so the vfs_state
         * deadline / client lease expiry remain the revocation backstop. */
        uint8_t expected = NFS4_DELEG_RECALLING;

        atomic_compare_exchange_strong_explicit(
            &deleg->cb_recall_state, &expected, NFS4_DELEG_ACTIVE,
            memory_order_acq_rel, memory_order_acquire);

        nfs_state_table_release(&thread->shared->nfs4_state_table, deleg,
                                NFS4_SLOT_TYPE_DELEG, thread->vfs_thread);
        return;
    }

    memset(&args, 0, sizeof(args));
    memset(ops, 0, sizeof(ops));

    /* 4.1+: a CB_SEQUENCE must lead the compound. */
    if (chan->minorversion >= 1) {
        struct CB_SEQUENCE4args *seq = &ops[nops].opcbsequence;
        ops[nops].argop = OP_CB_SEQUENCE;
        memcpy(seq->csa_sessionid, chan->sessionid, NFS4_SESSIONID_SIZE);
        seq->csa_sequenceid = atomic_fetch_add_explicit(
            &chan->session->nfs4_session_cb_seq, 1, memory_order_relaxed);
        seq->csa_slotid                   = 0;
        seq->csa_highest_slotid           = 0;
        seq->csa_cachethis                = 0;
        seq->num_csa_referring_call_lists = 0;
        seq->csa_referring_call_lists     = NULL;
        nops++;
    }

    /* Reconstruct the delegation stateid to recall. */
    nfs4_stateid_encode(&sid, deleg->seqid, NFS4_STATEID_TYPE_DELEG,
                        deleg->shard, deleg->slot_idx, deleg->generation,
                        thread->shared->nfs4_state_table.epoch);

    /* The client matches the recall against the on-wire (wrapped) handle it
     * holds, so re-wrap the internal VFS handle with its export id + signing. */
    chimera_nfs_fh_encode_shared(thread->shared, deleg->export_id,
                                 deleg->fh, deleg->fh_len,
                                 fhwire, &fhwire_len);

    ops[nops].argop               = OP_CB_RECALL;
    ops[nops].opcbrecall.stateid  = sid;
    ops[nops].opcbrecall.truncate = 0;
    ops[nops].opcbrecall.fh.len   = fhwire_len;
    ops[nops].opcbrecall.fh.data  = fhwire;
    nops++;

    args.tag.len        = 0;
    args.tag.data       = NULL;
    args.minorversion   = chan->minorversion;
    args.callback_ident = chan->cb_ident;
    args.num_argarray   = nops;
    args.argarray       = ops;

    ctx         = calloc(1, sizeof(*ctx));
    ctx->deleg  = deleg;
    ctx->thread = thread;
    ctx->chan   = chan;
    /* Keep the channel (and its embedded cb_prog) alive until this RPC's
     * reply dispatches, even if the client's lease expires meanwhile. */
    nfs4_cb_client_ref(chan);

    /* Use the RPC auth the client requested for its callback channel
     * (CREATE_SESSION csa_sec_parms / BACKCHANNEL_CTL).  AUTH_NONE -> NULL
     * cred; AUTH_SYS -> the client's uid/gid. */
    {
        struct nfs4_cb_path   *cb = &deleg->client->cb_path;
        struct evpl_rpc2_cred  rpc_cred;
        struct evpl_rpc2_cred *credp         = NULL;
        static const char      machinename[] = "chimera";

        if (cb->cb_sec_flavor == AUTH_SYS) {
            memset(&rpc_cred, 0, sizeof(rpc_cred));
            rpc_cred.flavor                  = EVPL_RPC2_AUTH_SYS;
            rpc_cred.authsys.uid             = cb->cb_sec_uid;
            rpc_cred.authsys.gid             = cb->cb_sec_gid;
            rpc_cred.authsys.num_gids        = 0;
            rpc_cred.authsys.gids            = NULL;
            rpc_cred.authsys.machinename     = machinename;
            rpc_cred.authsys.machinename_len = sizeof(machinename) - 1;
            credp                            = &rpc_cred;
        }

        chan->cb_prog.send_call_CB_COMPOUND(&chan->cb_prog.rpc2,
                                            thread->evpl,
                                            conn,
                                            credp,
                                            &args,
                                            0, 0, NULL, 0, 0,
                                            nfs4_cb_recall_complete,
                                            ctx);
    }
} /* nfs4_cb_recall_send */

/* ---------------------------------------------------------------------- */
/* CB_LAYOUTRECALL (pNFS layout recall)                                   */
/* ---------------------------------------------------------------------- */

#define NFS4_LAYOUT4_FLEX_FILES 0x4 /* RFC 8435; not in the generated XDR */

struct nfs4_cb_layoutrecall_ctx {
    void                   (*done)(
        int   cb_status,
        void *arg);
    void                  *arg;
    struct nfs4_cb_client *chan; /* ref held until this completes */
};

static void
nfs4_cb_layoutrecall_complete(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct CB_COMPOUND4res      *reply,
    int                          status,
    void                        *private_data)
{
    struct nfs4_cb_layoutrecall_ctx *ctx = private_data;

    (void) evpl;
    (void) verf;

    /* cb_status: the callback compound result (NFS4_OK => the client will
     * LAYOUTRETURN); a negative value flags an RPC-level transport failure. */
    ctx->done((status == 0 && reply) ? (int) reply->status : -1, ctx->arg);
    nfs4_cb_client_unref_complete(ctx->chan);
    free(ctx);
} /* nfs4_cb_layoutrecall_complete */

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
    struct chimera_server_nfs_thread **elsewhere)
{
    struct nfs4_cb_client           *chan = client->cb_path.cb_client;
    struct evpl_rpc2_conn           *conn;
    struct nfs4_cb_layoutrecall_ctx *ctx;
    struct CB_COMPOUND4args          args;
    struct nfs_cb_argop4             ops[2];
    int                              nops = 0;
    uint8_t                          fhwire[CHIMERA_NFS_FH_MAX];
    int                              fhwire_len;

    *elsewhere = NULL;
    conn       = chan ? nfs4_cb_route(thread, chan, elsewhere) : NULL;

    /* No connection on this thread: none at all, or (*elsewhere) the back
     * channel moved to another thread since nfs4_cb_recall_holder routed the
     * recall here.  libevpl allows a send only from the connection's owner
     * thread, so the caller hands it to that thread. */
    if (!conn) {
        return false;
    }

    memset(&args, 0, sizeof(args));
    memset(ops, 0, sizeof(ops));

    /* 4.1+: a CB_SEQUENCE must lead the compound. */
    if (chan->minorversion >= 1) {
        struct CB_SEQUENCE4args *seq = &ops[nops].opcbsequence;
        ops[nops].argop = OP_CB_SEQUENCE;
        memcpy(seq->csa_sessionid, chan->sessionid, NFS4_SESSIONID_SIZE);
        seq->csa_sequenceid = atomic_fetch_add_explicit(
            &chan->session->nfs4_session_cb_seq, 1, memory_order_relaxed);
        seq->csa_slotid                   = 0;
        seq->csa_highest_slotid           = 0;
        seq->csa_cachethis                = 0;
        seq->num_csa_referring_call_lists = 0;
        seq->csa_referring_call_lists     = NULL;
        nops++;
    }

    /* clora_type must echo the layouttype4 that was granted: the client matches
     * a recall by {type, fh, iomode, range} and answers NFS4ERR_NOMATCHING_LAYOUT
     * for a block/SCSI layout recalled as flex-files (RFC 8881 20.3). */
    if (!layout_type) {
        layout_type = NFS4_LAYOUT4_FLEX_FILES;
    }

    ops[nops].argop                                        = OP_CB_LAYOUTRECALL;
    ops[nops].opcblayoutrecall.clora_type                  = layout_type;
    ops[nops].opcblayoutrecall.clora_iomode                = LAYOUTIOMODE4_ANY;
    ops[nops].opcblayoutrecall.clora_changed               = 0;
    ops[nops].opcblayoutrecall.clora_recall.lor_recalltype = LAYOUTRECALL4_FILE;
    chimera_nfs_fh_encode_shared(thread->shared, export_id, fh, fh_len,
                                 fhwire, &fhwire_len);
    ops[nops].opcblayoutrecall.clora_recall.lor_layout.lor_fh.len  = fhwire_len;
    ops[nops].opcblayoutrecall.clora_recall.lor_layout.lor_fh.data = fhwire;
    ops[nops].opcblayoutrecall.clora_recall.lor_layout.lor_offset  = 0;
    ops[nops].opcblayoutrecall.clora_recall.lor_layout.lor_length  = UINT64_MAX;
    ops[nops].opcblayoutrecall.clora_recall.lor_layout.lor_stateid = *layout_stateid;
    nops++;

    args.tag.len        = 0;
    args.tag.data       = NULL;
    args.minorversion   = chan->minorversion;
    args.callback_ident = chan->cb_ident;
    args.num_argarray   = nops;
    args.argarray       = ops;

    ctx       = calloc(1, sizeof(*ctx));
    ctx->done = done;
    ctx->arg  = arg;
    ctx->chan = chan;
    nfs4_cb_client_ref(chan); /* hold the channel until the reply dispatches */

    /* Same callback RPC auth the channel uses for CB_RECALL. */
    {
        struct nfs4_cb_path   *cb = &client->cb_path;
        struct evpl_rpc2_cred  rpc_cred;
        struct evpl_rpc2_cred *credp         = NULL;
        static const char      machinename[] = "chimera";

        if (cb->cb_sec_flavor == AUTH_SYS) {
            memset(&rpc_cred, 0, sizeof(rpc_cred));
            rpc_cred.flavor                  = EVPL_RPC2_AUTH_SYS;
            rpc_cred.authsys.uid             = cb->cb_sec_uid;
            rpc_cred.authsys.gid             = cb->cb_sec_gid;
            rpc_cred.authsys.num_gids        = 0;
            rpc_cred.authsys.gids            = NULL;
            rpc_cred.authsys.machinename     = machinename;
            rpc_cred.authsys.machinename_len = sizeof(machinename) - 1;
            credp                            = &rpc_cred;
        }

        chan->cb_prog.send_call_CB_COMPOUND(&chan->cb_prog.rpc2,
                                            thread->evpl,
                                            conn,
                                            credp,
                                            &args,
                                            0, 0, NULL, 0, 0,
                                            nfs4_cb_layoutrecall_complete,
                                            ctx);
    }

    return true;
} /* nfs4_cb_layoutrecall */

/* ---------------------------------------------------------------------- */
/* CB_GETATTR (write-delegation attribute query)                          */
/* ---------------------------------------------------------------------- */

#define NFS4_CB_GETATTR_REQUEST    0
#define NFS4_CB_GETATTR_RESPONSE   1

/* A holder that accepts the CB_GETATTR but never answers must not wedge the
 * requester's GETATTR forever; fall back to the server's own attrs after this. */
#define NFS4_CB_GETATTR_TIMEOUT_US (5ULL * 1000 * 1000)

/* Cross-thread CB_GETATTR work item.  A REQUEST item is created on the
 * requester thread, queued to the holder thread, and lives until the CB_GETATTR
 * RPC completes there (it carries the in-flight RPC's private_data and timeout
 * timer).  The result is handed back to the requester as a separate RESPONSE
 * item, so the request item can be freed independently of a late RPC reply. */
struct nfs4_cb_getattr {
    uint8_t                           phase;   /* request (0) / response (1) */
    struct chimera_server_nfs_thread *requester_thread;
    struct nfs_delegation            *deleg;
    void                             *priv;
    nfs4_cb_getattr_resume_t          resume;
    int                               status;
    bool                              got_change;
    bool                              got_size;
    uint64_t                          change;
    uint64_t                          size;
    /* REQUEST item, holder thread only: */
    struct evpl_timer                 timeout_timer;
    bool                              delivered; /* result already handed back */
    struct nfs4_cb_client            *chan;      /* ref held until RPC completes */
    struct nfs4_cb_getattr           *next;
};

/* Hand the result of a CB_GETATTR back to the requester's thread.  Runs on the
 * holder thread; idempotent (whichever of the RPC reply / timeout fires first
 * delivers, the other is a no-op).  A fresh RESPONSE item is queued rather than
 * the REQUEST item `w`, because a timed-out RPC may still complete later and
 * dereference `w`. */
static void
nfs4_cb_getattr_deliver(struct nfs4_cb_getattr *w)
{
    struct chimera_server_nfs_thread *x = w->requester_thread;
    struct nfs4_cb_getattr           *r;

    if (w->delivered) {
        return;
    }
    w->delivered = true;

    r                   = calloc(1, sizeof(*r));
    r->phase            = NFS4_CB_GETATTR_RESPONSE;
    r->requester_thread = x;
    r->deleg            = w->deleg;
    r->priv             = w->priv;
    r->resume           = w->resume;
    r->status           = w->status;
    r->got_change       = w->got_change;
    r->change           = w->change;
    r->got_size         = w->got_size;
    r->size             = w->size;

    evpl_mutex_lock(&x->cb_recall_lock);
    r->next             = x->cb_getattr_queue;
    x->cb_getattr_queue = r;
    evpl_mutex_unlock(&x->cb_recall_lock);

    evpl_ring_doorbell(&x->cb_doorbell);
} /* nfs4_cb_getattr_deliver */

/* One-shot timeout (holder thread): the CB_GETATTR RPC is still in flight, so
 * deliver a fall-back result now.  The request item is freed by the RPC
 * completion if/when it arrives (or by conn teardown), never here. */
static void
nfs4_cb_getattr_timeout(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct nfs4_cb_getattr *w = (struct nfs4_cb_getattr *)
        ((char *) timer - offsetof(struct nfs4_cb_getattr, timeout_timer));

    (void) evpl;

    w->status = -1;
    nfs4_cb_getattr_deliver(w);
} /* nfs4_cb_getattr_timeout */

static void
nfs4_cb_getattr_complete(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct CB_COMPOUND4res      *reply,
    int                          status,
    void                        *private_data)
{
    struct nfs4_cb_getattr *w = private_data;

    (void) verf;

    /* Cancel the timeout (a no-op if it already fired -- see one-shot timer
     * semantics).  Runs on the holder thread, same as the timeout, so the
     * delivered flag below needs no synchronisation. */
    evpl_remove_timer(evpl, &w->timeout_timer);

    if (!w->delivered) {
        w->status = -1;

        if (status == 0 && reply && reply->status == NFS4_OK) {
            for (uint32_t i = 0; i < reply->num_resarray; i++) {
                struct nfs_cb_resop4 *rop = &reply->resarray[i];

                if (rop->resop == OP_CB_GETATTR &&
                    rop->opcbgetattr.status == NFS4_OK) {
                    struct fattr4 *fa  = &rop->opcbgetattr.resok4.obj_attributes;
                    const uint8_t *p   = fa->attr_vals.data;
                    const uint8_t *end = p + fa->attr_vals.len;
                    uint32_t       w0  = (fa->num_attrmask >= 1) ? fa->attrmask[0] : 0;
                    uint64_t       v;

                    /* The holder returns change (bit 3) then size (bit 4). */
                    if ((w0 & (1u << FATTR4_CHANGE)) && p + 8 <= end) {
                        memcpy(&v, p, 8);
                        w->change     = chimera_nfs_hton64(v);
                        w->got_change = true;
                        p            += 8;
                    }
                    if ((w0 & (1u << FATTR4_SIZE)) && p + 8 <= end) {
                        memcpy(&v, p, 8);
                        w->size     = chimera_nfs_hton64(v);
                        w->got_size = true;
                    }
                    w->status = 0;
                    break;
                }
            }
        }

        nfs4_cb_getattr_deliver(w);
    }

    /* The RPC is done; the request item is no longer referenced by the RPC
     * layer, so free it (the result, if any, lives in a separate RESPONSE). */
    nfs4_cb_client_unref_complete(w->chan);
    free(w);
} /* nfs4_cb_getattr_complete */

/* Queue a CB_GETATTR request on `holder`'s thread.  Callers pass the thread a
 * selection named, which can be out of date by the time it runs, so
 * nfs4_cb_getattr_send re-queues to the current send thread if it changed.
 * The doorbell drain on `holder`'s thread calls nfs4_cb_getattr_send. */
static void
nfs4_cb_getattr_enqueue(
    struct chimera_server_nfs_thread *holder,
    struct nfs4_cb_getattr           *w)
{
    evpl_mutex_lock(&holder->cb_recall_lock);
    w->next                  = holder->cb_getattr_queue;
    holder->cb_getattr_queue = w;
    evpl_mutex_unlock(&holder->cb_recall_lock);

    evpl_ring_doorbell(&holder->cb_doorbell);
} /* nfs4_cb_getattr_enqueue */

/* Runs on the thread the work was queued to: send CB_COMPOUND{[CB_SEQUENCE,]
 * CB_GETATTR} to the holder.  If the back channel's thread has changed since
 * it was queued, re-queue it to that thread instead. */
static void
nfs4_cb_getattr_send(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_cb_getattr           *w)
{
    struct nfs_delegation            *deleg     = w->deleg;
    struct nfs4_cb_client            *chan      = deleg->client->cb_path.cb_client;
    struct chimera_server_nfs_thread *elsewhere = NULL;
    struct evpl_rpc2_conn            *conn      =
        chan ? nfs4_cb_route(thread, chan, &elsewhere) : NULL;
    struct CB_COMPOUND4args           args;
    struct nfs_cb_argop4              ops[2];
    uint32_t                          attr_req = (1u << FATTR4_CHANGE) | (1u << FATTR4_SIZE);
    int                               nops     = 0;
    uint8_t                           fhwire[CHIMERA_NFS_FH_MAX];
    int                               fhwire_len;

    if (elsewhere) {
        /* The connection this query rides belongs to another thread: a bind,
         * the close of the newest back channel, or a channel rebuild moved it
         * after the request was queued here.  Hand it to that thread rather
         * than send it from here, as nfs4_cb_recall_send does. */
        nfs4_cb_getattr_enqueue(elsewhere, w);
        return;
    }

    if (!conn) {
        /* No usable callback path: no RPC is issued, so the request item can
         * be delivered and freed right here. */
        w->status = -1;
        nfs4_cb_getattr_deliver(w);
        free(w);
        return;
    }

    memset(&args, 0, sizeof(args));
    memset(ops, 0, sizeof(ops));

    if (chan->minorversion >= 1) {
        struct CB_SEQUENCE4args *seq = &ops[nops].opcbsequence;
        ops[nops].argop = OP_CB_SEQUENCE;
        memcpy(seq->csa_sessionid, chan->sessionid, NFS4_SESSIONID_SIZE);
        seq->csa_sequenceid = atomic_fetch_add_explicit(
            &chan->session->nfs4_session_cb_seq, 1, memory_order_relaxed);
        seq->csa_slotid                   = 0;
        seq->csa_highest_slotid           = 0;
        seq->csa_cachethis                = 0;
        seq->num_csa_referring_call_lists = 0;
        seq->csa_referring_call_lists     = NULL;
        nops++;
    }

    chimera_nfs_fh_encode_shared(thread->shared, deleg->export_id,
                                 deleg->fh, deleg->fh_len,
                                 fhwire, &fhwire_len);

    ops[nops].argop                        = OP_CB_GETATTR;
    ops[nops].opcbgetattr.fh.len           = fhwire_len;
    ops[nops].opcbgetattr.fh.data          = fhwire;
    ops[nops].opcbgetattr.num_attr_request = 1;
    ops[nops].opcbgetattr.attr_request     = &attr_req;
    nops++;

    args.tag.len        = 0;
    args.tag.data       = NULL;
    args.minorversion   = chan->minorversion;
    args.callback_ident = chan->cb_ident;
    args.num_argarray   = nops;
    args.argarray       = ops;

    {
        struct nfs4_cb_path   *cb = &deleg->client->cb_path;
        struct evpl_rpc2_cred  rpc_cred;
        struct evpl_rpc2_cred *credp         = NULL;
        static const char      machinename[] = "chimera";

        if (cb->cb_sec_flavor == AUTH_SYS) {
            memset(&rpc_cred, 0, sizeof(rpc_cred));
            rpc_cred.flavor                  = EVPL_RPC2_AUTH_SYS;
            rpc_cred.authsys.uid             = cb->cb_sec_uid;
            rpc_cred.authsys.gid             = cb->cb_sec_gid;
            rpc_cred.authsys.machinename     = machinename;
            rpc_cred.authsys.machinename_len = sizeof(machinename) - 1;
            credp                            = &rpc_cred;
        }

        /* Hold the channel alive until this RPC completes.  Set before the
         * send (which may complete synchronously and run the completion that
         * reads w->chan). */
        w->chan = chan;
        nfs4_cb_client_ref(chan);

        /* Arm the timeout before issuing the RPC: if the send completes
         * synchronously (e.g. an immediate conn error), the completion cancels
         * an already-armed timer and frees `w`, so nothing touches `w` after. */
        evpl_add_oneshot_timer(thread->evpl, &w->timeout_timer,
                               nfs4_cb_getattr_timeout,
                               NFS4_CB_GETATTR_TIMEOUT_US);

        chan->cb_prog.send_call_CB_COMPOUND(&chan->cb_prog.rpc2,
                                            thread->evpl,
                                            conn,
                                            credp,
                                            &args,
                                            0, 0, NULL, 0, 0,
                                            nfs4_cb_getattr_complete,
                                            w);
    }
} /* nfs4_cb_getattr_send */

struct nfs_delegation *
nfs4_find_conflicting_write_deleg(
    struct chimera_server_nfs_thread *thread,
    const uint8_t                    *fh,
    uint16_t                          fh_len,
    uint64_t                          querying_client_id)
{
    struct chimera_vfs_state      *vfs_state = thread->vfs->vfs_state;
    uint64_t                       fh_hash;
    struct chimera_vfs_file_state *file;
    struct chimera_vfs_claim      *cur;
    struct nfs_delegation         *deleg = NULL;

    fh_hash = XXH3_64bits(fh, fh_len) & INT64_MAX;

    file = chimera_vfs_state_get(vfs_state, fh, fh_len, fh_hash, false);
    if (!file) {
        return NULL;
    }

    evpl_mutex_lock(&file->lock);
    for (cur = file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        struct nfs_delegation *d;

        if (cur->owner.proto != CHIMERA_CLAIM_PROTO_NFSV4) {
            continue;
        }
        if (!(cur->used & CHIMERA_CLAIM_CW)) {
            continue; /* not a write delegation */
        }
        if (cur->owner.client_key == querying_client_id) {
            continue; /* the querying client's own delegation */
        }
        d = cur->cb_private;
        if (!d || atomic_load_explicit(&d->destroyed, memory_order_acquire)) {
            continue;
        }
        atomic_fetch_add_explicit(&d->refcount, 1, memory_order_acq_rel);
        deleg = d;
        break;
    }
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_state_put(vfs_state, file);
    return deleg;
} /* nfs4_find_conflicting_write_deleg */

void
nfs4_cb_getattr(
    struct chimera_server_nfs_thread *requester_thread,
    struct nfs_delegation            *deleg,
    void                             *priv,
    nfs4_cb_getattr_resume_t          resume)
{
    struct nfs4_cb_client            *chan = deleg->client->cb_path.cb_client;
    struct chimera_server_nfs_thread *holder;
    struct nfs4_cb_getattr           *w;

    if (!chan) {
        /* No callback channel -> can't query; fall back to server attrs. */
        resume(priv, -1, false, 0, false, 0);
        nfs_state_table_release(&requester_thread->shared->nfs4_state_table,
                                deleg, NFS4_SLOT_TYPE_DELEG,
                                requester_thread->vfs_thread);
        return;
    }

    holder = nfs4_cb_chan_send_thread(chan);

    w                   = calloc(1, sizeof(*w));
    w->phase            = NFS4_CB_GETATTR_REQUEST;
    w->requester_thread = requester_thread;
    w->deleg            = deleg;
    w->priv             = priv;
    w->resume           = resume;

    nfs4_cb_getattr_enqueue(holder, w);
} /* nfs4_cb_getattr */

/* Free a list of callback channels whose last reference was dropped off the
 * owner thread (chained through teardown_next).  Runs on the owner thread. */
static void
nfs4_cb_teardown_list_free(
    struct nfs4_cb_client *tq,
    bool                   rpc2_gone)
{
    while (tq) {
        struct nfs4_cb_client *chan = tq;
        tq                  = chan->teardown_next;
        chan->teardown_next = NULL;
        nfs4_cb_client_destroy(chan, rpc2_gone);
    }
} /* nfs4_cb_teardown_list_free */

/* Owner-thread doorbell handler: drain queued recalls and CB_GETATTR work. */
static void
nfs4_cb_doorbell_drain(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
    struct chimera_server_nfs_thread *thread =
        (struct chimera_server_nfs_thread *) ((char *) doorbell -
                                              offsetof(struct chimera_server_nfs_thread, cb_doorbell));
    struct nfs_delegation            *queue;
    struct nfs_layout_state          *lrq;
    struct nfs4_cb_getattr           *gq;
    struct nfs4_cb_client            *tq;

    (void) evpl;

    evpl_mutex_lock(&thread->cb_recall_lock);
    queue                         = thread->cb_recall_queue;
    thread->cb_recall_queue       = NULL;
    lrq                           = thread->cb_layoutrecall_queue;
    thread->cb_layoutrecall_queue = NULL;
    gq                            = thread->cb_getattr_queue;
    thread->cb_getattr_queue      = NULL;
    tq                            = thread->cb_teardown_queue;
    thread->cb_teardown_queue     = NULL;
    evpl_mutex_unlock(&thread->cb_recall_lock);

    while (queue) {
        struct nfs_delegation *deleg = queue;
        queue               = deleg->recall_qnext;
        deleg->recall_qnext = NULL;
        nfs4_cb_recall_send(thread, deleg);
    }

    /* Layout recalls bounced here from another thread: we now own the holder's
     * backchannel conn, so nfs4_cb_recall_holder sends inline.  Drop the ref the
     * producer took to pin the layout across the bounce. */
    while (lrq) {
        struct nfs_layout_state *h = lrq;
        lrq             = h->recall_qnext;
        h->recall_qnext = NULL;
        nfs4_cb_recall_holder(thread, h);
        nfs_layout_state_put(h);
    }

    /* Deferred-op resumes bounced to this (their home) thread by a recall that
     * completed on another thread.  Re-drives the op where its iovecs live. */
    nfs4_cb_drain_resume_queue(thread);

    while (gq) {
        struct nfs4_cb_getattr *w = gq;
        gq      = w->next;
        w->next = NULL;

        if (w->phase == NFS4_CB_GETATTR_REQUEST) {
            /* Queued to this thread; nfs4_cb_getattr_send re-queues it if
             * the channel's send thread has changed. */
            nfs4_cb_getattr_send(thread, w);
        } else {
            /* Back on the requester's thread: deliver the result and release
             * the delegation ref taken for the query. */
            w->resume(w->priv, w->status, w->got_change, w->change,
                      w->got_size, w->size);
            nfs_state_table_release(&thread->shared->nfs4_state_table,
                                    w->deleg, NFS4_SLOT_TYPE_DELEG,
                                    thread->vfs_thread);
            free(w);
        }
    }

    /* Free callback channels whose last reference was dropped off this (their
     * owner) thread.  Done last so any send above sees a consistent state. */
    nfs4_cb_teardown_list_free(tq, false);

    /* Associations of this thread's connections whose session retired: take
     * them off their connections' lists (nfs4_session_assoc_detach_all). */
    (void) nfs4_assoc_drain_queue(thread);
} /* nfs4_cb_doorbell_drain */

/* Claim break callback, wired onto every delegation's cache claim.
 * Invoked (under file->lock release) when a conflicting acquirer needs the
 * delegation dropped.  Kicks the CB_RECALL; the claim stays BREAKING until
 * the client's DELEGRETURN releases it (or the recall fails and we revoke). */
SYMBOL_EXPORT void
nfs4_delegation_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   needed_mode,
    void                     *private_data)
{
    struct nfs_delegation *deleg = private_data;

    (void) claim;
    (void) needed_mode;

    /* The client has no stateid for a delegation whose record is still
     * pending: recalling it would name a stateid it never received.  The OPEN
     * drops the delegation instead and that completes the break. */
    if (chimera_nfs4_deleg_break_pending(deleg)) {
        return;
    }

    nfs4_cb_recall(deleg);
} /* nfs4_delegation_break_cb */

/* Marshal a CB_RECALL send for `deleg` to its callback channel's owner thread
 * (the doorbell drain calls nfs4_cb_recall_send).  Takes a transient ref so the
 * delegation survives until the recall completes.  Caller is responsible for the
 * cb_recall_state bookkeeping; this does no CAS, so it can re-send a recall that
 * is already RECALLING (used by the rebind resend path).  No-op if no callback
 * channel currently exists. */
static void
nfs4_cb_recall_enqueue(struct nfs_delegation *deleg)
{
    struct nfs4_cb_client            *chan = deleg->client->cb_path.cb_client;
    struct chimera_server_nfs_thread *owner;

    if (!chan) {
        return;
    }

    owner = nfs4_cb_chan_send_thread(chan);
#ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS
    if (atomic_load_explicit(&chimera_nfs4_assoc_test_gate.route,
                             memory_order_acquire) &&
        !chan->owns_conn && chan->session) {
        struct nfs4_assoc_sel sel;

        if (nfs4_session_assoc_select_back(chan->session, &sel) &&
            sel.nfs_thread == owner) {
            nfs4_cb_test_route(NFS4_ASSOC_TEST_ENQUEUED, chan->session,
                               sel.conn, false);
        }
    }
#endif /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */
    nfs4_cb_recall_enqueue_to(deleg, owner);
} /* nfs4_cb_recall_enqueue */

/* nfs4_cb_recall_enqueue to a given thread: the one a selection made on the
 * caller's thread named, so the hand-off does not select again. */
static void
nfs4_cb_recall_enqueue_to(
    struct nfs_delegation            *deleg,
    struct chimera_server_nfs_thread *owner)
{
    atomic_fetch_add_explicit(&deleg->refcount, 1, memory_order_acq_rel);

    evpl_mutex_lock(&owner->cb_recall_lock);
    deleg->recall_qnext    = owner->cb_recall_queue;
    owner->cb_recall_queue = deleg;
    evpl_mutex_unlock(&owner->cb_recall_lock);

    evpl_ring_doorbell(&owner->cb_doorbell);
} /* nfs4_cb_recall_enqueue_to */

void
nfs4_cb_recall(struct nfs_delegation *deleg)
{
    uint8_t expected = NFS4_DELEG_ACTIVE;

    /* Only the first recall on a delegation does work. */
    if (!atomic_compare_exchange_strong_explicit(
            &deleg->cb_recall_state, &expected, NFS4_DELEG_RECALLING,
            memory_order_acq_rel, memory_order_acquire)) {
        return;
    }

    if (!deleg->client->cb_path.cb_client) {
        /* No channel was ever established (delegation should not have been
         * granted, but be defensive): revoke so the breaker proceeds. */
        if (deleg->lease_held) {
            chimera_vfs_claim_revoke(&deleg->claim);
        }
        return;
    }

    nfs4_cb_recall_enqueue(deleg);
} /* nfs4_cb_recall */

void
nfs4_cb_resend_recalls_on_rebind(
    struct chimera_server_nfs_thread *thread,
    struct nfs_client                *client,
    struct nfs_request               *req)
{
    struct nfs_delegation  *deleg;
    struct nfs_delegation **pending  = NULL;
    size_t                  count    = 0;
    size_t                  capacity = 0;

    if (!client) {
        return;
    }

    /* Fast path: collect delegations with an outstanding recall -- a still-
     * BREAKING backing claim that has not been returned.  In the common case --
     * and always when delegations are disabled -- there are none, so this is a
     * cheap scan-and-return.  Pin each survivor with a transient ref so it
     * cannot be freed once we drop client->lock.  We deliberately do NOT filter
     * on cb_recall_state: the prior recall's completion (which moves the deleg
     * back to ACTIVE) runs asynchronously on the channel owner thread and races
     * this CREATE_SESSION, so the deleg may still read RECALLING here -- keying
     * off the claim's BREAK state instead makes the resend independent of that
     * race.  (Reading claim.break_state under client->lock, without the file
     * lock, matches the existing nfs_deleg_recall_timeout_check pattern -- a
     * benign racy read of an enum used only to decide whether to retry.) */
    evpl_mutex_lock(&client->lock);
    LL_FOREACH2(client->delegations, deleg, next_in_client)
    {
        if (atomic_load_explicit(&deleg->cb_recall_state,
                                 memory_order_acquire) == NFS4_DELEG_RETURNED) {
            continue;
        }
        if (!deleg->lease_held ||
            deleg->claim.break_state != CHIMERA_CLAIM_BREAK_BREAKING) {
            continue;
        }

        /* The client has no stateid for a delegation whose OPEN reply is not
         * out yet; the OPEN drops it instead. */
        if (chimera_nfs4_deleg_open_unsent(deleg)) {
            continue;
        }

        if (count == capacity) {
            size_t                  new_cap = capacity ? capacity * 2 : 4;
            struct nfs_delegation **np      =
                realloc(pending, new_cap * sizeof(*np));
            chimera_nfs_abort_if(np == NULL, "recall resend list realloc failed");
            pending  = np;
            capacity = new_cap;
        }
        atomic_fetch_add_explicit(&deleg->refcount, 1, memory_order_acq_rel);
        pending[count++] = deleg;
    }
    evpl_mutex_unlock(&client->lock);

    /* The stale callback channel still references the destroyed session (which
     * has no back channel left), so it cannot carry a recall.  Tear it down
     * and rebuild against the new session: nfs4_client_set_cb_path already reset
     * the path to NFS4_CB_UNINIT, so ensure_probe binds the new backchannel and
     * (4.1) marks it UP without a CB_NULL round trip.  Done outside client->lock
     * to avoid a client->lock -> cb_recall_lock ordering.
     *
     * Rebuilt whether or not a recall is outstanding.  The rebuild used to be
     * left to the lazy probe, but the only thing that drives that probe is an
     * OPEN that wants a delegation -- so a client that re-runs CREATE_SESSION
     * and then asks for nothing new keeps every delegation it already holds
     * with no channel to recall them over.  The next conflicting OPEN finds
     * cb_client NULL and REVOKES the delegation instead of recalling it: the
     * holder silently loses state it was never asked to return, and the
     * opener is told NFS4ERR_DELAY for a recall that was never sent.  Binding
     * a 4.1 backchannel is synchronous and costs no round trip (RFC 8881
     * 2.10.3.1), so there is nothing to defer. */
    if (client->cb_path.cb_client) {
        nfs4_cb_path_teardown(&client->cb_path, false);
    }

    /* Force the path back to UNINIT before rebuilding.  The failed first
     * recall's completion may have stored NFS4_CB_DOWN (it races this rebind),
     * and ensure_probe refuses to (re)build a DOWN path -- which would silently
     * drop the resend.  The teardown above already cleared cb_client, so a later
     * stale completion can no longer match-and-re-DOWN the path. */
    atomic_store_explicit(&client->cb_path.cb_state, NFS4_CB_UNINIT,
                          memory_order_release);

    if (nfs4_cb_ensure_probe(thread, client, req) && count > 0) {
        /* Re-drive each outstanding recall over the freshly-bound channel.  Use
         * the CAS-free enqueue (not nfs4_cb_recall) and stamp RECALLING
         * directly: the deleg may legitimately already be RECALLING here (the
         * prior recall's completion has not run yet), and the one-shot CAS in
         * nfs4_cb_recall would silently drop the re-send in that case -- exactly
         * the race that left DSESS9003 hanging.  A duplicate CB_RECALL (if the
         * prior one is still in flight) is protocol-legal. */
        for (size_t i = 0; i < count; i++) {
            atomic_store_explicit(&pending[i]->cb_recall_state,
                                  NFS4_DELEG_RECALLING, memory_order_release);
            nfs4_cb_recall_enqueue(pending[i]);
        }
    }
    /* else: no usable backchannel even now -- leave the recalls pending; the
     * vfs_state recall deadline / client lease expiry will revoke. */

    for (size_t i = 0; i < count; i++) {
        nfs_state_table_release(&thread->shared->nfs4_state_table, pending[i],
                                NFS4_SLOT_TYPE_DELEG, thread->vfs_thread);
    }
    free(pending);
} /* nfs4_cb_resend_recalls_on_rebind */

void
nfs4_cb_conn_lost(struct nfs4_cb_client *chan)
{
    /* Runs on the conn's owner thread, which is the only thread that sends on
     * this channel, so clearing the conn here cannot race a send. */
    chan->conn = NULL;
    if (chan->cb_path) {
        atomic_store_explicit(&chan->cb_path->cb_state, NFS4_CB_DOWN,
                              memory_order_release);
    }
} /* nfs4_cb_conn_lost */

void
nfs4_cb_path_teardown(
    struct nfs4_cb_path *cb,
    bool                 synchronous)
{
    struct nfs4_cb_client *chan = cb->cb_client;

    if (!chan) {
        return;
    }
    cb->cb_client = NULL;
    atomic_store_explicit(&cb->cb_session, 0, memory_order_release);

    /* 4.0: the conn's back-pointer is cleared in nfs4_cb_client_destroy, on
     * the thread that owns the conn: libevpl allows conn APIs only there, and
     * this may run on the lease sweeper.  We do not disconnect the conn; evpl drains/frees
     * it at thread teardown. */
    chan->cb_path = NULL;

    /* Drop the owning path's reference.  If CB RPCs are still in flight they
     * hold the remaining references, and their completions free the channel
     * once the last reply has dispatched.  If we are the last reference we may
     * be running on a different thread (the lease sweeper), so hand the free
     * to the owner thread via its cb_doorbell rather than freeing here: a 4.0
     * channel clears its conn's private data, which only the conn's owner
     * thread may do.  The 4.1 session ref is released by
     * nfs4_cb_client_destroy() at the actual free. */
    if (nfs4_cb_client_unref(chan)) {
        if (synchronous) {
            /* Server shutdown: the threadpool is already gone, so the owner
             * thread no longer exists to drain a marshaled free, and no
             * concurrent reply dispatch or queued recall can race us (we run
             * single-threaded on the main thread).  Free in-line. */
            nfs4_cb_client_destroy(chan, true);
        } else {
            struct chimera_server_nfs_thread *owner = chan->owner_thread;

            evpl_mutex_lock(&owner->cb_recall_lock);
            chan->teardown_next      = owner->cb_teardown_queue;
            owner->cb_teardown_queue = chan;
            evpl_mutex_unlock(&owner->cb_recall_lock);

            evpl_ring_doorbell(&owner->cb_doorbell);
        }
    }
} /* nfs4_cb_path_teardown */

/* ---------------------------------------------------------------------- */
/* Per-thread setup                                                       */
/* ---------------------------------------------------------------------- */

void
nfs4_cb_thread_init(struct chimera_server_nfs_thread *thread)
{
    evpl_mutex_init(&thread->cb_recall_lock, NULL);
    thread->cb_recall_queue   = NULL;
    thread->cb_getattr_queue  = NULL;
    thread->cb_teardown_queue = NULL;
    thread->cb_assoc_queue    = NULL;
    evpl_add_doorbell(thread->evpl, &thread->cb_doorbell, nfs4_cb_doorbell_drain);
    thread->cb_doorbell_armed = 1;

    evpl_mutex_lock(&thread->shared->cb_threads_lock);
    thread->cb_threads_next    = thread->shared->cb_threads;
    thread->shared->cb_threads = thread;
    evpl_mutex_unlock(&thread->shared->cb_threads_lock);
} /* nfs4_cb_thread_init */

void
nfs4_cb_thread_destroy(struct chimera_server_nfs_thread *thread)
{
    struct chimera_server_nfs_thread **pp;
    struct nfs4_cb_client             *tq;
    struct nfs4_assoc                 *aq;

    /* Unlist first: from here no producer can add to cb_assoc_queue (they add
     * only while holding this lock and finding the thread listed).  Called
     * after the thread's connections are gone, and an association is queued
     * only while it is on its connection's list, so none can be queued any
     * more. */
    evpl_mutex_lock(&thread->shared->cb_threads_lock);
    for (pp = &thread->shared->cb_threads; *pp; pp = &(*pp)->cb_threads_next) {
        if (*pp == thread) {
            *pp = thread->cb_threads_next;
            break;
        }
    }
    thread->cb_threads_next = NULL;
    evpl_mutex_unlock(&thread->shared->cb_threads_lock);

    /* Queued association removals: each connection's disconnect walk took
     * its own off the queue, so a leftover is a removal for a connection that
     * went without its walk, whose association nothing could free. */
    evpl_mutex_lock(&thread->cb_recall_lock);
    aq                        = thread->cb_assoc_queue;
    tq                        = thread->cb_teardown_queue;
    thread->cb_teardown_queue = NULL;
    evpl_mutex_unlock(&thread->cb_recall_lock);

    chimera_nfs_abort_if(aq != NULL, "nfs4_cb_thread_destroy: association %p "
                         "still queued for removal on thread %p", (void *) aq,
                         (void *) thread);

    /* Channels whose free was handed to this thread and not yet run: free them
     * here, which drops the session reference a 4.1 channel holds.  The
     * connections are already gone, so the private data is not touched. */
    nfs4_cb_teardown_list_free(tq, true);

    if (thread->cb_doorbell_armed) {
        evpl_remove_doorbell(thread->evpl, &thread->cb_doorbell);
        thread->cb_doorbell_armed = 0;
    }
    evpl_mutex_destroy(&thread->cb_recall_lock);
} /* nfs4_cb_thread_destroy */
