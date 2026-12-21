// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Regression for rebuilding a 4.1+ client's delegation callback
 * channel must not reset that session's CB_SEQUENCE slot-0 sequence id.
 *
 * nfs4_cb_resend_recalls_on_rebind() tears down and rebuilds the channel on
 * CREATE_SESSION, BIND_CONN_TO_SESSION and BACKCHANNEL_CTL. The sequence state
 * belongs to the session, not the client-wide callback channel: a client can
 * have multiple sessions, and rebinding one must neither reset its own
 * sequence nor copy another session's sequence.
 *
 * This test drives nfs4_cb_resend_recalls_on_rebind() directly against a real
 * (but otherwise idle) client with two sessions -- no network and no
 * delegation actually pending. It verifies that each session starts at 1,
 * advances independently, and retains its sequence when the client-wide
 * callback channel switches to the other session and back.
 */

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/logging.h"
#include "evpl/evpl.h"
#include "nfs_common.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "nfs4_callback.h"

#define CHECK(cond) do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

/* Referenced from nfs4_callback.c (linked in); this test never drives a 4.0
 * CB_NULL probe to completion, so it is never called. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

/* A stand-in connection with its own association list: nfs4_cb_channel_open's
 * 4.1+ path only checks that the session has a back channel association; the
 * connection is never sent on (no CB_NULL round trip for 4.1+, see
 * nfs4_cb_channel_open). */
struct fake_conn {
    struct evpl_rpc2_conn   conn;
    struct nfs4_conn_assocs ca;
};

static uint64_t test_next_clientid_seq = 200000;
#define TEST_CLIENTID() \
        ((1ULL << 60) | (1ULL << 48) | (1ULL << 24) | test_next_clientid_seq++)

int
main(void)
{
    struct chimera_server_nfs_shared *shared;
    struct chimera_server_nfs_thread *thread;
    struct nfs4_session              *session_a;
    struct nfs4_session              *session_b;
    struct nfs_request                req;
    struct nfs_client                *client;
    struct fake_conn                  back;
    uint64_t                          clientid = TEST_CLIENTID();
    const char                        owner[]  = "cb-rebind-seq-owner";

    shared = calloc(1, sizeof(*shared));
    thread = calloc(1, sizeof(*thread));
    CHECK(shared && thread);
    thread->shared = shared;
    thread->evpl   = evpl_create(NULL);
    CHECK(thread->evpl != NULL);
    thread->rpc2_thread = (struct evpl_rpc2_thread *) 0x1000;

    evpl_mutex_init(&shared->cb_threads_lock, NULL);
    nfs4_cb_thread_init(thread);

    nfs4_client_table_init(&shared->nfs4_shared_clients);
    (void) nfs4_client_register(&shared->nfs4_shared_clients, clientid,
                                owner, (int) sizeof(owner) - 1,
                                0xbeefULL, 41, NULL, NULL);

    /* 4.1+ session with a backchannel; implicit=0 (v4.1 session, not the
     * v4.0 stand-in), 8 slots, persist=false -- this test never touches the
     * KV store. */
    session_a = nfs4_create_session(&shared->nfs4_shared_clients, clientid,
                                    0, 8, 4096, NULL, NULL, NULL, false);
    session_b = nfs4_create_session(&shared->nfs4_shared_clients, clientid,
                                    0, 8, 4096, NULL, NULL, NULL, false);
    CHECK(session_a != NULL && session_b != NULL);
    client = session_a->client_unified;
    CHECK(client != NULL && session_b->client_unified == client);

    /* One connection carrying both sessions' back channels. */
    memset(&back, 0, sizeof(back));
    back.conn.thread = thread->rpc2_thread;
    nfs4_conn_assocs_init(&back.ca);
    CHECK(nfs4_assoc_bind(thread, &back.conn, &back.ca, session_a,
                          NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_OK);
    CHECK(nfs4_assoc_bind(thread, &back.conn, &back.ca, session_b,
                          NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_OK);

    /* As CREATE_SESSION's CONN_BACK_CHAN handling does: record the client's
     * callback path as 4.1+ with a backchannel. */
    nfs4_client_set_cb_path(&shared->nfs4_shared_clients, clientid,
                            1 /* cb_program */, 0, 1 /* minorversion */,
                            NULL, 0, NULL, 0);

    memset(&req, 0, sizeof(req));
    req.thread  = thread;
    req.session = session_a;

    /* A's first callback channel uses its own session's initial sequence. */
    nfs4_cb_resend_recalls_on_rebind(thread, client, &req);
    CHECK(client->cb_path.cb_client != NULL);
    CHECK(client->cb_path.cb_client->session == session_a);
    CHECK(atomic_load_explicit(&session_a->nfs4_session_cb_seq,
                               memory_order_acquire) == 1);

    /* Simulate two callbacks sent on A; its next sequence is now 3. */
    atomic_store_explicit(&session_a->nfs4_session_cb_seq, 3,
                          memory_order_release);

    /* Switch the client-wide path to B. Its fresh session sequence must start
     * at 1, not inherit A's value. */
    req.session = session_b;
    nfs4_cb_resend_recalls_on_rebind(thread, client, &req);
    CHECK(client->cb_path.cb_client != NULL);
    CHECK(client->cb_path.cb_client->session == session_b);
    CHECK(atomic_load_explicit(&session_a->nfs4_session_cb_seq,
                               memory_order_acquire) == 3);
    CHECK(atomic_load_explicit(&session_b->nfs4_session_cb_seq,
                               memory_order_acquire) == 1);

    /* Advance B, rebuild it again (BIND_CONN_TO_SESSION / BACKCHANNEL_CTL),
     * and verify its sequence survives independently. */
    atomic_store_explicit(&session_b->nfs4_session_cb_seq, 5,
                          memory_order_release);
    nfs4_cb_resend_recalls_on_rebind(thread, client, &req);
    CHECK(atomic_load_explicit(&session_b->nfs4_session_cb_seq,
                               memory_order_acquire) == 5);

    /* Switch back to A: its earlier sequence must also be preserved. */
    req.session = session_a;
    nfs4_cb_resend_recalls_on_rebind(thread, client, &req);
    CHECK(client->cb_path.cb_client->session == session_a);
    CHECK(atomic_load_explicit(&session_a->nfs4_session_cb_seq,
                               memory_order_acquire) == 3);

    /* req.session was set directly, bypassing nfs4_request_set_session's ref
     * accounting (no vfs_thread/VFS state in this test needs the full
     * request-lifetime machinery), so this test drops the session's CALLER
     * reference itself rather than calling nfs4_request_release_sessions. */
    nfs4_assoc_conn_close(thread, &back.conn, &back.ca, NULL, NULL);
    nfs4_session_put_for(session_a, NFS4_REF_CALLER);
    nfs4_session_put_for(session_b, NFS4_REF_CALLER);

    /* Synchronously drains the channel teardown(s) queued above (no event
     * loop is pumped in this test), then retires the per-thread doorbell. */
    nfs4_cb_thread_destroy(thread);
    nfs4_client_table_destroy_unified(&shared->nfs4_shared_clients, NULL, NULL);
    nfs4_client_table_free(&shared->nfs4_shared_clients);
    evpl_mutex_destroy(&shared->cb_threads_lock);
    evpl_destroy(thread->evpl);
    free(thread);
    free(shared);

    printf("PASS\n");
    return 0;
} /* main */
