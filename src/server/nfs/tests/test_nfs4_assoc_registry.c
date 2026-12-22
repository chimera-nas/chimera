// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Unit test for the connection-session association registry core
 * (struct nfs4_assoc, nfs4_assoc_* in nfs4_session.c).  The cases cover bind
 * (no-op, widen, add), the BIND_CONN_TO_SESSION direction mapping (RFC 8881
 * Section 18.34), the refusal guards for a retired session and a closing
 * connection, find, removal, retirement's detach-all and queued removal, the
 * disconnect walk taking a queued association and cancelling its removal,
 * back-channel selection and the per-association reference.
 * The queued removal's lifecycle: it outlives its connection (the walk
 * cancels it), it outlives every other reference on its session, and it is
 * never queued twice.  The lock-free back count SEQUENCE reads agrees with the
 * list after every bind, widen, removal, detach and cancelled queued removal.
 *
 * No network: connections are stand-ins owned by a fake rpc2 thread.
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
#include "nfs4_assoc_test_gate.h"

#define CHECK(cond) do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

/* Referenced from nfs4_callback.c (linked in); never called here. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

static struct chimera_server_nfs_shared *shared;
static struct chimera_server_nfs_thread *thread;
static struct nfs4_session              *sess_a, *sess_b;

/* A stand-in connection with its own association list. */
struct fake_conn {
    struct evpl_rpc2_conn   conn;
    struct nfs4_conn_assocs ca;
};

static void
fake_conn_init(struct fake_conn *fc)
{
    memset(fc, 0, sizeof(*fc));
    fc->conn.thread = thread->rpc2_thread;
    nfs4_conn_assocs_init(&fc->ca);
} /* fake_conn_init */

static uint32_t
refs(struct nfs4_session *s)
{
    return atomic_load_explicit(&s->refcount, memory_order_acquire);
} /* refs */

/* Per-class check: the class counters exist in debug builds only; elsewhere
 * the refcount deltas in the tests are the check. */
#ifndef NDEBUG
#define CHECK_ASSOC_REFS(sess, n) CHECK((sess)->refs_by_kind[NFS4_REF_ASSOC] == (n))
#define CHECK_QUEUE_REFS(sess, n) \
        CHECK((sess)->refs_by_kind[NFS4_REF_ASSOC_QUEUE] == (n))
#else  /* ifndef NDEBUG */
#define CHECK_ASSOC_REFS(sess, n) ((void) 0)
#define CHECK_QUEUE_REFS(sess, n) ((void) 0)
#endif /* ifndef NDEBUG */

/* Entries on the thread's queue of association removals. */
static int
queue_len(void)
{
    struct nfs4_assoc *a;
    int                n = 0;

    evpl_mutex_lock(&thread->cb_recall_lock);
    for (a = thread->cb_assoc_queue; a; a = a->rq_next) {
        CHECK(a->rq_linked && a->queued && a->owner == thread);
        n++;
    }
    evpl_mutex_unlock(&thread->cb_recall_lock);
    return n;
} /* queue_len */

static struct evpl_rpc2_conn *
sel_conn(struct nfs4_session *s)
{
    struct nfs4_assoc_sel sel;

    if (!nfs4_session_assoc_select_back(s, &sel)) {
        return NULL;
    }
    CHECK(sel.owner == thread->rpc2_thread && sel.nfs_thread == thread);
    return sel.conn;
} /* sel_conn */

static void
set_state(
    struct nfs4_session *s,
    uint32_t             st)
{
    atomic_store(&s->state, st);
} /* set_state */

static int   lost_calls;
static void *lost_session;

static void
lost_cb(
    struct nfs4_session *s,
    void                *arg)
{
    (void) arg;
    lost_calls++;
    lost_session = s;
} /* lost_cb */

static enum nfs4_assoc_bind_result
assoc_bind(
    struct fake_conn    *fc,
    struct nfs4_session *s,
    enum nfs4_assoc_dir  dir)
{
    return nfs4_assoc_bind(thread, &fc->conn, &fc->ca, s, dir);
} /* assoc_bind */

static void
counts(
    struct nfs4_session *s,
    uint32_t             fore,
    uint32_t             back,
    uint32_t             both)
{
    uint32_t f, b, o;

    nfs4_session_assoc_counts(s, &f, &b, &o);
    CHECK(f == fore && b == back && o == both);
    /* The lock-free count agrees with the list (the locked variant also
     * aborts if they differ). */
    CHECK(nfs4_session_has_back(s) == (back + both > 0));
    CHECK(nfs4_session_has_back_locked(s) == (back + both > 0));
    CHECK(atomic_load(&s->nfs4_session_back_count) == back + both);
} /* counts */

static void
test_dir_mapping(void)
{
    CHECK(nfs4_assoc_dir_from_bcts(CDFC4_FORE) == NFS4_ASSOC_FORE);
    CHECK(nfs4_assoc_dir_from_bcts(CDFC4_BACK) == NFS4_ASSOC_BACK);
    CHECK(nfs4_assoc_dir_from_bcts(CDFC4_FORE_OR_BOTH) == NFS4_ASSOC_BOTH);
    CHECK(nfs4_assoc_dir_from_bcts(CDFC4_BACK_OR_BOTH) == NFS4_ASSOC_BOTH);
} /* test_dir_mapping */

/* bind: add, no-op, widen; find; refs exact; remove. */
static void
test_bind_noop_widen_add(void)
{
    struct fake_conn   c;
    struct nfs4_assoc *a;
    uint32_t           base_a = refs(sess_a), base_b = refs(sess_b);
    uint64_t           seq = sess_a->nfs4_session_back_seq;

    fake_conn_init(&c);
    CHECK(nfs4_assoc_find(&c.ca, sess_a) == NULL);

    /* New session: adds, one ref. */
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    a = nfs4_assoc_find(&c.ca, sess_a);
    CHECK(a && a->dir == NFS4_ASSOC_FORE && a->back_stamp == 0);
    CHECK(c.ca.count == 1);
    CHECK(refs(sess_a) == base_a + 1);
    CHECK_ASSOC_REFS(sess_a, 1);
    counts(sess_a, 1, 0, 0);

    /* Same pair and direction: no-op (no new object, no new ref). */
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    CHECK(nfs4_assoc_find(&c.ca, sess_a) == a);
    CHECK(c.ca.count == 1 && refs(sess_a) == base_a + 1);
    CHECK(sess_a->nfs4_session_back_seq == seq);

    /* New direction widens the same association; back_stamp set now. */
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    CHECK(nfs4_assoc_find(&c.ca, sess_a) == a);
    CHECK(a->dir == NFS4_ASSOC_BOTH && a->back_stamp == seq + 1);
    CHECK(c.ca.count == 1 && refs(sess_a) == base_a + 1);
    counts(sess_a, 0, 0, 1);

    /* Already BOTH: binding FORE or BACK again changes nothing, the stamp
    * stays (a stamp is set only when it newly becomes a back channel). */
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    CHECK(a->dir == NFS4_ASSOC_BOTH && a->back_stamp == seq + 1);
    CHECK(sess_a->nfs4_session_back_seq == seq + 1);

    /* A different session adds a second association on the same connection. */
    CHECK(assoc_bind(&c, sess_b, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    CHECK(c.ca.count == 2);
    CHECK(nfs4_assoc_find(&c.ca, sess_b) != NULL);
    CHECK(nfs4_assoc_find(&c.ca, sess_b) != a);
    CHECK(refs(sess_b) == base_b + 1);
    CHECK(refs(sess_a) == base_a + 1);
    counts(sess_b, 0, 1, 0);

    /* Remove one: exact refs, the other stays. */
    nfs4_assoc_conn_remove(thread, &c.conn, &c.ca,
                           nfs4_assoc_find(&c.ca, sess_a), NULL, NULL);
    CHECK(nfs4_assoc_find(&c.ca, sess_a) == NULL);
    CHECK(c.ca.count == 1);
    CHECK(refs(sess_a) == base_a && refs(sess_b) == base_b + 1);
    counts(sess_a, 0, 0, 0);
    CHECK(sess_a->nfs4_session_assocs == NULL);

    nfs4_assoc_conn_close(thread, &c.conn, &c.ca, NULL, NULL);
    CHECK(c.ca.count == 0 && c.ca.head == NULL);
    CHECK(refs(sess_b) == base_b);
    CHECK(sess_b->nfs4_session_assocs == NULL);
} /* test_bind_noop_widen_add */

/* Refused when the session is retired, nothing changes. */
static void
test_bind_refused_session_retired(void)
{
    struct fake_conn c;
    uint32_t         base = refs(sess_a);
    uint64_t         seq  = sess_a->nfs4_session_back_seq;

    fake_conn_init(&c);
    atomic_store(&sess_a->state, NFS4_SESSION_RETIRING);
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_SESSION_RETIRED);
    CHECK(c.ca.count == 0 && nfs4_assoc_find(&c.ca, sess_a) == NULL);
    CHECK(sess_a->nfs4_session_assocs == NULL);
    CHECK(sess_a->nfs4_session_back_seq == seq);
    CHECK(refs(sess_a) == base);

    /* An existing association is not widened either. */
    atomic_store(&sess_a->state, NFS4_SESSION_ACTIVE);
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    atomic_store(&sess_a->state, NFS4_SESSION_RETIRING);
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_BACK) ==
          NFS4_ASSOC_BIND_SESSION_RETIRED);
    CHECK(nfs4_assoc_find(&c.ca, sess_a)->dir == NFS4_ASSOC_FORE);
    atomic_store(&sess_a->state, NFS4_SESSION_ACTIVE);

    nfs4_assoc_conn_close(thread, &c.conn, &c.ca, NULL, NULL);
    CHECK(refs(sess_a) == base);
} /* test_bind_refused_session_retired */

/* Refused when the connection is closing. */
static void
test_bind_refused_conn_closing(void)
{
    struct fake_conn c;
    uint32_t         base = refs(sess_a);

    fake_conn_init(&c);
    c.ca.closing = true;
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_CONN_CLOSING);
    CHECK(c.ca.count == 0 && sess_a->nfs4_session_assocs == NULL);
    CHECK(refs(sess_a) == base);

    /* The disconnect walk sets the bit itself, so a bind after it fails. */
    fake_conn_init(&c);
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    nfs4_assoc_conn_close(thread, &c.conn, &c.ca, NULL, NULL);
    CHECK(c.ca.closing);
    CHECK(assoc_bind(&c, sess_b, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_CONN_CLOSING);
    CHECK(c.ca.count == 0 && refs(sess_a) == base);
} /* test_bind_refused_conn_closing */

/* Retirement: detach-all marks queued and queues the removal to the
 * connection's thread, which runs it from its queue. */
static void
test_detach_all_then_queued_removal(void)
{
    struct fake_conn c1, c2;
    uint32_t         base = refs(sess_a);
    bool             had_back;

    fake_conn_init(&c1);
    fake_conn_init(&c2);
    CHECK(assoc_bind(&c1, sess_a, NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_OK);
    CHECK(assoc_bind(&c2, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    CHECK(assoc_bind(&c1, sess_b, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    CHECK(refs(sess_a) == base + 2);
    CHECK(queue_len() == 0);

    /* Nothing queued: the drain does nothing. */
    CHECK(nfs4_assoc_drain_queue(thread) == 0);
    CHECK(c1.ca.count == 2);

    set_state(sess_a, NFS4_SESSION_RETIRING);
    had_back = false;
    CHECK(nfs4_session_assoc_detach_all(sess_a, &had_back) == 2);
    CHECK(had_back);
    CHECK(queue_len() == 2);
    CHECK(sess_a->nfs4_session_assocs == NULL);
    counts(sess_a, 0, 0, 0);
    CHECK(!nfs4_session_has_back(sess_a));
    CHECK(sel_conn(sess_a) == NULL);
    /* Still on the connections' lists; the references moved to the queue. */
    CHECK(nfs4_assoc_find(&c1.ca, sess_a) &&
          nfs4_assoc_find(&c1.ca, sess_a)->queued);
    CHECK(refs(sess_a) == base + 2);
    CHECK_ASSOC_REFS(sess_a, 0);
    CHECK_QUEUE_REFS(sess_a, 2);
    /* Queued at most once: a second detach finds nothing to queue. */
    CHECK(nfs4_session_assoc_detach_all(sess_a, &had_back) == 0);
    CHECK(!had_back);
    CHECK(queue_len() == 2);

    /* The queued removals run on the connections' thread. */
    lost_calls = 0;
    CHECK(nfs4_assoc_drain_queue(thread) == 2);
    CHECK(queue_len() == 0);
    CHECK(nfs4_assoc_find(&c1.ca, sess_a) == NULL);
    CHECK(nfs4_assoc_find(&c2.ca, sess_a) == NULL);
    CHECK(nfs4_assoc_find(&c1.ca, sess_b) != NULL);  /* other session intact */
    CHECK(c1.ca.count == 1 && c2.ca.count == 0);
    CHECK(refs(sess_a) == base);
    CHECK_QUEUE_REFS(sess_a, 0);
    /* Run once only. */
    CHECK(nfs4_assoc_drain_queue(thread) == 0);

    set_state(sess_a, NFS4_SESSION_ACTIVE);
    nfs4_assoc_conn_close(thread, &c1.conn, &c1.ca, lost_cb, NULL);
    nfs4_assoc_conn_close(thread, &c2.conn, &c2.ca, lost_cb, NULL);
    CHECK(lost_calls == 0);
} /* test_detach_all_then_queued_removal */

/* The disconnect walk takes an association still queued and cancels its
 * removal, which then never runs. */
static void
test_walk_takes_queued(void)
{
    struct fake_conn c;
    uint32_t         base   = refs(sess_a);
    uint32_t         base_b = refs(sess_b);

    fake_conn_init(&c);
    CHECK(assoc_bind(&c, sess_a, NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_OK);
    CHECK(assoc_bind(&c, sess_b, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    lost_calls = 0;
    set_state(sess_a, NFS4_SESSION_RETIRING);
    CHECK(nfs4_session_assoc_detach_all(sess_a, NULL) == 1);
    CHECK(queue_len() == 1);
    set_state(sess_a, NFS4_SESSION_ACTIVE);

    nfs4_assoc_conn_close(thread, &c.conn, &c.ca, lost_cb, NULL);
    CHECK(lost_calls == 0);  /* queued back channel: already off the list */
    CHECK(queue_len() == 0);
    CHECK(c.ca.count == 0 && c.ca.head == NULL);
    CHECK(refs(sess_a) == base && refs(sess_b) == base_b);
    CHECK_QUEUE_REFS(sess_a, 0);
    CHECK(sess_a->nfs4_session_assocs == NULL);
    CHECK(sess_b->nfs4_session_assocs == NULL);
    /* The removal that was queued does not run after the walk. */
    CHECK(nfs4_assoc_drain_queue(thread) == 0);
} /* test_walk_takes_queued */

/* The queued removal outlives its connection: the connection closes and its
 * memory (registry included) is freed before the drain, which then finds
 * nothing to touch.  Under a sanitizer a removal that still pointed into the
 * connection would be a use after free. */
static void
test_queued_outlives_conn(void)
{
    struct fake_conn *c1   = malloc(sizeof(*c1));
    struct fake_conn *c2   = malloc(sizeof(*c2));
    uint32_t          base = refs(sess_a);

    CHECK(c1 && c2);
    fake_conn_init(c1);
    fake_conn_init(c2);
    CHECK(assoc_bind(c1, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    CHECK(assoc_bind(c2, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    set_state(sess_a, NFS4_SESSION_RETIRING);
    CHECK(nfs4_session_assoc_detach_all(sess_a, NULL) == 2);
    CHECK(queue_len() == 2);

    /* c1 closes and goes; c2 stays and its removal still runs. */
    nfs4_assoc_conn_close(thread, &c1->conn, &c1->ca, lost_cb, NULL);
    free(c1);
    CHECK(queue_len() == 1);
    CHECK(nfs4_assoc_drain_queue(thread) == 1);
    CHECK(c2->ca.count == 0);
    CHECK(refs(sess_a) == base);
    set_state(sess_a, NFS4_SESSION_ACTIVE);
    nfs4_assoc_conn_close(thread, &c2->conn, &c2->ca, NULL, NULL);
    free(c2);
} /* test_queued_outlives_conn */

/* The queued removal outlives every other reference on its session: retire it
 * through the table (nfs4_session_reclaim_cleanup does the detach and drops
 * the table's reference), drop the caller's, and the queued reference alone keeps the
 * session until the drain frees it. */
static void
test_queued_outlives_session(void)
{
    uint64_t             clientid = (1ULL << 60) | (1ULL << 48) | (1ULL << 24) | 300001;
    const char           owner[]  = "assoc-registry-owner-2";
    struct nfs4_session *s, *list;
    struct fake_conn     c;
    uint8_t              id[NFS4_SESSIONID_SIZE];

    (void) nfs4_client_register(&shared->nfs4_shared_clients, clientid,
                                owner, (int) sizeof(owner) - 1,
                                0xbeefULL, 41, NULL, NULL);
    s = nfs4_create_session(&shared->nfs4_shared_clients, clientid,
                            0, 8, 4096, NULL, NULL, NULL, false);
    CHECK(s);
    memcpy(id, s->nfs4_session_id, sizeof(id));

    fake_conn_init(&c);
    CHECK(assoc_bind(&c, s, NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_OK);
    CHECK(refs(s) == 3);   /* table, caller, association */

    nfs4_destroy_session(&shared->nfs4_shared_clients, id);
    evpl_mutex_lock(&shared->nfs4_shared_clients.nfs4_ct_lock);
    list = nfs4_client_take_reclaimable_locked(&shared->nfs4_shared_clients);
    evpl_mutex_unlock(&shared->nfs4_shared_clients.nfs4_ct_lock);
    CHECK(list == s);
    nfs4_session_reclaim_run(NULL, list);

    /* Detached by the cleanup: queued, the table's reference gone. */
    CHECK(queue_len() == 1);
    CHECK(nfs4_assoc_find(&c.ca, s) && nfs4_assoc_find(&c.ca, s)->queued);
    CHECK(refs(s) == 2);
    CHECK_QUEUE_REFS(s, 1);

    /* A retired session takes no new association, so nothing can be
     * queued for it again. */
    {
        struct fake_conn c2;

        fake_conn_init(&c2);
        CHECK(assoc_bind(&c2, s, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_SESSION_RETIRED);
        CHECK(c2.ca.count == 0);
    }

    nfs4_session_put_for(s, NFS4_REF_CALLER);
    CHECK(refs(s) == 1);
    /* The last reference goes with the removal; a sanitizer reports any later
     * touch of the session. */
    CHECK(nfs4_assoc_drain_queue(thread) == 1);
    CHECK(c.ca.count == 0 && c.ca.head == NULL);
    CHECK(queue_len() == 0);
    nfs4_assoc_conn_close(thread, &c.conn, &c.ca, NULL, NULL);
} /* test_queued_outlives_session */


/* Selection: the latest BACK/BOTH wins, falls back when it goes away. */
static void
test_selection_and_fallback(void)
{
    struct fake_conn c1, c2, c3;
    uint32_t         base = refs(sess_a);
    uint64_t         seq  = sess_a->nfs4_session_back_seq;

    fake_conn_init(&c1);
    fake_conn_init(&c2);
    fake_conn_init(&c3);

    CHECK(sel_conn(sess_a) == NULL);
    CHECK(assoc_bind(&c1, sess_a, NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_OK);
    CHECK(sel_conn(sess_a) == &c1.conn);
    CHECK(assoc_bind(&c2, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    CHECK(sel_conn(sess_a) == &c1.conn); /* FORE never */
    CHECK(assoc_bind(&c3, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    CHECK(sel_conn(sess_a) == &c3.conn); /* newest */

    /* Widening an older FORE association to BACK makes it the newest. */
    CHECK(assoc_bind(&c2, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    CHECK(nfs4_assoc_find(&c2.ca, sess_a)->dir == NFS4_ASSOC_BOTH);
    CHECK(sel_conn(sess_a) == &c2.conn);

    /* Distinct stamps. */
    CHECK(nfs4_assoc_find(&c1.ca, sess_a)->back_stamp == seq + 1);
    CHECK(nfs4_assoc_find(&c3.ca, sess_a)->back_stamp == seq + 2);
    CHECK(nfs4_assoc_find(&c2.ca, sess_a)->back_stamp == seq + 3);
    counts(sess_a, 0, 1, 2);

    /* Closing the newest falls back to the next newest; `lost` not called
     * while a back channel remains. */
    lost_calls = 0;
    nfs4_assoc_conn_close(thread, &c2.conn, &c2.ca, lost_cb, NULL);
    CHECK(lost_calls == 0);
    CHECK(sel_conn(sess_a) == &c3.conn);
    nfs4_assoc_conn_close(thread, &c3.conn, &c3.ca, lost_cb, NULL);
    CHECK(lost_calls == 0);
    CHECK(sel_conn(sess_a) == &c1.conn);

    /* Closing the last back channel reports the loss, once. */
    nfs4_assoc_conn_close(thread, &c1.conn, &c1.ca, lost_cb, NULL);
    CHECK(lost_calls == 1 && lost_session == sess_a);
    CHECK(sel_conn(sess_a) == NULL);
    CHECK(refs(sess_a) == base);
} /* test_selection_and_fallback */

/* The retired-session guard by state: a HYDRATING session links, a
 * RECLAIMABLE one refuses; a refused widen leaves direction and back_stamp alone. */
static void
test_retired_guard_states_and_refused_widen(void)
{
    struct fake_conn   c1, c2;
    struct nfs4_assoc *a;
    uint32_t           base = refs(sess_a);
    uint64_t           seq;

    fake_conn_init(&c1);
    fake_conn_init(&c2);

    set_state(sess_a, NFS4_SESSION_HYDRATING);
    CHECK(assoc_bind(&c1, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    CHECK(refs(sess_a) == base + 1);
    set_state(sess_a, NFS4_SESSION_RECLAIMABLE);
    CHECK(assoc_bind(&c2, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_SESSION_RETIRED);
    CHECK(c2.ca.count == 0 && refs(sess_a) == base + 1);

    /* Refused widen of the existing FORE association. */
    seq = sess_a->nfs4_session_back_seq;
    a   = nfs4_assoc_find(&c1.ca, sess_a);
    CHECK(assoc_bind(&c1, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_SESSION_RETIRED);
    CHECK(a->dir == NFS4_ASSOC_FORE && a->back_stamp == 0);
    CHECK(sess_a->nfs4_session_back_seq == seq);

    set_state(sess_a, NFS4_SESSION_ACTIVE);
    nfs4_assoc_conn_close(thread, &c1.conn, &c1.ca, NULL, NULL);
    CHECK(refs(sess_a) == base);
} /* test_retired_guard_states_and_refused_widen */

static void
test_bad_dir(void)
{
    struct fake_conn c;
    uint32_t         base = refs(sess_a);

    fake_conn_init(&c);
    CHECK(nfs4_assoc_dir_from_bcts(0) == NFS4_ASSOC_DIR_INVALID);
    CHECK(nfs4_assoc_dir_from_bcts(99) == NFS4_ASSOC_DIR_INVALID);
    CHECK(assoc_bind(&c, sess_a, (enum nfs4_assoc_dir) 0) == NFS4_ASSOC_BIND_BAD_DIR);
    CHECK(assoc_bind(&c, sess_a, (enum nfs4_assoc_dir) 4) == NFS4_ASSOC_BIND_BAD_DIR);
    CHECK(c.ca.count == 0 && refs(sess_a) == base);
    CHECK(sess_a->nfs4_session_assocs == NULL);
} /* test_bad_dir */

/* The selection is revalidated on the connection's own list. */
static void
test_still_selected(void)
{
    struct fake_conn      c1, c2;
    struct nfs4_assoc_sel sel;

    fake_conn_init(&c1);
    fake_conn_init(&c2);
    CHECK(assoc_bind(&c1, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    CHECK(nfs4_session_assoc_select_back(sess_a, &sel));
    CHECK(sel.conn == &c1.conn && sel.owner == thread->rpc2_thread);
    CHECK(nfs4_assoc_still_selected(thread, &c1.conn, &c1.ca, sess_a,
                                    sel.back_stamp));
    /* Wrong stamp, wrong connection, not in the list. */
    CHECK(!nfs4_assoc_still_selected(thread, &c1.conn, &c1.ca, sess_a,
                                     sel.back_stamp + 1));
    CHECK(!nfs4_assoc_still_selected(thread, &c2.conn, &c2.ca, sess_a,
                                     sel.back_stamp));

    /* Retirement queued it: no longer selectable. */
    set_state(sess_a, NFS4_SESSION_RETIRING);
    CHECK(nfs4_session_assoc_detach_all(sess_a, NULL) == 1);
    set_state(sess_a, NFS4_SESSION_ACTIVE);
    CHECK(!nfs4_assoc_still_selected(thread, &c1.conn, &c1.ca, sess_a,
                                     sel.back_stamp));
    nfs4_assoc_conn_close(thread, &c1.conn, &c1.ca, NULL, NULL);
    CHECK(!nfs4_assoc_still_selected(thread, &c1.conn, &c1.ca, sess_a,
                                     sel.back_stamp));

    /* A FORE association is never a back selection. */
    CHECK(assoc_bind(&c2, sess_a, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    CHECK(!nfs4_assoc_still_selected(thread, &c2.conn, &c2.ca, sess_a, 0));
    nfs4_assoc_conn_close(thread, &c2.conn, &c2.ca, NULL, NULL);
} /* test_still_selected */

/* `lost` is cancelled when a back channel is bound between the unlink and the
 * call (interleaving driven by the test hook), and not when none is. */
static struct fake_conn *hook_conn;

static void
bind_back_hook(struct nfs4_session *s)
{
    CHECK(assoc_bind(hook_conn, s, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
} /* bind_back_hook */

static void
test_lost_stale(void)
{
    struct fake_conn c1, c2;
    uint32_t         base = refs(sess_a);

    fake_conn_init(&c1);
    fake_conn_init(&c2);

    /* No interleaving: the last back channel's removal reports the loss. */
    CHECK(assoc_bind(&c1, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    lost_calls = 0;
    nfs4_assoc_conn_close(thread, &c1.conn, &c1.ca, lost_cb, NULL);
    CHECK(lost_calls == 1);

    /* A back channel is bound after the unlink: no call. */
    fake_conn_init(&c1);
    CHECK(assoc_bind(&c1, sess_a, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    lost_calls = 0;
    hook_conn  = &c2;
    atomic_store(&chimera_nfs4_assoc_test_gate.window, bind_back_hook);
    nfs4_assoc_conn_close(thread, &c1.conn, &c1.ca, lost_cb, NULL);
    atomic_store(&chimera_nfs4_assoc_test_gate.window, NULL);
    CHECK(lost_calls == 0);
    CHECK(sel_conn(sess_a) == &c2.conn);

    nfs4_assoc_conn_close(thread, &c2.conn, &c2.ca, lost_cb, NULL);
    CHECK(lost_calls == 1);
    CHECK(refs(sess_a) == base);
} /* test_lost_stale */

/* The back count SEQUENCE reads without the lock follows every change to the
 * list: bind, widen, removal, retirement's detach, and the disconnect walk
 * cancelling a queued removal; and the session remembers having had one. */
static void
test_back_count(void)
{
    struct fake_conn     c1, c2, c3;
    struct nfs4_session *s;
    uint64_t             clientid = (1ULL << 60) | (1ULL << 48) |
        (1ULL << 24) | 300000;

    s = nfs4_create_session(&shared->nfs4_shared_clients, clientid,
                            0, 8, 4096, NULL, NULL, NULL, false);
    CHECK(s);
    fake_conn_init(&c1);
    fake_conn_init(&c2);
    fake_conn_init(&c3);

    counts(s, 0, 0, 0);
    CHECK(!nfs4_session_back_ever(s));

    /* Fore only: no back channel, and none ever. */
    CHECK(assoc_bind(&c1, s, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    counts(s, 1, 0, 0);
    CHECK(!nfs4_session_back_ever(s));

    /* Widen fore to both: counted once; widening again does not count. */
    CHECK(assoc_bind(&c1, s, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    counts(s, 0, 0, 1);
    CHECK(nfs4_session_back_ever(s));
    CHECK(assoc_bind(&c1, s, NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_OK);
    counts(s, 0, 0, 1);

    /* Add a back and a fore. */
    CHECK(assoc_bind(&c2, s, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    CHECK(assoc_bind(&c3, s, NFS4_ASSOC_FORE) == NFS4_ASSOC_BIND_OK);
    counts(s, 1, 1, 1);

    /* Remove one back, then the fore: the count follows the backs only. */
    nfs4_assoc_conn_close(thread, &c2.conn, &c2.ca, NULL, NULL);
    counts(s, 1, 0, 1);
    nfs4_assoc_conn_close(thread, &c3.conn, &c3.ca, NULL, NULL);
    counts(s, 0, 0, 1);

    /* Remove the last back: none left, but the session had one. */
    nfs4_assoc_conn_close(thread, &c1.conn, &c1.ca, NULL, NULL);
    counts(s, 0, 0, 0);
    CHECK(nfs4_session_back_ever(s));

    /* Detach at retirement takes the backs out of the count at once; the
     * walk that then cancels the queued removal does not count them again. */
    fake_conn_init(&c1);
    fake_conn_init(&c2);
    CHECK(assoc_bind(&c1, s, NFS4_ASSOC_BOTH) == NFS4_ASSOC_BIND_OK);
    CHECK(assoc_bind(&c2, s, NFS4_ASSOC_BACK) == NFS4_ASSOC_BIND_OK);
    counts(s, 0, 1, 1);
    set_state(s, NFS4_SESSION_RETIRING);
    CHECK(nfs4_session_assoc_detach_all(s, NULL) == 2);
    counts(s, 0, 0, 0);
    nfs4_assoc_conn_close(thread, &c1.conn, &c1.ca, NULL, NULL);
    counts(s, 0, 0, 0);
    CHECK(queue_len() == 1);
    CHECK(nfs4_assoc_drain_queue(thread) == 1);
    counts(s, 0, 0, 0);
    nfs4_assoc_conn_close(thread, &c2.conn, &c2.ca, NULL, NULL);
    set_state(s, NFS4_SESSION_ACTIVE);

    nfs4_session_put_for(s, NFS4_REF_CALLER);
} /* test_back_count */

int
main(void)
{
    uint64_t   clientid = (1ULL << 60) | (1ULL << 48) | (1ULL << 24) | 300000;
    const char owner[]  = "assoc-registry-owner";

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
    sess_a = nfs4_create_session(&shared->nfs4_shared_clients, clientid,
                                 0, 8, 4096, NULL, NULL, NULL, false);
    sess_b = nfs4_create_session(&shared->nfs4_shared_clients, clientid,
                                 0, 8, 4096, NULL, NULL, NULL, false);
    CHECK(sess_a && sess_b);

    test_dir_mapping();
    test_bind_noop_widen_add();
    test_bind_refused_session_retired();
    test_bind_refused_conn_closing();
    test_retired_guard_states_and_refused_widen();
    test_bad_dir();
    test_still_selected();
    test_lost_stale();
    test_detach_all_then_queued_removal();
    test_walk_takes_queued();
    test_queued_outlives_conn();
    test_queued_outlives_session();
    test_selection_and_fallback();
    test_back_count();

    /* Every association is gone: only the table and caller references remain
     * (the reference check aborts on any imbalance in a debug build). */
    nfs4_session_refs_check(sess_a, "test_nfs4_assoc_registry");
    nfs4_session_refs_check(sess_b, "test_nfs4_assoc_registry");
    CHECK(refs(sess_a) == 2 && refs(sess_b) == 2);
    CHECK_ASSOC_REFS(sess_a, 0);
    CHECK_ASSOC_REFS(sess_b, 0);

    nfs4_session_put_for(sess_a, NFS4_REF_CALLER);
    nfs4_session_put_for(sess_b, NFS4_REF_CALLER);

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
