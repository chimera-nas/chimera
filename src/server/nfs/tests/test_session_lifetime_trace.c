// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Replays one Quint trace of the session lifetime model (the nfssession family
 * in ext/specs) against the real session code.  The model is one session and two requests that use it: the
 * session has a lifecycle state, a count of admitted work and a reference
 * count, and each request moves through referenced / counted / admitted /
 * refused / ended / released.  Every state of the trace is compared with the
 * session after the matching real operation:
 *
 *     lifecycle state   nfs4_session_state()
 *     admitted count    session->admitted
 *     reference count   session->refcount
 *     table membership  nfs4_session_lookup()
 *     freed             the table's per-state session counts are all zero
 *
 * and each admission outcome (admitted, refused, and with which status) is
 * compared with what nfs4_session_admit() returned.  Freed memory that is used
 * afterwards is reported by ASan, so run it from a sanitizer build.
 *
 * Action mapping (model action -> real operation):
 *
 *   take_ref(r)        nfs4_session_lookup() while the session is in the
 *                      table, otherwise nfs4_session_get() on the reference
 *                      the connection cache holds; either is the request's own
 *                      reference.
 *   admit_count(r)     NO REAL OPERATION.  The model splits admission into
 *                      "increment the count" and "read the state"; the real
 *                      nfs4_session_admit() does both in one call and exposes
 *                      nothing between them.  The request is only marked
 *                      pending here.  See "pending admissions" below.
 *   admit_check(r)     nfs4_session_admit(); its status must be NFS4_OK when
 *                      the model admits, and NFS4ERR_DELAY (hydrating) or
 *                      NFS4ERR_BADSESSION (retiring or later) when it refuses.
 *   end_compound(r)    nfs4_session_unadmit().
 *   release(r)         nfs4_session_put() of the request's reference.
 *   retire             nfs4_destroy_session().  The session is not reclaimed
 *                      here: with nothing admitted it is parked on the table's
 *                      reclaim list, which a later step drains.
 *   retire_check       NO REAL OPERATION.  The model's retirement is two
 *                      steps (unhash and switch to RETIRING, then read the
 *                      admitted count); nfs4_destroy_session() does both under
 *                      the table lock.  See "retirement is one call" below.
 *   reclaim_cleanup    the table's reclaim list is drained the way
 *                      DESTROY_SESSION and the lease sweep drain it, which
 *                      runs the cleanup and drops the table's reference.
 *                      The list is drained after every step in which the
 *                      model's table reference goes, a no-op when nothing is
 *                      parked.
 *   unbind_conn        nfs4_session_put() of the reference the connection
 *                      cache holds (the one nfs4_create_session returned).
 *   finish_hydration   nfs4_session_hydrate_done() whenever the model's
 *                      restore completes, which can be after the retire; the
 *                      real session stays retired then.
 *
 * Reference classes (nfs4_session_ref_kind): this test holds the connection's
 * reference and every request's reference in its own variables, so it names
 * all of them NFS4_REF_CALLER; the exactness check at retire and cleanup still
 * compares refcount with the sum.
 *
 * Where the real session differs from the model, on purpose:
 *
 *   pending admissions  A request between admit_count and admit_check is
 *                       counted by the model and by nothing real.  So the real
 *                       admitted count is the number of requests the model has
 *                       ADMITTED (not merely counted), and a model session
 *                       that is RETIRING only because of counted requests is
 *                       already RECLAIMABLE in the real session.  The
 *                       interleaving itself (a retire landing between the two
 *                       halves) cannot be driven through any interface; the
 *                       session lifetime probe's race checks exercise it
 *                       without a guarantee of landing in the window.  A trace
 *                       that has it replays as a request refused after the
 *                       retire, so the path where the back-out completes the
 *                       retirement is not reached from here.
 *   retirement is one  The model unhashes the session and reads the admitted
 *   call                count in two steps, with the last unadmit or back-out
 *                       free to land between them.  nfs4_destroy_session()
 *                       takes both under the table lock, so that interleaving
 *                       cannot be driven, and the server can be a step ahead
 *                       of the model: a compound that ends between the
 *                       model's retire and retire_check completes the real
 *                       retirement and runs the cleanup at once, dropping the
 *                       table's reference while the model still owes it.  So
 *                       the real reference count is the model's less the
 *                       table's reference once the real cleanup has run
 *                       (tracked here as real_table_ref), and when that leaves
 *                       no reference the real session is expected to be freed
 *                       while the model still holds the owed one.  The test
 *                       does not touch the session after that.
 *
 * Usage: test_session_lifetime_trace <trace.itf.json>
 */

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <jansson.h>

#include "common/logging.h"
#include "nfs_common.h"
#include "nfs4_session.h"

#define NREQ      2
#define MAXSTATES 64

#define CHECK(cond) do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

/* nfs4_callback.c references this from nfs4_cb_null_complete, which this test
 * never reaches; stub it to satisfy the link. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

enum model_state {
    M_HYDRATING,
    M_ACTIVE,
    M_RETIRING,
    M_RECLAIMABLE,
    M_FREED
};

enum phase {
    P_IDLE,
    P_REFERENCED,
    P_COUNTED,
    P_ADMITTED,
    P_ENDED,
    P_REFUSED,
    P_RELEASED
};

static const char *const state_names[] = {
    "HYDRATING", "ACTIVE", "RETIRING", "RECLAIMABLE", "FREED"
};

static const char *const phase_names[] = {
    "idle", "referenced", "counted", "admitted", "ended", "refused", "released"
};

/* One state of the trace. */
struct mstate {
    enum model_state state;
    int64_t          refs;
    int64_t          admitted;
    bool             in_table;
    bool             conn_bound;
    bool             table_ref;
    bool             retire_pending;
    bool             restore_done;
    enum phase       phase[NREQ];
    bool             holds_ref[NREQ];
};

static json_t *
trace_var(
    json_t     *state,
    const char *name)
{
    const char *key;
    json_t     *val;
    size_t      nlen = strlen(name);

    json_object_foreach(state, key, val)
    {
        size_t klen = strlen(key);

        if (klen > nlen + 1 && strcmp(key + klen - nlen, name) == 0 &&
            key[klen - nlen - 1] == ':') {
            return val;
        }
    }
    fprintf(stderr, "trace has no variable %s\n", name);
    exit(2);
} /* trace_var */

static int64_t
trace_int(json_t *v)
{
    json_t *big = json_object_get(v, "#bigint");

    CHECK(big && json_is_string(big));
    return strtoll(json_string_value(big), NULL, 10);
} /* trace_int */

static int
lookup_name(
    const char *const *names,
    int                n,
    const char        *s)
{
    for (int i = 0; i < n; i++) {
        if (strcmp(names[i], s) == 0) {
            return i;
        }
    }
    fprintf(stderr, "unknown name %s in trace\n", s);
    exit(2);
} /* lookup_name */

/* The model's per-request maps are keyed by the request number 1..NREQ. */
static json_t *
trace_map_get(
    json_t *map,
    int     req)
{
    json_t *entries = json_object_get(map, "#map");
    size_t  i;
    json_t *pair;

    CHECK(entries);
    json_array_foreach(entries, i, pair)
    {
        if (trace_int(json_array_get(pair, 0)) == req) {
            return json_array_get(pair, 1);
        }
    }
    fprintf(stderr, "request %d missing from a trace map\n", req);
    exit(2);
} /* trace_map_get */

static void
parse_state(
    json_t        *js,
    struct mstate *m)
{
    json_t *phase = trace_var(js, "phase");
    json_t *holds = trace_var(js, "holds_ref");

    m->state = lookup_name(state_names, 5,
                           json_string_value(trace_var(js, "session_state")));
    m->refs           = trace_int(trace_var(js, "refs"));
    m->admitted       = trace_int(trace_var(js, "admitted"));
    m->in_table       = json_is_true(trace_var(js, "in_table"));
    m->conn_bound     = json_is_true(trace_var(js, "conn_bound"));
    m->table_ref      = json_is_true(trace_var(js, "table_ref"));
    m->retire_pending = json_is_true(trace_var(js, "retire_pending"));
    m->restore_done   = json_is_true(trace_var(js, "restore_done"));
    for (int r = 0; r < NREQ; r++) {
        m->phase[r] = lookup_name(phase_names, 7,
                                  json_string_value(trace_map_get(phase, r + 1)));
        m->holds_ref[r] = json_is_true(trace_map_get(holds, r + 1));
    }
} /* parse_state */

/* ---- the real session ---------------------------------------------------- */

static struct nfs4_client_table table;
static struct nfs4_session     *sess;             /* valid until the model frees it */
static struct nfs4_session     *held[NREQ];       /* each request's reference */
static uint8_t                  sessionid[NFS4_SESSIONID_SIZE];
static int                      step_no;
static bool                     real_table_ref;   /* the cleanup has not run */
static bool                     sess_alive;       /* sess may be touched */

#define FAIL(...) do { \
            fprintf(stderr, "step %d: ", step_no); \
            fprintf(stderr, __VA_ARGS__); \
            fprintf(stderr, "\n"); \
            exit(1); \
} while (0)

static void
build_session(bool hydrating)
{
    static const uint8_t owner[] = "owner-trace";
    uint8_t              restore[NFS4_SESSIONID_SIZE];
    uint64_t             clientid;

    nfs4_client_table_init(&table);
    /* Client IDs come from the allocator in the server; the test supplies a
     * Type 1 / Version 0 one (node 1, instance 0, generation 1, sequence 1). */
    clientid = nfs4_client_register(&table, 0x1001000001000001ULL, owner,
                                    (int) sizeof(owner) - 1,
                                    0xdeadbeefULL, 41, NULL, NULL);
    CHECK(clientid != 0);

    memset(restore, 0x5a, sizeof(restore));
    sess = nfs4_create_session(&table, clientid, 0, 4, 4096, NULL, NULL,
                               hydrating ? restore : NULL, false);
    CHECK(sess != NULL);
    memcpy(sessionid, sess->nfs4_session_id, sizeof(sessionid));
    real_table_ref = true;
    sess_alive     = true;
} /* build_session */

static void
drain_reclaim_list(void)
{
    struct nfs4_session *list;

    evpl_mutex_lock(&table.nfs4_ct_lock);
    list = nfs4_client_take_reclaimable_locked(&table);
    evpl_mutex_unlock(&table.nfs4_ct_lock);
    if (list) {
        real_table_ref = false;
    }
    nfs4_session_reclaim_run(NULL, list);
} /* drain_reclaim_list */

static int64_t
live_sessions(void)
{
    int64_t n = 0;

    for (int i = 0; i < 4; i++) {
        n += atomic_load(&table.nfs4_ct_state_count[i]);
    }
    return n;
} /* live_sessions */

/* The real lifecycle state the model state stands for (see "pending
 * admissions" at the top). */
static enum model_state
expected_real_state(const struct mstate *m)
{
    if (m->state == M_RETIRING) {
        int admitted = 0;

        for (int r = 0; r < NREQ; r++) {
            admitted += m->phase[r] == P_ADMITTED;
        }
        if (admitted == 0) {
            return M_RECLAIMABLE;
        }
    }
    return m->state;
} /* expected_real_state */

static enum model_state
real_state(void)
{
    switch (nfs4_session_state(sess)) {
        case NFS4_SESSION_HYDRATING:
            return M_HYDRATING;
        case NFS4_SESSION_ACTIVE:
            return M_ACTIVE;
        case NFS4_SESSION_RETIRING:
            return M_RETIRING;
        default:
            return M_RECLAIMABLE;
    } /* switch */
} /* real_state */

static void
compare(const struct mstate *m)
{
    struct nfs4_session *found;
    enum model_state     exp      = expected_real_state(m);
    int                  admitted = 0;

    int64_t              expect_refs = m->refs - (m->table_ref ? 1 : 0) +
        (real_table_ref ? 1 : 0);

    if (m->state == M_FREED || expect_refs == 0) {
        /* Freed in the model, or the real session has dropped its last
         * reference ahead of the model (see "retirement is one call"). */
        sess_alive = false;
        if (live_sessions() != 0) {
            FAIL("session freed (model %s, real refs expected %lld), "
                 "%lld still live", state_names[m->state],
                 (long long) expect_refs, (long long) live_sessions());
        }
        return;
    }

    if (live_sessions() != 1) {
        FAIL("model session is alive, %lld sessions live (freed too early?)",
             (long long) live_sessions());
    }

    if (real_state() != exp) {
        FAIL("state: model %s (real expected %s), real %s",
             state_names[m->state], state_names[exp], state_names[real_state()]);
    }
    if (atomic_load(&table.nfs4_ct_state_count[nfs4_session_state(sess)]) != 1) {
        FAIL("per-state count does not follow the session's state");
    }

    for (int r = 0; r < NREQ; r++) {
        admitted += m->phase[r] == P_ADMITTED;
    }
    if ((int64_t) atomic_load(&sess->admitted) != admitted) {
        FAIL("admitted: expected %d (requests the model has admitted), real %u",
             admitted, atomic_load(&sess->admitted));
    }

    if ((int64_t) atomic_load(&sess->refcount) != expect_refs) {
        FAIL("refs: model %lld, real expected %lld, real %u",
             (long long) m->refs, (long long) expect_refs,
             atomic_load(&sess->refcount));
    }

    found = nfs4_session_lookup(&table, sessionid);
    if (m->in_table != (found != NULL)) {
        FAIL("table membership: model %d, lookup %s", m->in_table,
             found ? "found it" : "did not find it");
    }
    if (found) {
        nfs4_session_put_for(found, NFS4_REF_CALLER);
    }
} /* compare */

/* An admission, back-out or unadmit on a RETIRING session may bring the
 * admitted count to zero and run the cleanup itself, dropping the table's
 * reference.  The request holds its own reference, so the session is still
 * there to read. */
static void
note_inline_cleanup(enum model_state before)
{
    if (before == M_RETIRING && real_state() != M_RETIRING) {
        real_table_ref = false;
    }
} /* note_inline_cleanup */

/* Apply the one model action that turns `a` into `b`, to the real session. */
static void
apply(
    const struct mstate *a,
    const struct mstate *b)
{
    int changed = -1;

    for (int r = 0; r < NREQ; r++) {
        if (a->phase[r] != b->phase[r]) {
            CHECK(changed < 0);
            changed = r;
        }
    }

    if (changed >= 0) {
        int        r = changed;
        enum phase from = a->phase[r], to = b->phase[r];

        if (from == P_IDLE && to == P_REFERENCED) {
            /* take_ref */
            if (a->in_table) {
                held[r] = nfs4_session_lookup(&table, sessionid);
                if (!held[r]) {
                    FAIL("take_ref(%d): the session is in the table but lookup "
                         "did not find it", r + 1);
                }
            } else {
                CHECK(a->conn_bound);
                nfs4_session_get_for(sess, NFS4_REF_CALLER);
                held[r] = sess;
            }
        } else if (from == P_REFERENCED && to == P_COUNTED) {
            /* admit_count: no real operation; see the header. */
        } else if (from == P_COUNTED && (to == P_ADMITTED || to == P_REFUSED)) {
            /* admit_check */
            nfsstat4         expect = to == P_ADMITTED ? NFS4_OK :
                (a->state == M_HYDRATING ? NFS4ERR_DELAY : NFS4ERR_BADSESSION);
            enum model_state before = real_state();
            nfsstat4         got    = nfs4_session_admit(NULL, held[r]);

            if (got != expect) {
                FAIL("admit_check(%d): model %s, expected status %u, got %u",
                     r + 1, phase_names[to], expect, got);
            }
            note_inline_cleanup(before);
        } else if (from == P_ADMITTED && to == P_ENDED) {
            /* end_compound */
            enum model_state before = real_state();

            nfs4_session_unadmit(NULL, held[r]);
            note_inline_cleanup(before);
        } else if ((from == P_REFERENCED || from == P_ENDED ||
                    from == P_REFUSED) && to == P_RELEASED) {
            /* release */
            struct nfs4_session *s = held[r];

            held[r] = NULL;
            nfs4_session_put_for(s, NFS4_REF_CALLER);
        } else {
            fprintf(stderr, "step %d: no mapping for request %d %s -> %s\n",
                    step_no, r + 1, phase_names[from], phase_names[to]);
            exit(2);
        }
    } else if (a->in_table && !b->in_table) {
        /* retire: the unhash and the read of the admitted count together */
        nfs4_destroy_session(&table, sessionid);
    } else if (a->retire_pending && !b->retire_pending) {
        /* retire_check: no real operation; see the header. */
    } else if (a->conn_bound && !b->conn_bound) {
        /* unbind_conn */
        nfs4_session_put_for(sess, NFS4_REF_CALLER);
    } else if (!a->restore_done && b->restore_done) {
        /* finish_hydration: nothing is left to restore into once the real
         * session has been freed ahead of the model. */
        if (sess_alive) {
            nfs4_session_hydrate_done(sess);
        }
    } else if (a->table_ref && !b->table_ref) {
        /* reclaim_cleanup: drained below */
    } else {
        fprintf(stderr, "step %d: no mapping for this model step\n", step_no);
        exit(2);
    }

    /* The model's cleanup has run: drain what the real session parked.  A
     * no-op when the real cleanup already ran, as it does when the server is
     * a step ahead. */
    if (a->table_ref && !b->table_ref) {
        drain_reclaim_list();
    }
} /* apply */

int
main(
    int   argc,
    char *argv[])
{
    json_error_t  err;
    json_t       *root, *states;
    struct mstate m[MAXSTATES];
    size_t        n;

    if (argc != 2) {
        fprintf(stderr, "usage: %s trace.itf.json\n", argv[0]);
        return 2;
    }

    chimera_log_init();

    root = json_load_file(argv[1], 0, &err);
    if (!root) {
        fprintf(stderr, "%s: %s (line %d)\n", argv[1], err.text, err.line);
        return 2;
    }
    states = json_object_get(root, "states");
    n      = states ? json_array_size(states) : 0;
    if (n < 2 || n > MAXSTATES) {
        fprintf(stderr, "%s: unexpected number of states %zu\n", argv[1], n);
        return 2;
    }
    for (size_t i = 0; i < n; i++) {
        parse_state(json_array_get(states, i), &m[i]);
    }

    CHECK(m[0].state == M_HYDRATING || m[0].state == M_ACTIVE);
    build_session(m[0].state == M_HYDRATING);
    step_no = 0;
    compare(&m[0]);

    for (size_t i = 1; i < n; i++) {
        step_no = (int) i;
        apply(&m[i - 1], &m[i]);
        compare(&m[i]);
    }

    for (int r = 0; r < NREQ; r++) {
        CHECK(held[r] == NULL);
    }

    /* The model frees the session, so the table holds nothing but the client. */
    nfs4_client_table_destroy_unified(&table, NULL, NULL);
    nfs4_client_table_free(&table);
    json_decref(root);

    printf("ok: %s, %zu states\n", argv[1], n);
    return 0;
} /* main */
