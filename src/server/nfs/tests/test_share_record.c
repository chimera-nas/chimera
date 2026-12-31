// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/* NFSv4 OPEN and I/O share-record tests against a share-capable test backend.
 * The backend and VFS harness come from vfs_claim_record_test.c; this test
 * drives the real NFSv4 OPEN install path, OPEN_DOWNGRADE, CLONE and COPY. */

#ifdef __GNUC__
#pragma GCC diagnostic ignored "-Wunused-function"
#endif /* ifdef __GNUC__ */
#include "common/thread.h"

#define main vfs_record_test_main
#include "vfs/tests/vfs_claim_record_test.c"
#undef main

#include "nfs4_state.h"
#include "nfs4_stateid.h"
#include "nfs4_status.h"
#include "nfs4_callback.h"
#include "nfs4_cb.h"
#include "nfs4_lease.h"
#include "nfs_common.h"
#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "server/server.h"
#include "server/protocol.h"

#ifdef __linux__
/* ---- allocation failure -------------------------------------------------- */

/* calloc is interposed for the whole test program so that a test can make the
 * calling thread's allocations fail.  Other threads are not affected. */
enum calloc_fault {
    CALLOC_OK,
    CALLOC_FAIL_ALL,
    CALLOC_FAIL_NTH,  /* only the calloc_arg-th call from now */
    CALLOC_FAIL_SIZE, /* every request of calloc_arg bytes */
};

static __thread enum calloc_fault calloc_fault;
static __thread size_t            calloc_arg;
static __thread size_t            calloc_failed_size;
static void                      *(*volatile real_malloc)(
    size_t) = malloc;

SYMBOL_EXPORT void *
calloc(
    size_t n,
    size_t size)
{
    size_t bytes = n * size;
    void  *p;

    if (size && n > SIZE_MAX / size) {
        return NULL;
    }
    if (calloc_fault == CALLOC_FAIL_ALL ||
        (calloc_fault == CALLOC_FAIL_NTH && --calloc_arg == 0) ||
        (calloc_fault == CALLOC_FAIL_SIZE && bytes == calloc_arg)) {
        calloc_failed_size = bytes;
        return NULL;
    }
    /* Through a volatile pointer: the compiler must not turn this pair back
     * into a call to calloc. */
    p = real_malloc(bytes);
    if (p) {
        memset(p, 0, bytes);
    }
    return p;
} /* calloc */
#endif /* ifdef __linux__ */

#define CAPS_SESSION_ONLY ((vfs_memfs.capabilities & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_AGGREGATE) | \
                           CHIMERA_VFS_CAP_CLAIM_SESSION)

static struct chimera_server_nfs_shared test_shared;
static struct chimera_server_config    *share_config;

struct share_rig {
    struct env                      *env;
    struct chimera_server_nfs_thread thread;
    struct nfs4_session              session;
    struct nfs_client               *client;
};

static void
rig_resume_cb(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
    struct chimera_server_nfs_thread *thread =
        container_of(doorbell, struct chimera_server_nfs_thread, cb_doorbell);

    (void) evpl;
    nfs4_cb_drain_resume_queue(thread);
} /* rig_resume_cb */

static void
share_rig_open(
    struct share_rig *rig,
    struct env       *env,
    bool              delegations)
{
    memset(rig, 0, sizeof(*rig));
    rig->env = env;
    nfs_state_table_init(&test_shared.nfs4_state_table, 1);
    if (!share_config) {
        share_config = chimera_server_config_init();
    }
    chimera_server_config_set_nfs4_delegations(share_config, delegations);
    test_shared.config = share_config;

    rig->thread.shared     = &test_shared;
    rig->thread.vfs        = env->vfs;
    rig->thread.vfs_thread = env->thread;
    rig->thread.evpl       = env->evpl;
    rig->thread.active     = 1;
    evpl_mutex_init(&rig->thread.cb_recall_lock, NULL);
    evpl_add_doorbell(env->evpl, &rig->thread.cb_doorbell, rig_resume_cb);

    rig->client                 = nfs_client_alloc(1, "share-rig", 9, 5, 1);
    rig->session.client_unified = rig->client;
} /* share_rig_open */

static void
share_rig_close(struct share_rig *rig)
{
    if (rig->client) {
        nfs_client_destroy(rig->client, &test_shared.nfs4_state_table,
                           rig->env->thread, true);
        rig->client = NULL;
    }
    nfs_state_table_free(&test_shared.nfs4_state_table, rig->env->thread);
    evpl_remove_doorbell(rig->env->evpl, &rig->thread.cb_doorbell);
    evpl_mutex_destroy(&rig->thread.cb_recall_lock);
} /* share_rig_close */

static bool
share_queue_idle(struct env *env)
{
    bool idle;

    evpl_mutex_lock(&env->file->lock);
    idle = env->file->bl_share_head == NULL && env->file->bl_share_active == NULL &&
        env->file->bl_share_retries == 0;
    evpl_mutex_unlock(&env->file->lock);
    return idle;
} /* share_queue_idle */

static void
finish_rig(
    struct share_rig *rig,
    struct env       *env)
{
    share_rig_close(rig);
    /* Let any share release queued by state cleanup reach the backend before
     * env_close unmounts and makes its handle stale. */
    WAIT_FOR(env->evpl, share_queue_idle(env), "the share queue to drain");
    quiesce(env);
    env_close(env);
} /* finish_rig */

struct ref_result {
    int                             done;
    struct chimera_vfs_open_handle *handle;
};

static void
ref_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct ref_result *r = private_data;

    CHECK(error_code == CHIMERA_VFS_OK, "the extra reference opens");
    r->handle = oh;
    r->done   = 1;
} /* ref_cb */

static struct chimera_vfs_open_handle *
open_ref(struct env *env)
{
    struct ref_result r = { 0 };

    chimera_vfs_open_fh(env->thread, &env->cred, env->fh, env->fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, ref_cb, &r);
    WAIT_FOR(env->evpl, r.done, "the extra reference");
    return r.handle;
} /* open_ref */

/* One request with its own compound, operation and XDR buffer, so two OPENs
 * can be in flight together. */
struct orex {
    struct nfs_request        req;
    struct COMPOUND4args      args;
    struct nfs_argop4         argop;
    struct nfs_resop4         resop;
    uint8_t                   owner[16];
    xdr_dbuf                 *dbuf;
    struct evpl_rpc2_encoding encoding;
};

static void
orex_base(
    struct orex      *ex,
    struct share_rig *rig)
{
    memset(ex, 0, sizeof(*ex));
    ex->dbuf                          = xdr_dbuf_alloc(65536);
    ex->encoding.dbuf                 = ex->dbuf;
    ex->args.argarray                 = &ex->argop;
    ex->args.num_argarray             = 1;
    ex->req.res_compound.resarray     = &ex->resop;
    ex->req.res_compound.num_resarray = 1;
    ex->req.thread                    = &rig->thread;
    ex->req.session                   = &rig->session;
    ex->req.args_compound             = &ex->args;
    ex->req.cred                      = rig->env->cred;
    ex->req.encoding                  = &ex->encoding;
    ex->req.minorversion              = 1;
    ex->req.index                     = 0;
} /* orex_base */

static void
orex_free(struct orex *ex)
{
    if (ex->dbuf) {
        xdr_dbuf_free(ex->dbuf);
        ex->dbuf = NULL;
    }
} /* orex_free */

/* Not an NFS status: the request has not answered yet. */
#define NO_REPLY 0x7fffffff

static void
orex_open(
    struct orex      *ex,
    struct share_rig *rig,
    const char       *owner,
    uint32_t          access,
    uint32_t          deny,
    uint32_t          claim)
{
    struct OPEN4args *a;

    orex_base(ex, rig);
    ex->argop.argop = OP_OPEN;
    a               = &ex->argop.opopen;
    memcpy(ex->owner, owner, strlen(owner));
    a->share_access           = access;
    a->share_deny             = deny;
    a->owner.owner.data       = ex->owner;
    a->owner.owner.len        = (uint32_t) strlen(owner);
    a->claim.claim            = claim;
    ex->req.handle            = open_ref(rig->env);
    ex->req.open_cover_handle = open_ref(rig->env);
    rig->thread.again         = 0;
} /* orex_open */

static void
wait_reply(struct share_rig *rig)
{
    WAIT_FOR(rig->env->evpl, rig->thread.again != 0, "the request to answer");
} /* wait_reply */

static bool
has_open_state(
    struct share_rig *rig,
    struct env       *env)
{
    return nfs_client_has_open_state_for_fh(rig->client, env->fh, env->fh_len);
} /* has_open_state */

static uint32_t
claims_held_on(struct env *env)
{
    uint32_t n = 0;
    int      i;

    evpl_mutex_lock(&env->file->lock);
    for (i = 0; i < CHIMERA_CLAIM_CLASS_COUNT; i++) {
        struct chimera_vfs_claim *c;

        for (c = env->file->claims[i]; c; c = c->next) {
            n++;
        }
    }
    evpl_mutex_unlock(&env->file->lock);
    return n;
} /* claims_held_on */

static struct nfs_open_state *
find_state(
    struct share_rig *rig,
    const char       *owner)
{
    struct nfs_open_owner *oo;
    struct nfs_open_state *st;
    bool                   created = false;

    oo = nfs_open_owner_find_or_create(rig->client, owner, strlen(owner),
                                       &created);
    st = nfs_open_owner_find_state(oo, rig->env->fh, (uint16_t) rig->env->fh_len);
    nfs_open_owner_put(oo);
    return st;
} /* find_state */

static void
release_state(
    struct share_rig      *rig,
    struct nfs_open_state *st)
{
    nfs_state_table_release(&test_shared.nfs4_state_table, st,
                            NFS4_SLOT_TYPE_OPEN, rig->env->thread);
} /* release_state */

static void
set_arb_refuse(uint8_t klass)
{
    evpl_mutex_lock(&arb.lock);
    arb.refuse = 1 << klass;
    evpl_mutex_unlock(&arb.lock);
} /* set_arb_refuse */

static void
set_arb_wait(uint8_t klass)
{
    evpl_mutex_lock(&arb.lock);
    arb.wait_on = 1 << klass;
    evpl_mutex_unlock(&arb.lock);
} /* set_arb_wait */

static void
clear_arb_faults(void)
{
    evpl_mutex_lock(&arb.lock);
    arb.refuse  = 0;
    arb.wait_on = 0;
    arb.fail    = 0;
    evpl_mutex_unlock(&arb.lock);
} /* clear_arb_faults */

/* ---- OPEN admission and the pending path ------------------------------- */

static void
test_open_share_refused_and_waiting_leave_nothing(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    const uint32_t   R = OPEN4_SHARE_ACCESS_READ;

    fprintf(stderr, "\ntest_open_share_refused_and_waiting_leave_nothing\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    set_arb_refuse(CHIMERA_VFS_CLAIM_KLASS_SHARE);
    orex_open(&ex, &rig, "o", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4ERR_SHARE_DENIED,
          "a refused share record answers SHARE_DENIED");
    CHECK(!has_open_state(&rig, &env), "the refused OPEN installed no state");
    CHECK(claims_held_on(&env) == 0, "and left no share claim");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
          "and left no backend share record");
    orex_free(&ex);

    clear_arb_faults();
    set_arb_wait(CHIMERA_VFS_CLAIM_KLASS_SHARE);
    orex_open(&ex, &rig, "w", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4ERR_DELAY,
          "a waiting share record answers DELAY");
    CHECK(!has_open_state(&rig, &env), "the waiting OPEN installed no state");
    CHECK(claims_held_on(&env) == 0, "and left no share claim");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
          "and left no backend share record");
    orex_free(&ex);

    clear_arb_faults();
    finish_rig(&rig, &env);
} /* test_open_share_refused_and_waiting_leave_nothing */

static void
test_open_share_pending_resumes_with_its_waiters(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex, ex2;
    struct nfs_open_state *st;
    const uint32_t         R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         RW = OPEN4_SHARE_ACCESS_BOTH;
    uint64_t               t1;

    fprintf(stderr, "\ntest_open_share_pending_resumes_with_its_waiters\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    arb_defer_share_next();
    orex_open(&ex, &rig, "o", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    CHECK(!rig.thread.again, "the OPEN parks on its share record");
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the share acquire to be held back");

    st = find_state(&rig, "o");
    CHECK(st != NULL && st->share_pending, "the published state is share-pending");
    CHECK(claims_held_on(&env) == 1, "the local share claim is linked");

    /* A second same-owner OPEN must not coalesce onto the unconfirmed state:
     * it waits for the record, and then joins without one of its own. */
    orex_open(&ex2, &rig, "o", R, 0, CLAIM_NULL);
    ex.resop.opopen.status  = NO_REPLY;
    ex2.resop.opopen.status = NO_REPLY;
    chimera_nfs4_open_install_and_finish(&ex2.req);
    evpl_continue(env.evpl);
    CHECK(ex2.resop.opopen.status == NO_REPLY && !rig.thread.again,
          "a coalescing OPEN waits while the acquire is pending");

    arb_complete_deferred();
    WAIT_FOR(env.evpl, ex2.resop.opopen.status != NO_REPLY, "the waiting OPEN to answer");
    CHECK(ex.resop.opopen.status == NFS4_OK, "the parked OPEN resumes with OK");
    CHECK(ex2.resop.opopen.status == NFS4_OK, "the waiting OPEN answers OK");
    CHECK(ex2.resop.opopen.resok4.stateid.seqid == ex.resop.opopen.resok4.stateid.seqid + 1 &&
          memcmp(ex2.resop.opopen.resok4.stateid.other,
                 ex.resop.opopen.resok4.stateid.other,
                 sizeof(ex.resop.opopen.resok4.stateid.other)) == 0,
          "with the next seqid of the same open state");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "and asked the backend for nothing");
    orex_free(&ex2);
    CHECK(!st->share_pending, "the pending flag is cleared on commit");
    CHECK(st->share_claim_held && st->share_claim.backend_share == 1,
          "the share claim is projected");
    t1 = st->share_claim.backend_share_token;
    CHECK(t1 != 0, "the backend returned a record token");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1 &&
          arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == CHIMERA_CLAIM_R,
          "one backend record holds read");
    orex_free(&ex);

    /* A widening coalesce parks on its update and blocks another OPEN. */
    arb_defer_share_next();
    orex_open(&ex, &rig, "o", RW, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    CHECK(!rig.thread.again, "the widening OPEN parks on its update");
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the share update to be held back");
    CHECK(st->share_pending, "the state is share-pending during the update");

    orex_open(&ex2, &rig, "o", RW, 0, CLAIM_NULL);
    ex.resop.opopen.status  = NO_REPLY;
    ex2.resop.opopen.status = NO_REPLY;
    chimera_nfs4_open_install_and_finish(&ex2.req);
    CHECK(ex2.resop.opopen.status == NO_REPLY && !rig.thread.again,
          "a second OPEN waits while the update is pending");

    arb_complete_deferred();
    WAIT_FOR(env.evpl, ex2.resop.opopen.status != NO_REPLY, "the waiting OPEN to answer");
    CHECK(ex2.resop.opopen.status == NFS4_OK, "and joins the widened state");
    orex_free(&ex2);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the widening OPEN answers OK");
    CHECK(st->share_access == RW && st->share_claim.used == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "the open state and claim carry the widened access");
    CHECK(st->share_claim.backend_share_token == t1,
          "an update keeps the backend record token");
    CHECK(arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) ==
          (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "the backend record carries the widened access");
    orex_free(&ex);

    release_state(&rig, st);
    finish_rig(&rig, &env);
} /* test_open_share_pending_resumes_with_its_waiters */

static void
test_open_share_waiters_follow_the_outcome(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex, ex2, ex3;
    struct nfs_open_state *st;
    int                    n;
    const uint32_t         R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         RW = OPEN4_SHARE_ACCESS_BOTH;

    fprintf(stderr, "\ntest_open_share_waiters_follow_the_outcome\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    /* Two waiters that ask for more: the first widens the granted record, and
     * the second waits again and joins. */
    arb_defer_share_next();
    orex_open(&ex, &rig, "w", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the share acquire to be held back");
    orex_open(&ex2, &rig, "w", RW, 0, CLAIM_NULL);
    orex_open(&ex3, &rig, "w", RW, 0, CLAIM_NULL);
    ex2.resop.opopen.status = NO_REPLY;
    ex3.resop.opopen.status = NO_REPLY;
    chimera_nfs4_open_install_and_finish(&ex2.req);
    chimera_nfs4_open_install_and_finish(&ex3.req);
    arb_complete_deferred();
    WAIT_FOR(env.evpl, ex2.resop.opopen.status != NO_REPLY &&
             ex3.resop.opopen.status != NO_REPLY, "both waiting OPENs to answer");
    CHECK(ex2.resop.opopen.status == NFS4_OK && ex3.resop.opopen.status == NFS4_OK,
          "both widening OPENs answer OK");
    st = find_state(&rig, "w");
    CHECK(st != NULL && st->share_access == RW && !st->share_pending &&
          st->share_waiters == NULL, "the state is widened and nobody waits");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1 &&
          arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) ==
          (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "one backend record holds read and write");
    release_state(&rig, st);
    orex_free(&ex);
    orex_free(&ex2);
    orex_free(&ex3);

    /* A state torn down while its record was in flight: the first OPEN ends,
     * and the waiting one makes a state of its own. */
    arb_defer_share_next();
    orex_open(&ex, &rig, "t", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the share acquire to be held back");
    orex_open(&ex2, &rig, "t", R, 0, CLAIM_NULL);
    ex2.resop.opopen.status = NO_REPLY;
    chimera_nfs4_open_install_and_finish(&ex2.req);
    st = find_state(&rig, "t");
    nfs_open_state_destroy(st, &test_shared.nfs4_state_table, env.thread);
    release_state(&rig, st);
    arb_complete_deferred();
    WAIT_FOR(env.evpl, ex2.resop.opopen.status != NO_REPLY, "the waiting OPEN to answer");
    CHECK(ex.resop.opopen.status == NFS4ERR_EXPIRED, "the torn-down OPEN answers EXPIRED");
    CHECK(ex2.resop.opopen.status == NFS4_OK, "the waiting OPEN answers OK");
    st = find_state(&rig, "t");
    CHECK(st != NULL && !st->share_pending, "with a state of its own");
    release_state(&rig, st);
    orex_free(&ex);
    orex_free(&ex2);

    /* A record that is not granted ends the waiting OPEN too, so that the
     * waiters do not each ask the backend in turn. */
    n = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE);
    arb_defer_share_next();
    orex_open(&ex, &rig, "o", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the share acquire to be held back");
    orex_open(&ex2, &rig, "o", R, 0, CLAIM_NULL);
    ex2.resop.opopen.status = NO_REPLY;
    chimera_nfs4_open_install_and_finish(&ex2.req);
    CHECK(ex2.resop.opopen.status == NO_REPLY, "the second OPEN waits");
    arb_refuse_deferred();
    WAIT_FOR(env.evpl, ex2.resop.opopen.status != NO_REPLY, "the waiting OPEN to answer");
    CHECK(ex.resop.opopen.status == NFS4ERR_SHARE_DENIED, "the refused OPEN answers SHARE_DENIED");
    CHECK(ex2.resop.opopen.status == NFS4ERR_DELAY, "and the waiting one DELAY");
    CHECK(find_state(&rig, "o") == NULL, "neither leaves a state");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == n + 1,
          "and the waiting one asked the backend for nothing");
    orex_free(&ex);
    orex_free(&ex2);

    finish_rig(&rig, &env);
} /* test_open_share_waiters_follow_the_outcome */

static void
test_open_share_coalesce_widening_refused_keeps_state(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex;
    struct nfs_open_state *st;
    uint64_t               t1;
    const uint32_t         R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         RW = OPEN4_SHARE_ACCESS_BOTH;

    fprintf(stderr, "\ntest_open_share_coalesce_widening_refused_keeps_state\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    orex_open(&ex, &rig, "r", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the first OPEN succeeds");
    orex_free(&ex);

    st = find_state(&rig, "r");
    CHECK(st != NULL && st->share_claim_held, "state and claim exist");
    t1 = st->share_claim.backend_share_token;
    CHECK(t1 != 0, "backend record token exists");

    set_arb_refuse(CHIMERA_VFS_CLAIM_KLASS_SHARE);
    orex_open(&ex, &rig, "r", RW, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4ERR_SHARE_DENIED,
          "a refused widening answers SHARE_DENIED");
    CHECK(st->share_access == R, "the open state keeps its old access");
    CHECK(st->share_claim.used == CHIMERA_CLAIM_R &&
          st->share_claim.advertised == CHIMERA_CLAIM_R,
          "the claim keeps its old masks");
    CHECK(st->share_claim.backend_share_token == t1,
          "the backend token is unchanged");
    CHECK(arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == CHIMERA_CLAIM_R,
          "the backend record keeps its old access");
    orex_free(&ex);

    clear_arb_faults();
    release_state(&rig, st);
    finish_rig(&rig, &env);
} /* test_open_share_coalesce_widening_refused_keeps_state */

/* ---- OPEN_DOWNGRADE ---------------------------------------------------- */

static void
downgrade_request(
    struct orex           *ex,
    struct share_rig      *rig,
    struct env            *env,
    const struct stateid4 *sid,
    uint32_t               access,
    uint32_t               deny)
{
    orex_base(ex, rig);
    ex->argop.argop                         = OP_OPEN_DOWNGRADE;
    ex->argop.opopen_downgrade.open_stateid = *sid;
    ex->argop.opopen_downgrade.share_access = access;
    ex->argop.opopen_downgrade.share_deny   = deny;
    memcpy(ex->req.fh, env->fh, env->fh_len);
    ex->req.fhlen     = env->fh_len;
    rig->thread.again = 0;
} /* downgrade_request */

static void
test_open_downgrade_updates_record_and_waits_for_pending(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex, dg;
    struct nfs_open_state *st;
    struct stateid4        sid;
    const uint32_t         R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         RW = OPEN4_SHARE_ACCESS_BOTH;

    fprintf(stderr, "\ntest_open_downgrade_updates_record_and_waits_for_pending\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    /* A real downgrade narrows both the open state and the backend record.
     * Open R and W as two events so the target pair (R, none) is expressible
     * as a subset of the recorded OPEN events. */
    orex_open(&ex, &rig, "d", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "downgrade base read OPEN succeeds");
    orex_free(&ex);

    orex_open(&ex, &rig, "d", OPEN4_SHARE_ACCESS_WRITE, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "downgrade base write OPEN succeeds");
    sid = ex.resop.opopen.resok4.stateid;
    orex_free(&ex);

    st = find_state(&rig, "d");
    CHECK(st != NULL && st->share_access == RW, "the base state is read-write");
    downgrade_request(&dg, &rig, &env, &sid, R, 0);
    chimera_nfs4_open_downgrade(&rig.thread, &dg.req, &dg.argop, &dg.resop);
    wait_reply(&rig);
    CHECK(dg.resop.opopen_downgrade.status == NFS4_OK, "OPEN_DOWNGRADE succeeds");
    CHECK(st->share_access == R, "the open state is narrowed");
    WAIT_FOR(env.evpl,
             arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == CHIMERA_CLAIM_R,
             "the backend share record to shrink");
    CHECK(st->share_claim.used == CHIMERA_CLAIM_R,
          "the claim is narrowed to read");
    orex_free(&dg);

    release_state(&rig, st);

    /* An OPEN_DOWNGRADE during a pending coalesced widening answers DELAY. */
    orex_open(&ex, &rig, "p", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "pending-downgrade base OPEN succeeds");
    sid = ex.resop.opopen.resok4.stateid;
    orex_free(&ex);

    st = find_state(&rig, "p");
    arb_defer_share_next();
    orex_open(&ex, &rig, "p", RW, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    CHECK(!rig.thread.again, "the widening OPEN is parked");
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the widening update to be held back");
    CHECK(st->share_pending, "the state has a share update pending");

    downgrade_request(&dg, &rig, &env, &sid, R, 0);
    chimera_nfs4_open_downgrade(&rig.thread, &dg.req, &dg.argop, &dg.resop);
    CHECK(dg.resop.opopen_downgrade.status == NFS4ERR_DELAY,
          "OPEN_DOWNGRADE during a pending update answers DELAY");
    CHECK(st->share_access == R, "the pending downgrade did not change the state");
    orex_free(&dg);
    rig.thread.again = 0;

    arb_complete_deferred();
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the widening finishes OK");
    sid = ex.resop.opopen.resok4.stateid;
    CHECK(st->share_access == RW, "the state widened");
    orex_free(&ex);

    downgrade_request(&dg, &rig, &env, &sid, R, 0);
    chimera_nfs4_open_downgrade(&rig.thread, &dg.req, &dg.argop, &dg.resop);
    wait_reply(&rig);
    CHECK(dg.resop.opopen_downgrade.status == NFS4_OK,
          "the downgrade succeeds once the update settles");
    WAIT_FOR(env.evpl,
             arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == CHIMERA_CLAIM_R,
             "the backend share record to shrink after the retry");
    orex_free(&dg);

    release_state(&rig, st);
    finish_rig(&rig, &env);
} /* test_open_downgrade_updates_record_and_waits_for_pending */

/* ---- CLAIM_PREVIOUS reclaim -------------------------------------------- */

static void
test_open_share_reclaim_refused_and_fallback(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    const uint32_t   R = OPEN4_SHARE_ACCESS_READ;
    int              before;

    fprintf(stderr, "\ntest_open_share_reclaim_refused_and_fallback\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    set_arb_refuse(CHIMERA_VFS_CLAIM_KLASS_SHARE);
    orex_open(&ex, &rig, "c1", R, 0, CLAIM_PREVIOUS);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4ERR_RECLAIM_CONFLICT,
          "a refused reclaim answers RECLAIM_CONFLICT");
    CHECK(!has_open_state(&rig, &env), "the refused reclaim installed no state");
    CHECK(claims_held_on(&env) == 0, "and left no share claim");
    orex_free(&ex);
    clear_arb_faults();

    /* A reclaim refused by the backend falls back to one ordinary acquire. */
    before = arb.node[0].acquires[CHIMERA_VFS_CLAIM_KLASS_SHARE];
    arb_refuse_share_once();
    orex_open(&ex, &rig, "c2", R, 0, CLAIM_PREVIOUS);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK,
          "a refused reclaim succeeds on the ordinary fallback");
    CHECK(arb.node[0].acquires[CHIMERA_VFS_CLAIM_KLASS_SHARE] == before + 2,
          "the reclaim and one ordinary acquire reached the backend");
    CHECK(has_open_state(&rig, &env), "the fallback OPEN installed state");
    orex_free(&ex);

    set_arb_wait(CHIMERA_VFS_CLAIM_KLASS_SHARE);
    orex_open(&ex, &rig, "c3", R, 0, CLAIM_PREVIOUS);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4ERR_DELAY,
          "a waiting reclaim answers DELAY");
    orex_free(&ex);
    clear_arb_faults();

    finish_rig(&rig, &env);
} /* test_open_share_reclaim_refused_and_fallback */

/* A kept delegation of the reclaiming client can hold the token back, and it
 * goes away only once the client got its open back. */
static void
test_open_share_reclaim_does_not_wait_for_the_token(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    const uint32_t   B = OPEN4_SHARE_ACCESS_BOTH;

    fprintf(stderr, "\ntest_open_share_reclaim_does_not_wait_for_the_token\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CHIMERA_VFS_CAP_CLAIM_SHARE);
    share_rig_open(&rig, &env, false);
    set_arb_wait(CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);

    /* An ordinary open does wait, and nothing is left of it. */
    orex_open(&ex, &rig, "n", B, 0, CLAIM_FH);
    chimera_nfs4_open_cover_start(&ex.req, ex.req.open_cover_handle, NULL, false);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4ERR_DELAY,
          "an ordinary OPEN answers DELAY while the token is held back");
    CHECK(arb.node[0].acquires[CHIMERA_VFS_CLAIM_KLASS_SHARE] == 0,
          "and asks for no share record");
    orex_free(&ex);

    orex_open(&ex, &rig, "p", B, 0, CLAIM_PREVIOUS);
    chimera_nfs4_open_cover_start(&ex.req, ex.req.open_cover_handle, NULL, false);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK,
          "a reclaim succeeds while the token is held back");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "and holds its share record");
    CHECK(has_open_state(&rig, &env), "and installed its state");
    orex_free(&ex);

    clear_arb_faults();
    finish_rig(&rig, &env);
} /* test_open_share_reclaim_does_not_wait_for_the_token */

/* The token is asked for only once a reclaimed share record is settled: the
 * backend may give a kept write delegation back for a token request that comes
 * while it takes the record back. */
static void
test_open_share_reclaim_settles_before_the_token(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex;
    struct nfs_open_state *st;
    const uint32_t         B = OPEN4_SHARE_ACCESS_BOTH;
    int                    i;

    fprintf(stderr, "\ntest_open_share_reclaim_settles_before_the_token\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CHIMERA_VFS_CAP_CLAIM_SHARE);
    share_rig_open(&rig, &env, false);

    arb_defer_share_next();
    orex_open(&ex, &rig, "p", B, 0, CLAIM_PREVIOUS);
    chimera_nfs4_open_cover_start(&ex.req, ex.req.open_cover_handle, NULL, false);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the share reclaim to be held back");
    st = find_state(&rig, "p");
    for (i = 0; i < 50; i++) {
        chimera_vfs_claim_backend_reeval(env.vfs->vfs_state, st->share_file_state);
        evpl_continue(env.evpl);
        usleep(1000);
    }
    CHECK(arb.node[0].acquires[CHIMERA_VFS_CLAIM_KLASS_AGGREGATE] == 0,
          "no token is asked for while the share reclaim is unanswered");

    arb_complete_deferred();
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the reclaim succeeds");
    WAIT_FOR(env.evpl,
             arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) ==
             (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to cover the reclaimed open");
    release_state(&rig, st);
    orex_free(&ex);

    /* A refused reclaim is asked for again as an ordinary record, and the
     * token follows it too. */
    arb_refuse_share_once();
    orex_open(&ex, &rig, "q", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_PREVIOUS);
    chimera_nfs4_open_cover_start(&ex.req, ex.req.open_cover_handle, NULL, false);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the fallback succeeds");
    st = find_state(&rig, "q");
    CHECK(st->share_claim.reclaim_first == 0, "and its bits go into the token");
    release_state(&rig, st);
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_open_share_reclaim_settles_before_the_token */

/* ---- late release, shutdown keep and teardown -------------------------- */

static void
test_close_reopen_same_owner_keeps_new_record(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex;
    struct nfs_open_state *s1, *s2;
    uint64_t               t1, t2;
    int                    rel_before;
    const uint32_t         R = OPEN4_SHARE_ACCESS_READ;

    fprintf(stderr, "\ntest_close_reopen_same_owner_keeps_new_record\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    orex_open(&ex, &rig, "o", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the first OPEN succeeds");
    orex_free(&ex);

    s1 = find_state(&rig, "o");
    CHECK(s1 != NULL, "the first state exists");
    t1 = s1->share_claim.backend_share_token;
    CHECK(t1 != 0, "the first record has a token");

    /* Close S1 as the last holder would, but keep the find_state reference so
     * its cleanup release is queued only after S2 opens. */
    nfs_open_state_destroy(s1, &test_shared.nfs4_state_table, env.thread);

    orex_open(&ex, &rig, "o", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the reopen succeeds");
    orex_free(&ex);

    s2 = find_state(&rig, "o");
    CHECK(s2 != NULL && s2 != s1, "the reopen created a new open state");
    t2 = s2->share_claim.backend_share_token;
    CHECK(t2 != 0 && t2 != t1, "the reopen has a new backend token");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "the backend holds one record");

    rel_before = arb.node[0].releases[CHIMERA_VFS_CLAIM_KLASS_SHARE];
    release_state(&rig, s1);
    WAIT_FOR(env.evpl,
             arb.node[0].releases[CHIMERA_VFS_CLAIM_KLASS_SHARE] > rel_before,
             "the old state's cleanup release to reach the backend");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "the stale release did not delete the new record");
    CHECK(arb_token_exists(t2), "the new record's token remains");
    CHECK(!arb_token_exists(t1), "the old token is gone");
    CHECK(s2->share_claim.backend_share == 1,
          "the new open state still believes it is projected");

    release_state(&rig, s2);
    finish_rig(&rig, &env);
} /* test_close_reopen_same_owner_keeps_new_record */

static void
test_shutdown_keep_preserves_share_record(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    const uint32_t   R = OPEN4_SHARE_ACCESS_READ;

    fprintf(stderr, "\ntest_shutdown_keep_preserves_share_record\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    orex_open(&ex, &rig, "k", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the OPEN succeeds");
    orex_free(&ex);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "the backend hold a share record");

    nfs_client_destroy_keep_claims(rig.client, &test_shared.nfs4_state_table,
                                   env.thread);
    rig.client                 = NULL;
    rig.session.client_unified = NULL;

    CHECK(claims_held_on(&env) == 0, "the local share claim is gone");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "the backend keeps the share record at shutdown");
    CHECK(arb.node[0].releases[CHIMERA_VFS_CLAIM_KLASS_SHARE] == 0,
          "no share release was sent at shutdown");

    finish_rig(&rig, &env);
} /* test_shutdown_keep_preserves_share_record */

static void
test_teardown_with_share_acquire_in_flight(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex;
    struct nfs_open_state *st;
    const uint32_t         R = OPEN4_SHARE_ACCESS_READ;

    fprintf(stderr, "\ntest_teardown_with_share_acquire_in_flight\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    arb_defer_share_next();
    orex_open(&ex, &rig, "t", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    CHECK(!rig.thread.again, "the OPEN is parked");
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the share acquire to be held back");

    st = find_state(&rig, "t");
    CHECK(st != NULL && st->share_pending, "the state is share-pending");
    nfs_open_state_destroy(st, &test_shared.nfs4_state_table, env.thread);
    release_state(&rig, st);

    arb_complete_deferred();
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4ERR_EXPIRED,
          "the torn-down OPEN answers EXPIRED");
    WAIT_FOR(env.evpl, arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
             "the late grant's cleanup release to reach the backend");
    CHECK(claims_held_on(&env) == 0, "no share claim is left");
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_teardown_with_share_acquire_in_flight */

static void
test_open_without_share_capability_is_local_only(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex;
    struct nfs_open_state *st;
    const uint32_t         R = OPEN4_SHARE_ACCESS_READ;

    fprintf(stderr, "\ntest_open_without_share_capability_is_local_only\n");
    arb_reset();
    env_open(&env, CAPS_SESSION_ONLY);
    share_rig_open(&rig, &env, false);

    orex_open(&ex, &rig, "l", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the OPEN succeeds locally");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
          "no backend share acquire was sent");
    st = find_state(&rig, "l");
    CHECK(st != NULL && st->share_claim_held, "the local claim is held");
    CHECK(st->share_claim.backend_share == 0, "the claim is not projected");
    release_state(&rig, st);
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_open_without_share_capability_is_local_only */

/* ---- special stateids: CLONE and COPY honour source/destination fh ----- */

struct extra_file {
    uint8_t                        fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                       fh_len;
    struct chimera_vfs_file_state *file;
};

struct mkfile {
    struct env                     *env;
    int                             done;
    enum chimera_vfs_error          status;
    struct chimera_vfs_open_handle *handle;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len;
};

static void
mk_open_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct mkfile *m = private_data;

    m->status = error_code;
    m->handle = oh;
    m->done   = 1;
} /* mk_open_cb */

static void
mk_openat_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    struct chimera_vfs_attrs       *set_attr,
    struct chimera_vfs_attrs       *attr,
    struct chimera_vfs_attrs       *dir_pre,
    struct chimera_vfs_attrs       *dir_post,
    void                           *private_data)
{
    struct mkfile *m = private_data;

    m->status = error_code;
    m->handle = oh;
    if (error_code == CHIMERA_VFS_OK) {
        memcpy(m->fh, oh->fh, oh->fh_len);
        m->fh_len = oh->fh_len;
    }
    m->done = 1;
} /* mk_openat_cb */

static void
mk_wait(
    struct env    *env,
    struct mkfile *m,
    const char    *what)
{
    WAIT_FOR(env->evpl, m->done, what);
    m->done = 0;
} /* mk_wait */

/* Create a second file in the env's /test directory and hold its file_state. */
static void
create_extra_file(
    struct env        *env,
    const char        *name,
    struct extra_file *out)
{
    struct mkfile                   m;
    struct chimera_vfs_attrs        sattr;
    struct chimera_vfs_open_handle *dir;
    struct chimera_vfs_open_handle *fh;

    memset(&m, 0, sizeof(m));
    m.env    = env;
    m.status = CHIMERA_VFS_OK;
    dir      = NULL;
    fh       = NULL;

    chimera_vfs_open_fh(env->thread, &env->cred, env->dir_fh, env->dir_fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, mk_open_cb, &m);
    mk_wait(env, &m, "the test directory handle");
    CHECK(m.status == CHIMERA_VFS_OK && m.handle != NULL,
          "the test directory opens");
    dir = m.handle;

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;
    chimera_vfs_open_at(env->thread, &env->cred, dir, name, (int) strlen(name),
                        CHIMERA_VFS_OPEN_CREATE, &sattr,
                        CHIMERA_VFS_ATTR_FH, 0, 0, mk_openat_cb, &m);
    mk_wait(env, &m, "the extra file create");
    CHECK(m.status == CHIMERA_VFS_OK && m.handle != NULL,
          "the extra file is created");
    fh = m.handle;
    chimera_vfs_release(env->thread, dir);

    out->file = chimera_vfs_state_get(env->vfs->vfs_state, m.fh, m.fh_len,
                                      chimera_vfs_hash(m.fh, m.fh_len), true);
    CHECK(out->file != NULL, "the extra file state is created");
    memcpy(out->fh, m.fh, m.fh_len);
    out->fh_len = m.fh_len;
    chimera_vfs_release(env->thread, fh);
} /* create_extra_file */

static void
extra_file_release(
    struct env        *env,
    struct extra_file *extra)
{
    if (extra->file) {
        chimera_vfs_state_put(env->vfs->vfs_state, extra->file);
        extra->file = NULL;
    }
} /* extra_file_release */

static void
link_local_deny(
    struct env                    *env,
    struct chimera_vfs_file_state *file,
    uint8_t                        access,
    uint8_t                        deny,
    struct chimera_vfs_claim      *claim)
{
    struct chimera_claim_owner owner;

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = 0x7777;
    owner.owner_lo   = 1;
    memset(claim, 0, sizeof(*claim));
    chimera_vfs_claim_init_nfs4_open(claim, access, deny, &owner);
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, file, claim, NULL) ==
          CHIMERA_CLAIM_GRANTED, "the local deny claim links");
} /* link_local_deny */

static void
clone_init(
    struct orex       *ex,
    struct share_rig  *rig,
    struct env        *env,
    struct extra_file *src,
    struct extra_file *dst)
{
    orex_base(ex, rig);
    ex->req.minorversion = 2;
    memcpy(ex->req.saved_fh, src->fh, src->fh_len);
    ex->req.saved_fhlen = src->fh_len;
    memcpy(ex->req.fh, dst->fh, dst->fh_len);
    ex->req.fhlen                   = dst->fh_len;
    ex->argop.argop                 = OP_CLONE;
    ex->argop.opclone.cl_src_offset = 0;
    ex->argop.opclone.cl_dst_offset = 0;
    ex->argop.opclone.cl_count      = 0;
    rig->thread.again               = 0;
    (void) env;
} /* clone_init */

static void
copy_init(
    struct orex       *ex,
    struct share_rig  *rig,
    struct env        *env,
    struct extra_file *src,
    struct extra_file *dst)
{
    orex_base(ex, rig);
    ex->req.minorversion = 2;
    memcpy(ex->req.saved_fh, src->fh, src->fh_len);
    ex->req.saved_fhlen = src->fh_len;
    memcpy(ex->req.fh, dst->fh, dst->fh_len);
    ex->req.fhlen                  = dst->fh_len;
    ex->argop.argop                = OP_COPY;
    ex->argop.opcopy.ca_src_offset = 0;
    ex->argop.opcopy.ca_dst_offset = 0;
    ex->argop.opcopy.ca_count      = 0;
    rig->thread.again              = 0;
    (void) env;
} /* copy_init */

static void
test_clone_and_copy_share_checks_use_the_right_fh(void)
{
    struct env               env;
    struct share_rig         rig;
    struct orex              ex;
    struct extra_file        dest;
    struct extra_file        src;
    struct chimera_vfs_claim deny_src, deny_dst;

    fprintf(stderr, "\ntest_clone_and_copy_share_checks_use_the_right_fh\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    memset(&dest, 0, sizeof(dest));
    create_extra_file(&env, "g", &dest);
    memset(&src, 0, sizeof(src));
    memcpy(src.fh, env.fh, env.fh_len);
    src.fh_len = env.fh_len;
    src.file   = env.file;

    /* Source-only deny-READ: a CLONE from it answers LOCKED.  The bug used
     * req->fh (the destination) and failed to see this deny. */
    link_local_deny(&env, src.file, CHIMERA_CLAIM_R, CHIMERA_CLAIM_R, &deny_src);
    clone_init(&ex, &rig, &env, &src, &dest);
    chimera_nfs4_clone(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    wait_reply(&rig);
    CHECK(ex.resop.opclone.cl_status == NFS4ERR_LOCKED,
          "CLONE source deny-READ answers LOCKED");
    orex_free(&ex);
    chimera_vfs_claim_release(env.vfs->vfs_state, src.file, &deny_src);

    /* Destination-only deny-WRITE: a CLONE into it answers LOCKED. */
    link_local_deny(&env, dest.file, CHIMERA_CLAIM_W, CHIMERA_CLAIM_W, &deny_dst);
    clone_init(&ex, &rig, &env, &src, &dest);
    chimera_nfs4_clone(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    wait_reply(&rig);
    CHECK(ex.resop.opclone.cl_status == NFS4ERR_LOCKED,
          "CLONE destination deny-WRITE answers LOCKED");
    orex_free(&ex);
    chimera_vfs_claim_release(env.vfs->vfs_state, dest.file, &deny_dst);

    /* COPY uses the same two checks on its special-stateid endpoints. */
    link_local_deny(&env, src.file, CHIMERA_CLAIM_R, CHIMERA_CLAIM_R, &deny_src);
    copy_init(&ex, &rig, &env, &src, &dest);
    chimera_nfs4_copy(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    wait_reply(&rig);
    CHECK(ex.resop.opcopy.cr_status == NFS4ERR_LOCKED,
          "COPY source deny-READ answers LOCKED");
    orex_free(&ex);
    chimera_vfs_claim_release(env.vfs->vfs_state, src.file, &deny_src);

    link_local_deny(&env, dest.file, CHIMERA_CLAIM_W, CHIMERA_CLAIM_W, &deny_dst);
    copy_init(&ex, &rig, &env, &src, &dest);
    chimera_nfs4_copy(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    wait_reply(&rig);
    CHECK(ex.resop.opcopy.cr_status == NFS4ERR_LOCKED,
          "COPY destination deny-WRITE answers LOCKED");
    orex_free(&ex);
    chimera_vfs_claim_release(env.vfs->vfs_state, dest.file, &deny_dst);

    extra_file_release(&env, &dest);
    finish_rig(&rig, &env);
} /* test_clone_and_copy_share_checks_use_the_right_fh */

/* ---- reliable release --------------------------------------------------- */

/* One OPEN by `owner`; returns its status. */
static nfsstat4
try_open(
    struct share_rig *rig,
    const char       *owner,
    uint32_t          access,
    uint32_t          deny)
{
    struct orex ex;
    nfsstat4    status;

    orex_open(&ex, rig, owner, access, deny, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(rig);
    status = ex.resop.opopen.status;
    orex_free(&ex);
    return status;
} /* try_open */

/* CLOSE: the state goes and its claim is released. */
static void
close_owner(
    struct share_rig *rig,
    const char       *owner)
{
    struct nfs_open_state *st = find_state(rig, owner);

    CHECK(st != NULL, "the state to close exists");
    nfs_open_state_destroy(st, &test_shared.nfs4_state_table, rig->env->thread);
    release_state(rig, st);
} /* close_owner */

static uint32_t
share_records(void)
{
    return arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE);
} /* share_records */

static void
fail_share_releases(
    int                    count,
    enum chimera_vfs_error status)
{
    evpl_mutex_lock(&arb.lock);
    arb.release_fail   = count;
    arb.release_status = status;
    evpl_mutex_unlock(&arb.lock);
} /* fail_share_releases */

static uint32_t
share_retries(struct env *env)
{
    uint32_t n;

    evpl_mutex_lock(&env->file->lock);
    n = env->file->bl_share_retries;
    evpl_mutex_unlock(&env->file->lock);
    return n;
} /* share_retries */

static bool
share_queued(struct env *env)
{
    bool queued;

    evpl_mutex_lock(&env->file->lock);
    queued = env->file->bl_share_head != NULL;
    evpl_mutex_unlock(&env->file->lock);
    return queued;
} /* share_queued */

static int
share_releases(void)
{
    return arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_SHARE);
} /* share_releases */

/* A read OPEN that denies write is closed while the backend answers EIO.  The
 * record must still go away, and only then may a writer open the file. */
static void
test_release_retried_after_backend_error(void)
{
    struct env       env;
    struct share_rig rig;

    fprintf(stderr, "\ntest_release_retried_after_backend_error\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_WRITE) == NFS4_OK,
          "the deny-write OPEN succeeds");
    fail_share_releases(1, CHIMERA_VFS_EIO);
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
             "the first release attempt");
    CHECK(share_records() == 1, "the failed release left the record");
    CHECK(try_open(&rig, "b", OPEN4_SHARE_ACCESS_WRITE, 0) == NFS4ERR_DELAY,
          "a conflicting OPEN is turned away while the record is there");

    WAIT_FOR(env.evpl, share_records() == 0, "the release to be retried");
    CHECK(try_open(&rig, "b", OPEN4_SHARE_ACCESS_WRITE, 0) == NFS4_OK,
          "the conflicting OPEN then succeeds");

    finish_rig(&rig, &env);
} /* test_release_retried_after_backend_error */

#ifdef __linux__
static void
test_release_needs_no_allocation(void)
{
    struct env       env;
    struct share_rig rig;

    fprintf(stderr, "\ntest_release_needs_no_allocation\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_WRITE) == NFS4_OK,
          "the deny-write OPEN succeeds");
    calloc_fault = CALLOC_FAIL_ALL;
    close_owner(&rig, "a");
    calloc_fault = CALLOC_OK;

    WAIT_FOR(env.evpl, share_records() == 0, "the release to reach the backend");
    CHECK(try_open(&rig, "b", OPEN4_SHARE_ACCESS_WRITE, 0) == NFS4_OK,
          "a conflicting OPEN then succeeds");

    finish_rig(&rig, &env);
} /* test_release_needs_no_allocation */
#endif /* ifdef __linux__ */

static void
share_outcome_cb(
    uint8_t outcome,
    void   *private_data)
{
    *(int *) private_data = outcome;
} /* share_outcome_cb */

/* A claim of its own claim session on `file`, linked and not yet projected. */
static void
link_share_claim(
    struct env                    *env,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim)
{
    struct chimera_claim_owner owner;

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = 0x8888;
    owner.owner_lo   = 1;
    chimera_vfs_claim_init_nfs4_open(claim, CHIMERA_CLAIM_R, 0, &owner);
    claim->record_session_id = 7;
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, file, claim, NULL) ==
          CHIMERA_CLAIM_GRANTED, "the local share claim links");
} /* link_share_claim */

#ifdef __linux__
static void
test_acquire_allocation_failure_asks_to_retry(void)
{
    struct env               env;
    struct share_rig         rig;
    struct chimera_vfs_claim claim;
    int                      n, reclaim, outcome;

    fprintf(stderr, "\ntest_acquire_allocation_failure_asks_to_retry\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    link_share_claim(&env, env.file, &claim);

    /* The request, then the reserved release. */
    for (reclaim = 0; reclaim < 2; reclaim++) {
        for (n = 1; n <= 2; n++) {
            outcome      = -1;
            calloc_fault = CALLOC_FAIL_NTH;
            calloc_arg   = n;
            if (reclaim) {
                chimera_vfs_claim_share_reclaim(env.thread, env.vfs->vfs_state, env.file,
                                                &claim, share_outcome_cb, &outcome);
            } else {
                chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                                &claim, share_outcome_cb, &outcome);
            }
            calloc_fault = CALLOC_OK;
            CHECK(outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING,
                  "a failed allocation answers WAITING");
        }
    }
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0, "nothing was sent");

    /* A widening update and a test: not a conflict either. */
    outcome = -1;
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_outcome_cb, &outcome);
    WAIT_FOR(env.evpl, outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record");
    outcome      = -1;
    calloc_fault = CALLOC_FAIL_ALL;
    chimera_vfs_claim_share_update(env.thread, env.vfs->vfs_state, env.file, &claim,
                                   CHIMERA_CLAIM_R | CHIMERA_CLAIM_W, 0,
                                   share_outcome_cb, &outcome);
    calloc_fault = CALLOC_OK;
    CHECK(outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING,
          "a widening without memory answers WAITING");
    CHECK(claim.used == CHIMERA_CLAIM_R, "and the claim keeps its masks");
    outcome      = -1;
    calloc_fault = CALLOC_FAIL_ALL;
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_R, 0, share_outcome_cb, &outcome);
    calloc_fault = CALLOC_OK;
    CHECK(outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING,
          "a share test without memory answers WAITING");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "neither reached the backend");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    WAIT_FOR(env.evpl, share_records() == 0, "the record's release");

    /* The same through OPEN: fail every allocation of the request's size. */
    calloc_fault = CALLOC_FAIL_SIZE;
    calloc_arg   = calloc_failed_size;
    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4ERR_DELAY,
          "the OPEN answers DELAY");
    calloc_fault = CALLOC_OK;
    CHECK(!has_open_state(&rig, &env), "no state is left");
    CHECK(claims_held_on(&env) == 0, "no claim is left");
    CHECK(share_records() == 0, "no record is left");

    finish_rig(&rig, &env);
} /* test_acquire_allocation_failure_asks_to_retry */
#endif /* ifdef __linux__ */

/* The same owner opens again before the failed release is retried.  The retry
 * must not remove the new record, whether or not the backend has tokens. */
static void
reopen_before_retry(bool no_token)
{
    struct env       env;
    struct share_rig rig;

    arb_reset();
    arb.share_no_token = no_token;
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_WRITE) == NFS4_OK,
          "the deny-write OPEN succeeds");
    fail_share_releases(1, CHIMERA_VFS_EIO);
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_retries(&env) == 1, "the release to wait for a retry");

    /* A reopen the backend refuses replaces nothing: the retry stays. */
    set_arb_refuse(CHIMERA_VFS_CLAIM_KLASS_SHARE);
    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4ERR_SHARE_DENIED,
          "the refused reopen");
    CHECK(share_retries(&env) == 1, "a refusal keeps the retry");
    clear_arb_faults();

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_WRITE) == NFS4_OK,
          "the reopen succeeds");
    CHECK(share_retries(&env) == 0, "the grant discards the retry");
    run_for_ms(&env, PAST_FIRST_RETRY_MS);
    CHECK(share_releases() == 1, "the old release is not sent again");
    CHECK(share_records() == 1, "the new record stays");
    CHECK(arb_denied_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == CHIMERA_CLAIM_W,
          "and still denies write at the backend");
    CHECK(try_open(&rig, "b", OPEN4_SHARE_ACCESS_WRITE, 0) == NFS4ERR_SHARE_DENIED,
          "and a conflicting OPEN is refused");

    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_records() == 0, "the new record's release");
    finish_rig(&rig, &env);
} /* reopen_before_retry */

static void
test_reopen_before_retry_keeps_new_record(void)
{
    fprintf(stderr, "\ntest_reopen_before_retry_keeps_new_record\n");
    reopen_before_retry(false);
    reopen_before_retry(true);
} /* test_reopen_before_retry_keeps_new_record */

/* The retry comes due while the reopen is in flight, so it is back in the
 * file's FIFO behind it when the grant arrives. */
static void
test_grant_discards_a_requeued_retry(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;

    fprintf(stderr, "\ntest_grant_discards_a_requeued_retry\n");
    arb_reset();
    arb.share_no_token = 1;
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "the OPEN succeeds");
    fail_share_releases(1, CHIMERA_VFS_EIO);
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_retries(&env) == 1, "the release to wait for a retry");

    arb_defer_share_next();
    orex_open(&ex, &rig, "a", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the reopen to be held back");
    WAIT_FOR(env.evpl, share_queued(&env), "the retry to be queued behind it");
    arb_complete_deferred();
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the reopen succeeds");
    orex_free(&ex);
    CHECK(share_retries(&env) == 0 && !share_queued(&env), "the queued retry is gone");
    run_for_ms(&env, 100);
    CHECK(share_releases() == 1, "it was never sent");
    CHECK(share_records() == 1, "the new record stays");

    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_records() == 0, "the new record's release");
    finish_rig(&rig, &env);
} /* test_grant_discards_a_requeued_retry */

/* A grant for a claim that is already gone releases the record at once; that
 * release is retried like any other. */
static void
test_late_grant_release_is_retried(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex;
    struct nfs_open_state *st;

    fprintf(stderr, "\ntest_late_grant_release_is_retried\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    arb_defer_share_next();
    orex_open(&ex, &rig, "t", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the share acquire to be held back");
    st = find_state(&rig, "t");
    nfs_open_state_destroy(st, &test_shared.nfs4_state_table, env.thread);
    release_state(&rig, st);

    fail_share_releases(1, CHIMERA_VFS_EIO);
    arb_complete_deferred();
    wait_reply(&rig);
    orex_free(&ex);
    WAIT_FOR(env.evpl, share_releases() == 2 && share_records() == 0,
             "the late release to be retried");

    finish_rig(&rig, &env);
} /* test_late_grant_release_is_retried */

/* The client and its claim session end while the retry waits. */
static void
test_session_end_while_retry_waits(void)
{
    struct env       env;
    struct share_rig rig;

    fprintf(stderr, "\ntest_session_end_while_retry_waits\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "the OPEN succeeds");
    fail_share_releases(1, CHIMERA_VFS_EIO);
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_retries(&env) == 1, "the release to wait for a retry");

    nfs_client_destroy(rig.client, &test_shared.nfs4_state_table, env.thread, false);
    rig.client                 = NULL;
    rig.session.client_unified = NULL;

    WAIT_FOR(env.evpl, share_records() == 0, "the retry to remove the record");
    finish_rig(&rig, &env);
} /* test_session_end_while_retry_waits */

/* Shut the VFS down while the backend still fails the release.  A server does
 * not unmount first, so the last attempt reaches the backend; with `umount`
 * the handle is stale by then. */
static void
shutdown_while_retry_waits(bool umount)
{
    struct env       env;
    struct share_rig rig;
    uint64_t         t0;

    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "the OPEN succeeds");
    fail_share_releases(-1, CHIMERA_VFS_EIO);
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_retries(&env) == 1, "the release to wait for a retry");
    share_rig_close(&rig);
    quiesce(&env);

    t0 = mono_ms();
    if (umount) {
        env_close(&env);
    } else {
        chimera_vfs_state_put(env.vfs->vfs_state, env.file);
        chimera_vfs_release(env.thread, env.handle);
        chimera_vfs_thread_destroy(env.thread);
        chimera_vfs_destroy(env.vfs);
        evpl_destroy(env.evpl);
        prometheus_metrics_destroy(env.metrics);
    }
    CHECK(mono_ms() - t0 < 4000, "shutdown ends without waiting out the retries");
    CHECK(share_releases() == (umount ? 1 : 2), "one last attempt");
    CHECK(share_records() == 1, "the record is left to the claim session");
} /* shutdown_while_retry_waits */

static void
test_shutdown_while_retry_waits(void)
{
    fprintf(stderr, "\ntest_shutdown_while_retry_waits\n");
    shutdown_while_retry_waits(false);
    shutdown_while_retry_waits(true);
} /* test_shutdown_while_retry_waits */

static void
test_waiting_retry_blocks_nothing(void)
{
    struct env               env;
    struct share_rig         rig;
    struct extra_file        other = { 0 };
    struct chimera_vfs_claim claim;
    int                      outcome = -1;

    fprintf(stderr, "\ntest_waiting_retry_blocks_nothing\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    create_extra_file(&env, "g", &other);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "the OPEN succeeds");
    fail_share_releases(1, CHIMERA_VFS_EIO);
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_retries(&env) == 1, "the release to wait for a retry");

    CHECK(try_open(&rig, "b", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK,
          "another owner opens the same file");
    close_owner(&rig, "b");
    WAIT_FOR(env.evpl, share_releases() == 2, "and closes it");

    link_share_claim(&env, other.file, &claim);
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, other.file,
                                    &claim, share_outcome_cb, &outcome);
    WAIT_FOR(env.evpl, outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED,
             "a share record on another file");
    chimera_vfs_claim_release(env.vfs->vfs_state, other.file, &claim);
    WAIT_FOR(env.evpl, share_releases() == 3, "and its release");
    CHECK(share_retries(&env) == 1, "all while the retry was still waiting");

    WAIT_FOR(env.evpl, share_records() == 0, "the retry");
    extra_file_release(&env, &other);
    finish_rig(&rig, &env);
} /* test_waiting_retry_blocks_nothing */

static void
test_retry_leaves_a_kept_record(void)
{
    struct env       env;
    struct share_rig rig;

    fprintf(stderr, "\ntest_retry_leaves_a_kept_record\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "the first OPEN");
    fail_share_releases(1, CHIMERA_VFS_EIO);
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_retries(&env) == 1, "the release to wait for a retry");
    CHECK(try_open(&rig, "k", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "the kept OPEN");

    nfs_client_destroy_keep_claims(rig.client, &test_shared.nfs4_state_table,
                                   env.thread);
    rig.client                 = NULL;
    rig.session.client_unified = NULL;

    WAIT_FOR(env.evpl, share_records() == 1 && share_releases() == 2,
             "only the closed owner's record to go");
    finish_rig(&rig, &env);
    CHECK(share_releases() == 2 && share_records() == 1,
          "the kept record is never released");
} /* test_retry_leaves_a_kept_record */

static void
test_permanent_release_error_is_not_retried(void)
{
    struct env       env;
    struct share_rig rig;

    fprintf(stderr, "\ntest_permanent_release_error_is_not_retried\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "the OPEN succeeds");
    fail_share_releases(-1, CHIMERA_VFS_EACCES);
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, share_releases() == 1 &&
             chimera_vfs_claim_backend_share_releases(env.vfs->vfs_state) == 0,
             "the release to be dropped");
    CHECK(share_retries(&env) == 0, "nothing waits");
    run_for_ms(&env, PAST_FIRST_RETRY_MS);
    CHECK(share_releases() == 1, "it is not sent again");

    finish_rig(&rig, &env);
} /* test_permanent_release_error_is_not_retried */

/* A release the backend never answers holds a shutdown up for five seconds, not
 * for ever. */
static void
test_shutdown_gives_up_on_an_unanswered_release(void)
{
    struct env       env;
    struct share_rig rig;
    uint64_t         t0, took;

    fprintf(stderr, "\ntest_shutdown_gives_up_on_an_unanswered_release\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "the OPEN succeeds");
    arb_defer_release();
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, arb_deferred_release != NULL, "the release to be held back");
    share_rig_close(&rig);
    quiesce(&env);

    t0 = mono_ms();
    chimera_vfs_state_put(env.vfs->vfs_state, env.file);
    chimera_vfs_release(env.thread, env.handle);
    chimera_vfs_thread_destroy(env.thread);
    chimera_vfs_destroy(env.vfs);
    took = mono_ms() - t0;
    evpl_destroy(env.evpl);
    prometheus_metrics_destroy(env.metrics);
    CHECK(took >= 4000 && took < 9000, "shutdown waits about five seconds");
} /* test_shutdown_gives_up_on_an_unanswered_release */

/* ---- clients side by side ----------------------------------------------- */

/* Another requester beside `rig`, with its own reply flag: of the same client,
 * or of a client of its own, with its own claim session. */
static void
share_rig_join(
    struct share_rig       *peer,
    const struct share_rig *rig,
    bool                    new_client)
{
    *peer              = *rig;
    peer->thread.again = 0;
    if (new_client) {
        peer->client = nfs_client_alloc(2, "share-rig-b", 11, 6, 1);
        CHECK(peer->client->claim_session_id != rig->client->claim_session_id,
              "the second client has a claim session of its own");
    }
    peer->session.client_unified = peer->client;
} /* share_rig_join */

static void
share_rig_leave(struct share_rig *peer)
{
    nfs_client_destroy(peer->client, &test_shared.nfs4_state_table,
                       peer->env->thread, true);
} /* share_rig_leave */

/* Client A's acquire is held back: B opens and closes the same file. */
static void
test_clients_do_not_wait_for_each_other(void)
{
    struct env       env;
    struct share_rig rig, peer;
    struct orex      ex;

    fprintf(stderr, "\ntest_clients_do_not_wait_for_each_other\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, true);

    arb_defer_share_next();
    orex_open(&ex, &rig, "a", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "A's share acquire to be held back");

    CHECK(try_open(&peer, "b", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK,
          "B opens while A's acquire is in flight");
    close_owner(&peer, "b");
    WAIT_FOR(env.evpl, share_records() == 1 && share_releases() == 1,
             "and B's release goes through");

    arb_complete_deferred();
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "A's OPEN finishes");
    orex_free(&ex);

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* test_clients_do_not_wait_for_each_other */

/* A's release is held back: B's conflicting open waits for it, and is then
 * granted rather than refused. */
static void
test_acquire_does_not_overtake_a_release(void)
{
    struct env       env;
    struct share_rig rig, peer;
    struct orex      ex;

    fprintf(stderr, "\ntest_acquire_does_not_overtake_a_release\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, true);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_WRITE) == NFS4_OK,
          "A opens denying write");
    arb_hold_share_next = 2;
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, arb_held_share != NULL, "A's release to be held back");

    orex_open(&ex, &peer, "b", OPEN4_SHARE_ACCESS_WRITE, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    run_for_ms(&env, 100);
    CHECK(!peer.thread.again && arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "B's acquire waits behind the release");

    arb_let_share_go();
    wait_reply(&peer);
    CHECK(ex.resop.opopen.status == NFS4_OK, "and is then granted");
    orex_free(&ex);

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* test_acquire_does_not_overtake_a_release */

/* The same with a shrink: A's OPEN_DOWNGRADE drops its deny-write. */
static void
test_acquire_does_not_overtake_a_shrink(void)
{
    struct env       env;
    struct share_rig rig, peer;
    struct orex      ex, dg;
    struct stateid4  sid;
    const uint32_t   R = OPEN4_SHARE_ACCESS_READ;

    fprintf(stderr, "\ntest_acquire_does_not_overtake_a_shrink\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, true);

    CHECK(try_open(&rig, "a", R, 0) == NFS4_OK, "A opens to read");
    orex_open(&ex, &rig, "a", R, OPEN4_SHARE_DENY_WRITE, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "A adds deny-write");
    sid = ex.resop.opopen.resok4.stateid;
    orex_free(&ex);

    arb_hold_share_next = 1;
    downgrade_request(&dg, &rig, &env, &sid, R, 0);
    chimera_nfs4_open_downgrade(&rig.thread, &dg.req, &dg.argop, &dg.resop);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the shrink to be held back");

    orex_open(&ex, &peer, "b", OPEN4_SHARE_ACCESS_WRITE, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    run_for_ms(&env, 100);
    CHECK(!peer.thread.again && arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 2,
          "B's acquire waits behind the shrink");

    arb_let_share_go();
    wait_reply(&rig);
    CHECK(dg.resop.opopen_downgrade.status == NFS4_OK, "A drops the deny");
    orex_free(&dg);
    wait_reply(&peer);
    CHECK(ex.resop.opopen.status == NFS4_OK, "and is then granted");
    orex_free(&ex);

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* test_acquire_does_not_overtake_a_shrink */

/* Two owners of one client share its claim session: one at a time. */
static void
test_one_session_stays_in_order(void)
{
    struct env       env;
    struct share_rig rig, peer;
    struct orex      ex, ex2;

    fprintf(stderr, "\ntest_one_session_stays_in_order\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, false);

    arb_defer_share_next();
    orex_open(&ex, &rig, "a", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the first acquire to be held back");

    orex_open(&ex2, &peer, "a2", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex2.req);
    run_for_ms(&env, 100);
    CHECK(!peer.thread.again && arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "the second is not sent");

    arb_complete_deferred();
    wait_reply(&rig);
    wait_reply(&peer);
    CHECK(ex.resop.opopen.status == NFS4_OK && ex2.resop.opopen.status == NFS4_OK,
          "both are granted");
    orex_free(&ex);
    orex_free(&ex2);

    finish_rig(&rig, &env);
} /* test_one_session_stays_in_order */

static void
test_held_acquire_does_not_hold_a_release(void)
{
    struct env       env;
    struct share_rig rig, peer;
    struct orex      ex;

    fprintf(stderr, "\ntest_held_acquire_does_not_hold_a_release\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, true);

    CHECK(try_open(&peer, "b", OPEN4_SHARE_ACCESS_READ, 0) == NFS4_OK, "B opens");
    arb_defer_share_next();
    orex_open(&ex, &rig, "a", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "A's acquire to be held back");

    close_owner(&peer, "b");
    WAIT_FOR(env.evpl, share_releases() == 1, "B's release to go through");

    arb_complete_deferred();
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "A's OPEN finishes");
    orex_free(&ex);

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* test_held_acquire_does_not_hold_a_release */

/* A share test runs beside a held acquire and waits behind a release. */
static void
test_share_test_ordering(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    int              outcome = -1;

    fprintf(stderr, "\ntest_share_test_ordering\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);

    arb_defer_share_next();
    orex_open(&ex, &rig, "a", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the acquire to be held back");
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_R, 0, share_outcome_cb, &outcome);
    WAIT_FOR(env.evpl, outcome != -1, "a test beside the held acquire");
    arb_complete_deferred();
    wait_reply(&rig);
    orex_free(&ex);

    outcome             = -1;
    arb_hold_share_next = 2;
    close_owner(&rig, "a");
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the release to be held back");
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_R, 0, share_outcome_cb, &outcome);
    run_for_ms(&env, 100);
    CHECK(outcome == -1 && arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 2,
          "a test waits behind the release");
    arb_let_share_go();
    WAIT_FOR(env.evpl, outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "and then answers");

    finish_rig(&rig, &env);
} /* test_share_test_ordering */

/* A client whose lease lapsed keeps its opens until someone needs the file. */
static void
expire_client(struct share_rig *rig)
{
    atomic_store_explicit(&rig->client->courtesy, 1, memory_order_relaxed);
} /* expire_client */

/* An open that is widened takes the place of an expired client's opens, as a
 * first open does, and is refused by a live one. */
static void
widen_over_an_expired_client(uint64_t caps)
{
    struct env             env;
    struct share_rig       rig, peer;
    struct nfs_open_state *st;
    const uint32_t         R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         RW = OPEN4_SHARE_ACCESS_BOTH;
    const uint32_t         DW = OPEN4_SHARE_DENY_WRITE;

    arb_reset();
    env_open(&env, caps);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, true);

    CHECK(try_open(&rig, "a", R, 0) == NFS4_OK, "A opens for read");
    CHECK(try_open(&peer, "b", R, DW) == NFS4_OK, "B opens and denies write");
    CHECK(try_open(&peer, "c", R, DW) == NFS4_OK, "B opens once more");
    CHECK(try_open(&rig, "a", RW, 0) == NFS4ERR_SHARE_DENIED,
          "A cannot add write while B is alive");

    expire_client(&peer);
    CHECK(try_open(&rig, "a", RW, 0) == NFS4_OK, "A adds write once B expired");
    CHECK(atomic_load_explicit(&peer.client->reclaim_pending, memory_order_acquire) != 0,
          "B is marked for teardown");
    st = find_state(&rig, "a");
    CHECK(st->share_access == RW, "A's open carries the write access");
    release_state(&rig, st);
    if (caps & CHIMERA_VFS_CAP_CLAIM_SHARE) {
        CHECK(share_records() == 1, "only A's record is left at the backend");
    }

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* widen_over_an_expired_client */

static void
test_widening_replaces_an_expired_client(void)
{
    fprintf(stderr, "\ntest_widening_replaces_an_expired_client\n");
    widen_over_an_expired_client(CAPS_SHARE);
    widen_over_an_expired_client(CAPS_SESSION_ONLY);
} /* test_widening_replaces_an_expired_client */

/* The same for I/O without an open: the deny of an expired client is gone. */
static void
test_share_test_replaces_an_expired_client(void)
{
    struct env       env;
    struct share_rig rig, peer;
    int              outcome = -1;

    fprintf(stderr, "\ntest_share_test_replaces_an_expired_client\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, true);

    CHECK(try_open(&peer, "b", OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_WRITE) == NFS4_OK,
          "B opens and denies write");
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_W, 0, share_outcome_cb, &outcome);
    WAIT_FOR(env.evpl, outcome != -1, "the test beside a live client");
    CHECK(outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "a live deny refuses it");

    expire_client(&peer);
    outcome = -1;
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_W, 0, share_outcome_cb, &outcome);
    WAIT_FOR(env.evpl, outcome != -1, "the test beside an expired client");
    CHECK(outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "an expired deny does not");
    CHECK(share_records() == 0, "and its record is gone");

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* test_share_test_replaces_an_expired_client */

/* A client's open is revoked while a change of its record is with the backend.
 * The late answer must not bring the record or the access back. */
static void
test_revoke_while_a_change_is_in_flight(void)
{
    struct env             env;
    struct share_rig       rig, peer;
    struct orex            ex, ex2;
    struct nfs_open_state *st;
    const uint32_t         R = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         W = OPEN4_SHARE_ACCESS_WRITE;

    fprintf(stderr, "\ntest_revoke_while_a_change_is_in_flight\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, true);

    CHECK(try_open(&peer, "b", R, 0) == NFS4_OK, "B opens for read");
    arb_defer_share_next();
    orex_open(&ex, &peer, "b", OPEN4_SHARE_ACCESS_BOTH, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "B's widening to be held back");

    expire_client(&peer);
    orex_open(&ex2, &rig, "a", W, OPEN4_SHARE_DENY_READ, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex2.req);
    st = find_state(&peer, "b");
    CHECK(st->share_claim.break_state == CHIMERA_CLAIM_BREAK_REVOKED, "B's open is revoked");

    arb_complete_deferred();
    wait_reply(&peer);
    CHECK(ex.resop.opopen.status != NFS4_OK, "B's widening fails");
    CHECK(st->share_claim.used == 0 && st->share_claim.backend_share == 0,
          "and gives B nothing back");
    release_state(&peer, st);
    orex_free(&ex);
    wait_reply(&rig);
    CHECK(ex2.resop.opopen.status == NFS4_OK, "A's open is granted");
    CHECK(share_records() == 1, "only A's record is left at the backend");
    orex_free(&ex2);

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* test_revoke_while_a_change_is_in_flight */

/* B's acquire also waits for a release that is itself still queued, here behind
 * an acquire of its own session. */
static void
test_acquire_waits_behind_a_queued_release(void)
{
    struct env       env;
    struct share_rig rig, sibling, peer;
    struct orex      ex, ex2;

    fprintf(stderr, "\ntest_acquire_waits_behind_a_queued_release\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&sibling, &rig, false);
    share_rig_join(&peer, &rig, true);

    CHECK(try_open(&rig, "a", OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_WRITE) == NFS4_OK,
          "A opens denying write");
    arb_defer_share_next();
    orex_open(&ex, &sibling, "a2", OPEN4_SHARE_ACCESS_READ, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "A's second acquire to be held back");
    close_owner(&rig, "a");

    orex_open(&ex2, &peer, "b", OPEN4_SHARE_ACCESS_WRITE, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex2.req);
    run_for_ms(&env, 100);
    CHECK(!peer.thread.again && share_releases() == 0 &&
          arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 2,
          "B's acquire waits behind the queued release");

    arb_complete_deferred();
    wait_reply(&sibling);
    wait_reply(&peer);
    CHECK(ex.resop.opopen.status == NFS4_OK, "A's second OPEN finishes");
    CHECK(ex2.resop.opopen.status == NFS4_OK, "and B is granted");
    orex_free(&ex);
    orex_free(&ex2);

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* test_acquire_waits_behind_a_queued_release */

/* ---- widening against another owner of the same client -------------------- */

/* The arbiter in these tests keeps one holder per claim session: it does not
 * see a conflict between two owners of one client, which is left to us. */

static void
open_and_wait(
    struct share_rig *rig,
    const char       *owner,
    uint32_t          access,
    uint32_t          deny)
{
    CHECK(try_open(rig, owner, access, deny) == NFS4_OK, "the OPEN succeeds");
} /* open_and_wait */

static void
start_open(
    struct orex      *ex,
    struct share_rig *rig,
    const char       *owner,
    uint32_t          access,
    uint32_t          deny)
{
    orex_open(ex, rig, owner, access, deny, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex->req);
} /* start_open */

static nfsstat4
finish_open(
    struct orex      *ex,
    struct share_rig *rig)
{
    nfsstat4 status;

    wait_reply(rig);
    status = ex->resop.opopen.status;
    orex_free(ex);
    return status;
} /* finish_open */

static void
check_masks(
    struct share_rig *rig,
    const char       *owner,
    uint32_t          access,
    uint8_t           used,
    uint8_t           denied)
{
    struct nfs_open_state *st = find_state(rig, owner);

    CHECK(st != NULL && st->share_access == access, "the state's access");
    CHECK(st->share_claim.used == used && st->share_claim.denied == denied,
          "the claim's masks");
    release_state(rig, st);
} /* check_masks */

/* O1 widens read to read+write; while the update is with the backend, O2 of the
 * same client opens with deny-write.  O1 must be refused and put back.  With
 * `shrink_fails` the backend also fails to take the widening back. */
static void
widening_loses_to_a_sibling(bool shrink_fails)
{
    struct env       env;
    struct share_rig rig, peer;
    struct orex      ex, ex2;
    const uint32_t   R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t   RW = OPEN4_SHARE_ACCESS_BOTH;

    arb_reset();
    arb.share_by_session = 1;
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, false);

    open_and_wait(&rig, "o1", R, 0);
    arb_defer_share_next();
    start_open(&ex, &rig, "o1", RW, 0);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the widening to be held back");
    start_open(&ex2, &peer, "o2", R, OPEN4_SHARE_DENY_WRITE);

    /* The next share acquire is the one that takes the widening back. */
    arb_hold_share_next = 1;
    arb_complete_deferred();
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the widening to be taken back");
    CHECK(!rig.thread.again && !peer.thread.again, "neither OPEN has answered");
    if (shrink_fails) {
        arb.fail        = 1 << CHIMERA_VFS_CLAIM_KLASS_SHARE;
        arb.fail_status = CHIMERA_VFS_EIO;
    }
    arb_let_share_go();
    CHECK(finish_open(&ex, &rig) == NFS4ERR_SHARE_DENIED, "O1's widening is refused");
    clear_arb_faults();
    if (shrink_fails) {
        /* O2's acquire may have met the fault as well. */
        wait_reply(&peer);
        orex_free(&ex2);
    } else {
        CHECK(finish_open(&ex2, &peer) == NFS4_OK, "O2 is granted");
        check_masks(&peer, "o2", R, CHIMERA_CLAIM_R, CHIMERA_CLAIM_W);
        CHECK(arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == CHIMERA_CLAIM_R,
              "the backend no longer records a write");
    }
    check_masks(&rig, "o1", R, CHIMERA_CLAIM_R, 0);

    finish_rig(&rig, &env);
} /* widening_loses_to_a_sibling */

static void
test_widening_rechecks_its_own_client(void)
{
    fprintf(stderr, "\ntest_widening_rechecks_its_own_client\n");
    widening_loses_to_a_sibling(false);
    widening_loses_to_a_sibling(true);
} /* test_widening_rechecks_its_own_client */

/* Two owners of one client widen into each other: exactly one succeeds. */
static void
test_concurrent_widenings_of_one_client(void)
{
    struct env       env;
    struct share_rig rig, peer;
    struct orex      ex, ex2;
    const uint32_t   R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t   RW = OPEN4_SHARE_ACCESS_BOTH;

    fprintf(stderr, "\ntest_concurrent_widenings_of_one_client\n");
    arb_reset();
    arb.share_by_session = 1;
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, false);

    open_and_wait(&rig, "o1", R, 0);
    open_and_wait(&rig, "o2", R, 0);
    arb_defer_share_next();
    start_open(&ex, &rig, "o1", RW, 0);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the first widening to be held back");
    start_open(&ex2, &peer, "o2", R, OPEN4_SHARE_DENY_WRITE);
    arb_complete_deferred();

    CHECK(finish_open(&ex, &rig) == NFS4_OK, "the first widening succeeds");
    CHECK(finish_open(&ex2, &peer) == NFS4ERR_SHARE_DENIED, "the second is refused");
    check_masks(&rig, "o1", RW, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W, 0);
    check_masks(&rig, "o2", R, CHIMERA_CLAIM_R, 0);
    CHECK(arb_denied_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
          "the backend no longer records the deny");

    finish_rig(&rig, &env);
} /* test_concurrent_widenings_of_one_client */

/* Against another client the backend's answer decides, so that the two are not
 * both refused. */
static void
test_widening_leaves_other_clients_to_the_backend(void)
{
    struct env       env;
    struct share_rig rig, peer;
    struct orex      ex, ex2;
    const uint32_t   R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t   RW = OPEN4_SHARE_ACCESS_BOTH;

    fprintf(stderr, "\ntest_widening_leaves_other_clients_to_the_backend\n");
    arb_reset();
    arb.share_by_session = 1;
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, true);

    open_and_wait(&rig, "o1", R, 0);
    arb_defer_share_next();
    start_open(&ex, &rig, "o1", RW, 0);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the widening to be held back");
    arb_hold_share_next = 1;
    start_open(&ex2, &peer, "o2", R, OPEN4_SHARE_DENY_WRITE);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the other client's acquire to be held back");

    /* The other client's claim is linked locally while the widening lands. */
    arb_complete_deferred();
    CHECK(finish_open(&ex, &rig) == NFS4_OK, "the widening succeeds");
    arb_let_share_go();
    CHECK(finish_open(&ex2, &peer) == NFS4ERR_DELAY, "the backend turns the other away");

    share_rig_leave(&peer);
    finish_rig(&rig, &env);
} /* test_widening_leaves_other_clients_to_the_backend */

/* O1 is closed while its widening is being taken back. */
static void
test_close_while_widening_is_taken_back(void)
{
    struct env             env;
    struct share_rig       rig, peer;
    struct orex            ex, ex2;
    struct nfs_open_state *st;
    const uint32_t         R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         RW = OPEN4_SHARE_ACCESS_BOTH;

    fprintf(stderr, "\ntest_close_while_widening_is_taken_back\n");
    arb_reset();
    arb.share_by_session = 1;
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    share_rig_join(&peer, &rig, false);

    open_and_wait(&rig, "o1", R, 0);
    arb_defer_share_next();
    start_open(&ex, &rig, "o1", RW, 0);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the widening to be held back");
    start_open(&ex2, &peer, "o2", R, OPEN4_SHARE_DENY_WRITE);
    arb_hold_share_next = 1;
    arb_complete_deferred();
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the widening to be taken back");

    st = find_state(&rig, "o1");
    nfs_open_state_destroy(st, &test_shared.nfs4_state_table, env.thread);
    release_state(&rig, st);

    arb_let_share_go();
    CHECK(finish_open(&ex, &rig) == NFS4ERR_EXPIRED, "the closed OPEN answers EXPIRED");
    CHECK(finish_open(&ex2, &peer) == NFS4_OK, "O2 is granted");
    WAIT_FOR(env.evpl, share_records() == 1, "O1's record to go");
    close_owner(&peer, "o2");
    WAIT_FOR(env.evpl, share_records() == 0, "and O2's");

    finish_rig(&rig, &env);
} /* test_close_while_widening_is_taken_back */

/* ---- CLOSE and OPEN_DOWNGRADE answer after the backend ----------------- */

static void
close_request(
    struct orex           *ex,
    struct share_rig      *rig,
    struct env            *env,
    const struct stateid4 *sid)
{
    orex_base(ex, rig);
    ex->argop.argop                = OP_CLOSE;
    ex->argop.opclose.open_stateid = *sid;
    memcpy(ex->req.fh, env->fh, env->fh_len);
    ex->req.fhlen     = env->fh_len;
    rig->thread.again = 0;
} /* close_request */

/* A read OPEN that denies write; returns its stateid. */
static struct stateid4
open_denying_write(
    struct share_rig *rig,
    const char       *owner)
{
    struct orex     ex;
    struct stateid4 sid;

    orex_open(&ex, rig, owner, OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_WRITE,
              CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex.req);
    wait_reply(rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the deny-write OPEN succeeds");
    sid = ex.resop.opopen.resok4.stateid;
    orex_free(&ex);
    return sid;
} /* open_denying_write */

static void
test_close_waits_for_the_share_release(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    struct stateid4  sid;

    fprintf(stderr, "\ntest_close_waits_for_the_share_release\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    sid = open_denying_write(&rig, "a");

    arb_hold_share_next = 2;
    close_request(&ex, &rig, &env, &sid);
    chimera_nfs4_close(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the release to be held back");
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "CLOSE is not answered before the backend release");

    arb_let_share_go();
    wait_reply(&rig);
    CHECK(ex.resop.opclose.status == NFS4_OK, "CLOSE answers OK");
    CHECK(share_records() == 0, "and the record is gone by then");
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_close_waits_for_the_share_release */

static void
test_open_downgrade_waits_for_the_share_record(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    struct stateid4  sid;

    fprintf(stderr, "\ntest_open_downgrade_waits_for_the_share_record\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    open_and_wait(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0);
    sid = open_denying_write(&rig, "a");

    arb_hold_share_next = 1;
    downgrade_request(&ex, &rig, &env, &sid, OPEN4_SHARE_ACCESS_READ, 0);
    chimera_nfs4_open_downgrade(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the shrink to be held back");
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again,
          "OPEN_DOWNGRADE is not answered before the backend has the shrink");

    arb_let_share_go();
    wait_reply(&rig);
    CHECK(ex.resop.opopen_downgrade.status == NFS4_OK, "OPEN_DOWNGRADE answers OK");
    CHECK(arb_denied_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
          "and the record no longer denies by then");
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_open_downgrade_waits_for_the_share_record */

/* Another request holds the open state: the claim stays with it, and CLOSE
 * answers when that reference has gone and the backend has the release. */
static void
test_close_with_another_reference_waits_for_it(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex;
    struct stateid4        sid;
    struct nfs_open_state *st;

    fprintf(stderr, "\ntest_close_with_another_reference_waits_for_it\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    sid = open_denying_write(&rig, "a");
    st  = find_state(&rig, "a");

    arb_hold_share_next = 2;
    close_request(&ex, &rig, &env, &sid);
    chimera_nfs4_close(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "CLOSE is not answered while the reference is held");
    CHECK(share_records() == 1, "and the record stays");

    release_state(&rig, st);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the release to be held back");
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "nor before the backend release");

    arb_let_share_go();
    wait_reply(&rig);
    CHECK(ex.resop.opclose.status == NFS4_OK, "CLOSE answers OK");
    CHECK(share_records() == 0, "and the record is gone by then");
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_close_with_another_reference_waits_for_it */

/* Without a share record at the backend there is nothing to wait for, and the
 * handlers answer before they return. */
static void
test_close_and_downgrade_without_a_record_answer_at_once(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    struct stateid4  sid;

    fprintf(stderr, "\ntest_close_and_downgrade_without_a_record_answer_at_once\n");
    arb_reset();
    env_open(&env, CAPS_SESSION_ONLY);
    share_rig_open(&rig, &env, false);
    open_and_wait(&rig, "a", OPEN4_SHARE_ACCESS_READ, 0);
    sid = open_denying_write(&rig, "a");

    downgrade_request(&ex, &rig, &env, &sid, OPEN4_SHARE_ACCESS_READ, 0);
    chimera_nfs4_open_downgrade(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    CHECK(rig.thread.again, "OPEN_DOWNGRADE answers before it returns");
    CHECK(ex.resop.opopen_downgrade.status == NFS4_OK, "with OK");
    sid = ex.resop.opopen_downgrade.resok4.open_stateid;
    orex_free(&ex);

    close_request(&ex, &rig, &env, &sid);
    chimera_nfs4_close(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    CHECK(rig.thread.again, "CLOSE answers before it returns");
    CHECK(ex.resop.opclose.status == NFS4_OK, "with OK");
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_close_and_downgrade_without_a_record_answer_at_once */

/* A lock stateid under owner "a"'s open, holding one range with two backend
 * records: that of its claim and one carried. */
static struct nfs_lock_state *
lock_with_two_records(
    struct share_rig *rig,
    struct env       *env,
    struct stateid4  *lock_sid)
{
    struct nfs_open_state         *st;
    struct nfs_lock_owner         *lock_owner;
    struct nfs_lock_state         *lock_state;
    struct nfs4_range_lease       *rl;
    struct chimera_vfs_file_state *fs;
    struct chimera_claim_owner     owner;
    bool                           created;

    st         = find_state(rig, "a");
    lock_owner = nfs_lock_owner_find_or_create(rig->client, "l", 1, &created);
    lock_state = nfs_lock_state_create(lock_owner, st, open_ref(env),
                                       &test_shared.nfs4_state_table, lock_sid);
    CHECK(lock_state != NULL, "the lock state");
    nfs_lock_owner_put(lock_owner);
    release_state(rig, st);

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = 1;
    owner.owner_lo   = 2;
    fs               = chimera_vfs_state_get(env->vfs->vfs_state, env->fh,
                                             env->fh_len,
                                             chimera_vfs_hash(env->fh, env->fh_len),
                                             false);
    rl = nfs4_range_lease_insert(env->vfs->vfs_state, lock_state, fs, &owner,
                                 false, 0, 10, NULL);
    CHECK(rl != NULL, "the range lock");
    rl->claim.backend_token = 5000;
    nfs4_range_lease_adopt(env->vfs->vfs_state, rl, 5001);

    return lock_state;
} /* lock_with_two_records */

/* CLOSE with byte-range locks still held: their records must be released
 * before the reply too. */
static void
test_close_waits_for_the_range_releases(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    struct stateid4  sid, lock_sid;

    fprintf(stderr, "\ntest_close_waits_for_the_range_releases\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    sid = open_denying_write(&rig, "a");
    lock_with_two_records(&rig, &env, &lock_sid);

    arb_hold_ranges = 2;
    close_request(&ex, &rig, &env, &sid);
    chimera_nfs4_close(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    WAIT_FOR(env.evpl, arb_n_held_range == 2, "both range releases to be held back");
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "CLOSE is not answered before the range releases");

    arb_let_range_go(0);
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "nor after only one of them");

    arb_let_range_go(1);
    wait_reply(&rig);
    CHECK(ex.resop.opclose.status == NFS4_OK, "CLOSE answers OK");
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_close_waits_for_the_range_releases */

/* recordmod, but with every byte-range record refused. */
static void
refuse_ranges_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE &&
        request->claim_acquire.klass == CHIMERA_VFS_CLAIM_KLASS_RANGE) {
        request->claim_acquire.r_granted = 0;
        request->claim_acquire.r_token   = 0;
        request->status                  = CHIMERA_VFS_OK;
        request->complete(request);
        return;
    }
    recordmod_dispatch(request, private_data);
} /* refuse_ranges_dispatch */

static void
kept_regrant_done(
    struct nfs4_regrant *g,
    void                *arg)
{
    atomic_store((_Atomic int *) arg, 1);
} /* kept_regrant_done */

static void
kept_wait_done(void *arg)
{
    atomic_store((_Atomic int *) arg, 1);
} /* kept_wait_done */

/* CLOSE of a lock state with kept records, left by a LOCKU whose remainders the
 * backend refused: it answers after the backend has their releases. */
static void
test_close_waits_for_the_kept_range_releases(void)
{
    struct env                      env;
    struct share_rig                rig;
    struct orex                     ex;
    struct stateid4                 sid, lock_sid;
    struct nfs_lock_state          *lock_state;
    struct chimera_vfs_release_wait wait;
    struct nfs4_regrant            *g;
    _Atomic int                     done   = 0;
    _Atomic int                     waited = 0;

    fprintf(stderr, "\ntest_close_waits_for_the_kept_range_releases\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    sid        = open_denying_write(&rig, "a");
    lock_state = lock_with_two_records(&rig, &env, &lock_sid);

    /* What LOCKU does, with both remainders refused. */
    vfs_recordmod.dispatch = refuse_ranges_dispatch;
    chimera_vfs_release_wait_arm(&wait, kept_wait_done, (void *) &waited);
    g = nfs4_range_unlock(env.thread, env.vfs->vfs_state, lock_state, 3, 5, &wait);
    CHECK(g != NULL, "the remainders need records");
    g->done     = kept_regrant_done;
    g->done_arg = &done;
    nfs4_regrant_start(g);
    WAIT_FOR(env.evpl, atomic_load(&done), "the remainders to be answered");
    nfs4_regrant_finish(g, &wait);
    chimera_vfs_release_wait_disarm(&wait);
    WAIT_FOR(env.evpl, atomic_load(&waited), "the LOCKU releases");
    vfs_recordmod.dispatch = recordmod_dispatch;
    CHECK(lock_state->n_kept == 2 && lock_state->kept[0] == 5000 &&
          lock_state->kept[1] == 5001, "both old records are kept");

    /* The unbacked remainders hold no record: only the kept ones are left. */
    arb_hold_ranges = 2;
    close_request(&ex, &rig, &env, &sid);
    chimera_nfs4_close(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    WAIT_FOR(env.evpl, arb_n_held_range == 2, "both kept releases to be held back");
    CHECK(arb_held_range[0]->claim_release.token + arb_held_range[1]->claim_release.token ==
          5000 + 5001, "they are the kept records");
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "CLOSE is not answered before the kept releases");

    arb_let_range_go(0);
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "nor after only one of them");

    arb_let_range_go(1);
    wait_reply(&rig);
    CHECK(ex.resop.opclose.status == NFS4_OK, "CLOSE answers OK");
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_close_waits_for_the_kept_range_releases */

/* Another request holds the lock state: its ranges are released when it lets
 * go, and CLOSE answers after the backend has those releases. */
static void
test_close_with_a_held_lock_state_waits_for_it(void)
{
    struct env       env;
    struct share_rig rig;
    struct orex      ex;
    struct stateid4  sid, lock_sid;
    void            *state;
    uint8_t          type;

    fprintf(stderr, "\ntest_close_with_a_held_lock_state_waits_for_it\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    sid = open_denying_write(&rig, "a");
    lock_with_two_records(&rig, &env, &lock_sid);
    CHECK(nfs_state_table_acquire(&test_shared.nfs4_state_table, &lock_sid,
                                  NFS4_SLOT_TYPE_LOCK, &state, &type) == NFS4_OK,
          "another reference to the lock state");

    arb_hold_ranges = 2;
    close_request(&ex, &rig, &env, &sid);
    chimera_nfs4_close(&rig.thread, &ex.req, &ex.argop, &ex.resop);
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "CLOSE is not answered while the reference is held");
    CHECK(arb_n_held_range == 0, "and the ranges stay");

    nfs_state_table_release(&test_shared.nfs4_state_table, state, type,
                            env.thread);
    WAIT_FOR(env.evpl, arb_n_held_range == 2, "both range releases to be held back");
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "nor before the backend range releases");

    arb_let_range_go(0);
    run_for_ms(&env, 100);
    CHECK(!rig.thread.again, "nor after only one of them");

    arb_let_range_go(1);
    wait_reply(&rig);
    CHECK(ex.resop.opclose.status == NFS4_OK, "CLOSE answers OK");
    CHECK(share_records() == 0, "and the share record is gone by then");
    orex_free(&ex);

    finish_rig(&rig, &env);
} /* test_close_with_a_held_lock_state_waits_for_it */

static void
count_wait_done(void *private_data)
{
    atomic_fetch_add((_Atomic int *) private_data, 1);
} /* count_wait_done */

/* Something else, such as lease expiry, destroys the open after CLOSE took its
 * reference.  The release is then made as CLOSE drops it, and still waited
 * for. */
static void
test_close_of_an_open_destroyed_elsewhere_waits(void)
{
    struct env                      env;
    struct share_rig                rig;
    struct nfs_open_state          *st;
    struct chimera_vfs_release_wait wait;
    _Atomic int                     done = 0;

    fprintf(stderr, "\ntest_close_of_an_open_destroyed_elsewhere_waits\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    open_denying_write(&rig, "a");
    st = find_state(&rig, "a"); /* the reference CLOSE holds */
    nfs_open_state_destroy(st, &test_shared.nfs4_state_table, env.thread);
    CHECK(share_records() == 1, "the record stays with the last reference");

    arb_hold_share_next = 2;
    chimera_vfs_release_wait_arm(&wait, count_wait_done, (void *) &done);
    evpl_mutex_lock(&st->owner->lock);
    nfs_open_state_close(st, &test_shared.nfs4_state_table, env.thread, &wait);
    chimera_vfs_release_wait_disarm(&wait);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the release to be held back");
    run_for_ms(&env, 100);
    CHECK(done == 0, "the wait is open until the backend answers");

    arb_let_share_go();
    WAIT_FOR(env.evpl, done == 1, "the wait to end");
    CHECK(share_records() == 0, "and the record is gone by then");

    finish_rig(&rig, &env);
} /* test_close_of_an_open_destroyed_elsewhere_waits */

/* A thread with a VFS thread of its own, dropping the state reference it is
 * handed.  It polls for it, so that the drop can fall on either side of the
 * CLOSE. */
struct dropper {
    struct chimera_vfs *vfs;
    _Atomic(struct nfs_open_state *) state;
    _Atomic int         delay; /* spins before the drop */
    _Atomic int         dropped;
    _Atomic int         stop;
};

static void
spin_for(int spins)
{
    for (volatile int i = 0; i < spins; i++) {
    }
} /* spin_for */

static void *
dropper_run(void *arg)
{
    struct dropper            *d    = arg;
    struct evpl_thread_config *tcfg = evpl_thread_config_init();
    struct chimera_vfs_thread *vfs_thread;
    struct evpl               *evpl;
    struct nfs_open_state     *st;

    evpl_thread_config_set_wait_ms(tcfg, 1);
    evpl       = evpl_create(tcfg);
    vfs_thread = chimera_vfs_thread_init(evpl, d->vfs);

    while (!atomic_load(&d->stop)) {
        st = atomic_exchange(&d->state, NULL);
        if (st) {
            spin_for(atomic_load(&d->delay));
            nfs_state_table_release(&test_shared.nfs4_state_table, st,
                                    NFS4_SLOT_TYPE_OPEN, vfs_thread);
            atomic_fetch_add(&d->dropped, 1);
            evpl_continue(evpl);
        } else {
            chimera_thread_sleep_us(1);
        }
    }

    chimera_vfs_thread_drain(vfs_thread);
    chimera_vfs_thread_destroy(vfs_thread);
    evpl_destroy(evpl);
    return NULL;
} /* dropper_run */

/* CLOSE against the last other reference going on another thread: whichever
 * comes first, the record is gone when CLOSE answers. */
static void
test_close_races_a_reference_dropped_elsewhere(void)
{
    struct env           env;
    struct share_rig     rig;
    struct orex          ex;
    struct stateid4      sid;
    struct dropper       d = { 0 };
    evpl_native_thread_t tid;
    int                  i;

    fprintf(stderr, "\ntest_close_races_a_reference_dropped_elsewhere\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    d.vfs = env.vfs;
    CHECK(evpl_native_thread_create(&tid, NULL, dropper_run, &d) == 0, "the second thread");

    for (i = 0; i < 500; i++) {
        sid = open_denying_write(&rig, "a");
        close_request(&ex, &rig, &env, &sid);
        /* Move the drop around the CLOSE from round to round: every other
         * round holds back the drop, the rest hold back the CLOSE. */
        atomic_store(&d.delay, (i & 1) ? (i % 100) * 200 : 0);
        atomic_store(&d.state, find_state(&rig, "a"));
        spin_for((i & 1) ? 0 : (i % 100) * 100);
        chimera_nfs4_close(&rig.thread, &ex.req, &ex.argop, &ex.resop);
        wait_reply(&rig);
        CHECK(ex.resop.opclose.status == NFS4_OK, "CLOSE answers OK");
        CHECK(share_records() == 0, "and the record is gone by then");
        orex_free(&ex);
        WAIT_FOR(env.evpl, atomic_load(&d.dropped) == i + 1, "the drop to finish");
    }

    atomic_store(&d.stop, 1);
    CHECK(evpl_native_thread_join(tid, NULL) == 0, "the second thread ends");

    finish_rig(&rig, &env);
} /* test_close_races_a_reference_dropped_elsewhere */

/* ---- thread drain -------------------------------------------------------- */

/* The CLOSE that is waiting while its NFS thread is torn down, and the backend
 * that answers it from inside that teardown. */
struct drain_close {
    struct chimera_server_nfs_thread *thread;
    struct nfs_request               *req;
    struct evpl_timer                 timer;
    int                               ticks;
    int                               replies;
    nfsstat4                          status;
};

static struct drain_close *drain_close;

/* For nfs_request_free in this file: the library does not export its own, and
 * the request here holds no session reference. */
void
nfs4_request_release_sessions(struct nfs_request *req)
{
    CHECK(req->admitted_session == NULL && req->replay_session == NULL,
          "no session reference to release");
    req->session = NULL;
} /* nfs4_request_release_sessions */

/* Runs only while the drain is pumping the loop: nothing has moved for a few
 * ticks, then the backend answers. */
static void
drain_close_tick(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct drain_close *dc = container_of(timer, struct drain_close, timer);

    CHECK(dc->replies == 0, "CLOSE is not answered before the backend release");
    CHECK(dc->thread->active_requests == 1, "and is still in flight");
    CHECK(dc->thread->cb_doorbell_armed &&
          dc->thread->shared->cb_threads == dc->thread,
          "and the thread can still be posted to");

    if (++dc->ticks == 5) {
        evpl_remove_timer(evpl, timer);
        arb_let_share_go();
    }
} /* drain_close_tick */

/* The server's own thread teardown, started while a CLOSE waits for the
 * backend: it finishes only after CLOSE has been answered. */
static void
test_thread_drain_waits_for_a_close_in_flight(void)
{
    struct env                        env;
    struct share_rig                  rig;
    struct orex                       ex;
    struct stateid4                   sid;
    struct drain_close                dc         = { 0 };
    struct evpl_rpc2_program         *programs[] = { NULL };
    struct chimera_server_nfs_thread *thread;
    struct nfs_request               *req;

    fprintf(stderr, "\ntest_thread_drain_waits_for_a_close_in_flight\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    share_rig_open(&rig, &env, false);
    sid = open_denying_write(&rig, "a");

    evpl_mutex_init(&test_shared.cb_threads_lock, NULL);
    test_shared.nfs_server = evpl_rpc2_server_init(programs, 0);
    thread                 = nfs_protocol.thread_init(env.evpl, env.thread, &test_shared);

    /* The CLOSE as dispatch would run it: a request that the thread counts. */
    close_request(&ex, &rig, &env, &sid);
    req                            = nfs_request_alloc(thread, NULL, &ex.encoding);
    req->session                   = &rig.session;
    req->args_compound             = &ex.args;
    req->res_compound.resarray     = &ex.resop;
    req->res_compound.num_resarray = 1;
    req->cred                      = env.cred;
    req->minorversion              = 1;
    req->index                     = 0;
    req->fhlen                     = env.fh_len;
    memcpy(req->fh, env.fh, env.fh_len);
    dc.thread   = thread;
    dc.req      = req;
    drain_close = &dc;

    arb_hold_share_next = 2;
    thread->active      = 1;
    chimera_nfs4_close(thread, req, &ex.argop, &ex.resop);
    thread->active = 0;
    CHECK(!thread->again, "CLOSE is waiting when it returns");
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the release to be held back");

    evpl_add_timer(env.evpl, &dc.timer, drain_close_tick, 10000);
    nfs_protocol.thread_destroy(thread);

    CHECK(dc.ticks == 5 && dc.replies == 1, "the drain waited for the CLOSE");
    CHECK(dc.status == NFS4_OK && ex.resop.opclose.status == NFS4_OK,
          "CLOSE answers OK");
    CHECK(share_records() == 0, "and the record is gone");
    CHECK(test_shared.cb_threads == NULL, "and the thread is unlisted");
    drain_close = NULL;
    orex_free(&ex);

    evpl_rpc2_server_destroy(test_shared.nfs_server);
    test_shared.nfs_server = NULL;
    evpl_mutex_destroy(&test_shared.cb_threads_lock);
    finish_rig(&rig, &env);
} /* test_thread_drain_waits_for_a_close_in_flight */

/* The OPEN path always runs with thread.active and completes inline or via
 * its resume; the compound continues only for an inactive thread, which only
 * the drain test uses, for its CLOSE's deferred reply. */
void
chimera_nfs4_compound_process(
    struct nfs_request *req,
    nfsstat4            status)
{
    if (drain_close && req == drain_close->req) {
        drain_close->replies++;
        drain_close->status = status;
        nfs_request_free(req->thread, req);
        return;
    }
    fprintf(stderr, "  FAIL: compound continued on an active test thread\n");
    abort();
} /* chimera_nfs4_compound_process */

static const char *run_filter;

#define RUN(t) \
        do { if (!run_filter || strstr(#t, run_filter)) { t(); } } while (0)

int
main(
    int    argc,
    char **argv)
{
    /* A short service sweep, so a due retry is picked up promptly. */
    setenv("CHIMERA_CLOSE_SWEEP_INTERVAL_MS", "20", 1);
    chimera_log_init();
    if (argc > 1) {
        run_filter = argv[1];
    }

    RUN(test_open_share_refused_and_waiting_leave_nothing);
    RUN(test_open_share_pending_resumes_with_its_waiters);
    RUN(test_open_share_waiters_follow_the_outcome);
    RUN(test_open_share_coalesce_widening_refused_keeps_state);
    RUN(test_open_downgrade_updates_record_and_waits_for_pending);
    RUN(test_open_share_reclaim_refused_and_fallback);
    RUN(test_open_share_reclaim_does_not_wait_for_the_token);
    RUN(test_open_share_reclaim_settles_before_the_token);
    RUN(test_close_reopen_same_owner_keeps_new_record);
    RUN(test_shutdown_keep_preserves_share_record);
    RUN(test_teardown_with_share_acquire_in_flight);
    RUN(test_open_without_share_capability_is_local_only);
    RUN(test_clone_and_copy_share_checks_use_the_right_fh);
    RUN(test_release_retried_after_backend_error);
#ifdef __linux__
    RUN(test_release_needs_no_allocation);
    RUN(test_acquire_allocation_failure_asks_to_retry);
#endif /* ifdef __linux__ */
    RUN(test_reopen_before_retry_keeps_new_record);
    RUN(test_grant_discards_a_requeued_retry);
    RUN(test_late_grant_release_is_retried);
    RUN(test_session_end_while_retry_waits);
    RUN(test_shutdown_while_retry_waits);
    RUN(test_waiting_retry_blocks_nothing);
    RUN(test_retry_leaves_a_kept_record);
    RUN(test_permanent_release_error_is_not_retried);
    RUN(test_clients_do_not_wait_for_each_other);
    RUN(test_acquire_does_not_overtake_a_release);
    RUN(test_acquire_does_not_overtake_a_shrink);
    RUN(test_one_session_stays_in_order);
    RUN(test_held_acquire_does_not_hold_a_release);
    RUN(test_acquire_waits_behind_a_queued_release);
    RUN(test_share_test_ordering);
    RUN(test_widening_replaces_an_expired_client);
    RUN(test_share_test_replaces_an_expired_client);
    RUN(test_revoke_while_a_change_is_in_flight);
    RUN(test_widening_rechecks_its_own_client);
    RUN(test_concurrent_widenings_of_one_client);
    RUN(test_widening_leaves_other_clients_to_the_backend);
    RUN(test_close_while_widening_is_taken_back);
    RUN(test_close_waits_for_the_share_release);
    RUN(test_open_downgrade_waits_for_the_share_record);
    RUN(test_close_with_another_reference_waits_for_it);
    RUN(test_close_waits_for_the_range_releases);
    RUN(test_close_waits_for_the_kept_range_releases);
    RUN(test_close_with_a_held_lock_state_waits_for_it);
    RUN(test_close_of_an_open_destroyed_elsewhere_waits);
    RUN(test_close_races_a_reference_dropped_elsewhere);
    RUN(test_close_and_downgrade_without_a_record_answer_at_once);
    RUN(test_thread_drain_waits_for_a_close_in_flight);
    /* Keep last: it abandons a request that only the arbiter still points to,
     * and the next arb_reset() would turn that into a reported leak. */
    RUN(test_shutdown_gives_up_on_an_unanswered_release);

    fprintf(stderr, "All share record tests passed!\n");
    return 0;
} /* main */
