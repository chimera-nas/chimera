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
#include "nfs4_lease.h"
#include "nfs_common.h"
#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "server/server.h"

/* memfs with claim sessions and share records, without an aggregate token:
 * every share acquire is projected, while the OPEN cover wait stays off so
 * these tests can drive the share path directly. */
#define CAPS_SHARE        ((vfs_memfs.capabilities & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_AGGREGATE) | \
                           CHIMERA_VFS_CAP_CLAIM_SESSION | CHIMERA_VFS_CAP_CLAIM_SHARE)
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
} /* share_rig_close */

static bool
share_queue_idle(struct env *env)
{
    bool idle;

    evpl_mutex_lock(&env->file->lock);
    idle = env->file->bl_share_head == NULL && env->file->bl_share_inflight == 0;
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
test_open_share_pending_resumes_and_blocks_coalesce(void)
{
    struct env             env;
    struct share_rig       rig;
    struct orex            ex, ex2;
    struct nfs_open_state *st;
    const uint32_t         R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         RW = OPEN4_SHARE_ACCESS_BOTH;
    uint64_t               t1;

    fprintf(stderr, "\ntest_open_share_pending_resumes_and_blocks_coalesce\n");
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

    /* A second same-owner OPEN must not coalesce onto the unconfirmed state. */
    orex_open(&ex2, &rig, "o", R, 0, CLAIM_NULL);
    chimera_nfs4_open_install_and_finish(&ex2.req);
    CHECK(ex2.resop.opopen.status == NFS4ERR_DELAY,
          "a coalescing OPEN answers DELAY while the acquire is pending");
    orex_free(&ex2);
    rig.thread.again = 0;

    arb_complete_deferred();
    wait_reply(&rig);
    CHECK(ex.resop.opopen.status == NFS4_OK, "the parked OPEN resumes with OK");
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
    chimera_nfs4_open_install_and_finish(&ex2.req);
    CHECK(ex2.resop.opopen.status == NFS4ERR_DELAY,
          "a second OPEN answers DELAY while the update is pending");
    orex_free(&ex2);
    rig.thread.again = 0;

    arb_complete_deferred();
    wait_reply(&rig);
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
} /* test_open_share_pending_resumes_and_blocks_coalesce */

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

/* The OPEN path always runs with thread.active and completes inline or via
 * its resume; the compound continues only for an inactive thread, which this
 * test never uses. */
void
chimera_nfs4_compound_process(
    struct nfs_request *req,
    nfsstat4            status)
{
    (void) req;
    (void) status;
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
    chimera_log_init();
    if (argc > 1) {
        run_filter = argv[1];
    }

    RUN(test_open_share_refused_and_waiting_leave_nothing);
    RUN(test_open_share_pending_resumes_and_blocks_coalesce);
    RUN(test_open_share_coalesce_widening_refused_keeps_state);
    RUN(test_open_downgrade_updates_record_and_waits_for_pending);
    RUN(test_open_share_reclaim_refused_and_fallback);
    RUN(test_close_reopen_same_owner_keeps_new_record);
    RUN(test_shutdown_keep_preserves_share_record);
    RUN(test_teardown_with_share_acquire_in_flight);
    RUN(test_open_without_share_capability_is_local_only);
    RUN(test_clone_and_copy_share_checks_use_the_right_fh);

    fprintf(stderr, "All share record tests passed!\n");
    return 0;
} /* main */
