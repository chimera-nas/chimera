// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Retry-later claim answers at the VFS level.  A shim module, "claimmod", is
 * memfs in every respect except that its dispatch counts claim acquires and
 * can answer one with a chosen status.
 */

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */
#undef NDEBUG
#include <assert.h>

#include "evpl/evpl.h"
#include "vfs/vfs.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_internal.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/sdk/vfs_attrs.h"
#include "vfs/sdk/vfs_cred.h"
#include "vfs/sdk/vfs_error.h"
#include "vfs/sdk/vfs_fh_magic.h"
#include "vfs/sdk/vfs_module.h"
#include "vfs/sdk/vfs_request.h"
#include "common/logging.h"
#include "common/macros.h"
#include "prometheus-c.h"

#define CHECK(cond, name)                                                       \
        do {                                                                    \
            if (!(cond)) {                                                      \
                fprintf(stderr, "  FAIL: %s (%s:%d)\n", name, __FILE__, __LINE__); \
                abort();                                                        \
            }                                                                   \
            fprintf(stderr, "  PASS: %s\n", name);                              \
        } while (0)

extern struct chimera_vfs_module vfs_memfs;

/* ---- the claimmod shim ------------------------------------------------- */

#define EV_MAX         32
#define EV_RELEASE     1
#define EV_SESSION_END 2

struct shim_rec {
    /* Acquires are dispatched inline on the calling (test) thread. */
    int                    acquires;
    uint8_t                acq_flags;
    uint64_t               acq_session_id;
    uint32_t               acq_keep_ms;
    uint64_t               acq_owner_session_id;
    uint8_t                acq_owner_flags;
    void                  *acq_open_hint;
    /* The owner session id/flags the most recent CLAIM_RELEASE carried. */
    _Atomic uint64_t       rel_owner_session_id;
    _Atomic int            rel_owner_flags;
    /* The status the next acquire returns; CHIMERA_VFS_OK delegates to memfs. */
    enum chimera_vfs_error answer;
    /* The status a claim session end returns. */
    enum chimera_vfs_error end_answer;
    /* Backend events in completion order.  Releases are dispatched by the VFS
     * service thread.  n_events reserves a slot with an atomic add, so a
     * waiter that sees the count may still see an unfilled slot.  A writer
     * therefore stores ev_id first and ev_kind last with release ordering;
     * ev_kind is never 0 for a real event, and a reader that load-acquires a
     * non-zero ev_kind[i] sees ev_id[i]. */
    _Atomic int            n_events;
    _Atomic int            ev_kind[EV_MAX];
    _Atomic uint64_t       ev_id[EV_MAX];

    /* Share-record requests recorded by the shim. */
    _Atomic int            share_acquires;
    _Atomic int            share_releases;
    struct {
        uint8_t  klass;
        uint8_t  flags;
        uint8_t  access;
        uint8_t  deny;
        uint64_t session_id;
        uint64_t owner_lo;
    }                      share_acq[16];
    uint8_t                share_answer[16];
    int                    share_answer_n;
    uint8_t                share_test_answer;
    enum chimera_vfs_error share_status;
    uint64_t               share_rel_owner_lo;
    uint64_t               share_rel_session;
};

static struct shim_rec shim;

static void
shim_event(
    int      kind,
    uint64_t id)
{
    int i = atomic_fetch_add(&shim.n_events, 1);

    assert(i < EV_MAX);
    atomic_store_explicit(&shim.ev_id[i], id, memory_order_relaxed);
    atomic_store_explicit(&shim.ev_kind[i], kind, memory_order_release);
} /* shim_event */

static void
claimmod_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_SESSION_END) {
        shim_event(EV_SESSION_END, request->claim_session_end.session_id);
        request->status = shim.end_answer;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RECLAIM_DONE) {
        shim_event(EV_SESSION_END, request->claim_reclaim_done.session_id);
        request->status = CHIMERA_VFS_OK;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE &&
        request->claim_release.klass == CHIMERA_VFS_CLAIM_KLASS_SHARE) {
        shim.share_rel_owner_lo = request->claim_release.owner.owner_lo;
        shim.share_rel_session  = request->claim_release.owner.session_id;
        atomic_fetch_add(&shim.share_releases, 1);
        request->status = CHIMERA_VFS_OK;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE &&
        request->claim_acquire.klass == CHIMERA_VFS_CLAIM_KLASS_SHARE) {
        int     n = atomic_fetch_add(&shim.share_acquires, 1);
        uint8_t ans;

        if (n < 16) {
            shim.share_acq[n].klass      = request->claim_acquire.klass;
            shim.share_acq[n].flags      = request->claim_acquire.flags;
            shim.share_acq[n].access     = request->claim_acquire.rev_used;
            shim.share_acq[n].deny       = request->claim_acquire.bind_deny;
            shim.share_acq[n].session_id = request->claim_acquire.session_id;
            shim.share_acq[n].owner_lo   = request->claim_acquire.owner.owner_lo;
        }

        if (request->claim_acquire.flags & CHIMERA_VFS_CLAIM_TEST) {
            ans = shim.share_test_answer;
        } else if (n < shim.share_answer_n) {
            ans = shim.share_answer[n];
        } else {
            ans = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
        }
        request->claim_acquire.r_outcome = ans;
        request->status                  = shim.share_status;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE) {
        /* memfs completes inline, and the request is gone once it has.  The
         * event is recorded after the dispatch returns, so a waiter that sees
         * it knows the backend has finished with the release. */
        uint64_t token = request->claim_release.token;

        atomic_store(&shim.rel_owner_session_id,
                     request->claim_release.owner.session_id);
        atomic_store(&shim.rel_owner_flags,
                     request->claim_release.owner.flags);
        vfs_memfs.dispatch(request, private_data);
        shim_event(EV_RELEASE, token);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE) {
        shim.acquires++;
        shim.acq_flags            = request->claim_acquire.flags;
        shim.acq_session_id       = request->claim_acquire.session_id;
        shim.acq_keep_ms          = request->claim_acquire.keep_ms;
        shim.acq_owner_session_id = request->claim_acquire.owner.session_id;
        shim.acq_owner_flags      = request->claim_acquire.owner.flags;
        shim.acq_open_hint        = request->claim_acquire.open_hint;
        if (shim.answer != CHIMERA_VFS_OK) {
            request->claim_acquire.r_granted = 0;
            request->status                  = shim.answer;
            request->complete(request);
            return;
        }
    }
    vfs_memfs.dispatch(request, private_data);
} /* claimmod_dispatch */

/* Found by chimera_vfs_init via dlsym("vfs_claimmod"), which is why the test
 * binary is linked with ENABLE_EXPORTS. */
SYMBOL_EXPORT struct chimera_vfs_module vfs_claimmod = {
    .sdk_version = CHIMERA_VFS_SDK_VERSION,
    .name        = "claimmod",
    .fh_magic    = CHIMERA_VFS_FH_MAGIC_MEMFS,
    .dispatch    = claimmod_dispatch,
};

/* ---- harness ------------------------------------------------------------ */

struct env {
    int                             done;
    enum chimera_vfs_error          status;
    struct chimera_vfs             *vfs;
    struct chimera_vfs_thread      *thread;
    struct evpl                    *evpl;
    struct prometheus_metrics      *metrics;
    struct chimera_vfs_cred         cred;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len;
    struct chimera_vfs_open_handle *handle;
    struct chimera_vfs_file_state  *file;
};

static void
wait_done(struct env *env)
{
    while (!env->done) {
        evpl_continue(env->evpl);
    }
    env->done = 0;
} /* wait_done */

static void
mount_cb(
    struct chimera_vfs_thread *thread,
    enum chimera_vfs_error     status,
    void                      *private_data)
{
    struct env *env = private_data;

    env->status = status;
    env->done   = 1;
} /* mount_cb */

static void
lookup_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    if (error_code == CHIMERA_VFS_OK) {
        memcpy(env->fh, attr->va_fh, attr->va_fh_len);
        env->fh_len = attr->va_fh_len;
    }
    env->done = 1;
} /* lookup_cb */

static void
openfh_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->handle = oh;
    env->done   = 1;
} /* openfh_cb */

static void
openat_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    struct chimera_vfs_attrs       *set_attr,
    struct chimera_vfs_attrs       *attr,
    struct chimera_vfs_attrs       *dir_pre,
    struct chimera_vfs_attrs       *dir_post,
    void                           *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->handle = oh;
    if (error_code == CHIMERA_VFS_OK) {
        memcpy(env->fh, oh->fh, oh->fh_len);
        env->fh_len = oh->fh_len;
    }
    env->done = 1;
} /* openat_cb */

/* Bring up one VFS instance whose only file module is claimmod with the given
 * capabilities, with a file "/test/f" whose handle stays open. */
static void
env_open(
    struct env *env,
    uint64_t    caps)
{
    struct chimera_vfs_module_cfg   module_cfgs[2];
    struct chimera_vfs_open_handle *mnt;
    struct chimera_vfs_attrs        sattr;
    uint8_t                         root_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        root_fh_len;

    memset(env, 0, sizeof(*env));
    memset(&shim, 0, sizeof(shim));
    chimera_vfs_cred_init_unix(&env->cred, 0, 0, 0, NULL);

    vfs_claimmod.capabilities   = caps;
    vfs_claimmod.init           = vfs_memfs.init;
    vfs_claimmod.destroy        = vfs_memfs.destroy;
    vfs_claimmod.thread_init    = vfs_memfs.thread_init;
    vfs_claimmod.thread_destroy = vfs_memfs.thread_destroy;

    env->metrics = prometheus_metrics_create(NULL, NULL, 0);
    assert(env->metrics != NULL);

    memset(module_cfgs, 0, sizeof(module_cfgs));
    strncpy(module_cfgs[0].module_name, "claimmod", sizeof(module_cfgs[0].module_name) - 1);
    strncpy(module_cfgs[1].module_name, "memkv", sizeof(module_cfgs[1].module_name) - 1);

    env->evpl = evpl_create(NULL);
    assert(env->evpl != NULL);

    /* No sync pool and no async pool: every op runs inline on its caller. */
    env->vfs = chimera_vfs_init(0, 0, module_cfgs, 2, "memkv", 60, 0, 0, 0, env->metrics);
    assert(env->vfs != NULL);

    env->thread = chimera_vfs_thread_init(env->evpl, env->vfs);
    assert(env->thread != NULL);

    chimera_vfs_mkfs(env->thread, NULL, "claimmod", "fs0", NULL, mount_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    chimera_vfs_mount(env->thread, NULL, "/test", "claimmod", "fs0", NULL, mount_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    chimera_vfs_get_root_fh(env->thread->vfs, root_fh, &root_fh_len);
    chimera_vfs_lookup(env->thread, &env->cred, root_fh, root_fh_len, "test", 4,
                       CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT, 0, lookup_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    chimera_vfs_open_fh(env->thread, &env->cred, env->fh, env->fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, openfh_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);
    mnt = env->handle;

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;

    chimera_vfs_open_at(env->thread, &env->cred, mnt, "f", 1, CHIMERA_VFS_OPEN_CREATE,
                        &sattr, CHIMERA_VFS_ATTR_FH, 0, 0, openat_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);
    chimera_vfs_release(env->thread, mnt);

    env->file = chimera_vfs_state_get(env->vfs->vfs_state, env->fh, env->fh_len,
                                      chimera_vfs_hash(env->fh, env->fh_len), true);
    assert(env->file != NULL);
} /* env_open */

static void
env_close(struct env *env)
{
    chimera_vfs_state_put(env->vfs->vfs_state, env->file);
    chimera_vfs_release(env->thread, env->handle);

    chimera_vfs_umount(env->thread, NULL, "/test", mount_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    chimera_vfs_rmfs(env->thread, NULL, "claimmod", "fs0", mount_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    chimera_vfs_thread_destroy(env->thread);
    chimera_vfs_destroy(env->vfs);
    evpl_destroy(env->evpl);
    prometheus_metrics_destroy(env->metrics);
} /* env_close */

/* memfs capabilities without AGGREGATE: a backend that arbitrates byte
 * ranges only. */
#define CAPS_PLAIN   (vfs_memfs.capabilities & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_AGGREGATE)
#define CAPS_SESSION (CAPS_PLAIN | CHIMERA_VFS_CAP_CLAIM_SESSION)
#define CAPS_SHARE   (CAPS_SESSION | CHIMERA_VFS_CAP_CLAIM_SHARE)

struct acq {
    int                               fired;
    enum chimera_vfs_claim_result result;
    struct chimera_vfs_claim_conflict conflict;
};

static void
acq_cb(
    enum chimera_vfs_claim_result            result,
    struct chimera_vfs_claim                *granted,
    const struct chimera_vfs_claim_conflict *conflict,
    void                                    *private_data)
{
    struct acq *a = private_data;

    a->fired  = 1;
    a->result = result;
    memset(&a->conflict, 0, sizeof(a->conflict));
    if (conflict) {
        a->conflict = *conflict;
    }
} /* acq_cb */

/* One direct (projecting) range acquire on the test file.  The caller owns
 * claim and ticket, and releases the claim if the result is GRANTED. */
static void
acquire_range(
    struct env                         *env,
    struct chimera_vfs_claim           *claim,
    struct chimera_vfs_pending_acquire *ticket,
    const struct chimera_claim_owner   *owner,
    uint64_t                            offset,
    uint64_t                            length,
    struct acq                         *out)
{
    memset(claim, 0, sizeof(*claim));
    memset(ticket, 0, sizeof(*ticket));
    memset(out, 0, sizeof(*out));
    chimera_vfs_claim_init_range(claim, true, false, offset, length, owner);
    chimera_vfs_claim_acquire(env->thread, env->vfs->vfs_state, env->file, claim, ticket,
                              false, false, acq_cb, NULL, out);
    assert(out->fired);
} /* acquire_range */

/* The same, for a caller that has an open handle at hand. */
static void
acquire_range_hint(
    struct env                         *env,
    struct chimera_vfs_claim           *claim,
    struct chimera_vfs_pending_acquire *ticket,
    const struct chimera_claim_owner   *owner,
    uint64_t                            offset,
    uint64_t                            length,
    struct chimera_vfs_open_handle     *hint,
    struct acq                         *out)
{
    memset(claim, 0, sizeof(*claim));
    memset(ticket, 0, sizeof(*ticket));
    memset(out, 0, sizeof(*out));
    chimera_vfs_claim_init_range(claim, true, false, offset, length, owner);
    claim->open_hint = hint;
    chimera_vfs_claim_acquire(env->thread, env->vfs->vfs_state, env->file, claim, ticket,
                              false, false, acq_cb, NULL, out);
    assert(out->fired);
} /* acquire_range_hint */

static void
init_nfs_owner(
    struct chimera_claim_owner *owner,
    uint64_t                    client,
    uint64_t                    owner_id)
{
    memset(owner, 0, sizeof(*owner));
    owner->proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner->client_key = client;
    owner->owner_lo   = owner_id;
} /* init_nfs_owner */

/* Poll until the shim has recorded `want` events and published the last of
 * them.  The service thread delivers them asynchronously; 5 s is far above
 * any healthy delay. */
static void
wait_events(int want)
{
    int tries = 0;

    assert(want > 0 && want <= EV_MAX);
    while (atomic_load(&shim.n_events) < want ||
           atomic_load_explicit(&shim.ev_kind[want - 1], memory_order_acquire) == 0) {
        usleep(1000);
        if (++tries > 5000) {
            CHECK(0, "timed out waiting for backend events");
        }
    }
} /* wait_events */

/* Wait for `want` events, then give the service thread time to deliver any
 * extra one and check the count did not grow.  Used where the point of the
 * test is that something does NOT reach the backend. */
static void
settle_events(
    int         want,
    const char *name)
{
    wait_events(want);
    usleep(100000);
    CHECK(atomic_load(&shim.n_events) == want, name);
} /* settle_events */

/* ---- tests -------------------------------------------------------------- */

static void
test_retry_denies_without_a_holder(void)
{
    struct env                         env;
    struct chimera_claim_owner         owner, other;
    struct chimera_vfs_claim           claim, other_claim;
    struct chimera_vfs_pending_acquire ticket, other_ticket;
    struct acq                         a, b;
    int                                asked;

    fprintf(stderr, "\ntest_retry_denies_without_a_holder\n");
    env_open(&env, CAPS_PLAIN);
    init_nfs_owner(&owner, 1, 1);
    init_nfs_owner(&other, 2, 2);

    shim.answer = CHIMERA_VFS_ERETRY;
    acquire_range(&env, &claim, &ticket, &owner, 100, 50, &a);
    CHECK(shim.acquires == 1, "the backend was asked once");
    CHECK(a.result == CHIMERA_CLAIM_DENIED, "ERETRY is a denial");
    CHECK(a.conflict.retry == 1, "the conflict carries the retry flag");
    CHECK(a.conflict.offset == 100 && a.conflict.length == 50,
          "the conflict names the requested range, not the whole file");

    /* A denial must roll back the optimistic local insert.  A leaked claim
     * would deny a different owner locally, without asking the backend. */
    shim.answer = CHIMERA_VFS_OK;
    asked       = shim.acquires;
    acquire_range(&env, &other_claim, &other_ticket, &other, 100, 50, &b);
    CHECK(b.result == CHIMERA_CLAIM_GRANTED, "another owner is granted the range after ERETRY");
    CHECK(shim.acquires == asked + 1, "the other owner's acquire reached the backend");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &other_claim);

    shim.answer = CHIMERA_VFS_EIO;
    acquire_range(&env, &claim, &ticket, &owner, 100, 50, &a);
    CHECK(a.result == CHIMERA_CLAIM_DENIED, "EIO is a denial");
    CHECK(a.conflict.retry == 0, "EIO does not carry the retry flag");

    shim.answer = CHIMERA_VFS_OK;
    asked       = shim.acquires;
    acquire_range(&env, &other_claim, &other_ticket, &other, 100, 50, &b);
    CHECK(b.result == CHIMERA_CLAIM_GRANTED, "another owner is granted the range after EIO");
    CHECK(shim.acquires == asked + 1, "the other owner's acquire reached the backend again");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &other_claim);

    shim.answer = CHIMERA_VFS_OK;
    acquire_range(&env, &claim, &ticket, &owner, 100, 50, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "the same range is granted once the backend answers");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    wait_events(1);

    env_close(&env);
} /* test_retry_denies_without_a_holder */

static void
test_range_only_backend_releases(void)
{
    struct env                         env;
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct acq                         a;
    uint64_t                           token;

    fprintf(stderr, "\ntest_range_only_backend_releases\n");
    env_open(&env, CAPS_PLAIN);
    init_nfs_owner(&owner, 1, 1);

    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "the range is granted");
    token = claim.backend_token;
    CHECK(token != 0, "the backend returned a token");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    wait_events(1);
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_RELEASE, "the backend saw a release");
    CHECK(atomic_load(&shim.ev_id[0]) == token, "the release names the granted token");

    env_close(&env);
} /* test_range_only_backend_releases */

static void
test_session_probe(void)
{
    struct env env;

    fprintf(stderr, "\ntest_session_probe\n");

    env_open(&env, CAPS_PLAIN);
    CHECK(chimera_vfs_claim_backend_range_capable(env.vfs->vfs_state), "plain: range capable");
    CHECK(!chimera_vfs_claim_backend_session_capable(env.vfs->vfs_state), "plain: not session capable");
    env_close(&env);

    env_open(&env, CAPS_SESSION);
    CHECK(chimera_vfs_claim_backend_range_capable(env.vfs->vfs_state), "session: range capable");
    CHECK(chimera_vfs_claim_backend_session_capable(env.vfs->vfs_state), "session: session capable");
    env_close(&env);
} /* test_session_probe */

struct probe {
    int     fired;
    int     error;
    uint8_t granted;
};

static void
probe_cb(
    enum chimera_vfs_error                     error_code,
    uint8_t                                    granted,
    uint64_t                                   token,
    const struct chimera_claim_range_conflict *bconflict,
    void                                      *private_data)
{
    struct probe *p = private_data;

    p->fired   = 1;
    p->error   = (int) error_code;
    p->granted = granted;
} /* probe_cb */

static void
test_session_fields_reach_a_capable_backend(void)
{
    struct env                         env;
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct acq                         a;
    struct probe                       p;

    fprintf(stderr, "\ntest_session_fields_reach_a_capable_backend\n");

    /* A capable module gets the session id, the keep time and the reclaim flag. */
    env_open(&env, CAPS_SESSION);
    chimera_vfs_claim_set_session_keep_ms(env.vfs->vfs_state, 5000);
    init_nfs_owner(&owner, 1, 1);
    owner.session_id = 77;
    owner.flags      = CHIMERA_CLAIM_OWNER_RECLAIM;

    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "capable: granted");
    CHECK(shim.acq_session_id == 77, "capable: the backend sees the session id");
    CHECK(shim.acq_keep_ms == 5000, "capable: the backend sees the keep time");
    CHECK((shim.acq_flags & CHIMERA_VFS_CLAIM_RECLAIM) != 0, "capable: the reclaim flag is set");
    CHECK(shim.acq_owner_session_id == 77, "capable: the owner copy carries the session id");
    CHECK((shim.acq_owner_flags & CHIMERA_CLAIM_OWNER_RECLAIM) != 0, "capable: the owner copy carries the bit");
    CHECK(claim.owner.session_id == 77, "capable: the claim keeps its session id");
    CHECK((claim.owner.flags & CHIMERA_CLAIM_OWNER_RECLAIM) == 0,
          "capable: the reclaim bit is cleared once the backend granted");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);

    /* A probe carries the session id too, and no reclaim flag. */
    owner.flags = 0;
    memset(&p, 0, sizeof(p));
    chimera_vfs_claim_backend_test_range(env.thread, env.vfs->vfs_state, env.file,
                                         env.fh, env.fh_len, env.file->fh_hash,
                                         1, 0, 10, &owner, probe_cb, &p);
    CHECK(p.fired && p.error == CHIMERA_VFS_OK, "capable: the probe completed");
    CHECK(shim.acquires == 2, "capable: the probe reached the backend");
    CHECK(shim.acq_session_id == 77, "capable: the probe carries the session id");
    CHECK((shim.acq_flags & CHIMERA_VFS_CLAIM_TEST) != 0, "capable: the probe is a TEST");
    CHECK((shim.acq_flags & CHIMERA_VFS_CLAIM_RECLAIM) == 0, "capable: the probe is not a reclaim");

    /* The two owner flags share a field: clearing the reclaim bit on grant
     * must leave the node-scoped identity bit alone. */
    owner.flags = CHIMERA_CLAIM_OWNER_UNSTABLE | CHIMERA_CLAIM_OWNER_RECLAIM;
    acquire_range(&env, &claim, &ticket, &owner, 20, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "capable: second claim granted");
    CHECK((shim.acq_flags & CHIMERA_VFS_CLAIM_RECLAIM) != 0, "capable: second claim reclaims");
    CHECK(claim.owner.flags == CHIMERA_CLAIM_OWNER_UNSTABLE,
          "capable: grant clears the reclaim bit and keeps UNSTABLE");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    wait_events(2);
    env_close(&env);

    /* A module without the capability sees none of it. */
    env_open(&env, CAPS_PLAIN);
    chimera_vfs_claim_set_session_keep_ms(env.vfs->vfs_state, 5000);
    init_nfs_owner(&owner, 1, 1);
    owner.session_id = 77;
    owner.flags      = CHIMERA_CLAIM_OWNER_RECLAIM;

    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "plain: granted");
    CHECK(shim.acq_session_id == 0, "plain: no session id");
    CHECK(shim.acq_keep_ms == 0, "plain: no keep time");
    CHECK((shim.acq_flags & CHIMERA_VFS_CLAIM_RECLAIM) == 0, "plain: no reclaim flag");
    CHECK(shim.acq_owner_session_id == 0, "plain: the owner copy has no session id");
    CHECK((shim.acq_owner_flags & CHIMERA_CLAIM_OWNER_RECLAIM) == 0, "plain: the owner copy has no reclaim bit");
    CHECK(claim.owner.session_id == 77, "plain: the claim itself still carries the id");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    wait_events(1);
    env_close(&env);
} /* test_session_fields_reach_a_capable_backend */

/* One unrelated release, to prove the queue still delivers after something
 * that must not reach the backend. */
static void
sentinel_release(struct env *env)
{
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct acq                         a;

    init_nfs_owner(&owner, 9, 9);
    acquire_range(env, &claim, &ticket, &owner, 1000, 1, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "sentinel: granted");
    chimera_vfs_claim_release(env->vfs->vfs_state, env->file, &claim);
} /* sentinel_release */

static void
test_session_end_follows_the_releases(void)
{
    struct env                         env;
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct acq                         a;
    uint64_t                           token;

    fprintf(stderr, "\ntest_session_end_follows_the_releases\n");
    env_open(&env, CAPS_SESSION);
    init_nfs_owner(&owner, 1, 1);
    owner.session_id = 77;

    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "granted");
    token = claim.backend_token;

    /* Hold the pump back so both items are queued before either is
     * dispatched: the service thread blocks on bl_dispatch_lock with the
     * release as its peeked head.  Neither enqueue takes that lock on the
     * calling thread, so this cannot deadlock.  Without it the pump could
     * dispatch the release before the session end is queued, and a session
     * end that skipped the queue or jumped to its head would still look
     * ordered. */
    evpl_mutex_lock(&env.vfs->vfs_state->bl_dispatch_lock);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    chimera_vfs_claim_backend_session_end(env.vfs->vfs_state, 77);
    evpl_mutex_unlock(&env.vfs->vfs_state->bl_dispatch_lock);

    settle_events(2, "exactly a release and a session end");
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_RELEASE, "the release comes first");
    CHECK(atomic_load(&shim.ev_id[0]) == token, "the release names the token");
    CHECK(atomic_load(&shim.ev_kind[1]) == EV_SESSION_END, "the session end comes second");
    CHECK(atomic_load(&shim.ev_id[1]) == 77, "the session end names session 77");

    env_close(&env);
} /* test_session_end_follows_the_releases */

/* A module that never declares CHIMERA_VFS_CAP_CLAIM_SESSION (CAPS_PLAIN, the
 * shape of `linux`) must see no trace of session tracking: no session id or
 * reclaim bit on acquire, none on release either, and no CLAIM_SESSION_END.
 * Without that, such a module could be handed a session id on CLAIM_RELEASE
 * with nothing ever telling it the session ended -- a standing invitation to
 * leak per-session bookkeeping it never asked to keep. */
static void
test_range_only_backend_sees_no_session_tracking(void)
{
    struct env                         env;
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct acq                         a;
    uint64_t                           token;

    fprintf(stderr,
            "\ntest_range_only_backend_sees_no_session_tracking\n");
    env_open(&env, CAPS_PLAIN);
    CHECK(!chimera_vfs_claim_backend_session_capable(env.vfs->vfs_state),
          "range-only: not session capable");

    init_nfs_owner(&owner, 1, 1);
    owner.session_id = 77;

    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "granted");
    token = claim.backend_token;

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    wait_events(1);
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_RELEASE,
          "the release reached this range-only module");
    CHECK(atomic_load(&shim.ev_id[0]) == token,
          "it names the claim's token");
    CHECK(shim.acq_owner_session_id == 0,
          "the acquire never carried the session id");
    CHECK(atomic_load(&shim.rel_owner_session_id) == 0,
          "the release carries no session id either: a module without the "
          "capability sees none of it, same as on acquire");
    env_close(&env);

    /* The client's claim session now ends, exactly as it would when the
     * client's lease expires or it reconnects on a new boot.  A
     * session-capable module would be told via CLAIM_SESSION_END and could
     * drop every claim it still keeps for session 77.  This module declared
     * no such capability, was never handed the session id to begin with, and
     * correctly hears nothing about the session ending either: */
    env_open(&env, CAPS_PLAIN);
    chimera_vfs_claim_backend_session_end(env.vfs->vfs_state, 77);
    chimera_vfs_claim_backend_reclaim_done(env.vfs->vfs_state, 77);
    sentinel_release(&env);
    settle_events(1, "only the sentinel release reached the backend");
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_RELEASE,
          "and it is the sentinel's release, not a session end");
    for (int i = 0; i < atomic_load(&shim.n_events); i++) {
        CHECK(atomic_load(&shim.ev_kind[i]) != EV_SESSION_END,
              "no event delivered to this module is ever a session end");
    }

    env_close(&env);
} /* test_range_only_backend_sees_no_session_tracking */

static void
test_session_end_is_only_for_capable_backends(void)
{
    struct env env;

    fprintf(stderr, "\ntest_session_end_is_only_for_capable_backends\n");

    /* A module without the capability is never told. */
    env_open(&env, CAPS_PLAIN);
    chimera_vfs_claim_backend_session_end(env.vfs->vfs_state, 77);
    sentinel_release(&env);
    settle_events(1, "plain: only the sentinel release reached the backend");
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_RELEASE, "plain: that event is the release");
    env_close(&env);

    /* Session id 0 means no session: nothing to end. */
    env_open(&env, CAPS_SESSION);
    chimera_vfs_claim_backend_session_end(env.vfs->vfs_state, 0);
    sentinel_release(&env);
    settle_events(1, "capable: session 0 is ignored");
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_RELEASE, "capable: only the release arrived");
    env_close(&env);
} /* test_session_end_is_only_for_capable_backends */

static void
test_session_end_error_does_not_stall(void)
{
    struct env                         env;
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct acq                         a;
    uint64_t                           token;

    fprintf(stderr, "\ntest_session_end_error_does_not_stall\n");
    env_open(&env, CAPS_SESSION);
    init_nfs_owner(&owner, 1, 1);
    owner.session_id = 77;

    shim.end_answer = CHIMERA_VFS_EIO;
    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "granted");
    token = claim.backend_token;

    /* Queue both before the pump dispatches either (see
     * test_session_end_follows_the_releases), this time with the session end
     * ahead of the release: a failing session end must not hold back the
     * release queued behind it. */
    evpl_mutex_lock(&env.vfs->vfs_state->bl_dispatch_lock);
    chimera_vfs_claim_backend_session_end(env.vfs->vfs_state, 77);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    evpl_mutex_unlock(&env.vfs->vfs_state->bl_dispatch_lock);

    wait_events(2);
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_SESSION_END, "the failing session end was delivered");
    CHECK(atomic_load(&shim.ev_kind[1]) == EV_RELEASE, "the release behind it still goes out");
    CHECK(atomic_load(&shim.ev_id[1]) == token, "and names its token");

    env_close(&env);
} /* test_session_end_error_does_not_stall */

static void
test_release_keep(void)
{
    struct env                         env;
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct acq                         a;
    uint64_t                           token;

    fprintf(stderr, "\ntest_release_keep\n");

    /* A claim of a claim session on a session-capable module is kept: the
     * backend hears nothing about it.  The sentinel release behind it proves
     * the queue works and that nothing else was queued. */
    env_open(&env, CAPS_SESSION);
    init_nfs_owner(&owner, 1, 1);
    owner.session_id = 77;
    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "keep: granted");
    token = claim.backend_token;
    CHECK(token != 0, "keep: the backend gave a token");
    CHECK(chimera_vfs_claim_release_keep(env.thread, env.vfs->vfs_state, env.file, &claim),
          "keep: kept");
    CHECK(claim.backend_token == 0, "keep: the token is forgotten");
    sentinel_release(&env);
    settle_events(1, "keep: only the sentinel release reached the backend");
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_RELEASE, "keep: that event is a release");
    CHECK(atomic_load(&shim.ev_id[0]) != token, "keep: and it is not the kept token");
    env_close(&env);

    /* No claim session: an ordinary release. */
    env_open(&env, CAPS_SESSION);
    init_nfs_owner(&owner, 1, 1);
    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "no session: granted");
    token = claim.backend_token;
    CHECK(!chimera_vfs_claim_release_keep(env.thread, env.vfs->vfs_state, env.file, &claim),
          "no session: not kept");
    settle_events(1, "no session: the release reached the backend");
    CHECK(atomic_load(&shim.ev_kind[0]) == EV_RELEASE, "no session: it is a release");
    CHECK(atomic_load(&shim.ev_id[0]) == token, "no session: of the claim's token");
    env_close(&env);

    /* A module without the capability: an ordinary release, even with a
     * session id on the owner. */
    env_open(&env, CAPS_PLAIN);
    init_nfs_owner(&owner, 1, 1);
    owner.session_id = 77;
    acquire_range(&env, &claim, &ticket, &owner, 0, 10, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "plain: granted");
    token = claim.backend_token;
    CHECK(!chimera_vfs_claim_release_keep(env.thread, env.vfs->vfs_state, env.file, &claim),
          "plain: not kept");
    settle_events(1, "plain: the release reached the backend");
    CHECK(atomic_load(&shim.ev_id[0]) == token, "plain: of the claim's token");
    env_close(&env);
} /* test_release_keep */

static void
test_open_hint_reaches_the_backend(void)
{
    struct env                         env;
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim, claim2, claim3;
    struct chimera_vfs_pending_acquire ticket, ticket2, ticket3;
    struct acq                         a, b, c;

    fprintf(stderr, "\ntest_open_hint_reaches_the_backend\n");
    env_open(&env, CAPS_SESSION);
    init_nfs_owner(&owner, 1, 1);

    acquire_range_hint(&env, &claim, &ticket, &owner, 0, 10, env.handle, &a);
    CHECK(a.result == CHIMERA_CLAIM_GRANTED, "the acquire with a hint is granted");
    CHECK(shim.acq_open_hint == (void *) env.handle, "the backend sees the open handle");
    CHECK(claim.open_hint == NULL, "the claim holds no hint once the acquire is done");

    acquire_range(&env, &claim2, &ticket2, &owner, 20, 10, &b);
    CHECK(b.result == CHIMERA_CLAIM_GRANTED, "the acquire without a hint is granted");
    CHECK(shim.acq_open_hint == NULL, "no hint is passed when the caller has none");

    shim.answer = CHIMERA_VFS_EIO;
    acquire_range_hint(&env, &claim3, &ticket3, &owner, 40, 10, env.handle, &c);
    CHECK(c.result == CHIMERA_CLAIM_DENIED, "a refused acquire with a hint is denied");
    shim.answer = CHIMERA_VFS_OK;

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim2);
    env_close(&env);
} /* test_open_hint_reaches_the_backend */

struct share_acq {
    int     fired;
    uint8_t outcome;
};

static void
share_cb(
    uint8_t outcome,
    void   *private_data)
{
    struct share_acq *sa = private_data;

    sa->outcome = outcome;
    sa->fired   = 1;
} /* share_cb */

static void
wait_share(
    struct env       *env,
    struct share_acq *sa)
{
    time_t start = time(NULL);

    while (!sa->fired) {
        evpl_continue(env->evpl);
        if (time(NULL) - start > 30) {
            CHECK(0, "timed out waiting for the share answer");
        }
    }
} /* wait_share */

static void
wait_share_releases(int want)
{
    int tries = 0;

    while (atomic_load(&shim.share_releases) < want) {
        usleep(1000);
        if (++tries > 5000) {
            CHECK(0, "timed out waiting for a share release");
        }
    }
} /* wait_share_releases */

static void
wait_share_acquires(int want)
{
    int tries = 0;

    while (atomic_load(&shim.share_acquires) < want) {
        usleep(1000);
        if (++tries > 5000) {
            CHECK(0, "timed out waiting for a share acquire");
        }
    }
} /* wait_share_acquires */

static void
share_claim_init(
    struct chimera_vfs_claim   *claim,
    struct chimera_claim_owner *owner,
    uint8_t                     access,
    uint8_t                     deny,
    uint64_t                    session)
{
    memset(claim, 0, sizeof(*claim));
    memset(owner, 0, sizeof(*owner));
    init_nfs_owner(owner, 1, 1);
    owner->session_id = 5;
    chimera_vfs_claim_init_nfs4_open(claim, access, deny, owner);
    claim->record_session_id = session;
} /* share_claim_init */

static void
test_share_acquire_update_release(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_acquire_update_release\n");
    env_open(&env, CAPS_SHARE);
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "share: the claim is linked");

    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "share: acquire granted");
    CHECK(claim.backend_share == 1, "share: the claim is marked projected");
    wait_share_acquires(1);
    CHECK(shim.share_acq[0].klass == CHIMERA_VFS_CLAIM_KLASS_SHARE, "share: klass is SHARE");
    CHECK(shim.share_acq[0].access == CHIMERA_CLAIM_R, "share: access mask");
    CHECK(shim.share_acq[0].deny == 0, "share: deny mask");
    CHECK(shim.share_acq[0].session_id == 77, "share: the claim session is sent");
    CHECK(shim.share_acq[0].owner_lo == owner.owner_lo, "share: the owner is sent");

    /* A widening update: the masks change only when the backend grants. */
    memset(&sa, 0, sizeof(sa));
    shim.share_answer[1] = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
    shim.share_answer_n  = 2;
    chimera_vfs_claim_share_update(env.thread, env.vfs->vfs_state, env.file,
                                   &claim, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W,
                                   CHIMERA_CLAIM_W, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "share: update granted");
    wait_share_acquires(2);
    CHECK(shim.share_acq[1].access == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "share: update sends the widened access");
    CHECK(shim.share_acq[1].deny == CHIMERA_CLAIM_W, "share: update sends the widened deny");
    CHECK(claim.used == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W), "share: the claim takes the access");
    CHECK(claim.denied == CHIMERA_CLAIM_W, "share: the claim takes the deny");

    /* A shrink queues an update without a callback. */
    chimera_vfs_claim_shrink(env.file, &claim, CHIMERA_CLAIM_R, 0);
    wait_share_acquires(3);
    CHECK(shim.share_acq[2].access == CHIMERA_CLAIM_R, "share: shrink sends the shrunk access");
    CHECK(shim.share_acq[2].deny == 0, "share: shrink sends the shrunk deny");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    wait_share_releases(1);
    CHECK(shim.share_rel_owner_lo == owner.owner_lo, "share: release names the owner");
    CHECK(shim.share_rel_session == 77, "share: release names the claim session");
    CHECK(claim.backend_share == 0, "share: the release clears the projection mark");
    env_close(&env);
} /* test_share_acquire_update_release */

static void
test_share_refused_and_waiting(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_refused_and_waiting\n");
    env_open(&env, CAPS_SHARE);

    /* A refused acquire is not projected and queues no release. */
    shim.share_answer[0] = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    shim.share_answer_n  = 1;
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "refused: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "refused: the callback hears refused");
    CHECK(claim.backend_share == 0, "refused: the claim is not projected");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    usleep(50000);
    CHECK(atomic_load(&shim.share_releases) == 0, "refused: no release is sent");

    /* A waiting acquire is not projected either. */
    shim.share_answer[1] = CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
    shim.share_answer_n  = 2;
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "waiting: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING, "waiting: the callback hears waiting");
    CHECK(claim.backend_share == 0, "waiting: the claim is not projected");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    env_close(&env);
} /* test_share_refused_and_waiting */

static void
test_share_backend_error_waits(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_backend_error_waits\n");
    env_open(&env, CAPS_SHARE);

    /* A backend file-open failure is not a share conflict: the WAITING outcome
     * the module reports for it must reach the caller. */
    shim.share_answer[0] = CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
    shim.share_answer_n  = 1;
    shim.share_status    = CHIMERA_VFS_ESTALE;
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "backend-estale: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING,
          "backend-estale: waiting survives the backend error");
    CHECK(claim.backend_share == 0, "backend-estale: the claim is not projected");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);

    /* An I/O error with a waiting outcome is retryable too. */
    shim.share_answer[1] = CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
    shim.share_answer_n  = 2;
    shim.share_status    = CHIMERA_VFS_EIO;
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "backend-eio: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING,
          "backend-eio: waiting survives the backend error");
    CHECK(claim.backend_share == 0, "backend-eio: the claim is not projected");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    env_close(&env);
} /* test_share_backend_error_waits */

static void
test_share_update_refused_keeps_masks(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_update_refused_keeps_masks\n");
    env_open(&env, CAPS_SHARE);
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "update-refused: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "update-refused: acquire granted");
    CHECK(claim.backend_share == 1, "update-refused: projected");

    shim.share_answer[1] = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    shim.share_answer_n  = 2;
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_update(env.thread, env.vfs->vfs_state, env.file,
                                   &claim, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W,
                                   0, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "update-refused: callback hears refused");
    CHECK(claim.used == CHIMERA_CLAIM_R, "update-refused: access stays");
    CHECK(claim.denied == 0, "update-refused: deny stays");
    CHECK(claim.backend_share == 1, "update-refused: still projected");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    wait_share_releases(1);
    env_close(&env);
} /* test_share_update_refused_keeps_masks */

static void
test_share_update_not_projected_applies_inline(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_update_not_projected_applies_inline\n");
    env_open(&env, CAPS_SESSION);
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "update-not-projected: the claim is linked");

    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_update(env.thread, env.vfs->vfs_state, env.file,
                                   &claim, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W,
                                   CHIMERA_CLAIM_W, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED,
          "update-not-projected: answered granted");
    CHECK(claim.used == CHIMERA_CLAIM_R,
          "update-not-projected: raw used stays the first open");
    CHECK(claim.advertised == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "update-not-projected: advertised updated inline");
    CHECK(claim.denied == CHIMERA_CLAIM_W,
          "update-not-projected: deny updated inline");
    CHECK(claim.token_extra == 0,
          "update-not-projected: token extra is unchanged");
    usleep(50000);
    CHECK(atomic_load(&shim.share_acquires) == 0,
          "update-not-projected: no backend call");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    env_close(&env);
} /* test_share_update_not_projected_applies_inline */

static void
test_share_test_local_and_backend(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   holder;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_test_local_and_backend\n");
    env_open(&env, CAPS_SHARE);

    /* A local open that denies read makes the read test refuse without a
     * backend call. */
    share_claim_init(&holder, &owner, CHIMERA_CLAIM_R, CHIMERA_CLAIM_R, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &holder, NULL) == CHIMERA_CLAIM_GRANTED,
          "test-local: holder linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_R, 0, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "test-local: refused locally");
    CHECK(atomic_load(&shim.share_acquires) == 0, "test-local: no backend call");

    /* A write test does not conflict with deny-read. */
    shim.share_test_answer = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_W, 0, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "test-backend: granted");
    wait_share_acquires(1);
    CHECK(shim.share_acq[0].flags & CHIMERA_VFS_CLAIM_TEST, "test-backend: TEST flag");
    CHECK(shim.share_acq[0].access == CHIMERA_CLAIM_W, "test-backend: the probed access");
    CHECK(shim.share_acq[0].deny == 0, "test-backend: no deny bits");

    /* A backend refusal is reported as refused. */
    shim.share_test_answer = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_W, 0, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "test-backend: refused by backend");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &holder);
    env_close(&env);
} /* test_share_test_local_and_backend */

/* A backend without the share-record capability still arbitrates the local
 * share claims: an SMB open's deny counts for a no-stateid NFS share test, and
 * a local widening update is refused against it.  This is the local-only
 * behavior the claim core keeps when SMB is not yet projected to a share
 * record, and the test pins it explicitly. */
static void
test_share_local_conflict_includes_smb_without_capability(void)
{
    struct env                 env;
    struct chimera_claim_owner smb_owner, nfs_owner;
    struct chimera_vfs_claim   smb_holder, nfs_claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_local_conflict_includes_smb_without_capability\n");
    env_open(&env, CAPS_SESSION);

    memset(&smb_owner, 0, sizeof(smb_owner));
    smb_owner.proto      = CHIMERA_CLAIM_PROTO_SMB2;
    smb_owner.client_key = 0xB11;
    smb_owner.owner_lo   = 7;
    chimera_vfs_claim_init_smb_open(&smb_holder,
                                    CHIMERA_CLAIM_R, CHIMERA_CLAIM_W,
                                    &smb_owner);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &smb_holder, NULL) == CHIMERA_CLAIM_GRANTED,
          "smb-holder: linked");

    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_test(env.thread, env.vfs->vfs_state, env.file,
                                 CHIMERA_CLAIM_R | CHIMERA_CLAIM_W, 0,
                                 share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "smb-deny: the local share test refuses");
    CHECK(atomic_load(&shim.share_acquires) == 0,
          "smb-deny: no backend share call without the capability");

    /* A local NFS claim can be admitted for R (SMB only denies W), but
     * widening it to add W is refused against the SMB holder. */
    memset(&nfs_owner, 0, sizeof(nfs_owner));
    init_nfs_owner(&nfs_owner, 1, 1);
    nfs_owner.session_id = 5;
    share_claim_init(&nfs_claim, &nfs_owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &nfs_claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "nfs-claim: R is admitted beside SMB deny-W");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_update(env.thread, env.vfs->vfs_state, env.file,
                                   &nfs_claim,
                                   CHIMERA_CLAIM_R | CHIMERA_CLAIM_W, 0,
                                   share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "nfs-widen: refused against the SMB deny-W holder");
    CHECK(nfs_claim.advertised == CHIMERA_CLAIM_R,
          "nfs-widen: the refused widening leaves the masks unchanged");
    CHECK(atomic_load(&shim.share_acquires) == 0,
          "nfs-widen: still no backend share call");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &nfs_claim);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &smb_holder);
    env_close(&env);
} /* test_share_local_conflict_includes_smb_without_capability */

static void
test_share_reclaim_and_fallback(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_reclaim_and_fallback\n");
    env_open(&env, CAPS_SHARE);

    /* A refused reclaim falls back to one ordinary acquire. */
    shim.share_answer[0] = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    shim.share_answer[1] = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
    shim.share_answer_n  = 2;
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    claim.reclaim_first = 1;
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "reclaim: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_reclaim(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "reclaim: the fallback is granted");
    wait_share_acquires(2);
    CHECK(shim.share_acq[0].flags & CHIMERA_VFS_CLAIM_RECLAIM, "reclaim: the first ask reclaims");
    CHECK(!(shim.share_acq[1].flags & CHIMERA_VFS_CLAIM_RECLAIM), "reclaim: the fallback is ordinary");
    CHECK(shim.share_acq[1].access == CHIMERA_CLAIM_R, "reclaim: the fallback asks the masks");
    CHECK(claim.reclaim_first == 0, "reclaim: reclaim_first is cleared");
    CHECK(claim.backend_share == 1, "reclaim: the fallback is projected");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    wait_share_releases(1);

    /* A waiting reclaim keeps reclaim_first and holds no record. */
    shim.share_answer[2] = CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
    shim.share_answer_n  = 3;
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    claim.reclaim_first = 1;
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "reclaim-waiting: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_reclaim(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING, "reclaim-waiting: waiting");
    CHECK(claim.reclaim_first == 1, "reclaim-waiting: reclaim_first stays");
    CHECK(claim.backend_share == 0, "reclaim-waiting: not projected");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    env_close(&env);
} /* test_share_reclaim_and_fallback */

static void
test_share_not_projected_without_a_session_or_capability(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_not_projected_without_a_session_or_capability\n");

    /* No claim session: the acquire is local only, with no backend call. */
    env_open(&env, CAPS_SHARE);
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 0);
    claim.owner.session_id = 0;
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "no-session: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "no-session: granted locally");
    CHECK(claim.backend_share == 0, "no-session: not projected");
    usleep(50000);
    CHECK(atomic_load(&shim.share_acquires) == 0, "no-session: no backend call");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    env_close(&env);

    /* A module without the capability: local only too. */
    env_open(&env, CAPS_SESSION);
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "no-capability: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(sa.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "no-capability: granted locally");
    CHECK(claim.backend_share == 0, "no-capability: not projected");
    usleep(50000);
    CHECK(atomic_load(&shim.share_acquires) == 0, "no-capability: no backend call");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &claim);
    env_close(&env);
} /* test_share_not_projected_without_a_session_or_capability */

static void
test_share_release_keep(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   claim;
    struct share_acq           sa;

    fprintf(stderr, "\ntest_share_release_keep\n");
    env_open(&env, CAPS_SHARE);
    share_claim_init(&claim, &owner, CHIMERA_CLAIM_R, 0, 77);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file,
                                        &claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "keep-share: the claim is linked");
    memset(&sa, 0, sizeof(sa));
    chimera_vfs_claim_share_acquire(env.thread, env.vfs->vfs_state, env.file,
                                    &claim, share_cb, &sa);
    wait_share(&env, &sa);
    CHECK(claim.backend_share == 1, "keep-share: projected");
    CHECK(chimera_vfs_claim_release_keep(env.thread, env.vfs->vfs_state,
                                         env.file, &claim),
          "keep-share: kept");
    CHECK(claim.backend_share == 0, "keep-share: the projection mark is cleared");
    usleep(50000);
    CHECK(atomic_load(&shim.share_releases) == 0, "keep-share: no share release is sent");
    env_close(&env);
} /* test_share_release_keep */

int
main(
    int    argc,
    char **argv)
{
    chimera_log_init();

    test_retry_denies_without_a_holder();
    test_range_only_backend_releases();
    test_range_only_backend_sees_no_session_tracking();
    test_session_probe();
    test_session_fields_reach_a_capable_backend();
    test_session_end_follows_the_releases();
    test_session_end_is_only_for_capable_backends();
    test_session_end_error_does_not_stall();
    test_release_keep();
    test_open_hint_reaches_the_backend();
    test_share_acquire_update_release();
    test_share_refused_and_waiting();
    test_share_backend_error_waits();
    test_share_update_refused_keeps_masks();
    test_share_update_not_projected_applies_inline();
    test_share_test_local_and_backend();
    test_share_local_conflict_includes_smb_without_capability();
    test_share_reclaim_and_fallback();
    test_share_not_projected_without_a_session_or_capability();
    test_share_release_keep();

    fprintf(stderr, "All claim session tests passed!\n");
    return 0;
} /* main */
