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

    fprintf(stderr, "All claim session tests passed!\n");
    return 0;
} /* main */
