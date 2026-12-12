// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * What the NFSv4 state teardown does with the byte-range claims of a lock
 * state, against a real VFS.  A shim module, "claimmod", is memfs in every
 * respect except that it records every claim release that reaches the
 * backend.  The lock state is built with two range leases, one of them
 * carrying an extra backend token, and is destroyed in three ways:
 *
 *   - the server-shutdown teardown (nfs_client_destroy_keep_claims) keeps the
 *     claims of a claim session: no backend release, carried tokens dropped
 *     from memory only;
 *   - the plain teardown (nfs_client_destroy) releases the claims and the
 *     carried tokens, each once;
 *   - the shutdown teardown still releases a claim without a session id, or on
 *     a backend without the claim session capability.
 */

#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */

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

#include "nfs4_state.h"
#include "nfs4_stateid.h"
#include "nfs4_status.h"

/* assert(3) is a no-op under NDEBUG; CHECK always evaluates and aborts. */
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

#define EV_MAX 32

struct shim_rec {
    /* Backend claim releases in completion order.  The service thread
     * delivers them; a writer stores the token first and the flag last with
     * release ordering, so a reader that load-acquires a non-zero flag sees
     * the token. */
    _Atomic int      n_events;
    _Atomic int      ev_set[EV_MAX];
    _Atomic uint64_t ev_token[EV_MAX];
};

static struct shim_rec shim;

static void
shim_release_event(uint64_t token)
{
    int i = atomic_fetch_add(&shim.n_events, 1);

    CHECK(i < EV_MAX, "shim: event table not full");
    atomic_store_explicit(&shim.ev_token[i], token, memory_order_relaxed);
    atomic_store_explicit(&shim.ev_set[i], 1, memory_order_release);
} /* shim_release_event */

static void
claimmod_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_SESSION_END) {
        request->status = CHIMERA_VFS_OK;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE) {
        /* memfs completes inline, and the request is gone once it has. */
        uint64_t token = request->claim_release.token;

        vfs_memfs.dispatch(request, private_data);
        shim_release_event(token);
        return;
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
    CHECK(env->metrics != NULL, "metrics created");

    memset(module_cfgs, 0, sizeof(module_cfgs));
    strncpy(module_cfgs[0].module_name, "claimmod", sizeof(module_cfgs[0].module_name) - 1);
    strncpy(module_cfgs[1].module_name, "memkv", sizeof(module_cfgs[1].module_name) - 1);

    env->evpl = evpl_create(NULL);
    CHECK(env->evpl != NULL, "evpl created");

    /* No sync pool and no async pool: every op runs inline on its caller. */
    env->vfs = chimera_vfs_init(0, 0, module_cfgs, 2, "memkv", 60, 0, 0, 0, env->metrics);
    CHECK(env->vfs != NULL, "vfs created");

    env->thread = chimera_vfs_thread_init(env->evpl, env->vfs);
    CHECK(env->thread != NULL, "vfs thread created");

    chimera_vfs_mkfs(env->thread, NULL, "claimmod", "fs0", NULL, mount_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "mkfs");

    chimera_vfs_mount(env->thread, NULL, "/test", "claimmod", "fs0", NULL, mount_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "mount");

    chimera_vfs_get_root_fh(env->thread->vfs, root_fh, &root_fh_len);
    chimera_vfs_lookup(env->thread, &env->cred, root_fh, root_fh_len, "test", 4,
                       CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT, 0, lookup_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "lookup mount root");

    chimera_vfs_open_fh(env->thread, &env->cred, env->fh, env->fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, openfh_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "open mount root");
    mnt = env->handle;

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;

    chimera_vfs_open_at(env->thread, &env->cred, mnt, "f", 1, CHIMERA_VFS_OPEN_CREATE,
                        &sattr, CHIMERA_VFS_ATTR_FH, 0, 0, openat_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "create file");
    chimera_vfs_release(env->thread, mnt);

    env->file = chimera_vfs_state_get(env->vfs->vfs_state, env->fh, env->fh_len,
                                      chimera_vfs_hash(env->fh, env->fh_len), true);
    CHECK(env->file != NULL, "file state");
} /* env_open */

static void
env_close(struct env *env)
{
    chimera_vfs_state_put(env->vfs->vfs_state, env->file);
    chimera_vfs_release(env->thread, env->handle);

    chimera_vfs_umount(env->thread, NULL, "/test", mount_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "umount");

    chimera_vfs_rmfs(env->thread, NULL, "claimmod", "fs0", mount_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "rmfs");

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
    int fired;
    enum chimera_vfs_claim_result result;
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
} /* acq_cb */

static void
init_nfs_owner(
    struct chimera_claim_owner *owner,
    uint64_t                    client,
    uint64_t                    owner_id,
    uint64_t                    session_id)
{
    memset(owner, 0, sizeof(*owner));
    owner->proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner->client_key = client;
    owner->owner_lo   = owner_id;
    owner->session_id = session_id;
} /* init_nfs_owner */

/* One direct range acquire on the test file into `claim`; returns its backend
 * token, which the backend gave only if it arbitrates ranges. */
static uint64_t
acquire_range(
    struct env                         *env,
    struct chimera_vfs_file_state      *file,
    struct chimera_vfs_claim           *claim,
    struct chimera_vfs_pending_acquire *ticket,
    const struct chimera_claim_owner   *owner,
    uint64_t                            offset,
    uint64_t                            length)
{
    struct acq a;

    memset(&a, 0, sizeof(a));
    memset(claim, 0, sizeof(*claim));
    memset(ticket, 0, sizeof(*ticket));
    chimera_vfs_claim_init_range(claim, true, false, offset, length, owner);
    chimera_vfs_claim_acquire(env->thread, env->vfs->vfs_state, file, claim, ticket,
                              false, false, acq_cb, NULL, &a);
    CHECK(a.fired && a.result == CHIMERA_CLAIM_GRANTED, "range acquire granted");
    CHECK(claim->backend_token != 0, "range acquire has a backend token");
    return claim->backend_token;
} /* acquire_range */

/* The tokens a scenario expects the backend to be told to release. */
struct expect {
    uint64_t tokens[EV_MAX];
    int      n;
};

/* A range lease of `lock_state` on the test file, owned by `owner`, carrying
* `n_carried` extra backend tokens (those of grants absorbed in a merge).
* Every token is recorded in `all` so a scenario can pick what it expects. */
static void
add_lease(
    struct env                       *env,
    struct nfs_lock_state            *lock_state,
    const struct chimera_claim_owner *owner,
    uint64_t                          offset,
    int                               n_carried,
    struct expect                    *all)
{
    struct nfs4_range_lease *rl = calloc(1, sizeof(*rl));
    int                      i;

    CHECK(rl != NULL, "lease allocated");

    /* The lease owns one reference to its file state, put by the cleanup. */
    rl->file_state = chimera_vfs_state_get(env->vfs->vfs_state, env->fh,
                                           env->fh_len,
                                           chimera_vfs_hash(env->fh, env->fh_len), true);
    CHECK(rl->file_state != NULL, "lease file state");

    all->tokens[all->n++] = acquire_range(env, rl->file_state, &rl->claim,
                                          &rl->ticket, owner, offset, 10);

    for (i = 0; i < n_carried; i++) {
        struct chimera_vfs_claim           other;
        struct chimera_vfs_pending_acquire other_ticket;
        uint64_t                           token;

        /* A second grant whose backend record is handed to the lease, as a
         * merge does; its claim then holds nothing at the backend. */
        acquire_range(env, rl->file_state, &other, &other_ticket, owner,
                      offset + 100 + (uint64_t) i * 10, 10);
        token = chimera_vfs_claim_backend_take_token(rl->file_state, &other);
        chimera_vfs_claim_release(env->vfs->vfs_state, rl->file_state, &other);
        /* What nfs4_range_lease_adopt does (it is not exported from the
         * server library). */
        rl->carried = realloc(rl->carried, ((size_t) rl->n_carried + 1) * sizeof(uint64_t));
        CHECK(rl->carried != NULL, "carried token array grown");
        rl->carried[rl->n_carried++] = token;
        all->tokens[all->n++]        = token;
    }

    rl->next                 = lock_state->range_leases;
    lock_state->range_leases = rl;
} /* add_lease */

/* One lock state under a fresh open, with nothing holding it but the client:
 * its cleanup runs when the client is destroyed. */
static struct nfs_lock_state *
make_lock_state(
    struct nfs_state_table *table,
    struct nfs_client      *client)
{
    struct nfs_open_owner *oo;
    struct nfs_open_state *os;
    struct nfs_lock_owner *lo;
    struct nfs_lock_state *ls;
    struct stateid4        sid, lock_sid;
    bool                   created;
    uint8_t                fh[4] = { 0x0F, 0x5E, 0xED, 0x04 };

    oo = nfs_open_owner_find_or_create(client, "owner-V", 7, &created);
    os = nfs_open_state_create(oo, 0, NULL, 0, NULL, fh, sizeof(fh),
                               OPEN4_SHARE_ACCESS_BOTH, OPEN4_SHARE_DENY_NONE,
                               /*handle_dup*/ NULL, table, &sid);
    CHECK(os != NULL, "open state created");
    lo = nfs_lock_owner_find_or_create(client, "lockowner-V", 11, &created);
    ls = nfs_lock_state_create(lo, os, NULL, table, &lock_sid);
    CHECK(ls != NULL, "lock state created");

    /* The client's hash tables keep their own references to both owners. */
    nfs_lock_owner_put(lo);
    nfs_open_owner_put(oo);
    return ls;
} /* make_lock_state */

/* A claim of a distinct range, taken and released through the ordinary path
 * after the teardown under test.  It proves the release queue is still being
 * delivered, so that the absence of an event means "not queued" rather than
 * "not yet delivered". */
static uint64_t
sentinel_release(struct env *env)
{
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    uint64_t                           token;

    init_nfs_owner(&owner, 9, 9, 0);
    token = acquire_range(env, env->file, &claim, &ticket, &owner, 5000, 1);
    chimera_vfs_claim_release(env->vfs->vfs_state, env->file, &claim);
    return token;
} /* sentinel_release */

static int
count_events_for(uint64_t token)
{
    int n = atomic_load(&shim.n_events);
    int i, count = 0;

    for (i = 0; i < n && i < EV_MAX; i++) {
        if (atomic_load_explicit(&shim.ev_set[i], memory_order_acquire) &&
            atomic_load_explicit(&shim.ev_token[i], memory_order_relaxed) == token) {
            count++;
        }
    }
    return count;
} /* count_events_for */

/* Wait until the shim has published `want` events, give the service thread
 * time to deliver any extra one, then check that exactly the expected tokens
 * were released, each once. */
static void
check_released(
    const struct expect *want,
    const char          *name)
{
    int tries = 0;
    int i;

    while (atomic_load(&shim.n_events) < want->n ||
           (want->n > 0 &&
            !atomic_load_explicit(&shim.ev_set[want->n - 1], memory_order_acquire))) {
        usleep(1000);
        if (++tries > 5000) {
            fprintf(stderr, "  FAIL: %s: timed out, %d of %d releases (%s:%d)\n",
                    name, atomic_load(&shim.n_events), want->n, __FILE__, __LINE__);
            abort();
        }
    }
    usleep(100000);
    CHECK(atomic_load(&shim.n_events) == want->n, name);
    for (i = 0; i < want->n; i++) {
        CHECK(count_events_for(want->tokens[i]) == 1, name);
    }
} /* check_released */

enum teardown {
    TEARDOWN_SHUTDOWN,
    TEARDOWN_PLAIN,
};

/* Build a lock state with two leases (the first carrying two backend tokens,
 * the second none), destroy its client the given way, and check that the
 * backend was told to release exactly the tokens listed by `released`
 * (indexes into the order the tokens were taken: claim 1, its two carried
 * tokens, claim 2), plus the sentinel. */
static void
run_scenario(
    uint64_t      caps,
    uint64_t      session_id,
    enum teardown how,
    const int    *released,
    int           n_released,
    const char   *name)
{
    struct env                 env;
    struct nfs_state_table     table;
    struct nfs_client         *client;
    struct nfs_lock_state     *ls;
    struct chimera_claim_owner owner;
    struct expect              all, want;
    int                        i;

    fprintf(stderr, "\n%s\n", name);
    env_open(&env, caps);
    nfs_state_table_init(&table, 1);
    memset(&all, 0, sizeof(all));
    memset(&want, 0, sizeof(want));

    client = nfs_client_alloc(31, "client-claims", 13, 0x7941, 1);
    ls     = make_lock_state(&table, client);
    init_nfs_owner(&owner, 31, 1, session_id);

    add_lease(&env, ls, &owner, 0, 2, &all);
    add_lease(&env, ls, &owner, 1000, 0, &all);
    CHECK(all.n == 4, "four backend tokens held");

    if (how == TEARDOWN_SHUTDOWN) {
        nfs_client_destroy_keep_claims(client, &table, env.thread);
    } else {
        nfs_client_destroy(client, &table, env.thread, true);
    }

    for (i = 0; i < n_released; i++) {
        want.tokens[want.n++] = all.tokens[released[i]];
    }
    want.tokens[want.n++] = sentinel_release(&env);
    check_released(&want, name);

    nfs_state_table_free(&table, env.thread);
    env_close(&env);
} /* run_scenario */

int
main(
    int    argc,
    char **argv)
{
    static const int all_tokens[4] = { 0, 1, 2, 3 };

    chimera_log_init();

    /* Shutdown teardown, claim session on a capable backend: nothing reaches
     * the backend (only the sentinel does), carried tokens included. */
    run_scenario(CAPS_SESSION, 77, TEARDOWN_SHUTDOWN, NULL, 0,
                 "shutdown keeps the claims of a claim session");

    /* Plain teardown of the same state: both claims and the two carried
     * tokens are released, once each. */
    run_scenario(CAPS_SESSION, 77, TEARDOWN_PLAIN, all_tokens, 4,
                 "plain destroy releases the claims and their carried tokens");

    /* Shutdown teardown, but no session id: ordinary release, carried tokens
     * released too. */
    run_scenario(CAPS_SESSION, 0, TEARDOWN_SHUTDOWN, all_tokens, 4,
                 "shutdown releases a claim without a session id");

    /* Shutdown teardown on a backend without the claim session capability. */
    run_scenario(CAPS_PLAIN, 77, TEARDOWN_SHUTDOWN, all_tokens, 4,
                 "shutdown releases the claims of a backend without the capability");

    fprintf(stderr, "All keep-claims teardown tests passed!\n");
    return 0;
} /* main */
