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
#include "nfs4_recovery.h"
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

    /* Claim session ends, written the same way. */
    _Atomic int      n_ends;
    _Atomic int      end_set[EV_MAX];
    _Atomic uint64_t end_id[EV_MAX];

    /* Reclaim-done notices, written the same way. */
    _Atomic int      n_dones;
    _Atomic int      done_set[EV_MAX];
    _Atomic uint64_t done_id[EV_MAX];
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
shim_end_event(uint64_t session_id)
{
    int i = atomic_fetch_add(&shim.n_ends, 1);

    CHECK(i < EV_MAX, "shim: end table not full");
    atomic_store_explicit(&shim.end_id[i], session_id, memory_order_relaxed);
    atomic_store_explicit(&shim.end_set[i], 1, memory_order_release);
} /* shim_end_event */

static void
claimmod_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_SESSION_END) {
        uint64_t session_id = request->claim_session_end.session_id;

        request->status = CHIMERA_VFS_OK;
        request->complete(request);
        shim_end_event(session_id);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RECLAIM_DONE) {
        int i = atomic_fetch_add(&shim.n_dones, 1);

        CHECK(i < EV_MAX, "shim: done table not full");
        atomic_store_explicit(&shim.done_id[i], request->claim_reclaim_done.session_id,
                              memory_order_relaxed);
        atomic_store_explicit(&shim.done_set[i], 1, memory_order_release);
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

/* ---- the old claim session ends at reclaim complete ---------------------- */

static void
rec_add(
    struct nfs_recovery *rec,
    const char          *owner,
    uint64_t             verifier)
{
    struct nfs_recovery_record *r = calloc(1, sizeof(*r));

    CHECK(r != NULL, "record allocated");
    r->owner_len = (uint16_t) strlen(owner);
    memcpy(r->owner_string, owner, r->owner_len);
    r->verifier = verifier;

    evpl_mutex_lock(&rec->lock);
    HASH_ADD_KEYPTR(hh, rec->to_reclaim, r->owner_string, r->owner_len, r);
    rec->pending_reclaim++;
    evpl_mutex_unlock(&rec->lock);
} /* rec_add */

static void
client_init(
    struct nfs_client *c,
    const char        *owner,
    uint64_t           verifier)
{
    memset(c, 0, sizeof(*c));
    c->owner_len = (uint16_t) strlen(owner);
    memcpy(c->owner_string, owner, c->owner_len);
    c->verifier         = verifier;
    c->claim_session_id = nfs_claim_session_id(owner, c->owner_len, verifier);
} /* client_init */

/* Forget the session ends and done notices seen so far. */
static void
shim_reset_counts(void)
{
    int i;

    atomic_store(&shim.n_ends, 0);
    atomic_store(&shim.n_dones, 0);
    for (i = 0; i < EV_MAX; i++) {
        atomic_store(&shim.end_set[i], 0);
        atomic_store(&shim.done_set[i], 0);
    }
} /* shim_reset_counts */

/* True when a done notice naming `id` was dispatched. */
static bool
done_seen(uint64_t id)
{
    int i, n = atomic_load(&shim.n_dones);

    for (i = 0; i < n && i < EV_MAX; i++) {
        if (atomic_load_explicit(&shim.done_set[i], memory_order_acquire) &&
            atomic_load_explicit(&shim.done_id[i], memory_order_relaxed) == id) {
            return true;
        }
    }
    return false;
} /* done_seen */

/* What nfs_recovery_note_returned does for a client that persisted on this
 * node, applied to the record of `owner`. */
static void
rec_mark_returned(
    struct nfs_recovery *rec,
    const char          *owner)
{
    struct nfs_recovery_record *r, *tmp;

    HASH_ITER(hh, rec->to_reclaim, r, tmp)
    {
        if (r->owner_len == strlen(owner) && memcmp(r->owner_string, owner, r->owner_len) == 0) {
            r->returned = true;
        }
    }
} /* rec_mark_returned */

#define SENTINEL_SESSION 0x5e47117e1ULL

/* The session ends are delivered by the service thread: wait, bounded, until
 * `want` of them have been published, then check that there are exactly
 * `want`. */
static void
shim_wait_ends(
    struct env *env,
    int         want)
{
    int tries = 0;

    while (atomic_load(&shim.n_ends) < want ||
           (want > 0 &&
            !atomic_load_explicit(&shim.end_set[want - 1], memory_order_acquire))) {
        usleep(1000);
        if (++tries > 5000) {
            fprintf(stderr, "  FAIL: timed out, %d of %d session ends (%s:%d)\n",
                    atomic_load(&shim.n_ends), want, __FILE__, __LINE__);
            abort();
        }
    }
    /* No extra end may follow.  A sentinel end goes down the same lane: once
     * it has run, anything queued before it has too, so the count is final.
     * The sentinel is then taken back out of the record. */
    chimera_vfs_claim_backend_session_end(env->vfs->vfs_state, SENTINEL_SESSION);
    tries = 0;
    while (!atomic_load_explicit(&shim.end_set[want], memory_order_acquire)) {
        usleep(1000);
        if (++tries > 5000) {
            fprintf(stderr, "  FAIL: timed out waiting for the sentinel end (%s:%d)\n",
                    __FILE__, __LINE__);
            abort();
        }
    }
    CHECK(atomic_load(&shim.n_ends) == want + 1 &&
          atomic_load_explicit(&shim.end_id[want], memory_order_relaxed) == SENTINEL_SESSION,
          "session end count");
    atomic_store(&shim.n_ends, want);
    atomic_store_explicit(&shim.end_set[want], 0, memory_order_relaxed);
} /* shim_wait_ends */

/* A client that returns with a new verifier gets its old claim session ended
 * exactly once, when it finishes reclaiming.  A client that returns with the
 * same verifier, or one with no persisted record, ends nothing. */
static void
test_old_session_ended_at_reclaim_complete(void)
{
    struct env                  env;
    struct nfs_recovery         rec;
    static struct nfs_client    c_new, c_same, c_none;
    struct nfs_recovery_record *r, *tmp;
    uint64_t                    old_id;

    fprintf(stderr, "\nold claim session ends at reclaim complete\n");
    env_open(&env, CAPS_SESSION);

    memset(&rec, 0, sizeof(rec));
    evpl_mutex_init(&rec.lock, NULL);
    rec.vfs = env.vfs;
    atomic_store(&rec.load_state, NFS_REC_LOAD_READY);

    /* owner "o1": persisted with verifier 10, comes back with verifier 11 */
    rec_add(&rec, "o1", 10);
    client_init(&c_new, "o1", 11);
    /* owner "o2": persisted with verifier 20, comes back with 20 */
    rec_add(&rec, "o2", 20);
    client_init(&c_same, "o2", 20);
    /* owner "o3": never persisted */
    client_init(&c_none, "o3", 30);

    /* Enough owners outstanding that the window does not close mid-test. */
    rec.pending_reclaim = 99;

    old_id = nfs_claim_session_id("o1", 2, 10);
    CHECK(old_id != c_new.claim_session_id, "ids differ");

    nfs_recovery_reclaim_complete(&rec, NULL, &c_same);
    nfs_recovery_reclaim_complete(&rec, NULL, &c_none);
    shim_wait_ends(&env, 0);

    nfs_recovery_reclaim_complete(&rec, NULL, &c_new);
    shim_wait_ends(&env, 1);
    CHECK(atomic_load_explicit(&shim.end_id[0], memory_order_relaxed) == old_id,
          "the old session id was ended");

    nfs_recovery_reclaim_complete(&rec, NULL, &c_new);
    shim_wait_ends(&env, 1);

    HASH_ITER(hh, rec.to_reclaim, r, tmp)
    {
        HASH_DEL(rec.to_reclaim, r);
        free(r);
    }
    env_close(&env);
} /* test_old_session_ended_at_reclaim_complete */

/* RECLAIM_COMPLETE of a client with a record and the same verifier sends the
 * done notice for its current session; a different verifier ends the old
 * session instead; a client with no record sends nothing; a second call sends
 * nothing more. */
static void
test_done_at_reclaim_complete(void)
{
    struct env                  env;
    struct nfs_recovery         rec;
    static struct nfs_client    c_new, c_same, c_none;
    struct nfs_recovery_record *r, *tmp;

    fprintf(stderr, "\ndone notice at reclaim complete\n");
    shim_reset_counts();
    env_open(&env, CAPS_SESSION);

    memset(&rec, 0, sizeof(rec));
    evpl_mutex_init(&rec.lock, NULL);
    rec.vfs = env.vfs;
    atomic_store(&rec.load_state, NFS_REC_LOAD_READY);

    rec_add(&rec, "o1", 10);
    client_init(&c_new, "o1", 11);   /* new verifier */
    rec_add(&rec, "o2", 20);
    client_init(&c_same, "o2", 20);  /* same verifier */
    client_init(&c_none, "o3", 30);  /* no record */
    rec.pending_reclaim = 99;

    nfs_recovery_reclaim_complete(&rec, NULL, &c_none);
    nfs_recovery_reclaim_complete(&rec, NULL, &c_new);
    shim_wait_ends(&env, 1);
    CHECK(atomic_load(&shim.n_dones) == 0,
          "no record, or a new verifier: no done notice");

    nfs_recovery_reclaim_complete(&rec, NULL, &c_same);
    shim_wait_ends(&env, 1);
    CHECK(atomic_load(&shim.n_dones) == 1 &&
          atomic_load_explicit(&shim.done_id[0], memory_order_relaxed) ==
          c_same.claim_session_id,
          "the same verifier sends the done notice for the current session");

    nfs_recovery_reclaim_complete(&rec, NULL, &c_same);
    shim_wait_ends(&env, 1);
    CHECK(atomic_load(&shim.n_dones) == 1, "a second call sends nothing more");

    HASH_ITER(hh, rec.to_reclaim, r, tmp)
    {
        HASH_DEL(rec.to_reclaim, r);
        free(r);
    }
    env_close(&env);
} /* test_done_at_reclaim_complete */

/* When the window closes, every recorded client that came back to this node and
 * was not notified gets the done notice, for the session the record names: one
 * that never sent RECLAIM_COMPLETE (a 4.0 client, including one that returned
 * with a new verifier).  A client notified at RECLAIM_COMPLETE is not notified
 * again.  A client that did not come back, and an imported record, are not
 * notified: the keep time covers them.  A second close sends nothing. */
static void
test_done_at_the_end_of_grace(void)
{
    struct env               env;
    struct nfs_recovery      rec;
    static struct nfs_client c_done;

    fprintf(stderr, "\ndone notice at the end of grace\n");
    shim_reset_counts();
    env_open(&env, CAPS_SESSION);

    memset(&rec, 0, sizeof(rec));
    evpl_mutex_init(&rec.lock, NULL);
    rec.vfs = env.vfs;
    atomic_store(&rec.load_state, NFS_REC_LOAD_READY);

    rec_add(&rec, "a", 1);   /* reclaimed with RECLAIM_COMPLETE */
    client_init(&c_done, "a", 1);
    rec_add(&rec, "b", 2);   /* never came back */
    rec_add(&rec, "c", 3);   /* 4.0 style: came back, no RECLAIM_COMPLETE */
    rec_add(&rec, "d", 4);   /* imported from another node, not back here */
    rec_add(&rec, "e", 5);   /* 4.0 style, came back with a new verifier */
    rec_mark_returned(&rec, "a");
    rec_mark_returned(&rec, "c");
    rec_mark_returned(&rec, "e");
    rec.pending_reclaim = 5;
    rec.in_grace        = true;
    rec.grace_end_ns    = 1; /* already over: the next sweep closes the window */

    nfs_recovery_reclaim_complete(&rec, NULL, &c_done);
    shim_wait_ends(&env, 0);
    CHECK(atomic_load(&shim.n_dones) == 1, "a was notified at reclaim complete");

    nfs_recovery_sweep_once(&rec, NULL);
    shim_wait_ends(&env, 0);
    CHECK(atomic_load(&shim.n_dones) == 3,
          "c and e are notified at the end of grace; a is not notified again");
    CHECK(done_seen(nfs_claim_session_id("c", 1, 3)) &&
          done_seen(nfs_claim_session_id("e", 1, 5)),
          "the notices name the sessions the records carry");
    CHECK(!done_seen(nfs_claim_session_id("b", 1, 2)) &&
          !done_seen(nfs_claim_session_id("d", 1, 4)),
          "a client that did not come back, and an imported record, are not notified");

    /* The window is closed and the records are gone: a second sweep, and a
     * RECLAIM_COMPLETE that arrives late, send nothing. */
    nfs_recovery_sweep_once(&rec, NULL);
    nfs_recovery_reclaim_complete(&rec, NULL, &c_done);
    shim_wait_ends(&env, 0);
    CHECK(atomic_load(&shim.n_dones) == 3, "a second close sends nothing more");

    env_close(&env);
} /* test_done_at_the_end_of_grace */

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

    test_old_session_ended_at_reclaim_complete();
    test_done_at_reclaim_complete();
    test_done_at_the_end_of_grace();

    fprintf(stderr, "All keep-claims teardown tests passed!\n");
    return 0;
} /* main */
