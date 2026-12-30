// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * What a partial LOCKU, and a LOCK over bytes the owner already holds, do to
 * the backend records of a lock state, against a real VFS.  A shim module,
 * "claimmod", is memfs in every respect except that it logs every range
 * acquire and every claim release that reaches the backend, in the order they
 * happen.
 *
 * A byte-range lock held at the backend is one record naming the whole
 * interval.  When an unlock cuts the interval, the remainders are held by the
 * node until they have records of their own.  If the old record were released
 * first, or the remainders never confirmed, the bytes would be held locally
 * but unknown to the backend, and another node could take them.  So the checks
 * are on the backend's view:
 *
 *   - every remainder gets its own record, in the owner's mode, before the old
 *     record (and the tokens it absorbed in merges) is released;
 *   - the records that are live afterwards cover exactly the bytes the owner
 *     still holds;
 *   - a refused confirmation keeps the old records;
 *   - every record taken is released exactly once, whatever happened.
 *
 * The LOCK and LOCKU sequences are also checked after every operation against a
 * byte array of what the owner holds: the local leases match it, the live
 * records cover every byte of it in its mode, and each record a lease holds
 * lies inside it and has its mode.  While no lease is unbacked (the backend
 * refused none of its remainders) the live records cover nothing else.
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

#include "nfs_common.h"
#include "nfs4_lease.h"
#include "nfs4_procs.h"
#include "nfs4_session.h"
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

/* CHECK for the steps repeated too often to report each time. */
#define REQUIRE(cond, name)                                                     \
        do {                                                                    \
            if (!(cond)) {                                                      \
                fprintf(stderr, "  FAIL: %s (%s:%d)\n", name, __FILE__, __LINE__); \
                abort();                                                        \
            }                                                                   \
        } while (0)

extern struct chimera_vfs_module vfs_memfs;

/* Referenced from nfs4_callback.c (linked in); unused here. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

/* The compound continues here when a handler completes on an inactive
 * thread; this test always runs with thread.active set, so never. */
void
chimera_nfs4_compound_process(
    struct nfs_request *req,
    nfsstat4            status)
{
    (void) req;
    (void) status;
    fprintf(stderr, "  FAIL: compound continued on an active thread\n");
    abort();
} /* chimera_nfs4_compound_process */

/* ---- the claimmod shim ------------------------------------------------- */

#define EV_MAX     4096
#define EV_ACQUIRE 1
#define EV_RELEASE 2

/* One backend event.  Written by whichever thread the backend call runs on:
 * the fields first, `set` last with release ordering. */
struct ev {
    _Atomic int set;
    int         kind;
    uint64_t    token;
    uint64_t    offset;
    uint64_t    length;
    int         exclusive;
};

static struct ev                       evs[EV_MAX];
static _Atomic int                     n_ev;

/* While deny_on is set, a range acquire whose offset lies in [deny_lo,
 * deny_hi) is refused by the backend, as a backend that lost the arbitration
 * would. */
static _Atomic int                     deny_on;
static _Atomic uint64_t                deny_lo, deny_hi;

static chimera_vfs_complete_callback_t saved_complete;

static void
ev_record(
    int      kind,
    uint64_t token,
    uint64_t offset,
    uint64_t length,
    int      exclusive)
{
    int i = atomic_fetch_add(&n_ev, 1);

    REQUIRE(i < EV_MAX, "shim: event table not full");
    evs[i].kind      = kind;
    evs[i].token     = token;
    evs[i].offset    = offset;
    evs[i].length    = length;
    evs[i].exclusive = exclusive;
    atomic_store_explicit(&evs[i].set, 1, memory_order_release);
} /* ev_record */

/* Events [0, n) that have been fully written. */
static int
ev_count(void)
{
    int n = atomic_load(&n_ev);
    int i;

    for (i = 0; i < n; i++) {
        int tries = 0;

        while (!atomic_load_explicit(&evs[i].set, memory_order_acquire)) {
            usleep(100);
            REQUIRE(++tries < 100000, "shim: event published");
        }
    }
    return n;
} /* ev_count */

static void
acquire_hook(struct chimera_vfs_request *request)
{
    chimera_vfs_complete_callback_t orig = saved_complete;

    /* The request is gone once orig has run, so log first. */
    if (request->claim_acquire.r_granted && request->claim_acquire.r_token) {
        ev_record(EV_ACQUIRE, request->claim_acquire.r_token,
                  request->claim_acquire.offset, request->claim_acquire.length,
                  request->claim_acquire.exclusive);
    }
    orig(request);
} /* acquire_hook */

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
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE &&
        request->claim_acquire.klass == CHIMERA_VFS_CLAIM_KLASS_RANGE) {
        if (atomic_load(&deny_on) &&
            request->claim_acquire.offset >= atomic_load(&deny_lo) &&
            request->claim_acquire.offset < atomic_load(&deny_hi)) {
            request->claim_acquire.r_token   = 0;
            request->claim_acquire.r_granted = 0;
            request->status                  = CHIMERA_VFS_OK;
            request->complete(request);
            return;
        }
        saved_complete    = request->complete;
        request->complete = acquire_hook;
        vfs_memfs.dispatch(request, private_data);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE) {
        /* Logged first: a release wait may fire inside the dispatch. */
        ev_record(EV_RELEASE, request->claim_release.token, 0, 0, 0);
        vfs_memfs.dispatch(request, private_data);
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

/* Bring up one VFS instance whose only file module is claimmod, with a file
 * "/test/f" whose handle stays open. */
static void
env_open(struct env *env)
{
    struct chimera_vfs_module_cfg   module_cfgs[2];
    struct chimera_vfs_open_handle *mnt;
    struct chimera_vfs_attrs        sattr;
    uint8_t                         root_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        root_fh_len;

    memset(env, 0, sizeof(*env));
    memset(evs, 0, sizeof(evs));
    atomic_store(&n_ev, 0);
    atomic_store(&deny_on, 0);
    chimera_vfs_cred_init_unix(&env->cred, 0, 0, 0, NULL);

    /* memfs without AGGREGATE: a backend that arbitrates byte ranges only.
     * CLAIM_SESSION lets a shutdown leave a session's records with it. */
    vfs_claimmod.capabilities = (vfs_memfs.capabilities & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_AGGREGATE) |
        CHIMERA_VFS_CAP_CLAIM_SESSION;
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
    uint64_t                    owner_id)
{
    memset(owner, 0, sizeof(*owner));
    owner->proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner->client_key = client;
    owner->owner_lo   = owner_id;
} /* init_nfs_owner */

/* One direct range acquire on the test file into `claim`; returns its backend
 * token. */
static uint64_t
acquire_range(
    struct env                         *env,
    struct chimera_vfs_file_state      *file,
    struct chimera_vfs_claim           *claim,
    struct chimera_vfs_pending_acquire *ticket,
    const struct chimera_claim_owner   *owner,
    bool                                exclusive,
    uint64_t                            offset,
    uint64_t                            length)
{
    struct acq a;

    memset(&a, 0, sizeof(a));
    memset(claim, 0, sizeof(*claim));
    memset(ticket, 0, sizeof(*ticket));
    chimera_vfs_claim_init_range(claim, exclusive, false, offset, length, owner);
    chimera_vfs_claim_acquire(env->thread, env->vfs->vfs_state, file, claim, ticket,
                              false, false, acq_cb, NULL, &a);
    CHECK(a.fired && a.result == CHIMERA_CLAIM_GRANTED, "range acquire granted");
    CHECK(claim->backend_token != 0, "range acquire has a backend token");
    return claim->backend_token;
} /* acquire_range */

/* One lock state under a fresh open, with nothing holding it but the client:
 * its cleanup runs when the client is destroyed. */
static struct nfs_lock_state *
make_lock_state(
    struct nfs_state_table *table,
    struct nfs_client      *client,
    struct stateid4        *lock_sid_out)
{
    struct nfs_open_owner *oo;
    struct nfs_open_state *os;
    struct nfs_lock_owner *lo;
    struct nfs_lock_state *ls;
    struct stateid4        sid, lock_sid;
    bool                   created;
    uint8_t                fh[4] = { 0x0F, 0x5E, 0xED, 0x04 };

    oo = nfs_open_owner_find_or_create(client, "owner-U", 7, &created);
    os = nfs_open_state_create(oo, 0, NULL, 0, NULL, fh, sizeof(fh),
                               OPEN4_SHARE_ACCESS_BOTH, OPEN4_SHARE_DENY_NONE,
                               /*handle_dup*/ NULL, table, &sid);
    REQUIRE(os != NULL, "open state created");
    lo = nfs_lock_owner_find_or_create(client, "lockowner-U", 11, &created);
    ls = nfs_lock_state_create(lo, os, NULL, table, &lock_sid);
    REQUIRE(ls != NULL, "lock state created");
    if (lock_sid_out) {
        *lock_sid_out = lock_sid;
    }

    /* The client's hash tables keep their own references to both owners. */
    nfs_lock_owner_put(lo);
    nfs_open_owner_put(oo);
    return ls;
} /* make_lock_state */

/* Whether a local exclusive lock of another owner on `byte` is refused. */
static bool
other_denied(
    struct env *env,
    uint64_t    byte)
{
    struct chimera_claim_owner    owner;
    struct chimera_vfs_claim      claim;
    enum chimera_vfs_claim_result result;

    init_nfs_owner(&owner, 8, 8);
    memset(&claim, 0, sizeof(claim));
    chimera_vfs_claim_init_range(&claim, true, false, byte, 1, &owner);
    result = chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file, &claim, NULL);
    if (result == CHIMERA_CLAIM_GRANTED) {
        chimera_vfs_claim_release(env->vfs->vfs_state, env->file, &claim);
        return false;
    }
    return true;
} /* other_denied */

/* ---- scenario model ----------------------------------------------------- */

#define MAX_LEASE 4
#define MAX_TOK   4

enum lease_fate {
    /* Wholly inside the unlock: released outright. */
    FATE_WHOLE,
    /* Cut by the unlock: released once its remainders are confirmed. */
    FATE_CUT,
};

struct lease_spec {
    uint64_t        offset;
    uint64_t        length;
    bool            exclusive;
    int             n_carried;
    enum lease_fate fate;
    /* Backend tokens, filled in at setup: the claim's, then the carried. */
    uint64_t        tok[MAX_TOK];
    int             n_tok;
};

struct scenario {
    const char       *name;
    struct lease_spec lease[MAX_LEASE];
    int               n_lease;
    uint64_t          unlock_start;
    uint64_t          unlock_end;
    /* The backend refuses range acquires at offsets [deny_lo, deny_hi). */
    bool              deny;
    uint64_t          deny_lo, deny_hi;
    /* Whether the unlock needs remainders confirmed at all. */
    bool              expect_regrant;
    /* After the unlock: the owner's range leases ("offset+length,..." in
     * offset order), the remainders the backend was asked to record in the
     * owner's mode ("offset+lengthx" exclusive or "s" shared, in offset
     * order), and which of the first 12 bytes the live records cover. */
    const char       *leases;
    const char       *remainders;
    const char       *live;
    /* Whether a cut lease's records are released once the unlock completes:
     * 1 yes, 0 kept (a remainder was refused), -1 not asserted. */
    int               cut_released;
};

static uint64_t
add_lease(
    struct env                       *env,
    struct nfs_lock_state            *lock_state,
    const struct chimera_claim_owner *owner,
    struct lease_spec                *spec)
{
    struct nfs4_range_lease *rl = calloc(1, sizeof(*rl));
    int                      i;

    CHECK(rl != NULL, "lease allocated");

    /* The lease owns one reference to its file state, put when it is freed. */
    rl->file_state = chimera_vfs_state_get(env->vfs->vfs_state, env->fh,
                                           env->fh_len,
                                           chimera_vfs_hash(env->fh, env->fh_len), true);
    CHECK(rl->file_state != NULL, "lease file state");

    spec->n_tok              = 0;
    spec->tok[spec->n_tok++] = acquire_range(env, rl->file_state, &rl->claim,
                                             &rl->ticket, owner, spec->exclusive,
                                             spec->offset, spec->length);

    for (i = 0; i < spec->n_carried; i++) {
        struct chimera_vfs_claim           other;
        struct chimera_vfs_pending_acquire other_ticket;
        uint64_t                           token;

        /* A second grant whose backend record is handed to the lease, as a
         * merge does; its claim then holds nothing at the backend.  It sits
         * far from the bytes under test. */
        acquire_range(env, rl->file_state, &other, &other_ticket, owner,
                      spec->exclusive, 100 + (uint64_t) i * 10, 10);
        token = chimera_vfs_claim_backend_take_token(rl->file_state, &other);
        chimera_vfs_claim_release(env->vfs->vfs_state, rl->file_state, &other);
        /* What nfs4_range_lease_adopt does. */
        rl->carried = realloc(rl->carried, ((size_t) rl->n_carried + 1) * sizeof(uint64_t));
        CHECK(rl->carried != NULL, "carried token array grown");
        rl->carried[rl->n_carried++] = token;
        spec->tok[spec->n_tok++]     = token;
    }

    rl->next                 = lock_state->range_leases;
    lock_state->range_leases = rl;
    return spec->tok[0];
} /* add_lease */

static void
flag_set(
    struct nfs4_regrant *g,
    void                *arg)
{
    atomic_store((_Atomic int *) arg, 1);
} /* flag_set */

static void
wait_flag_set(void *arg)
{
    atomic_store((_Atomic int *) arg, 1);
} /* wait_flag_set */

/* What the LOCKU handler does, minus the wire: unlock, confirm the remainders,
 * finish.  Returns whether any remainder needed confirming. */
static bool
do_unlock(
    struct env            *env,
    struct nfs_lock_state *ls,
    uint64_t               start,
    uint64_t               end)
{
    struct chimera_vfs_release_wait wait;
    struct nfs4_regrant            *g;
    _Atomic int                     waited = 0;
    _Atomic int                     done   = 0;
    int                             tries  = 0;
    bool                            regrant;

    chimera_vfs_release_wait_arm(&wait, wait_flag_set, (void *) &waited);
    g       = nfs4_range_unlock(env->thread, env->vfs->vfs_state, ls, start, end, &wait);
    regrant = g != NULL;
    if (g) {
        g->done     = flag_set;
        g->done_arg = (void *) &done;
        nfs4_regrant_start(g);
        /* memfs answers inline, so every projection has answered. */
        REQUIRE(atomic_load(&done), "every remainder answered");
        nfs4_regrant_finish(g, &wait);
    }
    chimera_vfs_release_wait_disarm(&wait);
    while (!atomic_load(&waited)) {
        usleep(1000);
        REQUIRE(++tries < 5000, "unlock releases reached the backend");
    }
    return regrant;
} /* do_unlock */

static int
cmp_u64(
    const void *a,
    const void *b)
{
    uint64_t x = *(const uint64_t *) a, y = *(const uint64_t *) b;

    return x < y ? -1 : (x > y ? 1 : 0);
} /* cmp_u64 */

/* "offset+length,..." of the owner's range leases, in offset order. */
static void
leases_string(
    struct nfs_lock_state *ls,
    char                  *out,
    size_t                 out_len)
{
    uint64_t                 off[16];
    uint64_t                 len_of[16];
    int                      n = 0, i, j;
    struct nfs4_range_lease *rl;
    size_t                   at = 0;

    for (rl = ls->range_leases; rl; rl = rl->next) {
        CHECK(n < 16, "lease table not full");
        off[n]    = rl->claim.offset;
        len_of[n] = rl->claim.length;
        n++;
    }
    /* Insertion sort by offset. */
    for (i = 1; i < n; i++) {
        for (j = i; j > 0 && off[j - 1] > off[j]; j--) {
            uint64_t t = off[j]; off[j] = off[j - 1]; off[j - 1] = t;
            t = len_of[j]; len_of[j] = len_of[j - 1]; len_of[j - 1] = t;
        }
    }
    out[0] = '\0';
    for (i = 0; i < n; i++) {
        at += (size_t) snprintf(out + at, out_len - at, "%s%llu+%llu",
                                i ? "," : "",
                                (unsigned long long) off[i],
                                (unsigned long long) len_of[i]);
    }
} /* leases_string */

/* The acquires logged from event `from` on, as "offset+length{x,s}" in offset
 * order. */
static void
acquires_string(
    int    from,
    int    to,
    char  *out,
    size_t out_len)
{
    uint64_t key[EV_MAX];
    int      idx[EV_MAX];
    int      n = 0, i, j;
    size_t   at = 0;

    for (i = from; i < to; i++) {
        /* Not the sentinel's own acquire (offset 5000). */
        if (evs[i].kind == EV_ACQUIRE && evs[i].offset < 5000) {
            key[n] = evs[i].offset;
            idx[n] = i;
            n++;
        }
    }
    for (i = 1; i < n; i++) {
        for (j = i; j > 0 && key[j - 1] > key[j]; j--) {
            uint64_t t = key[j]; key[j] = key[j - 1]; key[j - 1] = t;
            int      u = idx[j]; idx[j] = idx[j - 1]; idx[j - 1] = u;
        }
    }
    out[0] = '\0';
    for (i = 0; i < n; i++) {
        at += (size_t) snprintf(out + at, out_len - at, "%s%llu+%llu%c",
                                i ? "," : "",
                                (unsigned long long) evs[idx[i]].offset,
                                (unsigned long long) evs[idx[i]].length,
                                evs[idx[i]].exclusive ? 'x' : 's');
    }
} /* acquires_string */

static int
release_index(
    uint64_t token,
    int      n)
{
    int i, found = -1;

    for (i = 0; i < n; i++) {
        if (evs[i].kind == EV_RELEASE && evs[i].token == token) {
            REQUIRE(found < 0, "a record is released once");
            found = i;
        }
    }
    return found;
} /* release_index */

/* Which of the first 12 bytes the records still live at event `n` cover. */
static void
live_string(
    int   n,
    char *out)
{
    int i, b;

    for (b = 0; b < 12; b++) {
        out[b] = '.';
    }
    out[12] = '\0';
    for (i = 0; i < n; i++) {
        if (evs[i].kind != EV_ACQUIRE || release_index(evs[i].token, n) >= 0) {
            continue;
        }
        for (b = 0; b < 12; b++) {
            if ((uint64_t) b >= evs[i].offset &&
                (uint64_t) b - evs[i].offset < evs[i].length) {
                out[b] = 'X';
            }
        }
    }
} /* live_string */

/* A claim of a distinct range, taken and released through the ordinary path.
 * Releases are queued, so once this one has been delivered the unlock's have
 * been too. */
static uint64_t
sentinel(struct env *env)
{
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    uint64_t                           token;
    int                                tries = 0;

    init_nfs_owner(&owner, 9, 9);
    token = acquire_range(env, env->file, &claim, &ticket, &owner, true, 5000, 1);
    chimera_vfs_claim_release(env->vfs->vfs_state, env->file, &claim);
    while (release_index(token, ev_count()) < 0) {
        usleep(1000);
        CHECK(++tries < 5000, "sentinel release delivered");
    }
    usleep(50000);
    return token;
} /* sentinel */

static void
run_scenario(const struct scenario *src)
{
    struct scenario            sc = *src;
    struct env                 env;
    struct nfs_state_table     table;
    struct nfs_client         *client;
    struct nfs_lock_state     *ls;
    struct chimera_claim_owner owner;
    int                        setup_end, n, i, k;
    int                        last_remainder = -1;
    bool                       regrant;
    char                       got[128], live[16];

    fprintf(stderr, "\n%s\n", sc.name);
    env_open(&env);
    nfs_state_table_init(&table, 1);

    client = nfs_client_alloc(31, "client-split", 12, 0x7942, 1);
    ls     = make_lock_state(&table, client, NULL);
    init_nfs_owner(&owner, 31, 1);

    for (i = 0; i < sc.n_lease; i++) {
        add_lease(&env, ls, &owner, &sc.lease[i]);
    }
    setup_end = ev_count();

    if (sc.deny) {
        atomic_store(&deny_lo, sc.deny_lo);
        atomic_store(&deny_hi, sc.deny_hi);
        atomic_store(&deny_on, 1);
    }

    regrant = do_unlock(&env, ls, sc.unlock_start, sc.unlock_end);
    atomic_store(&deny_on, 0);
    CHECK(regrant == sc.expect_regrant, "remainders needed confirming as expected");
    if (sc.deny) {
        CHECK(other_denied(&env, sc.deny_lo > sc.unlock_end ? sc.deny_lo : sc.unlock_end),
              "another owner is denied the refused remainder");
    }

    sentinel(&env);
    n = ev_count();

    /* The remainders the backend was asked to record, in the owner's mode. */
    acquires_string(setup_end, n, got, sizeof(got));
    fprintf(stderr, "  remainders: %s\n", got);
    CHECK(strcmp(got, sc.remainders) == 0, "remainders recorded as expected");

    leases_string(ls, got, sizeof(got));
    fprintf(stderr, "  leases:     %s\n", got);
    CHECK(strcmp(got, sc.leases) == 0, "owner's leases as expected");

    for (i = setup_end; i < n; i++) {
        /* Skip the sentinel's own acquire (offset 5000). */
        if (evs[i].kind == EV_ACQUIRE && evs[i].offset < 5000) {
            last_remainder = i;
        }
    }

    /* What happened to the old records. */
    for (i = 0; i < sc.n_lease; i++) {
        for (k = 0; k < sc.lease[i].n_tok; k++) {
            int r = release_index(sc.lease[i].tok[k], n);

            if (sc.lease[i].fate == FATE_WHOLE) {
                CHECK(r >= 0, "a wholly unlocked record is released");
                continue;
            }
            if (sc.cut_released == 1) {
                CHECK(r >= 0, "a cut record is released once confirmed");
                /* The point of the change: never before every remainder
                 * already has a record of its own. */
                CHECK(r > last_remainder,
                      "the old record outlives the remainders' acquires");
            } else if (sc.cut_released == 0) {
                CHECK(r < 0, "a cut record is kept when a remainder is refused");
            }
        }
    }

    live_string(n, live);
    fprintf(stderr, "  live:       %s\n", live);
    if (sc.live) {
        CHECK(strcmp(live, sc.live) == 0, "live records cover what the owner holds");
    }

    /* Whatever is left goes with the client. */
    nfs_client_destroy(client, &table, env.thread, true);
    {
        int tries = 0;
        int rel, acq;

        do {
            usleep(10000);
            n   = ev_count();
            rel = acq = 0;
            for (i = 0; i < n; i++) {
                rel += evs[i].kind == EV_RELEASE;
                acq += evs[i].kind == EV_ACQUIRE;
            }
        } while (rel < acq && ++tries < 500);
        usleep(50000);
        n = ev_count();
        for (i = 0; i < n; i++) {
            if (evs[i].kind == EV_ACQUIRE) {
                CHECK(release_index(evs[i].token, n) >= 0,
                      "every record taken is released");
            }
        }
        rel = 0;
        acq = 0;
        for (i = 0; i < n; i++) {
            rel += evs[i].kind == EV_RELEASE;
            acq += evs[i].kind == EV_ACQUIRE;
        }
        CHECK(rel == acq, "no release without a record");
    }

    nfs_state_table_free(&table, env.thread);
    env_close(&env);
} /* run_scenario */

static void
add_spec(
    struct scenario *sc,
    uint64_t         offset,
    uint64_t         length,
    bool             exclusive,
    int              n_carried,
    enum lease_fate  fate)
{
    struct lease_spec *l = &sc->lease[sc->n_lease++];

    l->offset    = offset;
    l->length    = length;
    l->exclusive = exclusive;
    l->n_carried = n_carried;
    l->fate      = fate;
} /* add_spec */

/* One lease, one unlock, and what is expected of it. */
static void
run_one(
    const char *name,
    uint64_t    start,
    uint64_t    end,
    uint64_t    off,
    uint64_t    len,
    bool        exclusive,
    int         n_carried,
    bool        regrant,
    const char *leases,
    const char *remainders,
    const char *live)
{
    struct scenario sc;

    memset(&sc, 0, sizeof(sc));
    sc.name           = name;
    sc.unlock_start   = start;
    sc.unlock_end     = end;
    sc.expect_regrant = regrant;
    sc.leases         = leases;
    sc.remainders     = remainders;
    sc.live           = live;
    sc.cut_released   = 1;
    add_spec(&sc, off, len, exclusive, n_carried,
             regrant ? FATE_CUT : FATE_WHOLE);
    run_scenario(&sc);
} /* run_one */

/* The LOCKU handler against a lock state that a LOCK or another LOCKU holds.
 * A LOCK that has pinned the state is carving and regranting range leases, so
 * a LOCKU must not walk them beside it: the handler answers NFS4ERR_DELAY and
 * leaves the stateid seqid, the ranges and the gate as they were, and the
 * client retries.  The handler runs on a hand-built request; with
 * thread.active set the completion only records the status.
 *
 * holder 0: a LOCK has the state pinned (locks_inflight);
 * holder 1: another LOCKU is walking it (locku_inflight). */
static void
run_locku_refused(
    const char *name,
    int         holder)
{
    struct env                        env;
    struct chimera_server_nfs_shared *shared;
    struct chimera_server_nfs_thread  thread;
    struct nfs_request               *req;
    struct COMPOUND4args              args_compound;
    struct nfs_argop4                 argop;
    struct nfs_resop4                *resop;
    struct nfs_client                *client;
    struct nfs4_session              *session;
    struct nfs_lock_state            *ls;
    struct stateid4                   sid;
    uint32_t                          seqid;

    fprintf(stderr, "\n%s\n", name);
    env_open(&env);

    shared = calloc(1, sizeof(*shared));
    CHECK(shared != NULL, "shared state allocated");
    nfs_state_table_init(&shared->nfs4_state_table, 1);

    client = nfs_client_alloc(32, "client-refused", 14, 0x7943, 1);
    ls     = make_lock_state(&shared->nfs4_state_table, client, &sid);
    seqid  = ls->seqid;

    memset(&thread, 0, sizeof(thread));
    thread.shared     = shared;
    thread.vfs_thread = env.thread;
    thread.vfs        = env.vfs;
    thread.evpl       = env.evpl;
    thread.active     = 1;

    /* The request's session, of which only the client is read. */
    session = calloc(1, sizeof(*session));
    CHECK(session != NULL, "session allocated");
    session->client_unified = client;

    req = calloc(1, sizeof(*req));
    CHECK(req != NULL, "request allocated");
    memset(&args_compound, 0, sizeof(args_compound));
    memset(&argop, 0, sizeof(argop));
    args_compound.num_argarray     = 1;
    args_compound.argarray         = &argop;
    req->res_compound.resarray     = calloc(1, sizeof(struct nfs_resop4));
    req->res_compound.num_resarray = 1;
    CHECK(req->res_compound.resarray != NULL, "result array allocated");
    resop = &req->res_compound.resarray[0];

    req->thread        = &thread;
    req->args_compound = &args_compound;
    req->minorversion  = 1;
    req->session       = session;
    req->fhlen         = 4;
    req->index         = 0;

    argop.argop                = OP_LOCKU;
    argop.oplocku.locktype     = WRITE_LT;
    argop.oplocku.seqid        = 0;
    argop.oplocku.lock_stateid = sid;
    argop.oplocku.offset       = 0;
    argop.oplocku.length       = 4;

    if (holder == 0) {
        CHECK(nfs_lock_state_lock_begin(ls), "a LOCK pins the state");
    } else {
        CHECK(nfs_lock_state_locku_begin(ls), "another LOCKU takes the gate");
    }

    chimera_nfs4_locku(&thread, req, &argop, resop);

    CHECK(resop->oplocku.status == NFS4ERR_DELAY, "LOCKU is answered NFS4ERR_DELAY");
    CHECK(thread.again == 1, "the compound was completed");
    CHECK(req->nfs_state_ref == NULL, "the request's state reference is released");
    CHECK(ls->seqid == seqid, "the lock stateid seqid is untouched");
    if (holder == 0) {
        CHECK(!ls->locku_inflight, "the refused LOCKU did not take the gate");
        nfs_lock_state_lock_end(ls);
    } else {
        CHECK(ls->locku_inflight, "the other LOCKU still holds the gate");
        nfs_lock_state_locku_end(ls);
    }
    CHECK(nfs_lock_state_locku_begin(ls), "the gate is free once the holder is done");
    nfs_lock_state_locku_end(ls);

    nfs_client_destroy(client, &shared->nfs4_state_table, env.thread, true);
    nfs_state_table_free(&shared->nfs4_state_table, env.thread);
    free(req->res_compound.resarray);
    free(req);
    free(session);
    free(shared);
    env_close(&env);
} /* run_locku_refused */

/* ---- LOCK and LOCKU sequences against a byte model ---------------------- */

/* Cells 0..63 are bytes; the last stands for everything from 64 on, which only
 * a to-EOF range reaches. */
#define CELLS  65
#define TO_EOF UINT64_MAX

struct op {
    /* 'R' and 'W' lock [start, end) shared and exclusive; 'U' unlocks it.  A
     * zero kind ends a sequence. */
    char     kind;
    uint64_t start;
    uint64_t end;
};

struct seq_env {
    struct env                 env;
    struct nfs_state_table     table;
    struct nfs_client         *client;
    struct nfs_lock_state     *ls;
    struct chimera_claim_owner owner;
    /* '.', 'R' or 'W' per cell. */
    char                       model[CELLS];
    /* Refuse the next remainders at offsets [deny_lo, deny_hi). */
    bool                       refuse;
    /* Ops after which some lease was unbacked. */
    int                        n_unbacked;
    /* Set when the locks answer to this client's lease, as the LOCK handler
     * wires them. */
    struct nfs_client         *leased;
};

static bool
covers(
    uint64_t offset,
    uint64_t length,
    int      cell)
{
    uint64_t end = length == UINT64_MAX ? UINT64_MAX : offset + length;

    if (cell == CELLS - 1) {
        return end > CELLS - 1;
    }
    return offset <= (uint64_t) cell && (uint64_t) cell < end;
} /* covers */

/* What the LOCK handler does, minus the wire: acquire the new range, give it
 * the bytes it covers, confirm any remainders, wait for the releases, merge. */
static void
do_lock(
    struct seq_env *se,
    bool            exclusive,
    uint64_t        start,
    uint64_t        end)
{
    struct env                     *env = &se->env;
    struct chimera_vfs_release_wait wait;
    struct nfs4_range_lease        *rl = calloc(1, sizeof(*rl));
    struct nfs4_regrant            *g;
    struct acq                      a;
    _Atomic int                     waited = 0;
    _Atomic int                     done   = 0;
    int                             tries  = 0;

    REQUIRE(rl != NULL, "lease allocated");
    rl->file_state = chimera_vfs_state_get(env->vfs->vfs_state, env->fh,
                                           env->fh_len,
                                           chimera_vfs_hash(env->fh, env->fh_len), true);
    REQUIRE(rl->file_state != NULL, "lease file state");

    memset(&a, 0, sizeof(a));
    chimera_vfs_claim_init_range(&rl->claim, exclusive, false, start,
                                 end == TO_EOF ? UINT64_MAX : end - start,
                                 &se->owner);
    if (se->leased) {
        rl->claim.is_alive_cb = nfs_client_lease_alive;
        rl->claim.revoked_cb  = nfs_client_lease_revoked_cb;
        rl->claim.cb_private  = se->leased;
    }
    chimera_vfs_claim_acquire(env->thread, env->vfs->vfs_state, rl->file_state,
                              &rl->claim, &rl->ticket, false, false, acq_cb, NULL, &a);
    REQUIRE(a.fired && a.result == CHIMERA_CLAIM_GRANTED, "lock granted");

    /* The new range itself is granted: only remainders are refused. */
    atomic_store(&deny_on, se->refuse);

    chimera_vfs_release_wait_arm(&wait, wait_flag_set, (void *) &waited);
    g = nfs4_range_replace(env->thread, env->vfs->vfs_state, se->ls, rl, &wait);
    if (g) {
        g->done     = flag_set;
        g->done_arg = (void *) &done;
        nfs4_regrant_start(g);
        REQUIRE(atomic_load(&done), "every remainder answered");
        nfs4_regrant_finish(g, &wait);
    }
    chimera_vfs_release_wait_disarm(&wait);
    while (!atomic_load(&waited)) {
        usleep(100);
        REQUIRE(++tries < 50000, "lock releases reached the backend");
    }
    atomic_store(&deny_on, 0);
    nfs4_range_merge(env->thread, env->vfs->vfs_state, se->ls, rl);
} /* do_lock */

static void
do_op(
    struct seq_env  *se,
    const struct op *op)
{
    int c;

    if (op->kind == 'U') {
        atomic_store(&deny_on, se->refuse);
        (void) do_unlock(&se->env, se->ls, op->start, op->end);
        atomic_store(&deny_on, 0);
    } else {
        do_lock(se, op->kind == 'W', op->start, op->end);
    }
    for (c = 0; c < CELLS; c++) {
        if (covers(op->start, op->end == TO_EOF ? UINT64_MAX : op->end - op->start, c)) {
            se->model[c] = op->kind == 'U' ? '.' : op->kind;
        }
    }
} /* do_op */

/* The acquire of `token`, or -1. */
static int
acquire_index(
    uint64_t token,
    int      n)
{
    int i;

    for (i = 0; i < n; i++) {
        if (evs[i].kind == EV_ACQUIRE && evs[i].token == token) {
            return i;
        }
    }
    return -1;
} /* acquire_index */

/* Whether a record `lease` holds is live, inside it and of its mode. */
static bool
token_fits(
    const struct nfs4_range_lease *lease,
    uint64_t                       token,
    int                            n)
{
    int      i = acquire_index(token, n);
    uint64_t lease_end, end;

    if (i < 0 || release_index(token, n) >= 0) {
        return false;
    }
    lease_end = lease->claim.length == UINT64_MAX ? UINT64_MAX
        : lease->claim.offset + lease->claim.length;
    end = evs[i].length == UINT64_MAX ? UINT64_MAX : evs[i].offset + evs[i].length;

    return evs[i].offset >= lease->claim.offset && end <= lease_end &&
           !!evs[i].exclusive == !!(lease->claim.used & CHIMERA_CLAIM_LW);
} /* token_fits */

static bool
any_unbacked(struct seq_env *se)
{
    struct nfs4_range_lease *rl;

    for (rl = se->ls->range_leases; rl; rl = rl->next) {
        if (rl->unbacked) {
            return true;
        }
    }
    return false;
} /* any_unbacked */

/* Whether a record `lease` itself holds covers `cell`. */
static bool
lease_record_covers(
    const struct nfs4_range_lease *lease,
    int                            cell,
    int                            n)
{
    uint32_t k;

    for (k = 0; k <= lease->n_carried; k++) {
        uint64_t token = k ? lease->carried[k - 1] : lease->claim.backend_token;
        int      i     = token ? acquire_index(token, n) : -1;

        if (i >= 0 && covers(evs[i].offset, evs[i].length, cell)) {
            return true;
        }
    }
    return false;
} /* lease_record_covers */

/* Compare the leases and the live records with the model, printing what is
 * wrong. */
static bool
state_matches(struct seq_env *se)
{
    char                     local[CELLS + 1], shared[CELLS + 1], excl[CELLS + 1];
    char                     want_shared[CELLS + 1], want_excl[CELLS + 1];
    struct nfs4_range_lease *rl;
    bool                     unbacked = any_unbacked(se);
    int                      n        = ev_count();
    int                      i, c;
    uint32_t                 k;
    bool                     ok = true;

    memset(local, '.', CELLS);
    memset(shared, '.', CELLS);
    memset(excl, '.', CELLS);
    local[CELLS] = shared[CELLS] = excl[CELLS] = '\0';
    for (c = 0; c < CELLS; c++) {
        want_shared[c] = se->model[c] == 'R' ? 'R' : '.';
        want_excl[c]   = se->model[c] == 'W' ? 'W' : '.';
    }
    want_shared[CELLS] = want_excl[CELLS] = '\0';

    for (rl = se->ls->range_leases; rl; rl = rl->next) {
        for (c = 0; c < CELLS; c++) {
            if (covers(rl->claim.offset, rl->claim.length, c)) {
                if (local[c] != '.') {
                    fprintf(stderr, "  two leases hold cell %d\n", c);
                    ok = false;
                }
                local[c] = (rl->claim.used & CHIMERA_CLAIM_LW) ? 'W' : 'R';
                if (!rl->unbacked && !lease_record_covers(rl, c, n)) {
                    fprintf(stderr, "  no record of its own for cell %d of a backed lease\n", c);
                    ok = false;
                }
            }
        }
        if (rl->claim.backend_token && !token_fits(rl, rl->claim.backend_token, n)) {
            fprintf(stderr, "  lease %llu+%llu holds a record that does not fit it\n",
                    (unsigned long long) rl->claim.offset,
                    (unsigned long long) rl->claim.length);
            ok = false;
        }
        for (k = 0; k < rl->n_carried; k++) {
            if (!token_fits(rl, rl->carried[k], n)) {
                fprintf(stderr, "  lease %llu+%llu carries a record that does not fit it\n",
                        (unsigned long long) rl->claim.offset,
                        (unsigned long long) rl->claim.length);
                ok = false;
            }
        }
    }

    for (i = 0; i < n; i++) {
        if (evs[i].kind == EV_RELEASE) {
            REQUIRE(acquire_index(evs[i].token, n) >= 0, "no release without a record");
            continue;
        }
        if (release_index(evs[i].token, n) >= 0) {
            continue;
        }
        for (c = 0; c < CELLS; c++) {
            if (covers(evs[i].offset, evs[i].length, c)) {
                if (evs[i].exclusive) {
                    excl[c] = 'W';
                } else {
                    shared[c] = 'R';
                }
            }
        }
    }

    if (memcmp(local, se->model, CELLS) != 0) {
        fprintf(stderr, "  held       %.*s\n  leases     %s\n", CELLS, se->model, local);
        ok = false;
    }
    for (c = 0; c < CELLS; c++) {
        if ((se->model[c] == 'R' && shared[c] != 'R') ||
            (se->model[c] == 'W' && excl[c] != 'W')) {
            fprintf(stderr, "  held       %.*s\n  cell %d has no live record of its mode\n",
                    CELLS, se->model, c);
            ok = false;
            break;
        }
    }
    if (!unbacked) {
        if (strcmp(shared, want_shared) != 0) {
            fprintf(stderr, "  shared     %s\n  records    %s\n", want_shared, shared);
            ok = false;
        }
        if (strcmp(excl, want_excl) != 0) {
            fprintf(stderr, "  exclusive  %s\n  records    %s\n", want_excl, excl);
            ok = false;
        }
        if (se->ls->n_kept) {
            fprintf(stderr, "  records kept with no unbacked lease\n");
            ok = false;
        }
    }
    se->n_unbacked += unbacked;
    return ok;
} /* state_matches */

static void
seq_open(
    struct seq_env *se,
    uint32_t        client_id)
{
    nfs_state_table_init(&se->table, 1);
    se->client = nfs_client_alloc(client_id, "client-seq", 10, 0x7944, 1);
    se->ls     = make_lock_state(&se->table, se->client, NULL);
    init_nfs_owner(&se->owner, client_id, 1);
    memset(se->model, '.', sizeof(se->model));
    se->refuse = false;
} /* seq_open */

/* Tear the lock state down, check that every record taken was released exactly
 * once, and empty the event log. */
static void
seq_close(struct seq_env *se)
{
    int i, n, rel, acq, tries = 0;

    nfs_client_destroy(se->client, &se->table, se->env.thread, true);
    for ( ; ; ) {
        n   = ev_count();
        rel = acq = 0;
        for (i = 0; i < n; i++) {
            rel += evs[i].kind == EV_RELEASE;
            acq += evs[i].kind == EV_ACQUIRE;
        }
        if (rel >= acq || ++tries >= 5000) {
            break;
        }
        usleep(1000);
    }
    REQUIRE(rel == acq, "as many releases as records");
    for (i = 0; i < n; i++) {
        if (evs[i].kind == EV_ACQUIRE) {
            REQUIRE(release_index(evs[i].token, n) >= 0, "every record taken is released");
        }
    }
    nfs_state_table_free(&se->table, se->env.thread);
    memset(evs, 0, sizeof(evs));
    atomic_store(&n_ev, 0);
} /* seq_close */

static void
print_ops(
    const struct op *ops,
    int              n)
{
    int i;

    for (i = 0; i < n; i++) {
        fprintf(stderr, " %c[%llu,", ops[i].kind, (unsigned long long) ops[i].start);
        if (ops[i].end == TO_EOF) {
            fprintf(stderr, "EOF)");
        } else {
            fprintf(stderr, "%llu)", (unsigned long long) ops[i].end);
        }
    }
    fprintf(stderr, "\n");
} /* print_ops */

/* Run `ops`, checking after each.  Returns false at the first mismatch. */
static bool
run_ops(
    struct seq_env  *se,
    const struct op *ops)
{
    int i;

    for (i = 0; ops[i].kind; i++) {
        do_op(se, &ops[i]);
        if (!state_matches(se)) {
            fprintf(stderr, "  after:");
            print_ops(ops, i + 1);
            return false;
        }
    }
    return true;
} /* run_ops */

struct sequence {
    const char *name;
    struct op   ops[8];
};

/* *INDENT-OFF* */
static const struct sequence sequences[] = {
    { "a) a write lock inside a read lock, then unlocked",
      { { 'R', 0, 60 }, { 'W', 30, 31 }, { 'U', 30, 31 } } },
    { "a) mirrored: a read lock inside a write lock, then unlocked",
      { { 'W', 0, 60 }, { 'R', 30, 31 }, { 'U', 30, 31 } } },
    { "b) a downgrade over records a lease carries",
      { { 'W', 0, 60 }, { 'W', 20, 40 }, { 'R', 0, 60 } } },
    { "b) mirrored: an upgrade over records a lease carries",
      { { 'R', 0, 60 }, { 'R', 20, 40 }, { 'W', 0, 60 } } },
    { "c) an unlock past an upgraded byte",
      { { 'R', 0, 60 }, { 'W', 30, 31 }, { 'U', 40, TO_EOF } } },
    { "c) mirrored: an unlock past a downgraded byte",
      { { 'W', 0, 60 }, { 'R', 30, 31 }, { 'U', 40, TO_EOF } } },
    { "a write lock over several leases of both modes",
      { { 'R', 0, 10 }, { 'W', 10, 20 }, { 'R', 20, 30 }, { 'W', 5, 25 }, { 'U', 7, 22 } } },
    { "a read lock over several leases of both modes",
      { { 'W', 0, 10 }, { 'R', 10, 20 }, { 'W', 20, 30 }, { 'R', 5, 25 }, { 'U', 7, 22 } } },
    { "overlapping locks of one mode",
      { { 'W', 0, 10 }, { 'W', 5, 15 }, { 'U', 7, 8 }, { 'R', 20, 30 }, { 'R', 25, 35 },
        { 'U', 0, 27 } } },
    { "a same-mode remainder beside an other-mode one",
      { { 'R', 0, 20 }, { 'W', 20, 40 }, { 'W', 10, 30 }, { 'U', 0, 15 }, { 'U', 35, 40 } } },
    { "a lock covering older locks whole",
      { { 'R', 10, 20 }, { 'W', 30, 40 }, { 'W', 0, 50 }, { 'U', 15, 35 } } },
    { "to-EOF locks upgraded and unlocked",
      { { 'R', 0, TO_EOF }, { 'W', 30, 31 }, { 'U', 40, TO_EOF }, { 'W', 10, TO_EOF },
        { 'R', 20, TO_EOF }, { 'U', 50, TO_EOF } } },
};
/* *INDENT-ON* */

/* The records `before` named are released by the time the last op of `ops`
 * replies, and after every record that op took: the old record outlives the
 * remainders' acquires. */
static void
run_retire(
    struct seq_env *se,
    const char     *name,
    char            first,
    char            second,
    bool            cover)
{
    struct op old    = { first, 10, 20 };
    struct op change = { second, cover ? 0 : 13, cover ? 30 : 15 };
    uint64_t  token;
    int       from, n, i, release, acquires = 0;

    fprintf(stderr, "\n%s\n", name);
    seq_open(se, 41);
    do_op(se, &old);
    token = se->ls->range_leases->claim.backend_token;
    CHECK(token != 0, "the first lock has a record");
    from = ev_count();
    do_op(se, &change);
    n       = ev_count();
    release = release_index(token, n);
    CHECK(release >= 0, "the old record is released when the LOCK replies");
    for (i = from; i < n; i++) {
        if (evs[i].kind == EV_ACQUIRE) {
            REQUIRE(i < release, "the old record outlives the new acquires");
            acquires++;
        }
    }
    /* The new lock takes one record, and each remainder one more. */
    CHECK(acquires == (cover ? 1 : 3), "each remainder took its own record");
    CHECK(state_matches(se), "records match what is held");
    seq_close(se);
} /* run_retire */

/* Report and count a failure, and go on. */
#define EXPECT(cond, name)                                                      \
        do {                                                                    \
            if (cond) {                                                         \
                fprintf(stderr, "  PASS: %s\n", name);                          \
            } else {                                                            \
                fprintf(stderr, "  FAIL: %s (%s:%d)\n", name, __FILE__, __LINE__); \
                failures++;                                                     \
            }                                                                   \
        } while (0)

static int failures;

/* W[0,10) then R[3,5) with the backend refusing the tail remainder W[5,10).
 * Returns the token of the old record. */
static uint64_t
refused_lock(struct seq_env *se)
{
    struct op old    = { 'W', 0, 10 };
    struct op change = { 'R', 3, 5 };
    uint64_t  token;

    do_op(se, &old);
    token = se->ls->range_leases->claim.backend_token;

    atomic_store(&deny_lo, 5);
    atomic_store(&deny_hi, 6);
    se->refuse = true;
    do_op(se, &change);
    se->refuse = false;
    return token;
} /* refused_lock */

static uint64_t
refused_open(
    struct seq_env *se,
    const char     *name,
    uint64_t        session_id)
{
    fprintf(stderr, "\n%s\n", name);
    seq_open(se, 42);
    if (session_id) {
        nfs_claim_owner_set_session(&se->owner, session_id, false);
    }
    return refused_lock(se);
} /* refused_open */

static void
run_refused(struct seq_env *se)
{
    /* *INDENT-OFF* */
    static const struct {
        const char *name;
        struct op   op;
        /* Whether the old record is gone when the op replies. */
        bool        released;
    } after[] = {
        { "unlocking the unbacked remainder releases the kept record",
          { 'U', 5, 10 }, true },
        { "a lock of the other mode over it releases the kept record",
          { 'R', 5, 10 }, true },
        { "a lock of its mode over it releases the kept record",
          { 'W', 5, 10 }, true },
        { "a cut by an unlock gives it records and the kept one goes",
          { 'U', 7, 8 }, true },
        { "a cut by the other mode gives it records and the kept one goes",
          { 'R', 7, 8 }, true },
        { "a cut by its own mode leaves it on the kept record",
          { 'W', 7, 8 }, false },
        { "an unlock elsewhere leaves the kept record",
          { 'U', 0, 2 }, false },
    };
    /* *INDENT-ON* */
    char     got[128];
    uint64_t token;
    size_t   i;
    uint32_t k;

    token = refused_open(se, "a refused remainder stays held", 0);
    leases_string(se->ls, got, sizeof(got));
    EXPECT(strcmp(got, "0+3,3+2,5+5") == 0, "the refused remainder stays on the list");
    EXPECT(release_index(token, ev_count()) < 0, "the old record stays live");
    EXPECT(other_denied(&se->env, 7), "another owner is denied its bytes");
    EXPECT(state_matches(se), "every held byte has a record");
    seq_close(se);

    for (i = 0; i < sizeof(after) / sizeof(after[0]); i++) {
        token = refused_open(se, after[i].name, 0);
        do_op(se, &after[i].op);
        EXPECT((release_index(token, ev_count()) >= 0) == after[i].released,
               after[i].released ? "the kept record is released before the reply"
               : "the kept record stays");
        EXPECT(state_matches(se), "leases and records match what is held");
        seq_close(se);
    }

    /* Refused again when cut: still held, still on the kept record. */
    token = refused_open(se, "a second refusal keeps the record", 0);
    atomic_store(&deny_lo, 0);
    atomic_store(&deny_hi, 64);
    se->refuse = true;
    {
        struct op cut = { 'U', 7, 8 };

        do_op(se, &cut);
    }
    se->refuse = false;
    EXPECT(release_index(token, ev_count()) < 0, "the old record stays live");
    EXPECT(other_denied(&se->env, 9), "another owner is denied its bytes");
    EXPECT(state_matches(se), "every held byte has a record");
    seq_close(se);

    /* A teardown with no lease left still releases what was kept. */
    refused_open(se, "teardown releases kept records without any lease", 0);
    while (se->ls->range_leases) {
        struct nfs4_range_lease *rl = se->ls->range_leases;

        se->ls->range_leases = rl->next;
        for (k = 0; k < rl->n_carried; k++) {
            chimera_vfs_claim_backend_release_token(se->env.vfs->vfs_state,
                                                    rl->file_state, rl->carried[k]);
        }
        chimera_vfs_claim_release(se->env.vfs->vfs_state, rl->file_state, &rl->claim);
        chimera_vfs_state_put(se->env.vfs->vfs_state, rl->file_state);
        free(rl->carried);
        free(rl);
    }
    seq_close(se);
} /* run_refused */

/* Shutdown teardown: kept records stay at the backend when the claims do. */
static void
run_refused_keep(
    struct seq_env *se,
    uint64_t        session_id)
{
    uint64_t token;
    int      i, n, rel;

    token = refused_open(se, session_id ? "shutdown keeps the kept record of a claim session"
                         : "shutdown releases a kept record without a claim session",
                         session_id);
    nfs_client_destroy_keep_claims(se->client, &se->table, se->env.thread);
    sentinel(&se->env);
    n   = ev_count();
    rel = release_index(token, n) >= 0;
    EXPECT(rel == !session_id, session_id ? "the kept record is left at the backend"
           : "the kept record is released");
    if (!session_id) {
        for (i = 0; i < n; i++) {
            if (evs[i].kind == EV_ACQUIRE) {
                REQUIRE(release_index(evs[i].token, n) >= 0, "every record taken is released");
            }
        }
    }
    nfs_state_table_free(&se->table, se->env.thread);
    memset(evs, 0, sizeof(evs));
    atomic_store(&n_ev, 0);
} /* run_refused_keep */

/* Whether another owner gets an exclusive lock on the whole range, at the
 * backend too.  A granted lock is given back. */
static bool
other_locks_range(struct env *env)
{
    struct chimera_claim_owner         owner;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
    struct acq                         a;

    init_nfs_owner(&owner, 8, 8);
    memset(&a, 0, sizeof(a));
    memset(&claim, 0, sizeof(claim));
    memset(&ticket, 0, sizeof(ticket));
    chimera_vfs_claim_init_range(&claim, true, false, 0, 10, &owner);
    chimera_vfs_claim_acquire(env->thread, env->vfs->vfs_state, env->file, &claim, &ticket,
                              false, false, acq_cb, NULL, &a);
    REQUIRE(a.fired, "the other owner is answered");
    if (a.result != CHIMERA_CLAIM_GRANTED) {
        return false;
    }
    REQUIRE(claim.backend_token != 0, "the other owner's lock has a record");
    chimera_vfs_claim_release(env->vfs->vfs_state, env->file, &claim);
    return true;
} /* other_locks_range */

/* Records taken and not yet released; release_index aborts on a second
 * release of one. */
static int
live_records(int n)
{
    int i, live = 0;

    for (i = 0; i < n; i++) {
        if (evs[i].kind == EV_ACQUIRE) {
            live += release_index(evs[i].token, n) < 0;
        }
    }
    return live;
} /* live_records */

static int
release_events(int n)
{
    int i, rel = 0;

    for (i = 0; i < n; i++) {
        rel += evs[i].kind == EV_RELEASE;
    }
    return rel;
} /* release_events */

/* The client's lease expires while a remainder is unbacked, through the lease
 * sweep: lapse into courtesy, teardown by a later sweep, then the tombstone's
 * retirement.  The teardown comes either from the courtesy window closing or,
 * with `reclaimed`, from another owner's request revoking the courtesy claims,
 * which leaves the kept record for the sweep. */
static void
run_refused_expiry(bool reclaimed)
{
    struct seq_env                   *se = calloc(1, sizeof(*se));
    struct chimera_server_nfs_shared *shared;
    struct chimera_server_nfs_thread  thread;
    struct nfs4_client_principal      principal;
    struct nfs4_exchange_id_result    result;
    struct nfs4_client               *record;
    struct nfs_client                *client, *replaced = NULL;
    uint64_t                          token;
    int                               n, released;

    REQUIRE(se != NULL, "sequence state allocated");
    fprintf(stderr, "\n%s\n", reclaimed
            ? "a courtesy client with a kept record is reclaimed by another owner"
            : "a courtesy client with a kept record runs out of courtesy");
    env_open(&se->env);

    shared = calloc(1, sizeof(*shared));
    REQUIRE(shared != NULL, "shared state allocated");
    nfs4_client_table_init(&shared->nfs4_shared_clients);
    nfs_state_table_init(&shared->nfs4_state_table, 1);
    nfs_layout_table_init(&shared->nfs4_layout_table);
    evpl_mutex_init(&shared->nfs4_recovery.lock, NULL);
    shared->nfs4_recovery.persistence_disabled = true;
    shared->nfs_lease_time_s                   = 1;
    shared->nfs_courtesy_time_s                = reclaimed ? 3600 : 0;

    memset(&thread, 0, sizeof(thread));
    thread.shared     = shared;
    thread.vfs_thread = se->env.thread;
    thread.vfs        = se->env.vfs;
    thread.evpl       = se->env.evpl;
    thread.active     = 1;

    /* A confirmed client record, as EXCHANGE_ID and CREATE_SESSION leave. */
    memset(&principal, 0, sizeof(principal));
    memset(&result, 0, sizeof(result));
    nfs4_client_exchange_id(&shared->nfs4_shared_clients, (const uint8_t *) "host-expiry", 11,
                            0x1234, &principal, false, 1, (1ULL << 60) | (1ULL << 48) | 7,
                            &result);
    REQUIRE(result.status == NFS4_OK, "exchange_id");
    REQUIRE(nfs4_client_confirm(&shared->nfs4_shared_clients, result.clientid, &replaced),
            "confirm");
    HASH_FIND(nfs4_client_hh_by_id, shared->nfs4_shared_clients.nfs4_ct_clients_by_id,
              &result.clientid, sizeof(result.clientid), record);
    REQUIRE(record && record->unified, "record and its state client");
    client = record->unified;

    se->client = client;
    se->leased = client;
    se->ls     = make_lock_state(&shared->nfs4_state_table, client, NULL);
    init_nfs_owner(&se->owner, 43, 1);
    memset(se->model, '.', sizeof(se->model));
    token = refused_lock(se);
    CHECK(se->ls->n_kept == 1 && se->ls->kept[0] == token, "the old record is kept");

    /* Last heard from well over a lease ago. */
    atomic_store_explicit((_Atomic uint64_t *) &client->last_touch_ns,
                          nfs_lease_now_ns() - 10000000000ULL, memory_order_relaxed);
    nfs_lease_sweep_once(&thread);
    CHECK(atomic_load(&client->courtesy) && !client->expired, "the client is in courtesy");
    CHECK(release_index(token, ev_count()) < 0, "courtesy keeps the kept record");

    if (reclaimed) {
        CHECK(!other_locks_range(&se->env), "the kept record still refuses another owner");
        CHECK(atomic_load(&client->reclaim_pending), "the client is marked for teardown");
        CHECK(!other_denied(&se->env, 7), "the courtesy claims are revoked");
        sentinel(&se->env);
        CHECK(release_index(token, ev_count()) < 0, "the revoke leaves the kept record");
    }

    /* se->ls goes with this. */
    nfs_lease_sweep_once(&thread);
    CHECK(client->expired, "the sweep expires the client");
    sentinel(&se->env);
    n = ev_count();
    CHECK(release_index(token, n) >= 0, "the kept record is released");
    CHECK(live_records(n) == 0, "every record is released, once");
    CHECK(other_locks_range(&se->env), "another owner locks the whole range");

    /* A lease later the tombstone is retired: nothing is released again. */
    sentinel(&se->env);
    n        = ev_count();
    released = release_events(n);
    usleep(1100000);
    nfs_lease_sweep_once(&thread);
    HASH_FIND(nfs4_client_hh_by_id, shared->nfs4_shared_clients.nfs4_ct_clients_by_id,
              &result.clientid, sizeof(result.clientid), record);
    CHECK(record == NULL, "the record is retired");
    sentinel(&se->env);
    n = ev_count();
    /* One more release: the sentinel's own. */
    CHECK(release_events(n) == released + 1 && live_records(n) == 0,
          "the retirement releases no record");

    nfs4_client_table_destroy_unified(&shared->nfs4_shared_clients,
                                      &shared->nfs4_state_table, se->env.thread);
    nfs4_client_table_free(&shared->nfs4_shared_clients);
    nfs_state_table_free(&shared->nfs4_state_table, se->env.thread);
    nfs_layout_table_destroy(&shared->nfs4_layout_table);
    evpl_mutex_destroy(&shared->nfs4_recovery.lock);
    free(shared);
    env_close(&se->env);
    free(se);
} /* run_refused_expiry */

static uint32_t
next_random(uint32_t *state)
{
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    return *state;
} /* next_random */

#define RANDOM_SEEDS 300
#define RANDOM_OPS   12
#define RANDOM_BYTES 12

static bool
run_random(
    struct seq_env *se,
    bool            refusals)
{
    uint32_t seed;
    int      i, c;

    fprintf(stderr, "\n%d random LOCK/LOCKU sequences%s\n", RANDOM_SEEDS,
            refusals ? " with refused remainders" : "");
    se->n_unbacked = 0;
    for (seed = 1; seed <= RANDOM_SEEDS; seed++) {
        uint32_t  state = seed * 2654435761u;
        struct op ops[RANDOM_OPS + 1];
        bool      ok = true;

        for (i = 0; i < RANDOM_OPS; i++) {
            ops[i].kind  = "RWU"[next_random(&state) % 3];
            ops[i].start = next_random(&state) % RANDOM_BYTES;
            ops[i].end   = (next_random(&state) % 4 == 0) ? TO_EOF
                : ops[i].start + 1 + next_random(&state) % (RANDOM_BYTES - ops[i].start);
        }
        ops[RANDOM_OPS].kind = 0;

        seq_open(se, 1000 + seed);
        for (i = 0; ok && i < RANDOM_OPS; i++) {
            if (refusals && next_random(&state) % 2) {
                uint64_t lo = next_random(&state) % (RANDOM_BYTES + 1);

                atomic_store(&deny_lo, lo);
                atomic_store(&deny_hi, lo + 1 + next_random(&state) % (RANDOM_BYTES + 1));
                se->refuse = true;
            }
            do_op(se, &ops[i]);
            se->refuse = false;
            ok         = state_matches(se);
            /* Whatever is held keeps another owner out. */
            for (c = 0; ok && c < RANDOM_BYTES; c++) {
                if (se->model[c] != '.' && !other_denied(&se->env, c)) {
                    fprintf(stderr, "  cell %d is held but not denied to others\n", c);
                    ok = false;
                }
            }
        }
        if (!ok) {
            fprintf(stderr, "  after:");
            print_ops(ops, i);
        }
        seq_close(se);
        if (!ok) {
            fprintf(stderr, "  FAIL: random sequence, seed %u\n", seed);
            return false;
        }
    }
    fprintf(stderr, "  PASS: random sequences (%d ops left a lease unbacked)\n",
            se->n_unbacked);
    return !refusals || se->n_unbacked > 0;
} /* run_random */

static void
run_sequences(void)
{
    struct seq_env *se = calloc(1, sizeof(*se));
    size_t          i;

    CHECK(se != NULL, "sequence state allocated");
    env_open(&se->env);

    for (i = 0; i < sizeof(sequences) / sizeof(sequences[0]); i++) {
        fprintf(stderr, "\n%s\n", sequences[i].name);
        seq_open(se, 40);
        EXPECT(run_ops(se, sequences[i].ops), sequences[i].name);
        seq_close(se);
    }

    run_retire(se, "a downgrade releases the old record after the remainders'", 'W', 'R', false);
    run_retire(se, "an upgrade releases the old record after the remainders'", 'R', 'W', false);
    run_retire(se, "a covered lock's record is released before the reply", 'R', 'R', true);
    run_refused(se);
    failures += !run_random(se, false);
    failures += !run_random(se, true);
    /* The session's records stay at the backend, so this one goes last. */
    run_refused_keep(se, 0);
    run_refused_keep(se, 0x7001);

    env_close(&se->env);
    free(se);
} /* run_sequences */

int
main(
    int    argc,
    char **argv)
{
    struct scenario sc;

    chimera_log_init();

    run_locku_refused("LOCKU is refused with DELAY while a LOCK has the state pinned", 0);
    run_locku_refused("LOCKU is refused with DELAY while another LOCKU walks the state", 1);

    run_refused_expiry(false);
    run_refused_expiry(true);

    run_one("unlock the middle: both remainders are recorded before the old one goes",
            3, 5, 0, 10, true, 0, true,
            "0+3,5+5", "0+3x,5+5x", "XXX..XXXXX..");

    run_one("unlock the tail",
            6, 10, 0, 10, true, 0, true,
            "0+6", "0+6x", "XXXXXX......");

    run_one("unlock the head",
            0, 4, 0, 10, true, 0, true,
            "4+6", "4+6x", "....XXXXXX..");

    run_one("unlock to end of file",
            4, UINT64_MAX, 0, 10, true, 0, true,
            "0+4", "0+4x", "XXXX........");

    run_one("unlock a whole interval: nothing to confirm, its record is released",
            0, 10, 0, 10, true, 0, false,
            "", "", "............");

    run_one("unlock more than the interval",
            0, 20, 2, 4, true, 0, false,
            "", "", "............");

    run_one("tokens absorbed in merges are released after the remainders are recorded",
            3, 5, 0, 10, true, 2, true,
            "0+3,5+5", "0+3x,5+5x", "XXX..XXXXX..");

    run_one("shared remainders stay shared",
            3, 5, 0, 10, false, 0, true,
            "0+3,5+5", "0+3s,5+5s", "XXX..XXXXX..");

    /* Three intervals, the middle one inside the unlock. */
    memset(&sc, 0, sizeof(sc));
    sc.name           = "unlock across three intervals: two cut, one inside";
    sc.unlock_start   = 1;
    sc.unlock_end     = 9;
    sc.expect_regrant = true;
    sc.leases         = "0+1,9+1";
    sc.remainders     = "0+1x,9+1x";
    sc.live           = "X........X..";
    sc.cut_released   = 1;
    add_spec(&sc, 0, 4, true, 0, FATE_CUT);
    add_spec(&sc, 4, 2, true, 0, FATE_WHOLE);
    add_spec(&sc, 6, 4, true, 0, FATE_CUT);
    run_scenario(&sc);

    run_sequences();

    /* The backend refuses the tail remainder: it stays held, and the old
     * records are kept for it. */
    memset(&sc, 0, sizeof(sc));
    sc.name           = "a refused remainder stays held and the old records are kept";
    sc.unlock_start   = 3;
    sc.unlock_end     = 5;
    sc.deny           = true;
    sc.deny_lo        = 5;
    sc.deny_hi        = 6;
    sc.expect_regrant = true;
    sc.leases         = "0+3,5+5";
    sc.remainders     = "0+3x";
    sc.live           = "XXXXXXXXXX..";
    sc.cut_released   = 0;
    add_spec(&sc, 0, 10, true, 0, FATE_CUT);
    run_scenario(&sc);

    /* Both remainders refused: both stay held on the old records, and every
     * record is released exactly once at teardown. */
    memset(&sc, 0, sizeof(sc));
    sc.name           = "every remainder refused";
    sc.unlock_start   = 3;
    sc.unlock_end     = 5;
    sc.deny           = true;
    sc.deny_lo        = 0;
    sc.deny_hi        = 6;
    sc.expect_regrant = true;
    sc.leases         = "0+3,5+5";
    sc.remainders     = "";
    sc.live           = "XXXXXXXXXX..";
    sc.cut_released   = 0;
    add_spec(&sc, 0, 10, true, 1, FATE_CUT);
    run_scenario(&sc);

    CHECK(failures == 0, "every sequence and refusal check passed");


    fprintf(stderr, "All lock record tests passed!\n");
    return 0;
} /* main */
