// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only
/*
 * The close thread's window of outstanding closes (max_inflight_closes in
 * vfs_module.h).
 *
 * The close thread closes the open handles that have gone idle in a loop.
 * Before the window it issued every one of them at once, which a module whose
 * requests wait in a bounded queue cannot take.  The window keeps a module's
 * outstanding closes at its limit, issues the rest as earlier closes complete,
 * and leaves the handles that have to wait in the open cache.
 *
 * The test modules are memfs, except that a CLOSE completes 15 ms after it is
 * dispatched, so closes stay outstanding long enough to be counted:
 *
 *   memwin   sets max_inflight_closes = 4
 *   memdef   sets nothing, so it gets the default, which the test sets to 6
 *            through CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT
 *
 * For each one the test creates a few dozen files, holds them all open and
 * releases them in one loop, so that they go idle together, and waits for the
 * sweep to close them.  It checks that the module never had more closes
 * outstanding than its window, that it did reach the window (so the limit is
 * what held it back), and that every close completed, which means no handle
 * that had to wait was lost.
 *
 * The periodic sweep is slow (2 s) and handles are due only after 200 ms.  The
 * first tick therefore finds every handle idle at once and issues a window of
 * closes, and the rest of the backlog can only be closed by the sweep that the
 * completing closes start.  The test requires the backlog to drain in under half
 * a tick, which the periodic sweep alone could not do.
 *
 * More cases: a module whose closes hang while its window is full, whose idle
 * handles are older than those of another module, which must still be closed;
 * two modules with backlogs at the same time; a module that fills up in the
 * middle of a sweep that was woken for another; a close that is expedited
 * while another module is waiting; an open that evicts a handle whose close
 * fails; and shutdown with a backlog behind the window.
 */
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
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_internal.h"
#include "vfs/vfs_open_cache.h"
#include "vfs/sdk/vfs_attrs.h"
#include "vfs/sdk/vfs_cred.h"
#include "vfs/sdk/vfs_error.h"
#include "vfs/sdk/vfs_fh_magic.h"
#include "common/atomic.h"
#include "common/logging.h"
#include "common/mbt_watchdog.h"
#include "common/test_host.h"
#include "prometheus-c.h"

#define TEST_PASS(name) fprintf(stderr, "  PASS: %s\n", name)

#define TEST_WATCHDOG_SECS 60

#define MEMWIN_WINDOW      4
#define MEMDEF_WINDOW      6
#define CLOSE_DELAY_US     15000
#define HOLD_DELAY_US      800000
#define SWEEP_INTERVAL_MS  2000
#define WAIT_MAX_MS        20000

/* ---- the shim modules --------------------------------------------------- */

extern struct chimera_vfs_module vfs_memfs;

struct win_stats {
    uint32_t inflight;      /* closes dispatched and not yet completed */
    uint32_t max_inflight;  /* the most there ever were */
    uint32_t closes;        /* closes completed */
    uint64_t first_ms;      /* when the first close was dispatched, 0 if none */
    uint64_t last_ms;       /* when the last close completed */
    uint32_t hold;          /* while set, closes stay outstanding */
};

/* How long a memwin CLOSE takes; the test raises it to make memwin hang. */
static uint32_t memwin_delay_us = CLOSE_DELAY_US;

static uint64_t
now_ms(void)
{
    struct timespec ts;

    timespec_get(&ts, TIME_UTC);
    return (uint64_t) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
} /* now_ms */

static struct win_stats                memwin_stats;
static struct win_stats                memdef_stats;

/* Set to make the next CLOSE report an error, once it has really been done so
 * that memfs keeps nothing.  One at a time. */
static uint32_t                        fail_next_close;
static uint32_t                        failed_closes;
static chimera_vfs_complete_callback_t fail_saved_complete;

static void
win_close_fail(struct chimera_vfs_request *request)
{
    request->status   = CHIMERA_VFS_EIO;
    request->complete = fail_saved_complete;
    chimera_atomic_add_fetch(&failed_closes, 1, CHIMERA_MEMORY_SEQ_CST);
    request->complete(request);
} /* win_close_fail */

struct win_thread {
    void        *memfs_private;
    struct evpl *evpl;
};

struct win_close {
    struct evpl_timer           timer;
    struct chimera_vfs_request *request;
    struct win_thread          *thread;
    struct win_stats           *stats;
};

static void
win_close_fire(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct win_close           *c       = container_of(timer, struct win_close, timer);
    struct chimera_vfs_request *request = c->request;
    struct win_thread          *thread  = c->thread;
    struct win_stats           *stats   = c->stats;

    /* A close that is held stays outstanding: look again shortly. */
    if (chimera_atomic_load_n(&stats->hold, CHIMERA_MEMORY_SEQ_CST)) {
        struct win_close *again = calloc(1, sizeof(*again));

        *again = *c;
        free(c);
        evpl_add_oneshot_timer(thread->evpl, &again->timer, win_close_fire, 10000);
        return;
    }

    free(c);

    /* memfs completes the request, which runs the sweep's callback and gives
     * the module's slot back. */
    vfs_memfs.dispatch(request, thread->memfs_private);

    chimera_atomic_store_n(&stats->last_ms, now_ms(), CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_sub_fetch(&stats->inflight, 1, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_add_fetch(&stats->closes, 1, CHIMERA_MEMORY_SEQ_CST);
} /* win_close_fire */

static void
win_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    struct win_thread *thread = private_data;
    struct win_stats  *stats;
    struct win_close  *c;
    uint32_t           now, seen;
    uint64_t           zero = 0;

    if (request->opcode != CHIMERA_VFS_OP_CLOSE) {
        vfs_memfs.dispatch(request, thread->memfs_private);
        return;
    }

    stats = request->module->fh_magic == CHIMERA_VFS_FH_MAGIC_VENDOR0 ?
        &memwin_stats : &memdef_stats;

    if (chimera_atomic_exchange_n(&fail_next_close, 0, CHIMERA_MEMORY_SEQ_CST)) {
        fail_saved_complete = request->complete;
        request->complete   = win_close_fail;
    }

    now = chimera_atomic_add_fetch(&stats->inflight, 1, CHIMERA_MEMORY_SEQ_CST);

    chimera_atomic_compare_exchange_n(&stats->first_ms, &zero, now_ms(), 0,
                                      CHIMERA_MEMORY_SEQ_CST, CHIMERA_MEMORY_SEQ_CST);

    seen = chimera_atomic_load_n(&stats->max_inflight, CHIMERA_MEMORY_SEQ_CST);
    while (now > seen &&
           !chimera_atomic_compare_exchange_n(&stats->max_inflight, &seen, now, 0,
                                              CHIMERA_MEMORY_SEQ_CST, CHIMERA_MEMORY_SEQ_CST)) {
    }

    c          = calloc(1, sizeof(*c));
    c->request = request;
    c->thread  = thread;
    c->stats   = stats;

    evpl_add_oneshot_timer(thread->evpl, &c->timer, win_close_fire,
                           stats == &memwin_stats ?
                           chimera_atomic_load_n(&memwin_delay_us, CHIMERA_MEMORY_SEQ_CST) :
                           CLOSE_DELAY_US);
} /* win_dispatch */

static void *
win_thread_init(
    struct evpl *evpl,
    void        *private_data)
{
    struct win_thread *thread = calloc(1, sizeof(*thread));

    thread->evpl          = evpl;
    thread->memfs_private = vfs_memfs.thread_init(evpl, private_data);

    return thread;
} /* win_thread_init */

static void
win_thread_destroy(void *private_data)
{
    struct win_thread *thread = private_data;

    vfs_memfs.thread_destroy(thread->memfs_private);
    free(thread);
} /* win_thread_destroy */

SYMBOL_EXPORT struct chimera_vfs_module vfs_memwin = {
    .sdk_version         = CHIMERA_VFS_SDK_VERSION,
    .name                = "memwin",
    .fh_magic            = CHIMERA_VFS_FH_MAGIC_VENDOR0,
    .dispatch            = win_dispatch,
    .thread_init         = win_thread_init,
    .thread_destroy      = win_thread_destroy,
    .max_inflight_closes = MEMWIN_WINDOW,
};

SYMBOL_EXPORT struct chimera_vfs_module vfs_memdef = {
    .sdk_version    = CHIMERA_VFS_SDK_VERSION,
    .name           = "memdef",
    .fh_magic       = CHIMERA_VFS_FH_MAGIC_VENDOR1,
    .dispatch       = win_dispatch,
    .thread_init    = win_thread_init,
    .thread_destroy = win_thread_destroy,
};

/* ---- fixture ------------------------------------------------------------ */

struct test_ctx {
    int                             done;
    enum chimera_vfs_error          status;
    struct chimera_vfs             *vfs;
    struct chimera_vfs_thread      *vfs_thread;
    struct evpl                    *evpl;
    struct chimera_vfs_cred         root;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len;
    struct chimera_vfs_open_handle *handle;
    /* Root directories the cases opened.  They are kept open until shutdown,
     * so that closing one later cannot land in a later case's numbers. */
    struct chimera_vfs_open_handle *dirs[16];
    int                             ndirs;
};

#define WAIT_FOR(cond) \
        do { \
            int _n = 0; \
            while (!(cond)) { \
                usleep(1000); \
                if (++_n > WAIT_MAX_MS) { \
                    fprintf(stderr, "TIMEOUT %s:%d: %s\n", __FILE__, __LINE__, #cond); \
                    abort(); \
                } \
            } \
        } while (0)

static void
wait_done(struct test_ctx *ctx)
{
    while (!ctx->done) {
        evpl_continue(ctx->evpl);
    }
    ctx->done = 0;
} /* wait_done */

static void
mount_cb(
    struct chimera_vfs_thread *thread,
    enum chimera_vfs_error     status,
    void                      *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = status;
    ctx->done   = 1;
} /* mount_cb */

static void
lookup_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    if (error_code == CHIMERA_VFS_OK) {
        memcpy(ctx->fh, attr->va_fh, attr->va_fh_len);
        ctx->fh_len = attr->va_fh_len;
    }
    ctx->done = 1;
} /* lookup_cb */

static void
openfh_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    ctx->handle = oh;
    ctx->done   = 1;
} /* openfh_cb */

static void
openat_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    struct chimera_vfs_attrs       *set_attr,
    struct chimera_vfs_attrs       *attr,
    struct chimera_vfs_attrs       *dir_pre_attr,
    struct chimera_vfs_attrs       *dir_post_attr,
    void                           *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    ctx->handle = oh;
    ctx->done   = 1;
} /* openat_cb */

/* Make a filesystem of the module and mount it at /<name>. */
static void
mount_fs(
    struct test_ctx *ctx,
    const char      *module,
    const char      *name)
{
    char path[64];

    chimera_vfs_mkfs(ctx->vfs_thread, NULL, module, name, NULL, mount_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);

    snprintf(path, sizeof(path), "/%s", name);
    chimera_vfs_mount(ctx->vfs_thread, NULL, path, module, name, NULL, mount_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
} /* mount_fs */

/* Open the root of the filesystem mounted at /<name>. */
static struct chimera_vfs_open_handle *
open_root(
    struct test_ctx *ctx,
    const char      *name)
{
    uint8_t  root_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t root_fh_len;

    chimera_vfs_get_root_fh(ctx->vfs, root_fh, &root_fh_len);
    chimera_vfs_lookup(ctx->vfs_thread, &ctx->root, root_fh, root_fh_len,
                       name, strlen(name),
                       CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT, 0,
                       lookup_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);

    chimera_vfs_open_fh(ctx->vfs_thread, &ctx->root, ctx->fh, ctx->fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, openfh_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);

    return ctx->handle;
} /* open_root */

/* Keep a directory open until the shutdown case. */
static void
keep_dir(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir)
{
    assert(ctx->ndirs < 16);
    ctx->dirs[ctx->ndirs++] = dir;
} /* keep_dir */

/* Create a file and keep its handle open. */
static struct chimera_vfs_open_handle *
create_and_hold(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir,
    const char                     *name)
{
    struct chimera_vfs_attrs sattr;

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;

    chimera_vfs_open_at(ctx->vfs_thread, &ctx->root, dir, name, strlen(name),
                        CHIMERA_VFS_OPEN_CREATE, &sattr, CHIMERA_VFS_ATTR_FH,
                        0, 0, openat_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);

    return ctx->handle;
} /* create_and_hold */

#define MAX_HELD 64

/* Create nfiles files in the directory and keep their handles open. */
static void
create_held(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir,
    const char                     *prefix,
    int                             nfiles,
    struct chimera_vfs_open_handle *held[])
{
    char name[64];

    assert(nfiles <= MAX_HELD);

    for (int i = 0; i < nfiles; i++) {
        snprintf(name, sizeof(name), "%s%d", prefix, i);
        held[i] = create_and_hold(ctx, dir, name);
    }
} /* create_held */

/* Let go of the handles in one loop, so that they all go idle within a few
 * microseconds of each other. */
static void
release_held(
    struct test_ctx                *ctx,
    int                             nfiles,
    struct chimera_vfs_open_handle *held[])
{
    for (int i = 0; i < nfiles; i++) {
        chimera_vfs_release(ctx->vfs_thread, held[i]);
    }
} /* release_held */

static void
create_idle(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir,
    const char                     *prefix,
    int                             nfiles)
{
    struct chimera_vfs_open_handle *held[MAX_HELD];

    create_held(ctx, dir, prefix, nfiles, held);
    release_held(ctx, nfiles, held);
} /* create_idle */

static void
reset_stats(struct win_stats *stats)
{
    assert(chimera_atomic_load_n(&stats->inflight, CHIMERA_MEMORY_SEQ_CST) == 0);
    chimera_atomic_store_n(&stats->max_inflight, 0, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_store_n(&stats->closes, 0, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_store_n(&stats->first_ms, 0, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_store_n(&stats->last_ms, 0, CHIMERA_MEMORY_SEQ_CST);
} /* reset_stats */

/* ---- cases -------------------------------------------------------------- */

static void
test_window_resolution(void)
{
    struct chimera_vfs_module custom;

    memset(&custom, 0, sizeof(custom));

    assert(chimera_vfs_close_window(&vfs_memwin) == MEMWIN_WINDOW);

    /* The default comes from CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT, which main()
     * set before the first sweep. */
    assert(chimera_vfs_close_window(&vfs_memdef) == MEMDEF_WINDOW);

    /* A value the module sets wins over the default. */
    custom.max_inflight_closes = 77;
    assert(chimera_vfs_close_window(&custom) == 77);

    /* A module that sets nothing gets the default. */
    custom.max_inflight_closes = 0;
    assert(chimera_vfs_close_window(&custom) == MEMDEF_WINDOW);

    TEST_PASS("a module's own window wins over the default; 0 means the default");
} /* test_window_resolution */

static void
run_window_case(
    struct test_ctx  *ctx,
    const char       *module,
    struct win_stats *stats,
    uint32_t          window,
    int               nfiles)
{
    struct chimera_vfs_open_handle *dir;
    char                            fsname[64];
    char                            msg[128];

    snprintf(fsname, sizeof(fsname), "fs_%s", module);

    mount_fs(ctx, module, fsname);
    dir = open_root(ctx, fsname);

    reset_stats(stats);

    /* Everything goes idle together, so the first sweep that runs afterwards
     * finds far more handles than the window. */
    create_idle(ctx, dir, "f", nfiles);

    /* The sweep closes them all, a window at a time. */
    WAIT_FOR(chimera_atomic_load_n(&stats->closes, CHIMERA_MEMORY_SEQ_CST) >= (uint32_t) nfiles);

    assert(chimera_atomic_load_n(&stats->max_inflight, CHIMERA_MEMORY_SEQ_CST) <= window);
    snprintf(msg, sizeof(msg), "%s: never more than %u closes outstanding", module, window);
    TEST_PASS(msg);

    assert(chimera_atomic_load_n(&stats->max_inflight, CHIMERA_MEMORY_SEQ_CST) == window);
    snprintf(msg, sizeof(msg), "%s: reached the window, so the window is what held it back", module);
    TEST_PASS(msg);

    /* The periodic sweep ticks every SWEEP_INTERVAL_MS, and the first tick
     * issued only a window of closes.  The rest was issued by the sweeps that
     * the completing closes started, which is quick; waiting for the periodic
     * sweep would take one tick per window. */
    uint64_t took = chimera_atomic_load_n(&stats->last_ms, CHIMERA_MEMORY_SEQ_CST) -
        chimera_atomic_load_n(&stats->first_ms, CHIMERA_MEMORY_SEQ_CST);

    fprintf(stderr, "    %s: %d closes took %llu ms\n", module, nfiles, (unsigned long long) took);
    assert(took < SWEEP_INTERVAL_MS / 2);
    snprintf(msg, sizeof(msg), "%s: a freed slot continues the sweep without waiting for the next tick", module);
    TEST_PASS(msg);

    /* Nothing is left outstanding once they are all done. */
    WAIT_FOR(chimera_atomic_load_n(&stats->inflight, CHIMERA_MEMORY_SEQ_CST) == 0);
    snprintf(msg, sizeof(msg), "%s: all %d closes completed and none is left outstanding", module, nfiles);
    TEST_PASS(msg);

    keep_dir(ctx, dir);
} /* run_window_case */

/*
 * A module that is at its window, with closes that do not finish, must not keep
 * another module's idle handles from being closed, even when the handles of
 * the first module went idle earlier and so are ahead of them in the cache.
 */
static void
test_full_module_does_not_block_others(struct test_ctx *ctx)
{
    struct chimera_vfs_open_handle *win_dir, *def_dir;
    struct chimera_vfs_open_handle *win_held[MAX_HELD], *def_held[MAX_HELD];

    mount_fs(ctx, "memwin", "fs_hold_win");
    mount_fs(ctx, "memdef", "fs_hold_def");
    win_dir = open_root(ctx, "fs_hold_win");
    def_dir = open_root(ctx, "fs_hold_def");

    reset_stats(&memwin_stats);
    reset_stats(&memdef_stats);

    chimera_atomic_store_n(&memwin_delay_us, HOLD_DELAY_US, CHIMERA_MEMORY_SEQ_CST);

    /* Hold both sets open and let go of them back to back, so that no sweep
     * can find one set idle and the other not.  memwin's handles go first, so
     * they are older and first in line. */
    create_held(ctx, win_dir, "h", 12, win_held);
    create_held(ctx, def_dir, "h", 20, def_held);
    release_held(ctx, 12, win_held);
    release_held(ctx, 20, def_held);

    WAIT_FOR(chimera_atomic_load_n(&memdef_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 20);

    /* memwin has filled its window and none of its closes has finished. */
    assert(chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST) == 0);
    assert(chimera_atomic_load_n(&memwin_stats.inflight, CHIMERA_MEMORY_SEQ_CST) == MEMWIN_WINDOW);
    TEST_PASS("a module at its window does not hold up the closes of another");

    /* Once memwin's closes finish, the handles that had to wait are closed. */
    chimera_atomic_store_n(&memwin_delay_us, CLOSE_DELAY_US, CHIMERA_MEMORY_SEQ_CST);

    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 12);
    assert(chimera_atomic_load_n(&memwin_stats.max_inflight, CHIMERA_MEMORY_SEQ_CST) <= MEMWIN_WINDOW);
    TEST_PASS("the handles that waited behind the full module are closed afterwards");

    keep_dir(ctx, win_dir);
    keep_dir(ctx, def_dir);
} /* test_full_module_does_not_block_others */

/*
 * Both modules have a backlog at the same time.  The closes that finish for one
 * module must wake a sweep that serves it, and one module filling its window
 * must not end a sweep that was woken for the other.  Each has to drain within
 * half a periodic tick, which only the wakeups can do.
 */
static void
test_two_backlogs_drain_together(struct test_ctx *ctx)
{
    struct chimera_vfs_open_handle *win_dir, *def_dir;
    struct chimera_vfs_open_handle *win_held[MAX_HELD], *def_held[MAX_HELD];
    uint64_t                        took;

    mount_fs(ctx, "memwin", "fs_two_win");
    mount_fs(ctx, "memdef", "fs_two_def");
    win_dir = open_root(ctx, "fs_two_win");
    def_dir = open_root(ctx, "fs_two_def");

    reset_stats(&memwin_stats);
    reset_stats(&memdef_stats);

    create_held(ctx, win_dir, "t", 40, win_held);
    create_held(ctx, def_dir, "t", 40, def_held);
    release_held(ctx, 40, win_held);
    release_held(ctx, 40, def_held);

    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 40 &&
             chimera_atomic_load_n(&memdef_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 40);

    assert(chimera_atomic_load_n(&memwin_stats.max_inflight, CHIMERA_MEMORY_SEQ_CST) <= MEMWIN_WINDOW);
    assert(chimera_atomic_load_n(&memdef_stats.max_inflight, CHIMERA_MEMORY_SEQ_CST) <= MEMDEF_WINDOW);

    took = chimera_atomic_load_n(&memwin_stats.last_ms, CHIMERA_MEMORY_SEQ_CST) -
        chimera_atomic_load_n(&memwin_stats.first_ms, CHIMERA_MEMORY_SEQ_CST);
    assert(took < SWEEP_INTERVAL_MS / 2);
    took = chimera_atomic_load_n(&memdef_stats.last_ms, CHIMERA_MEMORY_SEQ_CST) -
        chimera_atomic_load_n(&memdef_stats.first_ms, CHIMERA_MEMORY_SEQ_CST);
    assert(took < SWEEP_INTERVAL_MS / 2);
    TEST_PASS("two modules with backlogs at once each drain within their windows without waiting for a tick");

    keep_dir(ctx, win_dir);
    keep_dir(ctx, def_dir);
} /* test_two_backlogs_drain_together */

/*
 * A sweep woken for one module must not be ended by another.  memwin drains a
 * backlog slowly.  Part-way through, a backlog of memdef handles becomes due and
 * memdef, which nothing was waiting for, fills its window and is refused.  That
 * refusal must not end the sweep that was woken to refill memwin: if it does,
 * memwin is left alone until the next periodic tick.
 *
 * memdef's closes are held, so that memdef has none finishing to start sweeps
 * of its own, which would serve memwin by the way and hide the fault.
 */
static void
test_unwanted_refusal_does_not_end_sweep(struct test_ctx *ctx)
{
    struct chimera_vfs_open_handle *win_dir, *def_dir;
    uint64_t                        took;

    mount_fs(ctx, "memwin", "fs_late_win");
    mount_fs(ctx, "memdef", "fs_late_def");
    win_dir = open_root(ctx, "fs_late_win");
    def_dir = open_root(ctx, "fs_late_def");

    reset_stats(&memwin_stats);
    reset_stats(&memdef_stats);

    /* 24 closes, 4 at a time, 100 ms each: about 600 ms of draining, in which
     * memdef's handles (idle for 200 ms before they are due) become due with
     * several rounds of memwin still to go.  memdef has far more handles than
     * memwin has left, so a sweep meets memdef's refusal before memwin's. */
    chimera_atomic_store_n(&memwin_delay_us, 100000, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_store_n(&memdef_stats.hold, 1, CHIMERA_MEMORY_SEQ_CST);

    create_idle(ctx, win_dir, "l", 24);

    /* Wait for the drain to start, then add memdef's backlog behind it. */
    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.first_ms, CHIMERA_MEMORY_SEQ_CST) != 0);
    create_idle(ctx, def_dir, "l", 60);

    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 24);

    took = chimera_atomic_load_n(&memwin_stats.last_ms, CHIMERA_MEMORY_SEQ_CST) -
        chimera_atomic_load_n(&memwin_stats.first_ms, CHIMERA_MEMORY_SEQ_CST);
    fprintf(stderr, "    memwin: 24 slow closes took %llu ms\n", (unsigned long long) took);

    /* About 600 ms when nothing goes wrong.  A memwin left alone until the next
     * periodic tick takes 2 s or more. */
    assert(took < SWEEP_INTERVAL_MS * 3 / 4);
    TEST_PASS("a module that fills up mid-sweep does not end the sweep woken for another");

    /* Let memdef's closes finish, and its backlog drain behind them. */
    chimera_atomic_store_n(&memwin_delay_us, CLOSE_DELAY_US, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_store_n(&memdef_stats.hold, 0, CHIMERA_MEMORY_SEQ_CST);
    WAIT_FOR(chimera_atomic_load_n(&memdef_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 60);

    keep_dir(ctx, win_dir);
    keep_dir(ctx, def_dir);
} /* test_unwanted_refusal_does_not_end_sweep */

/*
 * A pass that was asked for one handle (the unlink path does this for a file it
 * wants purged at once) has to look at every shard, even while a module is
 * waiting and a pass woken for it would stop early.  memwin's closes are held,
 * so memwin is full and waiting.  A memdef handle that is not yet old enough is
 * then expedited, and its close has to be issued at once, not at the next tick.
 */
static void
test_expedited_close_is_not_held_up(struct test_ctx *ctx)
{
    struct chimera_vfs_open_handle *win_dir, *def_dir, *h;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len;
    uint64_t                        fh_hash, start;

    mount_fs(ctx, "memwin", "fs_exp_win");
    mount_fs(ctx, "memdef", "fs_exp_def");
    win_dir = open_root(ctx, "fs_exp_win");
    def_dir = open_root(ctx, "fs_exp_def");

    reset_stats(&memwin_stats);
    reset_stats(&memdef_stats);

    chimera_atomic_store_n(&memwin_stats.hold, 1, CHIMERA_MEMORY_SEQ_CST);

    create_idle(ctx, win_dir, "e", 12);

    /* The first tick has issued memwin's window and left the rest waiting.  The
     * next tick is two seconds away. */
    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.inflight, CHIMERA_MEMORY_SEQ_CST) == MEMWIN_WINDOW);

    h       = create_and_hold(ctx, def_dir, "x");
    fh_len  = h->fh_len;
    fh_hash = h->fh_hash;
    memcpy(fh, h->fh, fh_len);
    chimera_vfs_release(ctx->vfs_thread, h);

    /* Idle for a moment only, so nothing but the expedite makes it due. */
    start = now_ms();
    chimera_vfs_open_cache_expedite_close(ctx->vfs->vfs_open_file_cache, fh, fh_len, fh_hash);

    WAIT_FOR(chimera_atomic_load_n(&memdef_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 1);

    fprintf(stderr, "    memdef: expedited close done in %llu ms\n", (unsigned long long) (now_ms() - start));
    assert(now_ms() - start < 500);
    TEST_PASS("an expedited close is issued at once while another module is waiting");

    chimera_atomic_store_n(&memwin_stats.hold, 0, CHIMERA_MEMORY_SEQ_CST);
    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 12);

    keep_dir(ctx, win_dir);
    keep_dir(ctx, def_dir);
} /* test_expedited_close_is_not_held_up */

static void
tick_cb(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    (void) evpl;
    (void) timer;
} /* tick_cb */

/*
 * An open that finds its shard of the cache full closes an idle handle to make
 * room.  When that close fails, the open must still go through: the failure
 * belongs to the evicted handle.  It used to abort the process.
 *
 * Two files whose handles share a shard are needed; the shard is then limited to
 * one handle, so that opening the second evicts the first.
 */
static void
test_failed_eviction_close_does_not_fail_open(struct test_ctx *ctx)
{
    enum { MAX_FILES = 2000 };
    struct vfs_open_cache           *cache = ctx->vfs->vfs_open_file_cache;
    struct chimera_vfs_open_handle **held  = calloc(MAX_FILES, sizeof(*held));
    struct chimera_vfs_open_handle  *dir;
    struct vfs_open_cache_shard     *shard = NULL;
    uint8_t                          fh[2][CHIMERA_VFS_FH_SIZE];
    uint32_t                         fh_len[2];
    uint32_t                         saved_max;
    struct evpl_timer                tick;
    char                             name[64];
    int                              nfiles = 0;

    assert(held != NULL);

    mount_fs(ctx, "memdef", "fs_evict");
    dir = open_root(ctx, "fs_evict");
    reset_stats(&memdef_stats);

    /* With 16384 shards a few hundred files are enough to find such a pair. */
    while (!shard) {
        assert(nfiles < MAX_FILES);
        snprintf(name, sizeof(name), "v%d", nfiles);
        held[nfiles] = create_and_hold(ctx, dir, name);

        for (int i = 0; i < nfiles && !shard; i++) {
            if (((held[i]->fh_hash ^ held[nfiles]->fh_hash) & cache->shard_mask) == 0) {
                shard     = &cache->shards[held[i]->fh_hash & cache->shard_mask];
                fh_len[0] = held[i]->fh_len;
                memcpy(fh[0], held[i]->fh, fh_len[0]);
                fh_len[1] = held[nfiles]->fh_len;
                memcpy(fh[1], held[nfiles]->fh, fh_len[1]);
            }
        }
        nfiles++;
    }

    release_held(ctx, nfiles, held);
    free(held);
    WAIT_FOR(chimera_atomic_load_n(&memdef_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= (uint32_t) nfiles);

    evpl_mutex_lock(&shard->lock);
    saved_max             = shard->max_open_files;
    shard->max_open_files = shard->open_handles + 1;
    evpl_mutex_unlock(&shard->lock);

    /* Leave the first file's handle idle in the shard, which is now full. */
    chimera_vfs_open_fh(ctx->vfs_thread, &ctx->root, fh[0], fh_len[0], 0, openfh_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
    chimera_vfs_release(ctx->vfs_thread, ctx->handle);

    chimera_atomic_store_n(&fail_next_close, 1, CHIMERA_MEMORY_SEQ_CST);

    /* The evicted handle's close runs on this thread and finishes in a timer.
     * evpl_continue() runs its timers and then waits for an event, so keep one
     * more timer going to get back to wait_done() once the open is done. */
    evpl_add_timer(ctx->evpl, &tick, tick_cb, 10000);
    chimera_vfs_open_fh(ctx->vfs_thread, &ctx->root, fh[1], fh_len[1], 0, openfh_cb, ctx);
    wait_done(ctx);
    evpl_remove_timer(ctx->evpl, &tick);

    /* The close failed before the open finished, and the open is good. */
    assert(chimera_atomic_load_n(&failed_closes, CHIMERA_MEMORY_SEQ_CST) == 1);
    assert(ctx->status == CHIMERA_VFS_OK);
    assert(ctx->handle != NULL);
    TEST_PASS("an open goes through when the close of the handle it evicted fails");

    evpl_mutex_lock(&shard->lock);
    shard->max_open_files = saved_max;
    evpl_mutex_unlock(&shard->lock);

    chimera_vfs_release(ctx->vfs_thread, ctx->handle);
    WAIT_FOR(chimera_atomic_load_n(&memdef_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= (uint32_t) nfiles + 2);

    keep_dir(ctx, dir);
} /* test_failed_eviction_close_does_not_fail_open */

/*
 * Leave a backlog of idle handles behind the window and shut the VFS down at
 * once.  The close thread's drain has to see the handles that are still in the
 * cache, not only the closes in flight, and has to finish by closing them all.
 */
static void
test_shutdown_drains_backlog(struct test_ctx *ctx)
{
    struct chimera_vfs_open_handle *dir;
    uint32_t                        before;

    before = chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST);

    dir = open_root(ctx, "fs_memwin");

    create_idle(ctx, dir, "g", 40);

    chimera_vfs_release(ctx->vfs_thread, dir);

    /* A directory still open would keep the drain from finishing. */
    for (int i = 0; i < ctx->ndirs; i++) {
        chimera_vfs_release(ctx->vfs_thread, ctx->dirs[i]);
    }

    /* No waiting: destroy has to close what is idle, a window at a time. */
    chimera_vfs_thread_destroy(ctx->vfs_thread);
    chimera_vfs_destroy(ctx->vfs);

    assert(chimera_atomic_load_n(&memwin_stats.inflight, CHIMERA_MEMORY_SEQ_CST) == 0);
    assert(chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= before + 40);
    assert(chimera_atomic_load_n(&memwin_stats.max_inflight, CHIMERA_MEMORY_SEQ_CST) <= MEMWIN_WINDOW);

    TEST_PASS("shutdown closes a backlog of idle handles and stays within the window");
} /* test_shutdown_drains_backlog */

int
main(
    int    argc,
    char **argv)
{
    struct test_ctx               ctx = { 0 };
    struct chimera_vfs_module_cfg module_cfgs[3];
    struct prometheus_metrics    *metrics;

    /* Set before the VFS starts: the sweep reads these once, on first use. */
    setenv("CHIMERA_CLOSE_SWEEP_MIN_AGE_MS", "200", 1);
    setenv("CHIMERA_CLOSE_SWEEP_INTERVAL_MS", "2000", 1);
    setenv("CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT", "6", 1);

    chimera_log_init();
    mbt_watchdog_arm(TEST_WATCHDOG_SECS);
    mbt_watchdog_at("close window", 0, "the sweep must close every idle handle");

    chimera_vfs_cred_init_unix(&ctx.root, 0, 0, 0, NULL);

    /* The shims are memfs in every respect but the CLOSE they delay (and the
     * limit memwin sets), so they take memfs's global state and capabilities. */
    vfs_memwin.capabilities = vfs_memfs.capabilities;
    vfs_memwin.init         = vfs_memfs.init;
    vfs_memwin.destroy      = vfs_memfs.destroy;
    vfs_memdef.capabilities = vfs_memfs.capabilities;
    vfs_memdef.init         = vfs_memfs.init;
    vfs_memdef.destroy      = vfs_memfs.destroy;

    test_window_resolution();

    metrics = prometheus_metrics_create(NULL, NULL, 0);
    assert(metrics != NULL);

    memset(module_cfgs, 0, sizeof(module_cfgs));
    strncpy(module_cfgs[0].module_name, "memwin", sizeof(module_cfgs[0].module_name) - 1);
    strncpy(module_cfgs[1].module_name, "memdef", sizeof(module_cfgs[1].module_name) - 1);
    strncpy(module_cfgs[2].module_name, "memkv", sizeof(module_cfgs[2].module_name) - 1);

    ctx.evpl = evpl_create(NULL);
    assert(ctx.evpl != NULL);

    ctx.vfs = chimera_vfs_init(0, 0, module_cfgs, 3, "memkv", 60, 1, 1, 0, metrics);
    assert(ctx.vfs != NULL);

    ctx.vfs_thread = chimera_vfs_thread_init(ctx.evpl, ctx.vfs);
    assert(ctx.vfs_thread != NULL);

    run_window_case(&ctx, "memwin", &memwin_stats, MEMWIN_WINDOW, 40);
    run_window_case(&ctx, "memdef", &memdef_stats, MEMDEF_WINDOW, 40);

    test_full_module_does_not_block_others(&ctx);
    test_two_backlogs_drain_together(&ctx);
    test_unwanted_refusal_does_not_end_sweep(&ctx);
    test_expedited_close_is_not_held_up(&ctx);
    test_failed_eviction_close_does_not_fail_open(&ctx);

    test_shutdown_drains_backlog(&ctx);

    mbt_watchdog_disarm();

    evpl_destroy(ctx.evpl);
    prometheus_metrics_destroy(metrics);

    fprintf(stderr, "vfs_close_window_test: all tests passed\n");
    return 0;
} /* main */
