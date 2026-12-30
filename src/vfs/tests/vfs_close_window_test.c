// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only
/*
 * The close thread's window of outstanding requests (max_inflight_closes in
 * vfs_module.h).
 *
 * The close thread closes the open handles that have gone idle in a loop.
 * Before the window it issued every one of them at once, which a module whose
 * requests wait in a bounded queue cannot take.  The window keeps a module's
 * outstanding closes at its limit, issues the rest as earlier closes complete,
 * and leaves the handles that have to wait in the open cache.
 *
 * The claim core's backend requests are sent by the same thread and share the
 * window, and each kind of request may use its own share of it.
 *
 * The test modules are memfs, except that a CLOSE completes 15 ms after it is
 * dispatched, so closes stay outstanding long enough to be counted:
 *
 *   memwin   sets max_inflight_closes = 6
 *   memdef   sets nothing, so it gets the default, which the test sets to 8
 *            through CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT
 *   memclaim sets max_inflight_closes = 16; its claim acquires and releases
 *            are answered by the test, 5 ms late, and so are its closes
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
#include "vfs/vfs_claim.h"
#include "vfs/vfs_claim_internal.h"
#include "vfs/vfs_ref.h"
#include "vfs/vfs_unlinked.h"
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

#define MEMWIN_WINDOW      6
#define MEMDEF_WINDOW      8
#define MEMCLAIM_WINDOW    16
#define CLAIM_DELAY_US     5000
/* What is kept of a window for each kind of request, and what one kind can use
 * when it is alone: all but what is kept for the two others. */
#define KEPT(w, c)     ((w) / 8 > ((c) == CHIMERA_VFS_WINDOW_RELEASE ? 2 : 1) ? (w) / 8 : \
                        ((c) == CHIMERA_VFS_WINDOW_RELEASE ? 2 : 1))
#define SHARE_OF(w, c) ((w) - KEPT(w, 0) - KEPT(w, 1) - KEPT(w, 2) + KEPT(w, c))
#define SHARE(w)       SHARE_OF(w, CHIMERA_VFS_WINDOW_CLOSE)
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

struct claim_op;

struct win_thread {
    void            *memfs_private;
    struct evpl     *evpl;
    struct claim_op *pending; /* memclaim only */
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

/* ---- memclaim ----------------------------------------------------------- */

/* What the close thread has outstanding at memclaim, by window class. */
struct claim_stats {
    uint32_t inflight[CHIMERA_VFS_WINDOW_CLASSES];
    uint32_t max_inflight[CHIMERA_VFS_WINDOW_CLASSES];
    uint32_t done[CHIMERA_VFS_WINDOW_CLASSES];
    uint32_t hold[CHIMERA_VFS_WINDOW_CLASSES]; /* while set, they do not finish */
    uint32_t total;
    uint32_t max_total;
    uint32_t disorder;          /* range releases that overtook an earlier one */
    uint64_t last_range_token;
    uint32_t range_releases;
    uint32_t share_released;
    uint32_t share_fail;        /* so many releases of share records fail */
    uint64_t release_hold_until_ms; /* when set, the hold on releases ends at this time */
    uint32_t acquire_step_ms;       /* the same for acquires, held or not */
    uint64_t acquire_next_ms;
    uint32_t release_step_ms;       /* when set, releases finish one at a time, this far apart */
    uint64_t release_next_ms;
    uint32_t umounts;
    uint32_t left_at_umount;    /* outstanding when the module got an UMOUNT */
};

static struct claim_stats         claims;
static struct chimera_vfs_thread *close_vfs_thread;
static uint64_t                   next_token = 1ULL << 40;

struct claim_op {
    struct evpl_timer           timer;
    struct chimera_vfs_request *request;
    struct win_thread          *thread;
    int                         klass;
    struct claim_op            *prev;
    struct claim_op            *next;
};

static uint32_t
claim_get(uint32_t *counter)
{
    return chimera_atomic_load_n(counter, CHIMERA_MEMORY_SEQ_CST);
} /* claim_get */

static void
claim_hold(
    int klass,
    int on)
{
    chimera_atomic_store_n(&claims.hold[klass], on, CHIMERA_MEMORY_SEQ_CST);
} /* claim_hold */

/* Only the close thread writes the maximums. */
static void
claim_max(
    uint32_t *max,
    uint32_t  now)
{
    if (now > claim_get(max)) {
        chimera_atomic_store_n(max, now, CHIMERA_MEMORY_SEQ_CST);
    }
} /* claim_max */

static void
claim_finish(
    struct win_thread *thread,
    struct claim_op   *op)
{
    struct chimera_vfs_request *request = op->request;
    int                         klass   = op->klass;

    DL_DELETE(thread->pending, op);

    /* Before the completion, which can send the next request. */
    chimera_atomic_sub_fetch(&claims.inflight[klass], 1, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_sub_fetch(&claims.total, 1, CHIMERA_MEMORY_SEQ_CST);

    if (request->opcode == CHIMERA_VFS_OP_CLOSE) {
        vfs_memfs.dispatch(request, op->thread->memfs_private);
    } else {
        request->status = CHIMERA_VFS_OK;
        if (request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE &&
            request->claim_release.klass == CHIMERA_VFS_CLAIM_KLASS_SHARE) {
            if (claim_get(&claims.share_fail)) {
                chimera_atomic_sub_fetch(&claims.share_fail, 1, CHIMERA_MEMORY_SEQ_CST);
                request->status = CHIMERA_VFS_EIO;
            } else {
                chimera_atomic_add_fetch(&claims.share_released, 1, CHIMERA_MEMORY_SEQ_CST);
            }
        }
        if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE) {
            /* A range has no such bits: anything but 0 grants it. */
            request->claim_acquire.r_granted = request->claim_acquire.rev_used ?
                request->claim_acquire.rev_used : 1;
            request->claim_acquire.r_token   = next_token++;
            request->claim_acquire.r_outcome = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
        }
        request->complete(request);
    }

    chimera_atomic_add_fetch(&claims.done[klass], 1, CHIMERA_MEMORY_SEQ_CST);
    free(op);
} /* claim_finish */

static void
claim_fire(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct claim_op *op   = container_of(timer, struct claim_op, timer);
    int              wait = 0;

    if (op->klass == CHIMERA_VFS_WINDOW_RELEASE) {
        uint64_t until = chimera_atomic_load_n(&claims.release_hold_until_ms, CHIMERA_MEMORY_SEQ_CST);

        if (until && now_ms() >= until) {
            chimera_atomic_store_n(&claims.release_hold_until_ms, 0, CHIMERA_MEMORY_SEQ_CST);
            claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 0);
        }
    }

    if (op->klass == CHIMERA_VFS_WINDOW_RELEASE && claim_get(&claims.release_step_ms) &&
        !claim_get(&claims.hold[op->klass])) {
        wait = now_ms() < claims.release_next_ms;
        if (!wait) {
            claims.release_next_ms = now_ms() + claim_get(&claims.release_step_ms);
        }
    }

    if (op->klass == CHIMERA_VFS_WINDOW_ACQUIRE && claim_get(&claims.acquire_step_ms)) {
        wait = now_ms() < claims.acquire_next_ms;
        if (!wait) {
            claims.acquire_next_ms = now_ms() + claim_get(&claims.acquire_step_ms);
        }
    } else if (claim_get(&claims.hold[op->klass])) {
        wait = 1;
    }

    if (wait) {
        struct claim_op *again = calloc(1, sizeof(*again));

        again->request = op->request;
        again->thread  = op->thread;
        again->klass   = op->klass;
        DL_DELETE(op->thread->pending, op);
        free(op);
        DL_APPEND(again->thread->pending, again);
        evpl_add_oneshot_timer(evpl, &again->timer, claim_fire, 2000);
        return;
    }

    claim_finish(op->thread, op);
} /* claim_fire */

static void
claim_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    struct win_thread *thread = private_data;
    struct claim_op   *op;
    int                klass;

    switch (request->opcode) {
        case CHIMERA_VFS_OP_CLOSE:
            klass = CHIMERA_VFS_WINDOW_CLOSE;
            break;
        case CHIMERA_VFS_OP_CLAIM_ACQUIRE:
            /* A range confirm goes through the releases' queue and counts as one. */
            klass = request->claim_acquire.klass == CHIMERA_VFS_CLAIM_KLASS_RANGE ?
                CHIMERA_VFS_WINDOW_RELEASE : CHIMERA_VFS_WINDOW_ACQUIRE;
            /* So does a change of a share record that only gives something up,
             * which the module cannot tell from the request. */
            if (request->claim_acquire.klass == CHIMERA_VFS_CLAIM_KLASS_SHARE &&
                request->window_class) {
                klass = request->window_class - 1;
            }
            break;
        case CHIMERA_VFS_OP_CLAIM_RELEASE:
            klass = CHIMERA_VFS_WINDOW_RELEASE;
            break;
        case CHIMERA_VFS_OP_UMOUNT:
            chimera_atomic_store_n(&claims.left_at_umount, claim_get(&claims.total), CHIMERA_MEMORY_SEQ_CST);
            chimera_atomic_add_fetch(&claims.umounts, 1, CHIMERA_MEMORY_SEQ_CST);
            vfs_memfs.dispatch(request, thread->memfs_private);
            return;
        default:
            vfs_memfs.dispatch(request, thread->memfs_private);
            return;
    } /* switch */

    if (request->thread != close_vfs_thread) {
        /* Another thread's request: not what the window is about. */
        if (klass == CHIMERA_VFS_WINDOW_CLOSE) {
            vfs_memfs.dispatch(request, thread->memfs_private);
        } else {
            request->status = CHIMERA_VFS_OK;
            request->complete(request);
        }
        return;
    }

    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE &&
        request->claim_release.klass == CHIMERA_VFS_CLAIM_KLASS_RANGE) {
        if (request->claim_release.token <= claims.last_range_token) {
            chimera_atomic_add_fetch(&claims.disorder, 1, CHIMERA_MEMORY_SEQ_CST);
        }
        claims.last_range_token = request->claim_release.token;
        chimera_atomic_add_fetch(&claims.range_releases, 1, CHIMERA_MEMORY_SEQ_CST);
    }

    claim_max(&claims.max_inflight[klass],
              chimera_atomic_add_fetch(&claims.inflight[klass], 1, CHIMERA_MEMORY_SEQ_CST));
    claim_max(&claims.max_total,
              chimera_atomic_add_fetch(&claims.total, 1, CHIMERA_MEMORY_SEQ_CST));

    op          = calloc(1, sizeof(*op));
    op->request = request;
    op->thread  = thread;
    op->klass   = klass;
    DL_APPEND(thread->pending, op);
    evpl_add_oneshot_timer(thread->evpl, &op->timer, claim_fire, CLAIM_DELAY_US);
} /* claim_dispatch */

/* A thread that goes away completes what it still has, as a module does. */
static void
claim_thread_destroy(void *private_data)
{
    struct win_thread *thread = private_data;

    while (thread->pending) {
        struct claim_op *op = thread->pending;

        evpl_remove_timer(thread->evpl, &op->timer);
        claim_finish(thread, op);
    }

    win_thread_destroy(private_data);
} /* claim_thread_destroy */

SYMBOL_EXPORT struct chimera_vfs_module vfs_memclaim = {
    .sdk_version         = CHIMERA_VFS_SDK_VERSION,
    .name                = "memclaim",
    .fh_magic            = CHIMERA_VFS_FH_MAGIC_VENDOR2,
    .dispatch            = claim_dispatch,
    .thread_init         = win_thread_init,
    .thread_destroy      = claim_thread_destroy,
    .max_inflight_closes = MEMCLAIM_WINDOW,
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

    /* memfs has claims, so closes may use only their share. */
    window = SHARE(window);

    assert(chimera_atomic_load_n(&stats->max_inflight, CHIMERA_MEMORY_SEQ_CST) <= window);
    snprintf(msg, sizeof(msg), "%s: never more than %u closes outstanding", module, window);
    TEST_PASS(msg);

    assert(chimera_atomic_load_n(&stats->max_inflight, CHIMERA_MEMORY_SEQ_CST) == window);
    snprintf(msg, sizeof(msg), "%s: reached its share, so the window is what held it back", module);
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
    assert(chimera_atomic_load_n(&memwin_stats.inflight, CHIMERA_MEMORY_SEQ_CST) == SHARE(MEMWIN_WINDOW));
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

    /* 24 closes, 3 at a time, 50 ms each: about 400 ms of draining, in which
     * memdef's handles (idle for 200 ms before they are due) become due with
     * several rounds of memwin still to go.  memdef has far more handles than
     * memwin has left, so a sweep meets memdef's refusal before memwin's. */
    chimera_atomic_store_n(&memwin_delay_us, 50000, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_store_n(&memdef_stats.hold, 1, CHIMERA_MEMORY_SEQ_CST);

    create_idle(ctx, win_dir, "l", 24);

    /* Wait for the drain to start, then add memdef's backlog behind it. */
    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.first_ms, CHIMERA_MEMORY_SEQ_CST) != 0);
    create_idle(ctx, def_dir, "l", 60);

    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 24);

    took = chimera_atomic_load_n(&memwin_stats.last_ms, CHIMERA_MEMORY_SEQ_CST) -
        chimera_atomic_load_n(&memwin_stats.first_ms, CHIMERA_MEMORY_SEQ_CST);
    fprintf(stderr, "    memwin: 24 slow closes took %llu ms\n", (unsigned long long) took);

    /* About 400 ms when nothing goes wrong.  A memwin left alone until the next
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
    WAIT_FOR(chimera_atomic_load_n(&memwin_stats.inflight, CHIMERA_MEMORY_SEQ_CST) == SHARE(MEMWIN_WINDOW));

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
 * The rule that decides what may be sent, for windows of every small size and a
 * few large ones, with requests coming and going at random.  What is outstanding
 * never goes above the window, and a class that is below the part kept for it
 * can always send.  Alone, a class can use all but what is kept for the others.
 */
static void
test_shares(void)
{
    static const uint32_t      big[]  = { 100, 1000, 1024, 8192 };
    struct chimera_vfs        *vfs    = calloc(1, sizeof(*vfs));
    struct chimera_vfs_thread *thread = calloc(1, sizeof(*thread));
    struct chimera_vfs_module  module;
    uint32_t                   seed = 1;

    assert(vfs != NULL && thread != NULL);
    thread->vfs         = vfs;
    thread->close_slots = vfs->close_thread.slots;

    for (uint32_t i = 1; i <= 64 + 4; i++) {
        uint32_t                       asked = i <= 64 ? i : big[i - 65];
        uint32_t                       w     = asked < 4 ? 4 : asked;
        struct chimera_vfs_close_slot *slot;

        memset(&module, 0, sizeof(module));
        memset(vfs->close_thread.slots, 0, sizeof(vfs->close_thread.slots));
        module.fh_magic            = CHIMERA_VFS_FH_MAGIC_VENDOR0;
        module.max_inflight_closes = asked;
        module.capabilities        = CHIMERA_VFS_CAP_CLAIM_AGGREGATE;

        slot = chimera_vfs_close_slot_get(thread, &module);
        assert(slot->window == w);
        /* A range confirm that hangs takes one place and leaves another. */
        assert(slot->kept[CHIMERA_VFS_WINDOW_RELEASE] >= 2);

        for (int c = 0; c < CHIMERA_VFS_WINDOW_CLASSES; c++) {
            while (chimera_vfs_close_slot_room(slot, c)) {
                slot->count[c]++;
            }
            assert(slot->count[c] == SHARE_OF(w, c));
            slot->count[c] = 0;
        }

        for (int step = 0; step < 20000; step++) {
            int c;

            seed = seed * 1103515245 + 12345;
            c    = (seed >> 16) % CHIMERA_VFS_WINDOW_CLASSES;

            /* More sending than finishing, so that it stays nearly full. */
            if ((seed >> 20) % 5 < 3) {
                if (chimera_vfs_close_slot_room(slot, c)) {
                    slot->count[c]++;
                }
            } else if (slot->count[c]) {
                slot->count[c]--;
            }

            assert(slot->count[0] + slot->count[1] + slot->count[2] <= w);
            for (int k = 0; k < CHIMERA_VFS_WINDOW_CLASSES; k++) {
                assert(slot->count[k] >= slot->kept[k] || chimera_vfs_close_slot_room(slot, k));
            }
        }

        /* Without claims, closes have it all, however small it is. */
        memset(vfs->close_thread.slots, 0, sizeof(vfs->close_thread.slots));
        module.capabilities = 0;
        slot                = chimera_vfs_close_slot_get(thread, &module);
        while (chimera_vfs_close_slot_room(slot, CHIMERA_VFS_WINDOW_CLOSE)) {
            slot->count[CHIMERA_VFS_WINDOW_CLOSE]++;
        }
        assert(slot->count[CHIMERA_VFS_WINDOW_CLOSE] == asked);

        /* A module that is never sent an acquire keeps nothing for them: a range
         * acquire and a session notice count as releases.  Closes and releases
         * keep what they do for any other module. */
        for (int m = 0; m < 2; m++) {
            const uint64_t caps[2] = { CHIMERA_VFS_CAP_CLAIM_RANGE, CHIMERA_VFS_CAP_CLAIM_SESSION };
            uint32_t       ksum;

            memset(vfs->close_thread.slots, 0, sizeof(vfs->close_thread.slots));
            module.capabilities = caps[m];
            slot                = chimera_vfs_close_slot_get(thread, &module);
            assert(slot->window == w);
            assert(slot->kept[CHIMERA_VFS_WINDOW_ACQUIRE] == 0);
            assert(slot->kept[CHIMERA_VFS_WINDOW_CLOSE] == KEPT(w, CHIMERA_VFS_WINDOW_CLOSE));
            assert(slot->kept[CHIMERA_VFS_WINDOW_RELEASE] == KEPT(w, CHIMERA_VFS_WINDOW_RELEASE));
            ksum = slot->kept[0] + slot->kept[1] + slot->kept[2];

            for (int c = 0; c < CHIMERA_VFS_WINDOW_CLASSES; c++) {
                while (chimera_vfs_close_slot_room(slot, c)) {
                    slot->count[c]++;
                }
                assert(slot->count[c] == w - ksum + slot->kept[c]);
                slot->count[c] = 0;
            }
        }

        /* One that can be sent cache records or share records keeps it. */
        memset(vfs->close_thread.slots, 0, sizeof(vfs->close_thread.slots));
        module.capabilities = CHIMERA_VFS_CAP_CLAIM_RECORD;
        slot                = chimera_vfs_close_slot_get(thread, &module);
        assert(slot->kept[CHIMERA_VFS_WINDOW_ACQUIRE] == KEPT(w, CHIMERA_VFS_WINDOW_ACQUIRE));
        memset(vfs->close_thread.slots, 0, sizeof(vfs->close_thread.slots));
        module.capabilities = CHIMERA_VFS_CAP_CLAIM_SHARE;
        slot                = chimera_vfs_close_slot_get(thread, &module);
        assert(slot->window == w);
        assert(slot->kept[CHIMERA_VFS_WINDOW_ACQUIRE] == KEPT(w, CHIMERA_VFS_WINDOW_ACQUIRE));
    }

    free(thread);
    free(vfs);
    TEST_PASS("nothing goes above the window and every kind of request keeps its part of it");
} /* test_shares */

static void
reset_claims(void)
{
    WAIT_FOR(claim_get(&claims.total) == 0);
    for (int c = 0; c < CHIMERA_VFS_WINDOW_CLASSES; c++) {
        chimera_atomic_store_n(&claims.max_inflight[c], 0, CHIMERA_MEMORY_SEQ_CST);
        chimera_atomic_store_n(&claims.done[c], 0, CHIMERA_MEMORY_SEQ_CST);
    }
    chimera_atomic_store_n(&claims.max_total, 0, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_store_n(&claims.range_releases, 0, CHIMERA_MEMORY_SEQ_CST);
    chimera_atomic_store_n(&claims.share_released, 0, CHIMERA_MEMORY_SEQ_CST);
} /* reset_claims */

/* The claim state of the file a handle names. */
static struct chimera_vfs_file_state *
file_state(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *handle)
{
    struct chimera_vfs_file_state *file;

    file = chimera_vfs_state_get(ctx->vfs->vfs_state, handle->fh, handle->fh_len,
                                 handle->fh_hash, true);
    assert(file != NULL);
    return file;
} /* file_state */

/* Queue n range releases for the file, with ascending tokens. */
static void
queue_releases(
    struct test_ctx               *ctx,
    struct chimera_vfs_file_state *file,
    int                            n)
{
    static uint64_t token;

    for (int i = 0; i < n; i++) {
        chimera_vfs_claim_backend_release_token(ctx->vfs->vfs_state, file, ++token);
    }
} /* queue_releases */

/* Take a read delegation on the file, which makes the service ask the backend
 * for the file's token. */
static void
take_claim(
    struct test_ctx               *ctx,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    uint64_t                       client)
{
    struct chimera_claim_owner        owner;
    struct chimera_vfs_claim_conflict conflict;

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = client;
    owner.owner_lo   = client;

    memset(claim, 0, sizeof(*claim));
    chimera_vfs_claim_init_delegation(claim, false, &owner);
    assert(chimera_vfs_claim_try_acquire(ctx->vfs->vfs_state, file, claim,
                                         &conflict) == CHIMERA_CLAIM_GRANTED);
    chimera_vfs_claim_backend_reeval(ctx->vfs->vfs_state, file);
} /* take_claim */

/*
 * Far more releases than the window, queued at once.  They used to be sent in
 * one loop.
 */
static void
test_release_burst(
    struct test_ctx               *ctx,
    struct chimera_vfs_file_state *file)
{
    uint64_t start = now_ms();

    reset_claims();
    queue_releases(ctx, file, 300);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 300);

    fprintf(stderr, "    300 releases took %llu ms\n", (unsigned long long) (now_ms() - start));

    assert(claim_get(&claims.max_total) == SHARE(MEMCLAIM_WINDOW));
    TEST_PASS("a burst of releases fills its share of the window and never goes above it");
    assert(now_ms() - start < SWEEP_INTERVAL_MS / 2);
    TEST_PASS("the releases that waited go on as room comes free, not at the next tick");
    assert(claim_get(&claims.disorder) == 0);
    TEST_PASS("releases that had to wait keep their order");
} /* test_release_burst */

/*
 * One token per file, for more files than the window: every acquire and every
 * release goes through the files that wait for room.
 */
static void
test_token_burst(
    struct test_ctx               *ctx,
    int                            n,
    struct chimera_vfs_file_state *files[],
    struct chimera_vfs_claim       held[])
{
    uint64_t start = now_ms();

    reset_claims();
    for (int i = 0; i < n; i++) {
        take_claim(ctx, files[i], &held[i], i + 1);
    }
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == (uint32_t) n);
    assert(claim_get(&claims.max_total) == SHARE(MEMCLAIM_WINDOW));
    TEST_PASS("a burst of acquires fills its share of the window and never goes above it");

    for (int i = 0; i < n; i++) {
        chimera_vfs_claim_release(ctx->vfs->vfs_state, files[i], &held[i]);
    }
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == (uint32_t) n);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    assert(now_ms() - start < SWEEP_INTERVAL_MS / 2);
    TEST_PASS("every token is acquired and given back without waiting for a tick");
} /* test_token_burst */

#define FLOW_RELEASES 2500

static uint32_t records_answered;
static uint32_t records_granted;

static void
record_cb(
    uint8_t outcome,
    void   *private_data)
{
    (void) private_data;
    records_answered++;
    records_granted += outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
} /* record_cb */

/*
 * Many clients hold a delegation on one file.  Their records wait for the file's
 * token, and its arrival makes all of them due at once.
 */
static void
test_record_burst(
    struct test_ctx               *ctx,
    struct chimera_vfs_file_state *file,
    int                            n,
    struct chimera_vfs_claim       held[])
{
    records_answered = records_granted = 0;

    reset_claims();
    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 1);
    for (int i = 0; i < n; i++) {
        take_claim(ctx, file, &held[i], i + 1);
        chimera_vfs_claim_record_acquire(ctx->vfs_thread, ctx->vfs->vfs_state, file,
                                         &held[i], record_cb, NULL);
    }
    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 0);

    while (records_answered < (uint32_t) n) {
        evpl_continue(ctx->evpl);
    }

    assert(records_granted == (uint32_t) n);
    assert(claim_get(&claims.max_total) == SHARE(MEMCLAIM_WINDOW));
    TEST_PASS("the records of one file fill their share of the window and never go above it");

    /* One release for each record and one for the token. */
    for (int i = 0; i < n; i++) {
        chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &held[i]);
    }
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == (uint32_t) n + 1);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("every record is given back");
} /* test_record_burst */

/* The open of client `client` on the file, linked, and its share record. */
static void
take_share(
    struct test_ctx               *ctx,
    struct chimera_vfs_file_state *file,
    struct chimera_vfs_claim      *claim,
    uint64_t                       client)
{
    struct chimera_claim_owner owner;

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = client;
    owner.owner_lo   = client;
    owner.session_id = client;

    memset(claim, 0, sizeof(*claim));
    chimera_vfs_claim_init_nfs4_open(claim, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W, 0, &owner);
    claim->record_session_id = client;
    assert(chimera_vfs_claim_try_acquire(ctx->vfs->vfs_state, file, claim,
                                         NULL) == CHIMERA_CLAIM_GRANTED);
    chimera_vfs_claim_share_acquire(ctx->vfs_thread, ctx->vfs->vfs_state, file, claim,
                                    record_cb, NULL);
} /* take_share */

/*
 * The opens of many clients on one file ask for a share record each, and they can
 * all be with the backend at once.  They use the window like anything else, and
 * what they give up goes through while others hang: another node waits for it.
 */
static void
test_share_burst(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir)
{
    static struct chimera_vfs_claim claim[41];
    struct chimera_vfs_open_handle *h[2];
    struct chimera_vfs_file_state  *file, *other;

    create_held(ctx, dir, "share", 2, h);
    file  = file_state(ctx, h[0]);
    other = file_state(ctx, h[1]);
    reset_claims();
    records_answered = records_granted = 0;

    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 1);
    for (int i = 0; i < 40; i++) {
        take_share(ctx, file, &claim[i], i + 1);
    }
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_ACQUIRE]) == SHARE(MEMCLAIM_WINDOW));
    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 0);
    while (records_answered < 40) {
        evpl_continue(ctx->evpl);
    }
    assert(records_granted == 40);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("the share records of one file stay within their share of the window");

    /* Acquires that hang, more than there is room for. */
    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 1);
    for (int i = 0; i < 39; i++) {
        chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim[i]);
    }
    WAIT_FOR(claim_get(&claims.share_released) == 39);
    records_answered = 0;
    for (int i = 0; i < 39; i++) {
        take_share(ctx, other, &claim[i], i + 1);
    }
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_ACQUIRE]) == SHARE(MEMCLAIM_WINDOW));

    uint32_t before = claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]);

    chimera_vfs_claim_shrink(file, &claim[39], CHIMERA_CLAIM_R, 0);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) > before);
    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim[39]);
    WAIT_FOR(claim_get(&claims.share_released) == 40);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("what gives up a part or all of a share record gets through while acquires hang");

    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 0);
    while (records_answered < 39) {
        evpl_continue(ctx->evpl);
    }
    for (int i = 0; i < 39; i++) {
        chimera_vfs_claim_release(ctx->vfs->vfs_state, other, &claim[i]);
    }
    WAIT_FOR(claim_get(&claims.share_released) == 79);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    chimera_vfs_state_put(ctx->vfs->vfs_state, other);
    release_held(ctx, 2, h);
    TEST_PASS("the share records that waited are sent once there is room");
} /* test_share_burst */

/*
 * Closes and acquires that do not finish leave room for releases.  An acquire
 * can hang until another node gives something back, and that node may be waiting
 * for one of these releases.
 */
static void
test_hung_requests_do_not_block_releases(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir,
    int                             n,
    struct chimera_vfs_file_state  *files[],
    struct chimera_vfs_claim        held[])
{
    /* Tokens to give back while the rest hangs. */
    reset_claims();
    for (int i = 0; i < 4; i++) {
        take_claim(ctx, files[i], &held[i], i + 1);
    }
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == 4);

    reset_claims();
    claim_hold(CHIMERA_VFS_WINDOW_CLOSE, 1);
    create_idle(ctx, dir, "hung", 40);
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_CLOSE]) == SHARE(MEMCLAIM_WINDOW));

    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 1);
    for (int i = 4; i < n; i++) {
        take_claim(ctx, files[i], &held[i], i + 1);
    }
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_ACQUIRE]) == MEMCLAIM_WINDOW / 8);

    queue_releases(ctx, files[0], 50);
    for (int i = 0; i < 4; i++) {
        chimera_vfs_claim_release(ctx->vfs->vfs_state, files[i], &held[i]);
    }
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 54);

    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) == 0);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == 0);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("releases get through while closes and acquires hang");

    /* A file that waits to acquire and no longer needs to must not ask. */
    chimera_vfs_claim_release(ctx->vfs->vfs_state, files[n - 1], &held[n - 1]);

    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 0);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == (uint32_t) n - 5);
    TEST_PASS("the acquires that waited are sent once there is room");

    claim_hold(CHIMERA_VFS_WINDOW_CLOSE, 0);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) >= 40);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("the closes that waited are sent once there is room");

    for (int i = 4; i < n - 1; i++) {
        chimera_vfs_claim_release(ctx->vfs->vfs_state, files[i], &held[i]);
    }
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 54 + (uint32_t) n - 5);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == (uint32_t) n - 5);
    TEST_PASS("a file that stopped needing its token while it waited asks for none");
} /* test_hung_requests_do_not_block_releases */

/*
 * Releases that do not finish leave room for closes and acquires.  If they could
 * fill the whole window, no delegation could be given and no idle handle closed
 * for as long as the module takes to answer them.
 */
static void
test_hung_releases_do_not_block_others(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir,
    struct chimera_vfs_file_state  *files[],
    struct chimera_vfs_claim        held[])
{
    reset_claims();
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 1);
    queue_releases(ctx, files[0], 40);
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_RELEASE]) ==
             SHARE_OF(MEMCLAIM_WINDOW, CHIMERA_VFS_WINDOW_RELEASE));

    /* An acquire goes through, and so do the closes of idle handles. */
    take_claim(ctx, files[1], &held[1], 1);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == 1);
    create_idle(ctx, dir, "hrel", 4);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) >= 4);

    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 0);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("acquires and closes get through while releases hang");

    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 0);
    chimera_vfs_claim_release(ctx->vfs->vfs_state, files[1], &held[1]);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 40 + 1);
    TEST_PASS("the releases that hung are done once they are answered");
} /* test_hung_releases_do_not_block_others */

/* A steady flow of releases must stop neither the closes nor an acquire. */
static void
test_releases_do_not_starve_others(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir,
    struct chimera_vfs_file_state  *file,
    struct chimera_vfs_file_state  *other,
    struct chimera_vfs_claim       *held)
{
    uint64_t start;

    /* Fill the closes' share and leave more of them waiting before the releases
     * come, so that the closes do not depend on when the next tick is. */
    reset_claims();
    claim_hold(CHIMERA_VFS_WINDOW_CLOSE, 1);
    create_idle(ctx, dir, "flow", 40);
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_CLOSE]) == SHARE(MEMCLAIM_WINDOW));
    queue_releases(ctx, file, FLOW_RELEASES);
    claim_hold(CHIMERA_VFS_WINDOW_CLOSE, 0);

    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) >= 100);
    start = now_ms();
    take_claim(ctx, other, held, 1);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == 1);
    fprintf(stderr, "    an acquire took %llu ms with %u of %d releases done\n",
            (unsigned long long) (now_ms() - start),
            claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]), FLOW_RELEASES);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) < FLOW_RELEASES / 2);
    TEST_PASS("an acquire gets through a steady flow of releases");
    chimera_vfs_claim_release(ctx->vfs->vfs_state, other, held);

    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) >= 40);
    fprintf(stderr, "    40 closes were done after %u of %d releases\n",
            claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]), FLOW_RELEASES);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) < FLOW_RELEASES);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("closes keep going under a steady flow of releases");

    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == FLOW_RELEASES + 1);
    assert(claim_get(&claims.disorder) == 0);
} /* test_releases_do_not_starve_others */

/*
 * Handles of unlinked files leave the cache at once and are closed by way of the
 * close thread's inbox.  They are closes of the same thread like any other.
 */
static void
test_unlinked_handles_use_the_window(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir)
{
    struct chimera_vfs_open_handle *held[MAX_HELD];

    reset_claims();
    chimera_vfs_ref_tracking_enable(ctx->vfs);
    create_held(ctx, dir, "gone", 60, held);
    for (int i = 0; i < 60; i++) {
        assert(chimera_vfs_unlinked_track(ctx->vfs, held[i]->fh, held[i]->fh_len) == CHIMERA_VFS_OK);
    }
    release_held(ctx, 60, held);

    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) >= 60);
    assert(claim_get(&claims.max_inflight[CHIMERA_VFS_WINDOW_CLOSE]) == SHARE(MEMCLAIM_WINDOW));
    TEST_PASS("the closes of unlinked files are held to the window as well");
    ctx->vfs->ref_tracking = 0;
} /* test_unlinked_handles_use_the_window */

/*
 * Requests of the close thread that wait in the core for a file's token must not
 * use up the room that the request for that token needs.  The purge of an
 * unlinked file sends such requests.
 */
struct parked_removes {
    struct chimera_vfs_thread_call  call;
    struct test_ctx                *ctx;
    struct chimera_vfs_open_handle *dir;
    int                             n;
    uint32_t                        done;
};

static void
parked_remove_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct parked_removes *p = private_data;

    (void) pre_attr;
    (void) post_attr;
    assert(error_code == CHIMERA_VFS_OK);
    chimera_atomic_add_fetch(&p->done, 1, CHIMERA_MEMORY_SEQ_CST);
} /* parked_remove_cb */

static void
parked_removes_run(void *private_data)
{
    static char            names[MAX_HELD][32];
    struct parked_removes *p = private_data;

    for (int i = 0; i < p->n; i++) {
        snprintf(names[i], sizeof(names[i]), "park%d", i);
        chimera_vfs_remove_at(close_vfs_thread, &p->ctx->root, p->dir, names[i], strlen(names[i]),
                              NULL, 0, 0, 0, 0, NULL, parked_remove_cb, p);
    }
} /* parked_removes_run */

static void
test_parked_requests_take_no_room(
    struct test_ctx                *ctx,
    struct chimera_vfs_open_handle *dir)
{
    struct parked_removes p = { .ctx = ctx, .dir = dir, .n = 40 };

    create_idle(ctx, dir, "park", p.n);
    WAIT_FOR(claim_get(&claims.total) == 0);
    reset_claims();

    p.call.fn           = parked_removes_run;
    p.call.private_data = &p;
    chimera_vfs_thread_call_post(close_vfs_thread, &p.call);

    WAIT_FOR(claim_get(&p.done) == (uint32_t) p.n);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) >= (uint32_t) p.n);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("requests that wait for a token leave room for the request that gets it");
} /* test_parked_requests_take_no_room */

/*
 * What umount counts of an unlinked file's purge that is running.  A purge can
 * take longer than the time umount gives to work that does not move, so each
 * step it finishes has to show.  And a close that has been sent is a request,
 * which umount counts with the others: it is not to be counted twice.
 */
struct running_probe {
    struct chimera_vfs_thread_call   call;
    struct chimera_vfs_close_thread *ct;
    uint8_t                          mount_id[CHIMERA_VFS_MOUNT_ID_SIZE];
    uint64_t                         n[3];
    uint64_t                         moved[3];
    uint32_t                         done;
};

static void
running_probe_run(void *arg)
{
    struct running_probe            *p = arg;
    struct chimera_vfs_unlinked_work work;

    memset(&work, 0, sizeof(work));
    work.kind                  = CHIMERA_VFS_UNLINKED_WORK_HANDLE;
    work.close_ref.needs_close = 1;
    memcpy(work.close_ref.fh, p->mount_id, sizeof(p->mount_id));
    p->ct->unlinked_running = &work;

    p->n[0] = chimera_vfs_unlinked_mount_work(p->ct, p->mount_id, &p->moved[0]);

    /* A step of the purge has finished. */
    work.steps++;
    p->n[1] = chimera_vfs_unlinked_mount_work(p->ct, p->mount_id, &p->moved[1]);

    /* Now its close is on its way. */
    work.close_sent = 1;
    p->n[2]         = chimera_vfs_unlinked_mount_work(p->ct, p->mount_id, &p->moved[2]);

    p->ct->unlinked_running = NULL;
    chimera_atomic_store_n(&p->done, 1, CHIMERA_MEMORY_SEQ_CST);
} /* running_probe_run */

static void
test_running_unlinked_work_shows_its_progress(struct test_ctx *ctx)
{
    static struct running_probe p;

    memset(&p, 0, sizeof(p));
    p.ct = &ctx->vfs->close_thread;
    memset(p.mount_id, 0xAB, sizeof(p.mount_id));
    p.call.fn           = running_probe_run;
    p.call.private_data = &p;
    chimera_vfs_thread_call_post(close_vfs_thread, &p.call);
    WAIT_FOR(claim_get(&p.done));

    assert(p.n[0] == 1 && p.n[1] == 1);
    assert(p.moved[1] != p.moved[0]);
    assert(p.n[2] == 0);
    TEST_PASS("a running purge shows its progress, and a close that was sent is counted once");
} /* test_running_unlinked_work_shows_its_progress */

/* Releases that wait for room when their mount goes must be sent and answered
 * first, however many there are. */
static void
test_umount_sends_queued_releases(
    struct test_ctx *ctx,
    const char      *fsname,
    int              nreleases)
{
    struct chimera_vfs_open_handle *dir, *h[20];
    struct chimera_vfs_file_state  *file[20];
    static struct chimera_vfs_claim held[20];
    char                            path[64];

    snprintf(path, sizeof(path), "/%s", fsname);
    mount_fs(ctx, "memclaim", fsname);
    dir = open_root(ctx, fsname);
    create_held(ctx, dir, "u", 20, h);
    for (int i = 0; i < 20; i++) {
        file[i] = file_state(ctx, h[i]);
    }
    WAIT_FOR(claim_get(&claims.total) == 0);
    reset_claims();

    for (int i = 0; i < 20; i++) {
        take_claim(ctx, file[i], &held[i], i + 1);
    }
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == 20);

    release_held(ctx, 20, h);
    chimera_vfs_release(ctx->vfs_thread, dir);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) >= 21);

    queue_releases(ctx, file[0], nreleases);
    for (int i = 0; i < 20; i++) {
        chimera_vfs_claim_release(ctx->vfs->vfs_state, file[i], &held[i]);
        chimera_vfs_state_put(ctx->vfs->vfs_state, file[i]);
    }

    chimera_vfs_umount(ctx->vfs_thread, NULL, path, mount_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);

    /* A token of an earlier case can come back meanwhile: at least these. */
    assert(claim_get(&claims.range_releases) == (uint32_t) nreleases);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) >= (uint32_t) nreleases + 20);
    assert(claim_get(&claims.left_at_umount) == 0);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    TEST_PASS("an umount waits until the releases queued for its mount are done");
} /* test_umount_sends_queued_releases */

static int umounted;

static void
umounted_cb(
    struct chimera_vfs_thread *thread,
    enum chimera_vfs_error     status,
    void                      *private_data)
{
    (void) thread;
    (void) private_data;
    assert(status == CHIMERA_VFS_OK);
    umounted = 1;
} /* umounted_cb */

/*
 * The same for the closes of unlinked files that wait for room.  Closes of
 * another module that finish meanwhile must not be taken for them.
 */
static void
test_umount_waits_for_unlinked_closes(struct test_ctx *ctx)
{
    struct chimera_vfs_open_handle *dir, *other, *h[40];

    mount_fs(ctx, "memclaim", "fs_gone");
    mount_fs(ctx, "memdef", "fs_other");
    dir   = open_root(ctx, "fs_gone");
    other = open_root(ctx, "fs_other");
    create_held(ctx, dir, "g", 40, h);
    chimera_vfs_ref_tracking_enable(ctx->vfs);
    for (int i = 0; i < 40; i++) {
        assert(chimera_vfs_unlinked_track(ctx->vfs, h[i]->fh, h[i]->fh_len) == CHIMERA_VFS_OK);
    }
    chimera_vfs_release(ctx->vfs_thread, dir);
    WAIT_FOR(claim_get(&claims.total) == 0);
    reset_claims();
    reset_stats(&memdef_stats);

    claim_hold(CHIMERA_VFS_WINDOW_CLOSE, 1);
    release_held(ctx, 40, h);
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_CLOSE]) == SHARE(MEMCLAIM_WINDOW));

    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_gone", umounted_cb, ctx);

    /* More closes than there are waiting, all of another module. */
    create_idle(ctx, other, "o", 60);
    WAIT_FOR(chimera_atomic_load_n(&memdef_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= 60);
    for (int i = 0; i < 20; i++) {
        evpl_continue(ctx->evpl);
    }
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) == 0);
    assert(!umounted);

    claim_hold(CHIMERA_VFS_WINDOW_CLOSE, 0);
    while (!umounted) {
        evpl_continue(ctx->evpl);
    }
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) >= 40);
    assert(claim_get(&claims.left_at_umount) == 0);
    TEST_PASS("an umount waits for the closes of unlinked files that wait for room");

    ctx->vfs->ref_tracking = 0;
    keep_dir(ctx, other);
} /* test_umount_waits_for_unlinked_closes */

/* A mount of its own with one file, whose claim state is returned.  Nothing of
 * it stays open. */
static struct chimera_vfs_file_state *
mount_with_file(
    struct test_ctx *ctx,
    const char      *fsname)
{
    struct chimera_vfs_open_handle *dir, *h;
    struct chimera_vfs_file_state  *file;
    uint32_t                        closes = claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]);

    mount_fs(ctx, "memclaim", fsname);
    dir = open_root(ctx, fsname);
    create_held(ctx, dir, "q", 1, &h);
    file = file_state(ctx, h);
    release_held(ctx, 1, &h);
    chimera_vfs_release(ctx->vfs_thread, dir);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) >= closes + 2);
    WAIT_FOR(claim_get(&claims.total) == 0);
    return file;
} /* mount_with_file */

/* The queue is shared, so the few releases of one mount can be behind very many
 * of another.  Their number does not change for long, but the queue moves. */
static void
test_umount_behind_another_mounts_releases(
    struct test_ctx *ctx,
    int              nreleases)
{
    struct chimera_vfs_file_state *busy, *few;

    busy = mount_with_file(ctx, "fs_busy");
    few  = mount_with_file(ctx, "fs_few");
    reset_claims();

    queue_releases(ctx, busy, nreleases);
    queue_releases(ctx, few, 10);
    chimera_vfs_state_put(ctx->vfs->vfs_state, busy);
    chimera_vfs_state_put(ctx->vfs->vfs_state, few);

    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_few", mount_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == (uint32_t) nreleases + 10);
    assert(claim_get(&claims.left_at_umount) == 0);

    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_busy", mount_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
    TEST_PASS("an umount waits for its releases behind those of another mount");
} /* test_umount_behind_another_mounts_releases */

/* Very many more releases come after the umount has first looked, so there is
 * not less left than there was then for a long time. */
static void
test_umount_with_releases_that_come_late(
    struct test_ctx *ctx,
    int              nreleases)
{
    struct chimera_vfs_file_state *file = mount_with_file(ctx, "fs_late");
    uint64_t                       start;

    reset_claims();
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 1);
    queue_releases(ctx, file, 100);

    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_late", umounted_cb, ctx);
    start = now_ms();
    while (now_ms() - start < 100) {
        evpl_continue(ctx->evpl);
    }
    assert(!umounted);

    queue_releases(ctx, file, nreleases);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 0);

    while (!umounted) {
        evpl_continue(ctx->evpl);
    }
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == (uint32_t) nreleases + 100);
    assert(claim_get(&claims.left_at_umount) == 0);
    TEST_PASS("an umount waits for releases that were queued after it began");
} /* test_umount_with_releases_that_come_late */

static uint32_t confirmed;
static int      confirm_granted;

static void
confirmed_cb(
    enum chimera_vfs_claim_result            result,
    struct chimera_vfs_claim                *claim,
    const struct chimera_vfs_claim_conflict *conflict,
    void                                    *private_data)
{
    confirm_granted = result == CHIMERA_CLAIM_GRANTED;
    chimera_atomic_add_fetch(&confirmed, 1, CHIMERA_MEMORY_SEQ_CST);
    (void) claim;
    (void) conflict;
    (void) private_data;
} /* confirmed_cb */

/* Put the confirm of a byte-range lock in the releases' queue: a lock that waits
 * for another one goes there when that is given back. */
static void
queue_confirm(
    struct test_ctx               *ctx,
    struct chimera_vfs_file_state *file)
{
    static struct {
        struct chimera_vfs_claim           first;
        struct chimera_vfs_claim           second;
        struct chimera_vfs_pending_acquire ticket;
    } sets[2];
    static int                          used;
    struct chimera_vfs_claim           *first  = &sets[used].first;
    struct chimera_vfs_claim           *second = &sets[used].second;
    struct chimera_vfs_pending_acquire *ticket = &sets[used].ticket;
    struct chimera_claim_owner          owner  = { 0 };
    struct chimera_vfs_claim_conflict   conflict;

    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = 1001;
    owner.owner_lo   = 1001;
    chimera_vfs_claim_init_range(first, true, false, 0, 10, &owner);
    assert(chimera_vfs_claim_try_acquire(ctx->vfs->vfs_state, file, first,
                                         &conflict) == CHIMERA_CLAIM_GRANTED);

    owner.proto      = CHIMERA_CLAIM_PROTO_POSIX;
    owner.client_key = 1002;
    owner.owner_lo   = 1002;
    chimera_vfs_claim_init_range(second, true, false, 0, 10, &owner);
    chimera_vfs_claim_acquire(ctx->vfs_thread, ctx->vfs->vfs_state, file, second, ticket,
                              true, true, confirmed_cb, NULL, NULL);
    assert(ticket->queued);
    used++;
    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, first);
} /* queue_confirm */

/* Run the umounting thread for a while; the umount must not finish in it. */
static void
umount_stays(
    struct test_ctx *ctx,
    uint32_t         ms)
{
    uint64_t start = now_ms();

    while (now_ms() - start < ms) {
        evpl_continue(ctx->evpl);
        assert(!umounted);
    }
} /* umount_stays */

static void
umount_finish(struct test_ctx *ctx)
{
    while (!umounted) {
        evpl_continue(ctx->evpl);
    }
    assert(claim_get(&claims.left_at_umount) == 0);
} /* umount_finish */

/* More releases come when there is almost nothing left, all of them are sent at
* once, and then they are answered slowly.  There is more left than there once
* was all the time, and no queue that moves, but one after the other is done. */
static void
test_umount_with_slow_answers(struct test_ctx *ctx)
{
    struct chimera_vfs_file_state *file = mount_with_file(ctx, "fs_slow");

    reset_claims();
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 1);
    queue_releases(ctx, file, 1);
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_slow", umounted_cb, ctx);
    umount_stays(ctx, 100);

    queue_releases(ctx, file, 11);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_RELEASE]) == 12);
    chimera_atomic_store_n(&claims.release_step_ms, 600, CHIMERA_MEMORY_SEQ_CST);
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 0);

    umount_finish(ctx);
    chimera_atomic_store_n(&claims.release_step_ms, 0, CHIMERA_MEMORY_SEQ_CST);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 12);
    TEST_PASS("an umount goes on waiting while one request after the other is answered");
} /* test_umount_with_slow_answers */

/* Handles of unlinked files that are idle in the cache when their mount goes.
 * Their closes take longer than the umount timeout, which is about handles that
 * somebody still holds. */
static void
test_umount_with_idle_unlinked_handles(struct test_ctx *ctx)
{
    struct chimera_vfs_open_handle *dir, *h[40];
    uint8_t                         fh[40][CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len[40];

    mount_fs(ctx, "memclaim", "fs_idle");
    dir = open_root(ctx, "fs_idle");
    create_held(ctx, dir, "i", 40, h);
    chimera_vfs_ref_tracking_enable(ctx->vfs);
    for (int i = 0; i < 40; i++) {
        fh_len[i] = h[i]->fh_len;
        memcpy(fh[i], h[i]->fh, fh_len[i]);
    }
    chimera_vfs_release(ctx->vfs_thread, dir);
    WAIT_FOR(claim_get(&claims.total) == 0);
    reset_claims();

    claim_hold(CHIMERA_VFS_WINDOW_CLOSE, 1);
    release_held(ctx, 40, h);
    for (int i = 0; i < 40; i++) {
        (void) chimera_vfs_unlinked_track(ctx->vfs, fh[i], fh_len[i]);
    }
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_idle", umounted_cb, ctx);
    umount_stays(ctx, 2500);
    claim_hold(CHIMERA_VFS_WINDOW_CLOSE, 0);

    umount_finish(ctx);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    ctx->vfs->ref_tracking = 0;
    TEST_PASS("an umount waits for the closes of idle handles of unlinked files past its timeout");
} /* test_umount_with_idle_unlinked_handles */

/* What the mount asks the backend for has to be over before the mount goes, and
 * what it was granted has to be given back, however long it may stay idle
 * otherwise: a token that is asked for, one that is held for nobody, and the
 * confirm of a lock behind releases that wait for room. */
static void
test_umount_with_acquires(struct test_ctx *ctx)
{
    static struct chimera_vfs_claim claim[2];
    struct chimera_vfs_file_state  *file;
    uint32_t                        idle_ms = ctx->vfs->vfs_state->implicit_idle_ms;

    ctx->vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    file = mount_with_file(ctx, "fs_ask");
    reset_claims();
    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 1);
    take_claim(ctx, file, &claim[0], 1);
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_ACQUIRE]) == 1);
    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim[0]);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_ask", umounted_cb, ctx);
    umount_stays(ctx, 200);
    claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 0);
    umount_finish(ctx);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 1);
    TEST_PASS("an umount waits for a token that is asked for, and gives it back");

    file = mount_with_file(ctx, "fs_token");
    reset_claims();
    take_claim(ctx, file, &claim[1], 1);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == 1);
    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim[1]);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_token", umounted_cb, ctx);
    umount_finish(ctx);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 1);
    TEST_PASS("an umount gives back a token that nothing uses");

    ctx->vfs->vfs_state->implicit_idle_ms = idle_ms;

    file = mount_with_file(ctx, "fs_lock");
    reset_claims();
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 1);
    queue_releases(ctx, file, 12);
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_RELEASE]) == 12);
    queue_confirm(ctx, file);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_lock", umounted_cb, ctx);
    umount_stays(ctx, 200);
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 0);
    umount_finish(ctx);
    assert(claim_get(&confirmed) == 1);
    assert(!confirm_granted); /* nothing new is given out on a mount that is going */
    chimera_atomic_store_n(&confirmed, 0, CHIMERA_MEMORY_SEQ_CST);
    TEST_PASS("a lock that waits for its confirm is answered before its mount goes");
} /* test_umount_with_acquires */

/* A file that is open keeps its mount, and what it needs while the umount is
 * trying is not refused: that would be remembered, and the mount stays. */
static void
test_failed_umount_leaves_files_usable(struct test_ctx *ctx)
{
    static struct chimera_vfs_claim claim;
    struct chimera_vfs_open_handle *dir, *h;
    struct chimera_vfs_file_state  *file;

    mount_fs(ctx, "memclaim", "fs_busy2");
    dir = open_root(ctx, "fs_busy2");
    create_held(ctx, dir, "o", 1, &h);
    file = file_state(ctx, h);
    chimera_vfs_release(ctx->vfs_thread, dir);
    WAIT_FOR(claim_get(&claims.total) == 0);
    reset_claims();

    ctx->done = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_busy2", mount_cb, ctx);
    assert(!ctx->done);
    take_claim(ctx, file, &claim, 1);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_EBUSY);

    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == 1);
    evpl_mutex_lock(&file->lock);
    assert(!file->bl_disabled && !file->bl_refused && file->bl_token);
    evpl_mutex_unlock(&file->lock);

    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    chimera_vfs_release(ctx->vfs_thread, h);
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_busy2", mount_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
    assert(claim_get(&claims.left_at_umount) == 0);
    TEST_PASS("an umount that fails leaves the open files of its mount usable");
} /* test_failed_umount_leaves_files_usable */

/* An open that asks for its share record while an umount is trying is not
 * told that it is granted without one: the mount stays when the umount fails. */
static void
test_failed_umount_keeps_share_records(struct test_ctx *ctx)
{
    static struct chimera_vfs_claim claim;
    struct chimera_vfs_open_handle *dir, *h;
    struct chimera_vfs_file_state  *file;

    mount_fs(ctx, "memclaim", "fs_busy3");
    dir = open_root(ctx, "fs_busy3");
    create_held(ctx, dir, "o", 1, &h);
    file = file_state(ctx, h);
    chimera_vfs_release(ctx->vfs_thread, dir);
    WAIT_FOR(claim_get(&claims.total) == 0);
    reset_claims();
    records_answered = records_granted = 0;

    ctx->done = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_busy3", mount_cb, ctx);
    assert(!ctx->done);
    take_share(ctx, file, &claim, 1);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_EBUSY);
    while (records_answered < 1) {
        evpl_continue(ctx->evpl);
    }
    assert(records_granted == 0);
    assert(claim.backend_share == 0);

    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim);
    records_answered = records_granted = 0;
    take_share(ctx, file, &claim, 1);
    while (records_answered < 1) {
        evpl_continue(ctx->evpl);
    }
    assert(records_granted == 1);
    assert(claim.backend_share == 1);

    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    chimera_vfs_release(ctx->vfs_thread, h);
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_busy3", mount_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
    TEST_PASS("an open is not granted without its share record while an umount is trying");
} /* test_failed_umount_keeps_share_records */

static void
news_cb(void *arg)
{
    (*(int *) arg)++;
} /* news_cb */

/* Work that another thread queues after the close thread has looked keeps the
 * mount in the table, and the look and the removal are one step.  Only work of
 * that mount does. */
static void
test_umount_sees_late_work(struct test_ctx *ctx)
{
    struct chimera_vfs_state      *state = ctx->vfs->vfs_state;
    struct chimera_vfs_file_state *file, *other;
    struct chimera_vfs_bl_watch    watch = { 0 };
    int                            ran   = 0;

    file  = mount_with_file(ctx, "fs_news");
    other = mount_with_file(ctx, "fs_nonews");
    reset_claims();

    chimera_vfs_claim_backend_watch(state, &watch, file->fh);
    queue_releases(ctx, other, 1);
    assert(chimera_vfs_claim_backend_if_no_news(state, &watch, news_cb, &ran) && ran == 1);

    /* Also when it has been sent, and answered, by the time of the look. */
    queue_releases(ctx, file, 1);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == 2);
    assert(!chimera_vfs_claim_backend_if_no_news(state, &watch, news_cb, &ran) && ran == 1);

    chimera_vfs_claim_backend_watch(state, &watch, file->fh);
    assert(chimera_vfs_claim_backend_if_no_news(state, &watch, news_cb, &ran) && ran == 2);
    chimera_vfs_claim_backend_unwatch(state, &watch);

    chimera_vfs_state_put(state, file);
    chimera_vfs_state_put(state, other);
    TEST_PASS("an umount sees work that is queued after the close thread has looked");
} /* test_umount_sees_late_work */

/* The release of a share record that failed waits before it is sent again.  The
 * mount does not go without it, and it does not wait that long. */
static void
test_umount_with_a_failed_share_release(struct test_ctx *ctx)
{
    static struct chimera_vfs_claim claim;
    struct chimera_vfs_file_state  *file = mount_with_file(ctx, "fs_share");
    uint64_t                        start;

    reset_claims();
    records_answered = 0;
    take_share(ctx, file, &claim, 1);
    while (!records_answered) {
        evpl_continue(ctx->evpl);
    }

    chimera_atomic_store_n(&claims.share_fail, 1, CHIMERA_MEMORY_SEQ_CST);
    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim);
    WAIT_FOR(claim_get(&claims.share_fail) == 0);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    assert(claim_get(&claims.share_released) == 0);

    start    = now_ms();
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_share", umounted_cb, ctx);
    umount_finish(ctx);
    assert(claim_get(&claims.share_released) == 1);
    assert(now_ms() - start < 900);
    TEST_PASS("an umount has a share record given back whose release had failed");

    /* A backend that goes on failing it gets one more attempt, and no more. */
    file = mount_with_file(ctx, "fs_share2");
    reset_claims();
    records_answered = 0;
    take_share(ctx, file, &claim, 1);
    while (!records_answered) {
        evpl_continue(ctx->evpl);
    }
    chimera_atomic_store_n(&claims.share_fail, 1000, CHIMERA_MEMORY_SEQ_CST);
    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim);
    WAIT_FOR(claim_get(&claims.share_fail) == 999);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);

    start    = now_ms();
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_share2", umounted_cb, ctx);
    umount_finish(ctx);
    assert(claim_get(&claims.share_fail) == 998);
    assert(now_ms() - start < 900);
    chimera_atomic_store_n(&claims.share_fail, 0, CHIMERA_MEMORY_SEQ_CST);
    TEST_PASS("an umount does not wait for a release that goes on failing");

    /* A release that is on its way when the umount asks, and fails only then,
     * is hurried like one that had failed before. */
    file = mount_with_file(ctx, "fs_share3");
    reset_claims();
    records_answered = 0;
    take_share(ctx, file, &claim, 1);
    while (!records_answered) {
        evpl_continue(ctx->evpl);
    }
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 1);
    chimera_atomic_store_n(&claims.share_fail, 1, CHIMERA_MEMORY_SEQ_CST);
    chimera_vfs_claim_release(ctx->vfs->vfs_state, file, &claim);
    /* The record's release, and the token of the file that goes back with it. */
    WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_RELEASE]) == 2);
    chimera_vfs_state_put(ctx->vfs->vfs_state, file);

    start    = now_ms();
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_share3", umounted_cb, ctx);
    umount_stays(ctx, 100);
    claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 0);
    umount_finish(ctx);
    assert(claim_get(&claims.share_released) == 1);
    assert(now_ms() - start < 900);
    TEST_PASS("an umount gives a release that fails while it waits another attempt");
} /* test_umount_with_a_failed_share_release */

struct taking_call {
    struct chimera_vfs_thread_call   call;
    struct chimera_vfs_close_thread *ct;
    int                              by;
    uint32_t                         done;
};

static void
taking_run(void *arg)
{
    struct taking_call *c = arg;

    c->ct->taking += c->by;
    chimera_atomic_store_n(&c->done, 1, CHIMERA_MEMORY_SEQ_CST);
} /* taking_run */

static void
taking_post(
    struct test_ctx *ctx,
    int              by)
{
    struct taking_call c = { .ct = &ctx->vfs->close_thread, .by = by };

    c.call.fn           = taking_run;
    c.call.private_data = &c;
    chimera_vfs_thread_call_post(close_vfs_thread, &c.call);
    WAIT_FOR(claim_get(&c.done));
} /* taking_post */

/* Asked in the middle of a pass, the close thread cannot say that there is
 * nothing: the pass holds handles that no list shows. */
static void
test_umount_in_the_middle_of_a_pass(struct test_ctx *ctx)
{
    struct chimera_vfs_file_state *file = mount_with_file(ctx, "fs_pass");

    chimera_vfs_state_put(ctx->vfs->vfs_state, file);
    taking_post(ctx, 1);
    umounted = 0;
    chimera_vfs_umount(ctx->vfs_thread, NULL, "/fs_pass", umounted_cb, ctx);
    umount_stays(ctx, 200);
    taking_post(ctx, -1);
    umount_finish(ctx);
    TEST_PASS("an umount does not take the middle of a pass for the end of the work");
} /* test_umount_in_the_middle_of_a_pass */

#define CLAIM_FILES       60
#define LONG_BACKLOG      15000

static int                            shutdown_releases = 400;
static uint32_t                       hung; /* acquires outstanding when the shutdown begins */
static int                            hang_acquires = 1; /* leave acquires that never finish */
static int                            inflight_mode;     /* leave releases that finish a little later */
static int                            slow_acquires;     /* leave acquires that finish one by one */

#define SLOW_ACQUIRE_MS   450

#define INFLIGHT_RELEASES 8
#define INFLIGHT_HOLD_MS  1500

/* What the shutdown case leaves queued. */
static struct chimera_vfs_file_state *claim_files[CLAIM_FILES];
static struct chimera_vfs_claim       claim_held[CLAIM_FILES];

static void
test_claims(
    struct test_ctx *ctx,
    int              backlog,
    int              umounts,
    int              slow,
    int              only_shutdown)
{
    struct chimera_vfs_open_handle *held[MAX_HELD], *dir;

    close_vfs_thread = ctx->vfs->close_thread.vfs_thread;

    /* A token that nothing uses is given back at once. */
    ctx->vfs->vfs_state->implicit_idle_ms = 0;

    mount_fs(ctx, "memclaim", "fs_claim");
    dir = open_root(ctx, "fs_claim");

    create_held(ctx, dir, "c", CLAIM_FILES, held);
    for (int i = 0; i < CLAIM_FILES; i++) {
        claim_files[i] = file_state(ctx, held[i]);
    }

    if (backlog) {
        /* More than fits in the five seconds after which umount and shutdown give
         * up on a backend that does nothing: this one is only slow. */
        shutdown_releases = LONG_BACKLOG;
        test_umount_sends_queued_releases(ctx, "fs_long", LONG_BACKLOG);
    } else if (umounts) {
        test_umount_behind_another_mounts_releases(ctx, LONG_BACKLOG);
        test_umount_with_releases_that_come_late(ctx, LONG_BACKLOG);
        test_umount_with_a_failed_share_release(ctx);
    } else if (slow) {
        test_umount_with_slow_answers(ctx);
        test_umount_with_idle_unlinked_handles(ctx);
        test_umount_with_acquires(ctx);
        test_umount_in_the_middle_of_a_pass(ctx);
        test_umount_sees_late_work(ctx);
        test_failed_umount_leaves_files_usable(ctx);
        test_failed_umount_keeps_share_records(ctx);
    } else if (only_shutdown) {
        /* Below. */
        (void) 0;
    } else {
        test_release_burst(ctx, claim_files[0]);
        test_token_burst(ctx, CLAIM_FILES, claim_files, claim_held);
        test_record_burst(ctx, claim_files[0], CLAIM_FILES, claim_held);
        test_share_burst(ctx, dir);
        test_hung_requests_do_not_block_releases(ctx, dir, CLAIM_FILES, claim_files, claim_held);
        test_hung_releases_do_not_block_others(ctx, dir, claim_files, claim_held);
        test_releases_do_not_starve_others(ctx, dir, claim_files[0], claim_files[1], &claim_held[1]);
        test_unlinked_handles_use_the_window(ctx, dir);
        test_parked_requests_take_no_room(ctx, dir);
        test_running_unlinked_work_shows_its_progress(ctx);
        test_umount_sends_queued_releases(ctx, "fs_away", 200);
        test_umount_waits_for_unlinked_closes(ctx);
        reset_claims();
    }
    reset_claims();

    release_held(ctx, CLAIM_FILES, held);
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_CLOSE]) >= CLAIM_FILES);
    keep_dir(ctx, dir);
} /* test_claims */

/* What the shutdown case has to deal with besides the idle handles. */
static void
leave_claims_queued(struct test_ctx *ctx)
{
    /* Tokens for half of the files, to be given back at the last moment, and a
     * queue of range releases that takes longer to drain than the closes do.  The
     * other half asks for tokens that never come, and most of those requests
     * are still waiting for room, and the drain gives up on them when nothing
     * moves any more.  With inflight_mode there are only a few releases that
     * have been sent already, and that the module answers some time later. */
    reset_claims();

    if (inflight_mode) {
        claim_hold(CHIMERA_VFS_WINDOW_RELEASE, 1);
        queue_releases(ctx, claim_files[0], INFLIGHT_RELEASES);
        WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_RELEASE]) == INFLIGHT_RELEASES);
        chimera_atomic_store_n(&claims.release_hold_until_ms, now_ms() + INFLIGHT_HOLD_MS,
                               CHIMERA_MEMORY_SEQ_CST);
        for (int i = 0; i < CLAIM_FILES; i++) {
            chimera_vfs_state_put(ctx->vfs->vfs_state, claim_files[i]);
        }
        return;
    }

    for (int i = 0; i < CLAIM_FILES / 2; i++) {
        take_claim(ctx, claim_files[i], &claim_held[i], i + 1);
    }
    WAIT_FOR(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) == CLAIM_FILES / 2);
    /* Not with a long backlog, which would then have to go two at a time. */
    if (hang_acquires) {
        claim_hold(CHIMERA_VFS_WINDOW_ACQUIRE, 1);
        for (int i = CLAIM_FILES / 2; i < CLAIM_FILES; i++) {
            take_claim(ctx, claim_files[i], &claim_held[i], i + 1);
        }
        WAIT_FOR(claim_get(&claims.inflight[CHIMERA_VFS_WINDOW_ACQUIRE]) == SHARE(MEMCLAIM_WINDOW));
        hung = SHARE(MEMCLAIM_WINDOW);
        if (slow_acquires) {
            /* They do come, one after the other, and each lets another one be
             * sent: as many are outstanding as before, and still it moves. */
            hung = CLAIM_FILES - CLAIM_FILES / 2;
            chimera_atomic_store_n(&claims.acquire_step_ms, SLOW_ACQUIRE_MS, CHIMERA_MEMORY_SEQ_CST);
        }
    }
    for (int i = 0; i < CLAIM_FILES / 2; i++) {
        chimera_vfs_claim_release(ctx->vfs->vfs_state, claim_files[i], &claim_held[i]);
    }
    /* What is behind a confirm must be sent as well. */
    queue_releases(ctx, claim_files[0], shutdown_releases / 2);
    queue_confirm(ctx, claim_files[1]);
    queue_releases(ctx, claim_files[0], shutdown_releases / 2);
    for (int i = 0; i < CLAIM_FILES; i++) {
        chimera_vfs_state_put(ctx->vfs->vfs_state, claim_files[i]);
    }
} /* leave_claims_queued */

/*
 * Leave a backlog of idle handles behind the window and shut the VFS down at
 * once.  The close thread's drain has to see the handles that are still in the
 * cache, not only the closes in flight, and has to finish by closing them all.
 * The claim releases that wait for room must reach the backend as well.
 */
static void
test_shutdown_drains_backlog(
    struct test_ctx *ctx,
    int              with_claims)
{
    struct chimera_vfs_open_handle *dir;
    uint32_t                        before;
    uint64_t                        start;

    before = chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST);

    dir = open_root(ctx, "fs_memwin");

    create_idle(ctx, dir, "g", 40);

    chimera_vfs_release(ctx->vfs_thread, dir);

    /* A directory still open would keep the drain from finishing. */
    for (int i = 0; i < ctx->ndirs; i++) {
        chimera_vfs_release(ctx->vfs_thread, ctx->dirs[i]);
    }

    if (with_claims) {
        leave_claims_queued(ctx);
    }

    /* No waiting: destroy has to close what is idle, a window at a time. */
    start = now_ms();
    chimera_vfs_thread_destroy(ctx->vfs_thread);
    chimera_vfs_destroy(ctx->vfs);
    fprintf(stderr, "    shutdown took %llu ms\n", (unsigned long long) (now_ms() - start));
    if (inflight_mode) {
        /* Everything was sent before the shutdown began, and the module answers
         * a good while later: the close thread has to be there to take the
         * answers back. */
        assert(now_ms() - start >= INFLIGHT_HOLD_MS - 300);
        assert(claim_get(&claims.total) == 0);
        assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) == INFLIGHT_RELEASES);
        TEST_PASS("shutdown waits for the claim requests that are on their way");
        return;
    } else if (slow_acquires) {
        /* All of them were waited for: nothing was given up on after 5 s. */
        assert(now_ms() - start > 6000);
        assert(claim_get(&claims.total) == 0);
        assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) >= CLAIM_FILES / 2 + hung);
        TEST_PASS("shutdown goes on waiting while one request after the other is answered");
    } else if (with_claims && hang_acquires) {
        /* A request that does not come back is waited for until nothing has
         * moved for 5 s, and no longer. */
        assert(now_ms() - start >= 4500 && now_ms() - start < 20000);
        TEST_PASS("shutdown waits for acquires that hang, but not for ever");
    } else {
        assert(now_ms() - start < 4500 || shutdown_releases == LONG_BACKLOG);
        TEST_PASS("shutdown does not wait for what waits for room");
    }

    assert(chimera_atomic_load_n(&memwin_stats.inflight, CHIMERA_MEMORY_SEQ_CST) == 0);
    assert(chimera_atomic_load_n(&memwin_stats.closes, CHIMERA_MEMORY_SEQ_CST) >= before + 40);
    assert(chimera_atomic_load_n(&memwin_stats.max_inflight, CHIMERA_MEMORY_SEQ_CST) <= MEMWIN_WINDOW);

    TEST_PASS("shutdown closes a backlog of idle handles and stays within the window");

    if (!with_claims) {
        return;
    }

    /* The lock is on a file that gives a token back.  When it is there first, the
     * token has a use again and stays, and otherwise the lock can need one of its
     * own, when there is room to ask for it. */
    assert(claim_get(&claims.range_releases) == (uint32_t) shutdown_releases);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_RELEASE]) >= shutdown_releases + 1 + CLAIM_FILES / 2 - 1);
    assert(claim_get(&claims.done[CHIMERA_VFS_WINDOW_ACQUIRE]) <= CLAIM_FILES / 2 + hung + 1);
    assert(claim_get(&confirmed) == 1 && confirm_granted);
    assert(claim_get(&claims.max_total) <= MEMCLAIM_WINDOW);
    assert(claim_get(&claims.disorder) == 0);
    TEST_PASS("shutdown sends the releases that wait for room and stays within the window");
} /* test_shutdown_drains_backlog */

int
main(
    int    argc,
    char **argv)
{
    struct test_ctx               ctx = { 0 };
    struct chimera_vfs_module_cfg module_cfgs[4];
    struct prometheus_metrics    *metrics;
    int                           backlog     = argc > 1 && strcmp(argv[1], "backlog") == 0;
    int                           umounts     = argc > 1 && strcmp(argv[1], "umounts") == 0;
    int                           inflight    = argc > 1 && strcmp(argv[1], "inflight") == 0;
    int                           delegated   = argc > 1 && strcmp(argv[1], "delegated") == 0;
    int                           patient     = argc > 1 && strcmp(argv[1], "patient") == 0;
    int                           slow        = argc > 1 && strcmp(argv[1], "slow") == 0;
    int                           with_claims = backlog || umounts || inflight || delegated || patient || slow ||
        (argc > 1 && strcmp(argv[1], "claims") == 0);

    /* Set before the VFS starts: the sweep reads these once, on first use. */
    setenv("CHIMERA_CLOSE_SWEEP_MIN_AGE_MS", "200", 1);
    setenv("CHIMERA_CLOSE_SWEEP_INTERVAL_MS", "2000", 1);
    setenv("CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT", "8", 1);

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

    vfs_memclaim.capabilities = vfs_memfs.capabilities | CHIMERA_VFS_CAP_CLAIM_RECORD |
        CHIMERA_VFS_CAP_CLAIM_RANGE | CHIMERA_VFS_CAP_CLAIM_SHARE;
    vfs_memclaim.init    = vfs_memfs.init;
    vfs_memclaim.destroy = vfs_memfs.destroy;

    test_window_resolution();
    test_shares();

    metrics = prometheus_metrics_create(NULL, NULL, 0);
    assert(metrics != NULL);

    memset(module_cfgs, 0, sizeof(module_cfgs));
    strncpy(module_cfgs[0].module_name, "memwin", sizeof(module_cfgs[0].module_name) - 1);
    strncpy(module_cfgs[1].module_name, "memdef", sizeof(module_cfgs[1].module_name) - 1);
    strncpy(module_cfgs[2].module_name, "memclaim", sizeof(module_cfgs[2].module_name) - 1);
    strncpy(module_cfgs[3].module_name, "memkv", sizeof(module_cfgs[3].module_name) - 1);

    ctx.evpl = evpl_create(NULL);
    assert(ctx.evpl != NULL);

    /* A module whose requests block, as the ones that use the kernel's file systems
     * do, gets them on another thread, which hands them back to the close thread
     * when they are done. */
    if (inflight || delegated || patient) {
        vfs_memclaim.blocking_ops = CHIMERA_VFS_OP_BIT(CHIMERA_VFS_OP_CLAIM_ACQUIRE) |
            CHIMERA_VFS_OP_BIT(CHIMERA_VFS_OP_CLAIM_RELEASE) |
            CHIMERA_VFS_OP_BIT(CHIMERA_VFS_OP_CLOSE);
    }

    ctx.vfs = chimera_vfs_init(inflight || delegated || patient, 0, module_cfgs, 4, "memkv", 60, 1, 1, 0, metrics);
    assert(ctx.vfs != NULL);

    ctx.vfs_thread = chimera_vfs_thread_init(ctx.evpl, ctx.vfs);
    assert(ctx.vfs_thread != NULL);

    /* The claim cases are a run of their own ("claims"), and so are the ones with
     * a long backlog ("backlog", "umounts"), answers
     * that come slowly or late ("slow", "patient", "inflight"), or a module whose requests
     * are done on another thread ("delegated"), to keep each short. */
    if (with_claims) {
        mount_fs(&ctx, "memwin", "fs_memwin");
        /* Only two cases leave acquires that never finish: it takes the drain 5 s
         * to give up on them, and the others are long enough. */
        hang_acquires = !(backlog || umounts || inflight || slow);
        inflight_mode = inflight;
        slow_acquires = patient;
        test_claims(&ctx, backlog, umounts, slow, inflight || delegated || patient);
    } else {
        run_window_case(&ctx, "memwin", &memwin_stats, MEMWIN_WINDOW, 40);
        run_window_case(&ctx, "memdef", &memdef_stats, MEMDEF_WINDOW, 40);

        test_full_module_does_not_block_others(&ctx);
        test_two_backlogs_drain_together(&ctx);
        test_unwanted_refusal_does_not_end_sweep(&ctx);
        test_expedited_close_is_not_held_up(&ctx);
        test_failed_eviction_close_does_not_fail_open(&ctx);
    }

    test_shutdown_drains_backlog(&ctx, with_claims);

    mbt_watchdog_disarm();

    evpl_destroy(ctx.evpl);
    prometheus_metrics_destroy(metrics);

    fprintf(stderr, "vfs_close_window_test: all tests passed\n");
    return 0;
} /* main */
