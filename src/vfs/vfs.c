// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#define _GNU_SOURCE 1

#include "common/atomic.h"
#include "common/thread_name.h"
#include "common/thread.h"
#include "common/compiler.h"
#include <errno.h>
#include <stdio.h>
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */
#ifndef _WIN32
#include <dlfcn.h>
#include <limits.h>
#endif /* ifndef _WIN32 */
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */
#include <utlist.h>

#include "common/platform.h"
#include "common/common_config.h"
#include "common/chimera_rcu.h"
#include "vfs/vfs.h"
#include "vfs/vfs_internal.h"
#include "vfs/vfs_open_cache.h"
#include "vfs/vfs_rootfs.h"
#include "vfs/vfs_dump.h"
#include "vfs/vfs_name_cache.h"
#include "vfs/vfs_attr_cache.h"
#include "vfs/vfs_user_cache.h"
#include "vfs/vfs_identity.h"
#include "vfs/vfs_notify.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_claim_metrics.h"
#include "vfs/vfs_pnfs.h"
#include "vfs/vfs_mount_table.h"
#include "common/misc.h"
#include "common/macros.h"
#include "prometheus-c.h"

SYMBOL_EXPORT struct chimera_vfs_clock chimera_vfs_clock;

SYMBOL_EXPORT void
chimera_vfs_clock_init(void)
{
    if (chimera_vfs_clock.initialized) {
        return; /* process-global singleton; first vfs wins */
    }

    stopwatch_context_init(&chimera_vfs_clock.ctx);

    stopwatch_start(&chimera_vfs_clock.ctx, &chimera_vfs_clock.base_sw);
    chimera_vfs_clock.initialized = 1;
} /* chimera_vfs_clock_init */

SYMBOL_EXPORT void
chimera_vfs_clock_shutdown(void)
{
    chimera_vfs_clock.initialized = 0;
} /* chimera_vfs_clock_shutdown */

static void
chimera_vfs_delegation_drain(struct chimera_vfs_delegation_thread *delegation_thread)
{
    struct chimera_vfs_thread  *thread = delegation_thread->vfs_thread;
    struct chimera_vfs_request *requests, *request;
    struct chimera_vfs_module  *module;

    evpl_mutex_lock(&delegation_thread->lock);
    requests                    = delegation_thread->requests;
    delegation_thread->requests = NULL;
    evpl_mutex_unlock(&delegation_thread->lock);

    while (requests) {
        request = requests;
        LL_DELETE(requests, request);

        module = request->module;
        module->dispatch(request, thread->module_private[module->fh_magic]);
    }
} /* chimera_vfs_delegation_drain */

static void
chimera_vfs_delegation_thread_wake(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
    struct chimera_vfs_delegation_thread *delegation_thread = container_of(doorbell, struct
                                                                           chimera_vfs_delegation_thread,
                                                                           doorbell);

    chimera_vfs_delegation_drain(delegation_thread);
} /* chimera_vfs_delegation_thread_wake */

static void
chimera_vfs_delegation_thread_poll(
    struct evpl *evpl,
    void        *private_data)
{
    struct chimera_vfs_delegation_thread *delegation_thread = private_data;

    chimera_vfs_delegation_drain(delegation_thread);
} /* chimera_vfs_delegation_thread_poll */

static void *
chimera_vfs_delegation_thread_init(
    struct evpl *evpl,
    void        *private_data)
{
    struct chimera_vfs_delegation_thread *delegation_thread = private_data;

    delegation_thread->evpl       = evpl;
    delegation_thread->vfs_thread = chimera_vfs_thread_init(evpl, delegation_thread->vfs);

    evpl_add_doorbell(evpl, &delegation_thread->doorbell,
                      chimera_vfs_delegation_thread_wake);

    if (delegation_thread->mode == CHIMERA_VFS_DELEGATION_ASYNC) {
        delegation_thread->poll = evpl_add_poll(evpl,
                                                NULL,
                                                NULL,
                                                chimera_vfs_delegation_thread_poll,
                                                delegation_thread);
    }

    return private_data;
} /* chimera_vfs_delegation_thread_init */

static void
chimera_vfs_delegation_thread_shutdown(
    struct evpl *evpl,
    void        *private_data)
{
    struct chimera_vfs_delegation_thread *delegation_thread = private_data;

    if (delegation_thread->poll) {
        evpl_remove_poll(evpl, delegation_thread->poll);
        delegation_thread->poll = NULL;
    }

    evpl_remove_doorbell(evpl, &delegation_thread->doorbell);

    /* A request that was queued and not looked at has an owner that waits for
     * it.  Hand it to the module, which completes what it has when its thread
     * goes. */
    chimera_vfs_delegation_drain(delegation_thread);

    chimera_vfs_thread_destroy(delegation_thread->vfs_thread);
} /* chimera_vfs_delegation_thread_shutdown */

/* Number of requests the close thread may keep outstanding to a module that does
 * not set max_inflight_closes: CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT when it is set to
 * a number in [1, 1000000], else CHIMERA_VFS_CLOSE_WINDOW_DEFAULT. */
static uint32_t
chimera_vfs_close_default_window(void)
{
    static uint32_t cached = 0;

    if (cached) {
        return cached;
    }

    const char     *env = getenv("CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT");

    if (env && *env) {
        char              *endp = NULL;
        unsigned long long n    = strtoull(env, &endp, 10);

        if (endp && endp != env && *endp == '\0' && n >= 1 && n <= 1000000) {
            cached = (uint32_t) n;
            return cached;
        }
        /* Malformed / out-of-range value: fall through to the default rather
         * than crash the daemon at boot on a typo. */
        chimera_vfs_error("CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT=\"%s\" is not a number "
                          "from 1 to 1000000, using %u instead",
                          env, CHIMERA_VFS_CLOSE_WINDOW_DEFAULT);
    }

    cached = CHIMERA_VFS_CLOSE_WINDOW_DEFAULT;
    return cached;
} /* chimera_vfs_close_default_window */

SYMBOL_EXPORT uint32_t
chimera_vfs_close_window(const struct chimera_vfs_module *module)
{
    if (module->max_inflight_closes) {
        return module->max_inflight_closes;
    }

    return chimera_vfs_close_default_window();
} /* chimera_vfs_close_window */

/* How many more requests of the class can be sent to the module now.
 *
 * Each class has an eighth of the window kept for it.  The least a class keeps
 * only matters for a window below 16, where releases keep two places; see
 * chimera_vfs_close_slot_get().  What a class is not using of that is not
 * available to the other two, and all the rest goes to whoever comes first.  So
 * one class alone can use about three quarters of a window of 16 or more (about
 * seven eighths for a module that keeps nothing for acquires, see
 * chimera_vfs_close_slot_get()), and one that is below its kept part can send,
 * whatever the others have
 * outstanding and however long they take: sending from the kept part adds to the
 * count exactly what it takes off the reserve.
 *
 * That is more than a matter of fairness.  An acquire can stay outstanding for
 * as long as another node takes to give something back, and that node may itself
 * be waiting for a release of ours.
 *
 * Negative when requests that had to stay in order with another one went out
 * with it without being asked about here. */
static int64_t
chimera_vfs_close_slot_free(
    const struct chimera_vfs_close_slot *slot,
    enum chimera_vfs_window_class        klass)
{
    int64_t room = slot->window;

    for (int c = 0; c < CHIMERA_VFS_WINDOW_CLASSES; c++) {
        if (c != (int) klass && slot->count[c] < slot->kept[c]) {
            room -= slot->kept[c];
        } else {
            room -= slot->count[c];
        }
    }

    return room;
} /* chimera_vfs_close_slot_free */

SYMBOL_EXPORT int
chimera_vfs_close_slot_room(
    const struct chimera_vfs_close_slot *slot,
    enum chimera_vfs_window_class        klass)
{
    if (slot->close_thread->last_service) {
        return klass != CHIMERA_VFS_WINDOW_ACQUIRE;
    }

    return chimera_vfs_close_slot_free(slot, klass) > 0;
} /* chimera_vfs_close_slot_room */

SYMBOL_EXPORT struct chimera_vfs_close_slot *
chimera_vfs_close_slot_get(
    struct chimera_vfs_thread       *thread,
    const struct chimera_vfs_module *module)
{
    struct chimera_vfs_close_slot *slot = &thread->close_slots[module->fh_magic];
    uint32_t                       w;

    if (slot->window) {
        return slot;
    }

    w = chimera_vfs_close_window(module);

    if (module->capabilities & (CHIMERA_VFS_CAP_CLAIM_AGGREGATE | CHIMERA_VFS_CAP_CLAIM_RANGE |
                                CHIMERA_VFS_CAP_CLAIM_RECORD | CHIMERA_VFS_CAP_CLAIM_SESSION |
                                CHIMERA_VFS_CAP_CLAIM_SHARE)) {
        /* A window of at least 4, so that the least each kind needs (below) fits
         * with a place to spare.  Less than this could stop for good. */
        if (w < 4) {
            w = 4;
        }

        /* Each kind keeps an eighth of the window.  That is more than enough
         * for a large window, and only a window below 16 has an eighth of less
         * than 2, so the least below only matters there.  For 8192 all three
         * kinds keep 1024.  For 16 they keep 2 each, for 8 and for 4 they keep
         * 1 (close), 1 (acquire) and 2 (release).
         *
         * The least is 1 for every kind, so that each can always send one.
         * Releases get 2, because one place can be held for long by a range
         * confirm, which is counted as a release: with one place, the release
         * of a delegation would then wait for it. */
        for (int c = 0; c < CHIMERA_VFS_WINDOW_CLASSES; c++) {
            uint32_t least = c == CHIMERA_VFS_WINDOW_RELEASE ? 2 : 1;

            slot->kept[c] = w / 8 > least ? w / 8 : least;
        }

        /* Nothing is kept for acquires by a module that is never sent one.  An
         * acquire of a token needs CHIMERA_VFS_CAP_CLAIM_AGGREGATE, one of a cache
         * record CHIMERA_VFS_CAP_CLAIM_RECORD and one of a share record
         * CHIMERA_VFS_CAP_CLAIM_SHARE, and
         * chimera_vfs_request_alloc_common() refuses it for a module without the
         * capability.  A range acquire counts as a release, and so does a
         * session notice.  A part kept for them would only be lost to the
         * others. */
        if (!(module->capabilities & (CHIMERA_VFS_CAP_CLAIM_AGGREGATE | CHIMERA_VFS_CAP_CLAIM_RECORD |
                                      CHIMERA_VFS_CAP_CLAIM_SHARE))) {
            slot->kept[CHIMERA_VFS_WINDOW_ACQUIRE] = 0;
        }
    }

    slot->close_thread = &thread->vfs->close_thread;
    slot->window       = w;

    return slot;
} /* chimera_vfs_close_slot_get */

/* Ring for a class once a fair amount of room is free for it, not for every
 * request that finishes.  A wake for closes costs a walk over the open cache, so
 * it waits for more, unless the other classes leave the closes only what is kept
 * for them. */
SYMBOL_EXPORT void
chimera_vfs_close_slot_done(
    struct chimera_vfs_close_slot *slot,
    enum chimera_vfs_window_class  klass)
{
    int ring = 0;

    slot->count[klass]--;

    for (int c = 0; c < CHIMERA_VFS_WINDOW_CLASSES; c++) {
        uint32_t want;

        if (!slot->waiting[c]) {
            continue;
        }

        want = c == CHIMERA_VFS_WINDOW_CLOSE && slot->count[c] > slot->kept[c] / 2 ?
            slot->window / 16 * 3 : slot->window / 16;

        if (chimera_vfs_close_slot_free(slot, c) < (int64_t) (want ? want : 1)) {
            continue;
        }

        slot->waiting[c] = 0;
        ring             = 1;

        if (c == CHIMERA_VFS_WINDOW_CLOSE) {
            slot->woken = 1;
        }
    }

    /* The doorbell is gone once the thread has given up its windows. */
    if (ring && slot->close_thread->vfs_thread->close_slots) {
        evpl_ring_doorbell(&slot->close_thread->doorbell);
    }
} /* chimera_vfs_close_slot_done */

/* The closes are not counted here but where their handles are taken.  Other
 * requests of this thread are steps in the purge of an unlinked file, and use
 * the place that the close of that file already has. */
SYMBOL_EXPORT void
chimera_vfs_close_slot_count(struct chimera_vfs_request *request)
{
    struct chimera_vfs_close_thread *close_thread = &request->thread->vfs->close_thread;
    enum chimera_vfs_window_class    klass;

    if (request->window_class) {
        return;
    }

    switch (request->opcode) {
        case CHIMERA_VFS_OP_CLAIM_ACQUIRE:
            /* A range is asked for from the ordered lane, one at a time, and
             * releases wait behind it. */
            klass = request->claim_acquire.klass == CHIMERA_VFS_CLAIM_KLASS_RANGE ||
                close_thread->gives_up ?
                CHIMERA_VFS_WINDOW_RELEASE : CHIMERA_VFS_WINDOW_ACQUIRE;
            /* It is about this request, not about one that its answer sends. */
            close_thread->gives_up = 0;
            break;
        case CHIMERA_VFS_OP_CLAIM_RELEASE:
        case CHIMERA_VFS_OP_CLAIM_SESSION_END:
        case CHIMERA_VFS_OP_CLAIM_RECLAIM_DONE:
            klass = CHIMERA_VFS_WINDOW_RELEASE;
            break;
        default:
            return;
    } /* switch */

    if (klass == CHIMERA_VFS_WINDOW_RELEASE) {
        close_thread->releases_sent++;
    }

    request->window_class = (uint8_t) (klass + 1);
    request->thread->close_slots[request->module->fh_magic].count[klass]++;
} /* chimera_vfs_close_slot_count */

/* Offered the handles the sweep would close, oldest first: takes one if the
 * module has room for another close.  If it has none the handle stays in the
 * cache and the sweep goes on to the handles behind it, so one module that is
 * full does not keep the others from being closed.  The request that frees
 * enough room rings the doorbell to run the sweep again.
 *
 * A sweep that rings for that reason (early_stop) is only after the modules
 * that were waiting or just woken, and ends once every one of them has refused
 * a handle again; the periodic sweep looks at everything.  That keeps a
 * completion from costing a walk over every shard of the cache when most of it
 * is not waiting for anything.  A module that is not one of them can fill up
 * during the pass without ending it.
 *
 * Everything here runs on the close thread, as do the close callbacks, so the
 * counters need no atomics. */
static int
chimera_vfs_close_admit(
    void                      *ctx,
    struct chimera_vfs_module *module)
{
    struct chimera_vfs_close_thread *close_thread = ctx;
    struct chimera_vfs_close_slot   *slot         = chimera_vfs_close_slot_get(close_thread->vfs_thread, module);

    /* Handles of unlinked files that wait were first. */
    if (!slot->unlinked_head && chimera_vfs_close_slot_room(slot, CHIMERA_VFS_WINDOW_CLOSE)) {
        slot->count[CHIMERA_VFS_WINDOW_CLOSE]++;
        return CHIMERA_VFS_CLOSE_ADMIT_TAKE;
    }

    /* No room: the request that frees enough will continue the sweep. */
    slot->waiting[CHIMERA_VFS_WINDOW_CLOSE] = 1;

    if (slot->want_pass == close_thread->pass_id &&
        slot->refused_pass != close_thread->pass_id) {
        slot->refused_pass = close_thread->pass_id;
        close_thread->pass_refused++;
    }

    if (close_thread->early_stop && close_thread->pass_want &&
        close_thread->pass_refused >= close_thread->pass_want) {
        return CHIMERA_VFS_CLOSE_ADMIT_STOP;
    }

    return CHIMERA_VFS_CLOSE_ADMIT_SKIP;
} /* chimera_vfs_close_admit */

static void
chimera_vfs_close_thread_callback(
    enum chimera_vfs_error status,
    void                  *private_data)
{
    struct chimera_vfs_close_slot   *slot         = private_data;
    struct chimera_vfs_close_thread *close_thread = slot->close_thread;

    close_thread->num_pending--;

    close_thread->closes_completed++;

    chimera_vfs_close_slot_done(slot, CHIMERA_VFS_WINDOW_CLOSE);
} /* chimera_vfs_close_thread_callback */

static uint64_t
chimera_vfs_close_thread_sweep(
    struct evpl                     *evpl,
    struct chimera_vfs_close_thread *close_thread,
    struct vfs_open_cache           *cache,
    uint64_t                         min_age)
{
    struct chimera_vfs_thread      *thread = close_thread->vfs_thread;
    uint64_t                        count  = 0;
    struct chimera_vfs_open_handle *handles, *handle;

    handles = chimera_vfs_open_cache_defer_close(cache, chimera_vfs_now_ticks(), min_age,
                                                 chimera_vfs_close_admit, close_thread,
                                                 &count);

    while (handles) {

        handle = handles;
        LL_DELETE(handles, handle);

        if (chimera_vfs_open_handle_needs_backend_close(handle)) {
            /* The close was counted when the cache admitted the handle; the
             * callback takes it out again. */
            close_thread->num_pending++;

            chimera_vfs_close(thread,
                              handle->vfs_module,
                              handle->fh,
                              handle->fh_len,
                              handle->vfs_private,
                              handle->fh_hash,
                              chimera_vfs_close_thread_callback,
                              &close_thread->slots[handle->vfs_module->fh_magic]);
        } else {
            /* Nothing to close: it is done already. */
            close_thread->closes_completed++;
        }

        /* defer_close removed the handle from the bucket but frees the struct
         * here (not via open_cache_free), so drop its anchored lease ref. */
        chimera_vfs_file_state_release(handle->file_state);

        free(handle);
    }

    return count;
} /* chimera_vfs_close_thread_sweep */

static uint64_t
chimera_vfs_close_sweep_min_age_ns(
    void);

static void
chimera_vfs_take_completions(
    struct chimera_vfs_thread *thread);

/* Sweep both open caches.  The one swept first alternates from pass to pass:
 * with a fixed order, a backlog of idle path handles would take every slot a
 * module frees before its idle file handles were looked at. */
static uint64_t
chimera_vfs_close_thread_sweep_caches(
    struct evpl                     *evpl,
    struct chimera_vfs_close_thread *close_thread,
    uint64_t                         min_age,
    int                              early_stop)
{
    struct vfs_open_cache *first  = close_thread->vfs->vfs_open_path_cache;
    struct vfs_open_cache *second = close_thread->vfs->vfs_open_file_cache;
    uint64_t               count;

    if (close_thread->sweep_flip) {
        first  = close_thread->vfs->vfs_open_file_cache;
        second = close_thread->vfs->vfs_open_path_cache;
    }
    close_thread->sweep_flip ^= 1;

    /* Say which modules this pass is after: those that are waiting and those
     * woken since the last pass. */
    close_thread->pass_id++;
    close_thread->pass_want    = 0;
    close_thread->pass_refused = 0;
    close_thread->early_stop   = early_stop;

    for (int i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        struct chimera_vfs_close_slot *slot = &close_thread->slots[i];

        if (slot->waiting[CHIMERA_VFS_WINDOW_CLOSE] || slot->woken) {
            slot->woken     = 0;
            slot->want_pass = close_thread->pass_id;
            close_thread->pass_want++;
        }
    }

    close_thread->taking++;
    count  = chimera_vfs_close_thread_sweep(evpl, close_thread, first, min_age);
    count += chimera_vfs_close_thread_sweep(evpl, close_thread, second, min_age);
    close_thread->taking--;

    return count;
} /* chimera_vfs_close_thread_sweep_caches */

/* Log every handle of a cache that is still referenced.  Shutdown cannot finish
 * until each is released, so a drain that stalls names its culprits instead of
 * hanging silently.  Idle handles (opencnt 0) are not logged: they are waiting
 * for the sweep to close them, which is not what a stall is waiting on. */
static void
chimera_vfs_close_thread_log_held(
    struct vfs_open_cache *cache,
    const char            *which)
{
    struct chimera_vfs_open_handle *handle;
    char                            fh[2 * CHIMERA_VFS_FH_SIZE + 1];

    for (unsigned int i = 0; i < cache->num_shards; i++) {
        struct vfs_open_cache_shard *shard = &cache->shards[i];

        evpl_mutex_lock(&shard->lock);
        for (handle = shard->handles; handle; handle = handle->bucket_next) {
            if (handle->opencnt == 0) {
                continue;
            }
            for (int b = 0; b < handle->fh_len; b++) {
                snprintf(fh + 2 * b, 3, "%02x", handle->fh[b]);
            }
            fh[2 * handle->fh_len] = '\0';
            chimera_vfs_error("shutdown: %s cache still holds %s handle %s "
                              "(opencnt %u, access_mode %u, flags %x)",
                              which, handle->vfs_module->name, fh, handle->opencnt,
                              handle->access_mode, handle->flags);
        }
        evpl_mutex_unlock(&shard->lock);
    }
} /* chimera_vfs_close_thread_log_held */

/* Whether a module that had no room for a close is waiting for the sweep. */
static int
chimera_vfs_close_thread_sweep_wanted(const struct chimera_vfs_close_thread *close_thread)
{
    for (int i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        if (close_thread->slots[i].woken) {
            return 1;
        }
    }

    return 0;
} /* chimera_vfs_close_thread_sweep_wanted */

/* The drain is over.  Other threads can still have released claims and posted
 * service work since the last pass: detach first, so that those posts stop, then
 * send what has landed.  Nothing continues this, so releases do not wait for
 * room, and what waits to acquire something is dropped. */
static void
chimera_vfs_close_thread_last_service(struct chimera_vfs_close_thread *close_thread)
{
    struct chimera_vfs_state *state = close_thread->vfs->vfs_state;
    uint64_t                  sent  = close_thread->releases_sent;

    if (state) {
        chimera_vfs_claim_backend_detach(state);
    }

    close_thread->last_service = 1;

    if (state) {
        chimera_vfs_claim_backend_service(state);
        chimera_vfs_claim_backend_drop_deferred(state);
    }

    /* What this has sent gets the time that any request gets.  When there is
     * nothing new, a drain that has given up does not wait once more. */
    if (close_thread->releases_sent != sent) {
        close_thread->shutdown_started = chimera_vfs_now_ticks();
    }
} /* chimera_vfs_close_thread_last_service */

/* Wait for the last answers, then go quiet and tell chimera_vfs_destroy. */
static void
chimera_vfs_close_thread_finish(struct chimera_vfs_close_thread *close_thread)
{
    uint64_t inflight = close_thread->vfs_thread->num_active_requests;

    /* A module re-entered the event loop from the last service. */
    if (chimera_vfs_claim_backend_busy(close_thread->vfs->vfs_state)) {
        return;
    }

    if (close_thread->claims_done != close_thread->shutdown_claims_done) {
        close_thread->shutdown_started     = chimera_vfs_now_ticks();
        close_thread->shutdown_claims_done = close_thread->claims_done;
    }

    if (inflight &&
        chimera_vfs_ticks_to_ns(chimera_vfs_now_ticks() -
                                close_thread->shutdown_started) <= 5000000000ULL) {
        evpl_ring_doorbell(&close_thread->doorbell);
        return;
    }

    if (inflight && !close_thread->shutdown_stall_logged) {
        close_thread->shutdown_stall_logged = 1;
        chimera_vfs_error("shutdown: going on with %" PRIu64 " request(s) unanswered for 5s", inflight);
    }

    close_thread->quiet = 1;

    /* Signal under the lock so the wakeup can't be lost against its cond_wait. */
    evpl_mutex_lock(&close_thread->lock);
    close_thread->signaled = 1;
    evpl_cond_signal(&close_thread->cond);
    evpl_mutex_unlock(&close_thread->lock);
} /* chimera_vfs_close_thread_finish */

static void
chimera_vfs_close_thread_wake_shutdown(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
    struct chimera_vfs_close_thread *close_thread = container_of(doorbell, struct chimera_vfs_close_thread, doorbell);
    int                              shutdown     = close_thread->shutdown;
    uint64_t                         min_age, count = 0, completed, inflight;
    uint32_t                         full_pass;
    int                              claims = 0, stalled = 0, swept;

    if (close_thread->quiet) {
        return;
    }

    if (close_thread->last_service) {
        chimera_vfs_close_thread_finish(close_thread);
        return;
    }

    min_age = shutdown ? 0 : chimera_vfs_close_sweep_min_age_ns();

    /* A reference whose holder never gave it back would keep its handle, and so
     * the drain below, from ever finishing.  Nobody is left to recall at this
     * point: forget the recallable references and let the handles close. */
    if (shutdown) {
        chimera_vfs_unlinked_abandon_recallable(close_thread);
    }

    /* Handles of unlinked files that waited for room go before the sweep, which
     * would take it. */
    chimera_vfs_unlinked_run_waiting(close_thread);

    /* Sweep OUTSIDE close_thread->lock.  A module's close can re-enter this
     * thread's event loop, which re-fires this doorbell (and the periodic
     * timer) on this same thread; holding the lock across the sweep would
     * self-deadlock when the re-entrant callback tries to re-acquire it.  The
     * lock guards only the shutdown cond handshake with chimera_vfs_destroy,
     * and the sweep state it touches (num_pending, the open caches) is owned by
     * this thread / the per-shard cache locks, so it needs no protection here.
     * The sweep holds no cache lock while it issues closes.
     *
     * A pass woken by a freed slot stops early.  One that was asked for a
     * particular handle (see chimera_vfs_open_cache_expedite_close) must not.  A
     * doorbell rung only for claim work or for the unlinked-file inbox needs no
     * pass at all. */
    full_pass = chimera_atomic_exchange_n(&close_thread->vfs->vfs_open_file_cache->unlinked.full_pass,
                                          0, CHIMERA_MEMORY_SEQ_CST);

    /* At shutdown, once a pass has found the caches empty, there is no need to
     * walk them again while only claim releases are left.  The last word before
     * the drain ends is a pass all the same. */
    swept = !(shutdown && close_thread->shutdown_caches_empty) || full_pass;

    if (swept && (shutdown || full_pass || chimera_vfs_close_thread_sweep_wanted(close_thread))) {
        count = chimera_vfs_close_thread_sweep_caches(evpl, close_thread, min_age,
                                                      !shutdown && !full_pass);
    }

    /* Handles of unlinked files that left the cache since the last pass.  A
     * non-zero count keeps the shutdown drain going, like a handle that is
     * still in the cache. */
    count += chimera_vfs_unlinked_drain(close_thread);

    /* Backend-lease service work rides this doorbell too.  The sweep has left it
     * its share of the modules' windows.  At shutdown the failed share record
     * releases get their last attempt now. */
    if (close_thread->vfs->vfs_state) {
        if (shutdown) {
            chimera_vfs_claim_backend_share_drain(close_thread->vfs->vfs_state);
        }
        claims = chimera_vfs_claim_backend_service(close_thread->vfs->vfs_state) ||
            chimera_vfs_claim_backend_share_releases(close_thread->vfs->vfs_state) != 0;
    }

    if (!shutdown) {
        return;
    }

    /* The drain is stalled when it has made no progress for 5 s, not when it
     * has simply taken that long: a backlog behind a small window can take
     * longer than that and still be moving.  Progress is a close that
     * finished, a handle that left the cache, a release that was sent or a
     * claim request that was answered. */
    completed = close_thread->closes_completed;
    inflight  = close_thread->vfs_thread->num_active_requests;

    if (close_thread->shutdown_started == 0 ||
        completed != close_thread->shutdown_completed ||
        close_thread->releases_sent != close_thread->shutdown_sent ||
        close_thread->claims_done != close_thread->shutdown_claims_done ||
        count < close_thread->shutdown_count) {
        close_thread->shutdown_started     = chimera_vfs_now_ticks();
        close_thread->shutdown_completed   = completed;
        close_thread->shutdown_sent        = close_thread->releases_sent;
        close_thread->shutdown_claims_done = close_thread->claims_done;
        close_thread->shutdown_count       = count;
    } else if (chimera_vfs_ticks_to_ns(chimera_vfs_now_ticks() -
                                       close_thread->shutdown_started) > 5000000000ULL) {
        stalled = 1;
    }

    if (stalled && !close_thread->shutdown_stall_logged &&
        (count || close_thread->num_pending || claims || inflight)) {
        close_thread->shutdown_stall_logged = 1;
        chimera_vfs_error("shutdown: close drain made no progress for 5s with %" PRIu64
                          " handles in the open caches, %d closes in flight, %" PRIu64
                          " requests unanswered and %" PRIu64
                          " claim releases waiting for room",
                          count, close_thread->num_pending, inflight,
                          chimera_vfs_claim_backend_waiting(close_thread->vfs->vfs_state));
        chimera_vfs_close_thread_log_held(close_thread->vfs->vfs_open_path_cache, "path");
        chimera_vfs_close_thread_log_held(close_thread->vfs->vfs_open_file_cache, "file");
    }

    /* Claim releases that wait for room keep the drain going as well: they were
     * queued in time and must still reach the backend.  So do requests that are
     * not answered, since an answer can make another release.  But a backend that
     * has stopped answering does not hold the shutdown up. */
    close_thread->shutdown_caches_empty = count == 0 && close_thread->num_pending == 0;

    if (close_thread->shutdown_caches_empty && ((!claims && !inflight) || stalled)) {
        if (!swept) {
            close_thread->shutdown_caches_empty = 0;
            evpl_ring_doorbell(doorbell);
            return;
        }

        /* Not from inside a pass, which still holds work to send: the one outside
         * goes on with it and comes back here. */
        if (!close_thread->taking &&
            !chimera_vfs_claim_backend_busy(close_thread->vfs->vfs_state)) {
            chimera_vfs_close_thread_last_service(close_thread);
            chimera_vfs_close_thread_finish(close_thread);
            return;
        }
    }

    /* Closes still in flight -- keep sweeping until they complete. */
    evpl_ring_doorbell(doorbell);

} /* chimera_vfs_close_thread_wake_shutdown */

/* Idle age a cached-but-unreferenced open handle must reach before the sweep
 * closes it.  Default 100 ms; overridable via CHIMERA_CLOSE_SWEEP_MIN_AGE_MS
 * so tests can drive the removed-but-held reclaim deterministically (0 =
 * reclaim on the very next sweep). */
static uint64_t
chimera_vfs_close_sweep_min_age_ns(void)
{
    static uint64_t cached_ns = UINT64_MAX;

    if (cached_ns != UINT64_MAX) {
        return cached_ns;
    }

    const char     *env = getenv("CHIMERA_CLOSE_SWEEP_MIN_AGE_MS");
    if (env && *env) {
        char              *endp = NULL;
        unsigned long long ms   = strtoull(env, &endp, 10);
        if (endp && endp != env && *endp == '\0' && ms <= 60000) {
            cached_ns = (uint64_t) ms * 1000000ULL;
            return cached_ns;
        }
    }

    cached_ns = 100000000UL;
    return cached_ns;
} /* chimera_vfs_close_sweep_min_age_ns */

static void
chimera_vfs_close_thread_wake_timer(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct chimera_vfs_close_thread *close_thread = container_of(timer, struct chimera_vfs_close_thread, timer);
    uint64_t                         min_age;

    /* Nothing is started any more once the drain is over. */
    if (close_thread->last_service) {
        return;
    }

    min_age = chimera_vfs_close_sweep_min_age_ns();

    /* No lock: the periodic sweep touches only this thread's state (num_pending)
     * and the open caches (guarded by their own per-shard locks).  Holding
     * close_thread->lock here would self-deadlock if a close re-enters the event
     * loop and re-fires this timer (see chimera_vfs_close_thread_wake_shutdown). */
    chimera_vfs_unlinked_run_waiting(close_thread);
    chimera_vfs_close_thread_sweep_caches(evpl, close_thread, min_age, 0);
    chimera_vfs_unlinked_drain(close_thread);

    /* Drop implicit I/O leases that have gone idle, bounding resident
     * per-file state for write-once / read-once workloads; drain any
     * posted backend-lease service work on the same cadence. */
    if (close_thread->vfs->vfs_state) {
        chimera_vfs_claim_backend_service(close_thread->vfs->vfs_state);
        chimera_vfs_state_reap_idle(close_thread->vfs->vfs_state,
                                    close_thread->vfs->vfs_state->implicit_idle_ms);
    }

    /* Complete any sync-gated namespace op whose watcher ack is overdue. */
    chimera_vfs_notify_gate_sweep(close_thread->vfs->vfs_notify);

} /* chimera_vfs_close_thread_wake */

static uint64_t
chimera_vfs_close_sweep_interval_us(void)
{
    static uint64_t cached_us = 0;

    if (cached_us) {
        return cached_us;
    }

    const char     *env = getenv("CHIMERA_CLOSE_SWEEP_INTERVAL_MS");
    if (env && *env) {
        char              *endp = NULL;
        unsigned long long ms   = strtoull(env, &endp, 10);
        if (endp && endp != env && *endp == '\0' && ms >= 10 && ms <= 60000) {
            cached_us = (uint64_t) ms * 1000ULL;
            return cached_us;
        }
        /* Malformed / out-of-range value: fall through to default rather
         * than crash the daemon at boot on a typo. */
    }

    cached_us = CHIMERA_CLOSE_SWEEP_INTERVAL_US_DEFAULT;
    return cached_us;
} /* chimera_vfs_close_sweep_interval_us */

static void *
chimera_vfs_close_thread_init(
    struct evpl *evpl,
    void        *private_data)
{
    struct chimera_vfs_close_thread *close_thread = private_data;

    close_thread->evpl       = evpl;
    close_thread->vfs_thread = chimera_vfs_thread_init(evpl, close_thread->vfs);

    /* From here on this thread's requests are held to their modules' windows. */
    close_thread->vfs_thread->close_slots = close_thread->slots;

    /* The close thread doubles as the claim core's backend-lease service
     * thread: aggregate CAP_LEASE dispatches and recall drains run here. */
    if (close_thread->vfs->vfs_state) {
        chimera_vfs_claim_backend_attach(close_thread->vfs->vfs_state,
                                         close_thread->vfs,
                                         close_thread->vfs_thread,
                                         &close_thread->doorbell);
    }

    evpl_add_doorbell(evpl, &close_thread->doorbell,
                      chimera_vfs_close_thread_wake_shutdown);

    evpl_add_timer(evpl, &close_thread->timer,
                   chimera_vfs_close_thread_wake_timer,
                   chimera_vfs_close_sweep_interval_us());

    return private_data;
} /* chimera_vfs_close_thread_init */

static void
chimera_vfs_close_thread_shutdown(
    struct evpl *evpl,
    void        *private_data)
{
    struct chimera_vfs_close_thread *close_thread = private_data;

    /* The thread is quiet, and the delegation threads are gone.  Requests that
     * their modules only completed when they went have been handed back here:
     * finish them, now that whatever they send runs on this thread. */
    chimera_vfs_take_completions(close_thread->vfs_thread);

    if (close_thread->vfs->vfs_state) {
        chimera_vfs_claim_backend_drop_deferred(close_thread->vfs->vfs_state);
    }

    /* A request that finishes from here on has no doorbell to ring. */
    close_thread->vfs_thread->close_slots = NULL;

    evpl_remove_doorbell(evpl, &close_thread->doorbell);
    evpl_remove_timer(evpl, &close_thread->timer);

    chimera_vfs_thread_destroy(close_thread->vfs_thread);
} /* chimera_vfs_close_thread_shutdown */

static void
chimera_vfs_synthesize_machine_name(struct chimera_vfs *vfs)
{
    char  hostname[64];
    char  machine_id[64];

#ifdef _WIN32
    DWORD hostname_size = sizeof(hostname);
    if (!GetComputerNameA(hostname, &hostname_size)) {
        snprintf(hostname, sizeof(hostname), "unknown");
    }
    chimera_vfs_abort_if(chimera_windows_machine_identity(machine_id, sizeof(machine_id)),
                         "Could not determine the Windows machine identity");
    snprintf(vfs->machine_id, sizeof(vfs->machine_id), "%s", machine_id);
    vfs->machine_id_len = (int) strlen(vfs->machine_id);
#else  /* ifdef _WIN32 */
    int   len;
    FILE *fp;

    /* Get hostname */
    if (gethostname(hostname, sizeof(hostname)) != 0) {
        snprintf(hostname, sizeof(hostname), "unknown");
    }
    hostname[sizeof(hostname) - 1] = '\0';

    /* Get unique machine identifier from /etc/machine-id */
    machine_id[0] = '\0';
    fp            = fopen("/etc/machine-id", "r");

    if (fp) {
        if (fgets(machine_id, sizeof(machine_id), fp)) {
            /* Remove trailing newline if present */
            len = strlen(machine_id);

            if (len > 0 && machine_id[len - 1] == '\n') {
                machine_id[len - 1] = '\0';
            }

        }
        fclose(fp);
    }

    /* If machine-id not available, try /sys/class/dmi/id/product_uuid */
    if (machine_id[0] == '\0') {
        fp = fopen("/sys/class/dmi/id/product_uuid", "r");

        if (fp) {
            if (fgets(machine_id, sizeof(machine_id), fp)) {
                len = strlen(machine_id);

                if (len > 0 && machine_id[len - 1] == '\n') {
                    machine_id[len - 1] = '\0';
                }
            }
            fclose(fp);
        }
    }

    /* Fall back to gethostid if no machine-id found */
    if (machine_id[0] == '\0') {
        snprintf(machine_id, sizeof(machine_id), "%08lx", gethostid());
    }

    /* Keep the full identifier for the NFS server identity (it must not change
     * with the chimera version, unlike machine_name), then shorten the copy
     * that goes into the machine name for brevity. */
    snprintf(vfs->machine_id, sizeof(vfs->machine_id), "%s", machine_id);
    vfs->machine_id_len = (int) strlen(vfs->machine_id);

    if (strlen(machine_id) > 16) {
        machine_id[16] = '\0';
    }

#endif /* ifdef _WIN32 */

    /* Synthesize machine name: hostname chimera version machine-id */
    vfs->machine_name_len = snprintf(vfs->machine_name,
                                     sizeof(vfs->machine_name),
                                     "%s chimera %s %s",
                                     hostname,
                                     CHIMERA_VERSION,
                                     machine_id);

    /* Ensure we don't exceed buffer - snprintf returns what would have been
     * written, so clamp to actual buffer size */
    if (vfs->machine_name_len >= (int) sizeof(vfs->machine_name)) {
        vfs->machine_name_len = sizeof(vfs->machine_name) - 1;
    }

    chimera_vfs_info("Machine name: %.*s", vfs->machine_name_len, vfs->machine_name);
} /* chimera_vfs_synthesize_machine_name */

static struct chimera_vfs_delegation_thread *
chimera_vfs_spawn_delegation_pool(
    struct chimera_vfs              *vfs,
    int                              count,
    enum chimera_vfs_delegation_mode mode)
{
    struct chimera_vfs_delegation_thread *pool;

    if (count <= 0) {
        return NULL;
    }

    pool = calloc(count, sizeof(struct chimera_vfs_delegation_thread));

    for (int i = 0; i < count; i++) {
        pool[i].vfs  = vfs;
        pool[i].mode = mode;
        evpl_mutex_init(&pool[i].lock, NULL);

        pool[i].evpl_thread = evpl_thread_create(
            chimera_thread_config("chm_%s_%d",
                                  mode == CHIMERA_VFS_DELEGATION_SYNC ? "sync" : "async", i),
            chimera_vfs_delegation_thread_init,
            chimera_vfs_delegation_thread_shutdown,
            &pool[i]);
    }

    return pool;
} /* chimera_vfs_spawn_delegation_pool */

#ifdef CHIMERA_HAVE_URCU

/*
 * Bring up the liburcu call_rcu reclaim workers.
 *
 * This whole block is liburcu-specific: it tunes liburcu's own reclaim thread
 * pool, which has no counterpart in the rwlock fallback (there a displaced
 * cache entry is recycled by the thread that displaced it, and the handful of
 * bare retires share one reclaim thread).  chimera_rcu.h is the shim; this is
 * the one place that has to know which side of it we are on.
 *
 * nworkers <= 0 (or >= the CPU count) requests one worker per CPU via liburcu's
 * create_all_cpu_call_rcu_data() -- maximum reclaim parallelism, but hundreds of
 * threads on a many-core host.  A smaller positive nworkers creates exactly that
 * many workers and round-robins every CPU onto them, capping thread/memory
 * overhead (and teardown cost) for short-lived or lightly-loaded instances.
 * Best-effort throughout: any failure leaves liburcu's single default worker in
 * place, which is correct, just slower to reclaim.
 */

/* liburcu starts its reclaim workers itself, so they are named from here.
 * Only Linux can name a thread other than the calling one. */
static void
chimera_vfs_name_call_rcu_worker(
    struct call_rcu_data *crdp,
    long                  index)
{
#ifdef __linux__
    char name[32];
    int  rc;

    if (!crdp) {
        return;
    }

    /* Linux takes at most 15 bytes.  Any real CPU index fits after the
     * prefix; the cut keeps the bound the compiler cannot see. */
    snprintf(name, sizeof(name), "chm_rcu_%ld", index);
    name[15] = '\0';

    rc = pthread_setname_np(get_call_rcu_thread(crdp), name);

    if (rc) {
        chimera_vfs_debug("failed to name RCU reclaim worker '%s': %s",
                          name, strerror(rc));
    }
#else /* ifdef __linux__ */
    (void) crdp;
    (void) index;
#endif /* ifdef __linux__ */
} /* chimera_vfs_name_call_rcu_worker */

static void
chimera_vfs_create_call_rcu_workers(int nworkers)
{
    long                   ncpu = sysconf(_SC_NPROCESSORS_CONF);
    struct call_rcu_data **workers;

    if (nworkers <= 0 || (ncpu > 0 && nworkers >= ncpu)) {
        if (create_all_cpu_call_rcu_data(0) != 0) {
            chimera_vfs_error("Failed to create per-CPU call_rcu workers; "
                              "falling back to the default RCU reclaim thread");
            return;
        }
        for (long cpu = 0; cpu < ncpu; cpu++) {
            chimera_vfs_name_call_rcu_worker(get_cpu_call_rcu_data(cpu), cpu);
        }
        return;
    }

    if (ncpu <= 0) {
        /* Unknown CPU count -- nothing to map workers onto; keep the default. */
        return;
    }

    workers = calloc(nworkers, sizeof(*workers));
    if (!workers) {
        return;
    }

    for (int i = 0; i < nworkers; i++) {
        workers[i] = create_call_rcu_data(0, -1);
        if (!workers[i]) {
            chimera_vfs_error("Failed to create call_rcu worker %d/%d; "
                              "falling back to the default RCU reclaim thread", i, nworkers);
            /* Tear down the ones we did create and bail to the default worker. */
            for (int j = 0; j < i; j++) {
                call_rcu_data_free(workers[j]);
            }
            free(workers);
            return;
        }
        chimera_vfs_name_call_rcu_worker(workers[i], i);
    }

    for (long cpu = 0; cpu < ncpu; cpu++) {
        set_cpu_call_rcu_data(cpu, workers[cpu % nworkers]);
    }

    free(workers);
} /* chimera_vfs_create_call_rcu_workers */




#else /* !CHIMERA_HAVE_URCU */

/* No worker pool to size: see chimera_rcu.h. */
static void
chimera_vfs_create_call_rcu_workers(int nworkers)
{
    (void) nworkers;
} /* chimera_vfs_create_call_rcu_workers */

#endif /* CHIMERA_HAVE_URCU */

#ifdef _WIN32

/* Directory the VFS backend modules are loaded from when a module config
 * names no explicit module_path: $CHIMERA_VFS_MODULE_DIR when set, otherwise
 * the directory chimera_vfs.dll itself was loaded from, which is where the
 * build and the install put the modules (see the Unix counterpart below). */
static void
chimera_vfs_module_dir(
    char  *dir,
    size_t dirlen)
{
    const char *env = getenv("CHIMERA_VFS_MODULE_DIR");
    HMODULE     self;
    DWORD       len;
    char       *sep, *alt;

    if (env && env[0] != '\0') {
        snprintf(dir, dirlen, "%s", env);
        return;
    }

    if (GetModuleHandleExA(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
                           GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                           (LPCSTR) (uintptr_t) chimera_vfs_module_dir, &self)) {
        len = GetModuleFileNameA(self, dir, (DWORD) dirlen);
        if (len > 0 && len < dirlen) {
            sep = strrchr(dir, '\\');
            alt = strrchr(dir, '/');
            if (alt && (!sep || alt > sep)) {
                sep = alt;
            }
            if (sep) {
                *sep = '\0';
                return;
            }
        }
    }

    snprintf(dir, dirlen, "%s", CHIMERA_VFS_MODULE_INSTALL_DIR);
} /* chimera_vfs_module_dir */

/* Resolve the module named module_name to its vfs_<name> descriptor, loading
 * its DLL from module_path, or from the module directory when module_path is
 * empty.  A module the executable itself exports (one a test binary embeds)
 * is used as is, as dlsym(RTLD_DEFAULT) finds it on Unix; loading a DLL a
 * second time returns the copy already loaded. */
static struct chimera_vfs_module *
chimera_vfs_load_module(
    const char *module_name,
    const char *module_path)
{
    struct chimera_vfs_module *module;
    char                       modsym[80];
    char                       dir[MAX_PATH];
    char                       path[MAX_PATH + 128];
    wchar_t                    wpath[MAX_PATH + 128];
    wchar_t                    wfull[MAX_PATH + 128];
    char                       err[256];
    HMODULE                    handle;
    DWORD                      rc;

    snprintf(modsym, sizeof(modsym), "vfs_%s", module_name);

    module = (struct chimera_vfs_module *) (uintptr_t)
        GetProcAddress(GetModuleHandleW(NULL), modsym);

    if (module) {
        return module;
    }

    if (module_path && module_path[0] != '\0') {
        snprintf(path, sizeof(path), "%s", module_path);
    } else {
        chimera_vfs_module_dir(dir, sizeof(dir));
        snprintf(path, sizeof(path), "%s\\%s%s%s", dir,
                 CHIMERA_VFS_MODULE_PREFIX, module_name, CHIMERA_VFS_MODULE_SUFFIX);
    }

    /* The search flags below take an absolute path, and resolve the module's
     * own dependencies (rocksdb.dll for cairn, say) from its directory. */
    chimera_vfs_abort_if(!MultiByteToWideChar(CP_UTF8, 0, path, -1, wpath,
                                              (int) (sizeof(wpath) / sizeof(wpath[0]))),
                         "VFS module path %s is not valid UTF-8 or is too long", path);
    rc = GetFullPathNameW(wpath, (DWORD) (sizeof(wfull) / sizeof(wfull[0])), wfull, NULL);
    chimera_vfs_abort_if(rc == 0 || rc >= sizeof(wfull) / sizeof(wfull[0]),
                         "Cannot resolve VFS module path %s", path);

    handle = LoadLibraryExW(wfull, NULL,
                            LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR | LOAD_LIBRARY_SEARCH_DEFAULT_DIRS);

    if (!handle) {
        rc = GetLastError();
        if (!FormatMessageA(FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
                            NULL, rc, 0, err, sizeof(err), NULL)) {
            snprintf(err, sizeof(err), "error %lu", (unsigned long) rc);
        }
        chimera_vfs_abort("Failed to load VFS module %s from %s: %s",
                          module_name, path, err);
    }

    module = (struct chimera_vfs_module *) (uintptr_t) GetProcAddress(handle, modsym);

    chimera_vfs_abort_if(!module, "VFS module %s has no symbol %s in %s",
                         module_name, modsym, path);

    chimera_vfs_info("VFS module %s loaded from %s", module_name, path);

    return module;
} /* chimera_vfs_load_module */

#else  /* ifdef _WIN32 */

/* Directory the VFS backend modules are loaded from when a module config
 * names no explicit module_path: $CHIMERA_VFS_MODULE_DIR when set, otherwise
 * the directory libchimera_vfs itself was loaded from.  The build places the
 * in-tree modules beside libchimera_vfs and installs them beside it too, so
 * the same rule finds them in a build tree and in an installed tree. */
static void
chimera_vfs_module_dir(
    char  *dir,
    size_t dirlen)
{
    const char *env = getenv("CHIMERA_VFS_MODULE_DIR");
    Dl_info     info;
    char       *slash;

    if (env && env[0] != '\0') {
        snprintf(dir, dirlen, "%s", env);
        return;
    }

    /* A file-local function has no canonical PLT address in the executable,
     * so dladdr reports this library rather than whatever links it. */
    if (dladdr((void *) chimera_vfs_module_dir, &info) && info.dli_fname) {
        snprintf(dir, dirlen, "%s", info.dli_fname);
        slash = strrchr(dir, '/');
        if (slash) {
            *slash = '\0';
            return;
        }
    }

    snprintf(dir, dirlen, "%s", CHIMERA_VFS_MODULE_INSTALL_DIR);
} /* chimera_vfs_module_dir */

/* Resolve the module named module_name to its vfs_<name> descriptor, loading
 * its shared object from module_path, or from the module directory when
 * module_path is empty.  A module whose symbol is already present in the
 * process (one a test binary embeds, or one an earlier config entry loaded)
 * is used as is. */
static struct chimera_vfs_module *
chimera_vfs_load_module(
    const char *module_name,
    const char *module_path)
{
    struct chimera_vfs_module *module;
    char                       modsym[80];
    char                       dir[PATH_MAX];
    char                       path[PATH_MAX + 128];
    void                      *handle;

    snprintf(modsym, sizeof(modsym), "vfs_%s", module_name);

    module = dlsym(RTLD_DEFAULT, modsym);

    if (module) {
        return module;
    }

    if (module_path && module_path[0] != '\0') {
        snprintf(path, sizeof(path), "%s", module_path);
    } else {
        chimera_vfs_module_dir(dir, sizeof(dir));
        snprintf(path, sizeof(path), "%s/%s%s%s", dir,
                 CHIMERA_VFS_MODULE_PREFIX, module_name, CHIMERA_VFS_MODULE_SUFFIX);
    }

    handle = dlopen(path, RTLD_NOW | RTLD_GLOBAL);

    chimera_vfs_abort_if(!handle, "Failed to load VFS module %s from %s: %s",
                         module_name, path, dlerror());

    module = dlsym(handle, modsym);

    chimera_vfs_abort_if(!module, "VFS module %s has no symbol %s in %s",
                         module_name, modsym, path);

    chimera_vfs_info("VFS module %s loaded from %s", module_name, path);

    return module;
} /* chimera_vfs_load_module */

#endif /* ifdef _WIN32 */

SYMBOL_EXPORT struct chimera_vfs *
chimera_vfs_init(
    int                                  num_sync_delegation_threads,
    int                                  num_async_delegation_threads,
    const struct chimera_vfs_module_cfg *module_cfgs,
    int                                  num_modules,
    const char                          *kv_module_name,
    int                                  cache_ttl,
    int                                  attr_cache_enabled,
    int                                  name_cache_enabled,
    int                                  num_rcu_reclaim_threads,
    struct prometheus_metrics           *metrics)
{
    struct chimera_vfs        *vfs;
    struct chimera_vfs_module *module;
    const char                *effective_kv_module;

    /* Bring up the process-wide TSC clock before any cache/timestamp use. */
    chimera_vfs_clock_init();

    /* Scale RCU reclaim so the fungible-cache retire callbacks (attr/name/rpl)
     * keep up with per-request churn; without dedicated workers liburcu uses a
     * single default worker for the whole process.  num_rcu_reclaim_threads <= 0
     * means one worker per CPU (the default); a positive value caps the worker
     * count, which bounds thread/memory overhead and process-teardown cost on
     * many-core hosts (e.g. short-lived CI test daemons).  Best-effort -- on
     * failure call_rcu falls back to the default worker. */
    chimera_vfs_create_call_rcu_workers(num_rcu_reclaim_threads);

    vfs = calloc(1, sizeof(*vfs));

    /* Sane default for a VFS brought up without a server or client config
     * behind it (in-process module tests); chimera_vfs_set_umount_timeout
     * overrides it from common.umount_timeout_ms. */
    vfs->umount_timeout_us = (uint64_t) CHIMERA_COMMON_UMOUNT_TIMEOUT_MS_DEFAULT * 1000;

    /* Synthesize machine name for identification */
    chimera_vfs_synthesize_machine_name(vfs);

    vfs->mount_table = chimera_vfs_mount_table_create(4);

    if (metrics) {
        vfs->metrics.metrics    = metrics;
        vfs->metrics.op_latency = prometheus_metrics_create_histogram_time(metrics,
                                                                           "chimera_vfs_op_latency_nanoseconds",
                                                                           "The latency of VFS operations in nanoseconds",
                                                                           34);

        vfs->metrics.op_latency_series = calloc(CHIMERA_VFS_OP_NUM, sizeof(struct prometheus_histogram_series *));

        /* Opcode numbers with no operation behind them (0, and the retired
         * LOCK) have no name and get no series.  Giving them one would
         * export duplicate name="Unknown" series, which Prometheus ingest
         * drops. */
        for (int i = 0; i < CHIMERA_VFS_OP_NUM; i++) {
            if (!chimera_vfs_op_is_named(i)) {
                continue;
            }

            vfs->metrics.op_latency_series[i] = prometheus_histogram_create_series(vfs->metrics.op_latency,
                                                                                   (const char *[]) { "name" },
                                                                                   (const char *[]) {
                chimera_vfs_op_name(i)
            },
                                                                                   1);
        }

        chimera_vfs_claim_metrics_requests_create(&vfs->metrics);
    }

    vfs->vfs_open_path_cache = chimera_vfs_open_cache_init(CHIMERA_VFS_OPEN_ID_PATH, 10, 128 * 1024, metrics,
                                                           "path_handles");
    vfs->vfs_open_file_cache = chimera_vfs_open_cache_init(CHIMERA_VFS_OPEN_ID_FILE, 10, 128 * 1024, metrics,
                                                           "file_handles");

    /* The name (lookup) cache is optional (common.name_cache).  When off we
     * leave it NULL; its helpers (lookup/insert/remove/destroy) are all no-ops
     * on a NULL cache, so nothing is cached, consulted, or freed. */
    vfs->vfs_name_cache = name_cache_enabled ?
        chimera_vfs_name_cache_create(8, 4, 2, cache_ttl, metrics) : NULL;
    /* The attr cache is optional (common.attr_cache).  When off we leave it
     * NULL; the cache helpers (lookup/insert/refresh/destroy) are all no-ops on
     * a NULL cache, so nothing is cached, consulted, or freed. */
    vfs->vfs_attr_cache = attr_cache_enabled ?
        chimera_vfs_attr_cache_create(8, 4, 2, cache_ttl, metrics) : NULL;

    vfs->vfs_user_cache = chimera_vfs_user_cache_create(8192, 600);
    vfs->identity       = chimera_vfs_identity_create(vfs, 4);

    vfs->vfs_notify               = chimera_vfs_notify_init(vfs);
    vfs->vfs_state                = chimera_vfs_state_init();
    vfs->vfs_state->claim_metrics = chimera_vfs_claim_metrics_create(metrics);
    vfs->pnfs                     = chimera_vfs_pnfs_create();

    /* Until a mount is placed at "/", the built-in rootfs is the namespace
     * root (see vfs_rootfs.h). */
    chimera_vfs_register(vfs, &chimera_vfs_rootfs_module, NULL);
    chimera_vfs_rootfs_mount(vfs);

    for (int i = 0; i < num_modules; i++) {
        /* The namespace root used to be a module named "root" that configs
         * listed; it is now part of the VFS core. */
        if (!strcmp(module_cfgs[i].module_name, "root")) {
            continue;
        }

        chimera_vfs_info("Initializing VFS module %s...", module_cfgs[i].module_name);

        module = chimera_vfs_load_module(module_cfgs[i].module_name,
                                         module_cfgs[i].module_path);

        // Register the module with the VFS, passing its config path
        chimera_vfs_register(vfs, module, module_cfgs[i].config_data);
    }

    /* Set up the default KV module - a KV-only backend (memkv or sqlite) that
     * backs the global KV API and stores handle-state/KV records on behalf of
     * filesystem backends that cannot persist them natively.  Defaults to the
     * in-memory memkv when not specified. */
    effective_kv_module = (kv_module_name && kv_module_name[0] != '\0') ? kv_module_name : "memkv";

    /* Find the KV module among those already registered. */
    vfs->kv_module = NULL;
    for (int i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        if (vfs->modules[i] && strcmp(vfs->modules[i]->name, effective_kv_module) == 0) {
            vfs->kv_module = vfs->modules[i];
            break;
        }
    }

    /* The default KV is a VFS-core facility, not a share backend, so callers
     * need not list it among module_cfgs.  If it wasn't explicitly registered,
     * load it from the module directory like any other backend. */
    if (!vfs->kv_module) {
        module = chimera_vfs_load_module(effective_kv_module, NULL);
        chimera_vfs_register(vfs, module, NULL);
        vfs->kv_module = vfs->modules[module->fh_magic];
    }

    chimera_vfs_abort_if(!vfs->kv_module,
                         "KV module '%s' not found", effective_kv_module);

    chimera_vfs_abort_if(!(vfs->kv_module->capabilities & CHIMERA_VFS_CAP_KV),
                         "KV module '%s' does not support KV operations (missing CHIMERA_VFS_CAP_KV)",
                         effective_kv_module);

    chimera_vfs_info("Using '%s' as KV backend", effective_kv_module);

    vfs->num_sync_delegation_threads = num_sync_delegation_threads;
    vfs->sync_delegation_threads     = chimera_vfs_spawn_delegation_pool(
        vfs, num_sync_delegation_threads, CHIMERA_VFS_DELEGATION_SYNC);

    vfs->num_async_delegation_threads = num_async_delegation_threads;
    vfs->async_delegation_threads     = chimera_vfs_spawn_delegation_pool(
        vfs, num_async_delegation_threads, CHIMERA_VFS_DELEGATION_ASYNC);

    evpl_mutex_init(&vfs->close_thread.lock, NULL);
    evpl_cond_init(&vfs->close_thread.cond, NULL);
    vfs->close_thread.vfs      = vfs;
    vfs->close_thread.shutdown = 0;

    chimera_vfs_unlinked_attach_close_thread(vfs->vfs_open_file_cache, &vfs->close_thread);

    vfs->close_thread.evpl_thread = evpl_thread_create(
        chimera_thread_config("chm_close"),
        chimera_vfs_close_thread_init,
        chimera_vfs_close_thread_shutdown,
        &vfs->close_thread);

    return vfs;
} /* chimera_vfs_init */

SYMBOL_EXPORT void
chimera_vfs_set_tcp_flavor(
    struct chimera_vfs     *vfs,
    enum chimera_tcp_flavor flavor)
{
    vfs->tcp_flavor = flavor;
} /* chimera_vfs_set_tcp_flavor */

SYMBOL_EXPORT void
chimera_vfs_set_umount_timeout(
    struct chimera_vfs *vfs,
    int                 timeout_ms)
{
    vfs->umount_timeout_us = (uint64_t) timeout_ms * 1000;
} /* chimera_vfs_set_umount_timeout */

SYMBOL_EXPORT void
chimera_vfs_set_caching_enabled(
    struct chimera_vfs *vfs,
    int                 enabled)
{
    vfs->caching_enabled = enabled;
} /* chimera_vfs_set_caching_enabled */

SYMBOL_EXPORT int
chimera_vfs_fh_is_plausible(
    struct chimera_vfs_thread *thread,
    const void                *fh,
    int                        fhlen)
{
    return chimera_vfs_get_module(thread, fh, fhlen) != NULL;
} /* chimera_vfs_fh_is_plausible */

SYMBOL_EXPORT int
chimera_vfs_can_persist_handle_state(
    struct chimera_vfs_thread      *thread,
    struct chimera_vfs_open_handle *handle)
{
    if (!handle || !handle->vfs_module) {
        return 0;
    }

    /* Either the backend persists handle-state atomically with the open, or the
     * VFS core can persist it to the default KV on the backend's behalf. */
    if (handle->vfs_module->capabilities & CHIMERA_VFS_CAP_ATOMIC_HANDLE_STATE) {
        return 1;
    }

    return thread->vfs->kv_module != NULL;
} /* chimera_vfs_can_persist_handle_state */

/* Capabilities of the backend module owning fh, or 0 if no mount matches.
 * Lets callers without an open handle (e.g. the NFS attribute marshaller)
 * learn a file's backend pNFS capabilities. */
SYMBOL_EXPORT uint64_t
chimera_vfs_module_capabilities(
    struct chimera_vfs_thread *thread,
    const void                *fh,
    int                        fhlen)
{
    struct chimera_vfs_module *module = chimera_vfs_get_module(thread, fh, fhlen);

    return module ? module->capabilities : 0;
} /* chimera_vfs_module_capabilities */

#ifdef CHIMERA_HAVE_URCU

/* Upper bound on the helper threads used to tear the per-CPU call_rcu workers
 * down in parallel (see chimera_vfs_free_all_cpu_call_rcu_data_parallel). */
#define CHIMERA_RCU_TEARDOWN_MAX_THREADS 64

struct chimera_rcu_teardown_ctx {
    evpl_native_thread_t   thread;
    struct call_rcu_data **crdps;
    int                    count;
    int                    started;
};

static void *
chimera_vfs_rcu_teardown_worker(void *arg)
{
    struct chimera_rcu_teardown_ctx *ctx = arg;

    chimera_thread_set_name("chm_rcu_free");

    for (int i = 0; i < ctx->count; i++) {
        call_rcu_data_free(ctx->crdps[i]);
    }
    return NULL;
} /* chimera_vfs_rcu_teardown_worker */

/*
 * Tear down the per-CPU call_rcu workers created by create_all_cpu_call_rcu_data().
 *
 * liburcu's free_all_cpu_call_rcu_data() joins the workers one at a time, and
 * each worker can take up to its ~10ms idle poll interval to notice the stop
 * request.  On a many-core host that serial join dominates process shutdown
 * (~4s with several hundred workers on a 384-core box), which in turn is paid
 * on every short-lived test daemon.
 *
 * The joins are mutually independent, so we replicate liburcu's teardown but
 * fan the call_rcu_data_free() calls out across a bounded thread pool.  The
 * per-worker poll latencies then overlap instead of summing, collapsing the
 * teardown to tens of milliseconds while keeping shutdown clean (no SIGKILL),
 * so AddressSanitizer leak/UAF checks still run on a graceful exit.
 */
static void
chimera_vfs_free_all_cpu_call_rcu_data_parallel(void)
{
    long                             ncpu = sysconf(_SC_NPROCESSORS_CONF);
    struct call_rcu_data            *defaultcrdp;
    struct call_rcu_data           **crdps;
    struct chimera_rcu_teardown_ctx *ctx;
    int                              n = 0, nthreads, per, idx;

    if (ncpu <= 0) {
        free_all_cpu_call_rcu_data();
        return;
    }

    defaultcrdp = get_default_call_rcu_data();
    crdps       = calloc(ncpu, sizeof(*crdps));

    if (!crdps) {
        free_all_cpu_call_rcu_data();
        return;
    }

    /* Detach each per-CPU worker from the registry (cheap, no join) and collect
     * the unique crdps to free.  Skip the shared default worker -- liburcu owns
     * its lifetime and call_rcu_data_free() refuses to free it anyway. */
    for (long cpu = 0; cpu < ncpu; cpu++) {
        struct call_rcu_data *crdp = get_cpu_call_rcu_data(cpu);
        int                   dup  = 0;

        if (crdp == NULL || crdp == defaultcrdp) {
            continue;
        }

        set_cpu_call_rcu_data(cpu, NULL);

        for (int i = 0; i < n; i++) {
            if (crdps[i] == crdp) {
                dup = 1;
                break;
            }
        }

        if (!dup) {
            crdps[n++] = crdp;
        }
    }

    if (n == 0) {
        free(crdps);
        return;
    }

    /* Wait for any in-flight call_rcu() that read an old per-CPU pointer to
     * become quiescent before freeing the workers -- mirrors the synchronize_rcu()
     * inside liburcu's own free_all_cpu_call_rcu_data(). */
    synchronize_rcu();

    nthreads = n < CHIMERA_RCU_TEARDOWN_MAX_THREADS ? n : CHIMERA_RCU_TEARDOWN_MAX_THREADS;
    ctx      = calloc(nthreads, sizeof(*ctx));

    if (!ctx) {
        /* Fall back to a serial free of everything we detached. */
        for (int i = 0; i < n; i++) {
            call_rcu_data_free(crdps[i]);
        }
        free(crdps);
        return;
    }

    per = (n + nthreads - 1) / nthreads;
    idx = 0;

    for (int t = 0; t < nthreads && idx < n; t++) {
        ctx[t].crdps = &crdps[idx];
        ctx[t].count = (idx + per <= n) ? per : (n - idx);
        idx         += ctx[t].count;

        if (evpl_native_thread_create(&ctx[t].thread, NULL, chimera_vfs_rcu_teardown_worker, &ctx[t]) == 0) {
            ctx[t].started = 1;
        } else {
            /* Spawn failed -- free this chunk inline so nothing leaks. */
            chimera_vfs_rcu_teardown_worker(&ctx[t]);
        }
    }

    for (int t = 0; t < nthreads; t++) {
        if (ctx[t].started) {
            evpl_native_thread_join(ctx[t].thread, NULL);
        }
    }

    free(ctx);
    free(crdps);
} /* chimera_vfs_free_all_cpu_call_rcu_data_parallel */


#else /* !CHIMERA_HAVE_URCU */

/* The fallback's single reclaim thread, drained and joined. */
static void
chimera_vfs_free_all_cpu_call_rcu_data_parallel(void)
{
    chimera_rcu_shutdown();
} /* chimera_vfs_free_all_cpu_call_rcu_data_parallel */

#endif /* CHIMERA_HAVE_URCU */

/*
 * One OS thread can enter chimera_vfs_thread_init more than once -- e.g. a
 * server VFS module (diskfs) loaded in-process gives the thread an inner VFS
 * context on top of the outer one.  A double register aborts under liburcu
 * and would double-hold the quiescence domain without it, so register (and
 * install the loop hooks) exactly once per thread, on the first entry, and
 * tear down on the last.  Thread-local, so no locking is needed.
 */
static CHIMERA_THREAD_LOCAL int chimera_vfs_rcu_refs;

SYMBOL_EXPORT void
chimera_vfs_destroy(struct chimera_vfs *vfs)
{
    struct chimera_vfs_module *module;
    int                        i;
    bool                       online = chimera_vfs_rcu_refs > 0;

    /* A caller that still has a VFS thread of another instance is an RCU
     * reader, and it runs no event loop while it blocks below.  Without
     * liburcu a queued grace period then holds back every new reader, and the
     * threads this function waits for are among them: go offline for the wait,
     * the same rule as in chimera_rcu_barrier. */
    if (online) {
        chimera_rcu_thread_offline();
    }

    evpl_mutex_lock(&vfs->close_thread.lock);
    vfs->close_thread.shutdown = 1;

    atomic_thread_fence(memory_order_seq_cst);

    evpl_ring_doorbell(&vfs->close_thread.doorbell);

    while (!vfs->close_thread.signaled) {
        evpl_cond_wait(&vfs->close_thread.cond, &vfs->close_thread.lock);
    }
    evpl_mutex_unlock(&vfs->close_thread.lock);

    /* Stop the identity resolver first: its workers ring protocol/delegation
     * thread doorbells and write the user cache, both of which must still be
     * alive while the workers drain. */
    if (vfs->identity) {
        chimera_vfs_identity_destroy(vfs->identity);
        vfs->identity = NULL;
    }

    /* The close thread is quiet from the handshake above on: it starts nothing
     * any more, so it does not ring a delegation thread that is gone.  But it is
     * still there, and has to be, while the delegation threads stop.  A backend
     * that never answered can still have some of its requests, and a module
     * completes what it has when its thread goes, which hands them back to the
     * thread that owns them. */
    for (i = 0; i < vfs->num_sync_delegation_threads; i++) {
        evpl_thread_destroy(vfs->sync_delegation_threads[i].evpl_thread);
    }
    free(vfs->sync_delegation_threads);
    vfs->sync_delegation_threads     = NULL;
    vfs->num_sync_delegation_threads = 0;

    for (i = 0; i < vfs->num_async_delegation_threads; i++) {
        evpl_thread_destroy(vfs->async_delegation_threads[i].evpl_thread);
    }
    free(vfs->async_delegation_threads);
    vfs->async_delegation_threads     = NULL;
    vfs->num_async_delegation_threads = 0;

    evpl_thread_destroy(vfs->close_thread.evpl_thread);

    if (online) {
        chimera_rcu_thread_online();
    }

    chimera_vfs_mount_table_destroy(vfs->mount_table);

    chimera_vfs_pnfs_destroy(vfs->pnfs);

    for (i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        module = vfs->modules[i];

        if (!module) {
            continue;
        }

        if (!vfs->module_private[i]) {
            continue;
        }

        module->destroy(vfs->module_private[i]);
    }

    if (vfs->vfs_notify) {
        chimera_vfs_notify_destroy(vfs->vfs_notify);
    }

    if (vfs->vfs_state) {
        chimera_vfs_claim_metrics_destroy(vfs->metrics.metrics, vfs->vfs_state->claim_metrics);
        vfs->vfs_state->claim_metrics = NULL;
        chimera_vfs_state_destroy(vfs->vfs_state);
    }

    if (vfs->vfs_user_cache) {
        chimera_vfs_user_cache_destroy(vfs->vfs_user_cache);
    }

    if (vfs->vfs_name_cache) {
        chimera_vfs_name_cache_destroy(vfs->vfs_name_cache);
    }

    if (vfs->vfs_attr_cache) {
        chimera_vfs_attr_cache_destroy(vfs->vfs_attr_cache);
    }

    chimera_vfs_open_cache_destroy(vfs->vfs_open_path_cache);
    chimera_vfs_open_cache_destroy(vfs->vfs_open_file_cache);

    /* All RCU caches are destroyed above and each drained via
     * chimera_rcu_barrier(), so no callbacks remain; tear down the reclaim
     * machinery.  Under liburcu use the parallel teardown --
     * free_all_cpu_call_rcu_data() joins the per-CPU workers serially, which
     * dominates shutdown on many-core hosts. */
    chimera_vfs_free_all_cpu_call_rcu_data_parallel();

    if (vfs->metrics.op_latency) {
        for (int i = 0; i < CHIMERA_VFS_OP_NUM; i++) {
            if (vfs->metrics.op_latency_series[i]) {
                prometheus_histogram_destroy_series(vfs->metrics.op_latency, vfs->metrics.op_latency_series[i]);
            }
        }
        free(vfs->metrics.op_latency_series);
        prometheus_histogram_destroy(vfs->metrics.metrics, vfs->metrics.op_latency);
    }

    chimera_vfs_claim_metrics_requests_destroy(&vfs->metrics);

    chimera_vfs_clock_shutdown();

    free(vfs);
} /* chimera_vfs_destroy */

SYMBOL_EXPORT void
chimera_vfs_thread_call_post(
    struct chimera_vfs_thread      *thread,
    struct chimera_vfs_thread_call *call)
{
    /* Ring under the lock; see chimera_vfs_complete_delegate. */
    evpl_mutex_lock(&thread->lock);
    call->next = NULL;
    LL_APPEND(thread->pending_calls, call);
    evpl_ring_doorbell(&thread->doorbell);
    evpl_mutex_unlock(&thread->lock);
} /* chimera_vfs_thread_call_post */

/* Run what other threads have handed to this one. */
static void
chimera_vfs_take_completions(struct chimera_vfs_thread *thread)
{
    struct chimera_vfs_request     *complete_requests, *unblocked_requests, *io_resume_requests, *request;
    struct chimera_vfs_thread_call *calls, *call;

    evpl_mutex_lock(&thread->lock);
    complete_requests                 = thread->pending_complete_requests;
    unblocked_requests                = thread->unblocked_requests;
    io_resume_requests                = thread->pending_io_resume;
    calls                             = thread->pending_calls;
    thread->pending_calls             = NULL;
    thread->pending_complete_requests = NULL;
    thread->unblocked_requests        = NULL;
    thread->pending_io_resume         = NULL;
    evpl_mutex_unlock(&thread->lock);

    while (complete_requests) {
        request = complete_requests;
        DL_DELETE(complete_requests, request);
        request->complete_delegate(request);
    }

    while (unblocked_requests) {
        request = unblocked_requests;
        LL_DELETE(unblocked_requests, request);
        request->unblock_callback(request, request->pending_handle);
    }

    /* Resume parked I/O/metadata requests on this (their owning) thread.
     * A request parked by the sync notify gate resumes into its (restored)
     * completion; everything else re-runs the lease-mediation retry. */
    while (io_resume_requests) {
        request = io_resume_requests;
        DL_DELETE(io_resume_requests, request);
        if (request->notify_gate_resume) {
            request->notify_gate_resume = 0;
            request->complete(request);
        } else {
            chimera_vfs_state_io_resume(request);
        }
    }

    /* The next is read before fn runs: fn may free the call. */
    while (calls) {
        call  = calls;
        calls = calls->next;
        call->fn(call->private_data);
    }

    /* Deliver any identity-resolver jobs that completed for this thread. */
    chimera_vfs_identity_thread_complete(thread);

} /* chimera_vfs_take_completions */

static void
chimera_vfs_process_completion(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
    struct chimera_vfs_thread *thread = container_of(doorbell, struct chimera_vfs_thread, doorbell);

    /* A close thread that is quiet leaves what comes back to it: finishing one
     * request can send another, and the delegation threads are being stopped.
     * It takes them when that is over. */
    if (unlikely(thread->close_slots) && thread->vfs->close_thread.quiet) {
        return;
    }

    chimera_vfs_take_completions(thread);
} /* chimera_vfs_process_completion */

SYMBOL_EXPORT void
chimera_vfs_watchdog(struct chimera_vfs_thread *thread)
{
    struct chimera_vfs_request *request;
    uint64_t                    elapsed;

    request = thread->active_requests;

    if (!request) {
        return;
    }

    elapsed = prometheus_stopwatch_elapsed_ns(&request->start_time);

    if (elapsed > 10000000000UL) {
        /* A request alive this long is wedged, and at the default (info) log
         * level a debug-only report is invisible -- a CI hang then yields no
         * server-side evidence at all (a stuck WRITE wedged an NFS4.1 session
         * slot for 290s with an empty log).  Identify the request at error
         * level; rate-limit to one report per thread per ~30s so a long wedge
         * does not flood. */
        struct timespec ts;

        clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);

        if (ts.tv_sec - thread->watchdog_last_report >= 30) {
            thread->watchdog_last_report = ts.tv_sec;
            if (request->wait_reason) {
                uint64_t now_ns = (uint64_t) ts.tv_sec * 1000000000ULL +
                    (uint64_t) ts.tv_nsec;
                uint64_t wait_ns = request->wait_since_ns ?
                    now_ns - request->wait_since_ns : 0;

                chimera_vfs_error(
                    "request %p op %s active for %lu sec wait=%s wait_sec=%llu arg0=%llu arg1=%llu arg2=%llu (oldest on this thread)",
                    (void *) request,
                    chimera_vfs_op_name(request->opcode),
                    elapsed / 1000000000UL,
                    request->wait_reason,
                    (unsigned long long) (wait_ns / 1000000000ULL),
                    (unsigned long long) request->wait_arg0,
                    (unsigned long long) request->wait_arg1,
                    (unsigned long long) request->wait_arg2);
            } else {
                chimera_vfs_error(
                    "request %p op %s active for %lu sec (oldest on this thread)",
                    (void *) request,
                    chimera_vfs_op_name(request->opcode),
                    elapsed / 1000000000UL);
            }
        }
        chimera_vfs_dump_request(request);
    }

} /* chimera_vfs_watchdog_callback */

/*
 * Quiescence.  Under QSBR read-side locks are free, but every registered
 * thread must announce quiescent states (or step out of the grace-period
 * quorum while it blocks), or grace periods stall process-wide.  Without
 * liburcu the same three hooks hold and release the quiescence domain's read
 * lock instead, so that a write-lock ping on it still means "every registered
 * thread has reached an iteration boundary".  Either way the event-loop
 * threads are the only readers, so they are the only threads we register:
 *
 *   iteration_end -> quiescent state once per evpl_continue() pass
 *   pre_wait      -> go offline before a (possibly indefinite) core wait
 *   post_wait     -> come back online before post-wait callbacks read RCU data
 *
 * (The cache maintenance / identity-resolver threads are pure writers -- they
 * retire and publish, with no read side -- so they are not registered at all
 * and never gate a grace period; see vfs_user_cache.h, vfs_identity.c,
 * s3_cred_cache.h.)
 */
static void
chimera_vfs_rcu_quiescent(
    struct evpl *evpl,
    void        *private_data)
{
    (void) evpl;
    (void) private_data;
    chimera_rcu_quiescent();
} /* chimera_vfs_rcu_quiescent */

static void
chimera_vfs_rcu_offline(
    struct evpl *evpl,
    void        *private_data)
{
    (void) evpl;
    (void) private_data;
    chimera_rcu_thread_offline();
} /* chimera_vfs_rcu_offline */

static void
chimera_vfs_rcu_online(
    struct evpl *evpl,
    void        *private_data)
{
    (void) evpl;
    (void) private_data;
    chimera_rcu_thread_online();
} /* chimera_vfs_rcu_online */

static const struct evpl_loop_hooks chimera_vfs_rcu_hooks = {
    .iteration_end = chimera_vfs_rcu_quiescent,
    .pre_wait      = chimera_vfs_rcu_offline,
    .post_wait     = chimera_vfs_rcu_online,
};

SYMBOL_EXPORT struct chimera_vfs_thread *
chimera_vfs_thread_init(
    struct evpl        *evpl,
    struct chimera_vfs *vfs)
{
    struct chimera_vfs_thread *thread;
    struct chimera_vfs_module *module;
    int                        i;

    thread       = calloc(1, sizeof(*thread));
    thread->evpl = evpl;
    thread->vfs  = vfs;

    /* Assign this thread a stable RCU recycle stripe (shared across its pools).
     * Entries it allocates record this stripe and are returned to it after the
     * grace period, so its recycle traffic stays on one stripe regardless of
     * CPU migration -- and never strands in a stripe nothing pops. */
    {
        static uint32_t rcu_stripe_seq;
        uint32_t        s = chimera_atomic_fetch_add(&rcu_stripe_seq, 1, CHIMERA_MEMORY_RELAXED);
        int             p;

        for (p = 0; p < CHIMERA_RCU_POOL_COUNT; p++) {
            thread->rcu_magazines[p].stripe = s;
        }
    }

    if (vfs->metrics.metrics) {
        thread->metrics.op_latency_series = calloc(CHIMERA_VFS_OP_NUM, sizeof(struct prometheus_histogram_instance *));

        for (int i = 0; i < CHIMERA_VFS_OP_NUM; i++) {
            struct prometheus_histogram_series *series = vfs->metrics.op_latency_series[i];

            if (series) {
                thread->metrics.op_latency_series[i] = prometheus_histogram_series_create_instance(series);
            }
        }

        chimera_vfs_claim_metrics_thread_create(&vfs->metrics, &thread->metrics);
    }

    if (chimera_vfs_rcu_refs++ == 0) {
        chimera_rcu_register_thread();
        evpl_set_loop_hooks(evpl, &chimera_vfs_rcu_hooks);
    }

    evpl_mutex_init(
        &thread->lock,
        NULL);

    evpl_add_doorbell(evpl, &thread->doorbell, chimera_vfs_process_completion);

    for (i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        module = vfs->modules[i];

        if (!module) {
            continue;
        }

        if (!vfs->module_private[i]) {
            continue;
        }

        thread->module_private[i] = module->thread_init(
            evpl, vfs->module_private[i]);
    }

    return thread;
} /* chimera_vfs_thread_init */

SYMBOL_EXPORT void
chimera_vfs_thread_destroy(struct chimera_vfs_thread *thread)
{
    struct chimera_vfs_module      *module;
    struct chimera_vfs_request     *request;
    struct chimera_vfs_open_handle *handle;
    struct chimera_vfs_find_result *find_result;
    struct chimera_vfs_thread_call *calls, *call;
    int                             i;

    /* Run the calls still queued for this thread: a record answer travels
     * as a call, and dropping it would leave the asker waiting and its file
     * reference held.  A call may post another, so repeat until the queue is
     * empty.  The caller promises that no thread posts to this thread once
     * it has called destroy. */
    for (;;) {
        evpl_mutex_lock(&thread->lock);
        calls                 = thread->pending_calls;
        thread->pending_calls = NULL;
        evpl_mutex_unlock(&thread->lock);

        if (!calls) {
            break;
        }
        while (calls) {
            call  = calls;
            calls = calls->next; /* read before fn runs: fn may free the call */
            call->fn(call->private_data);
        }
    }

    evpl_remove_doorbell(thread->evpl, &thread->doorbell);

    for (i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        module = thread->vfs->modules[i];

        if (!module) {
            continue;
        }

        if (!thread->module_private[i]) {
            continue;
        }

        module->thread_destroy(thread->module_private[i]);
    }

    while (thread->free_find_results) {
        find_result = thread->free_find_results;
        LL_DELETE(thread->free_find_results, find_result);
        free(find_result);
    }

    while (thread->free_synth_handles) {
        handle = thread->free_synth_handles;
        LL_DELETE(thread->free_synth_handles, handle);
        free(handle);
    }

    while (thread->free_requests) {
        request = thread->free_requests;
        LL_DELETE(thread->free_requests, request);
        free(request->plugin_data);
        free(request);
    }

    if (thread->metrics.op_latency_series) {
        for (int i = 0; i < CHIMERA_VFS_OP_NUM; i++) {
            if (thread->metrics.op_latency_series[i]) {
                prometheus_histogram_series_destroy_instance(thread->vfs->metrics.op_latency_series[i],
                                                             thread->metrics.op_latency_series[i]);
            }
        }
        free(thread->metrics.op_latency_series);
    }

    chimera_vfs_claim_metrics_thread_destroy(&thread->vfs->metrics, &thread->metrics);

    /* Return this thread's recycled RCU cache entries to their pool depots so
     * they are reclaimed at cache destroy (the pools outlive the threads). */
    for (i = 0; i < CHIMERA_RCU_POOL_COUNT; i++) {
        chimera_rcu_magazine_drain(&thread->rcu_magazines[i]);
    }

    if (--chimera_vfs_rcu_refs == 0) {
        evpl_set_loop_hooks(thread->evpl, NULL);
        chimera_rcu_unregister_thread();
    }

    free(thread);
} /* chimera_vfs_thread_destroy */

void
chimera_vfs_register(
    struct chimera_vfs        *vfs,
    struct chimera_vfs_module *module,
    const char                *cfgdata)
{
    /* A module built against a different SDK contract would misinterpret the
     * request/module structures; refuse it at load time rather than corrupt
     * memory.  Every backend, in-tree or not, arrives via dlopen, so this is
     * its only compatibility gate. */
    chimera_vfs_abort_if(module->sdk_version != CHIMERA_VFS_SDK_VERSION,
                         "module %s was built against VFS SDK version %u; this chimera provides version %u",
                         module->name, module->sdk_version, CHIMERA_VFS_SDK_VERSION);

    vfs->modules[module->fh_magic] = module;

    vfs->module_private[module->fh_magic] = module->init(cfgdata, vfs->metrics.metrics);

    if (vfs->module_private[module->fh_magic] == NULL) {
        chimera_vfs_error("Failed to initialize module %s", module->name);
    }

} /* chimera_vfs_register */

SYMBOL_EXPORT int
chimera_vfs_find_epoch_source(
    struct chimera_vfs *vfs,
    int(**epoch_source)(void *, uint64_t *),
    void **epoch_source_private)
{
    struct chimera_vfs_module *found = NULL;

    *epoch_source         = NULL;
    *epoch_source_private = NULL;

    for (int i = 0; i < CHIMERA_VFS_MAX_MODULES; i++) {
        struct chimera_vfs_module *module = vfs->modules[i];

        if (!module || !module->get_epoch) {
            continue;
        }
        if (found) {
            chimera_vfs_error("two loaded VFS modules supply a client ID epoch source "
                              "(%s and %s); exactly one may", found->name, module->name);
            return EINVAL;
        }
        found = module;
    }

    if (!found) {
        return 0;
    }

    /* A module whose init() failed stays registered with NULL global state,
     * and no other callback is ever handed that.  Do not pass it on. */
    if (!vfs->module_private[found->fh_magic]) {
        chimera_vfs_error("VFS module %s supplies the client ID epoch source "
                          "but failed to initialize", found->name);
        return EIO;
    }

    *epoch_source         = found->get_epoch;
    *epoch_source_private = vfs->module_private[found->fh_magic];
    return 0;
} /* chimera_vfs_find_epoch_source */

SYMBOL_EXPORT void
chimera_vfs_thread_drain(struct chimera_vfs_thread *thread)
{
    while (thread->num_active_requests) {
        evpl_continue(thread->evpl);
    }
} /* chimera_vfs_thread_drain */

SYMBOL_EXPORT void
chimera_vfs_get_root_fh(
    struct chimera_vfs *vfs,
    uint8_t            *fh,
    uint32_t           *fh_len)
{
    if (chimera_vfs_mount_table_namespace_root(vfs->mount_table, fh, fh_len) != 0) {
        chimera_vfs_rootfs_root_fh(fh, fh_len);
    }
} /* chimera_vfs_get_root_fh */

SYMBOL_EXPORT int
chimera_vfs_add_user(
    struct chimera_vfs *vfs,
    const char         *username,
    const char         *password,
    const char         *smbpasswd,
    const char         *sid,
    uint32_t            uid,
    uint32_t            gid,
    uint32_t            ngids,
    const uint32_t     *gids,
    int                 pinned)
{
    return chimera_vfs_user_cache_add(vfs->vfs_user_cache,
                                      username, password, smbpasswd, sid,
                                      uid, gid, ngids, gids, pinned);
} /* chimera_vfs_add_user */

SYMBOL_EXPORT int
chimera_vfs_remove_user(
    struct chimera_vfs *vfs,
    const char         *username)
{
    return chimera_vfs_user_cache_remove(vfs->vfs_user_cache, username);
} /* chimera_vfs_remove_user */

/* Register a group the identity authority is to know natively: the SID it
 * carries is what gid_to_sid answers with (NULL leaves the group indexed by
 * gid only, exactly as an NSS-resolved group is).  Mirrors chimera_vfs_add_user
 * for the group half of a session's identity. */
SYMBOL_EXPORT int
chimera_vfs_add_group(
    struct chimera_vfs *vfs,
    const char         *groupname,
    const char         *sid,
    uint32_t            gid,
    int                 pinned)
{
    return chimera_vfs_group_cache_add(vfs->vfs_user_cache, groupname, sid,
                                       gid, pinned);
} /* chimera_vfs_add_group */

SYMBOL_EXPORT int
chimera_vfs_remove_group(
    struct chimera_vfs *vfs,
    const char         *groupname)
{
    return chimera_vfs_group_cache_remove(vfs->vfs_user_cache, groupname);
} /* chimera_vfs_remove_group */

SYMBOL_EXPORT const struct chimera_vfs_user *
chimera_vfs_lookup_user_by_name(
    struct chimera_vfs *vfs,
    const char         *username)
{
    return chimera_vfs_user_cache_lookup_by_name(vfs->vfs_user_cache, username);
} /* chimera_vfs_lookup_user_by_name */

SYMBOL_EXPORT int
chimera_vfs_user_is_member(
    struct chimera_vfs *vfs,
    uint32_t            uid,
    uint32_t            gid)
{
    return chimera_vfs_user_cache_is_member(vfs->vfs_user_cache, uid, gid);
} /* chimera_vfs_user_is_member */

SYMBOL_EXPORT int
chimera_vfs_identity_uid_to_sid(
    struct chimera_vfs *vfs,
    uint32_t            uid,
    char               *buf,
    int                 buflen)
{
    const struct chimera_vfs_user *user;
    int                            rc = -1;

    chimera_rcu_read_lock(&vfs->vfs_user_cache->rcu);

    user = chimera_vfs_user_cache_lookup_by_uid(vfs->vfs_user_cache, uid);

    if (user && user->sid[0]) {
        int len = (int) strlen(user->sid);

        if (len + 1 <= buflen) {
            memcpy(buf, user->sid, len + 1);
            rc = len;
        }
    }

    chimera_rcu_read_unlock(&vfs->vfs_user_cache->rcu);

    return rc;
} /* chimera_vfs_identity_uid_to_sid */

SYMBOL_EXPORT int
chimera_vfs_identity_sid_to_uid(
    struct chimera_vfs *vfs,
    const char         *sid,
    uint32_t           *uid)
{
    const struct chimera_vfs_user *user;
    int                            rc = -1;

    chimera_rcu_read_lock(&vfs->vfs_user_cache->rcu);

    user = chimera_vfs_user_cache_lookup_by_sid(vfs->vfs_user_cache, sid);

    if (user) {
        *uid = user->uid;
        rc   = 0;
    }

    chimera_rcu_read_unlock(&vfs->vfs_user_cache->rcu);

    return rc;
} /* chimera_vfs_identity_sid_to_uid */

SYMBOL_EXPORT int
chimera_vfs_identity_gid_to_sid(
    struct chimera_vfs *vfs,
    uint32_t            gid,
    char               *buf,
    int                 buflen)
{
    const struct chimera_vfs_group *group;
    int                             rc = -1;

    chimera_rcu_read_lock(&vfs->vfs_user_cache->rcu);

    group = chimera_vfs_group_cache_lookup_by_gid(vfs->vfs_user_cache, gid);

    if (group && group->sid[0]) {
        int len = (int) strlen(group->sid);

        if (len + 1 <= buflen) {
            memcpy(buf, group->sid, len + 1);
            rc = len;
        }
    }

    chimera_rcu_read_unlock(&vfs->vfs_user_cache->rcu);

    return rc;
} /* chimera_vfs_identity_gid_to_sid */

SYMBOL_EXPORT int
chimera_vfs_identity_sid_to_gid(
    struct chimera_vfs *vfs,
    const char         *sid,
    uint32_t           *gid)
{
    const struct chimera_vfs_group *group;
    int                             rc = -1;

    chimera_rcu_read_lock(&vfs->vfs_user_cache->rcu);

    group = chimera_vfs_group_cache_lookup_by_sid(vfs->vfs_user_cache, sid);

    if (group) {
        *gid = group->gid;
        rc   = 0;
    }

    chimera_rcu_read_unlock(&vfs->vfs_user_cache->rcu);

    return rc;
} /* chimera_vfs_identity_sid_to_gid */


SYMBOL_EXPORT void
chimera_vfs_iterate_builtin_users(
    struct chimera_vfs         *vfs,
    chimera_vfs_user_iterate_cb callback,
    void                       *data)
{
    chimera_vfs_user_cache_iterate_builtin(vfs->vfs_user_cache, callback, data);
} /* chimera_vfs_iterate_builtin_users */

SYMBOL_EXPORT void
chimera_vfs_request_evict_cached_fh(
    struct chimera_vfs_request *request,
    const void                 *fh,
    int                         fh_len)
{
    struct chimera_vfs_thread *thread = request->thread;

    chimera_vfs_open_cache_evict(thread, thread->vfs->vfs_open_path_cache, fh, fh_len);
    chimera_vfs_open_cache_evict(thread, thread->vfs->vfs_open_file_cache, fh, fh_len);
} /* chimera_vfs_request_evict_cached_fh */

SYMBOL_EXPORT void
chimera_vfs_request_invalidate_attrs(
    struct chimera_vfs_request *request,
    const void                 *fh,
    int                         fh_len)
{
    struct chimera_vfs_thread *thread  = request->thread;
    struct chimera_vfs_attrs   invalid = { 0 };

    chimera_vfs_attr_cache_insert(thread, thread->vfs->vfs_attr_cache,
                                  chimera_vfs_hash(fh, fh_len), fh, fh_len, &invalid);
} /* chimera_vfs_request_invalidate_attrs */

SYMBOL_EXPORT void *
chimera_vfs_request_alloc_memory(
    struct chimera_vfs_request *request,
    size_t                      size)
{
    struct chimera_vfs_request_memory *memory;

    if (size > SIZE_MAX - sizeof(*memory)) {
        return NULL;
    }
    memory = malloc(sizeof(*memory) + size);
    if (!memory) {
        return NULL;
    }
    memory->next    = request->memory;
    request->memory = memory;
    return memory + 1;
} /* chimera_vfs_request_alloc_memory */
