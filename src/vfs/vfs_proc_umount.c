
// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/atomic.h"
#include "common/thread.h"
#include <string.h>
#include "vfs_procs.h"
#include "vfs_internal.h"
#include "evpl/evpl_timer.h"
#include "vfs_mount_table.h"
#include "vfs_open_cache.h"
#include "vfs_claim.h"
#include "vfs_rootfs.h"
#include "common/macros.h"


/*
 * Wake this thread's event loop.
 *
 * umount is the one VFS operation that can finish from a timer callback rather
 * than from a backend completion, and evpl_continue() runs due timers and then
 * waits for an fd event -- indefinitely, since wait_ms defaults to -1.  A
 * caller driving its own loop (chimera_server_unmount and the other synchronous
 * wrappers spin on `while (!done) evpl_continue(evpl)`) would therefore set
 * done inside evpl_continue and then block in it forever, never re-testing.
 * Ringing the thread's own doorbell leaves an event pending, so evpl_continue
 * returns and the caller observes the completion.
 */
static void
chimera_vfs_umount_wake(struct chimera_vfs_thread *thread)
{
    evpl_ring_doorbell(&thread->doorbell);
} /* chimera_vfs_umount_wake */

/*
 * Reclaim a torn-down mount after an RCU grace period.
 *
 * Mount-table readers run chimera_vfs_mount_table_lookup() under the mount
 * table's read side and dereference entry->mount->root_fh to match the
 * mount id.  chimera_vfs_mount_table_remove() unlinks the entry and gives the
 * ENTRY a grace period before freeing it -- but the mount it points
 * at used to be freed the instant the backend's UMOUNT completed, with no
 * grace period at all.  A reader that entered the lookup before the unlink
 * still walks that entry and follows the now-dangling entry->mount.
 *
 * Seen as an intermittent ASAN heap-use-after-free (read of 16 bytes in the
 * lookup's memcmp) when the deferred-close sweep resolved a mount on one
 * thread while a per-trace filesystem recycle unmounted it on another.  Give
 * the mount the same grace period its entry gets.
 *
 * struct chimera_vfs_mount cannot carry the rcu head itself: vfs.h is
 * deliberately free of the RCU shim, so the head lives in this wrapper
 * instead.  There is no accompanying store to hang the retire off -- the entry
 * that referenced this mount was unlinked earlier -- so this is a bare
 * chimera_rcu_retire() rather than a replace.
 */
struct chimera_vfs_mount_reclaim {
    chimera_rcu_head          rcu;
    struct chimera_vfs_mount *mount;
};

static void
chimera_vfs_mount_reclaim_rcu(chimera_rcu_head *head)
{
    struct chimera_vfs_mount_reclaim *reclaim =
        container_of(head, struct chimera_vfs_mount_reclaim, rcu);
    struct chimera_vfs_mount         *mount = reclaim->mount;

    free(mount->path);
    free(mount->module_path);
    free(mount->options);
    free(mount->cover_name);
    free(mount);
    free(reclaim);
} /* chimera_vfs_mount_reclaim_rcu */

/* Free a mount that has been unlinked from the mount table once every reader
 * that could still hold it has left the read side. */
void
chimera_vfs_mount_retire(
    struct chimera_vfs       *vfs,
    struct chimera_vfs_mount *mount)
{
    struct chimera_vfs_mount_reclaim *reclaim = malloc(sizeof(*reclaim));

    if (likely(reclaim)) {
        reclaim->mount = mount;
        chimera_rcu_retire(&vfs->mount_table->rcu, &reclaim->rcu,
                           chimera_vfs_mount_reclaim_rcu);
    }
    /* Out of memory: leak the mount rather than free it early.  It is one
     * small allocation on a path that only runs at umount, and the alternative
     * is the use-after-free this exists to prevent. */
} /* chimera_vfs_mount_retire */

static void
chimera_vfs_umount_complete(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread    *thread   = request->thread;
    chimera_vfs_umount_callback_t callback = request->proto_callback;
    /* Read the mount out before the request is freed -- the frees below used
     * to reach through request->umount.mount after chimera_vfs_request_free()
     * had already returned the request to its magazine. */
    struct chimera_vfs_mount     *mount = request->umount.mount;

    chimera_vfs_complete(request);

    callback(thread, CHIMERA_VFS_OK, request->proto_private_data);

    chimera_vfs_request_free(thread, request);

    chimera_vfs_umount_wake(thread);

    chimera_vfs_mount_retire(thread->vfs, mount);
} /* chimera_vfs_umount_complete */


/*
 * How often umount re-checks for handles it does not own to be dropped.  The
 * wait exists for the millisecond-scale tail of ordinary activity -- a path
 * walk's reference on the mount root outlives its operation -- not for a
 * client that is genuinely holding a file open, which is why it gives up
 * after common.umount_timeout_ms rather than waiting forever.
 */
#define CHIMERA_VFS_UMOUNT_POLL_US              1000

/*
 * How long umount waits for the close thread to get on with what it still has
 * for the mount, when common.umount_timeout_ms is shorter.  The time starts again
 * whenever some of it is done, or a queue in which some of it waits has moved on,
 * so a backlog that is moving is waited for however long it is, even one that is
 * behind that of another mount or is still growing.  What has been sent and is
 * not answered gets no such help: other traffic must not hide a backend that
 * never answers.
 *
 * It is the close thread's answer that is timed, so a close thread that is itself
 * stuck inside a module holds the umount for as long as it is.
 */
#define CHIMERA_VFS_UMOUNT_CLOSE_THREAD_US      5000000

/* How often it asks. */
#define CHIMERA_VFS_UMOUNT_CLOSE_THREAD_POLL_US 5000

struct chimera_vfs_umount_wait {
    struct evpl_timer              timer;
    struct chimera_vfs_request    *request;
    uint64_t                       waited_us;
    uint64_t                       started_ticks;
    /* The question to the close thread, on its way there or back while asked is
     * set.  Its answer: the closes and the claim requests of the mount that are
     * not done; moved, which changes when a queue in which some of them wait has
     * moved on, or a purge has finished a step; and busy, when it was asked in the
     * middle of a pass and there may be more than it can see. */
    struct chimera_vfs_thread_call call;
    int                            asked;
    int                            clear;
    int                            forced; /* the mount goes, done or not */
    int                            busy;
    uint64_t                       closes;
    uint64_t                       claims;
    uint64_t                       moved;
    /* What the last answer said, and when one last showed progress. */
    uint64_t                       last_left;
    uint64_t                       last_moved;
    uint64_t                       progress_ticks;
    struct chimera_vfs_bl_watch    watch;
};

static void chimera_vfs_umount_progress(
    struct chimera_vfs_request *request);


static void
chimera_vfs_umount_unlink(void *private_data)
{
    struct chimera_vfs_request *request = private_data;

    chimera_vfs_mount_table_remove_mount(request->thread->vfs->mount_table, request->umount.mount);
} /* chimera_vfs_umount_unlink */

/*
 * Every handle on this mount is gone, every close they needed has run, and it is
 * out of the mount table: hand the backend its UMOUNT.
 */
static void
chimera_vfs_umount_dispatch(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread *thread = request->thread;
    struct chimera_vfs        *vfs    = thread->vfs;
    struct chimera_vfs_mount  *mount  = request->umount.mount;

    /* Rootfs directories exist only to hold mount points; drop the ones this
     * mount point needed that nothing needs any longer, so a namespace path
     * whose mount has gone is gone too rather than an empty directory. */
    if (mount->cover_fh_len > 0) {
        chimera_vfs_rootfs_prune(vfs, mount->cover_fh, mount->cover_fh_len);
    }

    chimera_vfs_dispatch(request);
} /* chimera_vfs_umount_dispatch */

/* Give up: hand the mount back and report it busy. */
static void
chimera_vfs_umount_abandon(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread    *thread   = request->thread;
    chimera_vfs_umount_callback_t callback = request->proto_callback;
    void                         *arg      = request->proto_private_data;

    request->umount.mount->unmounting = 0;

    chimera_vfs_request_free(thread, request);

    callback(thread, CHIMERA_VFS_EBUSY, arg);

    chimera_vfs_umount_wake(thread);
} /* chimera_vfs_umount_abandon */

static void
chimera_vfs_umount_wait_timer(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct chimera_vfs_umount_wait *wait =
        container_of(timer, struct chimera_vfs_umount_wait, timer);

    /* Timers may fire late (notably with Windows timer granularity). Bound
     * the actual wait, rather than counting callbacks as exact intervals. */
    wait->waited_us = chimera_vfs_elapsed_ns(wait->started_ticks) / 1000;

    chimera_vfs_umount_progress(wait->request);
} /* chimera_vfs_umount_wait_timer */

static void
chimera_vfs_umount_wait_stop(struct chimera_vfs_request *request)
{
    struct chimera_vfs_umount_wait *wait = request->umount.wait;

    if (wait) {
        if (request->thread->vfs->vfs_state) {
            chimera_vfs_claim_backend_unwatch(request->thread->vfs->vfs_state, &wait->watch);
        }
        evpl_remove_timer(request->thread->evpl, &wait->timer);
        free(wait);
        request->umount.wait = NULL;
    }
} /* chimera_vfs_umount_wait_stop */

static void
chimera_vfs_umount_close_callback(
    enum chimera_vfs_error status,
    void                  *private_data)
{
    struct chimera_vfs_request *request = private_data;

    if (--request->umount.pending_closes == 0) {
        chimera_vfs_umount_progress(request);
    }
} /* chimera_vfs_umount_close_callback */

/*
 * Sweep one cache: dispose of the handles nobody is using and report how many
 * someone still is.
 *
 * The mount is deliberately still in the table while this runs, so the closes
 * issued here resolve it exactly as any other op would -- which is what lets a
 * backend treat "the mount my close names is still live" as an invariant
 * rather than a hope.
 */
static uint64_t
chimera_vfs_umount_sweep_cache(
    struct chimera_vfs_request *request,
    struct vfs_open_cache      *cache)
{
    struct chimera_vfs_thread      *thread = request->thread;
    struct chimera_vfs_mount       *mount  = request->umount.mount;
    struct chimera_vfs_open_handle *purged  = NULL, *handle;
    uint64_t                        referenced;
    uint32_t                        routed = 0;

    referenced = chimera_vfs_open_cache_purge_by_mount(cache, mount->root_fh,
                                                       &purged, &routed);

    /* The close thread has got handles that it did not have when it answered. */
    if (routed && request->umount.wait) {
        ((struct chimera_vfs_umount_wait *) request->umount.wait)->clear = 0;
    }

    while (purged) {
        handle = purged;
        LL_DELETE(purged, handle);

        /* A handle with no backend open has nothing to close; dropping it
         * here is the whole of its teardown. */
        if (chimera_vfs_open_handle_needs_backend_close(handle)) {
            request->umount.pending_closes++;

            chimera_vfs_close(thread,
                              handle->vfs_module,
                              handle->fh,
                              handle->fh_len,
                              handle->vfs_private,
                              handle->fh_hash,
                              chimera_vfs_umount_close_callback,
                              request);
        }

        /* purge_by_mount took the handle out of the cache but left the struct
         * to us, as defer_close does for the close thread. */
        chimera_vfs_file_state_release(handle->file_state);

        free(handle);
    }

    return referenced;
} /* chimera_vfs_umount_sweep_cache */


/* Name the handles that keep an umount from completing: walk both caches and
 * log each still-referenced handle on the mount, with the identity a reader
 * needs to find the holder.  Diagnostic only -- by the time this runs the
 * umount has already given up, and "N handle(s) still open" with no identity
 * cannot be debugged from the log alone. */
static void
chimera_vfs_umount_dump_referenced(
    struct chimera_vfs       *vfs,
    struct chimera_vfs_mount *mount)
{
    struct vfs_open_cache *caches[2];
    const char            *names[2] = { "file", "path" };

    caches[0] = vfs->vfs_open_file_cache;
    caches[1] = vfs->vfs_open_path_cache;

    for (int c = 0; c < 2; c++) {
        struct vfs_open_cache *cache = caches[c];

        for (unsigned int i = 0; i < cache->num_shards; i++) {
            struct vfs_open_cache_shard    *shard = &cache->shards[i];
            struct chimera_vfs_open_handle *handle;

            evpl_mutex_lock(&shard->lock);
            for (handle = shard->handles; handle;
                 handle = handle->bucket_next) {
                char fhhex[CHIMERA_VFS_FH_SIZE * 2 + 1];

                if (memcmp(handle->fh, mount->root_fh,
                           CHIMERA_VFS_MOUNT_ID_SIZE) != 0 ||
                    !handle->opencnt) {
                    continue;
                }
                format_hex(fhhex, sizeof(fhhex), handle->fh, handle->fh_len);
                chimera_vfs_error(
                    "umount %s: still-open handle fh %s (%s cache, "
                    "opencnt %u, access_mode %u, cred_hash %llx)",
                    mount->path, fhhex, names[c], handle->opencnt,
                    handle->access_mode,
                    (unsigned long long) handle->cred_hash);
            }
            evpl_mutex_unlock(&shard->lock);
        }
    }
} /* chimera_vfs_umount_dump_referenced */

static struct chimera_vfs_umount_wait *
chimera_vfs_umount_wait_get(struct chimera_vfs_request *request)
{
    struct chimera_vfs_umount_wait *wait = request->umount.wait;

    if (!wait) {
        wait                 = calloc(1, sizeof(*wait));
        wait->request        = request;
        wait->started_ticks  = chimera_vfs_now_ticks();
        request->umount.wait = wait;
    }

    return wait;
} /* chimera_vfs_umount_wait_get */

/* Back on the umount's own thread with the close thread's answer. */
static void
chimera_vfs_umount_close_thread_answer(void *private_data)
{
    struct chimera_vfs_umount_wait *wait    = private_data;
    struct chimera_vfs_request     *request = wait->request;
    struct chimera_vfs             *vfs     = request->thread->vfs;
    uint64_t                        left    = wait->closes + wait->claims;
    uint64_t                        limit_us;

    wait->asked = 0;

    if (left == 0 && !wait->busy) {
        wait->clear = 1;
        /* Should somebody still hold a handle, that wait starts now. */
        wait->started_ticks  = chimera_vfs_now_ticks();
        wait->waited_us      = 0;
        wait->progress_ticks = 0;
        chimera_vfs_umount_progress(request);
        return;
    }

    /* Less than at the last look, not less than ever: more can have come since
     * the least there was, and getting through that is progress as well. */
    if (!wait->progress_ticks || left < wait->last_left || wait->moved != wait->last_moved) {
        wait->progress_ticks = chimera_vfs_now_ticks();
    }
    wait->last_left  = left;
    wait->last_moved = wait->moved;

    limit_us = vfs->umount_timeout_us > CHIMERA_VFS_UMOUNT_CLOSE_THREAD_US ?
        vfs->umount_timeout_us : CHIMERA_VFS_UMOUNT_CLOSE_THREAD_US;

    if (chimera_vfs_elapsed_ns(wait->progress_ticks) / 1000 < limit_us) {
        evpl_add_oneshot_timer(request->thread->evpl, &wait->timer,
                               chimera_vfs_umount_wait_timer,
                               CHIMERA_VFS_UMOUNT_CLOSE_THREAD_POLL_US);
        return;
    }

    if (wait->closes || wait->busy) {
        /* The backend still has files of this mount open. */
        chimera_vfs_error("umount %s: giving up with %lu close(s) unfinished and no progress for "
                          "%lu ms -- the mount stays registered and callers will see EBUSY",
                          request->umount.mount->path, (unsigned long) wait->closes,
                          (unsigned long) (limit_us / 1000));
        chimera_vfs_umount_wait_stop(request);
        chimera_vfs_umount_abandon(request);
        return;
    }

    /* A backend that no longer takes or answers claim requests must not keep the
     * mount. */
    chimera_vfs_error("umount %s: going on with %lu claim request(s) unfinished and no progress "
                      "for %lu ms -- the backend may still hold what they are about",
                      request->umount.mount->path, (unsigned long) wait->claims,
                      (unsigned long) (limit_us / 1000));
    wait->clear  = 1;
    wait->forced = 1;
    chimera_vfs_umount_progress(request);
} /* chimera_vfs_umount_close_thread_answer */

/* On the close thread: count what it still has for the mount, queued or on its
 * way to the backend.  When there is nothing, have the tokens of the mount's
 * files that nobody uses given back, which can make some. */
static void
chimera_vfs_umount_close_thread_ask(void *private_data)
{
    struct chimera_vfs_umount_wait   *wait     = private_data;
    struct chimera_vfs_thread        *umounter = wait->request->thread;
    struct chimera_vfs               *vfs      = umounter->vfs;
    struct chimera_vfs_close_thread  *ct       = &vfs->close_thread;
    const uint8_t                    *mount_id = wait->request->umount.mount->root_fh;
    const struct chimera_vfs_request *r;

    if (vfs->vfs_state) {
        chimera_vfs_claim_backend_watch(vfs->vfs_state, &wait->watch, mount_id);
        /* On every ask: a release that was in flight at the first one and fails
         * after it gets its extra attempt too, and one that fails again after
         * that does not hold the umount. */
        chimera_vfs_claim_backend_share_hurry(vfs->vfs_state, &wait->watch);
    }

    wait->moved  = 0;
    wait->claims = chimera_vfs_claim_backend_mount_work(vfs->vfs_state, mount_id, &wait->moved);
    wait->closes = chimera_vfs_unlinked_mount_work(ct, mount_id, &wait->moved);
    wait->busy   = ct->taking || chimera_vfs_claim_backend_busy(vfs->vfs_state);

    for (r = ct->vfs_thread->active_requests; r; r = r->active_next) {
        if (r->fh_len < CHIMERA_VFS_MOUNT_ID_SIZE ||
            memcmp(r->fh, mount_id, CHIMERA_VFS_MOUNT_ID_SIZE) != 0) {
            continue;
        }

        /* An acquire counts as well: the backend's UMOUNT must not overtake it,
         * and what it is granted has to be given back while the mount is there. */
        wait->claims += r->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE ||
            r->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE;
        wait->closes += r->opcode == CHIMERA_VFS_OP_CLOSE;
    }

    if (!wait->claims && !wait->closes && !wait->busy) {
        chimera_vfs_state_give_back_mount(vfs->vfs_state, mount_id);
        wait->claims = chimera_vfs_claim_backend_mount_work(vfs->vfs_state, mount_id, &wait->moved);
    }

    wait->call.fn = chimera_vfs_umount_close_thread_answer;
    chimera_vfs_thread_call_post(umounter, &wait->call);
} /* chimera_vfs_umount_close_thread_ask */

/*
 * Whether to hold the umount for work that the close thread still has for the
 * mount: closes of handles that it took out of the cache, those of unlinked files
 * included, and claim requests, whether they wait for room in the module's window
 * or the backend has not answered them.  The mount has to be there when they are
 * sent, and the backend's UMOUNT must not overtake them: that would let an NFSv4
 * DESTROY_CLIENTID pass this client's own CLOSEs.  Only the close thread can see
 * all of it, so it is asked, and the umount goes on when it has answered.
 */
static int
chimera_vfs_umount_close_thread_wait(struct chimera_vfs_request *request)
{
    struct chimera_vfs             *vfs  = request->thread->vfs;
    struct chimera_vfs_umount_wait *wait = request->umount.wait;

    if ((wait && wait->clear) || !vfs->close_thread.vfs_thread) {
        return 0;
    }

    wait = chimera_vfs_umount_wait_get(request);

    if (!wait->asked) {
        wait->asked             = 1;
        wait->call.fn           = chimera_vfs_umount_close_thread_ask;
        wait->call.private_data = wait;
        chimera_vfs_thread_call_post(vfs->close_thread.vfs_thread, &wait->call);
    }

    return 1;
} /* chimera_vfs_umount_close_thread_wait */

/*
 * Drive the umount forward: sweep both caches, and finish once nothing on the
 * mount remains.  Re-entered from a close completion or the poll timer, so it
 * is written to be safe to call repeatedly.
 */
static void
chimera_vfs_umount_progress(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread      *thread = request->thread;
    struct chimera_vfs             *vfs    = thread->vfs;
    struct chimera_vfs_umount_wait *wait;
    uint64_t                        referenced;

    /* A reference the holder agreed to give back must not keep the mount: ask
     * for it before waiting on anything.  Each is asked at most once, so this
     * is cheap to repeat on every pass. */
    chimera_vfs_unlinked_recall_mount(vfs, request->umount.mount->root_fh);

    /* Held across the sweeps so a close completing inline cannot finish the
     * umount while handles are still being issued. */
    request->umount.pending_closes++;

    referenced  = chimera_vfs_umount_sweep_cache(request, vfs->vfs_open_file_cache);
    referenced += chimera_vfs_umount_sweep_cache(request, vfs->vfs_open_path_cache);

    request->umount.pending_closes--;

    if (request->umount.pending_closes) {
        /* Closes still in flight; their completion re-enters here, so no
         * timer is armed against them.  The timeout below bounds the wait on
         * references we do not own, which is the case that arises in normal
         * operation.  It deliberately does not bound this one: a close that
         * never completes is a backend that still owns this request, and
         * giving up on it would free memory the backend is about to touch.
         * chimera_vfs_close always runs its callback, including inline when
         * it cannot allocate, so the only way to stay here is that bug. */
        return;
    }

    if (referenced == 0) {
        /* The cache is clear of this mount, but that is not the same as the mount
         * being quiet: the close thread takes a handle out of the cache before it
         * closes it, and has claim requests of its own.  No handle can come back,
         * because nothing is opened on a mount that is going away. */
        if (chimera_vfs_umount_close_thread_wait(request)) {
            return;
        }

        /* Another thread can have queued something for the mount since the close
         * thread looked: then it is asked again. */
        wait = request->umount.wait;

        if (!wait || wait->forced || !vfs->vfs_state) {
            chimera_vfs_umount_unlink(request);
        } else if (!chimera_vfs_claim_backend_if_no_news(vfs->vfs_state, &wait->watch,
                                                         chimera_vfs_umount_unlink, request)) {
            wait->clear = 0;
            chimera_vfs_umount_close_thread_wait(request);
            return;
        }

        chimera_vfs_umount_wait_stop(request);
        chimera_vfs_umount_dispatch(request);
        return;
    }

    /* Someone else still holds a handle.  Wait for them to drop it.
     *
     * Note what reaching here means: the sweeps above already pulled every
     * *unreferenced* handle off pending_close and dispatched its close, so a
     * non-zero count is handles with opencnt > 0 -- genuinely still open by
     * someone.  Waiting cannot help unless that someone is about to close
     * them, so say so rather than silently polling: a caller that unmounts
     * after closing its own opens is looking at a leak. */
    wait = request->umount.wait;

    if (!wait) {
        chimera_vfs_info(
            "umount %s: %lu handle(s) still open after purging the cache; "
            "waiting up to %lu ms for the holder(s) to close them",
            request->umount.mount->path, referenced,
            vfs->umount_timeout_us / 1000);
        wait = chimera_vfs_umount_wait_get(request);
    } else if (wait->waited_us >= vfs->umount_timeout_us) {
        chimera_vfs_error(
            "umount %s: giving up with %lu handle(s) still open after %lu ms "
            "-- the mount stays registered and callers will see EBUSY",
            request->umount.mount->path, referenced,
            wait->waited_us / 1000);
        chimera_vfs_umount_dump_referenced(vfs, request->umount.mount);
        chimera_vfs_umount_wait_stop(request);
        chimera_vfs_umount_abandon(request);
        return;
    }

    /* What the close thread said before is out of date by the time they do. */
    wait->clear = 0;

    /* One-shot rather than periodic: evpl takes a one-shot out of the timer
     * set before running its callback, so the callback below is free to end
     * the wait and release this struct.  A periodic timer is re-armed after
     * the callback returns, which would be a use-after-free. */
    evpl_add_oneshot_timer(thread->evpl, &wait->timer,
                           chimera_vfs_umount_wait_timer,
                           CHIMERA_VFS_UMOUNT_POLL_US);
} /* chimera_vfs_umount_progress */

SYMBOL_EXPORT void
chimera_vfs_umount(
    struct chimera_vfs_thread     *thread,
    const struct chimera_vfs_cred *cred,
    const char                    *mount_path,
    chimera_vfs_umount_callback_t  callback,
    void                          *private_data)
{
    struct chimera_vfs         *vfs = thread->vfs;
    struct chimera_vfs_mount   *mount;
    struct chimera_vfs_request *request;
    char                        path[CHIMERA_VFS_PATH_MAX];
    int                         pathlen;

    pathlen = chimera_vfs_mount_path_normalize(mount_path, path, sizeof(path));

    if (pathlen < 0) {
        callback(thread, CHIMERA_VFS_EINVAL, private_data);
        return;
    }

    mount = chimera_vfs_mount_table_find_exact(vfs->mount_table, path, pathlen);

    if (!mount) {
        callback(thread, CHIMERA_VFS_ENOENT, private_data);
        return;
    }

    /* The built-in rootfs is not a mount anyone placed, and stays. */
    if (mount->builtin) {
        callback(thread, CHIMERA_VFS_EBUSY, private_data);
        return;
    }

    /* As on Linux, a filesystem holding another mount's mount point stays
     * until that mount is gone. */
    if (chimera_vfs_mount_table_has_submounts(vfs->mount_table, mount)) {
        callback(thread, CHIMERA_VFS_EBUSY, private_data);
        return;
    }

    if (mount->unmounting) {
        callback(thread, CHIMERA_VFS_EBUSY, private_data);
        return;
    }

    /* Claim the mount before counting, so the count can only fall afterwards.
     * Counting first would let an open land in between and leave a handle
     * referencing a mount that is already on its way out. */
    mount->unmounting = 1;

    /* The mount stays in the table until the drain below finishes.
     * chimera_vfs_get_module now refuses it, so nothing new routes here, but
     * the umount and its closes carry their module explicitly and proceed. */
    request = chimera_vfs_request_alloc_with_module(thread, cred,
                                                    mount->root_fh, mount->root_fh_len,
                                                    chimera_vfs_hash(mount->root_fh, mount->root_fh_len),
                                                    mount->module);

    if (CHIMERA_VFS_IS_ERR(request)) {
        mount->unmounting = 0;
        callback(thread, CHIMERA_VFS_PTR_ERR(request), private_data);
        return;
    }

    request->opcode               = CHIMERA_VFS_OP_UMOUNT;
    request->complete             = chimera_vfs_umount_complete;
    request->umount.mount         = mount;
    request->umount.mount_private = mount->mount_private;
    request->proto_callback       = callback;
    request->proto_private_data   = private_data;

    request->umount.pending_closes = 0;
    request->umount.wait           = NULL;

    chimera_vfs_umount_progress(request);

} /* chimera_vfs_umount */