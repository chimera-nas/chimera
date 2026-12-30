// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/export.h"

#include <stdlib.h>
#include <time.h>
#ifdef _WIN32
#include "common/platform.h"
#else // ifdef _WIN32
#include <unistd.h>
#endif // ifdef _WIN32
#include "common/thread.h"
#include <xxhash.h>
#include <uthash.h>
#include <utlist.h>

#include "vfs/vfs.h"
#include "vfs/sdk/vfs_fh.h"
#include "vfs/sdk/vfs_acl.h"
#include "vfs/vfs_mount_table.h"
#include "vfs/vfs_acl_windows.h"
#include "common/logging.h"
#include "common/misc.h"
#include "metrics/metrics.h"
#include "vfs/vfs_dump.h"

/* Default period between close-thread cache sweeps (open-path/open-file
 * cache LRU tick + NFSv4 idle-state reap). Every wake the timer walks the
 * caches unconditionally, so on an otherwise idle pod this is the dominant
 * source of baseline CPU (~180m/pod at 100ms). 1s keeps the deferred-close
 * / idle-state reap latency well inside a typical NFS lease/DRC window
 * while cutting idle CPU by ~10x. Callers who need aggressive close
 * reclamation can override via the CHIMERA_CLOSE_SWEEP_INTERVAL_MS env
 * var (units: milliseconds; clamped to [10, 60000]). */
#define CHIMERA_CLOSE_SWEEP_INTERVAL_US_DEFAULT 1000000UL

/* Default number of requests the close thread keeps outstanding to one module
 * (see max_inflight_closes in vfs_module.h).  Large enough that modules whose
 * requests complete quickly or inline never notice it.  Overridable for the modules that do not set their
 * own value with the CHIMERA_CLOSE_SWEEP_MAX_INFLIGHT environment variable
 * (a number from 1 to 1000000; any other value is logged and ignored). */
#define CHIMERA_VFS_CLOSE_WINDOW_DEFAULT        1024U

/* The close window that applies to a module: its max_inflight_closes when set,
 * else the default above (or its environment override). */
SYMBOL_EXPORT uint32_t
chimera_vfs_close_window(
    const struct chimera_vfs_module *module);

/* The module's slot in the close thread's windows, set up on first use.  Only
 * for the close thread's own vfs thread. */
SYMBOL_EXPORT struct chimera_vfs_close_slot *
chimera_vfs_close_slot_get(
    struct chimera_vfs_thread       *thread,
    const struct chimera_vfs_module *module);

/* Whether the slot has room for one more request of the class. */
SYMBOL_EXPORT int
chimera_vfs_close_slot_room(
    const struct chimera_vfs_close_slot *slot,
    enum chimera_vfs_window_class        klass);

/* One request of the class is over: it leaves the count, and the doorbell is
 * rung if something waits for the room that is now free. */
SYMBOL_EXPORT void
chimera_vfs_close_slot_done(
    struct chimera_vfs_close_slot *slot,
    enum chimera_vfs_window_class  klass);

/* Count a claim request of the close thread that is about to reach its module.
 * chimera_vfs_request_free() takes it out again. */
SYMBOL_EXPORT void
chimera_vfs_close_slot_count(
    struct chimera_vfs_request *request);

#ifndef container_of
#define container_of(ptr, type, member) ({            \
        typeof(((type *) 0)->member) * __mptr = (ptr); \
        (type *) ((char *) __mptr - offsetof(type, member)); })
#endif // ifndef container_of

/* Canonical access bits an open with the given flags requires against
 * the target file. */
static inline uint32_t
chimera_vfs_open_required_access(unsigned int flags)
{
    uint32_t required = 0;

    /* Access intent is signalled positively: O_RDONLY -> READ_ONLY,
     * O_WRONLY -> WRITE_ONLY, O_RDWR -> both.  A raw open with neither bit
     * (e.g. an O_PATH-style handle open) requests no data access and is not
     * gated. */
    if (flags & CHIMERA_VFS_OPEN_READ_ONLY) {
        required |= CHIMERA_ACE_READ_DATA;
    }
    if (flags & CHIMERA_VFS_OPEN_WRITE_ONLY) {
        required |= CHIMERA_ACE_WRITE_DATA;
    }
    if (flags & CHIMERA_VFS_OPEN_TRUNCATE) {
        required |= CHIMERA_ACE_WRITE_DATA;
    }
    return required;
} /* chimera_vfs_open_required_access */

/* Record an open-time effective-access grant on a handle.  POSIX (and the
 * NFSv4/SMB stateful-open models) bind I/O rights when the file is opened;
 * the I/O paths consult granted_access instead of re-deriving from the
 * file's current mode, so later chmods do not revoke existing descriptors.
 * The open cache shards handles by (fh, access_mode, cred_hash), so grants
 * from same-credential opens of one file share a handle: union them --
 * a successful open never narrows what an earlier open of the same handle
 * legitimately obtained. */
static inline void
chimera_vfs_handle_stamp_access(
    struct chimera_vfs_open_handle *handle,
    uint32_t                        granted)
{
    if (handle->granted_valid) {
        handle->granted_access |= granted;
    } else {
        handle->granted_access = granted;
        handle->granted_valid  = 1;
    }
    /* Every caller of this helper stamps at open time; the grant binds to
     * the handle (see granted_bound in vfs_request.h). */
    handle->granted_bound = 1;
} /* chimera_vfs_handle_stamp_access */

/* chimera_vfs_debug/info/error/fatal/abort and the *_if variants come from
 * sdk/vfs_log.h (via vfs.h): they are part of the module-facing SDK. */

/* ERR_PTR style error handling for request allocation */
#define CHIMERA_VFS_MAX_ERRNO 4095
#define CHIMERA_VFS_ERR_PTR(err) ((void *) (-(intptr_t) (err)))
#define CHIMERA_VFS_PTR_ERR(ptr) ((int) (-(intptr_t) (ptr)))
#define CHIMERA_VFS_IS_ERR(ptr)  ((uintptr_t) (ptr) > (uintptr_t) -(intptr_t) CHIMERA_VFS_MAX_ERRNO)

/* Parse a comma-separated key[=value] options string into mount_options,
 * copying keys/values into the caller's buffer.  Shared by the mount and
 * mkfs paths.  Defined in vfs_proc_mount.c. */
int
chimera_vfs_parse_mount_options(
    const char                       *options,
    struct chimera_vfs_mount_options *mount_options,
    char                             *buffer,
    int                               buffer_size,
    char                             *errbuf,
    size_t                            errbuf_len);

/* Structure for readdir entries stored in bounce buffer */
struct chimera_vfs_readdir_entry {
    uint64_t                 inum;
    uint64_t                 cookie;
    uint32_t                 namelen;
    uint32_t                 extra_size;
    struct chimera_vfs_attrs attrs;
    /* Name follows immediately after this struct, padded to 8; then
     * extra_size bytes of out-of-line attrs (ACL, owner SID, group SID, each
     * padded to 8) that attrs' pointers refer to */
};

/* chimera_vfs_hash comes from sdk/vfs_utils.h (via vfs.h): it is part of
 * the module-facing SDK, compiled in vfs_sdk_utils.c. */

static inline struct chimera_vfs_find_result *
chimera_vfs_find_result_alloc(struct chimera_vfs_thread *thread)
{
    struct chimera_vfs_find_result *result;

    if (thread->free_find_results) {
        result = thread->free_find_results;
        LL_DELETE(thread->free_find_results, result);
    } else {
        result = calloc(1, sizeof(struct chimera_vfs_find_result));
    }

    return result;
} /* chimera_vfs_find_result_alloc */

static inline void
chimera_vfs_find_result_free(
    struct chimera_vfs_thread      *thread,
    struct chimera_vfs_find_result *result)
{
    LL_PREPEND(thread->free_find_results, result);
} /* chimera_vfs_find_result_free */

/*
 * Resolve the mount that owns `fh` into the two things a request needs from
 * it: the module to route to, and the backend's mount_private for the named
 * filesystem the handle belongs to.
 *
 * Both are read under the RCU read lock and copied out.  The mount itself is
 * deliberately not returned: umount frees it, so a caller holding the pointer
 * past the read-side critical section would be reading freed memory.
 *
 * `gated` separates the two questions the callers ask.  Routing is gated: a
 * mount that umount has claimed must not accept new work.  Filesystem
 * resolution is not, because umount's own closes run against exactly such a
 * mount and still have to find the filesystem their handle belongs to.
 */
void
chimera_vfs_mount_retire(
    struct chimera_vfs       *vfs,
    struct chimera_vfs_mount *mount);

static inline struct chimera_vfs_module *
chimera_vfs_resolve_mount(
    struct chimera_vfs_thread *thread,
    const void                *fh,
    int                        fhlen,
    int                        gated,
    void                     **r_mount_private)
{
    struct chimera_vfs        *vfs = thread->vfs;
    struct chimera_vfs_mount  *mount;
    struct chimera_vfs_module *module;

    if (r_mount_private) {
        *r_mount_private = NULL;
    }

    /*
     * Reject implausible handle lengths before they reach any sink.  The lower
     * bound guarantees a mount-id prefix to route on; the upper bound is the
     * security-critical half: a valid chimera handle never exceeds
     * CHIMERA_VFS_FH_SIZE, but the NFS3/NFS4 XDR decoders do not enforce the
     * wire `opaque<>` bound (see nfs3_attr.h), so an oversized handle would
     * otherwise be memcpy'd into the fixed CHIMERA_VFS_FH_SIZE handle buffers
     * (e.g. vfs_proc_open_fh.c, vfs_open_cache.h, vfs_state.c) and overflow
     * them.  This is the common chokepoint every fh-routed op funnels through,
     * so bounding here protects all of them; callers already treat a NULL
     * module as ESTALE/BADHANDLE.
     */
    if (fhlen < CHIMERA_VFS_MOUNT_ID_SIZE || fhlen > CHIMERA_VFS_FH_SIZE) {
        return NULL;
    }

    chimera_rcu_read_lock(&vfs->mount_table->rcu);

    mount = chimera_vfs_mount_table_lookup(vfs->mount_table, fh);

    if (mount) {
        if (r_mount_private) {
            *r_mount_private = mount->mount_private;
        }
        module = (gated && mount->unmounting) ? NULL : mount->module;
    } else {
        module = NULL;
    }

    chimera_rcu_read_unlock(&vfs->mount_table->rcu);

    return module;
} /* chimera_vfs_resolve_mount */

static inline struct chimera_vfs_module *
chimera_vfs_get_module(
    struct chimera_vfs_thread *thread,
    const void                *fh,
    int                        fhlen)
{
    return chimera_vfs_resolve_mount(thread, fh, fhlen, 1, NULL);
} /* chimera_vfs_get_module */

/* The capability a claim klass is addressed to. */
static inline uint64_t
chimera_vfs_claim_klass_cap(uint8_t klass)
{
    switch (klass) {
        case CHIMERA_VFS_CLAIM_KLASS_RANGE:
            return CHIMERA_VFS_CAP_CLAIM_RANGE;
        case CHIMERA_VFS_CLAIM_KLASS_RECORD:
            return CHIMERA_VFS_CAP_CLAIM_RECORD;
        case CHIMERA_VFS_CLAIM_KLASS_SHARE:
            return CHIMERA_VFS_CAP_CLAIM_SHARE;
        default:
            return CHIMERA_VFS_CAP_CLAIM_AGGREGATE;
    } // switch
} /* chimera_vfs_claim_klass_cap */

/* Does a request of this klass carry the claim session fields? */
static inline bool
chimera_vfs_claim_klass_has_session(uint8_t klass)
{
    return klass == CHIMERA_VFS_CLAIM_KLASS_RANGE ||
           klass == CHIMERA_VFS_CLAIM_KLASS_RECORD ||
           klass == CHIMERA_VFS_CLAIM_KLASS_SHARE;
} /* chimera_vfs_claim_klass_has_session */

/* True when the mount that owns `fh` is served by a path-only module (no
 * persistent file handles -- see chimera_vfs_module_is_path_only). */
static inline int
chimera_vfs_fh_is_path_only(
    struct chimera_vfs_thread *thread,
    const void                *fh,
    int                        fhlen)
{
    struct chimera_vfs_module *module = chimera_vfs_get_module(thread, fh, fhlen);

    return module && chimera_vfs_module_is_path_only(module);
} /* chimera_vfs_fh_is_path_only */

/*
 * Routing decision for an fh-routed KV operation (handle-state put on open,
 * delete_key_at, search_keys_at).
 *
 *   - If the backend serving `fh` implements KV natively (CHIMERA_VFS_CAP_KV,
 *     e.g. cairn/diskfs), the op is dispatched to that backend and the record
 *     is stored co-located with the file (no key transformation).
 *
 *   - Otherwise the op is dispatched to the configured default KV module, and
 *     keys are namespaced with a single leading byte equal to the source
 *     backend's fh_magic.  Because every handle on a backend shares one
 *     fh_magic, the open/delete/search paths agree on the namespace, and keys
 *     from different backends can never collide in the shared default KV.
 */
struct chimera_vfs_kv_route {
    struct chimera_vfs_module *module;   /* where the op is dispatched          */
    int                        fallback; /* 1 = default KV w/ ns prefix; 0 = native */
    uint8_t                    ns;       /* namespace byte (source fh_magic)    */
};

static inline void
chimera_vfs_kv_route_fh(
    struct chimera_vfs_thread   *thread,
    const void                  *fh,
    int                          fhlen,
    struct chimera_vfs_kv_route *route)
{
    struct chimera_vfs_module *module = chimera_vfs_get_module(thread, fh, fhlen);

    if (module && (module->capabilities & CHIMERA_VFS_CAP_KV)) {
        route->module   = module;
        route->fallback = 0;
        route->ns       = 0;
    } else {
        route->module   = thread->vfs->kv_module;
        route->fallback = 1;
        route->ns       = module ? module->fh_magic : (uint8_t) CHIMERA_VFS_FH_MAGIC_ROOT;
    }
} /* chimera_vfs_kv_route_fh */

/*
 * Take a request off the thread's free list purely as storage for a gated
 * operation's resume context (the `gate` arm of chimera_vfs_request).
 *
 * This deliberately bypasses chimera_vfs_request_alloc_common: a gate-scratch
 * request is never dispatched, so it wants none of the per-operation
 * accounting -- no opcode, no module or capability check, no trace span, no
 * latency stopwatch, and no place on thread->active_requests (where it would
 * show up as an operation in flight that no backend is working on).  It is
 * bookkeeping-free storage that happens to be pooled, which is the whole
 * point: a gated operation now allocates nothing.
 *
 * Alloc and free must run on the same thread, which they do: the free list is
 * per-thread and unlocked, and a gate's completion is delivered on the thread
 * that started it (chimera_vfs_process_completion drains onto the owning
 * thread), exactly as chimera_vfs_request_free already relies on.
 *
 * Returns the scratch area itself; chimera_vfs_gate_scratch_free() recovers
 * the request from it.
 */
static inline void *
chimera_vfs_gate_scratch_alloc(struct chimera_vfs_thread *thread)
{
    struct chimera_vfs_request *request;

    if (thread->free_requests) {
        request = thread->free_requests;
        LL_DELETE(thread->free_requests, request);
    } else {
        request              = calloc(1, sizeof(struct chimera_vfs_request));
        request->thread      = thread;
        request->plugin_data = malloc(CHIMERA_VFS_PLUGIN_DATA_SIZE);
    }

    return request->gate.data;
} /* chimera_vfs_gate_scratch_alloc */

static inline void
chimera_vfs_gate_scratch_free(
    struct chimera_vfs_thread *thread,
    void                      *scratch)
{
    struct chimera_vfs_request *request;

    request = container_of(scratch, struct chimera_vfs_request, gate.data);

    LL_PREPEND(thread->free_requests, request);
} /* chimera_vfs_gate_scratch_free */

/*
 * Common request allocation helper with capability enforcement.
 * Returns ERR_PTR on failure:
 *   - CHIMERA_VFS_ESTALE if module is NULL
 *   - CHIMERA_VFS_ENOTSUP if module lacks required capability
 */
static inline struct chimera_vfs_request *
chimera_vfs_request_alloc_common(
    struct chimera_vfs_thread     *thread,
    const struct chimera_vfs_cred *cred,
    struct chimera_vfs_module     *module,
    void                          *mount_private,
    const void                    *fh,
    int                            fhlen,
    uint64_t                       fh_hash,
    uint64_t                       required_cap)
{
    struct chimera_vfs_request *request;

    if (!module) {
        return CHIMERA_VFS_ERR_PTR(CHIMERA_VFS_ESTALE);
    }

    if (!(module->capabilities & required_cap)) {
        return CHIMERA_VFS_ERR_PTR(CHIMERA_VFS_ENOTSUP);
    }

    if (thread->free_requests) {
        request = thread->free_requests;
        LL_DELETE(thread->free_requests, request);
    } else {
        request              = calloc(1, sizeof(struct chimera_vfs_request));
        request->thread      = thread;
        request->plugin_data = malloc(CHIMERA_VFS_PLUGIN_DATA_SIZE);
    }
    request->status        = CHIMERA_VFS_UNSET;
    request->cred          = cred;
    request->module        = module;
    request->mount_private = mount_private;

    /* Reset implicit-lease mediation state: requests are pooled and not
     * fully memset on reuse, so a prior op's owner/pin must not leak in. */
    request->io_owner_valid       = 0;
    request->io_sync_wait         = 0;
    request->notify_gate          = NULL;
    request->notify_gate_wrapped  = 0;
    request->notify_gate_resume   = 0;
    request->window_class         = 0;
    request->io_recall_all        = 0;
    request->io_recall_flush_only = 0;
    request->io_recall_single     = 0;
    request->io_recall_retain     = 0;
    request->io_sync_write        = 0;
    request->io_next              = NULL;
    request->io_lease_file        = NULL;
    request->io_handle            = NULL;
    request->io_owns_lease_ref    = 0;
    request->io_cover_need        = 0;
    request->io_want_need         = 0;
    request->io_cover_hold        = 0;
    request->io_cover_bound_ms    = 0;
    request->io_cover_park_ticks  = 0;
    request->io_cover_mode        = 0;
    request->io_cover_file        = NULL;
    request->io_pnfs_backing      = NULL;

    /* Likewise the windows-identity ACL wrapper state (unwrapped, no
     * set_attr to hand back, nothing outstanding). */
    memset(&request->acl_windows, 0, sizeof(request->acl_windows));

    if (fh && fhlen > 0) {
        memcpy(request->fh, fh, fhlen);
    }
    request->fh_len      = fhlen;
    request->fh_hash     = fh_hash;
    request->active_prev = NULL;
    request->active_next = NULL;

    prometheus_stopwatch_start(&request->start_time);

    request->wait_reason   = NULL;
    request->wait_since_ns = 0;
    request->wait_arg0     = 0;
    request->wait_arg1     = 0;
    request->wait_arg2     = 0;

    /* Start this op's trace span as a child of the protocol span that issued it
     * (thread->otel_parent, set synchronously just before this call).  Capture
     * the parent pointer for sibling propagation (see chimera_vfs_complete), then
     * consume thread->otel_parent so a follow-up op that forgot to set one drops
     * its span rather than misattributing it.  ~free when not recording. */
    request->otel_parent = thread->otel_parent;
    otel_span_start_child(&request->otel, NULL, OTEL_SPAN_INTERNAL,
                          request->otel_parent);
    thread->otel_parent = NULL;

    thread->num_active_requests++;
    DL_APPEND2(thread->active_requests, request, active_prev, active_next);

    return request;
} /* chimera_vfs_request_alloc_common */

static inline struct chimera_vfs_request *
chimera_vfs_request_alloc_by_hash(
    struct chimera_vfs_thread     *thread,
    const struct chimera_vfs_cred *cred,
    const void                    *fh,
    int                            fhlen,
    uint64_t                       fh_hash)
{
    void                      *mount_private;
    struct chimera_vfs_module *module = chimera_vfs_resolve_mount(thread, fh, fhlen, 1,
                                                                  &mount_private);

    return chimera_vfs_request_alloc_common(thread, cred, module, mount_private,
                                            fh, fhlen, fh_hash, CHIMERA_VFS_CAP_FS);
} /* chimera_vfs_request_alloc_by_hash */


static inline struct chimera_vfs_request *
chimera_vfs_request_alloc_anon(
    struct chimera_vfs_thread     *thread,
    const struct chimera_vfs_cred *cred,
    const void                    *fh,
    int                            fhlen,
    uint64_t                       fh_key)
{
    uint64_t fh_hash = chimera_vfs_hash(&fh_key, sizeof(fh_key));

    return chimera_vfs_request_alloc_by_hash(thread, cred, fh, fhlen, fh_hash);
} /* chimera_vfs_request_alloc_by_hash */

static inline struct chimera_vfs_request *
chimera_vfs_request_alloc(
    struct chimera_vfs_thread     *thread,
    const struct chimera_vfs_cred *cred,
    const void                    *fh,
    int                            fhlen)
{
    uint64_t fh_hash = chimera_vfs_hash(fh, fhlen);

    return chimera_vfs_request_alloc_by_hash(thread, cred, fh, fhlen, fh_hash);
} /* chimera_vfs_request_alloc */

static inline struct chimera_vfs_request *
chimera_vfs_request_alloc_by_handle(
    struct chimera_vfs_thread      *thread,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *handle)
{
    return chimera_vfs_request_alloc_by_hash(thread, cred, handle->fh, handle->fh_len, handle->fh_hash);
} /* chimera_vfs_request_alloc_by_handle */

/*
 * Allocate a request with a pre-determined module (no mount table lookup).
 * Use this when the module is already known, e.g., from an open handle.
 */
static inline struct chimera_vfs_request *
chimera_vfs_request_alloc_with_module(
    struct chimera_vfs_thread     *thread,
    const struct chimera_vfs_cred *cred,
    const void                    *fh,
    int                            fhlen,
    uint64_t                       fh_hash,
    struct chimera_vfs_module     *module)
{
    void *mount_private;

    /* The caller already knows the module, but the backend still needs to be
     * told which of its filesystems the handle belongs to.  Resolved ungated:
     * this path carries umount's own closes, whose mount is by definition
     * claimed, and refusing them would strand the state they release. */
    chimera_vfs_resolve_mount(thread, fh, fhlen, 0, &mount_private);

    return chimera_vfs_request_alloc_common(thread, cred, module, mount_private,
                                            fh, fhlen, fh_hash, CHIMERA_VFS_CAP_FS);
} /* chimera_vfs_request_alloc_with_module */

/*
 * Allocate a request for KV operations.
 * Uses the pre-configured kv_module instead of looking up by FH.
 * The key is hashed to determine the delegation thread for blocking modules.
 */
static inline struct chimera_vfs_request *
chimera_vfs_request_alloc_kv(
    struct chimera_vfs_thread *thread,
    const void                *key,
    uint32_t                   key_len)
{
    struct chimera_vfs *vfs      = thread->vfs;
    uint64_t            key_hash = chimera_vfs_hash(key, key_len);

    return chimera_vfs_request_alloc_common(thread, NULL, vfs->kv_module, NULL,
                                            NULL, 0, key_hash, CHIMERA_VFS_CAP_KV);
} /* chimera_vfs_request_alloc_kv */

static inline struct chimera_vfs_open_handle *
chimera_vfs_synth_handle_alloc(struct chimera_vfs_thread *thread)
{
    struct chimera_vfs_open_handle *handle;

    if (thread->free_synth_handles) {
        handle = thread->free_synth_handles;
        LL_DELETE(thread->free_synth_handles, handle);
    } else {
        handle           = calloc(1, sizeof(struct chimera_vfs_open_handle));
        handle->cache_id = CHIMERA_VFS_OPEN_ID_SYNTHETIC;
    }
    handle->granted_valid = 0;
    return handle;
} /* chimera_vfs_synth_handle_alloc */

static inline void
chimera_vfs_synth_handle_free(
    struct chimera_vfs_thread      *thread,
    struct chimera_vfs_open_handle *handle)
{
    chimera_vfs_abort_if(handle->cache_id != CHIMERA_VFS_OPEN_ID_SYNTHETIC, "real handle freed by synthetic procedure");

    LL_PREPEND(thread->free_synth_handles, handle);
} /* chimera_vfs_synth_handle_free */

static inline void
chimera_vfs_complete(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread *thread = request->thread;

    request->elapsed_ns = prometheus_stopwatch_elapsed_ns(&request->start_time);

    if (thread->metrics.op_latency_series &&
        thread->metrics.op_latency_series[request->opcode]) {
        prometheus_time_histogram_sample(thread->metrics.op_latency_series[request->opcode],
                                         &request->start_time);
    }

    /* Annotate (op name, attrs, status) and end the trace span.  The macro's
     * recording test is an inline flag check (unsampled ops pay nothing), and
     * the whole call compiles out when tracing is disabled. */
    chimera_vfs_trace_complete(request);

    /* Re-publish this op's trace parent so the proto completion callback that
     * runs next (on this thread) issues any chained sibling VFS op under the same
     * protocol span.  Consumed (cleared) at that op's alloc. */
    thread->otel_parent = request->otel_parent;

    chimera_vfs_dump_reply(request);
} /* chimera_vfs_complete */

/* Keep the payload aligned to malloc's 16-byte alignment on supported
 * 64-bit platforms, including MSVC C where max_align_t is unavailable. */
struct CHIMERA_ALIGNED(16) chimera_vfs_request_memory {
    struct chimera_vfs_request_memory *next;
};

static inline void
chimera_vfs_request_free_memory(struct chimera_vfs_request *request)
{
    while (request->memory) {
        struct chimera_vfs_request_memory *memory = request->memory;
        request->memory = memory->next;
        free(memory);
    }
} // chimera_vfs_request_free_memory

static inline void
chimera_vfs_request_free(
    struct chimera_vfs_thread  *thread,
    struct chimera_vfs_request *request)
{
    struct chimera_vfs_module *module = request->module;

#ifdef __clang_analyzer__
    chimera_vfs_abort_if(request->active_prev != request && request->active_next == NULL,
                         "clang static analysis thinks this can happen");
#endif /* ifdef __clang_analyzer__ */

    DL_DELETE2(thread->active_requests, request, active_prev, active_next);

    thread->num_active_requests--;

    chimera_vfs_request_free_memory(request);

    LL_PREPEND(thread->free_requests, request);

    if (unlikely(request->window_class) && thread->close_slots) {
        thread->vfs->close_thread.claims_done++;
        chimera_vfs_close_slot_done(&thread->close_slots[module->fh_magic],
                                    (enum chimera_vfs_window_class) (request->window_class - 1));
    }
} /* chimera_vfs_request_free */

static inline void
chimera_vfs_complete_delegate(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread *thread = request->thread;

    /* Ring under the lock.  The owning thread pops this list under the same
     * lock, so it cannot see the request -- and cannot run to completion and
     * chimera_vfs_thread_destroy() itself -- until this critical section ends,
     * which is after the last touch of *thread here.  Ringing after the unlock
     * left a window where a concurrent ring (a close-thread completion during
     * umount, say) woke the owner first; it drained the list, its synchronous
     * caller returned, destroyed the thread, and this ring then read the freed
     * doorbell (ASAN heap-use-after-free in evpl_wakeup_signal from
     * cairn_thread_commit, seen in batch_pnfs_cairn). */
    evpl_mutex_lock(&thread->lock);
    DL_APPEND(thread->pending_complete_requests, request);
    evpl_ring_doorbell(&thread->doorbell);
    evpl_mutex_unlock(&thread->lock);
} /* chimera_vfs_complete_delegate */

/* Marshal a parked I/O request back to its owning thread to resume.  The
 * lease pump that unblocks it may run on any thread (the one that released a
 * lease, acked/revoked a break, or ran the idle reaper), but the request's
 * dispatch and reply must run on request->thread, whose connection iovecs are
 * thread-local.  The owning thread drains pending_io_resume in
 * chimera_vfs_process_completion(). */
static inline void
chimera_vfs_io_resume_post(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread *thread = request->thread;

    /* Ring under the lock; see chimera_vfs_complete_delegate. */
    evpl_mutex_lock(&thread->lock);
    DL_APPEND(thread->pending_io_resume, request);
    evpl_ring_doorbell(&thread->doorbell);
    evpl_mutex_unlock(&thread->lock);
} /* chimera_vfs_io_resume_post */

static inline void
chimera_vfs_post_to_delegation(
    struct chimera_vfs_request           *request,
    struct chimera_vfs_delegation_thread *delegation_thread)
{
    request->complete_delegate = request->complete;
    request->complete          = chimera_vfs_complete_delegate;

    evpl_mutex_lock(&delegation_thread->lock);
    DL_APPEND(delegation_thread->requests, request);
    evpl_mutex_unlock(&delegation_thread->lock);

    evpl_ring_doorbell(&delegation_thread->doorbell);
} /* chimera_vfs_post_to_delegation */

/* Returns 1 if the request would mutate the filesystem and so must be rejected
 * on a read-only mount, 0 otherwise.  For OPEN_AT / OPEN_FH / OPEN_STREAM the
 * decision is flag-dependent: a pure read-only open is permitted, but an open
 * that requests create, write or truncate is a mutation.  Every op not listed
 * here (READ, READLINK, GETATTR, LOOKUP, READDIR, ACCESS, COMMIT, SEEK, LOCK,
 * GET_XATTR, LIST_XATTRS, LIST_STREAMS, GET_LAYOUT, GETPARENT, the KV reads,
 * etc.) is treated as non-mutating and dispatched normally. */
static inline int
chimera_vfs_op_is_mutating(const struct chimera_vfs_request *request)
{
    switch (request->opcode) {
        case CHIMERA_VFS_OP_WRITE:
        case CHIMERA_VFS_OP_REMOVE_AT:
        case CHIMERA_VFS_OP_MKDIR_AT:
        case CHIMERA_VFS_OP_SYMLINK_AT:
        case CHIMERA_VFS_OP_RENAME_AT:
        case CHIMERA_VFS_OP_SETATTR:
        case CHIMERA_VFS_OP_LINK_AT:
        case CHIMERA_VFS_OP_CREATE_UNLINKED:
        case CHIMERA_VFS_OP_MKNOD_AT:
        case CHIMERA_VFS_OP_ALLOCATE:
        case CHIMERA_VFS_OP_SET_XATTR:
        case CHIMERA_VFS_OP_REMOVE_XATTR:
        case CHIMERA_VFS_OP_REMOVE_STREAM:
        case CHIMERA_VFS_OP_RENAME_STREAM:
        case CHIMERA_VFS_OP_COPY_RANGE:
        case CHIMERA_VFS_OP_CLONE_RANGE:
        case CHIMERA_VFS_OP_MOVE_RANGE:
        case CHIMERA_VFS_OP_PUT_KEY:
        case CHIMERA_VFS_OP_DELETE_KEY:
            return 1;
        case CHIMERA_VFS_OP_OPEN_AT:
            return !!(request->open_at.flags &
                      (CHIMERA_VFS_OPEN_CREATE |
                       CHIMERA_VFS_OPEN_WRITE_ONLY |
                       CHIMERA_VFS_OPEN_TRUNCATE));
        case CHIMERA_VFS_OP_OPEN_FH:
            return !!(request->open_fh.flags &
                      (CHIMERA_VFS_OPEN_CREATE |
                       CHIMERA_VFS_OPEN_WRITE_ONLY |
                       CHIMERA_VFS_OPEN_TRUNCATE));
        case CHIMERA_VFS_OP_OPEN_STREAM:
            return !!(request->open_stream.flags &
                      (CHIMERA_VFS_OPEN_CREATE |
                       CHIMERA_VFS_OPEN_WRITE_ONLY |
                       CHIMERA_VFS_OPEN_TRUNCATE));
        default:
            return 0;
    } /* switch */
} /* chimera_vfs_op_is_mutating */

/* Returns 1 if the request targets a read-only mount, 0 otherwise (including
 * when the mount cannot be resolved -- such requests fall through to normal
 * dispatch which surfaces ESTALE).  The relevant fh for every mutating op is in
 * request->fh (the handle/parent/target fh); its first CHIMERA_VFS_MOUNT_ID_SIZE
 * bytes are the mount_id. */
static inline int
chimera_vfs_mount_is_readonly(const struct chimera_vfs_request *request)
{
    struct chimera_vfs_mount_attrs attrs;

    if (request->fh_len < CHIMERA_VFS_MOUNT_ID_SIZE) {
        return 0;
    }

    if (chimera_vfs_mount_table_lookup_attrs(request->thread->vfs->mount_table,
                                             request->fh, &attrs) != 0) {
        return 0;
    }

    return !!(attrs.flags & CHIMERA_VFS_MOUNT_ATTR_READONLY);
} /* chimera_vfs_mount_is_readonly */

/* vfs_notify.c: swap in the sync-coherence completion gate on namespace
 * mutations when sync watchers exist (see vfs_notify.h).  Declared here
 * rather than pulling vfs_notify.h into every dispatch consumer. */
SYMBOL_EXPORT void
chimera_vfs_notify_gate_install(
    struct chimera_vfs_request *request);

static inline void
chimera_vfs_dispatch(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread            *thread = request->thread;
    struct chimera_vfs                   *vfs    = thread->vfs;
    struct chimera_vfs_module            *module = request->module;
    struct chimera_vfs_delegation_thread *delegation_thread;
    int                                   thread_id;

    /* On a windows-identity mount, an op's set_attr is normalized to
     * SID-only identities before anything else sees it.  When that needs the
     * resolver the request parks here and comes back through this function,
     * normalized, so everything below runs once. */
    if (chimera_vfs_acl_windows_pre_dispatch(request)) {
        return;
    }

    chimera_vfs_dump_request(request);

    /* Namespace mutations gate their completion on sync watchers'
     * invalidation acks; a single relaxed load when none are registered. */
    chimera_vfs_notify_gate_install(request);

    /* On a windows-identity mount, a reply ACL's SID-only principals are
     * resolved before anything sees the reply.  Installed after the notify
     * gate so it wraps it and runs first at completion: the gate's watchers
     * and the proc's own completion only ever see the enriched ACL. */
    chimera_vfs_acl_windows_gate_install(request);

    if (!module || !thread->module_private[module->fh_magic]) {
        request->status = CHIMERA_VFS_ESTALE;
        request->complete(request);
        return;
    }

    /* Read-only mount enforcement: reject mutating ops with EROFS before they
     * reach the backend (or a delegation thread). */
    if (chimera_vfs_op_is_mutating(request) &&
        chimera_vfs_mount_is_readonly(request)) {
        request->status = CHIMERA_VFS_EROFS;
        request->complete(request);
        return;
    }

    if (unlikely(thread->close_slots)) {
        chimera_vfs_close_slot_count(request);
    }

    if ((module->blocking_ops & CHIMERA_VFS_OP_BIT(request->opcode)) &&
        vfs->num_sync_delegation_threads > 0) {
        thread_id         = request->fh_hash % vfs->num_sync_delegation_threads;
        delegation_thread = &vfs->sync_delegation_threads[thread_id];
        chimera_vfs_post_to_delegation(request, delegation_thread);
    } else if (vfs->num_async_delegation_threads > 0) {
        thread_id         = request->fh_hash % vfs->num_async_delegation_threads;
        delegation_thread = &vfs->async_delegation_threads[thread_id];
        chimera_vfs_post_to_delegation(request, delegation_thread);
    } else {
        module->dispatch(request, thread->module_private[module->fh_magic]);
    }
} /* chimera_vfs_dispatch */

static inline void
chimera_vfs_copy_attr(
    struct chimera_vfs_attrs       *dest,
    const struct chimera_vfs_attrs *src)
{
    dest->va_req_mask = src->va_req_mask;
    dest->va_set_mask = src->va_set_mask;

    if (src->va_req_mask & CHIMERA_VFS_ATTR_FH) {
        memcpy(dest->va_fh, src->va_fh, src->va_fh_len);
        dest->va_fh_len = src->va_fh_len;
    }

    if (src->va_req_mask & CHIMERA_VFS_ATTR_MASK_STAT) {
        dest->va_dev        = src->va_dev;
        dest->va_ino        = src->va_ino;
        dest->va_mode       = src->va_mode;
        dest->va_nlink      = src->va_nlink;
        dest->va_uid        = src->va_uid;
        dest->va_gid        = src->va_gid;
        dest->va_rdev       = src->va_rdev;
        dest->va_size       = src->va_size;
        dest->va_space_used = src->va_space_used;
        dest->va_atime      = src->va_atime;
        dest->va_mtime      = src->va_mtime;
        dest->va_ctime      = src->va_ctime;
    }

    if (src->va_req_mask & CHIMERA_VFS_ATTR_MASK_STATFS_VALUES) {
        dest->va_fs_space_avail = src->va_fs_space_avail;
        dest->va_fs_space_free  = src->va_fs_space_free;
        dest->va_fs_space_total = src->va_fs_space_total;
        dest->va_fs_space_used  = src->va_fs_space_used;
        dest->va_fs_files_total = src->va_fs_files_total;
        dest->va_fs_files_free  = src->va_fs_files_free;
        dest->va_fs_files_avail = src->va_fs_files_avail;
    }
} /* chimera_vfs_copy_attr */
