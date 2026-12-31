// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdlib.h>

#include "common/atomic.h"
#include "common/export.h"
#include "vfs/vfs.h"
#include "vfs/vfs_claim_metrics.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_clock.h"
#include "vfs/sdk/vfs_error.h"
#include "vfs/sdk/vfs_request.h"
#include "prometheus-c.h"

static const char *const recall_event_names[CHIMERA_VFS_CLAIM_RECALL_EVENTS] = {
    "received", "held", "stale", "broken", "revoked_dead", "revoked_deadline",
};

static const char *const claim_kind_names[CHIMERA_VFS_CLAIM_KINDS] = {
    "share", "range", "delegation",
};

static const char *const claim_result_names[CHIMERA_VFS_CLAIM_REQUEST_RESULTS] = {
    "granted", "refused", "waiting", "failed",
};

struct chimera_vfs_claim_metrics {
    evpl_mutex_t                          lock;  /* the instances below count without atomics */
    struct prometheus_counter            *counter;
    struct prometheus_counter_series     *series[CHIMERA_VFS_CLAIM_RECALL_EVENTS];
    struct prometheus_counter_instance   *inst[CHIMERA_VFS_CLAIM_RECALL_EVENTS];
    struct prometheus_histogram          *hist;
    struct prometheus_histogram_series   *hist_series;
    struct prometheus_histogram_instance *hist_inst;
    /* Updated with an atomic add, not under lock: any thread links claims. */
    struct prometheus_gauge              *ranges;
    struct prometheus_gauge_series       *ranges_series;
    struct prometheus_gauge_instance     *ranges_inst;
};

SYMBOL_EXPORT struct chimera_vfs_claim_metrics *
chimera_vfs_claim_metrics_create(struct prometheus_metrics *metrics)
{
    struct chimera_vfs_claim_metrics *cm;
    int                               i;

    if (!metrics) {
        return NULL;
    }

    cm = calloc(1, sizeof(*cm));
    evpl_mutex_init(&cm->lock, NULL);

    cm->counter = prometheus_metrics_create_counter(
        metrics, "chimera_vfs_claim_record_recall_total",
        "Recalls of a record by the backend, by what happened to them");
    for (i = 0; i < CHIMERA_VFS_CLAIM_RECALL_EVENTS; i++) {
        cm->series[i] = prometheus_counter_create_series(
            cm->counter, (const char *[]) { "event" },
            (const char *[]) { recall_event_names[i] }, 1);
        cm->inst[i] = prometheus_counter_series_create_instance(cm->series[i]);
    }

    cm->hist = prometheus_metrics_create_histogram_exponential(
        metrics, "chimera_vfs_claim_recall_duration_nanoseconds",
        "Time from a record recall to the holder giving the record back", 34);
    cm->hist_series = prometheus_histogram_create_series(cm->hist, NULL, NULL, 0);
    cm->hist_inst   = prometheus_histogram_series_create_instance(cm->hist_series);

    cm->ranges = prometheus_metrics_create_gauge(
        metrics, "chimera_vfs_claim_ranges_held",
        "Byte-range lock claims held by the claim core");
    cm->ranges_series = prometheus_gauge_create_series(cm->ranges, NULL, NULL, 0);
    cm->ranges_inst   = prometheus_gauge_series_create_instance(cm->ranges_series);
    return cm;
} /* chimera_vfs_claim_metrics_create */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_destroy(
    struct prometheus_metrics        *metrics,
    struct chimera_vfs_claim_metrics *cm)
{
    int i;

    if (!cm) {
        return;
    }
    for (i = 0; i < CHIMERA_VFS_CLAIM_RECALL_EVENTS; i++) {
        prometheus_counter_series_destroy_instance(cm->series[i], cm->inst[i]);
        prometheus_counter_destroy_series(cm->counter, cm->series[i]);
    }
    prometheus_counter_destroy(metrics, cm->counter);
    prometheus_histogram_series_destroy_instance(cm->hist_series, cm->hist_inst);
    prometheus_histogram_destroy_series(cm->hist, cm->hist_series);
    prometheus_histogram_destroy(metrics, cm->hist);
    prometheus_gauge_series_destroy_instance(cm->ranges_series, cm->ranges_inst);
    prometheus_gauge_destroy_series(cm->ranges, cm->ranges_series);
    prometheus_gauge_destroy(metrics, cm->ranges);
    evpl_mutex_destroy(&cm->lock);
    free(cm);
} /* chimera_vfs_claim_metrics_destroy */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_count(
    struct chimera_vfs_state           *state,
    enum chimera_vfs_claim_recall_event ev)
{
    struct chimera_vfs_claim_metrics *cm = state->claim_metrics;

    if (!cm) {
        return;
    }
    evpl_mutex_lock(&cm->lock);
    prometheus_counter_increment(cm->inst[ev]);
    evpl_mutex_unlock(&cm->lock);
} /* chimera_vfs_claim_metrics_count */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_recall_done(
    struct chimera_vfs_state *state,
    uint64_t                  started_ticks)
{
    struct chimera_vfs_claim_metrics *cm = state->claim_metrics;
    uint64_t                          ns;

    if (!cm || !started_ticks) {
        return;
    }
    ns = chimera_vfs_elapsed_ns(started_ticks);
    evpl_mutex_lock(&cm->lock);
    prometheus_histogram_sample(cm->hist_inst, (int64_t) (ns ? ns : 1));
    evpl_mutex_unlock(&cm->lock);
} /* chimera_vfs_claim_metrics_recall_done */

SYMBOL_EXPORT uint64_t
chimera_vfs_claim_metrics_events(
    struct chimera_vfs_state           *state,
    enum chimera_vfs_claim_recall_event ev)
{
    struct chimera_vfs_claim_metrics *cm = state->claim_metrics;
    uint64_t                          v;

    if (!cm) {
        return 0;
    }
    evpl_mutex_lock(&cm->lock);
    v = cm->inst[ev]->value;
    evpl_mutex_unlock(&cm->lock);
    return v;
} /* chimera_vfs_claim_metrics_events */

SYMBOL_EXPORT uint64_t
chimera_vfs_claim_metrics_samples(struct chimera_vfs_state *state)
{
    struct chimera_vfs_claim_metrics *cm = state->claim_metrics;
    uint64_t                          v;

    if (!cm) {
        return 0;
    }
    evpl_mutex_lock(&cm->lock);
    v = cm->hist_inst->count;
    evpl_mutex_unlock(&cm->lock);
    return v;
} /* chimera_vfs_claim_metrics_samples */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_requests_create(struct chimera_vfs_metrics *vm)
{
    int k, r;

    vm->claim_requests = prometheus_metrics_create_counter(
        vm->metrics, "chimera_vfs_claim_requests_total",
        "Claim requests to the backend, by kind and by how they ended");
    vm->claim_duration = prometheus_metrics_create_histogram_time(
        vm->metrics, "chimera_vfs_claim_duration_nanoseconds",
        "Time from dispatch to completion of a claim request to the backend", 34);

    for (k = 0; k < CHIMERA_VFS_CLAIM_KINDS; k++) {
        for (r = 0; r < CHIMERA_VFS_CLAIM_REQUEST_RESULTS; r++) {
            vm->claim_requests_series[k][r] = prometheus_counter_create_series(
                vm->claim_requests, (const char *[]) { "kind", "result" },
                (const char *[]) { claim_kind_names[k], claim_result_names[r] }, 2);
        }
        vm->claim_duration_series[k] = prometheus_histogram_create_series(
            vm->claim_duration, (const char *[]) { "kind" },
            (const char *[]) { claim_kind_names[k] }, 1);
    }
} /* chimera_vfs_claim_metrics_requests_create */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_requests_destroy(struct chimera_vfs_metrics *vm)
{
    int k, r;

    if (!vm->claim_requests) {
        return;
    }
    for (k = 0; k < CHIMERA_VFS_CLAIM_KINDS; k++) {
        for (r = 0; r < CHIMERA_VFS_CLAIM_REQUEST_RESULTS; r++) {
            prometheus_counter_destroy_series(vm->claim_requests, vm->claim_requests_series[k][r]);
        }
        prometheus_histogram_destroy_series(vm->claim_duration, vm->claim_duration_series[k]);
    }
    prometheus_counter_destroy(vm->metrics, vm->claim_requests);
    prometheus_histogram_destroy(vm->metrics, vm->claim_duration);
} /* chimera_vfs_claim_metrics_requests_destroy */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_thread_create(
    const struct chimera_vfs_metrics  *vm,
    struct chimera_vfs_thread_metrics *tm)
{
    int k, r;

    if (!vm->claim_requests) {
        return;
    }
    for (k = 0; k < CHIMERA_VFS_CLAIM_KINDS; k++) {
        for (r = 0; r < CHIMERA_VFS_CLAIM_REQUEST_RESULTS; r++) {
            tm->claim_requests[k][r] = prometheus_counter_series_create_instance(vm->claim_requests_series[k][r]);
        }
        tm->claim_duration[k] = prometheus_histogram_series_create_instance(vm->claim_duration_series[k]);
    }
} /* chimera_vfs_claim_metrics_thread_create */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_thread_destroy(
    const struct chimera_vfs_metrics  *vm,
    struct chimera_vfs_thread_metrics *tm)
{
    int k, r;

    if (!vm->claim_requests) {
        return;
    }
    for (k = 0; k < CHIMERA_VFS_CLAIM_KINDS; k++) {
        for (r = 0; r < CHIMERA_VFS_CLAIM_REQUEST_RESULTS; r++) {
            prometheus_counter_series_destroy_instance(vm->claim_requests_series[k][r], tm->claim_requests[k][r]);
        }
        prometheus_histogram_series_destroy_instance(vm->claim_duration_series[k], tm->claim_duration[k]);
    }
} /* chimera_vfs_claim_metrics_thread_destroy */

/* How a completed claim request ended, read from the backend's answer the way
 * the completion callbacks in vfs_claim_backend.c read it.  ERETRY is a wait,
 * and so is a failed share or record request that says WAITING.  EACCES is a
 * refusal for a share or a record; a range is only refused by an OK answer that
 * grants nothing.  Any other error is a failure (the callbacks then deny or
 * retry, but no conflict was decided).  On success a range is decided by
 * r_granted alone.  A share is granted unless r_outcome says otherwise (its
 * token may be 0).  A record also needs r_granted and a token.  A callback may
 * still turn a grant down afterwards, when the claim it was for is gone; that
 * is not seen here. */
static enum chimera_vfs_claim_request_result
chimera_vfs_claim_request_result(
    const struct chimera_vfs_request *request,
    enum chimera_vfs_claim_kind       kind)
{
    uint8_t said = request->claim_acquire.r_outcome;

    if (request->status == CHIMERA_VFS_ERETRY) {
        return CHIMERA_VFS_CLAIM_REQUEST_WAITING;
    }
    if (request->status != CHIMERA_VFS_OK) {
        if (kind != CHIMERA_VFS_CLAIM_KIND_RANGE && said == CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
            return CHIMERA_VFS_CLAIM_REQUEST_WAITING;
        }
        return request->status == CHIMERA_VFS_EACCES && kind != CHIMERA_VFS_CLAIM_KIND_RANGE ?
               CHIMERA_VFS_CLAIM_REQUEST_REFUSED : CHIMERA_VFS_CLAIM_REQUEST_FAILED;
    }
    if (kind == CHIMERA_VFS_CLAIM_KIND_RANGE) {
        return request->claim_acquire.r_granted ?
               CHIMERA_VFS_CLAIM_REQUEST_GRANTED : CHIMERA_VFS_CLAIM_REQUEST_REFUSED;
    }
    if (said == CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
        return CHIMERA_VFS_CLAIM_REQUEST_WAITING;
    }
    if (said == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED ||
        (kind == CHIMERA_VFS_CLAIM_KIND_DELEGATION &&
         (!request->claim_acquire.r_granted || !request->claim_acquire.r_token))) {
        return CHIMERA_VFS_CLAIM_REQUEST_REFUSED;
    }
    return CHIMERA_VFS_CLAIM_REQUEST_GRANTED;
} /* chimera_vfs_claim_request_result */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_request_done(struct chimera_vfs_request *request)
{
    struct chimera_vfs_thread_metrics *tm = &request->thread->metrics;
    enum chimera_vfs_claim_kind        kind;

    if (!tm->claim_duration[0]) {
        return;
    }
    /* A test asks and takes nothing. */
    if (request->claim_acquire.flags & CHIMERA_VFS_CLAIM_TEST) {
        return;
    }
    switch (request->claim_acquire.klass) {
        case CHIMERA_VFS_CLAIM_KLASS_SHARE:
            kind = CHIMERA_VFS_CLAIM_KIND_SHARE;
            break;
        case CHIMERA_VFS_CLAIM_KLASS_RANGE:
            kind = CHIMERA_VFS_CLAIM_KIND_RANGE;
            break;
        case CHIMERA_VFS_CLAIM_KLASS_RECORD:
            kind = CHIMERA_VFS_CLAIM_KIND_DELEGATION;
            break;
        default:
            return;
    } /* switch */

    prometheus_counter_increment(tm->claim_requests[kind][chimera_vfs_claim_request_result(request, kind)]);
    prometheus_time_histogram_sample(tm->claim_duration[kind], &request->start_time);
} /* chimera_vfs_claim_metrics_request_done */

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_ranges_add(
    struct chimera_vfs_state *state,
    int                       delta)
{
    struct chimera_vfs_claim_metrics *cm = state->claim_metrics;

    if (!cm) {
        return;
    }
    chimera_atomic_fetch_add(&cm->ranges_inst->value, delta, CHIMERA_MEMORY_RELAXED);
} /* chimera_vfs_claim_metrics_ranges_add */

SYMBOL_EXPORT int64_t
chimera_vfs_claim_metrics_ranges_held(struct chimera_vfs_state *state)
{
    struct chimera_vfs_claim_metrics *cm = state->claim_metrics;

    if (!cm) {
        return 0;
    }
    return chimera_atomic_load_n(&cm->ranges_inst->value, CHIMERA_MEMORY_RELAXED);
} /* chimera_vfs_claim_metrics_ranges_held */
