// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdlib.h>

#include "common/export.h"
#include "vfs/vfs_claim_metrics.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_clock.h"
#include "prometheus-c.h"

static const char *const recall_event_names[CHIMERA_VFS_CLAIM_RECALL_EVENTS] = {
    "received", "held", "stale", "broken", "revoked_dead", "revoked_deadline",
};

struct chimera_vfs_claim_metrics {
    evpl_mutex_t                          lock;  /* the instances below count without atomics */
    struct prometheus_counter            *counter;
    struct prometheus_counter_series     *series[CHIMERA_VFS_CLAIM_RECALL_EVENTS];
    struct prometheus_counter_instance   *inst[CHIMERA_VFS_CLAIM_RECALL_EVENTS];
    struct prometheus_histogram          *hist;
    struct prometheus_histogram_series   *hist_series;
    struct prometheus_histogram_instance *hist_inst;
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
