// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs_gss_metrics.h"

static const char *const nfs_gss_event_names[NFS_GSS_EVENT_COUNT] = {
    "reaped_expired", "reaped_idle", "evicted", "init_refused", "reply_dropped"
};

void
nfs_gss_metrics_init(
    struct prometheus_metrics *metrics,
    struct nfs_gss_metrics    *gm)
{
    gm->contexts_gauge = prometheus_metrics_create_gauge(
        metrics, "chimera_nfs_gss_contexts",
        "Established Kerberos (RPCSEC_GSS) contexts held by the NFS server");
    gm->contexts_series = prometheus_gauge_create_series(
        gm->contexts_gauge, NULL, NULL, 0);
    gm->contexts = prometheus_gauge_series_create_instance(gm->contexts_series);

    gm->events_counter = prometheus_metrics_create_counter(
        metrics, "chimera_nfs_gss_context_events",
        "Kerberos context table events: contexts reaped at expiry or for "
        "idleness, contexts evicted at the cap, INITs refused at the cap, and "
        "integrity or privacy replies dropped because they could not be wrapped");

    for (int i = 0; i < NFS_GSS_EVENT_COUNT; i++) {
        gm->events_series[i] = prometheus_counter_create_series(
            gm->events_counter,
            (const char *[]) { "event" },
            (const char *[]) { nfs_gss_event_names[i] }, 1);
        gm->events[i] = prometheus_counter_series_create_instance(
            gm->events_series[i]);
    }
} /* nfs_gss_metrics_init */

/* Add the change since the last snapshot.  A snapshot lower than the last
 * (it cannot be, short of the table being reset) is treated as no change. */
static void
nfs_gss_metrics_add(
    struct prometheus_counter_instance *instance,
    uint64_t                            now,
    uint64_t                            before)
{
    if (now > before) {
        prometheus_counter_add(instance, now - before);
    }
} /* nfs_gss_metrics_add */

void
nfs_gss_metrics_apply(
    struct nfs_gss_metrics           *gm,
    const struct evpl_rpc2_gss_stats *stats)
{
    prometheus_gauge_set(gm->contexts, (int64_t) stats->live);

    nfs_gss_metrics_add(gm->events[0], stats->reaped_expired, gm->last.reaped_expired);
    nfs_gss_metrics_add(gm->events[1], stats->reaped_idle, gm->last.reaped_idle);
    nfs_gss_metrics_add(gm->events[2], stats->evicted, gm->last.evicted);
    nfs_gss_metrics_add(gm->events[3], stats->refused, gm->last.refused);
    nfs_gss_metrics_add(gm->events[4], stats->replies_dropped, gm->last.replies_dropped);

    gm->last = *stats;
} /* nfs_gss_metrics_apply */

void
nfs_gss_metrics_refresh(struct nfs_gss_metrics *gm)
{
    struct evpl_rpc2_gss_stats stats;

    evpl_rpc2_gss_get_stats(&stats);
    nfs_gss_metrics_apply(gm, &stats);
} /* nfs_gss_metrics_refresh */

void
nfs_gss_metrics_destroy(
    struct prometheus_metrics *metrics,
    struct nfs_gss_metrics    *gm)
{
    for (int i = 0; i < NFS_GSS_EVENT_COUNT; i++) {
        if (gm->events[i]) {
            prometheus_counter_series_destroy_instance(gm->events_series[i], gm->events[i]);
        }
        if (gm->events_series[i]) {
            prometheus_counter_destroy_series(gm->events_counter, gm->events_series[i]);
        }
    }
    if (gm->events_counter) {
        prometheus_counter_destroy(metrics, gm->events_counter);
    }

    if (gm->contexts) {
        prometheus_gauge_series_destroy_instance(gm->contexts_series, gm->contexts);
    }
    if (gm->contexts_series) {
        prometheus_gauge_destroy_series(gm->contexts_gauge, gm->contexts_series);
    }
    if (gm->contexts_gauge) {
        prometheus_gauge_destroy(metrics, gm->contexts_gauge);
    }
} /* nfs_gss_metrics_destroy */
