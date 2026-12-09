// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "evpl/evpl.h"
#include "evpl/evpl_rpc2_gss.h"
#include "prometheus-c.h"

/*
 * Metrics for the server's table of established Kerberos contexts.  The
 * numbers belong to libevpl's rpc2 layer (process-global); these series mirror
 * them.  `contexts` is a gauge of the live table.  The counter family
 * `chimera_nfs_gss_context_events` has one series per event: reaped_expired,
 * reaped_idle, evicted, init_refused and reply_dropped.  Counters only go up, so each refresh
 * adds the change since the previous one.
 *
 * Refreshed from one thread's timer (see nfs_server_thread_init); the series
 * are read by the scraper.
 */
#define NFS_GSS_EVENT_COUNT 5

struct nfs_gss_metrics {
    struct prometheus_gauge            *contexts_gauge;
    struct prometheus_gauge_series     *contexts_series;
    struct prometheus_gauge_instance   *contexts;

    struct prometheus_counter          *events_counter;
    struct prometheus_counter_series   *events_series[NFS_GSS_EVENT_COUNT];
    struct prometheus_counter_instance *events[NFS_GSS_EVENT_COUNT];

    struct evpl_rpc2_gss_stats          last;
};

void
nfs_gss_metrics_init(
    struct prometheus_metrics *metrics,
    struct nfs_gss_metrics    *gm);

/* Fold one stats snapshot into the series. */
void
nfs_gss_metrics_apply(
    struct nfs_gss_metrics           *gm,
    const struct evpl_rpc2_gss_stats *stats);

/* Take a snapshot from libevpl and apply it. */
void
nfs_gss_metrics_refresh(
    struct nfs_gss_metrics *gm);

void
nfs_gss_metrics_destroy(
    struct prometheus_metrics *metrics,
    struct nfs_gss_metrics    *gm);
