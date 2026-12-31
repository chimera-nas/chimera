// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/export.h"

#include <stdint.h>

struct chimera_vfs_state;
struct prometheus_metrics;
struct chimera_vfs_claim_metrics;
struct chimera_vfs_metrics;
struct chimera_vfs_thread_metrics;
struct chimera_vfs_request;
struct prometheus_counter_instance;
struct prometheus_histogram_instance;

/* The "kind" label of the claim request metrics. */
enum chimera_vfs_claim_kind {
    CHIMERA_VFS_CLAIM_KIND_SHARE,
    CHIMERA_VFS_CLAIM_KIND_RANGE,
    CHIMERA_VFS_CLAIM_KIND_DELEGATION,
    CHIMERA_VFS_CLAIM_KINDS
};

/* The "result" label: how the backend ended a claim request. */
enum chimera_vfs_claim_request_result {
    CHIMERA_VFS_CLAIM_REQUEST_GRANTED,
    CHIMERA_VFS_CLAIM_REQUEST_REFUSED, /* a conflict */
    CHIMERA_VFS_CLAIM_REQUEST_WAITING, /* the backend said wait or retry */
    CHIMERA_VFS_CLAIM_REQUEST_FAILED,  /* any other error */
    CHIMERA_VFS_CLAIM_REQUEST_RESULTS
};

enum chimera_vfs_claim_recall_event {
    CHIMERA_VFS_CLAIM_RECALL_RECEIVED,        /* the backend asked for a record back */
    CHIMERA_VFS_CLAIM_RECALL_HELD,            /* it arrived while the record was still being acquired */
    CHIMERA_VFS_CLAIM_RECALL_STALE,           /* no claim held that record any more */
    CHIMERA_VFS_CLAIM_RECALL_BROKEN,          /* the holder was told to give it back */
    CHIMERA_VFS_CLAIM_RECALL_REVOKED_DEAD,    /* the holder's client was dead: revoked at once */
    CHIMERA_VFS_CLAIM_RECALL_REVOKED_DEADLINE,/* the holder did not answer in time: revoked */
    CHIMERA_VFS_CLAIM_RECALL_EVENTS
};

SYMBOL_EXPORT struct chimera_vfs_claim_metrics *
chimera_vfs_claim_metrics_create(
    struct prometheus_metrics *metrics);

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_destroy(
    struct prometheus_metrics        *metrics,
    struct chimera_vfs_claim_metrics *cm);

/* Both are no-ops when metrics are off.  Any thread; the caller may hold
 * file->lock. */
SYMBOL_EXPORT void
chimera_vfs_claim_metrics_count(
    struct chimera_vfs_state           *state,
    enum chimera_vfs_claim_recall_event ev);

/* Sample the time from a recall (a chimera_vfs_now_ticks() stamp) to now. */
SYMBOL_EXPORT void
chimera_vfs_claim_metrics_recall_done(
    struct chimera_vfs_state *state,
    uint64_t                  started_ticks);

/* The claim request metrics.  The series belong to the VFS and the instances
 * to one VFS thread, so sampling takes no lock and no atomic.  All are no-ops
 * when metrics are off. */
SYMBOL_EXPORT void
chimera_vfs_claim_metrics_requests_create(
    struct chimera_vfs_metrics *vm);

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_requests_destroy(
    struct chimera_vfs_metrics *vm);

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_thread_create(
    const struct chimera_vfs_metrics  *vm,
    struct chimera_vfs_thread_metrics *tm);

SYMBOL_EXPORT void
chimera_vfs_claim_metrics_thread_destroy(
    const struct chimera_vfs_metrics  *vm,
    struct chimera_vfs_thread_metrics *tm);

/* Count and time a completed backend claim acquire, on request->thread. */
SYMBOL_EXPORT void
chimera_vfs_claim_metrics_request_done(
    struct chimera_vfs_request *request);

/* A byte-range claim was linked into (delta 1) or unlinked from (delta -1) the
 * claim core.  Any thread. */
SYMBOL_EXPORT void
chimera_vfs_claim_metrics_ranges_add(
    struct chimera_vfs_state *state,
    int                       delta);

/* Read back, for tests. */
SYMBOL_EXPORT uint64_t
chimera_vfs_claim_metrics_events(
    struct chimera_vfs_state           *state,
    enum chimera_vfs_claim_recall_event ev);

SYMBOL_EXPORT uint64_t
chimera_vfs_claim_metrics_samples(
    struct chimera_vfs_state *state);

SYMBOL_EXPORT int64_t
chimera_vfs_claim_metrics_ranges_held(
    struct chimera_vfs_state *state);
