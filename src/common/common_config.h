// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/* Default for common.umount_timeout_ms (see below). */
#define CHIMERA_COMMON_UMOUNT_TIMEOUT_MS_DEFAULT 1000

#include <stdlib.h>
#include <stdint.h>
#ifdef _WIN32
#include "common/platform.h"
#else // ifdef _WIN32
#include <strings.h>
#endif // ifdef _WIN32
#include <jansson.h>

#include "evpl/evpl.h"
#include "common/tcp_flavor.h"

/*
 * Read the TCP transport flavor from the top-level "common" section.  This is
 * the shared setting honored by both the server (listen sockets) and the
 * client (outbound connections).  Defaults to CHIMERA_TCP_FLAVOR_PLAIN when
 * absent or unrecognized.  `root` is the parsed top-level config (may be NULL).
 */
static inline enum chimera_tcp_flavor
chimera_common_tcp_flavor(json_t *root)
{
    json_t *common, *val;
    const char *s;

    if (!root) {
        return CHIMERA_TCP_FLAVOR_PLAIN;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return CHIMERA_TCP_FLAVOR_PLAIN;
    }

    val = json_object_get(common, "tcp_flavor");
    if (!json_is_string(val)) {
        return CHIMERA_TCP_FLAVOR_PLAIN;
    }

    s = json_string_value(val);
    if (strcasecmp(s, "xlio") == 0) {
        return CHIMERA_TCP_FLAVOR_XLIO;
    } else if (strcasecmp(s, "io_uring") == 0) {
        return CHIMERA_TCP_FLAVOR_IO_URING;
    } else if (strcasecmp(s, "inproc") == 0) {
        /* Only meaningful when the client shares the process with the server,
         * which outside the test suite it does not. */
        return CHIMERA_TCP_FLAVOR_INPROC;
    }

    return CHIMERA_TCP_FLAVOR_PLAIN;
} /* chimera_common_tcp_flavor */

/*
 * Parse a size from a JSON value.  A bare integer is taken as a byte count; a
 * string may carry a single K/M/G suffix (1024-based, optional trailing
 * "iB"/"B"), e.g. 2097152 or "2M" or "1G".  Returns 0 and stores the byte
 * count on success, -1 if the value is not a usable size.
 */
static inline int
chimera_parse_size(
    const json_t *val,
    uint64_t     *out)
{
    if (json_is_integer(val)) {
        json_int_t v = json_integer_value(val);

        if (v < 0) {
            return -1;
        }
        *out = (uint64_t) v;
        return 0;
    }

    if (json_is_string(val)) {
        const char        *s    = json_string_value(val);
        char              *end  = NULL;
        uint64_t           mult = 1;
        unsigned long long n    = strtoull(s, &end, 0);

        if (end == s) {
            return -1;
        }

        while (*end == ' ') {
            end++;
        }

        if (*end) {
            switch (*end) {
                case 'k': case 'K': mult = 1024ULL; break;
                case 'm': case 'M': mult = 1024ULL * 1024; break;
                case 'g': case 'G': mult = 1024ULL * 1024 * 1024; break;
                default: return -1;
            } /* switch */
            end++;
            if (*end == 'i') {
                end++;
            }
            if (*end == 'B' || *end == 'b') {
                end++;
            }
            if (*end != '\0') {
                return -1;
            }
        }

        *out = (uint64_t) n * mult;
        return 0;
    }

    return -1;
} /* chimera_parse_size */

/*
 * Apply the shared "common" config section -- parsed identically by the server
 * and the client -- onto an evpl global config, before evpl_init().  Recognised
 * keys: huge_pages (bool), huge_page_size (size), slab_size (size),
 * preallocate_slabs/threads (int), rdmacm_tos (int, RoCEv2 ToS byte =
 * DSCP << 2; e.g. 104 for DSCP 26), rdmacm_srq_size (int, receive buffers
 * per thread and RDMA device).  A missing
 * "common" section, missing keys, or malformed values leave the corresponding
 * evpl defaults untouched.  `root` is the parsed top-level config object (may be
 * NULL).
 */
static inline void
chimera_apply_common_config(
    json_t                    *root,
    struct evpl_global_config *cfg)
{
    json_t  *common, *val;
    uint64_t size;

    /* Only enable XLIO in libevpl when the common tcp_flavor selects it;
     * libevpl otherwise spins up XLIO polling in every worker thread. Done
     * unconditionally (chimera_common_tcp_flavor handles a missing section). */
    evpl_global_config_set_xlio_enabled(cfg,
                                        chimera_common_tcp_flavor(root) == CHIMERA_TCP_FLAVOR_XLIO);

    if (!root) {
        return;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return;
    }

    /* These settings apply to every libevpl TLS connection in the process.
     * Preserve libevpl's peer-verification default unless explicitly configured. */
    val = json_object_get(common, "tls_verify_peer");
    if (json_is_boolean(val)) {
        evpl_global_config_set_tls_verify_peer(cfg, json_boolean_value(val));
    }
    val = json_object_get(common, "tls_ca_file");
    if (json_is_string(val)) {
        evpl_global_config_set_tls_ca(cfg, json_string_value(val));
    }

    val = json_object_get(common, "huge_pages");
    if (json_is_boolean(val)) {
        evpl_global_config_set_huge_pages(cfg, json_boolean_value(val));
    } else if (json_is_integer(val)) {
        evpl_global_config_set_huge_pages(cfg, json_integer_value(val) != 0);
    }

    val = json_object_get(common, "huge_page_size");
    if (val && chimera_parse_size(val, &size) == 0) {
        evpl_global_config_set_huge_page_size(cfg, size);
    }

    val = json_object_get(common, "slab_size");
    if (val && chimera_parse_size(val, &size) == 0) {
        evpl_global_config_set_slab_size(cfg, size);
    }

    val = json_object_get(common, "buffer_size");
    if (val && chimera_parse_size(val, &size) == 0) {
        evpl_global_config_set_buffer_size(cfg, size);
    }

    /* io_uring ring depth.  Each ring costs roughly 1.5 MB of kernel-accounted
     * memory at the default 8192 entries -- IORING_SETUP_SQE128 and
     * IORING_SETUP_CQE32 double both entry sizes -- and SQPOLL adds a kernel
     * thread per ring.  A host running many event-loop threads, or many chimera
     * processes at once, can be refused with ENOMEM while otherwise healthy, so
     * a constrained deployment needs to be able to ask for less.  libevpl
     * honours the value or fails the ring; it never reduces it silently, since
     * a ring that quietly shrank would make throughput depend on how loaded the
     * machine was at startup. */
    val = json_object_get(common, "io_uring_entries");
    if (json_is_integer(val)) {
        evpl_global_config_set_io_uring_entries(cfg, json_integer_value(val));
    }

    val = json_object_get(common, "preallocate_slabs");
    if (json_is_integer(val)) {
        evpl_global_config_set_preallocate_slabs(cfg, json_integer_value(val));
    }

    val = json_object_get(common, "preallocate_threads");
    if (json_is_integer(val)) {
        evpl_global_config_set_preallocate_threads(cfg, json_integer_value(val));
    }

    /* RoCEv2 traffic class: stamp this ToS byte on every RDMA QP so the fabric's
     * lossless priority (PFC) actually carries chimera traffic.  ToS = DSCP << 2,
     * so DSCP 26 -> 104.  Without it QPs default to ToS 0 (DSCP 0) and land in
     * the switch's default, lossy class regardless of PFC config. */
    val = json_object_get(common, "rdmacm_tos");
    if (json_is_integer(val)) {
        evpl_global_config_set_rdmacm_tos(cfg, (uint8_t) json_integer_value(val));
    }

    /* Entries in the receive queue that all RDMA connections of one thread
     * share on one device.  It has to cover the messages their peers may send
     * at once: 255 for each SMB Direct connection, plus what is waiting to be
     * reposted.  Each entry holds one receive buffer. */
    val = json_object_get(common, "rdmacm_srq_size");
    if (json_is_integer(val) && json_integer_value(val) > 0) {
        evpl_global_config_set_rdmacm_srq_size(cfg, (unsigned int) json_integer_value(val));
    }
} /* chimera_apply_common_config */

/*
 * Delegation-pool settings parsed from the shared top-level "common" section.
 * These are VFS-level parameters (the sync/async delegation thread pools live in
 * the VFS core), so they are honored identically by the server (daemon) and the
 * client (fio engine, client library).  Each field defaults to -1, meaning "not
 * set in the common section" -- the caller then leaves its own default (or a
 * value parsed from a legacy server/config section) untouched.
 */
struct chimera_common_delegation {
    int sync_delegation;            /* 0/1, or -1 if unset */
    int sync_delegation_threads;    /* >=0, or -1 if unset */
    int async_delegation;           /* 0/1, or -1 if unset */
    int async_delegation_threads;   /* >=0, or -1 if unset */
};

/*
 * Populate `out` from the "common" section's delegation keys (sync_delegation,
 * sync_delegation_threads, async_delegation, async_delegation_threads).  A
 * missing section or key leaves the corresponding field at -1.  `root` is the
 * parsed top-level config object (may be NULL).
 */
static inline void
chimera_common_delegation_config(
    json_t                           *root,
    struct chimera_common_delegation *out)
{
    json_t *common, *val;

    out->sync_delegation          = -1;
    out->sync_delegation_threads  = -1;
    out->async_delegation         = -1;
    out->async_delegation_threads = -1;

    if (!root) {
        return;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return;
    }

    val = json_object_get(common, "sync_delegation");
    if (json_is_boolean(val)) {
        out->sync_delegation = json_is_true(val);
    }

    val = json_object_get(common, "sync_delegation_threads");
    if (json_is_integer(val)) {
        out->sync_delegation_threads = (int) json_integer_value(val);
    }

    val = json_object_get(common, "async_delegation");
    if (json_is_boolean(val)) {
        out->async_delegation = json_is_true(val);
    }

    val = json_object_get(common, "async_delegation_threads");
    if (json_is_integer(val)) {
        out->async_delegation_threads = (int) json_integer_value(val);
    }
} /* chimera_common_delegation_config */

/*
 * Return the path configured in the shared "common" section's "metrics_file"
 * key, or NULL if the section or key is absent (or not a string).  This is the
 * file into which a process dumps a final Prometheus scrape at shutdown -- the
 * same exposition served live at :PORT/metrics -- so that metrics survive
 * process exit even when a run is too short to scrape while it is running.  The
 * returned pointer is owned by `root` and is only valid until json_decref(root);
 * copy it if it must outlive the parsed config.
 */
static inline const char *
chimera_common_metrics_file(json_t *root)
{
    json_t *common, *val;

    if (!root) {
        return NULL;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return NULL;
    }

    val = json_object_get(common, "metrics_file");
    if (json_is_string(val)) {
        return json_string_value(val);
    }

    return NULL;
} /* chimera_common_metrics_file */

/*
 * Number of liburcu call_rcu reclaim worker threads, from the shared "common"
 * section's "rcu_reclaim_threads" key.  This is a VFS-level setting (the workers
 * reclaim retired entries from the VFS fungible caches), so it is honored
 * identically by the server and the client.  Returns the configured value
 * (0 == one worker per CPU, the default reclaim parallelism; a positive value
 * caps the count) or -1 when the section or key is absent, meaning "unset" so
 * the caller leaves its own default in place.  `root` may be NULL.
 *
 * Ignored in a build without liburcu: the rwlock fallback has no such worker
 * pool (see src/common/chimera_rcu.h).  The key is still parsed and carried,
 * so a config file is portable between the two builds.
 */
static inline int
chimera_common_rcu_reclaim_threads(json_t *root)
{
    json_t *common, *val;

    if (!root) {
        return -1;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return -1;
    }

    val = json_object_get(common, "rcu_reclaim_threads");
    if (json_is_integer(val)) {
        return (int) json_integer_value(val);
    }

    return -1;
} /* chimera_common_rcu_reclaim_threads */

/*
 * Whether the VFS attribute cache is enabled, from the shared "common" section's
 * "attr_cache" boolean key.  The attr cache is a VFS-level facility used by both
 * the server and the client, so this is honored identically by both.  When
 * disabled the cache is not instantiated and nothing is inserted into or looked
 * up from it (the cache helpers no-op on a NULL cache).  Defaults to enabled
 * (returns 1) when the section or key is absent; `root` may be NULL.
 */
static inline int
chimera_common_attr_cache_enabled(json_t *root)
{
    json_t *common, *val;

    if (!root) {
        return 1;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return 1;
    }

    val = json_object_get(common, "attr_cache");
    if (json_is_boolean(val)) {
        return json_is_true(val) ? 1 : 0;
    }

    return 1;
} /* chimera_common_attr_cache_enabled */

/*
 * How long umount waits for a mount's open handles to be dropped before
 * giving up with EBUSY, from the shared "common" section's
 * "umount_timeout_ms" key.  Milliseconds; 0 means do not wait at all.
 *
 * The wait covers the sub-millisecond tail of ordinary activity -- a path
 * walk's reference on the mount root outlives the operation that took it --
 * so the default is generous against that and still far short of anything a
 * person would read as a hang.  A client genuinely holding a file open is
 * meant to hit the timeout and get EBUSY, not wedge the umount forever.
 */
static inline int
chimera_common_umount_timeout_ms(json_t *root)
{
    json_t *common, *val;

    if (!root) {
        return CHIMERA_COMMON_UMOUNT_TIMEOUT_MS_DEFAULT;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return CHIMERA_COMMON_UMOUNT_TIMEOUT_MS_DEFAULT;
    }

    val = json_object_get(common, "umount_timeout_ms");
    if (json_is_integer(val) && json_integer_value(val) >= 0) {
        return (int) json_integer_value(val);
    }

    return CHIMERA_COMMON_UMOUNT_TIMEOUT_MS_DEFAULT;
} /* chimera_common_umount_timeout_ms */

/*
 * Whether the VFS name (lookup) cache is enabled, from the shared "common"
 * section's "name_cache" boolean key.  Like the attr cache it is a VFS-level
 * facility used by both the server and the client, so this is honored
 * identically by both.  When disabled the cache is not instantiated and nothing
 * is inserted into, looked up from, or removed from it (the cache helpers no-op
 * on a NULL cache).  Defaults to enabled (returns 1) when the section or key is
 * absent; `root` may be NULL.
 */
static inline int
chimera_common_name_cache_enabled(json_t *root)
{
    json_t *common, *val;

    if (!root) {
        return 1;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return 1;
    }

    val = json_object_get(common, "name_cache");
    if (json_is_boolean(val)) {
        return json_is_true(val) ? 1 : 0;
    }

    return 1;
} /* chimera_common_name_cache_enabled */

/*
 * OpenTelemetry span tracing settings, parsed from the nested "tracing" object
 * in the shared top-level "common" section.  Tracing is OFF by default.  Exactly
 * one export destination is used: when grpc_endpoint is set spans go to an OTLP
 * collector over gRPC, otherwise when sqlite_path is set they go to a local
 * SQLite store (queryable with the otel-trace CLI).  sample_rate is the head
 * sampling probability in [0,1], defaulting to 0.001 (0.1%).
 *
 *   "common": { "tracing": { "enabled": true,
 *                            "sqlite_path": "/tmp/chimera-traces.db",
 *                            "grpc_endpoint": "127.0.0.1:4317",
 *                            "sample_rate": 0.001 } }
 *
 * String pointers are owned by `root` and valid only until json_decref(root).
 */
struct chimera_common_tracing {
    int         enabled;        /* default 0 */
    const char *sqlite_path;    /* default NULL */
    const char *grpc_endpoint;  /* default NULL ("host:port") */
    double      sample_rate;    /* default 0.001 */
};

static inline void
chimera_common_tracing_config(
    json_t                        *root,
    struct chimera_common_tracing *out)
{
    json_t *common, *tracing, *val;

    out->enabled       = 0;
    out->sqlite_path   = NULL;
    out->grpc_endpoint = NULL;
    out->sample_rate   = 0.001;

    if (!root) {
        return;
    }

    common = json_object_get(root, "common");
    if (!json_is_object(common)) {
        return;
    }

    tracing = json_object_get(common, "tracing");
    if (!json_is_object(tracing)) {
        return;
    }

    val = json_object_get(tracing, "enabled");
    if (json_is_boolean(val)) {
        out->enabled = json_is_true(val);
    }

    val = json_object_get(tracing, "sqlite_path");
    if (json_is_string(val)) {
        out->sqlite_path = json_string_value(val);
    }

    val = json_object_get(tracing, "grpc_endpoint");
    if (json_is_string(val)) {
        out->grpc_endpoint = json_string_value(val);
    }

    val = json_object_get(tracing, "sample_rate");
    if (json_is_real(val)) {
        out->sample_rate = json_real_value(val);
    } else if (json_is_integer(val)) {
        out->sample_rate = (double) json_integer_value(val);
    }
} /* chimera_common_tracing_config */
