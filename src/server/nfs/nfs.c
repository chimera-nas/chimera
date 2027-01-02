// SPDX-FileCopyrightText: 2025-2027 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include "common/rpc2_drain.h"
#include "server/server_inspect.h"
#include <utlist.h>
#include <fcntl.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */
#include <string.h>
#include <errno.h>
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */
#include "common/platform.h"

#include "nfs.h"
#include "server/protocol.h"
#include "server/server.h"
#include "vfs/vfs.h"
#include "vfs/vfs_mount_table.h"
#include "vfs/vfs_claim.h"
#include "evpl/evpl_rpc2.h"
#include "evpl/evpl_rpc2_gss.h"
#include "nfs_gss.h"
#include "nfs3_procs.h"
#include "nfs4_procs.h"
#include "nfs_mount.h"
#include "nfs_portmap.h"
#include "nfs_common.h"
#include "nfs_internal.h"
#include "nfs4_session.h"
#include "clientid_allocator.h"
#include "clientid_format.h"
#include <jansson.h>
#include <stdlib.h>
#include "nfs4_lease.h"
#include "nfs4_v40_drc.h"
#include "nfs4_drc.h"
#include "nfs_kv_keys.h"
#include "nfs4_callback.h"
#include "nfs_nlm.h"
#include "nfs_nlm_granted.h"
#include "nfs_nsm.h"
#include "prometheus-c.h"
#include "nfs_external_portmap.h"

#include "common/macros.h"

/* Export ids are held in uint16_t fields and stamped into a 16-bit wire
 * file-handle field; exports_by_id[] is sized by that id space, so any
 * uint16_t value indexes it safely.  The count cap must fit in the id space
 * or add_export() could admit more exports than there are ids to assign. */
_Static_assert(CHIMERA_NFS_EXPORT_ID_MAX == 65535u,
               "export id space must match the 16-bit wire file-handle field");
_Static_assert(CHIMERA_NFS_MAX_EXPORTS_DEFAULT <= CHIMERA_NFS_EXPORT_ID_MAX,
               "default export count cap must fit in the id space");

#define NFS_PROGIDX_PORTMAP_V2 0
#define NFS_PROGIDX_MOUNT_V3   1
#define NFS_PROGIDX_V3         2
#define NFS_PROGIDX_V4         3
#define NFS_PROGIDX_V4_CB      4
#define NFS_PROGIDX_MAX        5

static void
chimera_nfs_init_metrics(
    struct chimera_server_nfs_shared *shared,
    struct evpl_rpc2_program         *program)
{
    program->metrics = calloc(program->maxproc + 1, sizeof(struct prometheus_histogram_series *));

    for (int i = 0; i <= program->maxproc; i++) {
        program->metrics[i] = prometheus_histogram_create_series(shared->op_histogram,
                                                                 (const char *[]) { "name" },
                                                                 (const char *[]) { program->procs[i] },
                                                                 1);
    }
} /* chimera_nfs_init_metrics */

/*
 * Initialize the node's file-handle key.
 *
 * Honors the server.protocols.nfs.fh_sign config flag and resolves the
 * 128-bit key in priority order: an explicit 32-hex-char config key, then a
 * key persisted under state_dir, otherwise a freshly generated key that is
 * persisted for next time.  The key verifies V1 handles and seeds kid=1 of
 * the fleet keyring, which signs new handles: nodes sharing a KV store need
 * no configured key, and nodes with separate stores agree on kid=1 only if
 * they share server.protocols.nfs.fh_key.  Signing degrades to off if no key
 * can be obtained.
 */
static void
nfs_fh_key_init(
    struct chimera_server_nfs_shared   *shared,
    const struct chimera_server_config *config)
{
    const char *hexkey    = chimera_server_config_get_nfs_fh_key(config);
    const char *state_dir = chimera_server_config_get_state_dir(config);
    char        path[512];
    int         fd, i;

    shared->fh_sign = chimera_server_config_get_nfs_fh_sign(config);

    if (!shared->fh_sign) {
        return;
    }

    if (hexkey && *hexkey) {
        /* A configured key that is not exactly 32 hex chars is a typo, not a
         * request to fall back: silently ignoring it would leave each node
         * with its own persisted/random key, so handles minted on one node
         * fail verification on another.  Fail the same way a bad hex digit
         * does, loudly and with signing off. */
        if (strlen(hexkey) != 32) {
            chimera_nfs_error("server.protocols.nfs.fh_key must be 32 hex chars (128-bit key), "
                              "got %zu; disabling FH signing",
                              strlen(hexkey));
            shared->fh_sign = 0;
            return;
        }

        for (i = 0; i < 16; i++) {
            unsigned int byte;
            if (sscanf(hexkey + i * 2, "%2x", &byte) != 1) {
                chimera_nfs_error("Invalid server.protocols.nfs.fh_key hex; disabling FH signing");
                shared->fh_sign = 0;
                return;
            }
            shared->fh_key[i] = (uint8_t) byte;
        }
        chimera_nfs_info("NFS file-handle signing key sourced from config");
        return;
    }

    snprintf(path, sizeof(path), "%s/nfs_fh.key", state_dir);

    fd = open(path, O_RDONLY);
    if (fd >= 0) {
        ssize_t n = read(fd, shared->fh_key, sizeof(shared->fh_key));
        close(fd);
        if (n == (ssize_t) sizeof(shared->fh_key)) {
            chimera_nfs_info("Loaded NFS file-handle signing key from %s", path);
            return;
        }
        chimera_nfs_error("Short read of FH key %s; regenerating", path);
    }

    if (chimera_getrandom(shared->fh_key, sizeof(shared->fh_key)) != 0) {
        chimera_nfs_error("getrandom failed for FH key; disabling FH signing");
        shared->fh_sign = 0;
        return;
    }

    fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd >= 0) {
        if (write(fd, shared->fh_key, sizeof(shared->fh_key)) !=
            (ssize_t) sizeof(shared->fh_key)) {
            chimera_nfs_error("Failed to persist FH key to %s; handles will not "
                              "survive restart", path);
        }
        close(fd);
        chimera_nfs_info("Generated and persisted NFS file-handle signing key at %s",
                         path);
    } else {
        chimera_nfs_error("Could not persist FH key to %s (%s); handles will not "
                          "survive restart", path, strerror(errno));
    }
} /* nfs_fh_key_init */

/* Strict decimal parse of a supervisor-provided environment value. */
static int
nfs_clientid_env_uint(
    const char *name,
    uint64_t   *out)
{
    const char *v = getenv(name);
    char       *end;

    if (!v || !*v || *v < '0' || *v > '9') {
        return -1;
    }
    errno = 0;
    *out  = strtoull(v, &end, 10);
    return (errno || *end) ? -1 : 0;
} /* nfs_clientid_env_uint */

/*
 * Resolve the NFSv4 client ID allocator configuration (clientid_allocator.h).
 * The allocator never reads the environment; startup does, here:
 *
 *   1. server.protocols.nfs.versions.4.clientid_allocator, if configured, is
 *      used as given.  A Type 1 file holds a fixed Generation, so it is meant
 *      for tests, or for a supervisor that rewrites the file on every start;
 *      a Type 2 object has no Generation and takes its epoch from a VFS
 *      module (chimera_vfs_find_epoch_source);
 *   2. otherwise CHIMERA_NODE_ID / CHIMERA_INSTANCE / CHIMERA_GENERATION
 *      select local Type 1 (supervisor grant): all three must be present and
 *      decimal.  A unique Node ID and a fresh Generation on every start are
 *      the supervisor's responsibility;
 *   3. otherwise there is no client ID namespace.
 *
 * Configuring both is an error: with the file winning, a supervisor's fresh
 * Generation would be dropped and every restart would reissue the same IDs
 * (issue #1377).  A grant that was configured, either way, but is rejected (a
 * typo'd key, Node ID 0, a non-decimal or partial set of variables) is fatal
 * too: a typo must never be ignored.  Only when nothing was configured does
 * this return NULL (logged), and the caller then does not offer NFSv4 at all
 * (fail closed), rather than minting IDs nobody granted.
 */
static json_t *
nfs_clientid_resolve_config(struct chimera_server_nfs_shared *shared)
{
    const char                      *text = chimera_server_config_get_nfs4_clientid_allocator(shared->config);
    int                              have_env;
    json_t                          *cfg = NULL;
    json_error_t                     err;
    struct clientid_allocator_config acfg;
    int                              rc;

    have_env = getenv("CHIMERA_NODE_ID") || getenv("CHIMERA_INSTANCE") ||
        getenv("CHIMERA_GENERATION");

    if (text) {
        if (have_env) {
            chimera_nfs_fatal("server.protocols.nfs.versions.4.clientid_allocator and CHIMERA_NODE_ID/"
                              "INSTANCE/GENERATION are both set; configure one.  The "
                              "file's Generation is fixed, so it would reissue the "
                              "same client IDs on every restart");
        }
        cfg = json_loads(text, 0, &err);
        if (!cfg) {
            chimera_nfs_fatal("server.protocols.nfs.versions.4.clientid_allocator is not valid JSON: %s",
                              err.text);
        }
    } else if (have_env) {
        uint64_t node, instance, generation;

        if (nfs_clientid_env_uint("CHIMERA_NODE_ID", &node) ||
            nfs_clientid_env_uint("CHIMERA_INSTANCE", &instance) ||
            nfs_clientid_env_uint("CHIMERA_GENERATION", &generation)) {
            chimera_nfs_fatal("CHIMERA_NODE_ID, CHIMERA_INSTANCE and "
                              "CHIMERA_GENERATION must all be set to decimal "
                              "integers to use the supervisor-grant client ID "
                              "allocator (Type 1)");
        }
        cfg = json_pack("{s:i, s:s, s:i, s:{s:i, s:I, s:I, s:I}}",
                        "schema", 1, "backend", "local", "type", CLIENTID_TYPE_SUPERVISOR,
                        "kwargs", "version", 0, "node_id", (json_int_t) node,
                        "instance", (json_int_t) instance,
                        "generation", (json_int_t) generation);
    } else {
        chimera_nfs_error("No NFSv4 client ID namespace: set CHIMERA_NODE_ID, "
                          "CHIMERA_INSTANCE and CHIMERA_GENERATION (supervisor grant) "
                          "or configure server.protocols.nfs.versions.4.clientid_allocator");
        return NULL;
    }
    chimera_nfs_fatal_if(!cfg, "NFSv4 client ID allocator: out of memory");

    /* The "test" backend (delayed completion from a worker thread) is built
     * into every build that carries the tests.  Configuration alone must not
     * select it: the test harness opts in with CHIMERA_CLIENTID_TEST_BACKEND=1. */
    {
        const char *backend = json_string_value(json_object_get(cfg, "backend"));
        const char *optin   = getenv("CHIMERA_CLIENTID_TEST_BACKEND");

        if (backend && strcmp(backend, "test") == 0 &&
            !(optin && strcmp(optin, "1") == 0)) {
            chimera_nfs_fatal("server.protocols.nfs.versions.4.clientid_allocator: the \"test\" backend is for "
                              "the test suite only (it needs "
                              "CHIMERA_CLIENTID_TEST_BACKEND=1)");
        }
    }

    /* Type 2 ("node + epoch") needs a module-supplied epoch; every VFS
     * module has already registered (chimera_vfs_init, before any protocol
     * starts), so the lookup is safe here even though no module has
     * mounted or established a session yet -- that only affects when the
     * module's get_epoch starts returning nonzero, not whether it exists. */
    acfg.epoch_source         = NULL;
    acfg.epoch_source_private = NULL;
    if (json_integer_value(json_object_get(cfg, "type")) == CLIENTID_TYPE_NODE_EPOCH) {
        rc = chimera_vfs_find_epoch_source(shared->vfs, &acfg.epoch_source,
                                           &acfg.epoch_source_private);
        chimera_nfs_fatal_if(rc == EINVAL, "NFSv4 client ID allocator: more than one loaded "
                             "VFS module supplies a client ID epoch source");
        chimera_nfs_fatal_if(rc, "NFSv4 client ID allocator: the VFS module that supplies "
                             "the client ID epoch source is not usable (%s)", strerror(rc));
        chimera_nfs_fatal_if(!acfg.epoch_source, "NFSv4 client ID allocator is configured "
                             "for type 2 (\"node + epoch\") but no loaded VFS module "
                             "supplies an epoch source (struct chimera_vfs_module.get_epoch)");
    }

    acfg.json = cfg;
    rc        = clientid_allocator_supported(&acfg);
    if (rc) {
        chimera_nfs_fatal("NFSv4 client ID allocator configuration rejected (%s); "
                          "refusing to start rather than run without NFSv4",
                          rc == ENOTSUP ? "not supported by this build" : "invalid");
    }
    shared->clientid_epoch_source         = acfg.epoch_source;
    shared->clientid_epoch_source_private = acfg.epoch_source_private;
    return cfg;
} /* nfs_clientid_resolve_config */

/* ------------------------------------------------------------------ *
*  client ID allocator metrics                                       *
* ------------------------------------------------------------------ */

#define NFS4_CLIENTID_PLAIN_STATS 5
_Static_assert(NFS4_CLIENTID_METRIC_COUNT ==
               NFS4_CLIENTID_PLAIN_STATS + 2 * CLIENTID_STATUS_COUNT,
               "NFS4_CLIENTID_METRIC_COUNT out of step with the status set");

static const char *
nfs_clientid_metric_label(
    int    i,
    char  *buf,
    size_t len)
{
    static const char *const plain[NFS4_CLIENTID_PLAIN_STATS] = {
        "issued", "remaining", "pending", "failed", "unknown_status"
    };

    if (i < NFS4_CLIENTID_PLAIN_STATS) {
        return plain[i];
    }
    i -= NFS4_CLIENTID_PLAIN_STATS;
    snprintf(buf, len, "%s_%s", i < CLIENTID_STATUS_COUNT ? "rejected" : "failed",
             clientid_allocator_status_index_name(i % CLIENTID_STATUS_COUNT));
    return buf;
} /* nfs_clientid_metric_label */

static void
nfs_clientid_metrics_init(struct chimera_server_nfs_shared *shared)
{
    struct nfs4_clientid_metrics *cm = &shared->clientid_metrics;
    char                          buf[64];

    if (!shared->metrics) {
        return;
    }

    /* 0 tells a supervisor its grant was rejected without parsing the log. */
    cm->offered_gauge = prometheus_metrics_create_gauge(
        shared->metrics, "chimera_nfs4_offered",
        "1 if NFSv4 is offered, 0 if no usable client ID allocator was configured");
    cm->offered_series = prometheus_gauge_create_series(cm->offered_gauge, NULL, NULL, 0);
    cm->offered        = prometheus_gauge_series_create_instance(cm->offered_series);
    prometheus_gauge_set(cm->offered, shared->nfs4_offered ? 1 : 0);

    if (!shared->nfs4_offered) {
        return;
    }

    cm->alloc_gauge = prometheus_metrics_create_gauge(
        shared->metrics, "chimera_nfs4_clientid_allocator",
        "NFSv4 client ID allocator: IDs issued and remaining, requests pending, and "
        "cumulative failures and rejections by status");
    for (int i = 0; i < NFS4_CLIENTID_METRIC_COUNT; i++) {
        const char *label = nfs_clientid_metric_label(i, buf, sizeof(buf));

        cm->alloc_series[i] = prometheus_gauge_create_series(
            cm->alloc_gauge, (const char *[]) { "stat" }, (const char *[]) { label }, 1);
        cm->alloc[i] = prometheus_gauge_series_create_instance(cm->alloc_series[i]);
    }
} /* nfs_clientid_metrics_init */

static void
nfs_clientid_metrics_update(struct chimera_server_nfs_shared *shared)
{
    struct nfs4_clientid_metrics   *cm = &shared->clientid_metrics;
    struct clientid_allocator_stats st;
    uint64_t                        v[NFS4_CLIENTID_METRIC_COUNT];

    if (!cm->alloc_gauge || !shared->clientid_alloc) {
        return;
    }
    clientid_allocator_get_stats(shared->clientid_alloc, &st);
    v[0] = st.issued;
    v[1] = st.remaining;
    v[2] = st.pending;
    v[3] = st.failed;
    v[4] = st.unknown_status;
    for (int i = 0; i < CLIENTID_STATUS_COUNT; i++) {
        v[NFS4_CLIENTID_PLAIN_STATS + i]                         = st.rejected[i];
        v[NFS4_CLIENTID_PLAIN_STATS + CLIENTID_STATUS_COUNT + i] = st.failed_by_status[i];
    }
    for (int i = 0; i < NFS4_CLIENTID_METRIC_COUNT; i++) {
        prometheus_gauge_set(cm->alloc[i], (int64_t) v[i]);
    }
} /* nfs_clientid_metrics_update */

static void
nfs_clientid_metrics_destroy(struct chimera_server_nfs_shared *shared)
{
    struct nfs4_clientid_metrics *cm = &shared->clientid_metrics;

    if (cm->alloc_gauge) {
        for (int i = 0; i < NFS4_CLIENTID_METRIC_COUNT; i++) {
            prometheus_gauge_series_destroy_instance(cm->alloc_series[i], cm->alloc[i]);
            prometheus_gauge_destroy_series(cm->alloc_gauge, cm->alloc_series[i]);
        }
        prometheus_gauge_destroy(shared->metrics, cm->alloc_gauge);
    }
    if (cm->offered_gauge) {
        prometheus_gauge_series_destroy_instance(cm->offered_series, cm->offered);
        prometheus_gauge_destroy_series(cm->offered_gauge, cm->offered_series);
        prometheus_gauge_destroy(shared->metrics, cm->offered_gauge);
    }
} /* nfs_clientid_metrics_destroy */

/* Machine ID text (RFC 4122 UUID or the 32-hex /etc/machine-id) to raw bytes:
 * 32 hex digits, dashes ignored, become 16 bytes; anything else is used as its
 * own text bytes.  Never returns 0. */
static uint32_t
nfs_machine_id_bytes(
    const char *text,
    int         len,
    uint8_t    *out)
{
    uint8_t raw[16];
    int     nibbles = 0;
    bool    is_hex  = true;

    for (int i = 0; i < len && is_hex; i++) {
        int c = (unsigned char) text[i];
        int v;

        if (c == '-') {
            continue;
        }
        if (c >= '0' && c <= '9') {
            v = c - '0';
        } else if (c >= 'a' && c <= 'f') {
            v = c - 'a' + 10;
        } else if (c >= 'A' && c <= 'F') {
            v = c - 'A' + 10;
        } else {
            is_hex = false;
            break;
        }
        if (nibbles >= 32) {
            is_hex = false;
            break;
        }
        if (nibbles & 1) {
            raw[nibbles / 2] |= (uint8_t) v;
        } else {
            raw[nibbles / 2] = (uint8_t) (v << 4);
        }
        nibbles++;
    }

    if (is_hex && nibbles == 32) {
        memcpy(out, raw, 16);
        return 16;
    }

    if (len <= 0) {
        out[0] = 0;
        return 1;
    }

    memcpy(out, text, len);
    return (uint32_t) len;
} /* nfs_machine_id_bytes */

#define NFS_IDENTITY_HEX_MAX (2 * 64 + 4)

/* Hex for logging; long values are cut at 64 bytes and marked with "...". */
static void
nfs_identity_hex(
    const uint8_t *data,
    uint32_t       len,
    char          *out)
{
    uint32_t n = len > 64 ? 64 : len;
    char    *p = out;

    for (uint32_t i = 0; i < n; i++) {
        p += sprintf(p, "%02x", data[i]);
    }
    if (len > n) {
        strcpy(p, "...");
    } else {
        *p = '\0';
    }
} /* nfs_identity_hex */

/* Set a just-created server's placement policy, before any worker attaches.
 * The config setters admit only names libevpl knows, so a failure is a bug. */
static void
nfs_server_set_placement(
    struct evpl_rpc2_server *server,
    const char              *name)
{
    int rc = evpl_rpc2_server_set_placement(server, name);

    chimera_nfs_abort_if(rc, "failed to set connection placement '%s': %d", name, rc);
} /* nfs_server_set_placement */

/* A backend's "kept claims may be lost" report (chimera_vfs_claims_maybe_lost),
 * on whatever thread made it. */
static void
nfs_server_claims_lost(
    void    *arg,
    uint64_t reported_ns)
{
    nfs_recovery_claims_lost(arg, reported_ns);
} /* nfs_server_claims_lost */

static void *
nfs_server_init(
    const struct chimera_server_config *config,
    struct chimera_vfs                 *vfs,
    struct prometheus_metrics          *metrics)
{
    struct chimera_server_nfs_shared *shared;
    struct timespec                   now;
    struct evpl_rpc2_program         *programs[3];
    int                               nfs_rdma;
    const char                       *nfs_rdma_hostname;
    int                               nfs_rdma_port;
    int                               nfs_tcp_rdma_port;
    int                               nfs_lockmgr_port;
    int                               nfs_nsm_port;
    int                               nfs_mount_port;
    int                               nfs_portmap_port;
    int                               nfs_port;
    int                               data_server;
    int                               nfs3_disabled;
    int                               nprogs;
    int                               external_portmap;
    const char                       *portmap_hostname;
    const char                       *placement;
    enum chimera_tcp_flavor           tcp_flavor;

    if (!chimera_server_config_get_nfs_enabled(config)) {
        chimera_nfs_info("NFS server disabled (not enabled in config)");
        return NULL;
    }

    placement = chimera_server_config_get_nfs_connection_placement(config);
    chimera_nfs_info("NFS connection placement: %s", placement);

    nfs_port          = chimera_server_config_get_nfs_port(config);
    data_server       = chimera_server_config_get_nfs_data_server(config);
    nfs3_disabled     = chimera_server_config_get_nfs3_disabled(config);
    nfs_rdma          = chimera_server_config_get_nfs_rdma(config);
    nfs_rdma_hostname = chimera_server_config_get_nfs_rdma_hostname(config);
    nfs_rdma_port     = chimera_server_config_get_nfs_rdma_port(config);
    nfs_tcp_rdma_port = chimera_server_config_get_nfs_tcp_rdma_port(config);
    nfs_lockmgr_port  = chimera_server_config_get_nfs_lockmgr_port(config);
    nfs_nsm_port      = chimera_server_config_get_nfs_nsm_port(config);
    nfs_mount_port    = chimera_server_config_get_nfs_mount_port(config);
    nfs_portmap_port  = chimera_server_config_get_nfs_portmap_port(config);
    external_portmap  = chimera_server_config_get_external_portmap(config);
    portmap_hostname  = chimera_server_config_get_portmap_hostname(config);
    chimera_nfs_debug("NFS RDMA: %s", nfs_rdma ? "enabled" : "disabled");
    chimera_nfs_debug("NFS TCP-RDMA: %s (port %d)", nfs_tcp_rdma_port > 0 ? "enabled" : "disabled", nfs_tcp_rdma_port);
    chimera_nfs_debug("NFS Lock Manager port: %d", nfs_lockmgr_port);
    chimera_nfs_debug("NSM/statd port: %d", nfs_nsm_port);
    chimera_nfs_debug("External Portmap: %s", external_portmap ? "enabled" : "disabled");

    clock_gettime(CLOCK_REALTIME, &now);

    shared = calloc(1, sizeof(*shared));

    shared->config = config;
    atomic_init(&shared->stopping, 0);

    /* Concurrent-export count cap (distinct from the id space; see
     * exports_by_id commentary in nfs_common.h). */
    shared->max_exports = chimera_server_config_get_nfs_max_exports(config);

    nfs_fh_key_init(shared, config);

    /* RPCSEC_GSS (Kerberos): register the acceptor keytab once at startup.
     * Per-thread provider registration happens in nfs_server_thread_init. */
    shared->gss_enabled = chimera_server_config_get_nfs_kerberos_enabled(config);
    if (shared->gss_enabled) {
        chimera_nfs_abort_if(
            chimera_nfs_gss_init(chimera_server_config_get_nfs_kerberos_keytab(config)) != 0,
            "Unable to initialize the requested Kerberos provider");
        chimera_nfs_gss_set_principal_map(config);

        /* Reaping bounds for the process-wide context table.  The eviction
         * floor is left at libevpl's default. */
        evpl_rpc2_gss_set_limits(&(struct evpl_rpc2_gss_limits) {
            .idle_s       = chimera_server_config_get_nfs_kerberos_context_idle_s(config),
            .max_contexts = chimera_server_config_get_nfs_kerberos_context_max(config),
        });
        chimera_nfs_principal_map_set_only(
            chimera_server_config_get_nfs_principal_map_only(config));
        chimera_nfs_info("RPCSEC_GSS: Kerberos authentication enabled");
    } else if (chimera_server_config_get_nfs_principal_map_only(config)) {
        /* The log has no warning level; this follows the other ignored
         * settings, such as portmap_hostname below. */
        chimera_nfs_info("principal_map_only is ignored because Kerberos "
                         "is not enabled: the setting has no effect");
    }

    shared->portmap_hostname[0] = '\0';
    if (portmap_hostname) {
        if (external_portmap) {
            chimera_nfs_info("server.protocols.nfs.versions.3.portmap_hostname '%s' is ignored "
                             "because server.protocols.nfs.versions.3.external_portmap is enabled",
                             portmap_hostname);
        } else {
            if (!data_server && !nfs3_disabled) {
                chimera_server_resolve_ipv4(portmap_hostname,
                                            shared->portmap_hostname,
                                            sizeof(shared->portmap_hostname));
                chimera_nfs_debug("Portmap hostname '%s' resolved to %s",
                                  portmap_hostname, shared->portmap_hostname);
            }
        }
    }

    shared->vfs = vfs;

    /* Resolve this instance's node_id: explicit server.protocols.nfs.node_id
     * wins; else derive a stable id from the machine name (hostname +
     * /etc/machine-id), folded into 1..0xFFFE.  This namespaces every
     * persisted KV record and the stateid epoch, so N instances sharing one
     * backing store never collide and each reloads only its own state.  It
     * does not namespace client IDs: those come from the client ID
     * allocator's grant, whose Type 1 CHIMERA_NODE_ID (1..1023) is unrelated
     * to this node_id despite the name. */
    {
        int cfg_node = chimera_server_config_get_nfs4_node_id(config);

        if (cfg_node > 0 && cfg_node < 0xFFFF) {
            shared->node_id = (uint16_t) cfg_node;
        } else {
            uint32_t h = 2166136261u; /* FNV-1a/32 over the machine name */

            for (int i = 0; i < vfs->machine_name_len; i++) {
                h ^= (uint8_t) vfs->machine_name[i];
                h *= 16777619u;
            }
            shared->node_id = (uint16_t) ((h % 0xFFFEu) + 1u);
        }
        chimera_nfs_info("NFSv4 server node_id=%u (%s)", shared->node_id,
                         (cfg_node > 0) ? "configured" : "derived from machine name");
    }

    /* NFSv4.1 server identity.  The default scope and owner major ID derive
     * from the machine ID (not the chimera version, so they survive upgrades);
     * the scope and owner_major settings each override only their own field. */
    {
        uint8_t        mid[CHIMERA_NFS_IDENTITY_MAX];
        uint32_t       mid_len = nfs_machine_id_bytes(vfs->machine_id, vfs->machine_id_len, mid);
        const uint8_t *cfg_scope;
        const uint8_t *cfg_major;
        uint32_t       scope_len = chimera_server_config_get_nfs_server_scope(config, &cfg_scope);
        uint32_t       major_len = chimera_server_config_get_nfs_owner_major(config, &cfg_major);

        if (scope_len) {
            memcpy(shared->server_scope, cfg_scope, scope_len);
            shared->server_scope_len = scope_len;
        } else {
            memcpy(shared->server_scope, mid, mid_len);
            shared->server_scope_len = mid_len;
        }

        if (major_len) {
            memcpy(shared->owner_major, cfg_major, major_len);
            shared->owner_major_len = major_len;
        } else {
            memcpy(shared->owner_major, mid, mid_len);
            shared->owner_major_len = mid_len;
        }

        char scope_hex[NFS_IDENTITY_HEX_MAX];
        char major_hex[NFS_IDENTITY_HEX_MAX];

        nfs_identity_hex(shared->server_scope, shared->server_scope_len, scope_hex);
        nfs_identity_hex(shared->owner_major, shared->owner_major_len, major_hex);
        chimera_nfs_info("NFSv4.1 server identity: scope=%s (%s) owner_major=%s (%s) owner_minor=%u node_id=%u",
                         scope_hex, scope_len ? "configured" : "derived from machine ID",
                         major_hex, major_len ? "configured" : "derived from machine ID",
                         shared->node_id, shared->node_id);

        /* A scope without an owner major (or the reverse) leaves one field on
         * the machine ID, which servers on one machine share. */
        if (scope_len && !major_len) {
            chimera_nfs_error("server_scope is set but owner_major is not: the owner major ID is still "
                              "derived from the machine ID, so servers on this machine share it. "
                              "Set owner_major for servers that share no client state");
        }

        /* A machine ID that is not a 128-bit ID (no /etc/machine-id, so the
         * host ID or an opaque string was used) may be the same on many hosts. */
        if (mid_len != 16 && (!scope_len || !major_len)) {
            chimera_nfs_error("The machine ID is not a 128-bit ID (%u bytes), so the derived server "
                              "identity may be the same on other hosts. "
                              "Set server_scope and owner_major explicitly", mid_len);
        }
    }

    shared->nfs_verifier = now.tv_sec * 1000000000ULL + now.tv_nsec;

    chimera_nfs_abort_if(sizeof(shared->nfs_verifier) != NFS3_WRITEVERFSIZE,
                         "nfs_verifier size mismatch");

    NFS_MOUNT_V3_init(&shared->mount_v3);
    NFS_V3_init(&shared->nfs_v3);
    NFS_V4_init(&shared->nfs_v4);
    NFS_V4_CB_init(&shared->nfs_v4_cb);
    NLM_V4_init(&shared->nlm_v4);
    SM_INTER_V1_init(&shared->nsm_v1);

    shared->metrics      = metrics;
    shared->op_histogram = prometheus_metrics_create_histogram_time(metrics, "chimera_nfs_op_latency_nanoseconds",
                                                                    "The latency of NFS operations in nanoseconds", 34);

    /* NFS4.1 SEQUENCE replay cache metrics.  One counter with an "op"
     * label distinguishes outcomes; a gauge tracks total bytes held in
     * the cache across all sessions. */
    {
        struct nfs4_replay_metrics *rm = &shared->replay_metrics;

        rm->counter = prometheus_metrics_create_counter(
            metrics, "chimera_nfs4_replay_cache",
            "NFS4.1 SEQUENCE replay cache outcomes");
        rm->hit_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "hit" }, 1);
        rm->seq_misordered_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "seq_misordered" }, 1);
        rm->bad_slot_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "bad_slot" }, 1);
        rm->retry_uncached_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "retry_uncached" }, 1);
        rm->demoted_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "demoted" }, 1);

        rm->persist_held_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "persist_held" }, 1);
        rm->persist_wait_us_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "persist_wait_us" }, 1);
        rm->persist_failed_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "persist_failed" }, 1);
        rm->persist_deadline_series = prometheus_counter_create_series(
            rm->counter,
            (const char *[]) { "op" }, (const char *[]) { "persist_deadline" }, 1);

        rm->persist_held     = prometheus_counter_series_create_instance(rm->persist_held_series);
        rm->persist_wait_us  = prometheus_counter_series_create_instance(rm->persist_wait_us_series);
        rm->persist_failed   = prometheus_counter_series_create_instance(rm->persist_failed_series);
        rm->persist_deadline = prometheus_counter_series_create_instance(rm->persist_deadline_series);

        rm->hit            = prometheus_counter_series_create_instance(rm->hit_series);
        rm->seq_misordered = prometheus_counter_series_create_instance(rm->seq_misordered_series);
        rm->bad_slot       = prometheus_counter_series_create_instance(rm->bad_slot_series);
        rm->retry_uncached = prometheus_counter_series_create_instance(rm->retry_uncached_series);
        rm->demoted        = prometheus_counter_series_create_instance(rm->demoted_series);

        rm->bytes_gauge = prometheus_metrics_create_gauge(
            metrics, "chimera_nfs4_replay_cache_bytes",
            "Bytes currently held in the NFS4.1 SEQUENCE replay cache");
        rm->bytes_series = prometheus_gauge_create_series(
            rm->bytes_gauge, NULL, NULL, 0);
        rm->bytes_in_use = prometheus_gauge_series_create_instance(rm->bytes_series);
    }

    /* Number of NFSv4 clients and sessions currently registered. */
    {
        struct nfs4_table_metrics *tm = &shared->table_metrics;

        tm->clients_gauge = prometheus_metrics_create_gauge(
            metrics, "chimera_nfs4_clients",
            "NFSv4 clients currently registered with the server");
        tm->clients_series = prometheus_gauge_create_series(
            tm->clients_gauge, NULL, NULL, 0);
        tm->clients = prometheus_gauge_series_create_instance(tm->clients_series);

        tm->sessions_gauge = prometheus_metrics_create_gauge(
            metrics, "chimera_nfs4_sessions",
            "NFSv4.1 sessions currently held by the server");
        tm->sessions_series = prometheus_gauge_create_series(
            tm->sessions_gauge, NULL, NULL, 0);
        tm->sessions = prometheus_gauge_series_create_instance(tm->sessions_series);

        tm->by_state_gauge = prometheus_metrics_create_gauge(
            metrics, "chimera_nfs4_sessions_by_state",
            "NFSv4.1 sessions by lifecycle state, including retired sessions "
            "still referenced");
        for (int i = 0; i < NFS4_SESSION_NSTATES; i++) {
            const char *name = nfs4_session_state_label(i);

            tm->by_state_series[i] = prometheus_gauge_create_series(
                tm->by_state_gauge, (const char *[]) { "state" },
                (const char *[]) { name }, 1);
            tm->by_state[i] = prometheus_gauge_series_create_instance(
                tm->by_state_series[i]);
        }
    }

    if (shared->gss_enabled) {
        nfs_gss_metrics_init(metrics, &shared->gss_metrics);
    }

    nfs4_layout_metrics_init(shared);
    shared->nfs4_layout_table.owner = shared;

    if (!external_portmap) {
        /* PORTMAP V2 */
        PORTMAP_V2_init(&shared->portmap_v2);
        chimera_nfs_init_metrics(shared, &shared->portmap_v2.rpc2);
        shared->portmap_v2.recv_call_PMAPPROC_NULL    = chimera_portmap_null_v2;
        shared->portmap_v2.recv_call_PMAPPROC_GETPORT = chimera_portmap_getport_v2;
        shared->portmap_v2.recv_call_PMAPPROC_DUMP    = chimera_portmap_dump_v2;

        /* PORTMAP V3 (rpcbind) */
        PORTMAP_V3_init(&shared->portmap_v3);
        chimera_nfs_init_metrics(shared, &shared->portmap_v3.rpc2);
        shared->portmap_v3.recv_call_rpcbproc_getaddr = chimera_portmap_getaddr_v3;
        shared->portmap_v3.recv_call_rpcbproc_dump    = chimera_portmap_dump_v3;

        /* PORTMAP V4 (rpcbind) */
        PORTMAP_V4_init(&shared->portmap_v4);
        chimera_nfs_init_metrics(shared, &shared->portmap_v4.rpc2);
        shared->portmap_v4.recv_call_RPCBPROC_GETADDR = chimera_portmap_getaddr_v4;
        shared->portmap_v4.recv_call_RPCBPROC_DUMP    = chimera_portmap_dump_v4;
    }

    chimera_nfs_init_metrics(shared, &shared->mount_v3.rpc2);
    chimera_nfs_init_metrics(shared, &shared->nfs_v3.rpc2);
    chimera_nfs_init_metrics(shared, &shared->nfs_v4.rpc2);
    chimera_nfs_init_metrics(shared, &shared->nfs_v4_cb.rpc2);
    chimera_nfs_init_metrics(shared, &shared->nlm_v4.rpc2);

    shared->mount_v3.recv_call_MOUNTPROC3_NULL    = chimera_nfs_mount_null;
    shared->mount_v3.recv_call_MOUNTPROC3_MNT     = chimera_nfs_mount_mnt;
    shared->mount_v3.recv_call_MOUNTPROC3_DUMP    = chimera_nfs_mount_dump;
    shared->mount_v3.recv_call_MOUNTPROC3_UMNT    = chimera_nfs_mount_umnt;
    shared->mount_v3.recv_call_MOUNTPROC3_UMNTALL = chimera_nfs_mount_umntall;
    shared->mount_v3.recv_call_MOUNTPROC3_EXPORT  = chimera_nfs_mount_export;

    shared->nfs_v3.recv_call_NFSPROC3_NULL        = chimera_nfs3_null;
    shared->nfs_v3.recv_call_NFSPROC3_GETATTR     = chimera_nfs3_getattr;
    shared->nfs_v3.recv_call_NFSPROC3_SETATTR     = chimera_nfs3_setattr;
    shared->nfs_v3.recv_call_NFSPROC3_LOOKUP      = chimera_nfs3_lookup;
    shared->nfs_v3.recv_call_NFSPROC3_ACCESS      = chimera_nfs3_access;
    shared->nfs_v3.recv_call_NFSPROC3_READLINK    = chimera_nfs3_readlink;
    shared->nfs_v3.recv_call_NFSPROC3_READ        = chimera_nfs3_read;
    shared->nfs_v3.recv_call_NFSPROC3_WRITE       = chimera_nfs3_write;
    shared->nfs_v3.recv_call_NFSPROC3_MKDIR       = chimera_nfs3_mkdir;
    shared->nfs_v3.recv_call_NFSPROC3_MKNOD       = chimera_nfs3_mknod;
    shared->nfs_v3.recv_call_NFSPROC3_CREATE      = chimera_nfs3_create;
    shared->nfs_v3.recv_call_NFSPROC3_REMOVE      = chimera_nfs3_remove;
    shared->nfs_v3.recv_call_NFSPROC3_RMDIR       = chimera_nfs3_rmdir;
    shared->nfs_v3.recv_call_NFSPROC3_RENAME      = chimera_nfs3_rename;
    shared->nfs_v3.recv_call_NFSPROC3_LINK        = chimera_nfs3_link;
    shared->nfs_v3.recv_call_NFSPROC3_SYMLINK     = chimera_nfs3_symlink;
    shared->nfs_v3.recv_call_NFSPROC3_READDIR     = chimera_nfs3_readdir;
    shared->nfs_v3.recv_call_NFSPROC3_READDIRPLUS = chimera_nfs3_readdirplus;
    shared->nfs_v3.recv_call_NFSPROC3_FSSTAT      = chimera_nfs3_fsstat;
    shared->nfs_v3.recv_call_NFSPROC3_FSINFO      = chimera_nfs3_fsinfo;
    shared->nfs_v3.recv_call_NFSPROC3_PATHCONF    = chimera_nfs3_pathconf;
    shared->nfs_v3.recv_call_NFSPROC3_COMMIT      = chimera_nfs3_commit;

    shared->nfs_v4.recv_call_NFSPROC4_NULL     = chimera_nfs4_null;
    shared->nfs_v4.recv_call_NFSPROC4_COMPOUND = chimera_nfs4_compound;

    shared->nlm_v4.recv_call_NLMPROC4_NULL        = chimera_nfs_nlm4_null;
    shared->nlm_v4.recv_call_NLMPROC4_TEST        = chimera_nfs_nlm4_test;
    shared->nlm_v4.recv_call_NLMPROC4_LOCK        = chimera_nfs_nlm4_lock;
    shared->nlm_v4.recv_call_NLMPROC4_CANCEL      = chimera_nfs_nlm4_cancel;
    shared->nlm_v4.recv_call_NLMPROC4_UNLOCK      = chimera_nfs_nlm4_unlock;
    shared->nlm_v4.recv_call_NLMPROC4_GRANTED     = chimera_nfs_nlm4_granted;
    shared->nlm_v4.recv_call_NLMPROC4_TEST_MSG    = chimera_nfs_nlm4_test_msg;
    shared->nlm_v4.recv_call_NLMPROC4_LOCK_MSG    = chimera_nfs_nlm4_lock_msg;
    shared->nlm_v4.recv_call_NLMPROC4_CANCEL_MSG  = chimera_nfs_nlm4_cancel_msg;
    shared->nlm_v4.recv_call_NLMPROC4_UNLOCK_MSG  = chimera_nfs_nlm4_unlock_msg;
    shared->nlm_v4.recv_call_NLMPROC4_GRANTED_MSG = chimera_nfs_nlm4_granted_msg;
    shared->nlm_v4.recv_call_NLMPROC4_TEST_RES    = chimera_nfs_nlm4_test_res;
    shared->nlm_v4.recv_call_NLMPROC4_LOCK_RES    = chimera_nfs_nlm4_lock_res;
    shared->nlm_v4.recv_call_NLMPROC4_CANCEL_RES  = chimera_nfs_nlm4_cancel_res;
    shared->nlm_v4.recv_call_NLMPROC4_UNLOCK_RES  = chimera_nfs_nlm4_unlock_res;
    shared->nlm_v4.recv_call_NLMPROC4_GRANTED_RES = chimera_nfs_nlm4_granted_res;
    shared->nlm_v4.recv_call_NLMPROC4_RESERVED_16 = chimera_nfs_nlm4_reserved_16;
    shared->nlm_v4.recv_call_NLMPROC4_RESERVED_17 = chimera_nfs_nlm4_reserved_17;
    shared->nlm_v4.recv_call_NLMPROC4_RESERVED_18 = chimera_nfs_nlm4_reserved_18;
    shared->nlm_v4.recv_call_NLMPROC4_RESERVED_19 = chimera_nfs_nlm4_reserved_19;
    shared->nlm_v4.recv_call_NLMPROC4_SHARE       = chimera_nfs_nlm4_share;
    shared->nlm_v4.recv_call_NLMPROC4_UNSHARE     = chimera_nfs_nlm4_unshare;
    shared->nlm_v4.recv_call_NLMPROC4_NM_LOCK     = chimera_nfs_nlm4_nm_lock;
    shared->nlm_v4.recv_call_NLMPROC4_FREE_ALL    = chimera_nfs_nlm4_free_all;

    shared->nsm_v1.recv_call_SM_NULL       = chimera_nfs_sm_null;
    shared->nsm_v1.recv_call_SM_STAT       = chimera_nfs_sm_stat;
    shared->nsm_v1.recv_call_SM_MON        = chimera_nfs_sm_mon;
    shared->nsm_v1.recv_call_SM_UNMON      = chimera_nfs_sm_unmon;
    shared->nsm_v1.recv_call_SM_UNMON_ALL  = chimera_nfs_sm_unmon_all;
    shared->nsm_v1.recv_call_SM_SIMU_CRASH = chimera_nfs_sm_simu_crash;
    shared->nsm_v1.recv_call_SM_NOTIFY     = chimera_nfs_sm_notify;

    nfs4_client_table_init(&shared->nfs4_shared_clients);

    shared->clientid_config = nfs_clientid_resolve_config(shared);
    shared->nfs4_offered    = shared->clientid_config != NULL;
    if (!shared->nfs4_offered) {
        chimera_nfs_error("NFSv4 is NOT offered: no usable client ID allocator "
                          "(NFSv3 is unaffected)");
    }
    nfs_clientid_metrics_init(shared);
    shared->clientid_metrics_update = nfs_clientid_metrics_update;
    nfs_state_table_init(&shared->nfs4_state_table, shared->node_id);
    shared->nfs4_state_table.claim_session_end = nfs4_claim_session_end;
    shared->nfs4_state_table.claim_session_ctx = &shared->nfs4_shared_clients;
    nfs_layout_table_init(&shared->nfs4_layout_table);
    nfs3_drc_init(&shared->nfs3_drc, CHIMERA_KV_TYPE_NFS3_REPLY);
    nfs4_v40_drc_init(&shared->v40_drc);
    nfs4_drc_hydra_init(shared);
    /* The NFSv3 duplicate-request cache wraps the NFS_V3 call dispatcher; only
     * install the wrapper when enabled so a disabled server keeps the direct
     * (zero-overhead) path. */
    if (chimera_server_config_get_nfs3_drc(config)) {
        nfs3_drc_install(shared,
                         chimera_server_config_get_nfs3_drc_persist(config));
    }
    /* The NFSv4.0 reply cache is always installed.  It is keyed per connection,
     * so it is bounded by the connections that are open and there is nothing to
     * opt out of; a server without it would answer a retransmitted CREATE with
     * NFS4ERR_EXIST.  server.protocols.nfs.versions.4.drc gates NFSv4.1
     * reply-cache persistence and has no bearing here. */
    nfs4_v40_drc_install(shared);
    evpl_mutex_init(&shared->nfs4_pnfs_devcache.lock, NULL);
    shared->nfs4_pnfs_devcache.count = 0;
    evpl_mutex_init(&shared->cb_threads_lock, NULL);
    shared->cb_threads = NULL;

    /* Phase 3: lease defaults.  Per RFC 7530 §10.2.3, the lease_time
     * attribute reported via FATTR4_LEASE_TIME governs how often 4.0 clients
     * send RENEW. */
    shared->nfs_lease_time_s    = chimera_server_config_get_nfs4_lease_time(config);
    shared->nfs_grace_time_s    = chimera_server_config_get_nfs4_grace_time(config);
    shared->nfs_courtesy_time_s = chimera_server_config_get_nfs4_courtesy_time(config);
    shared->nfs4_max_slots      = (uint32_t) chimera_server_config_get_nfs4_session_slots(config);
    if (shared->nfs4_max_slots == 0) {
        shared->nfs4_max_slots = NFS4_MAX_REPLY_CACHE_SLOTS;
    }

    /* A held NFSv3 retransmit may wait out an NFSv4 delegation recall, which
     * lasts up to a lease (nfs3_drc.c). */
    nfs3_drc_set_lease_time(&shared->nfs3_drc, shared->nfs_lease_time_s);

    /* Server-reboot recovery / grace window.  Records the VFS, lease and
     * grace times for the cold-start load, which nfs_server_start runs
     * synchronously before the listeners are bound (nfs_recovery_cold_start). */
    nfs_recovery_load(&shared->nfs4_recovery,
                      shared->vfs,
                      shared->node_id,
                      shared->nfs_lease_time_s,
                      shared->nfs_grace_time_s,
                      chimera_server_config_get_nfs4_drc(config));
    chimera_vfs_claims_lost_listen(&shared->claims_lost_cb,
                                   nfs_server_claims_lost, &shared->nfs4_recovery);

    /* A backend that keeps range claims for a client across a server restart
     * keeps them for the grace period, no longer, and keeps none when the
     * recovery store is the in-memory one (known only after the load above). */
    if (shared->vfs && shared->vfs->vfs_state) {
        chimera_vfs_claim_set_session_keep_ms(
            shared->vfs->vfs_state,
            nfs_recovery_session_keep_ms(&shared->nfs4_recovery,
                                         (uint32_t) shared->nfs_grace_time_s));
    }

    /* Client recovery records name their owner by node_id.  A derived id
     * changes with the machine name, chimera version included: after an
     * upgrade this node finds none of its own records, and they look like a
     * dead peer's to it. */
    if (!shared->nfs4_recovery.persistence_disabled) {
        int cfg_node = chimera_server_config_get_nfs4_node_id(config);

        if (cfg_node <= 0 || cfg_node >= 0xFFFF) {
            chimera_nfs_info("NFSv4 client recovery is persisted with a derived "
                             "node_id: pin server.protocols.nfs.node_id, or clients lose "
                             "reclaim across an upgrade or a hostname change");
        }
    }

    nfs_fh_keyring_init(&shared->nfs_fh_keyring, shared->node_id,
                        shared->nfs4_recovery.persistence_disabled);

    nlm_state_init(&shared->nlm_state,
                   chimera_server_config_get_state_dir(config));

    nsm_state_init(&shared->nsm_state, shared->vfs,
                   chimera_server_config_get_nfs3_nsm_persist(config),
                   chimera_server_config_get_nfs_nsm_name(config),
                   shared->node_id,
                   chimera_server_config_get_nfs3_nsm_monitor_expiry(config));

    /* Monitor records are keyed by node_id, so the restarted instance finds
     * them only if it derives the same id.  The derived id hashes the machine
     * name -- hostname, chimera version and machine id -- and changes whenever
     * any of them does (an upgrade, a container recreated without a fixed
     * hostname): the restart then scans an empty band, notifies no lock holder
     * and ends the NLM grace window at once. */
    if (!shared->nsm_state.persistence_disabled) {
        int cfg_node = chimera_server_config_get_nfs4_node_id(config);

        if (cfg_node <= 0 || cfg_node >= 0xFFFF) {
            chimera_nfs_info("NSM persistence is on with a derived node_id: "
                             "NLM lock reclaim across a restart needs a stable "
                             "id, so pin server.protocols.nfs.node_id if the hostname, "
                             "machine-id or chimera version can change between "
                             "restarts (an upgrade changes the version)");
        }
    }

    /* Every endpoint below goes through the flavor helper rather than
     * evpl_endpoint_create() directly, so that a run configured for the
     * in-process transport names its services instead of binding ports.  The
     * port still identifies the service either way. */
    tcp_flavor = chimera_server_config_get_tcp_flavor(config);

    nfs_set_callback_tcp_flavor(tcp_flavor);

    shared->nfs_endpoint = chimera_tcp_flavor_endpoint_create(tcp_flavor, "0.0.0.0", nfs_port);

    /* A pNFS data server (clients reach it by file handle for READ/WRITE) and an
     * NFSv4-only server (nfs3_disabled) needs only the NFS service; skip portmap/mountd/NLM/NSM
     * so neither collides with a co-located metadata server or host rpc.statd/lockd. */
    if (data_server || nfs3_disabled) {
        if (data_server) {
            chimera_nfs_info("NFS data-server mode: binding only the NFS service on port %d", nfs_port);
        }
        if (nfs3_disabled) {
            chimera_nfs_info("NFSv3 disabled: serving only NFSv4 on port %d", nfs_port);
        }
        shared->mount_endpoint   = NULL;
        shared->mount_server     = NULL;
        shared->nlm_endpoint     = NULL;
        shared->nlm_server       = NULL;
        shared->nsm_endpoint     = NULL;
        shared->nsm_server       = NULL;
        shared->portmap_endpoint = NULL;
        shared->portmap_server   = NULL;
    }

    if (data_server && nfs3_disabled) {
        chimera_nfs_info("NFSv3 disabled with data-server mode: a pNFS data server's"
                         " version defaults to 3 which can result in failed IO");
    }

    if (!data_server && !nfs3_disabled) {
        shared->mount_endpoint = chimera_tcp_flavor_endpoint_create(tcp_flavor, "0.0.0.0", nfs_mount_port);
    }

    if (nfs_tcp_rdma_port > 0) {
        /* TCP-RDMA enabled - use TCP-RDMA port (hostname falls back to 0.0.0.0 if not set) */
        const char *rdma_host = nfs_rdma_hostname ? nfs_rdma_hostname : "0.0.0.0";
        shared->nfs_rdma_endpoint = chimera_tcp_flavor_endpoint_create(tcp_flavor, rdma_host, nfs_tcp_rdma_port);
    } else if (nfs_rdma) {
        /* Native RDMA enabled */
        shared->nfs_rdma_endpoint = chimera_tcp_flavor_endpoint_create(tcp_flavor, nfs_rdma_hostname, nfs_rdma_port);
    }
    if (!data_server && !nfs3_disabled) {
        if (external_portmap) {
            chimera_nfs_debug("Using external portmap/rpcbind services");
            shared->portmap_server   = NULL;
            shared->portmap_endpoint = NULL;
        } else {
            chimera_nfs_debug("Initializing internal portmap support");
            shared->portmap_endpoint = chimera_tcp_flavor_endpoint_create(tcp_flavor, "0.0.0.0", nfs_portmap_port);
            programs[0]              = &shared->portmap_v2.rpc2;
            programs[1]              = &shared->portmap_v3.rpc2;
            programs[2]              = &shared->portmap_v4.rpc2;
            shared->portmap_server   = evpl_rpc2_server_init(programs, 3);
            nfs_server_set_placement(shared->portmap_server, placement);
            portmap_set_nfs4_offered(shared->nfs4_offered);
            portmap_set_nlm_port(nfs_lockmgr_port);
            portmap_set_nsm_port(nfs_nsm_port);
        }

        chimera_nfs_debug("Initializing NFS mountd server");
        programs[0]          = &shared->mount_v3.rpc2;
        shared->mount_server = evpl_rpc2_server_init(programs, 1);
        nfs_server_set_placement(shared->mount_server, placement);
    }

    chimera_nfs_debug("Initializing NFS server");
    nprogs = 0;
    if (!nfs3_disabled) {
        programs[nprogs++] = &shared->nfs_v3.rpc2;
    }
    /* Without a usable client ID allocator NFSv4 cannot register clients, so
     * it is not offered at all: clients see a version mismatch and fall back
     * to NFSv3, rather than mounting and failing every registration. */
    if (shared->nfs4_offered) {
        programs[nprogs++] = &shared->nfs_v4.rpc2;
        programs[nprogs++] = &shared->nfs_v4_cb.rpc2;
    }

    /* nfs3_disabled asks for NFSv4 only; with NFSv4 unavailable too there is
    * nothing to serve, so refuse to start rather than listen for nothing. */
    chimera_nfs_fatal_if(nprogs == 0,
                         "NFSv3 is disabled (server.protocols.nfs.versions.3.enabled is false) "
                         "and NFSv4 is not offered "
                         "(no client ID namespace was granted): nothing to serve");

    shared->nfs_server = evpl_rpc2_server_init(programs, nprogs);
    nfs_server_set_placement(shared->nfs_server, placement);

    if (!data_server && !nfs3_disabled) {
        chimera_nfs_debug("Initializing NFS lock manager server on port %d", nfs_lockmgr_port);
        shared->nlm_endpoint = chimera_tcp_flavor_endpoint_create(tcp_flavor, "0.0.0.0", nfs_lockmgr_port);
        programs[0]          = &shared->nlm_v4.rpc2;
        shared->nlm_server   = evpl_rpc2_server_init(programs, 1);
        nfs_server_set_placement(shared->nlm_server, placement);

        chimera_nfs_debug("Initializing NSM/statd server on port %d", nfs_nsm_port);
        shared->nsm_endpoint = chimera_tcp_flavor_endpoint_create(tcp_flavor, "0.0.0.0", nfs_nsm_port);
        programs[0]          = &shared->nsm_v1.rpc2;
        shared->nsm_server   = evpl_rpc2_server_init(programs, 1);
        nfs_server_set_placement(shared->nsm_server, placement);
    }

    nlm_state_load(&shared->nlm_state);

    /* Enter the NLM post-restart grace window so clients can reclaim the locks
     * they held before this server (re)started.  Only meaningful when state is
     * persistent: on a non-persistent KV backend the NSM monitor list is lost
     * across a restart, so there is nothing to reclaim and no notifies are sent
     * -- skip grace to avoid pointlessly blocking fresh locks for 90s.  The
     * server.protocols.nfs.versions.3.nsm_persist switch sets
     * persistence_disabled the same way, so grace is skipped when NSM state is
     * held in memory on a persistent store too.
     * Phase 2 holds this window open until the cold-start monitor scan
     * completes and ends it early when the scan finds no monitors.  It also
     * ends NLM_GRACE_SETTLE_SECS after every reloaded host answered the
     * reboot notify (nsm_cold_notify_done); otherwise it runs its full
     * length. */
    if (!data_server && !shared->nsm_state.persistence_disabled && !nfs3_disabled) {
        nlm_state_begin_grace(&shared->nlm_state);
        chimera_nfs_info("NLM entering %d-second grace period for lock reclaim",
                         NLM_GRACE_PERIOD_SECS);
    }

    evpl_mutex_init(&shared->exports_lock, NULL);
    evpl_mutex_init(&shared->mount_entries_lock, NULL);
    return shared;
} /* nfs_server_init */



/* See nfs_common.h: cached because the callback paths have no config to
 * consult when they need to build an endpoint. */
static enum chimera_tcp_flavor NfsCallbackTcpFlavor = CHIMERA_TCP_FLAVOR_PLAIN;

void
nfs_set_callback_tcp_flavor(enum chimera_tcp_flavor flavor)
{
    NfsCallbackTcpFlavor = flavor;
} /* nfs_set_callback_tcp_flavor */

enum chimera_tcp_flavor
nfs_callback_tcp_flavor(void)
{
    return NfsCallbackTcpFlavor;
} /* nfs_callback_tcp_flavor */

void
nfs_server_start(void *arg)
{
    struct chimera_server_nfs_shared *shared = arg;
    enum evpl_protocol_id             rdma_protocol;
    enum evpl_protocol_id             stream_protocol;
    int                               rc;

    /* Reload the persisted client records and open the grace window before a
     * single connection can be accepted: the first EXCHANGE_ID after a restart
     * must find the load finished, not race it. */
    nfs_recovery_cold_start(&shared->nfs4_recovery);

    /* The boot epoch is final now: fold it into every setclientid_confirm
     * verifier (client IDs come from the allocator), still before any client
     * can register. */
    nfs4_client_table_set_boot(&shared->nfs4_shared_clients,
                               shared->nfs4_recovery.current_boot_id);

    /* The client ID allocator, likewise before any listener. */
    if (shared->nfs4_offered) {
        struct clientid_allocator_config acfg;

        acfg.json                 = shared->clientid_config;
        acfg.epoch_source         = shared->clientid_epoch_source;
        acfg.epoch_source_private = shared->clientid_epoch_source_private;
        rc                        = clientid_allocator_create(&acfg, &shared->clientid_alloc);
        chimera_nfs_abort_if(rc, "failed to create the NFSv4 client ID allocator: %d", rc);
    }

    /* Likewise no handle may be minted or verified before the fleet FH keyring
     * is loaded (or the fleet's first key minted). */
    if (shared->fh_sign) {
        nfs_fh_keyring_load(&shared->nfs_fh_keyring, shared->vfs, shared->fh_key);
    }

    /* One transport for every service this server offers.  The auxiliary ones
     * used to name EVPL_STREAM_SOCKET_TCP outright, which meant they ignored
     * the configured flavor and would have stayed on TCP while the NFS service
     * moved -- and under inproc they would have been reached by a name nobody
     * was listening on. */
    stream_protocol = chimera_server_config_get_tcp_stream_protocol(shared->config);

    /* evpl_rpc2_server_start reports a listen it could not establish -- a port
     * already in use, an address that cannot be bound.  A server that carried
     * on regardless would come up advertising a service nothing is listening
     * on, so every one of these is checked; there is no useful recovery at
     * this point, so the failure is fatal and named. */
    rc = evpl_rpc2_server_start(shared->nfs_server,
                                stream_protocol,
                                shared->nfs_endpoint);
    chimera_nfs_abort_if(rc, "failed to start the NFS server");

    if (shared->nfs_rdma_endpoint) {
        /* Use TCP-RDMA emulation when nfs_tcp_rdma_port > 0, otherwise use native
         * RDMA -- or the in-process transport, which carries the chunk framing
         * of either. */
        rdma_protocol = chimera_tcp_flavor_to_rdma_protocol(
            chimera_server_config_get_tcp_flavor(shared->config),
            chimera_server_config_get_nfs_tcp_rdma_port(shared->config) > 0);
        rc = evpl_rpc2_server_start(shared->nfs_server, rdma_protocol, shared->nfs_rdma_endpoint);
        chimera_nfs_abort_if(rc, "failed to start the NFS RDMA server");
    }

    if (shared->mount_server) {
        rc = evpl_rpc2_server_start(shared->mount_server, stream_protocol, shared->mount_endpoint);
        chimera_nfs_abort_if(rc, "failed to start the MOUNT server");
    }
    if (shared->nlm_server) {
        rc = evpl_rpc2_server_start(shared->nlm_server, stream_protocol, shared->nlm_endpoint);
        chimera_nfs_abort_if(rc, "failed to start the NLM server");
    }
    if (shared->nsm_server) {
        rc = evpl_rpc2_server_start(shared->nsm_server, stream_protocol, shared->nsm_endpoint);
        chimera_nfs_abort_if(rc, "failed to start the NSM server");
    }

    /* A data server or nfs3_disabled server registers no portmap services (it skips the auxiliary
     * protocols entirely). */
    if (!chimera_server_config_get_nfs_data_server(shared->config) &&
        !chimera_server_config_get_nfs3_disabled(shared->config)) {
        if (shared->portmap_server) {
            rc = evpl_rpc2_server_start(shared->portmap_server, stream_protocol, shared->portmap_endpoint);
            chimera_nfs_abort_if(rc, "failed to start the PORTMAP server");
        } else {
            register_nfs_rpc_services(chimera_server_config_get_nfs_lockmgr_port(shared->config),
                                      chimera_server_config_get_nfs_nsm_port(shared->config));
        }
    }

} /* nfs_server_start */

void
nfs_server_stop(void *arg)
{
    struct chimera_server_nfs_shared *shared = arg;

    /* Before anything closes a connection: chimera_server_destroy calls this
     * ahead of the thread-pool teardown that closes every accepted connection,
     * and the DISCONNECTED path reads the flag to keep NSM monitor records. */
    atomic_store(&shared->stopping, 1);

    /* Admit no new client ID allocations; those already accepted still
     * complete, and each NFS thread drains its own before it goes
     * (nfs_server_thread_destroy). */
    clientid_allocator_shutdown(shared->clientid_alloc);

    if (shared->mount_server) {
        evpl_rpc2_server_stop(shared->mount_server);
    }
    evpl_rpc2_server_stop(shared->nfs_server);
    if (shared->nlm_server) {
        evpl_rpc2_server_stop(shared->nlm_server);
    }
    if (shared->nsm_server) {
        evpl_rpc2_server_stop(shared->nsm_server);
    }

    /* Mirror server start. A data server or nfs3_disabled server never registers
     * portmap services, unregister only what start registered */
    if (!chimera_server_config_get_nfs_data_server(shared->config) &&
        !chimera_server_config_get_nfs3_disabled(shared->config)) {
        if (shared->portmap_server) {
            evpl_rpc2_server_stop(shared->portmap_server);
        } else {
            unregister_nfs_rpc_services(chimera_server_config_get_nfs_lockmgr_port(shared->config),
                                        chimera_server_config_get_nfs_nsm_port(shared->config));
        }
    }

} /* nfs_server_stop */

static void
nfs_server_destroy(void *data)
{
    struct chimera_server_nfs_shared *shared = data;
    struct chimera_nfs_export        *export;
    struct chimera_nfs_mount_entry   *mount_entry;
    struct evpl                      *evpl;
    struct chimera_vfs_thread        *vfs_thread;

    /* Create a temporary evpl and VFS thread for releasing handles */
    evpl       = evpl_create(NULL);
    vfs_thread = chimera_vfs_thread_init(evpl, shared->vfs);

    /* Tear down every client's unified state hierarchy.  This walks
     * owners → states → locks, releasing the dup'd VFS handles and freeing
     * the structs and slot table entries. */
    nfs4_client_table_destroy_unified(&shared->nfs4_shared_clients,
                                      &shared->nfs4_state_table,
                                      vfs_thread);

    /* Drain all in-flight VFS operations before destroying the thread.
     * This ensures delegation threads complete before we free the thread. */
    chimera_vfs_thread_drain(vfs_thread);

    /* Destroy temporary VFS thread and evpl */
    chimera_vfs_thread_destroy(vfs_thread);
    evpl_destroy(evpl);

    /* evpl_destroy(evpl) above already drained the conns and fired
     * NOTIFY_DISCONNECTED for each one, which dropped every conn's
     * association ref via nfs4_assoc_conn_close.  Free the rpc2
     * servers and then drop the hash table's refs -- with no conn refs
     * outstanding, refcount reaches zero and the sessions are freed in
     * nfs4_client_table_free. */
    if (shared->mount_server) {
        evpl_rpc2_server_destroy(shared->mount_server);
    }
    evpl_rpc2_server_destroy(shared->nfs_server);
    if (shared->nlm_server) {
        evpl_rpc2_server_destroy(shared->nlm_server);
    }
    if (shared->nsm_server) {
        evpl_rpc2_server_destroy(shared->nsm_server);
    }

    if (shared->portmap_server) {
        evpl_rpc2_server_destroy(shared->portmap_server);
    }

    /* The portmap programs' per-proc metrics are allocated whenever an internal
     * portmap was configured, which is not the same as ending up with a portmap
     * *server*: a data server or a nfs3_disabled server initializes the programs
     * and then discards the server, because it binds only the NFS service.
     * Free on the condition they were allocated under, not on the server pointer. */
    if (!chimera_server_config_get_external_portmap(shared->config)) {
        free(shared->portmap_v2.rpc2.metrics);
        free(shared->portmap_v3.rpc2.metrics);
        free(shared->portmap_v4.rpc2.metrics);
    }

    /* Close out all the nfs4 session state */
    nfs4_client_table_free(&shared->nfs4_shared_clients);

    /* All unified state slots have been freed via destroy_unified above;
     * this just frees the shard arrays and per-shard locks. */
    nfs_state_table_free(&shared->nfs4_state_table, NULL);
    nfs_layout_table_destroy(&shared->nfs4_layout_table);
    evpl_mutex_destroy(&shared->nfs4_pnfs_devcache.lock);
    evpl_mutex_destroy(&shared->cb_threads_lock);

    chimera_vfs_claims_lost_unlisten(&shared->claims_lost_cb);
    nfs_recovery_free(&shared->nfs4_recovery);
    nfs_fh_keyring_free(&shared->nfs_fh_keyring);

    nfs4_layout_metrics_destroy(shared);

    if (shared->op_histogram) {
        prometheus_histogram_destroy(shared->metrics, shared->op_histogram);
    }

    nfs_clientid_metrics_destroy(shared);

    if (shared->gss_enabled) {
        nfs_gss_metrics_destroy(shared->metrics, &shared->gss_metrics);
    }

    {
        struct nfs4_table_metrics *tm = &shared->table_metrics;

        if (tm->clients) {
            prometheus_gauge_series_destroy_instance(tm->clients_series, tm->clients);
        }
        if (tm->clients_series) {
            prometheus_gauge_destroy_series(tm->clients_gauge, tm->clients_series);
        }
        if (tm->clients_gauge) {
            prometheus_gauge_destroy(shared->metrics, tm->clients_gauge);
        }
        if (tm->sessions) {
            prometheus_gauge_series_destroy_instance(tm->sessions_series, tm->sessions);
        }
        if (tm->sessions_series) {
            prometheus_gauge_destroy_series(tm->sessions_gauge, tm->sessions_series);
        }
        if (tm->sessions_gauge) {
            prometheus_gauge_destroy(shared->metrics, tm->sessions_gauge);
        }
        for (int i = 0; i < NFS4_SESSION_NSTATES; i++) {
            if (tm->by_state[i]) {
                prometheus_gauge_series_destroy_instance(tm->by_state_series[i], tm->by_state[i]);
            }
            if (tm->by_state_series[i]) {
                prometheus_gauge_destroy_series(tm->by_state_gauge, tm->by_state_series[i]);
            }
        }
        if (tm->by_state_gauge) {
            prometheus_gauge_destroy(shared->metrics, tm->by_state_gauge);
        }
    }

    {
        struct nfs4_replay_metrics *rm = &shared->replay_metrics;

        if (rm->bytes_in_use) {
            prometheus_gauge_series_destroy_instance(rm->bytes_series, rm->bytes_in_use);
        }
        if (rm->bytes_series) {
            prometheus_gauge_destroy_series(rm->bytes_gauge, rm->bytes_series);
        }
        if (rm->bytes_gauge) {
            prometheus_gauge_destroy(shared->metrics, rm->bytes_gauge);
        }

        if (rm->hit) {
            prometheus_counter_series_destroy_instance(rm->hit_series, rm->hit);
        }
        if (rm->seq_misordered) {
            prometheus_counter_series_destroy_instance(rm->seq_misordered_series, rm->seq_misordered);
        }
        if (rm->bad_slot) {
            prometheus_counter_series_destroy_instance(rm->bad_slot_series, rm->bad_slot);
        }
        if (rm->retry_uncached) {
            prometheus_counter_series_destroy_instance(rm->retry_uncached_series, rm->retry_uncached);
        }
        if (rm->demoted) {
            prometheus_counter_series_destroy_instance(rm->demoted_series, rm->demoted);
        }

        if (rm->persist_held) {
            prometheus_counter_series_destroy_instance(rm->persist_held_series, rm->persist_held);
        }
        if (rm->persist_wait_us) {
            prometheus_counter_series_destroy_instance(rm->persist_wait_us_series, rm->persist_wait_us);
        }
        if (rm->persist_failed) {
            prometheus_counter_series_destroy_instance(rm->persist_failed_series, rm->persist_failed);
        }
        if (rm->persist_deadline) {
            prometheus_counter_series_destroy_instance(rm->persist_deadline_series, rm->persist_deadline);
        }
        if (rm->persist_held_series) {
            prometheus_counter_destroy_series(rm->counter, rm->persist_held_series);
        }
        if (rm->persist_wait_us_series) {
            prometheus_counter_destroy_series(rm->counter, rm->persist_wait_us_series);
        }
        if (rm->persist_failed_series) {
            prometheus_counter_destroy_series(rm->counter, rm->persist_failed_series);
        }
        if (rm->persist_deadline_series) {
            prometheus_counter_destroy_series(rm->counter, rm->persist_deadline_series);
        }

        if (rm->hit_series) {
            prometheus_counter_destroy_series(rm->counter, rm->hit_series);
        }
        if (rm->seq_misordered_series) {
            prometheus_counter_destroy_series(rm->counter, rm->seq_misordered_series);
        }
        if (rm->bad_slot_series) {
            prometheus_counter_destroy_series(rm->counter, rm->bad_slot_series);
        }
        if (rm->retry_uncached_series) {
            prometheus_counter_destroy_series(rm->counter, rm->retry_uncached_series);
        }
        if (rm->demoted_series) {
            prometheus_counter_destroy_series(rm->counter, rm->demoted_series);
        }
        if (rm->counter) {
            prometheus_counter_destroy(shared->metrics, rm->counter);
        }
    }
    free(shared->mount_v3.rpc2.metrics);
    free(shared->nfs_v3.rpc2.metrics);
    free(shared->nfs_v4.rpc2.metrics);
    free(shared->nfs_v4_cb.rpc2.metrics);
    free(shared->nlm_v4.rpc2.metrics);
    free(shared->nsm_v1.rpc2.metrics);

    /* Drain any export removed at runtime whose free is still queued behind a
     * grace period (see chimera_nfs_remove_export). */
    chimera_rcu_barrier();

    while (shared->exports) {
        export = shared->exports;
        LL_DELETE(shared->exports, export);
        shared->num_exports--;
        chimera_nfs_abort_if(shared->num_exports < 0, "num_exports went negative");
        free(export);
    }

    while (shared->mount_entries) {
        mount_entry = shared->mount_entries;
        LL_DELETE(shared->mount_entries, mount_entry);
        shared->num_mount_entries--;
        chimera_nfs_abort_if(shared->num_mount_entries < 0, "num_mount_entries went negative");
        free(mount_entry);
    }

    /* Stop and join the NLM_GRANTED callback engine before destroying NLM
     * state: it owns its own evpl_thread and may have in-flight grant jobs;
     * nlm_granter_destroy aborts them cleanly.  NULL-safe (never created if no
     * blocking lock ever queued). */
    nlm_granter_destroy(shared->nlm_granter);
    shared->nlm_granter = NULL;

    /* Join the newest reboot-notify worker, and through it the one before it,
     * before tearing down NSM state.  Left alone, a host costs a worker at
     * most two 3 s reachability probes plus four 5 s RPC waits, hosts are
     * notified one after another, and two workers (one notifying, one
     * waiting) can be pending: two passes over N hosts.  Setting
     * notify_stop first makes them give up instead: a wait ends at its next
     * 100 ms tick and no further host is started, so the join waits at most
     * for a probe already in progress (3 s).  This precedes
     * nlm_state_destroy: a cold-start worker's done callback settles the NLM
     * grace under nlm_state.mutex, so the worker must be gone first. */
    atomic_store(&shared->nsm_state.notify_stop, 1);
    if (shared->nsm_state.notify_thread) {
        evpl_thread_destroy(shared->nsm_state.notify_thread);
        shared->nsm_state.notify_thread = NULL;
    }
    nlm_state_destroy(&shared->nlm_state);
    nsm_state_destroy(&shared->nsm_state);
    nfs4_v40_drc_destroy(&shared->v40_drc);
    nfs3_drc_destroy(&shared->nfs3_drc);
    nfs4_drc_hydra_destroy(shared);

    /* Every NFS thread detached its allocator home loop before it went. */
    clientid_allocator_destroy(shared->clientid_alloc);
    if (shared->clientid_config) {
        json_decref(shared->clientid_config);
    }

    free(shared);
} /* nfs_server_destroy */

/* The disconnect walk removed a session's last back channel.  The callback
 * path state is re-derived from the registry there (a back channel bound
 * since on another thread keeps it up). */
static void
chimera_nfs_assoc_lost(
    struct nfs4_session *session,
    void                *arg)
{
    (void) arg;
    nfs4_cb_backchannel_lost(session);
} /* chimera_nfs_assoc_lost */

static void
chimera_nfs_server_notify(
    struct evpl_rpc2_thread *rpc2_thread,
    struct evpl_rpc2_conn   *conn,
    struct evpl_rpc2_notify *notify,
    void                    *private_data)
{
    struct chimera_server_nfs_thread *thread = private_data;
    struct chimera_server_nfs_shared *shared = thread->shared;
    void                             *priv;
    uint32_t                          magic;
    struct nlm_client                *nlm_cli;
    struct chimera_vfs_cred           anon_cred;
    char                              local_addr[80], remote_addr[80];

    switch (notify->notify_type) {
        case EVPL_RPC2_NOTIFY_CONNECTED:
            evpl_rpc2_conn_get_local_address(conn, local_addr, sizeof(local_addr));
            evpl_rpc2_conn_get_remote_address(conn, remote_addr, sizeof(remote_addr));
            chimera_nfs_debug("Client connected from %s to %s", remote_addr, local_addr);
            break;
        case EVPL_RPC2_NOTIFY_DISCONNECTED:
            evpl_rpc2_conn_get_local_address(conn, local_addr, sizeof(local_addr));
            evpl_rpc2_conn_get_remote_address(conn, remote_addr, sizeof(remote_addr));
            chimera_nfs_debug("Client disconnected from %s to %s", remote_addr, local_addr);

            /* Free anything the NFSv4.0 reply cache holds for this connection.
             * Must precede the early-out below: a 4.0 connection that never
             * confirmed a client carries no private_data, so the cache would
             * otherwise leak its entries and they would outlive the client
             * they belong to.  Runs before the
             * rpc2 layer frees the connection, so the pointer this cache keys on
             * cannot be recycled while its entries still exist. */
            nfs4_v40_drc_conn_close(&shared->v40_drc, conn);

            /* Likewise release any NFSv3 retransmits held for this connection:
             * once rpc2 frees it they could be neither answered nor freed. */
            nfs3_drc_conn_close(thread, conn);

            priv = evpl_rpc2_conn_get_private_data(conn);
            if (!priv) {
                break;
            }

            /* The private_data slot holds an nfs4_conn_assocs on an
             * NFSv4.1+ connection, an nfs4_cb_client on a 4.0 callback
             * channel, or an nlm_client on the NLM server.  All layouts begin
             * with a uint32_t magic at offset 0; read it with memcpy to avoid
             * strict-aliasing UB. */
            memcpy(&magic, priv, sizeof(magic));

            if (magic == NLM_CLIENT_MAGIC) {
                bool release_locks = false;

                nlm_cli = priv;
                chimera_vfs_cred_init_anonymous(&anon_cred,
                                                CHIMERA_VFS_ANON_UID,
                                                CHIMERA_VFS_ANON_GID);
                evpl_mutex_lock(&shared->nlm_state.mutex);
                if (nlm_cli->conn_count > 0) {
                    nlm_cli->conn_count--;
                }
                if (nlm_cli->conn_count == 0) {
                    release_locks = true;
                }
                evpl_mutex_unlock(&shared->nlm_state.mutex);
                /* Last connection for this hostname -- release its locks.  Done
                 * outside the mutex: release_all takes state->mutex itself and
                 * pumps the VFS pending queue (which can re-enter the NLM
                 * acquire callback that also wants state->mutex). */
                if (release_locks) {
                    nlm_client_release_all_locks(&shared->nlm_state, nlm_cli,
                                                 thread->vfs_thread,
                                                 thread->vfs->vfs_state,
                                                 &anon_cred);
                }
                /* Remove on-disk state outside the mutex (blocking I/O) */
                if (release_locks) {
                    nlm_state_remove_client_file(&shared->nlm_state,
                                                 nlm_cli->hostname);
                    /* No locks remain for this host -- stop monitoring it.
                     * Not while the server stops: then every connection
                     * closes, and the persisted monitor record is what the
                     * next instance reloads to notify this host so it
                     * reclaims.  Deleting it here would leave nobody to
                     * notify after a graceful restart. */
                    if (!atomic_load(&shared->stopping)) {
                        nsm_unmonitor(thread, nlm_cli->hostname);
                    }
                }
            } else if (magic == NFS4_SESSION_MAGIC) {
                struct nfs4_conn_assocs *ca = priv;

                /* Already closed: nothing to walk or free. */
                if (nfs4_conn_assocs_is_closed(ca)) {
                    break;
                }

                /* Remove every association of every session this connection
                 * carried (and cancel any removal retirement queued for one);
                 * a session left with no back channel at all has its callback
                 * path marked down, one with an older back channel falls back
                 * to it.  This runs on the thread that owns the connection,
                 * which is also the one a callback over it is sent from, so
                 * none can be on its way out on it. */
                nfs4_assoc_conn_close(thread, conn, ca,
                                      chimera_nfs_assoc_lost, NULL);

                /* libevpl keeps the connection alive while a request that
                 * arrived on it is still executing, and that request can bind
                 * after this returns.  Leave a registry that refuses it
                 * instead of none, which a bind would take for a connection
                 * that has not bound yet and populate, with nothing left to
                 * ever remove it. */
                evpl_rpc2_conn_set_private_data(conn,
                                                nfs4_conn_assocs_closed());
                free(ca);
            } else if (magic == NFS4_CB_CLIENT_MAGIC) {
                /* A 4.0 outbound delegation callback connection dropped;
                 * invalidate the channel so recalls stop using a freed conn. */
                nfs4_cb_conn_lost(priv);
            }
            break;
    } /* switch */
} /* chimera_nfs_server_notify */

/* Mirror libevpl's Kerberos context table statistics into the metrics. */
static void
chimera_nfs_gss_stats_timer(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct chimera_server_nfs_thread *thread = container_of(
        timer, struct chimera_server_nfs_thread, gss_stats_timer);

    (void) evpl;
    nfs_gss_metrics_refresh(&thread->shared->gss_metrics);
} /* chimera_nfs_gss_stats_timer */

static void *
nfs_server_thread_init(
    struct evpl               *evpl,
    struct chimera_vfs_thread *vfs_thread,
    void                      *data)
{
    struct chimera_server_nfs_shared *shared = data;
    struct chimera_server_nfs_thread *thread;

    thread         = calloc(1, sizeof(*thread));
    thread->evpl   = evpl;
    thread->shared = data;

    thread->vfs        = shared->vfs;
    thread->vfs_thread = vfs_thread;

    thread->rpc2_thread = evpl_rpc2_thread_init(evpl, NULL, 0, chimera_nfs_server_notify, thread);

    /* Install the GSSAPI/Kerberos acceptor on this rpc2 thread so RPCSEC_GSS
     * calls (sec=krb5) can establish contexts and authenticate. */
    if (chimera_server_config_get_nfs_kerberos_enabled(shared->config)) {
        evpl_rpc2_set_gss_provider(thread->rpc2_thread,
                                   &chimera_nfs_gss_provider, shared);

        /* One thread, the first to get here, mirrors libevpl's context table
         * statistics into the metrics once a second. */
        if (!atomic_exchange(&shared->gss_stats_claimed, 1)) {
            evpl_add_timer(evpl, &thread->gss_stats_timer,
                           chimera_nfs_gss_stats_timer, 1000000);
            thread->gss_stats_timer_armed = 1;
        }
    }

    if (shared->mount_server) {
        evpl_rpc2_server_attach(thread->rpc2_thread, shared->mount_server, thread);
    }
    evpl_rpc2_server_attach(thread->rpc2_thread, shared->nfs_server, thread);
    if (shared->nlm_server) {
        evpl_rpc2_server_attach(thread->rpc2_thread, shared->nlm_server, thread);
    }
    if (shared->nsm_server) {
        evpl_rpc2_server_attach(thread->rpc2_thread, shared->nsm_server, thread);
    }
    if (shared->portmap_server) {
        evpl_rpc2_server_attach(thread->rpc2_thread, shared->portmap_server, thread);
    }

    /* Phase 3: per-thread lease sweeper.  Each thread arms its own timer;
     * sweepers serialize on the existing client-table mutex, so redundant
     * passes converge harmlessly. */
    thread->lease_sweeper = calloc(1, sizeof(*thread->lease_sweeper));
    nfs_lease_sweeper_init(thread->lease_sweeper, thread);

    /* Delegation callback recall doorbell + queue. */
    nfs4_cb_thread_init(thread);

    /* NLM deferred lock-acquire resume doorbell + queue. */
    chimera_nfs_nlm4_thread_init(thread);

    /* NFSv3 DRC held-retransmit mailbox + hold-deadline timer. */
    nfs3_drc_thread_init(thread);

    /* The run-once NSM cold start is not started here: it runs from the lease
     * tick (nfs4_lease.c) once the NFSv4 recovery cold start in
     * nfs_server_start has read the last-alive time it ages records against. */
    return thread;
} /* nfs_server_thread_init */

static void
nfs_server_thread_destroy(void *data)
{
    struct chimera_server_nfs_thread *thread = data;
    struct nfs_request               *req;

    if (thread->gss_stats_timer_armed) {
        evpl_remove_timer(thread->evpl, &thread->gss_stats_timer);
        thread->gss_stats_timer_armed = 0;
    }

    if (thread->lease_sweeper) {
        nfs_lease_sweeper_destroy(thread->lease_sweeper);
        free(thread->lease_sweeper);
        thread->lease_sweeper = NULL;
    }

    chimera_nfs_nlm4_thread_destroy(thread);

    if (thread->shared->mount_server) {
        evpl_rpc2_server_detach(thread->rpc2_thread, thread->shared->mount_server);
    }
    evpl_rpc2_server_detach(thread->rpc2_thread, thread->shared->nfs_server);
    if (thread->shared->nlm_server) {
        evpl_rpc2_server_detach(thread->rpc2_thread, thread->shared->nlm_server);
    }
    if (thread->shared->nsm_server) {
        evpl_rpc2_server_detach(thread->rpc2_thread, thread->shared->nsm_server);
    }
    if (thread->shared->portmap_server) {
        evpl_rpc2_server_detach(thread->rpc2_thread, thread->shared->portmap_server);
    }

    /* Test only: a COMPOUND parked by the test gate is an active request the
     * drain below would wait on forever; release it unrun. */
    nfs4_compound_gate_thread_destroy(thread);
    /* A reply held for its persistence write is an active request too: release
     * it unsent, before the test hooks drop the writes it waits on. */
    nfs4_replay_hold_thread_destroy(thread);
    nfs4_drc_test_hooks_thread_destroy(thread);

    /* Let the in-flight NFS requests finish before destroying the RPC2
     * thread.  The destroy closes the connections first, so the replies to
     * requests still running would be dropped; waiting here sends them.  NLM
     * requests never allocate an nfs_request, so active_requests does not
     * count them.  evpl_rpc2_thread_destroy's drain waits for them, aborting
     * at the deadline, and their replies are dropped. */
    while (thread->active_requests > 0) {
        evpl_continue(thread->evpl);
    }

    /* Every client ID allocation accepted on this loop is called back before
     * the loop goes; then its delivery state is retired on this thread. */
    clientid_allocator_detach(thread->shared->clientid_alloc, thread->evpl);

    /* Held NFSv3 retransmits are rpc2 requests too, but not nfs_requests, so
     * the drain above does not wait for them: answer or release them before
     * their rpc2 thread goes. */
    nfs3_drc_thread_destroy(thread);

    evpl_rpc2_thread_destroy(thread->rpc2_thread, CHIMERA_RPC2_DRAIN_DEADLINE_MS);

    /* After the request drain and the rpc2 teardown: a CB_LAYOUTRECALL failed
     * there (CONN_LOST) re-arms a retry, and nothing can complete one after
     * this.  Before nfs4_cb_thread_destroy, which it does not depend on. */
    nfs4_cb_layout_retries_destroy(thread);

    /* After the connections are gone (see nfs4_cb_thread_destroy).  This also
     * retires the cross-thread run queue (nfs4_thread_run), which must outlive
     * the request drain above: a coalesced SETCLIENTID / EXCHANGE_ID waiter is
     * answered from the thread whose allocation completed. */
    nfs4_cb_thread_destroy(thread);

    while (thread->free_requests) {
        req = thread->free_requests;
        LL_DELETE(thread->free_requests, req);
        free(req);
    }

    free(thread);
} /* nfs_server_thread_destroy */

/*
 * An export name has to be a single path component, optionally preceded by
 * one slash ("/share" or "share"), or the root export "/".
 *
 * RFC 7530 section 7.7 makes presenting a complete namespace the server's
 * responsibility, and an NFSv4 client walks a path one component at a time.
 * Chimera builds no intermediate pseudo-fs nodes to bridge a gap: the
 * pseudo-root routes a LOOKUP straight to a whole export name, lists one
 * directory entry per export, and grafts sibling exports over a "/" export
 * by component.  So an export named "/a/b" has no reachable "a" to walk
 * through -- LOOKUP "a" answers NFS4ERR_NOENT, the pseudo-root listing
 * skips the entry, and no client can mount it.  A flat namespace has no gap
 * to bridge, hence rejecting the name is what keeps the presented namespace
 * complete.  (Nesting is still available the other way round: export "/"
 * over a real directory tree and the intermediate directories are real.)
 *
 * Only one leading slash is tolerated because that is what the mount-path
 * matcher in chimera_nfs_find_export_path() strips; "//share" would pass
 * the component test yet match no mount path.
 */
SYMBOL_EXPORT int
chimera_nfs_export_name_valid(const char *name)
{
    if (!name) {
        return 0;
    }

    /* The root export names the namespace root itself, not an entry in it. */
    if (strcmp(name, "/") == 0) {
        return 1;
    }

    if (name[0] == '/') {
        name++;
    }

    return name[0] != '\0' && strchr(name, '/') == NULL;
} /* chimera_nfs_export_name_valid */

/*
 * Set the flavors an export permits.  Only an RPCSEC_GSS request has an
 * acceptor, so an export that names one takes the Kerberos flavors alone: 0
 * means all three, and AUTH_SYS is refused.  Recording that here makes SECINFO
 * and MNT advertise them only, and an AUTH_SYS caller is told to renegotiate
 * (WRONGSEC) instead of being refused for good.
 */
static int
chimera_nfs_export_apply_sec(
    struct chimera_nfs_export *export,
    uint32_t                   sec_allowed)
{
    if (export->acceptor[0]) {
        if (sec_allowed & CHIMERA_NFS_SEC_SYS) {
            chimera_nfs_error("Export '%s': an acceptor cannot be combined "
                              "with the sec flavor sys", export->name);
            return -EINVAL;
        }
        if (sec_allowed == 0) {
            sec_allowed = CHIMERA_NFS_SEC_KRB5 | CHIMERA_NFS_SEC_KRB5I |
                CHIMERA_NFS_SEC_KRB5P;
        }
    }

    export->sec_allowed = sec_allowed;
    return 0;
} /* chimera_nfs_export_apply_sec */

SYMBOL_EXPORT int
chimera_nfs_add_export(
    void                                 *nfs_shared,
    const char                           *name,
    const char                           *path,
    uint32_t                              export_id,
    const struct chimera_nfs_export_opts *opts)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export;
    struct chimera_nfs_export        *existing;

    if (export_id > CHIMERA_NFS_EXPORT_ID_MAX) {
        chimera_nfs_error("Export '%s' id %u out of range (1..%u)",
                          name, export_id, CHIMERA_NFS_EXPORT_ID_MAX);
        return -EINVAL;
    }

    /* Reject a name no client could reach before the export is published;
     * see chimera_nfs_export_name_valid().  This is the one chokepoint every
     * caller goes through (config file, REST, tests), so the pseudo-root and
     * junction code downstream can rely on every live export name being a
     * single component. */
    if (!chimera_nfs_export_name_valid(name)) {
        chimera_nfs_error("Export name '%s' is not a single path component; "
                          "a nested export name is unreachable over NFSv4",
                          name);
        return -EINVAL;
    }

    /* This path is reachable from a runtime REST request, not just startup,
     * so an allocation failure must surface as an error to the caller rather
     * than crash the daemon on the dereference below. */
    export = calloc(1, sizeof(*export));

    if (!export) {
        chimera_nfs_error("Failed to allocate export '%s'", name);
        return -ENOMEM;
    }

    snprintf(export->name, sizeof(export->name), "%s", name);
    snprintf(export->path, sizeof(export->path), "%s", path);

    /* Defaults: read-write, no squashing (preserving historical behavior where
     * a client's credentials pass through unchanged); anon = configured global
     * anonuid/anongid (65534 by default); any security flavor.  Callers
     * override individual fields via opts so the export is published fully
     * configured; a post-create set_options call would leave a window where
     * NFS request threads see the permissive defaults. */
    export->access  = CHIMERA_NFS_EXPORT_ACCESS_RW;
    export->squash  = CHIMERA_NFS_SQUASH_NONE;
    export->anonuid = shared->config ?
        chimera_server_config_get_anonuid(shared->config) : CHIMERA_VFS_ANON_UID;
    export->anongid = shared->config ?
        chimera_server_config_get_anongid(shared->config) : CHIMERA_VFS_ANON_GID;

    if (opts) {
        if (opts->has_access) {
            export->access = opts->access;
        }
        if (opts->has_squash) {
            export->squash = opts->squash;
        }
        if (opts->has_anonuid) {
            export->anonuid = opts->anonuid;
        }
        if (opts->has_anongid) {
            export->anongid = opts->anongid;
        }
        if (opts->has_sec) {
            export->sec_allowed = opts->sec_allowed;
        }
        if (opts->has_acceptor && opts->acceptor) {
            if (strlen(opts->acceptor) >= sizeof(export->acceptor)) {
                chimera_nfs_error("Export '%s': acceptor too long", name);
                free(export);
                return -EINVAL;
            }
            snprintf(export->acceptor, sizeof(export->acceptor), "%s",
                     opts->acceptor);
        }
        if (chimera_nfs_export_apply_sec(export, export->sec_allowed) != 0) {
            free(export);
            return -EINVAL;
        }
    }

    evpl_mutex_lock(&shared->exports_lock);

    /* Name uniqueness must be decided here, under the same lock as the
     * insert: a caller-side check-then-create is a race in which two
     * concurrent creates of the same name both succeed, leaving the second
     * export unreachable (name lookups stop at the first match) and its id
     * leaked. */
    LL_FOREACH(shared->exports, existing)
    {
        if (strcmp(existing->name, name) == 0) {
            evpl_mutex_unlock(&shared->exports_lock);
            chimera_nfs_error("Export '%s' already exists", name);
            free(export);
            return -EEXIST;
        }
    }

    /* Enforce the configured concurrent-export count cap
     * (server.protocols.nfs.max_exports) before either id path, so
     * explicitly-pinned ids are bounded too. */
    if ((uint32_t) shared->num_exports >= shared->max_exports) {
        evpl_mutex_unlock(&shared->exports_lock);
        chimera_nfs_error("Export limit reached (%u); cannot create export '%s'",
                          shared->max_exports, name);
        free(export);
        return -ENOSPC;
    }

    /* Assign a stable, non-zero id and publish into the direct index used for
     * per-request attribution.  Ids start at 1 (slot 0 reserved as invalid).
     * An explicit id is honored verbatim (or rejected if taken); auto
     * assignment scans forward from the last assigned id, skipping slots
     * pinned explicitly, and wraps around the end of the id space. */
    if (export_id) {
        if (shared->exports_by_id[export_id]) {
            /* Log before dropping the lock: a concurrent remove can free the
             * owning export and NULL the slot the moment it is released. */
            chimera_nfs_error("Export '%s' id %u already in use by export '%s'",
                              name, export_id,
                              shared->exports_by_id[export_id]->name);
            evpl_mutex_unlock(&shared->exports_lock);
            free(export);
            return -EADDRINUSE;
        }
        export->id = (uint16_t) export_id;
    } else {
        uint16_t id = shared->next_export_id;

        /* id 0 means "unset" (startup) or a wrap of the uint16_t cursor past
         * the end of the id space; either way restart at 1. */
        if (id == 0) {
            id = 1;
        }
        for (uint32_t probes = 0; probes < CHIMERA_NFS_EXPORT_ID_MAX; probes++) {
            if (!shared->exports_by_id[id]) {
                break;
            }
            id = (id == CHIMERA_NFS_EXPORT_ID_MAX) ? 1 : id + 1;
        }
        if (shared->exports_by_id[id]) {
            /* Unreachable while max_exports <= the id space (asserted for the
             * default, validated for configured values); kept as a backstop. */
            evpl_mutex_unlock(&shared->exports_lock);
            chimera_nfs_error("Export id space exhausted (max %u); cannot "
                              "create export '%s'",
                              CHIMERA_NFS_EXPORT_ID_MAX, name);
            free(export);
            return -ENOSPC;
        }
        export->id             = id;
        shared->next_export_id = id + 1;
    }

    shared->exports_by_id[export->id] = export;

    LL_PREPEND(shared->exports, export);
    shared->num_exports++;

    /* Publish the root ("/") export's id for the lockless fast-path gate on
     * the NFSv4 junction checks (see root_export_id in nfs_common.h). */
    if (strcmp(export->name, "/") == 0) {
        shared->root_export_id = export->id;
    }

    evpl_mutex_unlock(&shared->exports_lock);

    return 0;
} /* chimera_nfs_add_export */

SYMBOL_EXPORT int
chimera_nfs_export_set_options(
    void       *nfs_shared,
    const char *name,
    uint32_t    access,
    uint32_t    squash,
    uint32_t    anonuid,
    uint32_t    anongid)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export;
    int                               found = 0;

    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, export)
    {
        if (strcmp(export->name, name) == 0) {
            export->access  = access;
            export->squash  = squash;
            export->anonuid = anonuid;
            export->anongid = anongid;
            found           = 1;
            break;
        }
    }
    evpl_mutex_unlock(&shared->exports_lock);

    return found ? 0 : -1;
} /* chimera_nfs_export_set_options */

SYMBOL_EXPORT int
chimera_nfs_export_set_sec(
    void       *nfs_shared,
    const char *name,
    uint32_t    sec_allowed)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export;
    int                               rc = -1;

    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, export)
    {
        if (strcmp(export->name, name) == 0) {
            rc = chimera_nfs_export_apply_sec(export, sec_allowed);
            break;
        }
    }
    evpl_mutex_unlock(&shared->exports_lock);

    return rc;
} /* chimera_nfs_export_set_sec */

SYMBOL_EXPORT const struct chimera_nfs_export *
chimera_nfs_get_export_by_id(
    void    *nfs_shared,
    uint16_t id)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;

    /* exports_by_id[] covers the full uint16_t id space, so any id indexes it
     * safely; slot 0 is reserved as invalid. */
    if (id == 0) {
        return NULL;
    }

    /* Lockless read; see exports_by_id commentary in struct definition. */
    return shared->exports_by_id[id];
} /* chimera_nfs_get_export_by_id */


static void
chimera_nfs_export_free_rcu(chimera_rcu_head *head)
{
    free(container_of(head, struct chimera_nfs_export, rcu));
} /* chimera_nfs_export_free_rcu */

SYMBOL_EXPORT int
chimera_nfs_remove_export(
    void       *nfs_shared,
    const char *name)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export;
    int                               found = 0;

    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, export)
    {
        if (strcmp(export->name, name) == 0) {
            if (export->id != 0) {
                shared->exports_by_id[export->id] = NULL;
            }
            if (export->id == shared->root_export_id) {
                shared->root_export_id    = 0;
                shared->root_export_fh_id = 0;
            }
            LL_DELETE(shared->exports, export);
            shared->num_exports--;
            chimera_nfs_abort_if(shared->num_exports < 0, "num_exports went negative");
            /* Request threads resolve exports_by_id[] locklessly and then read
            * the export's sec/squash policy, so freeing here (this runs on the
            * REST thread) would let an in-flight request touch freed memory,
            * or a recycled id hand it another export's policy.  Defer the free
            * to a grace period on the quiescence domain: the readers are
            * inside a dispatch rather than inside a critical section of their
            * own, so what has to drain is the event loops themselves, which
            * reach a quiescent state between requests and never inside one. */
            chimera_rcu_retire(&chimera_rcu_global, &export->rcu,
                               chimera_nfs_export_free_rcu);
            found = 1;
            break;
        }
    }
    evpl_mutex_unlock(&shared->exports_lock);

    return found ? 0 : -1;
} /* chimera_nfs_remove_export */

SYMBOL_EXPORT int
chimera_nfs_export_count(void *nfs_shared)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    int                               count;

    evpl_mutex_lock(&shared->exports_lock);
    count = shared->num_exports;
    evpl_mutex_unlock(&shared->exports_lock);

    return count;
} /* chimera_nfs_export_counts */

int
chimera_nfs_find_export_split(
    void                             *nfs_shared,
    const char                       *path,
    uint32_t                          path_len,
    char                            **out_full_path,
    size_t                           *out_suffix_offset,
    const struct chimera_nfs_export **out_export)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export      = NULL, *cur_export;
    struct chimera_nfs_export        *root_export = NULL;
    const char                       *suffix      = NULL;
    size_t                            export_name_len, suffix_offset, pos;
    char                             *full_path, *export_name, *export_path;
    size_t                            fullpath_len, suffix_len, export_path_len;
    int                               need_slash, missing_leading_slash;

    // check if path is missing leading slash
    // (NFS clients may or may not include leading slash in lookup)
    if (path_len > 0 && path[0] != '/') {
        missing_leading_slash = 1;
    } else {
        missing_leading_slash = 0;
    }
    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, cur_export)
    {
        /* The root ("/") export matches every path with the entire path as the
         * suffix, so it can never win the prefix scan below (its name is empty
         * once the slash handling is applied).  Record it as the fallback and
         * keep scanning: any more specific export takes precedence, mirroring
         * longest-prefix routing. */
        if (strcmp(cur_export->name, "/") == 0) {
            if (!root_export) {
                root_export = cur_export;
            }
            continue;
        }

        export_name     = cur_export->name;
        export_name_len = strlen(export_name);
        if (missing_leading_slash) {
            // Ignore leading slash in export name for matching if path is missing leading slash
            export_name_len--;
            export_name += 1;
        }
        // Only compare if the export name fits within the export_path buffer
        if (path_len < export_name_len) {
            // path is shorter than export name, cannot match
            continue;
        }
        /* NFSv4 component names are case-sensitive and the synthetic pseudo-fs
         * has no case-insensitive backend; match export names exactly. */
        if (strncmp(export_name, path, export_name_len) == 0) {
            // Check if this is a valid prefix match (at path boundary)
            if (path_len == export_name_len) {
                // Exact match, no suffix
                export = cur_export;
                suffix = NULL;
                break;
            }
            if (path[export_name_len] == '/') {
                // Valid match - determine suffix after export name
                export        = cur_export;
                suffix_offset = export_name_len;
                if (path[suffix_offset] == '/') {
                    suffix_offset++;
                }
                if (suffix_offset >= path_len) {
                    suffix = NULL;
                } else {
                    suffix = path + suffix_offset;
                }
                break;
            }
            /* The export name matches only as a string prefix, not at a path
             * component boundary ("/backupextra" vs export "/backup"): not a
             * match.  (This used to leave the export dangling as a bogus
             * suffix-less match if nothing later in the list matched.) */
        }
    }

    if (!export && root_export) {
        /* No specific export matched; the whole path is a suffix under the
         * root export. */
        export        = root_export;
        suffix_offset = 0;
        while (suffix_offset < path_len && path[suffix_offset] == '/') {
            suffix_offset++;
        }
        suffix = suffix_offset < path_len ? path + suffix_offset : NULL;
    }
    evpl_mutex_unlock(&shared->exports_lock);
    if (!export) {
        *out_full_path     = NULL;
        *out_suffix_offset = 0;
        if (out_export) {
            *out_export = NULL;
        }
        chimera_nfs_info("No export found matching path '%.*s'", path_len, path);
        return 1; // Export not found
    }

    if (out_export) {
        *out_export = export;
    }

    // Construct full path: export->path + suffix (suffix may not be null-terminated)
    export_path     = export->path;
    export_path_len = strlen(export->path);
    while (export_path_len > 0 && *export_path == '/') {
        export_path++;
        export_path_len--;
    }
    if (suffix) {
        suffix_len   = path_len - (suffix - (const char *) path);
        need_slash   = (suffix_len > 0 && export_path[export_path_len - 1] != '/');
        fullpath_len = export_path_len + need_slash + suffix_len;
        full_path    = malloc(fullpath_len + 1);
        chimera_nfs_abort_if(full_path == NULL, "Failed to allocate path");
        memcpy(full_path, export_path, export_path_len);
        pos = export_path_len;
        // Add slash if needed
        if (need_slash) {
            full_path[pos++] = '/';
        }
        *out_suffix_offset = pos;
        // Copy suffix (may not be null-terminated)
        if (suffix_len > 0) {
            memcpy(full_path + pos, suffix, suffix_len);
            pos += suffix_len;
        }
        full_path[pos] = '\0';
    } else {
        full_path = strdup(export_path);
        chimera_nfs_abort_if(full_path == NULL, "Failed to allocate path");
        *out_suffix_offset = export_path_len;
    }
    *out_full_path = full_path;
    return 0; // Success
} /* chimera_nfs_find_export_split */

SYMBOL_EXPORT int
chimera_nfs_find_export_path(
    void                             *nfs_shared,
    const char                       *path,
    uint32_t                          path_len,
    char                            **out_full_path,
    const struct chimera_nfs_export **out_export)
{
    size_t suffix_offset;

    return chimera_nfs_find_export_split(nfs_shared, path, path_len,
                                         out_full_path, &suffix_offset,
                                         out_export);
} /* chimera_nfs_find_export_path */


SYMBOL_EXPORT const struct chimera_nfs_export *
chimera_nfs_get_export(
    void       *nfs_shared,
    const char *name)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export;

    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, export)
    {
        if (strcmp(export->name, name) == 0) {
            evpl_mutex_unlock(&shared->exports_lock);
            return export;
        }
    }
    evpl_mutex_unlock(&shared->exports_lock);

    return NULL;
} /* chimera_nfs_get_export */

SYMBOL_EXPORT int
chimera_nfs_get_export_copy(
    void                      *nfs_shared,
    const char                *name,
    struct chimera_nfs_export *out)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export;

    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, export)
    {
        if (strcmp(export->name, name) == 0) {
            *out      = *export;
            out->prev = NULL;
            out->next = NULL;
            evpl_mutex_unlock(&shared->exports_lock);
            return 0;
        }
    }
    evpl_mutex_unlock(&shared->exports_lock);

    return -1;
} /* chimera_nfs_get_export_copy */

SYMBOL_EXPORT int
chimera_nfs_get_export_by_component(
    void                      *nfs_shared,
    const char                *name,
    uint32_t                   name_len,
    struct chimera_nfs_export *out)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export;
    const char                       *export_name;

    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, export)
    {
        export_name = export->name;
        while (export_name[0] == '/') {
            export_name++;
        }

        /* Only exports whose name is a single non-empty path component are
         * addressable as one directory entry; this also excludes the root
         * ("/") export itself, whose name strips to empty. */
        if (export_name[0] == '\0' || strchr(export_name, '/')) {
            continue;
        }

        if (strlen(export_name) == name_len &&
            memcmp(export_name, name, name_len) == 0) {
            *out      = *export;
            out->prev = NULL;
            out->next = NULL;
            evpl_mutex_unlock(&shared->exports_lock);
            return 0;
        }
    }
    evpl_mutex_unlock(&shared->exports_lock);

    return -1;
} /* chimera_nfs_get_export_by_component */

SYMBOL_EXPORT void
chimera_nfs_iterate_exports(
    void                         *nfs_shared,
    chimera_nfs_export_iterate_cb callback,
    void                         *data)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;
    struct chimera_nfs_export        *export;

    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, export)
    {
        if (callback(export, data) != 0) {
            break;
        }
    }
    evpl_mutex_unlock(&shared->exports_lock);
} /* chimera_nfs_iterate_exports */

SYMBOL_EXPORT const char *
chimera_nfs_export_get_name(const struct chimera_nfs_export *export)
{
    return export->name;
} /* chimera_nfs_export_get_name */

SYMBOL_EXPORT const char *
chimera_nfs_export_get_path(const struct chimera_nfs_export *export)
{
    return export->path;
} /* chimera_nfs_export_get_path */

SYMBOL_EXPORT uint16_t
chimera_nfs_export_get_id(const struct chimera_nfs_export *export)
{
    return export->id;
} /* chimera_nfs_export_get_id */

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_access(const struct chimera_nfs_export *export)
{
    return export->access;
} /* chimera_nfs_export_get_access */

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_squash(const struct chimera_nfs_export *export)
{
    return export->squash;
} /* chimera_nfs_export_get_squash */

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_anonuid(const struct chimera_nfs_export *export)
{
    return export->anonuid;
} /* chimera_nfs_export_get_anonuid */

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_anongid(const struct chimera_nfs_export *export)
{
    return export->anongid;
} /* chimera_nfs_export_get_anongid */

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_sec(const struct chimera_nfs_export *export)
{
    return export->sec_allowed;
} /* chimera_nfs_export_get_sec */

struct nfs_inspect_context {
    struct chimera_server_nfs_shared *shared;
    struct chimera_inspect_writer    *writer;
};

static enum chimera_inspect_service
nfs_inspect_service(
    const struct chimera_server_nfs_shared *shared,
    const struct evpl_rpc2_server          *server)
{
    if (server == shared->mount_server) {
        return CHIMERA_INSPECT_MOUNT;
    }
    if (server == shared->nlm_server) {
        return CHIMERA_INSPECT_NLM;
    }
    if (server == shared->nsm_server) {
        return CHIMERA_INSPECT_NSM;
    }
    if (server == shared->portmap_server) {
        return CHIMERA_INSPECT_RPCBIND;
    }
    return CHIMERA_INSPECT_NFS;
} /* nfs_inspect_service */

static int
nfs_inspect_connection(
    const struct evpl_rpc2_connection_info *info,
    void                                   *private_data)
{
    struct nfs_inspect_context       *context = private_data;
    struct chimera_inspect_connection row     = { 0 };

    row.bind           = info->bind;
    row.service        = nfs_inspect_service(context->shared, info->server);
    row.rx_msgs        = info->rx_msgs;
    row.tx_msgs        = info->tx_msgs;
    row.rx_bytes       = info->rx_bytes;
    row.tx_bytes       = info->tx_bytes;
    row.requests_done  = info->requests_done;
    row.inflight       = info->inflight;
    row.minor_versions = info->application_tag;
    row.rdma_framing   = info->rdma_framing;
    row.nprograms      = info->nprograms;

    for (int i = 0; i < info->nprograms; i++) {
        row.programs[i] = info->programs[i].program;
        row.versions[i] = info->programs[i].version;
    }

    return context->writer->emit(context->writer, &row);
} /* nfs_inspect_connection */

static void
nfs_inspect(
    void                          *thread_private,
    struct chimera_inspect_writer *writer)
{
    struct chimera_server_nfs_thread *thread  = thread_private;
    struct nfs_inspect_context        context = { thread->shared, writer };
    int                               truncated;

    writer->sample->scanned += evpl_rpc2_visit_connections(
        thread->rpc2_thread, CHIMERA_INSPECT_SCAN - writer->sample->scanned,
        nfs_inspect_connection, &context, &truncated);

    writer->sample->truncated |= truncated;
} /* nfs_inspect */

SYMBOL_EXPORT const char *
chimera_nfs_export_get_acceptor(const struct chimera_nfs_export *export)
{
    return export->acceptor;
} /* chimera_nfs_export_get_acceptor */

SYMBOL_EXPORT struct chimera_server_protocol nfs_protocol = {
    .inspect        = nfs_inspect,
    .init           = nfs_server_init,
    .destroy        = nfs_server_destroy,
    .start          = nfs_server_start,
    .stop           = nfs_server_stop,
    .thread_init    = nfs_server_thread_init,
    .thread_destroy = nfs_server_thread_destroy,
};

int
chimera_nfs_dotdot_stays(
    struct nfs_request *req,
    const uint8_t      *fh,
    int                 fhlen)
{
    struct chimera_vfs_mount_table  *table = req->thread->vfs_thread->vfs->mount_table;
    const struct chimera_nfs_export *export;
    struct chimera_vfs_mount        *mount;
    char                             epath[CHIMERA_VFS_PATH_MAX];
    int                              elen = -1, stays = 0;

    export = chimera_nfs_get_export_by_id(req->thread->shared, req->export_id);

    if (export) {
        elen = chimera_vfs_mount_path_normalize(export->path, epath, sizeof(epath));
    }

    chimera_rcu_read_lock(&table->rcu);

    mount = fhlen >= CHIMERA_VFS_MOUNT_ID_SIZE ?
        chimera_vfs_mount_table_lookup(table, fh) : NULL;

    if (mount && !mount->detached && mount->cover_parent_fh_len > 0 &&
        mount->root_fh_len == fhlen && memcmp(mount->root_fh, fh, fhlen) == 0) {
        /* At a mount root.  Going up stays inside the export only when the
         * export lies above this mount, i.e. this mount's path does not
         * prefix the export's. */
        stays = elen < 0 ||
            (mount->pathlen <= (uint32_t) elen &&
             memcmp(mount->path, epath, mount->pathlen) == 0 &&
             (mount->pathlen == (uint32_t) elen || epath[mount->pathlen] == '/'));
    }

    chimera_rcu_read_unlock(&table->rcu);

    return stays;
} /* chimera_nfs_dotdot_stays */

int
chimera_nfs_fh_is_mount_root(
    struct nfs_request *req,
    const uint8_t      *fh,
    int                 fhlen)
{
    struct chimera_vfs_mount_table *table = req->thread->vfs_thread->vfs->mount_table;
    struct chimera_vfs_mount       *mount;
    int                             is_root;

    if (fhlen < CHIMERA_VFS_MOUNT_ID_SIZE) {
        return 0;
    }

    chimera_rcu_read_lock(&table->rcu);

    mount = chimera_vfs_mount_table_lookup(table, fh);

    is_root = mount && !mount->detached && mount->root_fh_len == fhlen &&
        memcmp(mount->root_fh, fh, fhlen) == 0;

    chimera_rcu_read_unlock(&table->rcu);

    return is_root;
} /* chimera_nfs_fh_is_mount_root */

/*
 * The root of an export whose path is a subdirectory of a mount is an ordinary
 * directory, so chimera_nfs_dotdot_stays() cannot see it.  Resolve the
 * export's path from the namespace root, as MOUNT does, and compare the
 * result with the handle in hand.  The resolve runs as root, so a caller who
 * may not search the directories above the export still gets the right
 * answer.  When it fails the export's root is not known, and the caller is
 * told so: answering "not the root" would let ".." climb out of the export
 * from what was its root.
 */

struct chimera_nfs_export_root_ctx {
    struct nfs_request          *req;
    chimera_nfs_export_root_cb_t resume;
    /* chimera_vfs_lookup() keeps a pointer to the credential rather than a
     * copy, so it lives here until the lookup completes. */
    struct chimera_vfs_cred      cred;
    uint8_t                      fh[CHIMERA_VFS_FH_SIZE];
    int                          fhlen;
    char                         path[CHIMERA_VFS_PATH_MAX];
};

static void
chimera_nfs_export_root_check_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_nfs_export_root_ctx *ctx = private_data;
    enum chimera_nfs_export_root        at;

    if (error_code != CHIMERA_VFS_OK || !attr ||
        !(attr->va_set_mask & CHIMERA_VFS_ATTR_FH)) {
        chimera_nfs_debug("export id %u: path '%s' does not resolve (%d), "
                          "\"..\" is refused in this export",
                          ctx->req->export_id, ctx->path, error_code);
        at = CHIMERA_NFS_EXPORT_ROOT_UNKNOWN;
    } else if (attr->va_fh_len == (uint32_t) ctx->fhlen &&
               memcmp(attr->va_fh, ctx->fh, ctx->fhlen) == 0) {
        at = CHIMERA_NFS_EXPORT_ROOT_YES;
    } else {
        at = CHIMERA_NFS_EXPORT_ROOT_NO;
    }

    ctx->resume(ctx->req, at);
    free(ctx);
} /* chimera_nfs_export_root_check_complete */

void
chimera_nfs_export_root_check(
    struct nfs_request          *req,
    const uint8_t               *fh,
    int                          fhlen,
    chimera_nfs_export_root_cb_t resume)
{
    struct chimera_vfs_thread          *vfs_thread = req->thread->vfs_thread;
    struct chimera_vfs_mount_table     *table      = vfs_thread->vfs->mount_table;
    const struct chimera_nfs_export    *export;
    struct chimera_vfs_mount           *mount;
    struct chimera_nfs_export_root_ctx *ctx;
    char                                epath[CHIMERA_VFS_PATH_MAX];
    const char                         *path;
    uint8_t                             root_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                            root_fh_len;
    int                                 elen, at_mount_path;

    export = chimera_nfs_get_export_by_id(req->thread->shared, req->export_id);

    if (!export) {
        /* Export id 0 names no export, so there is nothing to stay inside.  A
         * non-zero id with no record is an export since removed (its handles
         * still decode): where its root was cannot be told. */
        resume(req, req->export_id != 0 ? CHIMERA_NFS_EXPORT_ROOT_UNKNOWN :
               CHIMERA_NFS_EXPORT_ROOT_NO);
        return;
    }

    elen = chimera_vfs_mount_path_normalize(export->path, epath, sizeof(epath));

    if (elen == 0) {
        /* The export is the namespace root; nothing lies above it. */
        resume(req, CHIMERA_NFS_EXPORT_ROOT_NO);
        return;
    }

    if (elen > 0) {
        chimera_rcu_read_lock(&table->rcu);

        mount = fhlen >= CHIMERA_VFS_MOUNT_ID_SIZE ?
            chimera_vfs_mount_table_lookup(table, fh) : NULL;

        at_mount_path = mount && mount->pathlen == (uint32_t) elen &&
            memcmp(mount->path, epath, elen) == 0;

        chimera_rcu_read_unlock(&table->rcu);

        if (at_mount_path) {
            /* The export is the whole of fh's mount: its root is the mount
             * root, which chimera_nfs_dotdot_stays() owns. */
            resume(req, CHIMERA_NFS_EXPORT_ROOT_NO);
            return;
        }

        path = epath;
    } else {
        /* The path did not normalize (a "." or ".." component, or too long),
         * so it cannot be compared with a mount path: resolve it as it is
         * written. */
        path = export->path;
        while (path[0] == '/') {
            path++;
        }
    }

    if (fhlen < 0 || fhlen > CHIMERA_VFS_FH_SIZE) {
        /* Not a VFS handle -- a negative length, or one too long to copy for
         * the comparison. */
        resume(req, CHIMERA_NFS_EXPORT_ROOT_UNKNOWN);
        return;
    }

    ctx = calloc(1, sizeof(*ctx));
    chimera_nfs_abort_if(ctx == NULL, "Failed to allocate export root context");

    /* Copy out everything the completion needs: the export may be reclaimed
     * while the lookup is in flight, and `fh` belongs to the caller. */
    ctx->req    = req;
    ctx->resume = resume;
    memcpy(ctx->fh, fh, fhlen);
    ctx->fhlen = fhlen;
    snprintf(ctx->path, sizeof(ctx->path), "%s", path);
    chimera_vfs_cred_init_unix(&ctx->cred, 0, 0, 0, NULL);

    chimera_vfs_get_root_fh(vfs_thread->vfs, root_fh, &root_fh_len);

    chimera_vfs_lookup(vfs_thread,
                       &ctx->cred,
                       root_fh,
                       root_fh_len,
                       ctx->path,
                       strlen(ctx->path),
                       CHIMERA_VFS_ATTR_FH,
                       CHIMERA_VFS_LOOKUP_FOLLOW,
                       chimera_nfs_export_root_check_complete,
                       ctx);
} /* chimera_nfs_export_root_check */
