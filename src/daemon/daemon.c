// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/getopt.h"
#include "common/host_file.h"
#include "common/compiler.h"
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <signal.h>
#include <string.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <strings.h>
#endif /* ifdef _WIN32 */
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */
#include <fcntl.h>
#include <errno.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */
#include <jansson.h>
#ifndef _WIN32
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#include <openssl/evp.h>
#endif /* ifndef _WIN32 */

#include "evpl/evpl.h"

/* Brings in server/server.h, which has no include guard. */
#include "daemon/daemon_server_params.h"
#include "vfs/sdk/vfs_cred.h"
#include "server/server_internal.h"
#include "server/nfs/nfs.h"
#include "common/logging.h"
#include "common/common_config.h"
#include "common/chimera_tracing.h"
#include "metrics/metrics.h"
#include "daemon.h"

static volatile sig_atomic_t SigInt;

void
signal_handler(int sig)
{
    SigInt = sig;
} /* signal_handler */

/* Terminate on a startup-validation failure.  By the time the config is
 * being validated, service threads (metrics, listener, log flusher) are
 * already running, and a plain exit() would run libevpl's atexit cleanup,
 * which frees the shared allocator and registries out from under those
 * threads.  The resulting crash storm usually still ends the process, but
 * the concurrent faulting threads can wedge the sanitizer's crash reporting
 * and leave a hung daemon that ignores SIGTERM.  Nothing needs unwinding on
 * a bad config: flush the log buffer so the error reaches the user, then
 * exit without running atexit handlers. */
static void CHIMERA_NORETURN
startup_validation_fail(void)
{
    chimera_log_flush();
#ifdef _WIN32
    /* The CRT's _exit still reaches DLL process-detach callbacks. They cannot
     * safely tear down a partially started server whose threads have not been
     * joined. TerminateProcess skips those callbacks, like _exit on Unix. */
    TerminateProcess(GetCurrentProcess(), 1);
#endif /* ifdef _WIN32 */
    _exit(1);
} /* startup_validation_fail */

#ifndef _WIN32
static int
generate_self_signed_cert(
    const char *cert_path,
    const char *key_path)
{
    EVP_PKEY     *pkey = NULL;
    EVP_PKEY_CTX *pctx = NULL;
    X509         *x509 = NULL;
    X509_NAME    *name = NULL;
    FILE         *fp   = NULL;
    int           rc   = -1;

    chimera_server_info("Generating self-signed certificate...");

    /* Generate RSA key */
    pctx = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, NULL);
    if (!pctx) {
        chimera_server_error("Failed to create EVP_PKEY_CTX");
        goto cleanup;
    }

    if (EVP_PKEY_keygen_init(pctx) <= 0) {
        chimera_server_error("Failed to init keygen");
        goto cleanup;
    }

    if (EVP_PKEY_CTX_set_rsa_keygen_bits(pctx, 2048) <= 0) {
        chimera_server_error("Failed to set RSA key bits");
        goto cleanup;
    }

    if (EVP_PKEY_keygen(pctx, &pkey) <= 0) {
        chimera_server_error("Failed to generate RSA key");
        goto cleanup;
    }

    /* Create X509 certificate */
    x509 = X509_new();
    if (!x509) {
        chimera_server_error("Failed to create X509");
        goto cleanup;
    }

    /* Set version to X509v3 */
    X509_set_version(x509, 2);

    /* Set serial number */
    ASN1_INTEGER_set(X509_get_serialNumber(x509), 1);

    /* Set validity period (1 year) */
    X509_gmtime_adj(X509_get_notBefore(x509), 0);
    X509_gmtime_adj(X509_get_notAfter(x509), 365 * 24 * 60 * 60);

    /* Set public key */
    X509_set_pubkey(x509, pkey);

    /*
     * Build the subject name separately: OpenSSL 4 returns the certificate's
     * own subject as const.  X509_set_subject_name() and
     * X509_set_issuer_name() each store a copy.
     */
    name = X509_NAME_new();
    if (!name) {
        chimera_server_error("Failed to create X509_NAME");
        goto cleanup;
    }

    X509_NAME_add_entry_by_txt(name, "C", MBSTRING_ASC,
                               (unsigned char *) "US", -1, -1, 0);
    X509_NAME_add_entry_by_txt(name, "O", MBSTRING_ASC,
                               (unsigned char *) "Chimera NAS", -1, -1, 0);
    X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC,
                               (unsigned char *) "localhost", -1, -1, 0);

    /* Self-signed: issuer = subject */
    if (!X509_set_subject_name(x509, name) ||
        !X509_set_issuer_name(x509, name)) {
        chimera_server_error("Failed to set certificate subject/issuer");
        goto cleanup;
    }

    /* Sign the certificate */
    if (!X509_sign(x509, pkey, EVP_sha256())) {
        chimera_server_error("Failed to sign certificate");
        goto cleanup;
    }

    /*
     * Write the private key with owner-only (0600) permissions.  The daemon
     * runs with umask(0) (so client file modes on the data path apply
     * verbatim), which means fopen("w") would create this control-plane RSA
     * private key world-readable AND world-writable (mode 0666) -- CWE-276
     * (Incorrect Default Permissions).  Create the file explicitly with
     * O_CREAT|O_EXCL|0600 so the mode is enforced regardless of umask and so a
     * pre-existing (potentially attacker-planted) file in the world-writable
     * /tmp path is rejected rather than overwritten (CWE-377).
     */
    {
        int key_fd = chimera_host_create_private(key_path);

        if (key_fd < 0) {
            chimera_server_error("Failed to open key file: %s (%s)",
                                 key_path, strerror(errno));
            goto cleanup;
        }

        /* Belt-and-suspenders: enforce 0600 explicitly (defense in depth). */
        if (chimera_host_fchmod(key_fd, 0600) < 0) {
            chimera_server_error("Failed to set key file permissions: %s (%s)",
                                 key_path, strerror(errno));
            close(key_fd);
            goto cleanup;
        }

        fp = fdopen(key_fd, "w");
        if (!fp) {
            chimera_server_error("Failed to open key file stream: %s", key_path);
            close(key_fd);
            goto cleanup;
        }
    }
    PEM_write_PrivateKey(fp, pkey, NULL, NULL, 0, NULL, NULL);
    fclose(fp);
    fp = NULL;

    /* Write certificate */
    fp = fopen(cert_path, "w");
    if (!fp) {
        chimera_server_error("Failed to open cert file: %s", cert_path);
        goto cleanup;
    }
    PEM_write_X509(fp, x509);
    fclose(fp);
    fp = NULL;

    chimera_server_info("Self-signed certificate generated: %s, %s",
                        cert_path, key_path);
    rc = 0;

 cleanup:
    if (fp) {
        fclose(fp);
    }
    if (name) {
        X509_NAME_free(name);
    }
    if (x509) {
        X509_free(x509);
    }
    if (pkey) {
        EVP_PKEY_free(pkey);
    }
    if (pctx) {
        EVP_PKEY_CTX_free(pctx);
    }
    return rc;
} /* generate_self_signed_cert */
#endif /* ifndef _WIN32 */

/* Resolved REST HTTPS identity: the configured cert/key, or (POSIX) an
 * auto-generated self-signed one. */
struct chimera_rest_tls_config {
    int         https_port;
    const char *ssl_cert;
    const char *ssl_key;
};

/* Parse command-line options.  Returns -1 to continue startup, or a process
 * exit code (0 or 1) if main() should return immediately (e.g. -v, -h, or an
 * unrecognized option).  Runs before chimera_log_init(), so it must not log
 * through chimera_*() and reports problems on stdout/stderr directly. */
static int
parse_cli_args(
    int          argc,
    char       **argv,
    const char **config_path,
    const char **log_path)
{
    extern char *optarg;
    int          opt;

    while ((opt = getopt(argc, argv, "c:dl:vh")) != -1) {
        switch (opt) {
            case 'c':
                *config_path = optarg;
                break;
            case 'd':
                ChimeraLogLevel = CHIMERA_LOG_DEBUG;
                break;
            case 'l':
                *log_path = optarg;
                break;
            case 'v':
                printf("Version: %s\n", CHIMERA_VERSION);
                return 0;
            case 'h':
            default:
                printf("Usage: chimera-daemon [options]\n"
                       "  -c <config file>   Specify configuration file (default: %s)\n"
                       "  -d                 Enable debug logging\n"
                       "  -l <log file>      Append log messages to this file instead of stdout\n"
                       "  -v                 Print version information\n"
                       "  -h                 Show this help message\n",
                       CONFIG_PATH);
                return 1;
        } /* switch */
    }

    return -1;
} /* parse_cli_args */

static json_t *
load_config_file(const char *config_path)
{
    json_t      *config;
    json_error_t error;

    /* Load config file early to get TLS settings before evpl_init.  A key
     * given twice in one object is refused: jansson would keep the last
     * value without a word, so "nfs_default_listeners": false followed by
     * true would open the default listeners, and a listener entry naming
     * netns twice could land in the server's own namespace. */
    config = json_load_file(config_path, JSON_REJECT_DUPLICATES, &error);

    if (!config) {
        if (json_error_code(&error) == json_error_duplicate_key) {
            fprintf(stderr, "Failed to load configuration file %s: a key is given "
                    "twice in one object (%s, line %d, column %d)\n",
                    config_path, error.text, error.line, error.column);
        } else {
            fprintf(stderr, "Failed to load configuration file %s: %s (line %d, "
                    "column %d)\n", config_path, error.text, error.line,
                    error.column);
        }
    }

    return config;
} /* load_config_file */

#ifndef _WIN32
/* Resolve the REST HTTPS certificate/key when none was configured: generate
 * a self-signed one in the host temp directory.  Returns 0 on success, -1 on
 * failure (error already logged). */
static int
configure_rest_tls_cert(struct chimera_rest_tls_config *tls)
{
    static char auto_cert_path[PATH_MAX];
    static char auto_key_path[PATH_MAX];
    char        temp_directory[PATH_MAX];

    if (chimera_host_temp_directory(temp_directory, sizeof(temp_directory)) ||
        snprintf(auto_cert_path, sizeof(auto_cert_path),
                 "%schimera-rest-%d.crt", temp_directory, getpid()) >= sizeof(auto_cert_path) ||
        snprintf(auto_key_path, sizeof(auto_key_path),
                 "%schimera-rest-%d.key", temp_directory, getpid()) >= sizeof(auto_key_path)) {
        fprintf(stderr, "Temporary certificate path is too long\n");
        return -1;
    }

    if (generate_self_signed_cert(auto_cert_path, auto_key_path) != 0) {
        fprintf(stderr, "Failed to generate self-signed certificate\n");
        return -1;
    }

    tls->ssl_cert = auto_cert_path;
    tls->ssl_key  = auto_key_path;

    return 0;
} /* configure_rest_tls_cert */
#endif /* ifndef _WIN32 */

/* Parse the REST HTTPS settings and, if HTTPS is enabled, configure TLS on
 * evpl_global_config -- using the supplied certificate or, failing that, an
 * auto-generated self-signed one.  Must run before evpl_init().  Returns 0
 * on success, -1 on failure (error already logged). */
static int
configure_rest_tls(
    json_t                         *server_params,
    struct evpl_global_config      *evpl_global_config,
    struct chimera_rest_tls_config *tls)
{
    memset(tls, 0, sizeof(*tls));

    if (server_params) {
        /* Read as the parameter walk checks it: a value outside the int
         * range is reported there as out of range and leaves the default. */
        json_t *https_port_value = json_object_get(server_params, "rest_https_port");
        if (json_is_integer(https_port_value) &&
            json_integer_value(https_port_value) >= INT32_MIN &&
            json_integer_value(https_port_value) <= INT32_MAX) {
            tls->https_port = (int) json_integer_value(https_port_value);
        }

        json_t *ssl_cert_value = json_object_get(server_params, "rest_ssl_cert");
        if (ssl_cert_value && json_is_string(ssl_cert_value)) {
            tls->ssl_cert = json_string_value(ssl_cert_value);
        }

        json_t *ssl_key_value = json_object_get(server_params, "rest_ssl_key");
        if (ssl_key_value && json_is_string(ssl_key_value)) {
            tls->ssl_key = json_string_value(ssl_key_value);
        }
    }

    if (tls->https_port == 0) {
        return 0;
    }

    if (tls->ssl_cert && tls->ssl_key) {
        /* Use provided certificate */
        evpl_global_config_set_tls_cert(evpl_global_config, tls->ssl_cert);
        evpl_global_config_set_tls_key(evpl_global_config, tls->ssl_key);
        return 0;
    }

#ifdef _WIN32
    /* With no supplied identity, libevpl creates a self-signed certificate
     * and CNG key for Schannel. No PEM files or OpenSSL are required. */
    return 0;
#else  /* ifdef _WIN32 */
    if (configure_rest_tls_cert(tls) != 0) {
        return -1;
    }
    evpl_global_config_set_tls_cert(evpl_global_config, tls->ssl_cert);
    evpl_global_config_set_tls_key(evpl_global_config, tls->ssl_key);
    return 0;
#endif /* ifdef _WIN32 */
} /* configure_rest_tls */

/* Build and return the libevpl global config, including REST TLS (see
 * configure_rest_tls()) and the shared "common" config section.  Returns
 * NULL on failure (error already logged). */
static struct evpl_global_config *
build_evpl_global_config(
    json_t                         *config,
    json_t                         *server_params,
    struct chimera_rest_tls_config *tls)
{
    struct evpl_global_config *evpl_global_config = evpl_global_config_init();

    evpl_global_config_set_rdmacm_datagram_size_override(evpl_global_config, 8192);
    evpl_global_config_set_buffer_size(evpl_global_config, 8 * 1024 * 1024);

    /*
     * Receive buffers behind the credits RDMA peers are given.  Every
     * connection of a thread on one RDMA device draws on a single shared
     * receive queue, and an SMB Direct peer is granted up to 255 credits, each
     * a promise that a message it sends will find a buffer.  libevpl's default
     * queue of 256 covers one such peer with nothing to spare, and the queue
     * is topped up only after each batch of completions, so a peer that keeps
     * its window full -- a signed copy to the server, whose data goes inline
     * -- now and then finds the queue empty.  The adapter then refuses the
     * message, the peer backs off for the receiver-not-ready timer, and the
     * copy stops for a second or two each time: one copy went from 180 MiB/s
     * to 9.  1024 backs three such connections per thread and device with
     * room for the refill lag, at 8 MiB of receive buffers for each queue.
     * common.rdmacm_srq_size overrides it.
     */
    evpl_global_config_set_rdmacm_srq_size(evpl_global_config, 1024);

    /*
     * State the ceiling one RPC message needs rather than inheriting whatever
     * libevpl derives from the buffer size, so that raising the NFS transfer
     * size cannot silently outgrow what a message can carry.
     *
     * The relationship is not decorative.  RPCSEC_GSS privacy (sec=krb5p)
     * seals a call into a single opaque, and gss_unwrap takes one contiguous
     * token, so a sealed WRITE has to be gathered into a single allocation --
     * which cannot exceed one buffer.  A transfer size larger than a message
     * would therefore arrive on the wire and then fail to unseal, visible only
     * under krb5p and only above a size nobody routinely tests at.  Saying it
     * here means evpl_init refuses the configuration instead, with a message
     * naming both numbers.
     *
     * The margin covers the RPC and record-marking headers, the GSS credential
     * and verifier, and the framing a seal adds around the payload.
     */
    evpl_global_config_set_rpc2_max_message_size(
        evpl_global_config,
        CHIMERA_NFS_MAX_XFER + CHIMERA_NFS_RPC_OVERHEAD);
    evpl_global_config_set_spin_ns(evpl_global_config, 1000000UL);
    evpl_global_config_set_huge_pages(evpl_global_config, 1);
    evpl_global_config_set_libaio_max_pending(evpl_global_config, 1024);

    /*
     * NFS dials addresses it does not own: the NSM reboot notify, the NLM
     * GRANTED callback, the NFSv4 callback channel and the external rpcbind
     * all connect to whatever the client registered.  Bound the SYN wait so a
     * client that has gone away is reported in seconds rather than after the
     * kernel's ~127 s retry schedule.  7 s allows two SYN retransmits on
     * Linux (3 s would allow one); the peer probes remain the first line and
     * this covers the window between a probe and the connect it clears.
     */
    evpl_global_config_set_tcp_connect_timeout_ms(evpl_global_config, 7000);

    /* XLIO enable/disable is derived from the common tcp_flavor and applied
     * by chimera_apply_common_config() below, before evpl_init(). */

    if (configure_rest_tls(server_params, evpl_global_config, tls) != 0) {
        return NULL;
    }

    /* Apply the shared "common" config section (huge pages / slab size) parsed
     * from the same file, last, so it overrides the hardcoded defaults above. */
    chimera_apply_common_config(config, evpl_global_config);

    return evpl_global_config;
} /* build_evpl_global_config */

/* Metrics port (default 9000); configurable so multiple daemons can share
 * a host (e.g. a pNFS MDS + data server).  metrics_hostname (default all
 * interfaces) lets a deployment keep the unauthenticated endpoint off the
 * client network, e.g. on 127.0.0.1 behind a local collector.  The scrape
 * endpoint follows the same transport flavor as the rest of the server
 * (common.tcp_flavor), read straight from the parsed config -- server_config
 * does not exist yet at this point. */
static struct chimera_metrics *
init_metrics(
    json_t *config,
    json_t *server_params)
{
    int         metrics_port     = 9000;
    const char *metrics_hostname = NULL;

    if (server_params) {
        /* As for rest_https_port: a value outside the int range leaves the
         * default. */
        json_t *mp = json_object_get(server_params, "metrics_port");
        if (json_is_integer(mp) &&
            json_integer_value(mp) >= INT32_MIN && json_integer_value(mp) <= INT32_MAX) {
            metrics_port = (int) json_integer_value(mp);
        }

        json_t *mh = json_object_get(server_params, "metrics_hostname");
        if (json_is_string(mh)) {
            metrics_hostname = json_string_value(mh);
        }
    }

    return chimera_metrics_init(metrics_hostname, metrics_port,
                                chimera_common_tcp_flavor(config));
} /* init_metrics */

/* The settings derived from the shared "common" section, which the
 * server section's table does not cover. */
static void
apply_common_config(
    json_t                       *config,
    struct chimera_server_config *server_config)
{
    struct chimera_common_delegation deleg;

    /* The delegation pools are VFS-level; their home is the shared "common"
     * section. */
    chimera_common_delegation_config(config, &deleg);
    if (deleg.sync_delegation >= 0) {
        chimera_server_config_set_sync_delegation(server_config, deleg.sync_delegation);
    }
    if (deleg.sync_delegation_threads >= 0) {
        chimera_server_config_set_sync_delegation_threads(server_config, deleg.sync_delegation_threads);
    }
    if (deleg.async_delegation >= 0) {
        chimera_server_config_set_async_delegation(server_config, deleg.async_delegation);
    }
    if (deleg.async_delegation_threads >= 0) {
        chimera_server_config_set_async_delegation_threads(server_config, deleg.async_delegation_threads);
    }

    /* RCU reclaim worker count is also a VFS-level setting shared with the
     * client; its canonical home is the "common" section. */
    {
        int rcu_threads = chimera_common_rcu_reclaim_threads(config);

        if (rcu_threads >= 0) {
            chimera_server_config_set_rcu_reclaim_threads(server_config, rcu_threads);
        }
    }

    /* The VFS attribute cache (common.attr_cache) is a VFS-level facility shared
     * with the client; on by default. */
    chimera_server_config_set_attr_cache_enabled(server_config,
                                                 chimera_common_attr_cache_enabled(config));

    /* The VFS name (lookup) cache (common.name_cache) is likewise shared with
     * the client; on by default. */
    chimera_server_config_set_name_cache_enabled(server_config,
                                                 chimera_common_name_cache_enabled(config));

    /* How long umount waits for a mount's handles to drain before reporting
     * EBUSY (common.umount_timeout_ms); shared with the client. */
    chimera_server_config_set_umount_timeout(server_config,
                                             chimera_common_umount_timeout_ms(config));

    chimera_server_config_set_tcp_flavor(server_config, chimera_common_tcp_flavor(config));
} /* apply_common_config */

/* The REST HTTPS port, certificate and key, as configure_rest_tls() resolved
 * them before evpl_init(). */
static void
apply_rest_tls_config(
    struct chimera_server_config         *server_config,
    const struct chimera_rest_tls_config *tls)
{
    if (tls->https_port != 0) {
        chimera_server_config_set_rest_https_port(server_config, tls->https_port);
        if (tls->ssl_cert) {
            chimera_server_config_set_rest_ssl_cert(server_config, tls->ssl_cert);
        }
        if (tls->ssl_key) {
            chimera_server_config_set_rest_ssl_key(server_config, tls->ssl_key);
        }
    }
} /* apply_rest_tls_config */

/* Log one parameter problem the walker or a custom row reported. */
static void
daemon_config_report(
    void       *arg,
    const char *message)
{
    (void) arg;
    chimera_server_error("%s", message);
} /* daemon_config_report */

static void
load_users(
    json_t                *config,
    struct chimera_server *server)
{
    json_t *users = json_object_get(config, "users");

    if (!(users && json_is_array(users))) {
        return;
    }

    json_t *user_entry;
    size_t  user_idx;

    json_array_foreach(users, user_idx, user_entry)
    {
        const char *username  = json_string_value(json_object_get(user_entry, "username"));
        const char *password  = json_string_value(json_object_get(user_entry, "password"));
        const char *smbpasswd = json_string_value(json_object_get(user_entry, "smbpasswd"));
        int         uid       = json_integer_value(json_object_get(user_entry, "uid"));
        int         gid       = json_integer_value(json_object_get(user_entry, "gid"));
        uint32_t    user_gids[CHIMERA_VFS_CRED_MAX_GIDS];
        uint32_t    ngids      = 0;
        json_t     *gids_array = json_object_get(user_entry, "gids");

        if (gids_array && json_is_array(gids_array)) {
            json_t *gid_val;
            size_t  gid_idx;
            json_array_foreach(gids_array, gid_idx, gid_val)
            {
                if (ngids < CHIMERA_VFS_CRED_MAX_GIDS) {
                    user_gids[ngids++] = json_integer_value(gid_val);
                }
            }
        }

        if (!username) {
            chimera_server_error("User entry missing username, skipping");
            continue;
        }

        chimera_server_info("Adding user %s (uid=%d, gid=%d)", username, uid, gid);
        chimera_server_add_user(server, username,
                                password ? password : "",
                                smbpasswd ? smbpasswd : "",
                                NULL,  // SID - synthesized for builtin users
                                uid, gid, ngids, user_gids, 1);
    }
} /* load_users */

static void
load_s3_access_keys(
    json_t                *config,
    struct chimera_server *server)
{
    json_t *s3_access_keys = json_object_get(config, "s3_access_keys");

    if (!(s3_access_keys && json_is_array(s3_access_keys))) {
        return;
    }

    json_t *key_entry;
    size_t  key_idx;

    json_array_foreach(s3_access_keys, key_idx, key_entry)
    {
        const char *access_key = json_string_value(json_object_get(key_entry, "access_key"));
        const char *secret_key = json_string_value(json_object_get(key_entry, "secret_key"));
        const char *key_user   = json_string_value(json_object_get(key_entry, "username"));
        const char *key_canon  = json_string_value(json_object_get(key_entry, "user_id"));
        const char *key_disp   = json_string_value(json_object_get(key_entry, "display_name"));

        if (!access_key || !secret_key) {
            chimera_server_error("S3 access key entry missing access_key or secret_key, skipping");
            continue;
        }

        chimera_server_info("Adding S3 access key %s (user %s)", access_key,
                            key_user ? key_user : "<unbound>");
        chimera_server_add_s3_cred(server, access_key, secret_key, key_user,
                                   key_canon, key_disp, 1);
    }
} /* load_s3_access_keys */

/* "filesystems": named filesystems to ensure exist inside CAP_MKFS modules
 * before any mounts reference them.  Declarative: a filesystem that already
 * exists (EEXIST, e.g. a persistent backend rebooting against the same
 * store) is not an error. */
static void
create_filesystems(
    json_t                *config,
    struct chimera_server *server)
{
    json_t     *filesystems = json_object_get(config, "filesystems");

    if (!filesystems) {
        return;
    }

    const char *fsname;
    json_t     *fs_entry;

    json_object_foreach(filesystems, fsname, fs_entry)
    {
        const char *fs_module  = json_string_value(json_object_get(fs_entry, "module"));
        const char *fs_options = json_string_value(json_object_get(fs_entry, "options"));
        int         fs_rc;

        if (!fs_module) {
            chimera_server_error("Filesystem %s missing module", fsname);
            startup_validation_fail();
        }

        chimera_server_info("Creating filesystem %s in module %s...", fsname, fs_module);

        fs_rc = chimera_server_mkfs(server, fs_module, fsname, fs_options);

        if (fs_rc == CHIMERA_VFS_EEXIST) {
            chimera_server_info("Filesystem %s already exists in module %s", fsname, fs_module);
        } else if (fs_rc != 0) {
            chimera_server_error("Failed to create filesystem %s in module %s",
                                 fsname, fs_module);
            startup_validation_fail();
        }
    }
} /* create_filesystems */

/* Mounts are made in file order, as fstab's are: a mount point must exist
 * when its mount is made, so a mount inside another comes after it, and a
 * mount at "/" covers whatever the built-in root held.  Returns the
 * "mounts" json object (borrowed reference) so the caller can derive the
 * default S3 bucket root from it. */
static json_t *
apply_mounts(
    json_t                *config,
    struct chimera_server *server)
{
    json_t     *mounts = json_object_get(config, "mounts");
    const char *name;
    json_t     *mount;

    if (!mounts) {
        return mounts;
    }

    json_object_foreach(mounts, name, mount)
    {
        const char *module, *path, *mount_options;
        int         mount_rc;

        module        = json_string_value(json_object_get(mount, "module"));
        path          = json_string_value(json_object_get(mount, "path"));
        mount_options = json_string_value(json_object_get(mount, "options"));

        if (!module || !path) {
            chimera_server_error("Mount %s missing %s", name,
                                 module ? "path" : "module");
            startup_validation_fail();
        }

        /* "create": create the backend directory path (and any missing
         * parents) before mounting, for backends initialized empty.  May be
         * `true` (mode 0755) or an object `{ "mode": "0755" }` -- the mode
         * is an octal string; created dirs are owned by the server identity. */
        json_t  *create_val  = json_object_get(mount, "create");
        int      do_create   = 0;
        uint32_t create_mode = 0755;

        if (json_is_true(create_val)) {
            do_create = 1;
        } else if (json_is_object(create_val)) {
            json_t *mode_val = json_object_get(create_val, "mode");
            do_create = 1;
            if (json_is_string(mode_val)) {
                create_mode = (uint32_t) strtol(json_string_value(mode_val), NULL, 8);
            } else if (json_is_integer(mode_val)) {
                create_mode = (uint32_t) json_integer_value(mode_val);
            }
        }

        chimera_server_info("Mounting %s://%s to /%s%s%s%s...",
                            module, path, name,
                            mount_options ? " options=" : "",
                            mount_options ? mount_options : "",
                            do_create ? " (create)" : "");

        if (do_create) {
            if (chimera_server_mkpath(server, module, path, create_mode) != 0) {
                /* Hard fail: the operator asked for the path to be created
                 * and it could not be, so do not silently mount a missing
                 * or wrong target. */
                chimera_server_error("Failed to create mount path %s://%s for /%s",
                                     module, path, name);
                startup_validation_fail();
            }
        }

        mount_rc = chimera_server_mount(server, name, module, path, mount_options);

        if (mount_rc != 0) {
            /* Hard fail, like the mkpath failure above: carrying on would
             * add the shares/exports over a root that does not exist and
             * report the server ready, leaving clients with confusing
             * errors (e.g. NFS4ERR_NOENT on the export). */
            chimera_server_error("Failed to mount %s://%s to /%s (vfs error %d)",
                                 module, path, name, mount_rc);
            startup_validation_fail();
        }
    }

    return mounts;
} /* apply_mounts */

/* A share/export/bucket section whose protocol is not enabled is a
 * contradiction: nothing would ever serve it.  Fail hard like the
 * malformed-export errors below rather than silently not serving. */
static void
create_smb_shares(
    json_t                       *config,
    struct chimera_server        *server,
    struct chimera_server_config *server_config)
{
    json_t     *shares = json_object_get(config, "shares");
    const char *name;
    json_t     *share;

    if (shares && json_object_size(shares) > 0 &&
        !chimera_server_config_get_smb_enabled(server_config)) {
        chimera_server_error("Config declares SMB shares but server.protocols.smb.enabled is false");
        startup_validation_fail();
    }

    if (!shares) {
        return;
    }

    json_object_foreach(shares, name, share)
    {
        json_t     *ca   = json_object_get(share, "continuous_availability");
        json_t     *enc  = json_object_get(share, "encrypt_data");
        json_t     *fl2  = json_object_get(share, "force_level2_oplock");
        json_t     *anon = json_object_get(share, "anonymous_access");
        const char *path = json_string_value(json_object_get(share, "path"));

        /* Opens the share to null sessions, so a value that is not a boolean
         * refuses to start rather than be read as false or true by accident. */
        if (anon && !json_is_boolean(anon)) {
            chimera_server_error("Share %s: \"anonymous_access\" must be a boolean", name);
            startup_validation_fail();
        }

        chimera_server_info("Adding SMB share %s -> %s", name, path);
        chimera_server_create_share(server, name, path,
                                    json_is_true(ca) ? 1 : 0);

        if (json_is_true(enc)) {
            chimera_server_share_set_encrypt_data(server, name);
        }

        if (json_is_true(fl2)) {
            chimera_server_share_set_force_level2_oplock(server, name);
        }

        if (json_is_true(anon)) {
            chimera_server_share_set_anonymous_access(server, name);
        }
    }
} /* create_smb_shares */

/* Test-harness aid: seed the symbolic-link fixtures the WPTS MS-SMB2
 * CreateClose symlink cases expect to pre-exist on the share, and the
 * MS-FSA suite's fixtures (a directory + a regular file).  Enabled only
 * when CHIMERA_SMB_SEED_SYMLINKS / CHIMERA_SMB_SEED_FSA name the backend
 * module (e.g. "memfs"), since no SMB client can create a reparse-point
 * symlink on an empty share. */
static void
seed_smb_test_fixtures(struct chimera_server *server)
{
    const char *seed_module     = getenv("CHIMERA_SMB_SEED_SYMLINKS");
    const char *seed_fsa_module = getenv("CHIMERA_SMB_SEED_FSA");

    /* Where on the module the fixtures go.  "/" was the implicit filesystem
     * every backend used to have; a CAP_MKFS backend has none, so the harness
     * names the filesystem its shares mount (e.g. "fs0"). */
    const char *seed_path = getenv("CHIMERA_SMB_SEED_PATH");

    if (!seed_path || !seed_path[0]) {
        seed_path = "/";
    }

    if (seed_module && seed_module[0]) {
        if (chimera_server_seed_symlinks(server, seed_module, seed_path) != 0) {
            chimera_server_error("Failed to seed symlink fixtures on module %s",
                                 seed_module);
        } else {
            chimera_server_info("Seeded symlink fixtures on module %s", seed_module);
        }
    }

    if (seed_fsa_module && seed_fsa_module[0]) {
        if (chimera_server_seed_fsa(server, seed_fsa_module, seed_path) != 0) {
            chimera_server_error("Failed to seed FSA fixtures on module %s",
                                 seed_fsa_module);
        } else {
            chimera_server_info("Seeded FSA fixtures on module %s", seed_fsa_module);
        }
    }
} /* seed_smb_test_fixtures */

/* Check the keys of every "exports" entry and return the number of problems
 * reported.  An unknown key refuses to start, like a bad access or squash
 * value: ignoring an old "options" or "root_squash" key would serve the
 * export more openly than written.  The values are checked by
 * create_nfs_exports(). */
static int
check_export_keys(
    json_t                       *config,
    struct chimera_server_config *server_config)
{
    json_t                *exports = json_object_get(config, "exports");
    const char            *name;
    json_t                *export;
    struct chimera_cfg_ctx ctx;

    memset(&ctx, 0, sizeof(ctx));
    ctx.server_config = server_config;
    ctx.root          = config;
    ctx.report        = daemon_config_report;

    json_object_foreach(exports, name, export)
    {
        char path[CHIMERA_CFG_PATH_MAX];

        chimera_cfg_child_path(path, sizeof(path), "exports", name);
        chimera_cfg_walk(&ctx, chimera_daemon_export_params, export, path);
    }

    return ctx.invalid;
} /* check_export_keys */

/* Two passes over the exports object: entries pinning an explicit export_id
 * are created first so auto-assignment for the remaining entries cannot
 * take an id a later entry pins; with a single pass, whether startup
 * succeeds would depend on key order in the config. */
static void
create_nfs_exports(
    json_t                       *config,
    struct chimera_server        *server,
    struct chimera_server_config *server_config)
{
    json_t     *exports = json_object_get(config, "exports");
    const char *name;
    json_t     *export;

    if (exports && json_object_size(exports) > 0 &&
        !chimera_server_config_get_nfs_enabled(server_config)) {
        chimera_server_error("Config declares NFS exports but server.protocols.nfs.enabled is false");
        startup_validation_fail();
    }

    for (int pass = 0; exports && pass < 2; pass++) {
        json_object_foreach(exports, name, export)
        {
            json_t     *exp_id_j = json_object_get(export, "export_id");

            if ((exp_id_j != NULL) != (pass == 0)) {
                continue;
            }

            json_t     *access_j  = json_object_get(export, "access");
            json_t     *squash_j  = json_object_get(export, "squash");
            json_t     *anonuid_j = json_object_get(export, "anonuid");
            json_t     *anongid_j = json_object_get(export, "anongid");
            uint32_t    export_id = 0;
            const char *access_s  = json_string_value(access_j);
            const char *squash_s  = json_string_value(squash_j);
            uint32_t    access    = CHIMERA_NFS_EXPORT_ACCESS_RW;
            uint32_t    squash    = CHIMERA_NFS_SQUASH_NONE;
            uint32_t    anonuid   = chimera_server_config_get_anonuid(server_config);
            uint32_t    anongid   = chimera_server_config_get_anongid(server_config);
            const char *path;

            path = json_string_value(json_object_get(export, "path"));

            /* A missing or non-string path would otherwise flow into the
             * export as the literal string "(null)" and boot an export that
             * fails only when clients try to mount it. */
            if (!path) {
                chimera_server_error("Export '%s': missing or non-string "
                                     "\"path\"", name);
                startup_validation_fail();
            }

            /* Access mode: "ro" | "rw" (default rw).  A value that doesn't
             * parse is fatal: booting anyway would silently turn a requested
             * read-only export read-write. */
            if (access_j) {
                if (access_s && strcasecmp(access_s, "ro") == 0) {
                    access = CHIMERA_NFS_EXPORT_ACCESS_RO;
                } else if (access_s && strcasecmp(access_s, "rw") == 0) {
                    access = CHIMERA_NFS_EXPORT_ACCESS_RW;
                } else {
                    chimera_server_error("Invalid export '%s' access value '%s' "
                                         "(expected ro/rw)", name,
                                         access_s ? access_s : "(not a string)");
                    startup_validation_fail();
                }
            }

            /* Squash policy: "none" | "root" | "all" (default none).  A value
             * that doesn't parse is fatal: booting anyway would leave a
             * requested squash unapplied. */
            if (squash_j) {
                if (squash_s && strcasecmp(squash_s, "none") == 0) {
                    squash = CHIMERA_NFS_SQUASH_NONE;
                } else if (squash_s && strcasecmp(squash_s, "root") == 0) {
                    squash = CHIMERA_NFS_SQUASH_ROOT;
                } else if (squash_s && strcasecmp(squash_s, "all") == 0) {
                    squash = CHIMERA_NFS_SQUASH_ALL;
                } else {
                    chimera_server_error("Invalid export '%s' squash value '%s' "
                                         "(expected none/root/all)", name,
                                         squash_s ? squash_s : "(not a string)");
                    startup_validation_fail();
                }
            }

            /* Anon ids must be validated before the unsigned cast: a
             * non-integer json value reads as 0, which would silently map
             * squashed callers to uid/gid 0 (root). */
            if (anonuid_j) {
                json_int_t v = json_integer_value(anonuid_j);

                if (!json_is_integer(anonuid_j) || v < 0 || v > UINT32_MAX) {
                    chimera_server_error("Export '%s': invalid anonuid "
                                         "(expected integer 0..%u)",
                                         name, UINT32_MAX);
                    startup_validation_fail();
                }
                anonuid = (uint32_t) v;
            }
            if (anongid_j) {
                json_int_t v = json_integer_value(anongid_j);

                if (!json_is_integer(anongid_j) || v < 0 || v > UINT32_MAX) {
                    chimera_server_error("Export '%s': invalid anongid "
                                         "(expected integer 0..%u)",
                                         name, UINT32_MAX);
                    startup_validation_fail();
                }
                anongid = (uint32_t) v;
            }

            /* Stable export id: the id is embedded in wire file handles, so
             * clustered servers exporting the same directory must pin the
             * same value.  A wrong id silently defeats that, so reject bad
             * values outright rather than falling back to auto-assignment. */
            if (exp_id_j) {
                json_int_t v = json_is_integer(exp_id_j) ?
                    json_integer_value(exp_id_j) : -1;

                if (!json_is_integer(exp_id_j) ||
                    v < 1 || v > CHIMERA_NFS_EXPORT_ID_MAX) {
                    chimera_server_error("Export '%s': invalid export_id "
                                         "(expected integer 1..%u)",
                                         name, CHIMERA_NFS_EXPORT_ID_MAX);
                    startup_validation_fail();
                }
                export_id = (uint32_t) v;
            }

            /* Allowed security flavors: an optional array of
             * "sys"/"krb5"/"krb5i"/"krb5p".  Absent (mask 0) permits any
             * flavor, preserving historical behavior; a non-empty list
             * restricts the export and rejects others with NFS4ERR_WRONGSEC.
             * Every malformed shape is fatal: a typo'd flavor, non-string
             * entry, or non-array value silently dropped would leave the
             * mask at 0 -- "any flavor allowed" -- turning a requested
             * Kerberos-only export wide open to AUTH_SYS. */
            json_t  *sec_j    = json_object_get(export, "sec");
            uint32_t sec_mask = 0;

            if (sec_j && !json_is_array(sec_j)) {
                chimera_server_error("Export '%s': \"sec\" must be an array "
                                     "of flavor strings", name);
                startup_validation_fail();
            }
            if (sec_j) {
                size_t  si;
                json_t *flavor_j;
                json_array_foreach(sec_j, si, flavor_j)
                {
                    const char *f = json_string_value(flavor_j);

                    if (!f) {
                        chimera_server_error("Export '%s': \"sec\" entry %zu "
                                             "is not a string", name, si);
                        startup_validation_fail();
                    }
                    if (strcasecmp(f, "sys") == 0 || strcasecmp(f, "auth_sys") == 0) {
                        sec_mask |= CHIMERA_NFS_SEC_SYS;
                    } else if (strcasecmp(f, "krb5") == 0) {
                        sec_mask |= CHIMERA_NFS_SEC_KRB5;
                    } else if (strcasecmp(f, "krb5i") == 0) {
                        sec_mask |= CHIMERA_NFS_SEC_KRB5I;
                    } else if (strcasecmp(f, "krb5p") == 0) {
                        sec_mask |= CHIMERA_NFS_SEC_KRB5P;
                    } else {
                        chimera_server_error("Invalid export '%s' sec flavor '%s' "
                                             "(expected sys/krb5/krb5i/krb5p)", name, f);
                        startup_validation_fail();
                    }
                }
            }

            /* Optional acceptor: the server principal callers must have
             * authenticated to.  A non-string or over-long value is fatal:
             * ignoring it would leave the export open to every acceptor. */
            json_t     *acceptor_j = json_object_get(export, "acceptor");
            const char *acceptor   = NULL;

            if (acceptor_j) {
                acceptor = json_string_value(acceptor_j);
                if (!acceptor || strlen(acceptor) >= CHIMERA_NFS_ACCEPTOR_MAX) {
                    chimera_server_error("Export '%s': \"acceptor\" must be a "
                                         "string shorter than %u bytes", name,
                                         CHIMERA_NFS_ACCEPTOR_MAX);
                    startup_validation_fail();
                }
                if (acceptor[0] && (sec_mask & CHIMERA_NFS_SEC_SYS)) {
                    chimera_server_error("Export '%s': \"acceptor\" cannot be "
                                         "combined with the \"sec\" flavor sys",
                                         name);
                    startup_validation_fail();
                }
            }

            char export_id_str[16] = "auto";

            if (export_id) {
                snprintf(export_id_str, sizeof(export_id_str), "%u", export_id);
            }

            chimera_server_info("Adding NFS export %s -> %s (%s, %s, export_id %s)",
                                name, path,
                                access & CHIMERA_NFS_EXPORT_ACCESS_RO ? "ro" : "rw",
                                squash == CHIMERA_NFS_SQUASH_ALL ? "squash all" :
                                squash == CHIMERA_NFS_SQUASH_NONE ? "squash none" :
                                "squash root",
                                export_id_str);
            /* All validated settings are applied atomically at creation, so
             * the export is never live with permissive defaults while a
             * follow-up set_options/set_sec call is pending. */
            struct chimera_nfs_export_opts opts = {
                .has_access   = 1,
                .has_squash   = 1,
                .has_anonuid  = 1,
                .has_anongid  = 1,
                .has_sec      = 1,
                .has_acceptor = acceptor != NULL,
                .access       = access,
                .squash       = squash,
                .anonuid      = anonuid,
                .anongid      = anongid,
                .sec_allowed  = sec_mask,
                .acceptor     = acceptor,
            };

            if (chimera_server_create_export(server, name, path, export_id,
                                             &opts) != 0) {
                /* Unreachable name, duplicate name or unusable export_id.
                 * Proceeding would serve a namespace the operator did not
                 * configure -- an export no client can mount, or file handles
                 * minted under a different id than was pinned, which breaks
                 * cluster failover in a way clients only notice later.  Fail
                 * hard like the mount-path errors above. */
                chimera_server_error("Failed to create export '%s'", name);
                startup_validation_fail();
            }
        }
    }
} /* create_nfs_exports */

static void
create_s3_buckets(
    json_t                       *config,
    struct chimera_server        *server,
    struct chimera_server_config *server_config)
{
    json_t     *buckets = json_object_get(config, "buckets");
    const char *name;
    json_t     *bucket;

    if (buckets && json_object_size(buckets) > 0 &&
        !chimera_server_config_get_s3_enabled(server_config)) {
        chimera_server_error("Config declares S3 buckets but server.protocols.s3.enabled is false");
        startup_validation_fail();
    }

    if (!buckets) {
        return;
    }

    json_object_foreach(buckets, name, bucket)
    {
        const char *path = json_string_value(json_object_get(bucket, "path"));

        chimera_server_info("Adding S3 bucket %s -> %s", name, path);
        chimera_server_create_bucket(server, name, path);
    }
} /* create_s3_buckets */

/* FUSE mountpoints: local kernel mounts of chimera namespace paths, keyed by
 * mountpoint directory.  Linux-only; on other builds
 * chimera_server_create_fuse_mount always rejects, which the
 * contradiction check below reports at startup. */
static void
create_fuse_mounts(
    json_t                       *config,
    struct chimera_server        *server,
    struct chimera_server_config *server_config)
{
    json_t     *fuse_mounts = json_object_get(config, "fuse_mounts");
    json_t     *fuse_mount;
    const char *fuse_mountpoint;

    if (fuse_mounts && json_object_size(fuse_mounts) > 0 &&
        !chimera_server_config_get_fuse_enabled(server_config)) {
        chimera_server_error("Config declares FUSE mounts but server.protocols.fuse.enabled is false");
        startup_validation_fail();
    }

    if (!fuse_mounts) {
        return;
    }

    json_object_foreach(fuse_mounts, fuse_mountpoint, fuse_mount)
    {
        const char *path, *fuse_options;

        path = json_string_value(json_object_get(fuse_mount, "path"));

        if (!path) {
            chimera_server_error("FUSE mount '%s': missing \"path\"",
                                 fuse_mountpoint);
            startup_validation_fail();
            continue;
        }

        fuse_options = json_string_value(json_object_get(fuse_mount, "options"));

        chimera_server_info("Adding FUSE mount %s -> %s", fuse_mountpoint, path);

        if (chimera_server_create_fuse_mount(server, fuse_mountpoint,
                                             path, fuse_options) != 0) {
            chimera_server_error(
                "FUSE mount '%s' rejected (non-Linux build, fuse disabled, or bad options)",
                fuse_mountpoint);
            startup_validation_fail();
        }
    }
} /* create_fuse_mounts */

/* The VFS path under which runtime CreateBucket requests materialize new
 * bucket directories. Explicit server.protocols.s3.bucket_root wins;
 * otherwise default to the first configured mount ("/<mount-name>"). Leave
 * unset (runtime bucket creation disabled) if neither is available. */
static void
configure_s3_bucket_root(
    json_t                *config,
    struct chimera_server *server,
    json_t                *mounts)
{
    json_t     *s3 = json_object_get(json_object_get(json_object_get(config, "server"),
                                                     "protocols"), "s3");
    const char *bucket_root = json_string_value(json_object_get(s3, "bucket_root"));
    char        default_root[256];

    if (!bucket_root && mounts) {
        const char *first_mount;
        json_t     *mount_val;

        json_object_foreach(mounts, first_mount, mount_val)
        {
            snprintf(default_root, sizeof(default_root), "/%s", first_mount);
            bucket_root = default_root;
            break;
        }
    }

    if (bucket_root) {
        chimera_server_info("S3 runtime bucket root: %s", bucket_root);
        chimera_server_set_s3_bucket_root(server, bucket_root);
    }
} /* configure_s3_bucket_root */

/* A configuration may enable no protocol at all, as one in the old flat
 * form does: say so once rather than start a server that serves nothing
 * without a word. */
static void
report_no_protocol(const struct chimera_server_config *server_config)
{
    if (!chimera_server_config_get_nfs_enabled(server_config) &&
        !chimera_server_config_get_smb_enabled(server_config) &&
        !chimera_server_config_get_s3_enabled(server_config) &&
        !chimera_server_config_get_fuse_enabled(server_config)) {
        chimera_server_info("No protocol is enabled: "
                            "set server.protocols.<nfs|smb|s3|fuse>.enabled to serve");
    }
} /* report_no_protocol */

static void
install_signal_handlers(void)
{
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
#ifdef _WIN32
    signal(SIGBREAK, signal_handler);
#else  /* ifdef _WIN32 */
    /* Some supervisors stop the daemons they manage with SIGQUIT and expect an
     * orderly shutdown.  Its default action would terminate with a core dump,
     * so treat it like SIGTERM; a core is still available through SIGABRT. */
    signal(SIGQUIT, signal_handler);
#endif /* ifdef _WIN32 */
} /* install_signal_handlers */

static void
run_server_until_signal(void)
{
    while (!SigInt) {
        sleep(1);
    }

    chimera_server_info("Shutting down server (signal=%d)...", SigInt);
} /* run_server_until_signal */

static void
shutdown_server(
    struct chimera_server  *server,
    json_t                 *config,
    struct chimera_metrics *metrics)
{
    chimera_server_destroy(server);

    /* Flush and close tracing exporters after the server's threads have drained
     * and unregistered (chimera_server_destroy joined them). */
    chimera_tracing_destroy();

    /* Optionally persist a final metrics scrape (common.metrics_file) before
     * tearing down the registry, so short-lived runs keep their metrics. */
    {
        const char *metrics_file = chimera_common_metrics_file(config);

        if (metrics_file) {
            chimera_metrics_dump_file(chimera_metrics_get(metrics), metrics_file);
        }
    }

    chimera_metrics_destroy(metrics);
#ifdef _WIN32
    /* Schannel/CNG cleanup must run before Windows unloads RPC and crypto DLLs.
     * All server and exporter event loops have been joined above. */
    evpl_cleanup();
#endif /* ifdef _WIN32 */

    chimera_server_info("Server shutdown complete.");
} /* shutdown_server */

int
main(
    int    argc,
    char **argv)
{
    const char                    *config_path = CONFIG_PATH;
    json_t                        *config;
    json_t                        *server_params;
    json_t                        *mounts;
    struct chimera_server         *server;
    struct chimera_server_config  *server_config;
    struct evpl_global_config     *evpl_global_config;
    struct chimera_metrics        *metrics;
    struct chimera_rest_tls_config tls;
    struct chimera_cfg_ctx         ctx;
    const char                    *log_path = NULL;
    int                            cli_rc;
    int                            export_problems;

    /* Options come first: the log thread picks its output stream when
     * chimera_log_init() starts it, so -l must be known by then. */
    cli_rc = parse_cli_args(argc, argv, &config_path, &log_path);
    if (cli_rc >= 0) {
        return cli_rc;
    }

    if (log_path) {
        /* Append mode: after logrotate's copytruncate empties the file, the
         * next write lands at the new end instead of leaving a hole. */
        FILE *log_file = fopen(log_path, "a");

        if (!log_file) {
            fprintf(stderr, "Failed to open log file %s: %s\n",
                    log_path, strerror(errno));
            return 1;
        }

        chimera_log_set_file(log_file);
    }

    chimera_log_init();

#if CHIMERA_SANITIZE != 1
    /* If we are not using address sanitizer, add a crash handler to
     * print stack on signals.   Otherwise, let address sanitizer
     * handle it.
     */
    chimera_enable_crash_handler();
 #endif /* ifndef CHIMERA_SANITIZE */

    evpl_set_log_fn(chimera_vlog, chimera_log_flush);

    /* first we need to clear the umask to make sure file are created with porper mode.*/
    umask(0);

    config = load_config_file(config_path);
    if (!config) {
        return 1;
    }

    server_params = json_object_get(config, "server");

    evpl_global_config = build_evpl_global_config(config, server_params, &tls);
    if (!evpl_global_config) {
        json_decref(config);
        return 1;
    }

    evpl_init(evpl_global_config);

    /* Bring up OpenTelemetry span tracing if common.tracing.enabled (off by
    * default).  Must run after evpl_init (the gRPC exporter spins up an evpl
    * thread) and before the server's core threads start producing spans. */
    chimera_tracing_init(config);

    install_signal_handlers();

    chimera_server_info("Initializing server...");

    metrics = init_metrics(config, server_params);

    server_config = chimera_server_config_init();

    /* The section names, the whole server section and the keys of every
     * export are checked before a fatal problem among them stops the daemon,
     * so one run reports them all.  In the server section any other problem
     * is logged and leaves that setting at its default, except an unknown key
     * under server.protocols, which is fatal like an unknown export key.  The
     * export values, and the other sections, are checked below as they are
     * applied. */
    memset(&ctx, 0, sizeof(ctx));
    ctx.server_config = server_config;
    ctx.root          = config;
    ctx.report        = daemon_config_report;
    chimera_daemon_apply_config(&ctx);
    export_problems = check_export_keys(config, server_config);

    apply_common_config(config, server_config);
    apply_rest_tls_config(server_config, &tls);

    if (ctx.fatal || export_problems) {
        json_decref(config);
        startup_validation_fail();
    }

    report_no_protocol(server_config);

    server = chimera_server_init(server_config, chimera_metrics_get(metrics));

    load_users(config, server);
    load_s3_access_keys(config, server);
    create_filesystems(config, server);

    mounts = apply_mounts(config, server);

    /* Now that the nfs-module backing mounts exist, resolve each pNFS data
     * server's backing root so the MDS can create backing files on it. */
    chimera_server_pnfs_resolve(server);

    create_smb_shares(config, server, server_config);
    seed_smb_test_fixtures(server);
    create_nfs_exports(config, server, server_config);
    create_s3_buckets(config, server, server_config);
    create_fuse_mounts(config, server, server_config);
    configure_s3_bucket_root(config, server, mounts);

    chimera_server_start(server);

    run_server_until_signal();

    shutdown_server(server, config, metrics);

    json_decref(config);

    return 0;
} /* main */

