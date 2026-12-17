// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/compiler.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */
#include "common/platform.h"
#include "common/thread.h"
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <arpa/inet.h>
#endif /* ifdef _WIN32 */



#include "smb.h"
#include "server/protocol.h"
#include "vfs/vfs.h"
#include "common/macros.h"
#include "common/misc.h"
#include "common/evpl_iovec_cursor.h"
#include "server/server.h"
#include "evpl/evpl.h"
#include "smb_internal.h"
#include "smb_async_interim.h"
#include "smb_wbclient.h"
#include "smb_account_cache.h"
#include "smb_procs.h"
#include "smb_notify.h"
#include "smb_dump.h"
#include "smb_trace.h"
#include "smb_common/smb_signing.h"
#include "smb_common/smb_encrypt.h"
#include "smb_common/smb_compress.h"
#include "xxhash.h"

static const uint8_t SMB2_PROTOCOL_ID[4] = { 0xFE, 'S', 'M', 'B' };

/* STATUS_NOTIFY_ENUM_DIR is a CHANGE_NOTIFY-specific warning meaning
 * "client should rescan the directory".  It is NOT a real error and
 * MUST be returned with the regular CHANGE_NOTIFY response body, not
 * the SMB2 error body.  Treat it like SUCCESS for compound dispatch
 * and reply formatting. */
static inline int
chimera_smb_is_error_status(unsigned int status)
{
    return status != SMB2_STATUS_SUCCESS &&
           status != SMB2_STATUS_MORE_PROCESSING_REQUIRED &&
           status != SMB2_STATUS_NOTIFY_ENUM_DIR;
} /* chimera_smb_is_error_status */

static inline int
chimera_smb_query_info_partial(const struct chimera_smb_request *request)
{
    if (request->smb2_hdr.command != SMB2_QUERY_INFO ||
        request->status != SMB2_STATUS_BUFFER_OVERFLOW ||
        request->query_info.info_type == SMB2_INFO_SECURITY) {
        return 0;
    }

    if (request->query_info.info_type == SMB2_INFO_FILE &&
        request->query_info.info_class == SMB2_FILE_FULL_EA_INFO) {
        return request->query_info.ea_out_len > 0;
    }

    return request->query_info.output_length > 0;
} /* chimera_smb_query_info_partial */

/*
 * Establish the server's ServerGuid (MS-SMB2 2.2.4 / 3.3.5.4).  The ServerGuid
 * must uniquely identify this server AND stay stable across restarts so that
 * SMB3 clients can session-bind / durable-reconnect / multichannel-match to the
 * same node.  Generate it once and persist it under the configured state_dir
 * (mirroring the NFS fh.key mechanism); regenerate only if the file is absent
 * or invalid.  If no state_dir is configured, fall back to a per-process random
 * GUID (unique, but not stable -- acceptable for an ephemeral deployment).
 */
static void
chimera_smb_server_guid_init(
    struct chimera_server_smb_shared   *shared,
    const struct chimera_server_config *config)
{
    const char *state_dir = chimera_server_config_get_state_dir(config);
    char        path[512];
    int         fd;

    if (state_dir && state_dir[0]) {
        snprintf(path, sizeof(path), "%s/smb_server.guid", state_dir);

        fd = open(path, O_RDONLY);
        if (fd >= 0) {
            ssize_t n = read(fd, shared->guid, SMB2_GUID_SIZE);
            close(fd);
            if (n == (ssize_t) SMB2_GUID_SIZE) {
                chimera_smb_info("Loaded SMB ServerGuid from %s", path);
                return;
            }
            chimera_smb_error("Short read of SMB ServerGuid %s; regenerating", path);
        }
    }

    if (chimera_getrandom(shared->guid, SMB2_GUID_SIZE) != 0) {
        /* Last-resort fallback: derive from a per-host identity so two distinct
         * hosts still differ even if getrandom is unavailable. */
        XXH128_hash_t h = XXH3_128bits(shared->config.identity,
                                       strlen(shared->config.identity));
        memcpy(shared->guid, &h, SMB2_GUID_SIZE);
        chimera_smb_error("getrandom failed for SMB ServerGuid; "
                          "falling back to identity-derived GUID");
        return;
    }

    if (!state_dir || !state_dir[0]) {
        chimera_smb_info("Generated per-process SMB ServerGuid "
                         "(no state_dir; not stable across restarts)");
        return;
    }

    fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd >= 0) {
        if (write(fd, shared->guid, SMB2_GUID_SIZE) != (ssize_t) SMB2_GUID_SIZE) {
            chimera_smb_error("Failed to persist SMB ServerGuid to %s; GUID will "
                              "not survive restart", path);
        } else {
            chimera_smb_info("Generated and persisted SMB ServerGuid at %s", path);
        }
        close(fd);
    } else {
        chimera_smb_error("Could not persist SMB ServerGuid to %s (%s); GUID will "
                          "not survive restart", path, strerror(errno));
    }
} /* chimera_smb_server_guid_init */

static void *
chimera_smb_server_init(
    const struct chimera_server_config *config,
    struct chimera_vfs                 *vfs,
    struct prometheus_metrics          *metrics)
{
    struct chimera_server_smb_shared           *shared = calloc(1, sizeof(*shared));
    const struct chimera_server_config_smb_nic *smb_nic_info;
    int                                         i, rdma = 0;
    struct sockaddr_storage                    *ss;
    struct sockaddr_in                         *sin;
    struct sockaddr_in6                        *sin6;

    if (!shared) {
        return NULL;
    }

    if (!chimera_server_config_get_smb_enabled(config)) {
        chimera_smb_info("SMB server disabled (not enabled in config)");
        free(shared);
        return NULL;
    }

    shared->tcp_flavor   = chimera_server_config_get_tcp_flavor(config);
    shared->tcp_protocol = chimera_tcp_flavor_to_protocol(shared->tcp_flavor);

    shared->config.port = chimera_server_config_get_smb_port(config);

    /* Over RDMA, SMB Direct listens on 445 in the RDMA CM port space, apart
     * from the TCP listener on the same number.  Inproc endpoint names are one
     * namespace for stream and datagram listeners, so there SMB Direct needs a
     * name of its own. */
    shared->config.rdma_port = shared->tcp_flavor == CHIMERA_TCP_FLAVOR_INPROC ?
        SMB_DIRECT_INPROC_PORT : 445;

    shared->config.capabilities = SMB2_GLOBAL_CAP_LARGE_MTU | SMB2_GLOBAL_CAP_MULTI_CHANNEL |
        SMB2_GLOBAL_CAP_LEASING;

    shared->config.num_dialects = chimera_server_config_get_smb_num_dialects(config);

    for (i = 0; i < shared->config.num_dialects; i++) {
        shared->config.dialects[i] = chimera_server_config_get_smb_dialects(config, i);
    }

    shared->config.num_nic_info = chimera_server_config_get_smb_num_nic_info(config);

    for (i = 0; i < shared->config.num_nic_info; i++) {
        smb_nic_info = chimera_server_config_get_smb_nic_info(config, i);

        ss = &shared->config.nic_info[i].addr;

        memset(ss, 0, sizeof(*ss));

        if (strchr(smb_nic_info->address, ':')) {
            sin6              = (struct sockaddr_in6 *) ss;
            sin6->sin6_family = AF_INET6;
            inet_pton(AF_INET6, smb_nic_info->address, &sin6->sin6_addr);
        } else {
            sin             = (struct sockaddr_in *) ss;
            sin->sin_family = AF_INET;
            inet_pton(AF_INET, smb_nic_info->address, &sin->sin_addr);
        }
        shared->config.nic_info[i].speed = smb_nic_info->speed * 1000000000UL;
        shared->config.nic_info[i].rdma  = smb_nic_info->rdma;
        shared->config.nic_info[i].rss   = smb_nic_info->rss;

        if (shared->config.nic_info[i].rdma) {
            rdma = 1;
        }

        chimera_smb_info("SMB Multichannel: %s, speed: %llu, rdma: %d, rss: %d", smb_nic_info->address,
                         smb_nic_info->speed, smb_nic_info->rdma, smb_nic_info->rss);
    }

    snprintf(shared->config.identity, sizeof(shared->config.identity), "chimera");

    // Copy SMB auth config from server config
    shared->config.auth.winbind_enabled             = chimera_server_config_get_smb_winbind_enabled(config);
    shared->config.auth.kerberos_enabled            = chimera_server_config_get_smb_kerberos_enabled(config);
    shared->config.auth.kerberos_anonymous_fallback =
        chimera_server_config_get_smb_kerberos_anonymous_fallback(config);

    const char *winbind_domain = chimera_server_config_get_smb_winbind_domain(config);
    if (winbind_domain && winbind_domain[0]) {
        strncpy(shared->config.auth.winbind_domain, winbind_domain,
                sizeof(shared->config.auth.winbind_domain) - 1);
    }

    const char *kerberos_keytab = chimera_server_config_get_smb_kerberos_keytab(config);
    if (kerberos_keytab && kerberos_keytab[0]) {
        strncpy(shared->config.auth.kerberos_keytab, kerberos_keytab,
                sizeof(shared->config.auth.kerberos_keytab) - 1);
    }

    const char *kerberos_realm = chimera_server_config_get_smb_kerberos_realm(config);
    if (kerberos_realm && kerberos_realm[0]) {
        strncpy(shared->config.auth.kerberos_realm, kerberos_realm,
                sizeof(shared->config.auth.kerberos_realm) - 1);
    }

    if (shared->config.auth.winbind_enabled) {
        chimera_smb_info("SMB Auth: Winbind integration enabled (domain: %s)",
                         shared->config.auth.winbind_domain[0] ? shared->config.auth.winbind_domain : "(not set)");

        /* Register winbind as an identity-resolver miss handler so the VFS can
         * resolve real AD SIDs <-> uids (and uid -> real SID) on demand, behind
         * the default NSS handler. */
        chimera_vfs_identity_register_handler(vfs, smb_wbclient_identity_handler,
                                              NULL);

        /* Winbind's answers to the LSARPC account lookups, kept by SID and by
         * name so repeated lookups do not go back to winbind. */
        shared->account_cache = chimera_smb_account_cache_create(
            CHIMERA_SMB_ACCOUNT_CACHE_ENTRIES, CHIMERA_SMB_ACCOUNT_CACHE_TTL);
        chimera_smb_abort_if(!shared->account_cache, "failed to create the LSARPC account cache");
    }
    if (shared->config.auth.kerberos_enabled) {
#ifndef CHIMERA_HAVE_GSSAPI
        chimera_smb_abort_if(1, "Kerberos requested but this build has no GSSAPI provider");
#endif /* ifndef CHIMERA_HAVE_GSSAPI */
        chimera_smb_info("SMB Auth: Kerberos enabled (realm: %s, keytab: %s)",
                         shared->config.auth.kerberos_realm[0] ? shared->config.auth.kerberos_realm : "(not set)",
                         shared->config.auth.kerberos_keytab[0] ? shared->config.auth.kerberos_keytab : "(default)");

        /* Say once, at startup, what a Kerberos principal turns into when no
        * winbind is there to map it; the per-logon lines refer back here. */
        if (!shared->config.auth.winbind_enabled) {
            if (shared->config.auth.kerberos_anonymous_fallback) {
                chimera_smb_info("SMB Auth: Kerberos without winbind: every authenticated principal "
                                 "is served as uid/gid 65534 (kerberos_anonymous_fallback)");
            } else {
                chimera_smb_error("SMB Auth: Kerberos without winbind and without "
                                  "kerberos_anonymous_fallback: every Kerberos logon will be refused");
            }
        } else if (shared->config.auth.kerberos_anonymous_fallback) {
            chimera_smb_info("SMB Auth: kerberos_anonymous_fallback ignored: winbind_enabled is set, "
                             "winbind maps every Kerberos principal");
        }
    }

    /* Resolve the identity advertised in NTLM CHALLENGE messages once at
     * startup: the winbind lookup behind it is a blocking winbindd round
     * trip that must stay off the per-connection request path. */
    smb_ntlm_resolve_server_identity(&shared->config.auth,
                                     &shared->config.auth.server_identity);

    shared->config.soft_fail_bad_req            = chimera_server_config_get_soft_fail_bad_req(config);
    shared->config.persistent_handles           = chimera_server_config_get_smb_persistent_handles(config);
    shared->config.directory_leases             = chimera_server_config_get_smb_directory_leases(config);
    shared->config.named_streams                = chimera_server_config_get_smb_named_streams(config);
    shared->config.signing_required             = chimera_server_config_get_smb_signing_required(config);
    shared->config.encryption                   = chimera_server_config_get_smb_encryption(config);
    shared->config.encryption_ciphers           = chimera_server_config_get_smb_encryption_ciphers(config);
    shared->config.compression                  = chimera_server_config_get_smb_compression(config);
    shared->config.leases                       = chimera_server_config_get_smb_leases(config);
    shared->config.oplocks                      = chimera_server_config_get_smb_oplocks(config);
    shared->config.allow_anonymous_access       = chimera_server_config_get_smb_allow_anonymous_access(config);
    shared->config.notify_disabled              = chimera_server_config_get_smb_notify_disabled(config);
    shared->config.acl_inherited_canonicalize   = chimera_server_config_get_smb_acl_inherited_canonicalize(config);
    shared->config.mode_from_sid                = chimera_server_config_get_smb_mode_from_sid(config);
    shared->config.posix_rename                 = chimera_server_config_get_smb_posix_rename(config);
    shared->config.smb2_max_async_credits       = chimera_server_config_get_smb2_max_async_credits(config);
    shared->config.fs_physical_bytes_per_sector = chimera_server_config_get_smb_fs_physical_bytes_per_sector(config);
    shared->config.fs_sector_size_flags         = chimera_server_config_get_smb_fs_sector_size_flags(config);
    shared->config.replay_pending_windows       = chimera_server_config_get_smb_replay_pending_windows(config);

    if (shared->config.persistent_handles) {
        chimera_smb_info("SMB3 durable/persistent handles enabled (in-memory state)");
    }

    if (shared->config.directory_leases) {
        chimera_smb_info("SMB3 directory leases enabled");
    }

    if (shared->config.named_streams) {
        chimera_smb_info("SMB named streams (ADS) enabled");
    }

    shared->vfs     = vfs;
    shared->metrics = metrics;

    /* ServerGuid: unique per server, stable across restarts (persisted under
     * state_dir).  Was previously XXH3_128("chimera") -- identical on every
     * instance (issue #984). */
    chimera_smb_server_guid_init(shared, config);

    /* Capture this SMB server instance's start time (MS-SMB2 3.3.1.5 Global
     * ServerStartTime).  Reported in NEGOTIATE so clients can detect an
     * in-place restart -- this is the instance start, not the OS boot time. */
    {
        struct timespec start;
        clock_gettime(CLOCK_REALTIME, &start);
        shared->server_start_time = chimera_nt_time(&start);
    }

    /* Derive the server's account-domain (machine) SID S-1-5-21-X-Y-Z once, from
     * a stable per-host identity (/etc/machine-id, else hostname), so the SIDs
     * the LSARPC/SAMR services hand out are unique per server and survive a
     * restart -- a precondition for any stored NT-form ACL to stay valid.  This
     * replaces the former fixed S-1-5-21-1111-2222-3333. */
    {
        char          hostid[256] = { 0 };
        XXH128_hash_t h;
#ifdef _WIN32
        chimera_smb_abort_if(chimera_windows_machine_identity(hostid, sizeof(hostid)),
                             "Could not determine the Windows machine identity");
#else  /* ifdef _WIN32 */
        FILE         *fp = fopen("/etc/machine-id", "r");

        if (fp) {
            if (!fgets(hostid, sizeof(hostid), fp)) {
                hostid[0] = '\0';
            }
            fclose(fp);
        }
        if (hostid[0] == '\0' && gethostname(hostid, sizeof(hostid)) != 0) {
            hostid[0] = '\0';
        }
        if (hostid[0] == '\0') {
            snprintf(hostid, sizeof(hostid), "chimera-%lx", (unsigned long) gethostid());
        }

#endif /* ifdef _WIN32 */
        h                             = XXH3_128bits(hostid, strlen(hostid));
        shared->machine_domain_sub[0] = (uint32_t) h.low64 | 1;   /* never zero */
        shared->machine_domain_sub[1] = (uint32_t) (h.low64 >> 32);
        shared->machine_domain_sub[2] = (uint32_t) h.high64;
    }

#ifdef CHIMERA_HAVE_GSSAPI
    shared->svc      = GSS_C_NO_NAME;
    shared->srv_cred = GSS_C_NO_CREDENTIAL;

    uint32_t        min;
    gss_buffer_desc name;

    name.value  = "cifs@10.67.25.209";
    name.length = strlen(name.value);

    gss_import_name(&min, &name, GSS_C_NT_HOSTBASED_SERVICE, &shared->svc);
    //gss_acquire_cred(&min, shared->svc, 0, GSS_C_NO_OID_SET, GSS_C_ACCEPT, &shared->srv_cred, NULL, NULL);
#endif /* ifdef CHIMERA_HAVE_GSSAPI */

    shared->endpoint = chimera_tcp_flavor_endpoint_create(shared->tcp_flavor, "0.0.0.0",
                                                          shared->config.port);

    if (rdma) {
        shared->endpoint_rdma = chimera_tcp_flavor_endpoint_create(shared->tcp_flavor, "0.0.0.0",
                                                                   shared->config.rdma_port);
    }

    shared->listener = evpl_listener_create_named("chm_smb_listen");

    evpl_mutex_init(&shared->sessions_lock, NULL);
    evpl_mutex_init(&shared->shares_lock, NULL);
    evpl_mutex_init(&shared->trees_lock, NULL);
    evpl_mutex_init(&shared->threads_lock, NULL);

    /* Seed the persistent-id allocator with a random, nonzero base so ids do
     * not restart from a fixed value across daemon restarts (a courtesy to the
     * future on-disk persistence layer; 0 is reserved for "no file id"). */
    atomic_init(&shared->next_persistent_id, (chimera_rand64() | 1));

    chimera_smb_durable_table_init(&shared->durable);

    return shared;
} /* smb_server_init */

static void
chimera_smb_server_stop(void *data)
{
    struct chimera_server_smb_shared *shared = data;

    evpl_listener_destroy(shared->listener);
} /* smb_server_stop */

static void
chimera_smb_server_destroy(void *data)
{
    struct chimera_server_smb_shared *shared = data;
    struct chimera_smb_share         *share;
    struct chimera_smb_session       *session;
    struct chimera_smb_tree          *tree;


    chimera_smb_abort_if(shared->sessions, "active sessions exist at server shutdown")

    chimera_smb_durable_table_destroy(&shared->durable);

    chimera_smb_account_cache_destroy(shared->account_cache);  /* NULL-safe */

    while (shared->free_sessions) {
        session = shared->free_sessions;
        LL_DELETE(shared->free_sessions, session);
        chimera_smb_session_destroy(session);
    }

    while (shared->free_trees) {
        tree = shared->free_trees;
        LL_DELETE(shared->free_trees, tree);
        free(tree);
    }

    while (shared->shares) {
        share = shared->shares;
        LL_DELETE(shared->shares, share);
        chimera_smb_sharemode_destroy(&share->sharemode);
        free(share);
    }

#ifdef CHIMERA_HAVE_GSSAPI
    uint32_t min;

    if (shared->svc != GSS_C_NO_NAME) {
        gss_release_name(&min, &shared->svc);
    }

    if (shared->srv_cred != GSS_C_NO_CREDENTIAL) {
        gss_release_cred(&min, &shared->srv_cred);
    }
#endif /* ifdef CHIMERA_HAVE_GSSAPI */

    evpl_mutex_destroy(&shared->threads_lock);

    free(shared);
} /* smb_server_destroy */

static void
chimera_smb_server_start(void *data)
{
    struct chimera_server_smb_shared *shared = data;
    int                               rc;

    rc = evpl_listen(shared->listener, shared->tcp_protocol, shared->endpoint);
    chimera_smb_abort_if(rc, "failed to listen for SMB");

    if (shared->endpoint_rdma) {
        rc = evpl_listen(shared->listener,
                         chimera_tcp_flavor_to_rdma_protocol(shared->tcp_flavor, 0),
                         shared->endpoint_rdma);
        chimera_smb_abort_if(rc, "failed to listen for SMB over RDMA");
    }
} /* smb_server_start */

/* Fill the header of a data-transfer message about to be sent on conn.  The
 * message grants the peer the receive credits it is short of its target
 * (MS-SMBD 3.1.5.9): none when it already holds that many, which is what keeps
 * a peer from collecting more credits than it asked for.
 *
 * It also spends one of the send credits the peer granted this side (MS-SMBD
 * 3.1.5.1), so the caller must have checked there is one.  Because it grants
 * all the peer is short of, the peer holds its whole target once any message
 * has gone, the last credit's included, and can always send the message that
 * grants this side more; and an empty message owed to the peer has nothing
 * left to say that this one has not. */
static inline void
chimera_smb_direct_fill_hdr(
    struct chimera_smb_conn *conn,
    struct smb_direct_hdr   *hdr,
    int                      remaining_length,
    int                      data_length)
{
    uint16_t grant = 0;

    if (conn->rdma_recv_credits < conn->rdma_recv_credit_target) {
        grant                   = conn->rdma_recv_credit_target - conn->rdma_recv_credits;
        conn->rdma_recv_credits = conn->rdma_recv_credit_target;
    }

    chimera_smb_abort_if(conn->rdma_send_credits == 0,
                         "SMB Direct message sent without a send credit");

    conn->rdma_send_credits--;
    conn->rdma_empty_owed = 0;
    conn->rdma_msgs_sent++;

    hdr->credits_requested = 255;
    hdr->credits_granted   = grant;
    hdr->flags             = 0;
    hdr->reserved          = 0;
    hdr->remaining_length  = remaining_length;
    hdr->data_offset       = SMB_DIRECT_DATA_OFFSET;
    hdr->data_length       = data_length;
} /* chimera_smb_direct_fill_hdr */

/* Send an empty SMB Direct data-transfer message (MS-SMBD 3.1.5.4): the bare
 * 20-byte header, no payload, DataOffset and DataLength 0.  This is the
 * answer to a peer's SMB_DIRECT_RESPONSE_REQUESTED, and what grants a peer
 * credits when it runs low with no reply on its way; like every message this
 * server sends, it grants whatever the peer is short of its target, and it
 * needs a send credit (chimera_smb_direct_flush sends it when there is one). */
static void
chimera_smb_direct_send_empty(
    struct evpl             *evpl,
    struct chimera_smb_conn *conn)
{
    struct evpl_iovec      iov;
    struct smb_direct_hdr *hdr;

    evpl_iovec_alloc(evpl, sizeof(*hdr), 8, 1, 0, &iov);

    hdr = evpl_iovec_data(&iov);
    chimera_smb_direct_fill_hdr(conn, hdr, 0, 0);
    hdr->data_offset = 0;

    evpl_iovec_set_length(&iov, sizeof(*hdr));
    evpl_sendv(evpl, conn->bind, &iov, 1, sizeof(*hdr), EVPL_SEND_FLAG_TAKE_REF);
} /* chimera_smb_direct_send_empty */

/* Send what there are send credits for of an SMB Direct reply's payload:
 * `length` bytes of SMB2 message that start SMB_DIRECT_DATA_OFFSET bytes into
 * iov, of which the first `sent` have gone already.  Returns how many more
 * bytes went this time; the caller keeps iov.
 *
 * The payload is carved into fragments, each with a header iovec of its own
 * and payload segments CLONED from iov, so every fragment holds its own
 * references and nothing a later fragment needs is moved or released by an
 * earlier send.  A fragment carries at most conn->rdma_max_send bytes and at
 * most SMB_DIRECT_FRAGMENT_MAX_IOV iovecs, so one whose payload runs out of
 * iovecs first is shorter than rdma_max_send.  That is legal: the peer
 * reassembles by RemainingDataLength (MS-SMBD), not by fragment size. */
static int
chimera_smb_direct_send_fragments(
    struct evpl             *evpl,
    struct chimera_smb_conn *conn,
    struct evpl_iovec       *iov,
    int                      niov,
    int                      length,
    int                      sent)
{
    struct evpl_iovec_cursor cursor;
    struct evpl_iovec        frag_iov[SMB_DIRECT_FRAGMENT_MAX_IOV];
    struct smb_direct_hdr   *hdr;
    int                      left = length - sent, want, before, moved, n;

    if (!conn->rdma_send_credits) {
        return 0;
    }

    evpl_iovec_cursor_init(&cursor, iov, niov);
    /* Step over the header space reserved in place, which goes unused here,
     * and what earlier calls sent. */
    evpl_iovec_cursor_skip(&cursor, SMB_DIRECT_DATA_OFFSET + sent);

    while (left && conn->rdma_send_credits) {
        want = conn->rdma_max_send;

        if (left < want) {
            want = left;
        }

        before = evpl_iovec_cursor_consumed(&cursor);

        n = evpl_iovec_cursor_move(&cursor, &frag_iov[1], SMB_DIRECT_FRAGMENT_MAX_IOV - 1,
                                   want, 1);

        /* Less than want when the fragment ran out of iovecs first. */
        moved = evpl_iovec_cursor_consumed(&cursor) - before;

        chimera_smb_abort_if(moved == 0, "SMB Direct reply ran out of iovecs with %d bytes left",
                             left);

        left -= moved;

        evpl_iovec_alloc(evpl, SMB_DIRECT_DATA_OFFSET, 8, 1, 0, &frag_iov[0]);

        hdr = evpl_iovec_data(&frag_iov[0]);
        memset(hdr, 0, SMB_DIRECT_DATA_OFFSET); /* the 4 pad bytes */
        chimera_smb_direct_fill_hdr(conn, hdr, left, moved);

        evpl_sendv(evpl, conn->bind, frag_iov, 1 + n, moved + SMB_DIRECT_DATA_OFFSET,
                   EVPL_SEND_FLAG_TAKE_REF);
    }

    return length - sent - left;
} /* chimera_smb_direct_send_fragments */

/* Send an SMB Direct reply: payload_length bytes of SMB2 message that start
 * SMB_DIRECT_DATA_OFFSET bytes into reply_iov, whose first iovec reserves
 * that space for the data-transfer header (MS-SMBD 2.2.3).
 *
 * Takes ownership of reply_iov[0..reply_niov); the caller must not touch them
 * afterwards.
 *
 * A reply that fits one fragment and one send goes out as is, with the header
 * filled in place, and its iovecs move to evpl in that single send.  Anything
 * else goes out in fragments (chimera_smb_direct_send_fragments).
 *
 * Each message needs a send credit from the peer, and a reply can be many
 * messages: a megabyte read over a signed session, whose data cannot go by
 * RDMA, is 129 of them, to a Windows client that starts a connection with 15
 * credits.  What finds no credit waits on conn->rdma_tx, the rest of a reply
 * that got part way included, and chimera_smb_direct_flush sends it as the
 * peer grants more.  Replies leave in the order they came: one that arrives
 * while another waits goes behind it, since the fragments of two messages
 * must not mix. */
static void
chimera_smb_direct_send_reply(
    struct evpl             *evpl,
    struct chimera_smb_conn *conn,
    struct evpl_iovec       *reply_iov,
    int                      reply_niov,
    int                      payload_length)
{
    struct chimera_smb_direct_tx *tx;
    struct smb_direct_hdr        *hdr;
    int                           sent = 0;

    if (!conn->rdma_tx_head) {
        if (conn->rdma_send_credits &&
            payload_length <= conn->rdma_max_send &&
            reply_niov <= SMB_DIRECT_FRAGMENT_MAX_IOV) {
            /* The 4 pad bytes after the header were zeroed when the reply was
             * started. */
            hdr = evpl_iovec_data(&reply_iov[0]);
            chimera_smb_direct_fill_hdr(conn, hdr, 0, payload_length);
            evpl_sendv(evpl, conn->bind, reply_iov, reply_niov,
                       payload_length + SMB_DIRECT_DATA_OFFSET, EVPL_SEND_FLAG_TAKE_REF);
            return;
        }

        sent = chimera_smb_direct_send_fragments(evpl, conn, reply_iov, reply_niov,
                                                 payload_length, 0);

        if (sent == payload_length) {
            evpl_iovecs_release(evpl, reply_iov, reply_niov);
            return;
        }
    }

    tx = malloc(sizeof(*tx) + reply_niov * sizeof(tx->iov[0]));

    chimera_smb_abort_if(tx == NULL, "out of memory queueing an SMB Direct reply");

    tx->next   = NULL;
    tx->niov   = reply_niov;
    tx->length = payload_length;
    tx->sent   = sent;

    for (int i = 0; i < reply_niov; i++) {
        evpl_iovec_move(&tx->iov[i], &reply_iov[i]);
    }

    if (conn->rdma_tx_tail) {
        conn->rdma_tx_tail->next = tx;
    } else {
        conn->rdma_tx_head = tx;
    }

    conn->rdma_tx_tail = tx;
    conn->rdma_tx_waits++;
} /* chimera_smb_direct_send_reply */

/* The peer has just granted send credits, or is owed an empty message: send
 * what was waiting.  Replies go first, in order and as far as the credits
 * reach; each of their messages grants the peer its credits and answers a
 * request for a prompt response as well as an empty one would.  The empty
 * message goes only when it is still owed after them and a credit is left;
 * otherwise it waits for the next grant, like everything else. */
static void
chimera_smb_direct_flush(
    struct evpl             *evpl,
    struct chimera_smb_conn *conn)
{
    struct chimera_smb_direct_tx *tx;

    while (conn->rdma_send_credits && (tx = conn->rdma_tx_head)) {
        tx->sent += chimera_smb_direct_send_fragments(evpl, conn, tx->iov, tx->niov,
                                                      tx->length, tx->sent);

        if (tx->sent < tx->length) {
            break;
        }

        conn->rdma_tx_head = tx->next;

        if (!conn->rdma_tx_head) {
            conn->rdma_tx_tail = NULL;
        }

        evpl_iovecs_release(evpl, tx->iov, tx->niov);
        free(tx);
    }

    if (conn->rdma_empty_owed && conn->rdma_send_credits) {
        if (!(conn->rdma_empty_owed & SMB_DIRECT_OWE_RESPONSE)) {
            conn->rdma_credit_grants++;
        }

        chimera_smb_direct_send_empty(evpl, conn);
    }
} /* chimera_smb_direct_flush */

static inline void
chimera_smb_compound_advance(
    struct chimera_smb_compound *compound);

/* The session whose keys encrypt this compound's reply, or NULL when the
 * reply goes out in cleartext: chimera_smb_reply_encrypts for the compound's
 * first request.  Both the compression decision and the encryption path ask
 * this, so a compressed reply can never leave in cleartext when the
 * encryption path would have encrypted it. */
static inline struct chimera_smb_session *
chimera_smb_reply_encrypt_session(struct chimera_smb_compound *compound)
{
    struct chimera_smb_request *req0;
    struct chimera_smb_session *session;

    if (compound->num_requests == 0 || !compound->requests[0]->session_handle) {
        return NULL;
    }

    req0    = compound->requests[0];
    session = req0->session_handle->session;

    return chimera_smb_reply_encrypts(session, compound->received_encrypted,
                                      req0->smb2_hdr.command == SMB2_NEGOTIATE ||
                                      req0->smb2_hdr.command == SMB2_SESSION_SETUP,
                                      req0->tree) ? session : NULL;
} /* chimera_smb_reply_encrypt_session */

/* Does the reply to this request carry an ERROR Response (MS-SMB2 2.2.2) rather
 * than its command's own body?
 *
 * An over-limit FSCTL_SRV_COPYCHUNK is rejected with
 * STATUS_INVALID_PARAMETER, but the reply is still a full IOCTL Response
 * whose 12-byte output buffer carries a SRV_COPYCHUNK_RESPONSE
 * advertising the server limits, so the client resubmits within them
 * (MS-SMB2 2.2.32.1 / 3.3.5.15.6).
 *
 * STATUS_BUFFER_OVERFLOW on an IOCTL is the same shape: it is a WARNING
 * (0x8...), not an error, and MS-SMB2 3.3.4.4 has the server return the
 * output that DID fit alongside it -- which is the whole point of the
 * status, since the client uses the partial result and asks for the
 * rest.  Without this exception the generic ERROR Response replaces the
 * body, and a handler that carefully truncated its output to
 * MaxOutputResponse (chimera_smb_qar_finalize does exactly that for
 * FSCTL_QUERY_ALLOCATED_RANGES) has that work silently discarded.
 *
 * A QUERY_INFO whose reply does not fit OutputBufferLength is the same
 * again (MS-SMB2 3.3.5.20.1/2): the part that fits is returned with
 * BUFFER_OVERFLOW -- for FileFullEaInformation, the entries that fit,
 * and the client resumes from the next one.
 *
 * All other errors get the generic SMB2 ERROR Response. */
static inline int
chimera_smb_reply_is_error_body(const struct chimera_smb_request *request)
{
    return chimera_smb_is_error_status(request->status) &&
           !(request->smb2_hdr.command == SMB2_IOCTL &&
             (request->ioctl.cc_limit_response ||
              request->status == SMB2_STATUS_BUFFER_OVERFLOW)) &&
           !chimera_smb_query_info_partial(request);
} /* chimera_smb_reply_is_error_body */

/* The size a reply iovec has unless one reply needs more. */
#define CHIMERA_SMB_REPLY_IOV_SIZE  8192

/* Room for a header, the largest fixed body or the NEGOTIATE contexts, and the
 * padding before the next reply.  Less than CHIMERA_SMB_REPLY_IOV_SIZE, so that
 * much can always be had. */
#define CHIMERA_SMB_REPLY_BASE_ROOM 2048

/* An upper bound on the bytes the reply to this request writes at the reply
 * cursor: its header, its body and its padding, but not the data it brings in
 * iovecs of its own (chimera_smb_reply_iov_count).  Only the fields of a body
 * that is really emitted are looked at: the others may be left over from an
 * earlier use of the request. */
static uint32_t
chimera_smb_reply_room(const struct chimera_smb_request *request)
{
    const struct chimera_server_smb_shared *shared = request->compound->thread->shared;
    uint32_t                                room   = CHIMERA_SMB_REPLY_BASE_ROOM;

    if (chimera_smb_reply_is_error_body(request)) {
        if (request->status == SMB2_STATUS_STOPPED_ON_SYMLINK &&
            request->smb2_hdr.command == SMB2_CREATE &&
            request->create.r_symlink_error) {
            /* The target twice, each byte of it at most one UTF-16 unit. */
            room += 4 * request->create.r_symlink_target_len;
        }
        return room;
    }

    switch (request->smb2_hdr.command) {
        case SMB2_SESSION_SETUP:
            room += request->compound->conn->ntlm_output_len;
            break;
        case SMB2_QUERY_INFO:
            if (request->query_info.info_type == SMB2_INFO_SECURITY) {
                room += request->query_info.sec_buf_len;
            } else if (request->query_info.info_type == SMB2_INFO_FILE) {
                switch (request->query_info.info_class) {
                    case SMB2_FILE_ALL_INFO:
                    case SMB2_FILE_NORMALIZED_NAME_INFO:
                        room += chimera_smb_utf16le_len(request->query_info.open_file->full_path,
                                                        request->query_info.open_file->full_path_len);
                        break;
                    case SMB2_FILE_FULL_EA_INFO:
                        room += request->query_info.ea_out_len;
                        break;
                    case SMB2_FILE_STREAM_INFO:
                        room += chimera_smb_query_stream_info_size(request);
                        break;
                } /* switch */
            }
            break;
        case SMB2_IOCTL:
            switch (request->ioctl.ctl_code) {
                case SMB2_FSCTL_GET_REPARSE_POINT:
                    room += request->ioctl.rp_response_len;
                    break;
                case SMB2_FSCTL_QUERY_ALLOCATED_RANGES:
                    room += 16 * request->ioctl.sp_qar_count;
                    break;
                case SMB2_FSCTL_QUERY_NETWORK_INTERFACE_INFO:
                    room += 152 * shared->config.num_nic_info;
                    break;
            } /* switch */
            break;
        case SMB2_CHANGE_NOTIFY:
            /* What chimera_smb_change_notify_reply returns at most. */
            room += request->change_notify.output_buffer_length < 16384 ?
                request->change_notify.output_buffer_length : 16384;
            break;
    } /* switch */

    return room;
} /* chimera_smb_reply_room */

/* Make sure the cursor has more than room contiguous bytes ahead of it: more,
 * because the append helpers step to the next iovec when they fill one to its
 * last byte.  Where the current iovec is too short, a new one follows what has
 * been written to it.  Returns -1, with the cursor as it was, if libevpl's
 * buffers are too small for room. */
static int
chimera_smb_reply_reserve(
    struct evpl              *evpl,
    struct evpl_iovec_cursor *cursor,
    uint32_t                  room)
{
    struct evpl_iovec iov;
    uint32_t          size = room + 1 > CHIMERA_SMB_REPLY_IOV_SIZE ? room + 1 : CHIMERA_SMB_REPLY_IOV_SIZE;

    if (cursor->iov->length - cursor->offset > room) {
        return 0;
    }

    if (evpl_iovec_alloc(evpl, size, 8, 1, 0, &iov) < 0) {
        return -1;
    }

    if (cursor->offset == 0) {
        /* Nothing written yet: all it holds is the rest of the buffer that the
         * iovecs of the reply before it split. */
        evpl_iovec_release(evpl, cursor->iov);
    } else {
        evpl_iovec_set_length(cursor->iov, cursor->offset);
        cursor->iov++;
    }

    evpl_iovec_move(cursor->iov, &iov);
    cursor->offset = 0;
    cursor->niov   = 1;

    return 0;
} /* chimera_smb_reply_reserve */

/* An upper bound on the iovecs the reply to a compound takes: the first one,
 * and for each reply one it may be given to be written in, those it brings,
 * and the rest of the one that these split. */
static int
chimera_smb_reply_iov_count(const struct chimera_smb_compound *compound)
{
    const struct chimera_smb_request *request;
    int                               i, count = 1;

    for (i = 0; i < compound->num_requests; i++) {
        request = compound->requests[i];

        if (request->status == SMB2_STATUS_PENDING) {
            continue;
        }

        count += 2;

        if (chimera_smb_reply_is_error_body(request)) {
            continue;
        }

        if (request->smb2_hdr.command == SMB2_READ) {
            count += request->read.niov;
        } else if (request->smb2_hdr.command == SMB2_QUERY_DIRECTORY ||
                   (request->smb2_hdr.command == SMB2_IOCTL &&
                    request->ioctl.ctl_code == SMB2_FSCTL_TRANSCEIVE_PIPE)) {
            count++;
        }
    }

    return count;
} /* chimera_smb_reply_iov_count */

/* Answer a request whose reply there is no room for with an error instead,
 * which chimera_smb_reply_room then counts as CHIMERA_SMB_REPLY_BASE_ROOM. */
static void
chimera_smb_reply_refuse(struct chimera_smb_request *request)
{
    /* The EA list is freed by the body that will not be emitted now. */
    if (request->smb2_hdr.command == SMB2_QUERY_INFO &&
        request->query_info.info_type == SMB2_INFO_FILE &&
        request->query_info.info_class == SMB2_FILE_FULL_EA_INFO) {
        free(request->query_info.ea_out);
        request->query_info.ea_out = NULL;
    }

    request->status = SMB2_STATUS_INSUFFICIENT_RESOURCES;
} /* chimera_smb_reply_refuse */

/* Fold the first len bytes of the SMB2 message in reply_iov, which starts after
 * hdr_len bytes of transport header, into the preauth-integrity hash. */
static void
chimera_smb_preauth_fold_reply(
    struct chimera_smb_conn *conn,
    struct evpl_iovec       *reply_iov,
    int                      reply_niov,
    uint32_t                 hdr_len,
    uint32_t                 len)
{
    struct evpl_iovec_cursor cursor;
    uint8_t                 *msg;

    if (hdr_len + len <= reply_iov[0].length) {
        chimera_smb_preauth_extend(conn->preauth_hash,
                                   (uint8_t *) evpl_iovec_data(&reply_iov[0]) + hdr_len,
                                   len);
        return;
    }

    /* Other replies follow in the same compound, and did not all fit. */
    msg = malloc(len);
    chimera_smb_abort_if(!msg, "Failed to allocate %u bytes for the preauth hash", len);

    evpl_iovec_cursor_init(&cursor, reply_iov, reply_niov);
    evpl_iovec_cursor_skip(&cursor, hdr_len);
    evpl_iovec_cursor_copy(&cursor, msg, len);
    chimera_smb_preauth_extend(conn->preauth_hash, msg, len);
    free(msg);
} /* chimera_smb_preauth_fold_reply */

/* chimera_smb_compound_reply_send, once it has found the connection open and a
 * place for chimera_smb_reply_iov_count iovecs, reply_iov. */
static inline int
chimera_smb_compound_reply_send_iov(
    struct chimera_smb_compound *compound,
    struct evpl_iovec           *reply_iov)
{
    struct chimera_server_smb_thread *thread = compound->thread;
    struct evpl                      *evpl   = thread->evpl;
    struct chimera_smb_conn          *conn   = compound->conn;
    struct evpl_iovec_cursor          reply_cursor;
    struct netbios_header            *netbios_hdr = NULL;
    struct smb2_header               *reply_hdr;
    struct smb_direct_hdr            *direct_hdr = NULL;
    struct chimera_smb_request       *request;
    uint32_t                         *prev_command     = NULL;
    uint32_t                          prev_hdr         = 0;
    uint32_t                          preauth_fold_len = 0;
    uint32_t                          first_len;
    int                               i, rc;
    int                               reply_hdr_len, reply_payload_length;

    smb_dump_compound_reply(compound);

    /* Index of the last response that will actually be emitted: trailing
     * alignment padding is only needed BETWEEN compounded responses (it aligns
     * the next response's header); the final response goes out at its natural
     * length.  A padded tail can confuse a client -- samba's client identifies a
     * COPYCHUNK error-with-data reply by its exact 12-byte output size. */
    int first_emitted = -1;
    int last_emitted  = -1;

    for (i = 0; i < compound->num_requests; i++) {
        if (compound->requests[i]->status != SMB2_STATUS_PENDING) {
            if (first_emitted < 0) {
                first_emitted = i;
            }
            last_emitted = i;
        }
    }

    /* The first iovec holds the transport header and the first response, except
     * for data that comes in iovecs of its own, and is longer than they need,
     * which is what chimera_smb_reply_reserve asks for. */
    reply_hdr_len = chimera_smb_conn_is_direct(conn) ?
        SMB_DIRECT_DATA_OFFSET : (int) sizeof(struct netbios_header);
    first_len = CHIMERA_SMB_REPLY_IOV_SIZE;

    if (first_emitted >= 0) {
        uint32_t room = chimera_smb_reply_room(compound->requests[first_emitted]);

        if (reply_hdr_len + room + 1 > first_len) {
            first_len = reply_hdr_len + room + 1;
        }
    }

    rc = evpl_iovec_alloc(evpl, first_len, 8, 1, 0, &reply_iov[0]);

    if (rc < 0 && first_emitted >= 0) {
        chimera_smb_reply_refuse(compound->requests[first_emitted]);
        rc = evpl_iovec_alloc(evpl, CHIMERA_SMB_REPLY_IOV_SIZE, 8, 1, 0, &reply_iov[0]);
    }

    chimera_smb_abort_if(rc < 0, "No buffer for an SMB2 error response");

    evpl_iovec_cursor_init(&reply_cursor, reply_iov, 1);

    if (chimera_smb_conn_is_direct(conn)) {
        direct_hdr = evpl_iovec_cursor_data(&reply_cursor);
        evpl_iovec_cursor_skip(&reply_cursor, sizeof(struct smb_direct_hdr));
        evpl_iovec_cursor_zero(&reply_cursor, 4); /* pad to 24 bytes */
    } else {
        netbios_hdr = evpl_iovec_cursor_data(&reply_cursor);
        evpl_iovec_cursor_skip(&reply_cursor, sizeof(struct netbios_header));
    }

    evpl_iovec_cursor_reset_consumed(&reply_cursor);

    for (i = 0; i < compound->num_requests; i++) {
        request = compound->requests[i];

        /* Skip requests that were handled asynchronously — their interim
         * response was already sent directly by the handler. */
        if (request->status == SMB2_STATUS_PENDING) {
            continue;
        }

        /* A null (anonymous) session is never signed even when the connection
         * negotiated signing-required: it has no verifiable key, so MS-SMB2
         * 3.3.5.5.3 has the server advertise SMB2_SESSION_FLAG_IS_NULL and the
         * client drops the signing requirement for it.  Signing its responses
         * with the zero-derived key would be rejected by a client that forced a
         * different key (smb2.session.anon-signing2). */
        if ((conn->flags & CHIMERA_SMB_CONN_FLAG_SIGNING_REQUIRED) &&
            request->session_handle &&
            !(request->session_handle->session->flags & CHIMERA_SMB_SESSION_NULL)) {
            request->flags |= CHIMERA_SMB_REQUEST_FLAG_SIGN;
        }

        /* Every SESSION_SETUP response that involves an AUTHORIZED session is
         * signed once a signing key exists, even when signing is only enabled
         * (not required):
         *   - the final response that establishes the session — SMB 3.x
         *     clients verify it to confirm the server holds the session key,
         *     and for 3.1.1 it binds the preauth-integrity hash;
         *   - every leg of a channel bind (MS-SMB2 3.3.5.5.3): the client
         *     signs the binding request with the existing session key and
         *     requires interim, error and final responses signed —
         *     session_handle->signing_key holds the session key on
         *     interim/error legs and the newly derived per-channel key on the
         *     final SUCCESS leg (an unsigned response is treated as
         *     STATUS_ACCESS_DENIED);
         *   - every leg of a re-authentication on a live session, which the
         *     client likewise verifies with the unchanged session key.
         * An initial authentication's interim legs are excluded because the
         * session is only authorized once its final leg succeeds. */
        if (request->smb2_hdr.command == SMB2_SESSION_SETUP &&
            request->session_handle &&
            (request->session_handle->session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) &&
            !(request->session_handle->session->flags & CHIMERA_SMB_SESSION_NULL)) {
            /* A null (anonymous) session has no verifiable key, so its
             * SESSION_SETUP response is left unsigned (MS-SMB2 3.3.5.5.3): the
             * client treats SMB2_SESSION_FLAG_IS_NULL as unauthenticated and
             * does not expect a signature.  Signing it with the zero-derived
             * key would make a client that forced a different key reject the
             * response (smb2.session.anon-signing2). */
            request->flags |= CHIMERA_SMB_REQUEST_FLAG_SIGN;
        }

        if (chimera_smb_reply_reserve(evpl, &reply_cursor, chimera_smb_reply_room(request)) != 0) {
            chimera_smb_reply_refuse(request);
            rc = chimera_smb_reply_reserve(evpl, &reply_cursor, chimera_smb_reply_room(request));
            chimera_smb_abort_if(rc != 0, "No buffer for an SMB2 error response");
        }

        if (prev_command) {
            *prev_command = evpl_iovec_cursor_consumed(&reply_cursor) - prev_hdr;
        }

        prev_hdr = evpl_iovec_cursor_consumed(&reply_cursor);

        reply_hdr = evpl_iovec_cursor_data(&reply_cursor);

        evpl_iovec_cursor_skip(&reply_cursor, sizeof(struct smb2_header));

        prev_command = &reply_hdr->next_command;

        reply_hdr->protocol_id[0] = 0xFE;
        reply_hdr->protocol_id[1] = 0x53;
        reply_hdr->protocol_id[2] = 0x4D;
        reply_hdr->protocol_id[3] = 0x42;
        reply_hdr->struct_size    = 64;
        reply_hdr->credit_charge  = request->smb2_hdr.credit_charge;
        reply_hdr->status         = request->status;
        reply_hdr->command        = request->smb2_hdr.command;
        /* Grant credits, capping the client's balance so a flood of
         * ever-larger CreditRequests cannot overflow its window.  An async
         * request's CreditCharge was already debited when its interim was sent
         * (async_id is set), so don't debit it again here. */
        reply_hdr->credit_request_response = chimera_smb_grant_credits(
            conn,
            request->async_id ? 0 :
            (request->smb2_hdr.credit_charge ? request->smb2_hdr.credit_charge : 1),
            request->smb2_hdr.credit_request_response);
        reply_hdr->flags        = request->smb2_hdr.flags | SMB2_FLAGS_SERVER_TO_REDIR;
        reply_hdr->next_command = 0;
        reply_hdr->message_id   = request->smb2_hdr.message_id;
        reply_hdr->session_id   = request->session_handle && request->session_handle->session ?
            request->session_handle->session->session_id : 0;

        if (request->async_id) {
            reply_hdr->flags         |= SMB2_FLAGS_ASYNC_COMMAND;
            reply_hdr->async.async_id = request->async_id;
        } else {
            reply_hdr->sync.process_id = request->smb2_hdr.sync.process_id;
            reply_hdr->sync.tree_id    = request->tree ? request->tree->tree_id : 0;
        }

        memset(reply_hdr->signature, 0, sizeof(reply_hdr->signature));

        if (chimera_smb_reply_is_error_body(request)) {
            if (request->status == SMB2_STATUS_BUFFER_TOO_SMALL &&
                request->smb2_hdr.command == SMB2_QUERY_INFO) {
                /* MS-SMB2 2.2.2 / 3.3.4.4: a QUERY_INFO that fails
                 * STATUS_BUFFER_TOO_SMALL returns an ERROR Response whose
                 * ByteCount is 4 and whose ErrorData is the minimum buffer
                 * length the client must supply (stashed in output_length). */
                evpl_iovec_cursor_append_uint16(&reply_cursor, SMB2_ERROR_REPLY_SIZE);
                evpl_iovec_cursor_append_uint16(&reply_cursor, 0); /* ErrorContextCount + Reserved */
                evpl_iovec_cursor_append_uint32(&reply_cursor, 4); /* ByteCount */
                evpl_iovec_cursor_append_uint32(&reply_cursor,
                                                request->query_info.output_length);
            } else if (request->status == SMB2_STATUS_STOPPED_ON_SYMLINK &&
                       request->smb2_hdr.command == SMB2_CREATE &&
                       request->create.r_symlink_error) {
                /* MS-SMB2 2.2.2.2.1: a CREATE that stopped on a symbolic link
                 * returns the SymbolicLinkErrorResponse body so the client can
                 * resolve the link target and reissue the open. */
                chimera_smb_create_emit_symlink_error(&reply_cursor, request);
            } else {
                evpl_iovec_cursor_append_uint16(&reply_cursor, SMB2_ERROR_REPLY_SIZE);
                evpl_iovec_cursor_append_uint16(&reply_cursor, 0);
                evpl_iovec_cursor_append_uint16(&reply_cursor, 0);
                evpl_iovec_cursor_append_uint16(&reply_cursor, 0);
                evpl_iovec_cursor_append_uint8(&reply_cursor, 0);
            }
        } else {
            switch (request->smb2_hdr.command) {
                case SMB2_NEGOTIATE:
                    chimera_smb_negotiate_reply(&reply_cursor, request);
                    break;
                case SMB2_SESSION_SETUP:
                    chimera_smb_session_setup_reply(&reply_cursor, request);
                    break;
                case SMB2_LOGOFF:
                    chimera_smb_logoff_reply(&reply_cursor, request);
                    break;
                case SMB2_TREE_CONNECT:
                    chimera_smb_tree_connect_reply(&reply_cursor, request);
                    break;
                case SMB2_TREE_DISCONNECT:
                    chimera_smb_tree_disconnect_reply(&reply_cursor, request);
                    break;
                case SMB2_CREATE:
                    chimera_smb_create_reply(&reply_cursor, request);
                    break;
                case SMB2_CLOSE:
                    chimera_smb_close_reply(&reply_cursor, request);
                    break;
                case SMB2_WRITE:
                    chimera_smb_write_reply(&reply_cursor, request);
                    break;
                case SMB2_READ:
                    chimera_smb_read_reply(&reply_cursor, request);
                    break;
                case SMB2_FLUSH:
                    chimera_smb_flush_reply(&reply_cursor, request);
                    break;
                case SMB2_IOCTL:
                    chimera_smb_ioctl_reply(&reply_cursor, request);
                    break;
                case SMB2_ECHO:
                    chimera_smb_echo_reply(&reply_cursor, request);
                    break;
                case SMB2_QUERY_INFO:
                    chimera_smb_query_info_reply(&reply_cursor, request);
                    break;
                case SMB2_QUERY_DIRECTORY:
                    chimera_smb_query_directory_reply(&reply_cursor, request);
                    break;
                case SMB2_SET_INFO:
                    chimera_smb_set_info_reply(&reply_cursor, request);
                    break;
                case SMB2_CHANGE_NOTIFY:
                    chimera_smb_change_notify_reply(&reply_cursor, request);
                    break;
                case SMB2_LOCK:
                    chimera_smb_lock_reply(&reply_cursor, request);
                    break;
                case SMB2_OPLOCK_BREAK:
                    chimera_smb_oplock_break_reply(&reply_cursor, request);
                    break;
                    /* SMB2_CANCEL never reaches this switch: chimera_smb_cancel
                     * always completes with STATUS_PENDING so the slot is
                     * skipped above. */
            } /* switch */
        }

        /* Length of this response with no trailing alignment padding, captured
         * before padding for the SMB 3.1.1 preauth-integrity fold below. */
        preauth_fold_len = evpl_iovec_cursor_consumed(&reply_cursor);

        /* Pad each response to an 8-byte boundary so the next compounded
         * response's header is aligned -- but not the final emitted response,
         * which ends at its natural length: a lone NEGOTIATE or SESSION_SETUP
         * is hashed (SMB 3.1.1 preauth integrity) as the client receives it.
         *
         * The over-limit FSCTL_SRV_COPYCHUNK error response is also emitted
         * unpadded: smbtorture's smb2_ioctl_is_failure() only parses the
         * SRV_COPYCHUNK_RESPONSE on a STATUS_INVALID_PARAMETER reply when the
         * dynamic data size is exactly sizeof(srv_copychunk_rsp) (12 bytes), so
         * trailing alignment padding would hide the limit body.  Such a reply is
         * never compounded after. */
        if (i != last_emitted &&
            !(request->smb2_hdr.command == SMB2_IOCTL &&
              request->ioctl.cc_limit_response)) {
            evpl_iovec_cursor_zero(&reply_cursor, (8 - (evpl_iovec_cursor_consumed(&reply_cursor) & 7)) & 7);
        }

    }

    /* Calculate actual number of iovecs after potential inject operations.
     * reply_cursor.niov tracks remaining slots, but after inject the cursor
     * advances and niov is incremented without accounting for the split.
     * The correct count is the cursor position (index) plus 1. */
    int reply_niov = (int) (reply_cursor.iov - reply_iov) + 1;

    rc = chimera_smb_sign_compound(thread->signing_ctx, compound, reply_iov, reply_niov,
                                   evpl_iovec_cursor_consumed(&reply_cursor) + reply_hdr_len
                                   );

    if (unlikely(rc != 0)) {
        chimera_smb_error("Failed to sign compound");
        evpl_iovecs_release(evpl, reply_iov, reply_niov);
        chimera_smb_compound_free(thread, compound);
        evpl_close(evpl, conn->bind);
        return 0;
    }

    reply_payload_length = evpl_iovec_cursor_consumed(&reply_cursor);

    /* If all requests were handled asynchronously, there is nothing to send */
    if (reply_payload_length == 0) {
        evpl_iovec_release(evpl, &reply_iov[0]);
        chimera_smb_compound_free(thread, compound);
        return 0;
    }

    /* SMB 3.1.1 preauth integrity: fold the NEGOTIATE / SESSION_SETUP response
     * into the running hash. The hash covers the canonical (unpadded) message,
     * so use preauth_fold_len rather than the padded payload length -- Windows
     * and WPTS hash the message without trailing alignment padding.  It covers
     * the whole message, so also the responses to any requests that came in the
     * same compound. */
    if (compound->num_requests > 0 &&
        (compound->requests[0]->smb2_hdr.command == SMB2_NEGOTIATE ||
         compound->requests[0]->smb2_hdr.command == SMB2_SESSION_SETUP) &&
        /* The SMB1 multi-protocol NEGOTIATE is answered with an SMB2 NEGOTIATE
         * response carrying the 0x02ff wildcard ("send a real SMB2 NEGOTIATE
         * next").  That is not a dialect selection and the client does NOT fold
         * it into Connection.PreauthIntegrityHashValue (MS-SMB2 3.3.5.3.1) — the
         * preauth hash starts from the subsequent real SMB2 NEGOTIATE.  Folding
         * it here would diverge from the client and corrupt the 3.1.1 signing
         * key (every signed request after SESSION_SETUP then fails). */
        !(compound->requests[0]->smb2_hdr.command == SMB2_NEGOTIATE &&
          compound->requests[0]->negotiate.r_dialect == 0x02ff)) {

        /* Track whether a multi-leg SESSION_SETUP exchange is in flight: the
         * next SESSION_SETUP that arrives with this clear starts a NEW
         * authentication exchange and restarts the preauth-integrity hash from
         * the post-NEGOTIATE baseline (see the request-fold path).  Only an
         * interim MORE_PROCESSING_REQUIRED leg leaves the exchange open. */
        if (compound->requests[0]->smb2_hdr.command == SMB2_SESSION_SETUP) {
            conn->session_setup_in_progress =
                (compound->requests[0]->status == SMB2_STATUS_MORE_PROCESSING_REQUIRED);
        }

        /* A SESSION_SETUP that completes with a hard error contributes nothing
         * to the preauth-integrity hash: the client folds a SESSION_SETUP
         * exchange only when the response is SUCCESS or MORE_PROCESSING_REQUIRED
         * (MS-SMB2 3.3.5.5.3), so roll the request fold back to the pre-request
         * snapshot and skip folding the error response.  Without this a failed
         * authentication leg (e.g. an invalid first channel-bind) would poison
         * the hash and the next leg's signing key would not match the client's.
         * NEGOTIATE always reaches here on success, so it is never rolled back. */
        if (compound->requests[0]->smb2_hdr.command == SMB2_SESSION_SETUP &&
            chimera_smb_is_error_status(compound->requests[0]->status)) {
            memcpy(conn->preauth_hash, conn->preauth_hash_presession,
                   sizeof(conn->preauth_hash));
        } else {
            chimera_smb_preauth_fold_reply(conn, reply_iov, reply_niov,
                                           reply_hdr_len, preauth_fold_len);

            /* Once the NEGOTIATE response is folded in, conn->preauth_hash holds
             * the post-NEGOTIATE baseline (MS-SMB2 Connection.PreauthIntegrity
             * HashValue).  Snapshot it so each subsequent session's preauth hash
             * can restart from here (see the request-fold path). */
            if (compound->requests[0]->smb2_hdr.command == SMB2_NEGOTIATE) {
                memcpy(conn->negotiate_preauth_hash, conn->preauth_hash,
                       sizeof(conn->negotiate_preauth_hash));
            }
        }
    }

    /* Will the encryption path below wrap this reply?  A reply destined for
     * encryption that is also compressible is compressed first and then
     * encrypted (MS-SMB2 §3.1.4.4 compress-then-encrypt) by the encryption path
     * itself; the plain-compression branch below only fires when not encrypting. */
    struct chimera_smb_session *enc_session  = chimera_smb_reply_encrypt_session(compound);
    int                         will_encrypt = enc_session != NULL;

    /* SMB3 transport compression applicability (MS-SMB2 §3.3.5.12).  When the
     * connection negotiated a full-message codec and a single READ asked for a
     * compressed response (SMB2_READFLAG_REQUEST_COMPRESSED), comp_buf_off marks
     * the data offset within the message; only that data buffer is compressed
     * (the SMB2 headers stay as the transform's uncompressed prefix), mirroring
     * Windows.  The codec is the client's most-preferred full byte codec from
     * the negotiated set (the list is in client order); Pattern_V1 / NONE are
     * chained sub-payload encodings, not standalone codecs, so they only flag
     * chaining support.  The actual compression happens either inline (plaintext
     * send) below or, for an encrypted reply, in the compress-then-encrypt path
     * further down. */
    int      comp_pattern = 0, comp_chained = 0, comp_buf_off = -1, k;
    uint16_t comp_alg = 0;

    for (k = 0; k < conn->negotiated.compression_alg_count; k++) {
        uint16_t a = conn->negotiated.compression_algs[k];

        if (a == SMB2_COMPRESSION_PATTERN_V1) {
            comp_pattern = 1;
        } else if (comp_alg == 0 &&
                   (a == SMB2_COMPRESSION_LZ77 || a == SMB2_COMPRESSION_LZNT1 ||
                    a == SMB2_COMPRESSION_LZ77_HUFFMAN)) {
            comp_alg = a;
        }
    }

    if (compound->num_requests == 1 &&
        compound->requests[0]->smb2_hdr.command == SMB2_READ &&
        (compound->requests[0]->read.flags & SMB2_READFLAG_REQUEST_COMPRESSED) &&
        compound->requests[0]->read.r_length > 0) {
        comp_buf_off = reply_payload_length - (int) compound->requests[0]->read.r_length;
    }

    /* Chained Pattern_V1 framing is used only when both sides agreed to chaining
     * and Pattern_V1 was negotiated. */
    comp_chained = comp_pattern &&
        (conn->negotiated.compression_flags & SMB2_COMPRESSION_FLAG_CHAINED);

    int comp_applicable = comp_alg != 0 && comp_buf_off > 0 &&
        !chimera_smb_conn_is_direct(conn);

    if (!will_encrypt && comp_applicable) {
        struct evpl_iovec comp_iov;
        int               comp_total;

        rc = chimera_smb_compress_message(thread->compress_ctx, evpl,
                                          comp_alg, comp_chained, comp_buf_off,
                                          reply_iov, reply_niov,
                                          reply_payload_length, reply_hdr_len,
                                          &comp_iov, &comp_total);

        if (rc == 0) {
            netbios_hdr       = evpl_iovec_data(&comp_iov);
            netbios_hdr->word = chimera_bswap32(comp_total);

            evpl_sendv(evpl, conn->bind, &comp_iov, 1, reply_hdr_len + comp_total,
                       EVPL_SEND_FLAG_TAKE_REF);

            evpl_iovecs_release(evpl, reply_iov, reply_niov);
            chimera_smb_compound_free(thread, compound);
            return 1;
        }
        /* rc != 0: compression did not shrink the reply — send plaintext. */
    }

    /* SMB3 transport encryption: wrap the signed reply in a TRANSFORM header
     * when chimera_smb_reply_encrypt_session says so (above). */
    if (enc_session) {
        struct evpl_iovec  enc_iov;
        struct evpl_iovec  comp_iov;
        struct evpl_iovec *enc_src_iov  = reply_iov;
        int                enc_src_niov = reply_niov;
        int                enc_src_len  = reply_payload_length;
        int                have_comp    = 0;
        uint64_t           nonce;
        int                enc_total;

        if (chimera_smb_conn_is_direct(conn)) {
            /* SMB-Direct encryption is not yet implemented. */
            chimera_smb_error("SMB3 encryption over RDMA is not supported");
            evpl_iovecs_release(evpl, reply_iov, reply_niov);
            evpl_close(evpl, conn->bind);
            chimera_smb_compound_free(thread, compound);
            return 0;
        }

        /* Compress-then-encrypt (MS-SMB2 §3.1.4.4): when a READ asked for
         * a compressed response on an encrypted session, compress the data
         * buffer into a COMPRESSION_TRANSFORM message and encrypt that.  A
         * payload that would not shrink leaves comp unused and the original
         * plaintext reply is encrypted as-is. */
        if (comp_applicable) {
            int comp_total;

            if (chimera_smb_compress_message(thread->compress_ctx, evpl,
                                             comp_alg, comp_chained,
                                             comp_buf_off, reply_iov, reply_niov,
                                             reply_payload_length, reply_hdr_len,
                                             &comp_iov, &comp_total) == 0) {
                enc_src_iov  = &comp_iov;
                enc_src_niov = 1;
                enc_src_len  = comp_total;
                have_comp    = 1;
            }
        }

        nonce = atomic_fetch_add(&enc_session->enc_nonce_counter, 1);

        rc = chimera_smb_encrypt_compound(thread->encrypt_ctx, evpl,
                                          enc_session->cipher_id,
                                          enc_session->enc_key,
                                          enc_session->enc_key_len,
                                          nonce, enc_session->session_id,
                                          enc_src_iov, enc_src_niov,
                                          enc_src_len, reply_hdr_len,
                                          &enc_iov);

        if (have_comp) {
            evpl_iovec_release(evpl, &comp_iov);
        }

        if (rc != 0) {
            evpl_iovecs_release(evpl, reply_iov, reply_niov);
            evpl_close(evpl, conn->bind);
            chimera_smb_compound_free(thread, compound);
            return 0;
        }

        enc_total = reply_hdr_len + (int) sizeof(struct smb2_transform_header) +
            enc_src_len;

        /* The encrypted message length excludes the NetBIOS framing. */
        netbios_hdr       = evpl_iovec_data(&enc_iov);
        netbios_hdr->word = chimera_bswap32(
            (int) sizeof(struct smb2_transform_header) + enc_src_len);

        evpl_sendv(evpl, conn->bind, &enc_iov, 1, enc_total, EVPL_SEND_FLAG_TAKE_REF);

        evpl_iovecs_release(evpl, reply_iov, reply_niov);
        chimera_smb_compound_free(thread, compound);
        return 1;
    }

    if (chimera_smb_conn_is_direct(conn)) {

        /* direct_hdr was set above under this same protocol check; assert the
         * invariant so it is not a bare conditional dereference. */
        chimera_smb_abort_if(direct_hdr == NULL, "RDMA reply without SMB-Direct header");

        chimera_smb_direct_send_reply(evpl, conn, reply_iov, reply_niov, reply_payload_length);

    } else {
        /* The same invariant for netbios_hdr. */
        chimera_smb_abort_if(netbios_hdr == NULL, "Stream reply without NetBIOS header");

        netbios_hdr->word = chimera_bswap32(reply_payload_length);

        evpl_sendv(evpl, conn->bind, reply_iov, reply_niov, reply_payload_length + reply_hdr_len,
                   EVPL_SEND_FLAG_TAKE_REF);
    }

    /* This compound's reply has now been queued on the connection.  Drop the
     * in-flight count and flush any dir-lease break notifications that were
     * queued while processing it: they go out AFTER the reply above (same bind,
     * so TCP delivers reply-then-break), which is the order the client needs to
     * defer its break ack correctly (MS-SMB2; smbtorture dirlease rename/unlink).
     * Cross-connection / reaper breaks (queued with no in-flight compound) were
     * sent via the doorbell instead and are unaffected. */
    evpl_mutex_lock(&thread->lease_break_lock);
    if (thread->active_compounds > 0) {
        thread->active_compounds--;
    }
    if (conn->in_compound > 0) {
        conn->in_compound--;
    }
    evpl_mutex_unlock(&thread->lease_break_lock);

    chimera_smb_lease_break_flush(thread);

    chimera_smb_compound_free(thread, compound);
    return 1;
} /* chimera_smb_compound_reply_send_iov */

/* Build and send `compound`'s reply, then free the compound.  Returns 1 if
 * the reply was queued on the connection, 0 if it was dropped. */
static inline int
chimera_smb_compound_reply_send(struct chimera_smb_compound *compound)
{
    struct chimera_server_smb_thread *thread = compound->thread;
    struct evpl_iovec                 few_iov[260];
    struct evpl_iovec                *reply_iov = few_iov;
    int                               max_niov, rc;

    /* The connection may have been torn down (and its pooled conn/bind
     * possibly recycled for a NEW connection) while this compound's VFS work
     * was still in flight.  Sending now would write a stale reply into
     * whatever connection currently owns the recycled bind, corrupting its
     * stream from the first message (seen as a fresh smbtorture connection
     * failing NEGOTIATE with NT_STATUS_INVALID_NETWORK_RESPONSE).  The client
     * this reply was for is gone; drop it and just release the compound.
     *
     * evpl_bind_is_closing() reports our OWN half-close (EVPL_BIND_FINISH)
     * alongside the peer-initiated EVPL_BIND_PENDING_CLOSED / _CLOSED.  The
     * unparseable-request path deliberately queues an error reply and only then
     * calls evpl_finish -- a flush-then-close -- so treating FINISH as "drop it"
     * would silently free exactly the reply that close was meant to deliver,
     * leaving the client a bare FIN.  conn->finishing marks that case; the
     * peer-initiated flags still drop. */
    if (unlikely(chimera_smb_compound_conn_gone(compound))) {
        chimera_smb_compound_free(thread, compound);
        return 0;
    }

    max_niov = chimera_smb_reply_iov_count(compound);

    if (max_niov > (int) (sizeof(few_iov) / sizeof(few_iov[0]))) {
        reply_iov = malloc(max_niov * sizeof(*reply_iov));
        chimera_smb_abort_if(!reply_iov, "Failed to allocate %d reply iovecs", max_niov);
    }

    rc = chimera_smb_compound_reply_send_iov(compound, reply_iov);

    if (reply_iov != few_iov) {
        free(reply_iov);
    }

    return rc;
} /* chimera_smb_compound_reply_send */

static inline void
chimera_smb_compound_reply(struct chimera_smb_compound *compound)
{
    struct evpl             *evpl   = compound->thread->evpl;
    struct chimera_smb_conn *conn   = compound->conn;
    int                      finish = compound->finish_after_reply;

    /* A compound with an element that failed to parse, on a server with
     * soft_fail_bad_req off: half-close once its reply is on the connection
     * (flush what is queued, then close), and not sooner, so the error reply
     * goes out even when a request ahead of the failed one went asynchronous.
     * The connection has served no new message since the parse failed
     * (conn->input_stopped).
     * conn->finishing tells the reply-drop guard that later replies on this
     * closing bind are ours to flush, not a peer teardown.  A reply that was
     * dropped leaves the connection alone: it may serve another client by
     * now. */
    if (chimera_smb_compound_reply_send(compound) && finish) {
        conn->finishing = 1;
        evpl_finish(evpl, conn->bind);
    }
} /* chimera_smb_compound_reply */

void
chimera_smb_complete_request(
    struct chimera_smb_request *request,
    unsigned int                status)
{
    struct chimera_smb_compound *compound = request->compound;

    /* If an async-interim is pending for this request, retire it.  An interim
     * STATUS_PENDING has already gone out (request->async_id is set), so the
     * reply builder below will tag the final response with
     * SMB2_FLAGS_ASYNC_COMMAND and the matching AsyncId. */
    if (unlikely(request->async.armed)) {
        chimera_smb_async_interim_cancel(request);
    }

    /* A CREATE that was registered as deferred-and-not-yet-hashed
     * (tree->pending_creates) is finished now however it got here, so drop the
     * registration: the entry lives in this request and must never outlive it.
     * Idempotent -- the create paths that resolve normally unregister at the
     * point the open becomes visible in open_files[] instead. */
    if (unlikely(request->smb2_hdr.command == SMB2_CREATE &&
                 request->create.pending_linked)) {
        chimera_smb_create_pending_unregister(request);
    }

    request->status = status;

    compound->complete_requests++;

    /* Update saved session/tree state regardless of success/failure so that
     * subsequent related operations in the compound — including aborted
     * ones taken via the abort path — can inherit the session_handle that
     * the original first request resolved. */
    if (request->session_handle && request->session_handle->session) {
        compound->saved_session_id     = request->session_handle->session->session_id;
        compound->saved_session_handle = request->session_handle;
    }

    if (request->tree) {
        compound->saved_tree_id = request->tree->tree_id;
        compound->saved_tree    = request->tree;
    }

    /* Always advance to the next compounded request -- even after a failure.
     * MS-SMB2 processes every request in the chain: a related request inherits
     * the prior (possibly now-invalid) FileId/Session/Tree and fails naturally
     * (e.g. STATUS_FILE_CLOSED), an unrelated request is independent.  Aborting
     * the remainder with STATUS_REQUEST_ABORTED is non-conformant (no client
     * expects it) and skipped earlier requests entirely.  Every command handler
     * already completes gracefully when its FileId does not resolve. */
    chimera_smb_compound_advance(compound);
} /* chimera_smb_complete_request */

/* Clear the parse-time buffers of a request and the flags that choose the
 * body of its reply: requests are pooled and the per-command fields are a
 * union, so until its parse sets them they hold what an earlier request left
 * there.  Called as soon as the header names the command, so a request that
 * is refused, or that takes the status of the one before it, gets a plain
 * error response. */
static inline void
chimera_smb_request_clear_input(struct chimera_smb_request *request)
{
    switch (request->smb2_hdr.command) {
        case SMB2_WRITE:
            request->write.niov = 0;
            break;
        case SMB2_IOCTL:
            request->ioctl.input_niov        = 0;
            request->ioctl.cc_limit_response = 0;
            break;
        case SMB2_CREATE:
            request->create.r_symlink_error = 0;
            break;
        case SMB2_SESSION_SETUP:
            request->session_setup.input_niov = 0;
            break;
        case SMB2_SET_INFO:
            request->set_info.ea_buf = NULL;
            break;
        default:
            break;
    } /* switch */
} /* chimera_smb_request_clear_input */

void
chimera_smb_request_release_input(struct chimera_smb_request *request)
{
    struct evpl *evpl = request->compound->thread->evpl;

    switch (request->smb2_hdr.command) {
        case SMB2_WRITE:
            evpl_iovecs_release(evpl, request->write.iov, request->write.niov);
            request->write.niov = 0;
            break;
        case SMB2_IOCTL:
            /* Only a TRANSCEIVE's parse takes its input; for any other
             * control code input_niov stays 0. */
            evpl_iovecs_release(evpl, request->ioctl.input_iov,
                                request->ioctl.input_niov);
            request->ioctl.input_niov = 0;
            break;
        case SMB2_SESSION_SETUP:
            evpl_iovecs_release(evpl, request->session_setup.input_iov,
                                request->session_setup.input_niov);
            request->session_setup.input_niov = 0;
            break;
        case SMB2_SET_INFO:
            free(request->set_info.ea_buf);
            request->set_info.ea_buf = NULL;
            break;
        default:
            break;
    } /* switch */
} /* chimera_smb_request_release_input */

void
chimera_smb_compound_release_payloads(
    struct chimera_smb_compound *compound,
    int                          first)
{
    int i;

    for (i = first; i < compound->num_requests; i++) {
        chimera_smb_request_release_input(compound->requests[i]);
    }
} /* chimera_smb_compound_release_payloads */

/* Drop a compound none of whose requests has run, releasing what their
 * parses took: for the parse-time exits that close the connection. */
static inline void
chimera_smb_compound_drop_unrun(
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_compound      *compound)
{
    chimera_smb_compound_release_payloads(compound, 0);
    chimera_smb_compound_free(thread, compound);
} /* chimera_smb_compound_drop_unrun */

static inline void
chimera_smb_compound_advance(struct chimera_smb_compound *compound)
{
    struct chimera_smb_request *request;

    chimera_smb_abort_if(compound->complete_requests > compound->num_requests,
                         "compound_advance: complete_requests = %u num_requests = %u", compound->complete_requests,
                         compound->num_requests);

    /* Close out the previous request's span; advance re-enters here once per
     * completed request (via chimera_smb_complete_request), so this ends each
     * request's span exactly once. */
    smb_trace_op_end(compound);

    if (compound->complete_requests >= compound->num_requests) {
        chimera_smb_compound_reply(compound);
        return;
    }

    request = compound->requests[compound->complete_requests];

    /* Open a span for this request (child of the aggregate span) and re-point
     * the VFS parent at it so the request's VFS work nests under it. */
    smb_trace_op_begin(compound, request);

    /* The connection went away while an earlier request of this compound
     * waited, on the identity resolver or on the VFS.  The session handle and
     * the tree this request resolved when the compound was parsed were given
     * back when the connection was freed, and may serve another client by
     * now, so the request is not run: it would work on them, and a
     * SESSION_SETUP or a LOGOFF would take down a session that is already
     * gone.  It is finished without them instead.  The status is never sent:
     * chimera_smb_compound_reply drops the reply of such a compound. */
    if (unlikely(compound->conn->generation != compound->conn_generation)) {
        chimera_smb_request_release_input(request);
        request->session_handle = NULL;
        request->tree           = NULL;
        chimera_smb_complete_request(request, SMB2_STATUS_CONNECTION_DISCONNECTED);
        return;
    }

    /* MS-SMB2 3.3.5.2.9, the first rule of verifying a request's session:
     * with AllowAnonymousAccess FALSE, a connection on which no non-anonymous
     * logon has succeeded is disconnected.  Checked here, as each request is
     * dispatched, so that a real logon earlier in the same compound counts.
     * No reply: the compound is dropped with the payloads of the requests it
     * has not run, and the connection closed. */
    if (unlikely(chimera_smb_conn_constrained_refused(
                     compound->thread->shared->config.allow_anonymous_access,
                     compound->conn->flags, request->smb2_hdr.command,
                     request->smb2_hdr.flags, request->smb2_hdr.session_id,
                     compound->received_encrypted))) {
        struct chimera_server_smb_thread *thread = compound->thread;
        struct chimera_smb_conn          *conn   = compound->conn;

        /* Named here so an operator can tell this close from a client close
         * or a network fault: the disconnect line that follows says neither
         * why nor which request. */
        chimera_smb_info("Closing SMB connection from %s: command %u on a "
                         "connection with no non-anonymous logon "
                         "(server.protocols.smb.allow_anonymous_access is off)",
                         conn->remote_addr, request->smb2_hdr.command);

        chimera_smb_compound_release_payloads(compound,
                                              compound->complete_requests);
        chimera_smb_compound_free(thread, compound);
        evpl_close(thread->evpl, conn->bind);
        return;
    }

    if (request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) {
        /* A related request inherits the session and tree from the preceding
         * request in the chain (MS-SMB2 3.3.5.2.7.2). */
        if (compound->saved_session_handle) {
            request->session_handle = compound->saved_session_handle;
        }
        if (compound->saved_tree) {
            request->tree = compound->saved_tree;
        }

        /* If the preceding request established no session -- because it failed,
         * or because the chain illegally opened with a related request -- the
         * inherited context is invalid.  Windows/Samba answer this with
         * STATUS_INVALID_PARAMETER (the chained-request session check in
         * source3/smbd/smb2_server.c), not NETWORK_NAME_DELETED. */
        if (unlikely(!request->session_handle)) {
            chimera_smb_request_release_input(request);
            chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
            return;
        }

        /* MS-SMB2 3.3.5.2.7.2: a related request inherits the FileId of the
         * preceding request (FileId 0xFFFF.../0xFFFF...).  When that preceding
         * request was a CREATE that failed, no Open was established, so the
         * inherited handle is unavailable.  In that case the server fails the
         * related request with the *preceding request's* error status rather
         * than the generic STATUS_FILE_CLOSED an unresolved handle would yield
         * (Windows/Samba: related4/related7 inherit ACCESS_DENIED, related8
         * inherits OBJECT_NAME_NOT_FOUND).  Detect "no Open established" via the
         * saved FileId still being UINT64_MAX: a successful CREATE anywhere in
         * the chain populates it, so a later failing op (e.g. a read-only
         * handle's WRITE in related6) leaves the handle resolvable and does NOT
         * poison the rest of the chain. */
        if (unlikely(compound->complete_requests > 0 &&
                     compound->saved_file_id.pid == UINT64_MAX)) {
            struct chimera_smb_request *prev =
                compound->requests[compound->complete_requests - 1];

            if (chimera_smb_is_error_status(prev->status)) {
                chimera_smb_request_release_input(request);
                chimera_smb_complete_request(request, prev->status);
                return;
            }
        }
    } else {
        /* An unrelated request breaks the related chain: clear the saved
         * context so a following related request cannot inherit stale session,
         * tree, or FileId state from before this request.  This mirrors Samba
         * resetting last_session_id and compat_chain_fsp on every non-chained
         * request; it is what makes an unrelated request that fails to resolve
         * its session leave a subsequent related request with no session. */
        compound->saved_session_handle = NULL;
        compound->saved_tree           = NULL;
        compound->saved_session_id     = UINT64_MAX;
        compound->saved_tree_id        = UINT64_MAX;
        compound->saved_file_id.pid    = UINT64_MAX;
        compound->saved_file_id.vid    = UINT64_MAX;
    }

    /* A request the parser could not set up (e.g. invalid session id) carries a
     * deferred status; complete it here, in order, rather than dispatching. */
    if (unlikely(request->flags & CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED)) {
        /* A WRITE the CreditCharge check failed after its parse moved the
         * data, or a parse that failed after taking its buffer. */
        chimera_smb_request_release_input(request);
        chimera_smb_complete_request(request, request->status);
        return;
    }

    /* The request resolved its session when the compound was parsed, and the
     * session has left the connection since: an earlier element of this
     * compound was its LOGOFF, or this compound waited, behind a parked
     * request or on the VFS, while a LOGOFF or a failed re-authentication
     * ended it.  The handle is marked closing until it goes back to the
     * thread's pool.  Another logon, on any connection of the thread, may
     * take it from there before this request's turn comes: the handle is then
     * that logon's, and carries its session id instead of the one this
     * request named.  Running the request would start work on a session
     * that is going away, or on someone else's -- work that can outlive it,
     * or that tears it down a second time.  It is answered as a request
     * naming a session the connection no longer has (MS-SMB2 3.3.5.2.9), and
     * like that one without the session: the handle is not kept, since the
     * reply may be built after the session is released, so the reply is not
     * signed and does not claim to be. */
    if (unlikely(request->session_handle &&
                 (request->session_handle->closing ||
                  request->session_handle->session_id !=
                  ((request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) ?
                   compound->saved_session_id : request->smb2_hdr.session_id)))) {
        chimera_smb_request_release_input(request);
        request->session_handle  = NULL;
        request->flags          &= ~CHIMERA_SMB_REQUEST_FLAG_SIGN;
        request->smb2_hdr.flags &= ~SMB2_FLAGS_SIGNED;
        chimera_smb_complete_request(request, SMB2_STATUS_USER_SESSION_DELETED);
        return;
    }

    /* Global encrypt-all (MS-SMB2 3.3.5.2.9): when the session negotiated
     * Session.EncryptData every post-session-setup request MUST arrive
     * encrypted, and signing does NOT substitute for encryption -- an
     * unencrypted (even if signed) request is rejected with STATUS_ACCESS_DENIED.
     * Checked in the request preamble, BEFORE tree resolution, so an unencrypted
     * operation whose tree-connect was itself refused is answered ACCESS_DENIED
     * rather than NETWORK_NAME_DELETED (MS-SMB2 sequences the encryption check
     * ahead of TreeId validation).  A bare unsigned + unencrypted request was
     * already torn down at parse as a protocol violation (it cannot be
     * signature-verified either), so this is the signed-but-unencrypted path;
     * NEGOTIATE / SESSION_SETUP precede the encrypt-all decision and ECHO is
     * exempt, matching the parse-time check.  (SMB2Model Encryption
     * ConnectToUnEncryptedShare / UnEncryptedRequest cases.) */
    if (unlikely(request->session_handle && request->session_handle->session &&
                 (request->session_handle->session->flags &
                  CHIMERA_SMB_SESSION_ENCRYPT_DATA) &&
                 !compound->received_encrypted &&
                 request->smb2_hdr.command != SMB2_NEGOTIATE &&
                 request->smb2_hdr.command != SMB2_SESSION_SETUP &&
                 request->smb2_hdr.command != SMB2_ECHO)) {
        chimera_smb_request_release_input(request);
        chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
        return;
    }

    /* Reject commands that require a valid tree connection */
    if (unlikely(!request->tree &&
                 request->smb2_hdr.command != SMB2_NEGOTIATE &&
                 request->smb2_hdr.command != SMB2_SESSION_SETUP &&
                 request->smb2_hdr.command != SMB2_LOGOFF &&
                 request->smb2_hdr.command != SMB2_TREE_CONNECT &&
                 request->smb2_hdr.command != SMB2_TREE_DISCONNECT &&
                 /* SMB2_CANCEL of an async request carries an AsyncId in the
                  * header where a sync request carries the TreeId, so it never
                  * resolves a tree.  It targets a parked request on the
                  * connection (looked up by async_id), not a share, and emits
                  * no reply — let it through with a NULL tree rather than
                  * bouncing it with NETWORK_NAME_DELETED. */
                 request->smb2_hdr.command != SMB2_CANCEL &&
                 request->smb2_hdr.command != SMB2_ECHO)) {
        /* The handler that would release what the parse took (a WRITE's
         * data, a TRANSCEIVE's input, an EA buffer) is skipped. */
        chimera_smb_request_release_input(request);
        chimera_smb_complete_request(request, SMB2_STATUS_NETWORK_NAME_DELETED);
        return;
    }

    /* Per-share transport encryption (MS-SMB2 3.3.5.2.11): a share that requires
     * encryption (SMB2_SHAREFLAG_ENCRYPT_DATA) rejects any request that did not
     * arrive encrypted with STATUS_ACCESS_DENIED.  The TREE_CONNECT that
     * discovers the requirement has no resolved tree yet (request->tree is NULL)
     * and is exempt, so the client learns the share is encrypted from the reply
     * and retries its file operations encrypted; every later op on the tree
     * (CREATE, TREE_DISCONNECT, ...) must be encrypted.  A session marked
     * globally encrypt-all (Session.EncryptData) is handled earlier -- an
     * unsigned, unencrypted request on it is a protocol violation that already
     * tore the connection down -- so this is the per-share-only path where the
     * session is otherwise cleartext. */
    if (unlikely(request->tree && request->tree->share &&
                 request->tree->share->encrypt_data &&
                 !compound->received_encrypted)) {
        chimera_smb_request_release_input(request);
        chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
        return;
    }

    /* A session that re-authenticated anonymously keeps the trees it
     * connected as a real user.  On a share that refuses anonymous logons
     * (anonymous_access off), TREE_CONNECT would not have admitted it, so it
     * may not open anything there: its CREATE is refused until it
     * re-authenticates as a real user again.  SMB grants access at open, so
     * only CREATE is refused: requests on the handles it already holds are
     * not by this check, as smbtorture smb2.session.reauth2-4 expect.
     * After the pointer guards, the flag test comes first, so a session that
     * is not a null session pays only that. */
    if (unlikely(request->tree &&
                 request->session_handle && request->session_handle->session &&
                 (request->session_handle->session->flags &
                  CHIMERA_SMB_SESSION_NULL) &&
                 chimera_smb_share_refuses_session(
                     request->session_handle->session->flags,
                     request->tree->share) &&
                 request->smb2_hdr.command == SMB2_CREATE)) {
        chimera_smb_request_release_input(request);
        chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
        return;
    }

    switch (request->smb2_hdr.command) {
        case SMB2_NEGOTIATE:
            chimera_smb_negotiate(request);
            break;
        case SMB2_SESSION_SETUP:
            chimera_smb_session_setup(request);
            break;
        case SMB2_LOGOFF:
            chimera_smb_logoff(request);
            break;
        case SMB2_TREE_CONNECT:
            chimera_smb_tree_connect(request);
            break;
        case SMB2_TREE_DISCONNECT:
            chimera_smb_tree_disconnect(request);
            break;
        case SMB2_CREATE:
            chimera_smb_create(request);
            break;
        case SMB2_CLOSE:
            chimera_smb_close(request);
            break;
        case SMB2_WRITE:
            chimera_smb_write(request);
            break;
        case SMB2_READ:
            chimera_smb_read(request);
            break;
        case SMB2_FLUSH:
            chimera_smb_flush(request);
            break;
        case SMB2_IOCTL:
            chimera_smb_ioctl(request);
            break;
        case SMB2_ECHO:
            chimera_smb_echo(request);
            break;
        case SMB2_QUERY_INFO:
            chimera_smb_query_info(request);
            break;
        case SMB2_QUERY_DIRECTORY:
            chimera_smb_query_directory(request);
            break;
        case SMB2_SET_INFO:
            chimera_smb_set_info(request);
            break;
        case SMB2_CHANGE_NOTIFY:
            chimera_smb_change_notify(request);
            break;
        case SMB2_CANCEL:
            chimera_smb_cancel(request);
            break;
        case SMB2_LOCK:
            chimera_smb_lock(request);
            break;
        case SMB2_OPLOCK_BREAK:
            chimera_smb_oplock_break(request);
            break;
        default:
            /* Opcode outside the valid SMB2 range (0x00..0x12); Windows/Samba
             * fail an unknown command with STATUS_INVALID_PARAMETER. */
            chimera_smb_complete_request(request, SMB2_STATUS_INVALID_PARAMETER);
            break;
    } /* switch */

} /* chimera_smb_compound_advance */

static void
chimera_smb_direct_negotiate(
    struct chimera_smb_conn *conn,
    struct evpl_iovec       *iov,
    int                      niov,
    int                      length)
{
    struct evpl                         *evpl = conn->thread->evpl;
    struct smb_direct_negotiate_request *request;
    struct smb_direct_negotiate_reply   *reply;
    struct evpl_iovec                    reply_iov;
    uint32_t                             max_send;

    if (length != 20 || niov != 1) {
        chimera_smb_error("Received SMB2 message with invalid length or niov");
        evpl_close(evpl, conn->bind);
        return;
    }

    request = (struct smb_direct_negotiate_request *) evpl_iovec_data(&iov[0]);

    if (request->min_version > 0x100 || request->max_version < 0x100) {
        chimera_smb_error("Received SMB2 message with invalid min or max version");
        evpl_close(evpl, conn->bind);
        return;
    }

    if (request->max_receive_size < SMB_DIRECT_MIN_RECEIVE_SIZE) {
        chimera_smb_error("Received SMB Direct negotiate with MaxReceiveSize %u below the minimum %d",
                          request->max_receive_size, SMB_DIRECT_MIN_RECEIVE_SIZE);
        evpl_close(evpl, conn->bind);
        return;
    }

    evpl_iovec_alloc(evpl, sizeof(*reply), 8, 1, 0, &reply_iov);

    reply = (struct smb_direct_negotiate_reply *) evpl_iovec_data(&reply_iov);

    /* This side's MaxSendSize: the smaller of its own and the peer's
     * MaxReceiveSize (MS-SMBD 3.1.5.6).  The response advertises it as
     * PreferredSendSize (3.1.5.3), and the peer takes that as the most it will
     * be sent and sizes its receive buffers to it (3.1.5.7), so every message
     * this server sends has to fit it.  Windows drops the connection on a
     * message larger than its posted receive buffer. */
    max_send = request->max_receive_size < SMB_DIRECT_MAX_SEND_SIZE ?
        request->max_receive_size : SMB_DIRECT_MAX_SEND_SIZE;

    conn->rdma_max_send = max_send - SMB_DIRECT_DATA_OFFSET;

    /* The peer starts with the credits it asked for, up to what one
     * connection may hold, and that is its target until a data-transfer
     * message asks for another (MS-SMBD 3.1.5.8). */
    conn->rdma_recv_credit_target = request->credits_requested < SMB_DIRECT_RECV_CREDIT_MAX ?
        request->credits_requested : SMB_DIRECT_RECV_CREDIT_MAX;
    conn->rdma_recv_credits = conn->rdma_recv_credit_target;

    reply->min_version         = 0x100;
    reply->max_version         = 0x100;
    reply->negotiated_version  = 0x100;
    reply->reserved            = 0;
    reply->credits_requested   = request->credits_requested;
    reply->credits_granted     = conn->rdma_recv_credits;
    reply->status              = SMB2_STATUS_SUCCESS;
    reply->max_readwrite_size  = 8 * 1024 * 1024;
    reply->preferred_send_size = max_send;
    reply->max_receive_size    = SMB_DIRECT_MAX_SEND_SIZE;
    reply->max_fragmented_size = SMB_DIRECT_MAX_FRAGMENTED_SIZE;

    evpl_iovec_set_length(&reply_iov, sizeof(*reply));

    evpl_sendv(evpl, conn->bind, &reply_iov, 1, sizeof(*reply), EVPL_SEND_FLAG_TAKE_REF);

    conn->flags |= CHIMERA_SMB_CONN_FLAG_SMB_DIRECT_NEGOTIATED;
} /* chimera_smb_direct_negotiate */


enum chimera_smb_tcon_protection {
    CHIMERA_SMB_TCON_PASS,          /* left to the checks that follow */
    CHIMERA_SMB_TCON_DISCONNECT,
    CHIMERA_SMB_TCON_DENY,
};

/* The session a related request appended to `compound` next will run on: the
 * session of the nearest request before it that is not itself related, which
 * every related request behind that one inherits (MS-SMB2 3.3.5.2.7.2).  NULL
 * when the compound holds no such request yet, or when that request's session
 * did not resolve. */
static inline struct chimera_smb_session_handle *
chimera_smb_compound_related_session(const struct chimera_smb_compound *compound)
{
    int i;

    for (i = compound->num_requests - 1; i >= 0; i--) {
        if (!(compound->requests[i]->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS)) {
            return compound->requests[i]->session_handle;
        }
    }

    return NULL;
} /* chimera_smb_compound_related_session */

/* What MS-SMB2 3.3.5.7's disconnect rule does with an unsigned, unencrypted
 * TREE_CONNECT on a 3.1.1 connection.  The rule covers an established session
 * that is not a null session.
 *
 * A compound related operation inherits its session from the request before
 * it (MS-SMB2 3.3.5.2.7.2), which the parse has not resolved for it: it is the
 * session of the last unrelated request already in the compound, as that
 * session stands before any of the compound has run.  A SESSION_SETUP between
 * that request and the TREE_CONNECT, or as that request, can change the
 * session by the time the TREE_CONNECT runs (it may complete the
 * authentication), so such a TREE_CONNECT is disconnected.  Clients do not
 * compound a TREE_CONNECT after a SESSION_SETUP.
 *
 * A session still in SESSION_SETUP, or one a reconnect closed out, is answered
 * by the session checks of MS-SMB2 3.3.5.2.9 instead.
 *
 * MS-SMB2 3.3.5.2.4 and 3.3.5.2.9 come before 3.3.5.7, and fail the request
 * with STATUS_ACCESS_DENIED on a connection that requires signing or a session
 * that requires encryption.  For an unrelated request the ACCESS_DENIED branch
 * after this one gives that answer.  That branch skips related requests, so
 * for a related TREE_CONNECT this returns DENY and the caller gives it. */
static inline enum chimera_smb_tcon_protection
chimera_smb_tree_connect_protection(
    struct chimera_smb_conn     *conn,
    struct chimera_smb_compound *compound,
    struct chimera_smb_request  *request)
{
    struct chimera_smb_session_handle *session_handle = request->session_handle;
    struct chimera_smb_request        *prior;
    int related;
    uint32_t flags;
    int i;

    related = !!(request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS);

    if (related) {
        session_handle = NULL;
        for (i = compound->num_requests - 1; i >= 0; i--) {
            prior = compound->requests[i];
            if (prior->smb2_hdr.command == SMB2_SESSION_SETUP) {
                return CHIMERA_SMB_TCON_DISCONNECT;
            }
            if (!(prior->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS)) {
                session_handle = prior->session_handle;
                break;
            }
        }
    }

    if (!session_handle || !session_handle->session) {
        return CHIMERA_SMB_TCON_PASS;
    }

    flags = session_handle->session->flags;

    if (!(flags & CHIMERA_SMB_SESSION_AUTHORIZED) ||
        (flags & (CHIMERA_SMB_SESSION_DELETED | CHIMERA_SMB_SESSION_NULL))) {
        return CHIMERA_SMB_TCON_PASS;
    }

    if ((conn->flags & CHIMERA_SMB_CONN_FLAG_SIGNING_REQUIRED) ||
        (flags & CHIMERA_SMB_SESSION_ENCRYPT_DATA)) {
        return related ? CHIMERA_SMB_TCON_DENY : CHIMERA_SMB_TCON_PASS;
    }

    return CHIMERA_SMB_TCON_DISCONNECT;
} /* chimera_smb_tree_connect_protection */

static void
chimera_smb_server_handle_smb2(
    struct evpl                      *evpl,
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_conn          *conn,
    struct evpl_iovec_cursor         *request_cursor,
    int                               length,
    int                               received_encrypted)
{
    struct chimera_smb_compound       *compound;
    struct chimera_smb_request        *request;
    struct chimera_smb_session_handle *session_handle, *run_session;
    struct chimera_smb_session        *session;
    struct evpl_iovec_cursor           signature_cursor;
    /* Snapshot of the cursor at the SMB2 message start, for the 3.1.1
     * preauth-integrity hash (covers the whole received message). */
    struct evpl_iovec_cursor           preauth_cursor = *request_cursor;
    enum chimera_smb_tcon_protection   tcon_protection;
    int                                more_requests, rc, left = length, payload_length;
    int                                parse_failed = 0;

    /* A request on this connection failed to parse with soft_fail_bad_req
     * off: it is closing once that compound's reply is out, so nothing it
     * sends now is served.  Below the transport, so SMB Direct still reads
     * the credits that let the reply go out. */
    if (unlikely(conn->input_stopped)) {
        return;
    }

    compound = chimera_smb_compound_alloc(thread);

    compound->thread          = thread;
    compound->conn            = conn;
    compound->conn_generation = conn->generation;

    compound->saved_session_id     = UINT64_MAX;
    compound->saved_tree_id        = UINT64_MAX;
    compound->saved_file_id.pid    = UINT64_MAX;
    compound->saved_file_id.vid    = UINT64_MAX;
    compound->saved_session_handle = NULL;
    compound->saved_tree           = NULL;

    compound->num_requests       = 0;
    compound->complete_requests  = 0;
    compound->received_encrypted = received_encrypted;

    left = length;

    while (left) {

        /* A well-formed SMB2 message always begins with a 64-byte header
        * followed by at least the 2-byte StructureSize.  A frame too short
        * to contain that is malformed -- e.g. the 5-byte Samba "exit"+code
        * "suicide" packet that several torture tests (oplock.levelII502,
        * etc.) send to make a forked smbd drop the connection.  chimera is
        * threaded, so blindly copying the header out of a short buffer trips
        * evpl_iovec_cursor_copy's abort() and takes down the whole server.
        * Recycle the compound and close just this connection instead. */
        if (unlikely(left < (int) (sizeof(request->smb2_hdr) +
                                   sizeof(request->request_struct_size)))) {
            chimera_smb_error(
                "Received SMB2 frame too short for a header (%d bytes); "
                "closing connection", left);
            chimera_smb_compound_drop_unrun(thread, compound);
            evpl_close(evpl, conn->bind);
            return;
        }

        /* The compound request array is fixed-size; a chain that would overflow
         * it is hostile.  Every loop iteration appends exactly one request, so
         * checking here guards all of the requests[num_requests++] sites below. */
        if (unlikely(compound->num_requests >= CHIMERA_SMB_COMPOUND_MAX_REQUESTS)) {
            chimera_smb_error(
                "SMB2 compound exceeds %d chained requests; closing connection",
                CHIMERA_SMB_COMPOUND_MAX_REQUESTS);
            chimera_smb_compound_drop_unrun(thread, compound);
            evpl_close(evpl, conn->bind);
            return;
        }

        evpl_iovec_cursor_reset_consumed(request_cursor);

        /* Fence the cursor's checked readers to this element's bytes.  `left`
         * still counts from this element's header start (the -= below has not
         * run yet), so this caps reads at the end of the received compound; once
         * NextCommand is validated we tighten it to this element's own window. */
        evpl_iovec_cursor_set_limit(request_cursor, left);

        request = chimera_smb_request_alloc(thread);

        request->compound = compound;

        evpl_iovec_cursor_copy(request_cursor, &request->smb2_hdr, sizeof(request->smb2_hdr));
        chimera_smb_request_clear_input(request);

        left -= sizeof(request->smb2_hdr);

        /* Capture the per-request ChannelSequence (low 16 bits of the field the
         * header struct calls "status" on a request) and the replay flag for
         * MS-SMB2 §3.3.5.2.10 stale-write detection and create-context replay. */
        request->channel_sequence = (uint16_t) (request->smb2_hdr.status & 0xFFFF);
        request->is_replay        = (request->smb2_hdr.flags & SMB2_FLAGS_REPLAY_OPERATION) ? 1 : 0;
        request->bind_sig_failed  = 0;

        signature_cursor = *request_cursor;

        /* We only need to validate that we are using SMB2 at this point */
        if (unlikely(memcmp(request->smb2_hdr.protocol_id, SMB2_PROTOCOL_ID, 4) != 0)) {
            chimera_smb_error("Received SMB2 message with invalid protocol header");
            chimera_smb_request_free(thread, request);
            chimera_smb_compound_drop_unrun(thread, compound);
            evpl_close(evpl, conn->bind);
            return;
        }

        if (unlikely(request->smb2_hdr.struct_size != 64)) {
            chimera_smb_error("Received SMB2 message with invalid struct size");
            chimera_smb_request_free(thread, request);
            chimera_smb_compound_drop_unrun(thread, compound);
            evpl_close(evpl, conn->bind);
            return;
        }

        evpl_iovec_cursor_copy(request_cursor,
                               &request->request_struct_size,
                               sizeof(request->request_struct_size));

        /* Validate the request's MessageId / CreditCharge against
         * Connection.CommandSequenceWindow (MS-SMB2 3.3.5.2.3).  Every command
         * consumes max(CreditCharge, 1) MessageIds from the window; if the range
         * is not currently granted-and-unconsumed -- a MessageId the client has
         * already used, or one beyond the credits the server has granted (the
         * model's UsedMid / UnavailableMid cases, and a multi-credit
         * CreditCharge that exceeds the window's remaining width) -- the server
         * SHOULD terminate the connection rather than process it.  SMB2_CANCEL is
         * exempt: it reuses the MessageId of an in-flight request and does not
         * consume a new sequence number (MS-SMB2 3.3.5.16). */
        if (likely(request->smb2_hdr.command != SMB2_CANCEL)) {
            /* The window consumes CreditCharge MessageIds only when
             * Connection.SupportsMultiCredit is TRUE (dialect 2.1 / 3.x).  On
             * SMB 2.0.2 the CreditCharge field is reserved and each request
             * consumes exactly one sequence number regardless of its value
             * (MS-SMB2 3.1.5.2 / 3.3.5.2.3); treating it otherwise would
             * spuriously reject a valid 2.0.2 request whose header happens to
             * carry a non-zero CreditCharge. */
            uint32_t charge =
                (conn->dialect >= SMB2_DIALECT_2_1 &&
                 request->smb2_hdr.credit_charge) ?
                request->smb2_hdr.credit_charge : 1;

            if (unlikely(chimera_smb_seq_window_consume(conn,
                                                        request->smb2_hdr.message_id,
                                                        charge) != 0)) {
                chimera_smb_error(
                    "SMB2 request MessageId %lu (CreditCharge %u) outside the "
                    "command sequence window [%lu, %lu); closing connection",
                    request->smb2_hdr.message_id, charge,
                    conn->seq_low, conn->seq_high);
                chimera_smb_request_free(thread, request);
                chimera_smb_compound_drop_unrun(thread, compound);
                evpl_close(evpl, conn->bind);
                return;
            }
        }

        /* Validate the compound chain link before anything trusts it -- the
         * per-element cursor window, the signing payload length, and the skip to
         * the next element all derive from NextCommand.  When present it must be
         * 8-byte aligned (MS-SMB2 2.2.1.2), point past this header, and stay
         * within the bytes actually received (`left` + the header we consumed).
         * A bogus value is rejected cleanly and terminates the chain rather than
         * driving an out-of-bounds skip. */
        if (request->smb2_hdr.next_command != 0) {
            uint32_t nc = request->smb2_hdr.next_command;

            if (unlikely(nc < sizeof(request->smb2_hdr) ||
                         (nc & 7) != 0 ||
                         nc > (uint32_t) left + sizeof(request->smb2_hdr))) {
                chimera_smb_error("Received SMB2 compound with invalid NextCommand %u", nc);
                request->smb2_hdr.next_command               = 0;
                request->status                              = SMB2_STATUS_INVALID_PARAMETER;
                request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
                compound->requests[compound->num_requests++] = request;
                goto next_compound_request;
            }

            /* Tighten the window to exactly this element: limit becomes the
             * absolute NextCommand offset (set_limit is relative to the current
             * consumed position). */
            evpl_iovec_cursor_set_limit(request_cursor,
                                        nc - evpl_iovec_cursor_consumed(request_cursor));
        }

        /* Compound related requests inherit session/tree from previous request */
        if (request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) {
            request->session_handle = NULL;
        } else if (request->smb2_hdr.session_id) {

            if (conn->last_session_handle &&
                conn->last_session_handle->session->session_id == request->smb2_hdr.session_id) {
                request->session_handle = conn->last_session_handle;
            } else {
                HASH_FIND(hh, conn->session_handles, &request->smb2_hdr.session_id, sizeof(uint64_t), session_handle);

                if (session_handle) {
                    request->session_handle = session_handle;
                } else {

                    /* Only a SESSION_SETUP (a channel bind, or a re-auth /
                     * reconnect probe the handler answers per MS-SMB2) may
                     * adopt a session from the GLOBAL table onto this
                     * connection: the attached handle carries the session's
                     * signing key so the exchange's responses can be signed
                     * (Samba bug 14512).  Any other command referencing a
                     * session with no channel on this connection is answered
                     * USER_SESSION_DELETED without taking a session reference
                     * — a parasitic reference here would keep a dying
                     * session's opens alive after its real channels are gone
                     * (smb2.session.bind2). */
                    session = request->smb2_hdr.command == SMB2_SESSION_SETUP ?
                        chimera_smb_session_lookup(thread->shared, request->smb2_hdr.session_id) :
                        NULL;

                    if (session) {
                        session_handle = chimera_smb_session_handle_alloc(thread);

                        session_handle->session_id = session->session_id;
                        session_handle->session    = session;

                        HASH_ADD(hh, conn->session_handles, session_id, sizeof(uint64_t), session_handle);

                        conn->last_session_handle = session_handle;

                        request->session_handle = session_handle;

                        memcpy(request->session_handle->signing_key,
                               request->session_handle->session->signing_key,
                               sizeof(request->session_handle->signing_key));

                    } else {
                        /* The header names a session id that no longer maps to
                         * a live session (e.g. one that has been logged off, or
                         * a bogus id).  Per MS-SMB2 3.3.5.2.9 this is answered
                         * with STATUS_USER_SESSION_DELETED rather than tearing
                         * down the transport.  Defer the failure: mark the
                         * request and let the dispatcher complete it in order.
                         * Completing it here would advance complete_requests out
                         * of order (this request is not at the head of the
                         * chain), leaving an earlier compounded request never
                         * dispatched yet still replied to -- e.g. a CREATE whose
                         * response is then built over uninitialized attributes. */
                        chimera_smb_error("Received SMB2 message with invalid session id %lx", request->smb2_hdr.
                                          session_id);
                        request->session_handle                      = NULL;
                        request->status                              = SMB2_STATUS_USER_SESSION_DELETED;
                        request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
                        compound->requests[compound->num_requests++] = request;
                        goto next_compound_request;
                    }
                }
            }
        } else {
            request->session_handle = NULL;
        }

        /* A session closed by a PreviousSessionId reconnect lingers, still
         * referenced by its original connection, until that connection drops.
         * Requests that resolve to it are answered USER_SESSION_DELETED
         * (MS-SMB2 3.3.5.2.9).  Defer the failure exactly like the invalid-id
         * case above: completing it inline would advance complete_requests out
         * of order within a compound. */
        if (unlikely(request->session_handle &&
                     (request->session_handle->session->flags &
                      CHIMERA_SMB_SESSION_DELETED))) {
            request->session_handle                      = NULL;
            request->status                              = SMB2_STATUS_USER_SESSION_DELETED;
            request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
            compound->requests[compound->num_requests++] = request;
            goto next_compound_request;
        }

        /* A request received inside a TRANSFORM is authenticated by the AEAD
         * tag, NOT by a signature: encryption and signing are mutually exclusive
         * per message (MS-SMB2 3.1.4.3).  Its inner header may nonetheless carry
         * SMB2_FLAGS_SIGNED (some clients set it before encrypting), but the
         * message is not signed.  Clear the bit on the request now, because the
         * reply header inherits the request's flags (see reply_hdr->flags below)
         * and the reply will itself be encrypted, not signed -- leaving the bit
         * set would make the encrypted reply falsely advertise SMB2_FLAGS_SIGNED
         * with no valid signature.  A conformant peer skips verifying a decrypted
         * message's signature (3.3.5.2.9, which this server also does on receive
         * just below), but a stricter one verifies whenever the flag is set and
         * then rejects the reply (pike's SMB 3.1.1 encryption cases). */
        if (received_encrypted) {
            request->smb2_hdr.flags &= ~SMB2_FLAGS_SIGNED;
        }

        /* A session that exists globally but has no channel on THIS connection
         * (the handle was attached by the global-session lookup above, e.g.
         * for a channel bind in progress or one that failed) may only be
         * referenced by SESSION_SETUP.  Any other command through such a
         * handle is answered STATUS_USER_SESSION_DELETED without touching the
         * session (MS-SMB2 3.3.5.2.9; Samba bug 14512 / smbtorture
         * smb2.session.bind_invalid_auth's "unlink on invalid channel"). */
        if (unlikely(request->session_handle &&
                     !request->session_handle->is_channel &&
                     request->smb2_hdr.command != SMB2_SESSION_SETUP)) {
            request->session_handle                      = NULL;
            request->status                              = SMB2_STATUS_USER_SESSION_DELETED;
            request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
            compound->requests[compound->num_requests++] = request;
            goto next_compound_request;
        }

        /* SESSION_SETUP requests are never signature-verified at dispatch: the
         * final NTLM message is signed with a session key the server only
         * derives while *processing* this very request, so the key isn't
         * available here yet.  The NTLM exchange authenticates the request, and
         * the success reply is signed (proving the server's key).
         *
         * Messages received inside a TRANSFORM (received_encrypted) are also not
         * signature-verified: the AEAD tag already authenticated the whole
         * message, and per MS-SMB2 §3.3.5.2.9 the server skips signing
         * verification for a successfully decrypted request.  Such inner SMB2
         * headers commonly carry SMB2_FLAGS_SIGNED with a zeroed Signature
         * field, which would otherwise fail verification. */
        /* MS-SMB2 §3.3.5.5 step 4 / §3.3.5.2.4: a channel-binding SESSION_SETUP
         * carries a signature over the EXISTING Session.SigningKey -- the proof
         * that the binding connection belongs to the already-authenticated
         * principal (without it a client that learns a victim's SessionId could
         * hijack the session).  The generic block below skips ALL SESSION_SETUP
         * signature verification (correct only for an initial/re-auth leg, whose
         * key is derived while processing it), so a bind is verified here, where
         * the on-wire bytes are still available.  But we only STASH the result --
         * the rejection is applied in the handler AFTER its dialect/cipher/
         * algorithm compatibility checks, whose INVALID_PARAMETER/NOT_SUPPORTED
         * statuses MUST take precedence over ACCESS_DENIED (MS-SMB2 3.3.5.5;
         * smb2model SessionMgmtBindSession).  The dispatcher already adopted the
         * target session onto this connection and copied its signing key into
         * request->session_handle->signing_key, so the key is in hand. */
        if (request->smb2_hdr.command == SMB2_SESSION_SETUP &&
            conn->dialect >= SMB2_DIALECT_3_0 &&
            (request->smb2_hdr.flags & SMB2_FLAGS_SIGNED) &&
            !received_encrypted &&
            request->session_handle &&
            (request->session_handle->session->flags & CHIMERA_SMB_SESSION_AUTHORIZED)) {
            struct evpl_iovec_cursor peek = signature_cursor;
            uint8_t                  ss_byte = 0, ss_flags = 0;

            /* SESSION_SETUP body (MS-SMB2 2.2.5): StructureSize(2), Flags(1).
             * signature_cursor sits at the body start; peek Flags off a copy. */
            evpl_iovec_cursor_try_get_uint8(&peek, &ss_byte);  /* StructureSize lo */
            evpl_iovec_cursor_try_get_uint8(&peek, &ss_byte);  /* StructureSize hi */
            evpl_iovec_cursor_try_get_uint8(&peek, &ss_flags); /* Flags */

            if (ss_flags & SMB2_SESSION_FLAG_BINDING) {
                if (request->smb2_hdr.next_command) {
                    payload_length = request->smb2_hdr.next_command - sizeof(request->smb2_hdr);
                } else {
                    payload_length = left;
                }

                request->bind_sig_failed =
                    chimera_smb_verify_signature(thread->signing_ctx, request,
                                                 request->session_handle->signing_key,
                                                 &signature_cursor, payload_length) != 0;
            }
        }

        /* MS-SMB2 3.3.5.2.4 / 3.3.5.3: an SMB2 NEGOTIATE request is exchanged
         * before any session (and therefore any signing key) exists, so it can
         * never carry a valid signature -- a NEGOTIATE with SMB2_FLAGS_SIGNED set
         * is malformed and MUST be failed with STATUS_INVALID_PARAMETER (answered
         * in order, not by dropping the transport).  SMB2Model Signing cases that
         * negotiate with the signed flag set. */
        if ((request->smb2_hdr.flags & SMB2_FLAGS_SIGNED) &&
            !received_encrypted &&
            request->smb2_hdr.command == SMB2_NEGOTIATE) {
            request->session_handle                      = NULL;
            request->status                              = SMB2_STATUS_INVALID_PARAMETER;
            request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
            compound->requests[compound->num_requests++] = request;
            goto next_compound_request;
        }

        /* The session the request will run on, as far as the parse can tell:
         * its own, or for a related request the one it inherits. */
        run_session = (request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) ?
            chimera_smb_compound_related_session(compound) : request->session_handle;

        if ((request->smb2_hdr.flags & SMB2_FLAGS_SIGNED) &&
            !received_encrypted &&
            request->smb2_hdr.command != SMB2_SESSION_SETUP) {
            uint8_t *signing_key;

            request->flags |= CHIMERA_SMB_REQUEST_FLAG_SIGN;

            if (request->smb2_hdr.next_command) {
                payload_length = request->smb2_hdr.next_command - sizeof(request->smb2_hdr);
            } else {
                payload_length = left;
            }

            if (request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) {
                /* The key is the one of the session the request will run on,
                 * not of the session the connection saw last: a connection
                 * carries one session per logon of its client. */
                if (unlikely(run_session == NULL)) {
                    chimera_smb_error("Received signed related SMB2 message with no session before it in the compound");
                    chimera_smb_request_free(thread, request);
                    chimera_smb_compound_drop_unrun(thread, compound);
                    evpl_close(evpl, conn->bind);
                    return;
                }

                /* A session still in SESSION_SETUP has no key of its own yet:
                 * its record holds zeroes, or the key of the session the
                 * record served before.  The SESSION_SETUP ahead of this
                 * request in the compound may complete the logon by the time
                 * the request runs, so a signature that such a key happens to
                 * verify must not let it through (MS-SMB2 3.3.5.7 has the
                 * unsigned TREE_CONNECT in this place disconnected). */
                if (unlikely(!(run_session->session->flags & CHIMERA_SMB_SESSION_AUTHORIZED))) {
                    chimera_smb_error("Received signed related SMB2 message on a session still in SESSION_SETUP");
                    chimera_smb_request_free(thread, request);
                    chimera_smb_compound_drop_unrun(thread, compound);
                    evpl_close(evpl, conn->bind);
                    return;
                }
                signing_key = run_session->signing_key;
            } else {
                if (unlikely(request->session_handle == NULL)) {
                    /* MS-SMB2 3.3.5.2.4: a signed request whose SessionId names no
                     * session (e.g. a signed NEGOTIATE, or any signed non-
                     * SESSION_SETUP command carrying SessionId 0 or a stale id)
                     * cannot be signature-verified.  Answer STATUS_USER_SESSION_
                     * DELETED in order -- the same graceful deferral the unsigned
                     * unknown-session path uses -- rather than dropping the
                     * transport (SMB2Model Signing InvalidIdentifier cases). */
                    chimera_smb_error("Received signed SMB2 message with missing/invalid session id %x",
                                      request->smb2_hdr.session_id);
                    request->session_handle                      = NULL;
                    request->status                              = SMB2_STATUS_USER_SESSION_DELETED;
                    request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
                    compound->requests[compound->num_requests++] = request;
                    goto next_compound_request;
                }
                signing_key = request->session_handle->signing_key;
            }

            rc = chimera_smb_verify_signature(thread->signing_ctx, request, signing_key, &signature_cursor,
                                              payload_length);

            if (unlikely(rc != 0)) {
                /* A bad signature on a null (anonymous) session is answered
                 * STATUS_ACCESS_DENIED rather than fatally tearing the
                 * connection down: the client signed with a key that does not
                 * match the null session's zero-derived key (it has no shared
                 * secret), which MS-SMB2 3.3.5.2.4 treats as an authorization
                 * failure, not a malformed-frame protocol violation
                 * (smb2.session.anon-signing2 signs a TREE_CONNECT with a wrong
                 * key on a null session and expects ACCESS_DENIED with the
                 * connection still up).  The reply is left unsigned (the null
                 * session shares no verifiable key): clear the SIGN flag set
                 * just above.  Compound related operations inherit the lead's
                 * protection, so only an unrelated signed lead is handled here;
                 * a bad signature on any real session stays fatal. */
                if (!(request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) &&
                    request->session_handle &&
                    (request->session_handle->session->flags &
                     CHIMERA_SMB_SESSION_NULL)) {
                    request->flags                              &= ~CHIMERA_SMB_REQUEST_FLAG_SIGN;
                    request->status                              = SMB2_STATUS_ACCESS_DENIED;
                    request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
                    compound->requests[compound->num_requests++] = request;
                    goto next_compound_request;
                }

                chimera_smb_error("Received SMB2 message with invalid signature");
                chimera_smb_request_free(thread, request);
                chimera_smb_compound_drop_unrun(thread, compound);
                evpl_close(evpl, conn->bind);
                return;
            }
        } else if (!received_encrypted &&
                   !(request->smb2_hdr.flags & SMB2_FLAGS_SIGNED) &&
                   request->smb2_hdr.command == SMB2_TREE_CONNECT &&
                   conn->dialect == SMB2_DIALECT_3_1_1 &&
                   (tcon_protection = chimera_smb_tree_connect_protection(conn, compound, request)) !=
                   CHIMERA_SMB_TCON_PASS) {
            /* MS-SMB2 3.3.5.7: "If Connection.Dialect is "3.1.1" and
            * Session.IsAnonymous and Session.IsGuest are set to FALSE and the
            * request is not signed or not encrypted, then the server MUST
            * disconnect the connection."  Where signing is required, or the
            * session requires encryption, MS-SMB2 3.3.5.2.4 and 3.3.5.2.9
            * fail the request with STATUS_ACCESS_DENIED first.  The
            * ACCESS_DENIED branch below does that for an unrelated request;
            * it skips related ones, so a related TREE_CONNECT is answered
            * here (DENY).  The disconnect covers the rest: a 3.1.1 connection
            * that does not require signing, where an unsigned TREE_CONNECT on
            * an authenticated session was otherwise served.  Chimera's guest
            * logons are null sessions, which the rule leaves out. */
            if (tcon_protection == CHIMERA_SMB_TCON_DENY) {
                chimera_smb_error("Unsigned, unencrypted related TREE_CONNECT on a "
                                  "protected 3.1.1 session");
                request->status                              = SMB2_STATUS_ACCESS_DENIED;
                request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
                compound->requests[compound->num_requests++] = request;
                goto next_compound_request;
            }
            chimera_smb_error("Unsigned, unencrypted TREE_CONNECT on an authenticated "
                              "3.1.1 session, disconnecting");
            chimera_smb_request_free(thread, request);
            chimera_smb_compound_drop_unrun(thread, compound);
            evpl_close(evpl, conn->bind);
            return;
        } else if (!received_encrypted &&
                   !(request->smb2_hdr.flags & SMB2_FLAGS_SIGNED) &&
                   request->smb2_hdr.command != SMB2_NEGOTIATE &&
                   request->smb2_hdr.command != SMB2_SESSION_SETUP &&
                   request->smb2_hdr.command != SMB2_ECHO &&
                   !(run_session && run_session->session &&
                     (run_session->session->flags &
                      CHIMERA_SMB_SESSION_NULL)) &&
                   ((conn->flags & CHIMERA_SMB_CONN_FLAG_SIGNING_REQUIRED) ||
                    (run_session && run_session->session &&
                     (run_session->session->flags &
                      CHIMERA_SMB_SESSION_ENCRYPT_DATA)))) {
            /* MS-SMB2 §3.3.5.2.9: once a session requires protection —
             * because signing is required, or because global encryption marked
             * the session encrypt-all (Session.EncryptData) — every
             * post-authentication request must be either signed or encrypted.
             * An unsigned, unencrypted request (e.g. a bare TREE_CONNECT) is a
             * protocol violation, answer STATUS_ACCESS_DENIED rather than
             * tearing the connection down: the spec makes ACCESS_DENIED
             * mandatory here and a disconnect only optional (3.3.5.2.4), and
             * this connection may carry other, unrelated sessions that a
             * transport teardown would take down collaterally.  SESSION_SETUP
             * is exempt (its signing key is only derived while processing it),
             * as are NEGOTIATE and ECHO.  Every request of a compound is
             * checked, a related one against the session it inherits: each
             * element is signed on its own (MS-SMB2 3.2.4.1.1), so a signed
             * lead vouches for nothing behind it, and whoever can alter the
             * message could otherwise put requests of their own there.  A
             * null (anonymous) session is exempt entirely: it has
             * no key, so MS-SMB2 3.3.5.5.3 never enforces signing or
             * encryption on it even when the connection negotiated
             * signing-required (the client drops the requirement for the
             * IS_NULL session — smb2.session.anon-signing2's second
             * TREE_CONNECT is deliberately unsigned). */
            chimera_smb_error("Unsigned, unencrypted request (cmd %u) on a protected connection",
                              request->smb2_hdr.command);
            request->status                              = SMB2_STATUS_ACCESS_DENIED;
            request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
            compound->requests[compound->num_requests++] = request;
            goto next_compound_request;
        }

        if (unlikely(!request->session_handle &&
                     !(request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) &&
                     (request->smb2_hdr.command != SMB2_NEGOTIATE &&
                      request->smb2_hdr.command != SMB2_SESSION_SETUP &&
                      request->smb2_hdr.command != SMB2_ECHO))) {
            /* A session-requiring command whose header carries SessionId 0 --
             * e.g. smbtorture's sessionless FSCTL_SMBTORTURE transport-block
             * IOCTL (smb2.replay.dhv2-pending3*, smb2.oplock.batch22b,
             * smb2.multichannel.*).  Per MS-SMB2 3.3.5.2.9 this is answered
             * with USER_SESSION_DELETED.  Defer the failure exactly like the
             * invalid-session-id case above: the request was not yet added to
             * the compound, so completing it inline would advance
             * complete_requests against a compound that does not contain it
             * (tripping the compound_advance accounting abort) and, mid-chain,
             * would complete requests out of order. */
            chimera_smb_error("Received session-requiring SMB2 command %u with no session",
                              request->smb2_hdr.command);
            request->status                              = SMB2_STATUS_USER_SESSION_DELETED;
            request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
            compound->requests[compound->num_requests++] = request;
            goto next_compound_request;
        }

        if (request->session_handle &&
            !(request->smb2_hdr.flags & SMB2_FLAGS_RELATED_OPERATIONS) &&
            request->smb2_hdr.sync.tree_id < request->session_handle->session->max_trees) {
            request->tree = request->session_handle->session->trees[request->smb2_hdr.sync.tree_id];
        }

        switch (request->smb2_hdr.command) {
            case SMB2_NEGOTIATE:
                rc = chimera_smb_parse_negotiate(request_cursor, request);
                break;
            case SMB2_SESSION_SETUP:
                rc = chimera_smb_parse_session_setup(request_cursor, request);
                break;
            case SMB2_LOGOFF:
                rc = chimera_smb_parse_logoff(request_cursor, request);
                break;
            case SMB2_TREE_CONNECT:
                rc = chimera_smb_parse_tree_connect(request_cursor, request);
                break;
            case SMB2_TREE_DISCONNECT:
                rc = chimera_smb_parse_tree_disconnect(request_cursor, request);
                break;
            case SMB2_CREATE:
                rc = chimera_smb_parse_create(request_cursor, request);
                break;
            case SMB2_CLOSE:
                rc = chimera_smb_parse_close(request_cursor, request);
                break;
            case SMB2_WRITE:
                rc = chimera_smb_parse_write(request_cursor, request);
                break;
            case SMB2_READ:
                rc = chimera_smb_parse_read(request_cursor, request);
                break;
            case SMB2_FLUSH:
                rc = chimera_smb_parse_flush(request_cursor, request);
                break;
            case SMB2_IOCTL:
                rc = chimera_smb_parse_ioctl(request_cursor, request);
                break;
            case SMB2_ECHO:
                rc = chimera_smb_parse_echo(request_cursor, request);
                break;
            case SMB2_QUERY_INFO:
                rc = chimera_smb_parse_query_info(request_cursor, request);
                break;
            case SMB2_QUERY_DIRECTORY:
                rc = chimera_smb_parse_query_directory(request_cursor, request);
                break;
            case SMB2_SET_INFO:
                rc = chimera_smb_parse_set_info(request_cursor, request);
                break;
            case SMB2_CHANGE_NOTIFY:
                rc = chimera_smb_parse_change_notify(request_cursor, request);
                break;
            case SMB2_CANCEL:
                rc = chimera_smb_parse_cancel(request_cursor, request);
                break;
            case SMB2_LOCK:
                rc = chimera_smb_parse_lock(request_cursor, request);
                break;
            case SMB2_OPLOCK_BREAK:
                rc = chimera_smb_parse_oplock_break(request_cursor, request);
                break;
            default:
                chimera_smb_error("Received SMB2 message with unimplemented command %u",
                                  request->smb2_hdr.command);
                request->status = SMB2_STATUS_NOT_IMPLEMENTED;
                rc              = 0;
        } /* switch */

        /* MS-SMB2 3.3.5.2.5: when Connection.SupportsMultiCredit is TRUE (the
         * negotiated dialect is 2.1 or a 3.x family member) the server MUST
         * verify the request's CreditCharge against the payload size of the
         * operation (here a READ or WRITE data length).  Compute the credits the
         * operation actually requires -- one per 64 KiB started (3.1.5.2) -- and
         * fail the request with STATUS_INVALID_PARAMETER if the client charged
         * fewer: a CreditCharge of zero for a payload over 64 KiB, or a non-zero
         * CreditCharge smaller than the calculated number.  A normal small
         * operation needs one credit, so any CreditCharge >= 1 (or 0 for <= 64
         * KiB) passes untouched. */
        if (rc == 0 && conn->dialect >= SMB2_DIALECT_2_1 &&
            (request->smb2_hdr.command == SMB2_READ ||
             request->smb2_hdr.command == SMB2_WRITE)) {
            uint32_t payload = request->smb2_hdr.command == SMB2_READ ?
                request->read.length : request->write.length;
            uint16_t charge        = request->smb2_hdr.credit_charge;
            int      charge_failed = 0;

            if (charge == 0) {
                charge_failed = payload > 65536;
            } else {
                uint32_t need = payload ? (payload - 1) / 65536 + 1 : 1;

                charge_failed = need > charge;
            }

            if (unlikely(charge_failed)) {
                /* Fail the request itself (not the connection) -- the model and
                 * MS-SMB2 expect the error reply, with the connection left up. */
                request->status                              = SMB2_STATUS_INVALID_PARAMETER;
                request->flags                              |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
                compound->requests[compound->num_requests++] = request;
                goto next_compound_request;
            }
        }

        compound->requests[compound->num_requests++] = request;

        if (rc) {
            /* Answered in order, like a chimera_smb_parse_reject: completing
             * it here, while the compound is still being parsed, would count
             * it as the compound's first completed request and dispatch the
             * request after the first one -- for a failed second element,
             * this same request -- before the requests ahead of it had run.
             * The elements after it are not parsed. */
            chimera_smb_error("smb_server_handle_msg: failed to parse command %u", request->smb2_hdr.command);
            if (request->status == SMB2_STATUS_SUCCESS) {
                request->status = SMB2_STATUS_INVALID_PARAMETER;
            }
            request->flags |= CHIMERA_SMB_REQUEST_FLAG_PARSE_FAILED;
            parse_failed    = 1;
            break;
        }

 next_compound_request:
        more_requests = request->smb2_hdr.next_command != 0;

        if (more_requests) {
            /* A per-command parser may have tightened the cursor limit to fence a
             * sub-buffer (SET_INFO / IOCTL), which would otherwise make the skip
             * to the next compound header spuriously fail.  NextCommand was
             * validated above (aligned, forward, within the received data), so
             * restore the element boundary as the limit before skipping to it. */
            evpl_iovec_cursor_set_limit(request_cursor,
                                        request->smb2_hdr.next_command -
                                        evpl_iovec_cursor_consumed(request_cursor));
            if (unlikely(smb_cursor_seek_to(request_cursor, request->smb2_hdr.next_command) != 0)) {
                chimera_smb_error("SMB2 compound NextCommand skip out of range; closing connection");
                chimera_smb_compound_drop_unrun(thread, compound);
                evpl_close(evpl, conn->bind);
                return;
            }
        }

        left -= evpl_iovec_cursor_consumed(request_cursor) - sizeof(request->smb2_hdr);

        if (!more_requests) {
            break;
        }

    }

    smb_dump_compound_request(compound);
    smb_trace_compound_request(compound);

    /* SMB 3.1.1 preauth integrity: fold the raw NEGOTIATE / SESSION_SETUP
     * request into the running hash before dispatch, so the SESSION_SETUP
     * handler derives the signing key over a hash that includes this request.
     * Maintained unconditionally for these commands; only consumed at 3.1.1.
     *
     * A SESSION_SETUP that is not a continuation leg of an in-flight exchange
     * starts a brand-new authentication: the first leg of a new session
     * (header SessionId 0, including a re-auth after LOGOFF on the same
     * connection), and equally the first leg of a channel bind or of a
     * re-authentication, which carry the EXISTING session's id.  Per MS-SMB2
     * 3.3.5.5.3 that exchange's preauth hash restarts from the post-NEGOTIATE
     * baseline, not from whatever earlier exchanges accumulated -- otherwise
     * the signing key is derived over the wrong hash and the client rejects
     * the session (a bound channel's signing key would chain over the
     * connection's previous session setups, which the client never folds). */
    if (compound->num_requests > 0 &&
        (compound->requests[0]->smb2_hdr.command == SMB2_NEGOTIATE ||
         compound->requests[0]->smb2_hdr.command == SMB2_SESSION_SETUP)) {
        uint8_t *msg = malloc(length);
        if (msg) {
            if (compound->requests[0]->smb2_hdr.command == SMB2_SESSION_SETUP &&
                (compound->requests[0]->smb2_hdr.session_id == 0 ||
                 !conn->session_setup_in_progress)) {
                memcpy(conn->preauth_hash, conn->negotiate_preauth_hash,
                       sizeof(conn->preauth_hash));
            }
            /* Snapshot before folding a SESSION_SETUP so a leg that fails
             * authentication can be rolled back (see the reply-fold path). */
            if (compound->requests[0]->smb2_hdr.command == SMB2_SESSION_SETUP) {
                memcpy(conn->preauth_hash_presession, conn->preauth_hash,
                       sizeof(conn->preauth_hash_presession));
            }
            evpl_iovec_cursor_copy(&preauth_cursor, msg, length);
            chimera_smb_preauth_extend(conn->preauth_hash, msg, length);
            free(msg);
        }
    }

    /* Mark a compound in flight on this thread (and connection) so a dir-lease
     * break triggered while processing it skips the doorbell and is instead
     * flushed after this compound's reply (chimera_smb_compound_reply) —
     * reply-before-break.  The per-connection count distinguishes a self-break
     * (holder conn mid-compound -> defer) from a cross-connection break (holder
     * conn idle -> fire now, else a parking conflicting open deadlocks). */
    evpl_mutex_lock(&thread->lease_break_lock);
    thread->active_compounds++;
    compound->conn->in_compound++;
    evpl_mutex_unlock(&thread->lease_break_lock);

    /* An element failed to parse: with soft_fail_bad_req off the connection
     * is half-closed once this compound's reply is sent (see
     * chimera_smb_compound_reply), and no later message on it is served
     * meanwhile (see chimera_smb_server_handle_smb2). */
    compound->finish_after_reply = parse_failed &&
        thread->shared->config.soft_fail_bad_req == 0;
    if (compound->finish_after_reply) {
        compound->conn->input_stopped = 1;
    }

    chimera_smb_compound_advance(compound);

} /* chimera_smb_server_handle_compound */

static void
chimera_smb_server_handle_smb1(
    struct evpl                      *evpl,
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_conn          *conn,
    struct evpl_iovec                *iov,
    int                               niov,
    int                               length)
{
    struct evpl_iovec_cursor     request_cursor;
    struct netbios_header        netbios_hdr;
    struct chimera_smb_compound *compound;
    struct chimera_smb_request  *request;
    uint8_t                      wct;
    uint16_t                     bcc;
    uint8_t                     *dialects, *bp;
    char                        *dialect;
    int                          matched = 0;
    /* Dialect the SMB1 multi-protocol negotiate resolves to: 0x02ff (the
     * SMB2 wildcard, meaning "send a real SMB2 NEGOTIATE next") when the
     * client offers "SMB 2.???", or 0x0202 when it offers the specific
     * "SMB 2.002" string (MS-SMB2 3.3.5.3.1).  The wildcard takes precedence
     * if both are present. */
    uint16_t                     smb1_dialect = 0;

    evpl_iovec_cursor_init(&request_cursor, iov, niov);
    evpl_iovec_cursor_copy(&request_cursor, &netbios_hdr, sizeof(netbios_hdr));

    request = chimera_smb_request_alloc(thread);

    /* Every field below is parsed from an untrusted, attacker-framed message;
     * the unchecked cursor readers abort() the whole shared process on a short
     * read, so use the checked variants and reject a malformed frame cleanly. */
    if (evpl_iovec_cursor_try_copy(&request_cursor, &request->smb1_hdr,
                                   sizeof(request->smb1_hdr))) {
        chimera_smb_error("Received truncated SMB1 header; closing connection");
        chimera_smb_request_free(thread, request);
        evpl_close(evpl, conn->bind);
        return;
    }

    if (request->smb1_hdr.command != SMB1_NEGOTIATE) {
        chimera_smb_error("Received SMB1 message with invalid command");
        chimera_smb_request_free(thread, request);
        evpl_close(evpl, conn->bind);
        return;
    } /* switch */

    if (evpl_iovec_cursor_try_get_uint8(&request_cursor, &wct)) {
        chimera_smb_error("Received truncated SMB1 NEGOTIATE (word count); closing connection");
        chimera_smb_request_free(thread, request);
        evpl_close(evpl, conn->bind);
        return;
    }
    evpl_iovec_cursor_reset_consumed(&request_cursor);
    if (evpl_iovec_cursor_try_get_uint16(&request_cursor, &bcc)) {
        chimera_smb_error("Received truncated SMB1 NEGOTIATE (byte count); closing connection");
        chimera_smb_request_free(thread, request);
        evpl_close(evpl, conn->bind);
        return;
    }

    dialects = alloca(bcc + 1);

    /* bcc is a client-declared byte count.  The unchecked copy that used to live
     * here aborted the whole shared process when the frame carried fewer bytes
     * than declared; fence the copy to what the frame actually holds. */
    if (evpl_iovec_cursor_try_copy(&request_cursor, dialects, bcc)) {
        chimera_smb_error("SMB1 NEGOTIATE byte count %u exceeds frame; closing connection",
                          (unsigned int) bcc);
        chimera_smb_request_free(thread, request);
        evpl_close(evpl, conn->bind);
        return;
    }

    dialects[bcc] = 0;

    bp = dialects;

    while (bp < dialects + bcc) {

        if (*bp != 0x02) {
            chimera_smb_error("Received SMB1 NEGOTIATE with buffer format that isn't dialects");
            chimera_smb_request_free(thread, request);
            evpl_close(evpl, conn->bind);
            return;
        }

        bp++;


        if (bp >= dialects + bcc) {
            chimera_smb_error("Received SMB1 NEGOTIATE with truncated dialect buffer");
            chimera_smb_request_free(thread, request);
            evpl_close(evpl, conn->bind);
            return;
        }

        dialect = (char *) bp;

        while (*bp != 0 && bp < dialects + bcc) {
            bp++;
        }

        if (*bp != 0) {
            chimera_smb_error("Received SMB1 NEGOTIATE with truncated dialect buffer");
            chimera_smb_request_free(thread, request);
            evpl_close(evpl, conn->bind);
            return;
        }

        if (strcmp(dialect, "SMB 2.???") == 0) {
            matched      = 1;
            smb1_dialect = 0x02ff;
        } else if (strcmp(dialect, "SMB 2.002") == 0) {
            matched = 1;
            /* Don't let "SMB 2.002" clobber a wildcard already seen. */
            if (smb1_dialect == 0) {
                smb1_dialect = SMB2_DIALECT_2_0_2;
            }
        }

        bp++;
    } /* chimera_smb_server_handle_smb1 */

    if (!matched) {
        chimera_smb_error("Received SMB1 NEGOTIATE with no SMB2 dialect, and we don't support SMB1");
        chimera_smb_request_free(thread, request);
        evpl_close(evpl, conn->bind);
        return;
    }

    /* The multi-protocol NEGOTIATE spends the connection's one implicit credit,
     * MessageId 0, and the client's first SMB2 request follows at MessageId 1
     * (MS-SMB2 3.3.5.3.1).  Consume it here as the SMB2 path does for every
     * request.  Left granted, it pins the sequence window's base at 0 for the
     * life of the connection, so the window can never slide and the request at
     * MessageId CHIMERA_SMB_MAX_CREDITS is rejected and the connection dropped:
     * the Windows client, which opens every connection this way, lost its
     * connection after about 8192 requests.  A second SMB1 NEGOTIATE on the
     * same connection finds MessageId 0 already used and is refused the same
     * way. */
    if (chimera_smb_seq_window_consume(conn, 0, 1) != 0) {
        chimera_smb_error("SMB1 NEGOTIATE with MessageId 0 already consumed; closing connection");
        chimera_smb_request_free(thread, request);
        evpl_close(evpl, conn->bind);
        return;
    }

    compound = chimera_smb_compound_alloc(thread);

    compound->thread          = thread;
    compound->conn            = conn;
    compound->conn_generation = conn->generation;

    compound->saved_session_id     = UINT64_MAX;
    compound->saved_tree_id        = UINT64_MAX;
    compound->saved_file_id.pid    = UINT64_MAX;
    compound->saved_file_id.vid    = UINT64_MAX;
    compound->saved_session_handle = NULL;
    compound->saved_tree           = NULL;

    compound->num_requests       = 0;
    compound->complete_requests  = 0;
    compound->received_encrypted = 0;

    request->compound       = compound;
    request->session_handle = NULL;
    request->tree           = NULL;

    /* Now fabricate the SMB2 header and NEGOTIATE request structures
     * so we can proceed to handle this as though it had been SMB2 all along
     */

    request->smb2_hdr.protocol_id[0]          = 0xFE;
    request->smb2_hdr.protocol_id[1]          = 'S';
    request->smb2_hdr.protocol_id[2]          = 'M';
    request->smb2_hdr.protocol_id[3]          = 'B';
    request->smb2_hdr.struct_size             = SMB2_NEGOTIATE_REQUEST_SIZE;
    request->smb2_hdr.credit_charge           = 0;
    request->smb2_hdr.status                  = SMB2_STATUS_SUCCESS;
    request->smb2_hdr.command                 = SMB2_NEGOTIATE;
    request->smb2_hdr.credit_request_response = 0;
    request->smb2_hdr.flags                   = 0;
    request->smb2_hdr.next_command            = 0;
    request->smb2_hdr.message_id              = 0;
    request->smb2_hdr.session_id              = 0;

    request->negotiate.dialect_count = 1;
    request->negotiate.security_mode = 0;
    request->negotiate.capabilities  = 0;
    memset(request->negotiate.client_guid, 0, sizeof(request->negotiate.client_guid));
    request->negotiate.negotiate_context_offset = 0;
    request->negotiate.negotiate_context_count  = 0;
    request->negotiate.dialects[0]              = smb1_dialect;

    compound->requests[compound->num_requests++] = request;

    smb_dump_compound_request(compound);
    smb_trace_compound_request(compound);

    /* Balance the decrement in chimera_smb_compound_reply (see the SMB2 path). */
    evpl_mutex_lock(&thread->lease_break_lock);
    thread->active_compounds++;
    compound->conn->in_compound++;
    evpl_mutex_unlock(&thread->lease_break_lock);

    chimera_smb_compound_advance(compound);

} /* chimera_smb_server_handle_smb1 */

/* The receiver's checks on a data-transfer message (MS-SMBD 3.1.5.8) that
 * need nothing but the message itself.  Returns NULL when it passes them, or
 * a short reason for the log; the caller closes the connection on any
 * failure, as the specification requires.  The caller has made sure the
 * message holds the whole 20-byte header. */
static const char *
chimera_smb_direct_check(
    const struct smb_direct_hdr *hdr,
    int                          length)
{
    if (hdr->credits_requested == 0) {
        return "CreditsRequested is 0";
    }

    if (hdr->data_offset % 8 != 0) {
        return "DataOffset is not 8-byte aligned";
    }

    if (hdr->data_length && hdr->data_offset < sizeof(*hdr)) {
        return "payload overlaps the header";
    }

    if ((uint64_t) hdr->data_offset + hdr->data_length > (uint64_t) length) {
        return "DataOffset + DataLength runs past the end of the message";
    }

    if ((uint64_t) hdr->data_length + hdr->remaining_length >
        SMB_DIRECT_MAX_FRAGMENTED_SIZE) {
        return "DataLength + RemainingDataLength exceeds MaxFragmentedSize";
    }

    return NULL;
} /* chimera_smb_direct_check */

/* Whether a session was established on this connection, or bound to it: a
 * SESSION_SETUP succeeded here.  Until then a fragmented request is held to
 * SMB_DIRECT_MAX_PRESESSION_SIZE. */
static int
chimera_smb_direct_has_session(struct chimera_smb_conn *conn)
{
    struct chimera_smb_session_handle *session_handle, *tmp;

    HASH_ITER(hh, conn->session_handles, session_handle, tmp)
    {
        if (session_handle->is_channel) {
            return 1;
        }
    }

    return 0;
} /* chimera_smb_direct_has_session */

/* Copy len bytes into the connection's reassembly buffer at byte offset
 * rdma_reasm_length, across as many of its iovecs as they span, and advance
 * rdma_reasm_length.  The caller has checked that they fit. */
static void
chimera_smb_direct_reasm_copy(
    struct chimera_smb_conn *conn,
    const uint8_t           *data,
    uint32_t                 len)
{
    uint32_t skip = conn->rdma_reasm_length;
    uint32_t iov_len, chunk;

    conn->rdma_reasm_length += len;

    for (int i = 0; i < conn->rdma_reasm_niov && len; i++) {
        iov_len = evpl_iovec_length(&conn->rdma_reasm_iov[i]);

        if (skip >= iov_len) {
            skip -= iov_len;
            continue;
        }

        chunk = iov_len - skip;

        if (chunk > len) {
            chunk = len;
        }

        memcpy((uint8_t *) evpl_iovec_data(&conn->rdma_reasm_iov[i]) + skip, data, chunk);

        data += chunk;
        len  -= chunk;
        skip  = 0;
    }
} /* chimera_smb_direct_reasm_copy */

static void
chimera_smb_server_handle_rdma(
    struct evpl                      *evpl,
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_conn          *conn,
    struct evpl_iovec                *iov,
    int                               niov,
    int                               length)
{
    struct evpl_iovec_cursor     request_cursor;
    struct evpl_iovec            request_iov[SMB_DIRECT_REASSEMBLY_MAX_IOV];
    const struct smb_direct_hdr *direct_hdr = NULL;
    const uint8_t               *data;
    const char                  *why;
    char                         progress[64];
    uint32_t                     total;
    int                          n;

    if (unlikely(!(conn->flags & CHIMERA_SMB_CONN_FLAG_SMB_DIRECT_NEGOTIATED))) {
        /* There will be a one-time smb-direct specific negotiation per connection */
        chimera_smb_direct_negotiate(conn, iov, niov, length);
        return;
    }

    chimera_smb_abort_if(niov != 1, "Received SMB2 message over RDMA with multiple iovecs");

    if (unlikely(length < (int) sizeof(*direct_hdr))) {
        why = "message shorter than the 20-byte header";
        goto fail;
    }

    direct_hdr = (const struct smb_direct_hdr *) evpl_iovec_data(&iov[0]);

    why = chimera_smb_direct_check(direct_hdr, length);

    if (unlikely(why)) {
        goto fail;
    }

    /* The message spent one of the peer's credits and says how many it wants
     * to be kept at (MS-SMBD 3.1.5.8).  A peer holding none should not have
     * sent it; nothing is gained by refusing a message already received, so
     * it is taken and counted for the disconnect log. */
    if (likely(conn->rdma_recv_credits)) {
        conn->rdma_recv_credits--;
    } else {
        conn->rdma_recv_overdrafts++;
    }

    conn->rdma_recv_credit_target = direct_hdr->credits_requested < SMB_DIRECT_RECV_CREDIT_MAX ?
        direct_hdr->credits_requested : SMB_DIRECT_RECV_CREDIT_MAX;

    /* And it grants this side send credits (MS-SMBD 3.1.5.8), one for each
     * receive buffer the peer has added.  No peer has more buffers than the
     * field can count, so the sum is held to that. */
    conn->rdma_send_credits += direct_hdr->credits_granted;

    if (conn->rdma_send_credits > UINT16_MAX) {
        conn->rdma_send_credits = UINT16_MAX;
    }

    /* The peer wants a prompt answer (MS-SMBD 3.1.5.8): its idle timer sent
     * a keepalive, or put the flag on whatever it was sending anyway, and
     * drops the connection if nothing comes back within a few seconds.
     * Answer now rather than with the reply to any request this message
     * carries, which may be held for a long time (CHANGE_NOTIFY, a blocked
     * lock) or never be sent at all. */
    if (direct_hdr->flags & SMB_DIRECT_RESPONSE_REQUESTED) {
        conn->rdma_empty_owed |= SMB_DIRECT_OWE_RESPONSE;
    }

    /* The peer is down to half its credits or fewer: grant the rest now
     * (MS-SMBD 3.1.5.9) instead of with the next reply.  There may be no
     * reply to wait for.  A request split over more messages than the peer
     * holds credits draws its one reply only after its last fragment, and a
     * peer with no credit can send neither that fragment nor a keepalive, so
     * a server that grants only with what it sends anyway leaves the
     * connection silent for good.  Granting at half the target, not for each
     * message, keeps this to a few empty messages per long request. */
    if (conn->rdma_recv_credits <= conn->rdma_recv_credit_target / 2) {
        conn->rdma_empty_owed |= SMB_DIRECT_OWE_GRANT;
    }

    /* Send what the new credits allow of the replies that were waiting for
     * them, then the one empty message that answers both of the above, if
     * no reply fragment has done so and a credit is left. */
    chimera_smb_direct_flush(evpl, conn);

    /* No payload: a keepalive or a bare credit grant, never part of an SMB2
     * message.  Dispatching it would run an empty compound.  It may also
     * arrive between two fragments of a request -- a peer's idle timer does
     * not wait for a request to finish going out -- so it must leave the
     * reassembly in progress alone: its RemainingDataLength speaks for no
     * request, and is not compared against the size the first fragment
     * announced. */
    if (direct_hdr->data_length == 0) {
        return;
    }

    data = (const uint8_t *) direct_hdr + direct_hdr->data_offset;

    if (conn->rdma_reasm_niov == 0) {
        if (direct_hdr->remaining_length == 0) {
            /* The whole request in one message, which is every request of
             * at most the peer's send size less 24 bytes (the data-transfer
             * header and its padding): dispatch it where it lies.
             * No reference is taken, because the caller holds iov[0] until
             * this returns and the SMB2 layer takes its own on what it
             * keeps. */
            request_iov[0]      = iov[0];
            request_iov[0].data = (void *) data;
            evpl_iovec_set_length(&request_iov[0], direct_hdr->data_length);
            evpl_iovec_cursor_init(&request_cursor, request_iov, 1);
            chimera_smb_server_handle_smb2(evpl, thread, conn, &request_cursor,
                                           direct_hdr->data_length, 0);
            return;
        }

        /* The first fragment of several.  The checks above keep the total
         * within SMB_DIRECT_MAX_FRAGMENTED_SIZE. */
        total = direct_hdr->data_length + direct_hdr->remaining_length;

        if (unlikely(total > SMB_DIRECT_MAX_PRESESSION_SIZE &&
                     !chimera_smb_direct_has_session(conn))) {
            why = "request over 68 KiB before a session is established";
            goto fail;
        }

        n = evpl_iovec_alloc(evpl, total, 8, SMB_DIRECT_REASSEMBLY_MAX_IOV, 0, conn->rdma_reasm_iov);

        if (unlikely(n < 1)) {
            why = "cannot allocate the reassembly buffer";
            goto fail;
        }

        conn->rdma_reasm_niov   = n;
        conn->rdma_reasm_total  = total;
        conn->rdma_reasm_length = 0;
    } else if ((uint64_t) conn->rdma_reasm_length + direct_hdr->data_length +
               direct_hdr->remaining_length != conn->rdma_reasm_total) {
        /* A later fragment: the bytes so far, this one's and those it says
         * are still to come must add up to what the first announced.  This
         * is also what keeps the copy below inside the buffer. */
        why = "fragment disagrees with the size its first fragment announced";
        goto fail;
    }

    chimera_smb_direct_reasm_copy(conn, data, direct_hdr->data_length);

    if (direct_hdr->remaining_length) {
        return;
    }

    /* The last fragment.  Detach the buffer from the connection before
     * dispatching, since the dispatch may close the bind, and release it
     * afterwards: the SMB2 layer took its own references on what it keeps. */
    n     = conn->rdma_reasm_niov;
    total = conn->rdma_reasm_total;

    for (int i = 0; i < n; i++) {
        evpl_iovec_move(&request_iov[i], &conn->rdma_reasm_iov[i]);
    }

    conn->rdma_reasm_niov   = 0;
    conn->rdma_reasm_length = 0;
    conn->rdma_reasm_total  = 0;

    evpl_iovec_cursor_init(&request_cursor, request_iov, n);
    chimera_smb_server_handle_smb2(evpl, thread, conn, &request_cursor, total, 0);

    for (int i = 0; i < n; i++) {
        evpl_iovec_release(evpl, &request_iov[i]);
    }

    return;

 fail:
    /* How far a reassembly in progress had got, read before the reset below
     * clears it: what a fragment that disagrees was measured against. */
    progress[0] = '\0';

    if (conn->rdma_reasm_niov) {
        snprintf(progress, sizeof(progress), ", %u of %u bytes reassembled",
                 conn->rdma_reasm_length, conn->rdma_reasm_total);
    }

    if (direct_hdr) {
        chimera_smb_error("SMB Direct: %s (DataOffset %u, DataLength %u, RemainingDataLength %u, "
                          "%d-byte message%s); closing the connection",
                          why, direct_hdr->data_offset, direct_hdr->data_length,
                          direct_hdr->remaining_length, length, progress);
    } else {
        chimera_smb_error("SMB Direct: %s (%d-byte message%s); closing the connection",
                          why, length, progress);
    }

    chimera_smb_direct_reasm_reset(evpl, conn);
    evpl_close(evpl, conn->bind);
} /* chimera_smb_server_handle_rdma */


/*
 * Decrypt a TRANSFORM-wrapped (SMB3 encrypted) message and feed the plaintext
 * SMB2 message into the normal dispatch path.  request_cursor is positioned at
 * the transform header (after the 4-byte NetBIOS framing); length is the
 * transform header plus ciphertext byte count.
 */
static void
chimera_smb_server_handle_transform(
    struct evpl                      *evpl,
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_conn          *conn,
    struct evpl_iovec_cursor         *request_cursor,
    int                               length)
{
    struct smb2_transform_header th;
    struct evpl_iovec_cursor     peek_cursor = *request_cursor;
    struct evpl_iovec_cursor     plain_cursor;
    struct chimera_smb_session  *session;
    struct evpl_iovec            plain_iov;
    int                          plain_len, rc;

    if (length < (int) sizeof(th)) {
        chimera_smb_error("Truncated SMB3 transform message (%d bytes)", length);
        evpl_close(evpl, conn->bind);
        return;
    }

    /* Peek the transform header for its SessionId, then look up the session for
     * its decryption key and negotiated cipher. */
    evpl_iovec_cursor_copy(&peek_cursor, &th, sizeof(th));

    session = chimera_smb_session_lookup(thread->shared, th.session_id);

    /* Decrypt whenever the session holds derived keys.  This is broader than the
     * global ENCRYPT_DATA flag: a per-share-encrypted tree makes the client
     * encrypt even when the session is not globally encrypt-all, and we can
     * always decrypt traffic we hold keys for. */
    if (!session || session->enc_key_len == 0) {
        chimera_smb_error("Encrypted SMB2 message for unknown/non-encrypting session %lx",
                          th.session_id);
        if (session) {
            chimera_smb_session_release(thread, thread->shared, session, true);
        }
        evpl_close(evpl, conn->bind);
        return;
    }

    /* MS-SMB2 constrained connection (smb2.session.anon-encryption1): a
     * connection that has only ever carried null (anonymous) sessions rejects
     * encrypted traffic by resetting -- a null session has no real key, so
     * encrypting to it is not meaningful.  Once a real (non-anonymous) session
     * has been established on the connection it is no longer constrained, and an
     * encrypted request on a null session is decrypted normally with its
     * zero-derived key (anon-encryption2).  A wrong key fails the AEAD tag below
     * and resets either way (anon-encryption3). */
    if ((session->flags & CHIMERA_SMB_SESSION_NULL) &&
        !(conn->flags & CHIMERA_SMB_CONN_FLAG_AUTHENTICATED)) {
        chimera_smb_error("Encrypted SMB2 message on constrained (anonymous-only) connection; resetting");
        chimera_smb_session_release(thread, thread->shared, session, true);
        evpl_close(evpl, conn->bind);
        return;
    }

    rc = chimera_smb_decrypt_message(thread->encrypt_ctx, evpl,
                                     session->cipher_id, session->dec_key,
                                     session->enc_key_len, request_cursor, length,
                                     &plain_iov, &plain_len);

    chimera_smb_session_release(thread, thread->shared, session, true);

    if (rc != 0) {
        evpl_close(evpl, conn->bind);
        return;
    }

    /* The decrypted plaintext is a complete (possibly compound) SMB2 message,
     * unless the peer compressed before encrypting (MS-SMB2 §3.1.4.4 mandates
     * compress-then-encrypt): then the plaintext is itself a COMPRESSION_
     * TRANSFORM (0xFC 'S' 'M' 'B').  Peek its protocol id and decompress first.
     * Either way it is dispatched as if received in the clear, flagged so its
     * reply is re-encrypted.  Handlers that outlive this call take their own
     * refs on the buffer, so releasing our initial ref here is safe. */
    {
        struct evpl_iovec_cursor inner_peek;
        uint32_t                 inner_hdr = 0;

        evpl_iovec_cursor_init(&plain_cursor, &plain_iov, 1);
        inner_peek = plain_cursor;
        if (plain_len >= 4) {
            evpl_iovec_cursor_get_uint32(&inner_peek, &inner_hdr);
        }

        if (inner_hdr == 0x424d53fc) {
            struct evpl_iovec_cursor decomp_cursor;
            struct evpl_iovec        decomp_iov;
            int                      decomp_len;

            rc = chimera_smb_decompress_message(thread->compress_ctx, evpl,
                                                &plain_cursor, plain_len,
                                                &decomp_iov, &decomp_len);

            evpl_iovec_release(evpl, &plain_iov);

            if (rc != 0) {
                evpl_close(evpl, conn->bind);
                return;
            }

            evpl_iovec_cursor_init(&decomp_cursor, &decomp_iov, 1);
            chimera_smb_server_handle_smb2(evpl, thread, conn, &decomp_cursor, decomp_len, 1);
            evpl_iovec_release(evpl, &decomp_iov);
            return;
        }

        chimera_smb_server_handle_smb2(evpl, thread, conn, &plain_cursor, plain_len, 1);
        evpl_iovec_release(evpl, &plain_iov);
    }
} /* chimera_smb_server_handle_transform */

/*
 * Handle a received SMB3 COMPRESSION_TRANSFORM message (protocol id 0xFC 'S' 'M'
 * 'B').  Unlike encryption, compression is a per-connection transform (no
 * session key), so the plaintext is simply reconstructed and re-dispatched as if
 * received in the clear.  request_cursor is positioned at the compression
 * transform header; length is its byte count (excluding NetBIOS framing).
 */
static void
chimera_smb_server_handle_compressed(
    struct evpl                      *evpl,
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_conn          *conn,
    struct evpl_iovec_cursor         *request_cursor,
    int                               length)
{
    struct evpl_iovec_cursor plain_cursor;
    struct evpl_iovec        plain_iov;
    int                      plain_len, rc;

    rc = chimera_smb_decompress_message(thread->compress_ctx, evpl,
                                        request_cursor, length,
                                        &plain_iov, &plain_len);

    if (rc != 0) {
        evpl_close(evpl, conn->bind);
        return;
    }

    evpl_iovec_cursor_init(&plain_cursor, &plain_iov, 1);

    chimera_smb_server_handle_smb2(evpl, thread, conn, &plain_cursor, plain_len, 0);

    evpl_iovec_release(evpl, &plain_iov);
} /* chimera_smb_server_handle_compressed */

static void
chimera_smb_server_handle_tcp(
    struct evpl                      *evpl,
    struct chimera_server_smb_thread *thread,
    struct chimera_smb_conn          *conn,
    struct evpl_iovec                *iov,
    int                               niov,
    int                               length)
{
    struct evpl_iovec_cursor request_cursor, peek_cursor;
    struct netbios_header    netbios_hdr;
    uint32_t                 smb_hdr;

    /* The segment layer delivers exactly 4 (the NBSS header) + the NBSS-declared
     * length, enforcing no minimum, but the protocol-id peek below reads a
     * 4-byte SMB id unconditionally.  A frame declaring 0..3 payload bytes would
     * leave that read short and abort the whole (shared) process -- a single
     * pre-auth packet DoS.  Drop any frame too short to contain both the NBSS
     * header and the protocol id. */
    if (length < (int) (sizeof(netbios_hdr) + sizeof(smb_hdr))) {
        chimera_smb_error("Received short SMB frame (%d bytes); closing connection",
                          length);
        evpl_close(evpl, conn->bind);
        return;
    }

    evpl_iovec_cursor_init(&request_cursor, iov, niov);
    evpl_iovec_cursor_copy(&request_cursor, &netbios_hdr, sizeof(netbios_hdr));

    /* Peek the protocol id up front (even on the smbvers==2 fast path): once a
     * 3.x dialect is negotiated, encrypted TRANSFORM messages (0xFD 'S' 'M' 'B')
     * can arrive interleaved with plaintext SMB2 (0xFE 'S' 'M' 'B'). */
    peek_cursor = request_cursor;
    evpl_iovec_cursor_get_uint32(&peek_cursor, &smb_hdr);

    if (smb_hdr == 0x424d53fd) {
        chimera_smb_server_handle_transform(evpl, thread, conn, &request_cursor, length - 4);
        return;
    }

    if (smb_hdr == 0x424d53fc) {
        chimera_smb_server_handle_compressed(evpl, thread, conn, &request_cursor, length - 4);
        return;
    }

    if (likely(conn->smbvers == 2)) {
        chimera_smb_server_handle_smb2(evpl, thread, conn, &request_cursor, length - 4, 0);
        return;
    }

    if (smb_hdr == 0x424d53fe) {
        conn->smbvers = 2;
        chimera_smb_server_handle_smb2(evpl, thread, conn, &request_cursor, length - 4, 0);
    } else if (smb_hdr == 0x424d53ff) {
        chimera_smb_server_handle_smb1(evpl, thread, conn, iov, niov, length);
    } else {
        chimera_smb_error("Received SMB message with invalid protocol header");
        evpl_close(evpl, conn->bind);
        return;
    }
} /* chimera_smb_server_handle_tcp */

static void
chimera_smb_server_notify(
    struct evpl        *evpl,
    struct evpl_bind   *bind,
    struct evpl_notify *notify,
    void               *private_data)
{
    struct chimera_smb_conn          *conn   = private_data;
    struct chimera_server_smb_thread *thread = conn->thread;

    switch (notify->notify_type) {
        case EVPL_NOTIFY_CONNECTED:
            chimera_smb_info("Established %s SMB connection from %s to %s",
                             chimera_smb_conn_is_direct(conn) ? "RDMA" : "TCP",
                             conn->remote_addr,
                             conn->local_addr);

            break;
        case EVPL_NOTIFY_DISCONNECTED:
            chimera_smb_info("Disconnected %s SMB connection from %s to %s, handled %lu requests",
                             chimera_smb_conn_is_direct(conn) ? "RDMA" : "TCP",
                             conn->remote_addr, conn->local_addr, conn->requests_completed);
            if (chimera_smb_conn_is_direct(conn)) {
                /* Where the SMB Direct credits stood, which is what tells a
                * peer that went quiet out of credits from one that left. */
                chimera_smb_info("SMB Direct connection from %s: %lu messages sent, %lu of them only to grant "
                                 "credits; the peer held %u of the %u credits it asked for and sent %lu "
                                 "messages without one; %lu replies waited for the peer to grant a send "
                                 "credit, %s",
                                 conn->remote_addr,
                                 (unsigned long) conn->rdma_msgs_sent,
                                 (unsigned long) conn->rdma_credit_grants,
                                 conn->rdma_recv_credits, conn->rdma_recv_credit_target,
                                 (unsigned long) conn->rdma_recv_overdrafts,
                                 (unsigned long) conn->rdma_tx_waits,
                                 conn->rdma_tx_head ? "and some still were" : "none still was");
            }
            /* Test hook: delay the START of disconnect processing -- BEFORE the
             * connection is flagged disconnecting -- to deterministically model
             * the PRE-NOTIFY race window.  In this window the server has not yet
             * run the disconnect callback for the durable holder's (already
             * TCP-closed) connection at all, so the holder still looks fully live
             * (create_conn != NULL, disconnecting == 0) while a conflicting CREATE
             * races in on another connection.  This is distinct from
             * CHIMERA_SMB_TEST_DISCONNECT_DELAY_MS below, which delays the teardown
             * AFTER disconnecting is set (the post-notify window).  The conflicting
             * CREATE can still tell the holder is on its way out because its bind
             * has already observed the peer FIN (evpl_bind_is_closing()).  Inert
             * unless the environment variable is set; used by the smbtorture
             * durable-open prenotify ctest entry. */
            {
                static int prenotify_delay_ms = -1;

                if (prenotify_delay_ms < 0) {
                    const char *d = getenv(
                        "CHIMERA_SMB_TEST_DISCONNECT_NOTIFY_DELAY_MS");
                    prenotify_delay_ms = d ? atoi(d) : 0;
                }
                if (prenotify_delay_ms > 0) {
                    usleep(prenotify_delay_ms * 1000);
                }
            }
            /* Flag the connection disconnecting up front, before the (possibly
             * delayed) teardown that parks its durable handles.  A conflicting
             * CREATE racing in on another connection consults this through the
             * durable registry: a still-live durable holder whose owning conn is
             * flagged disconnecting is about to yield, so the CREATE retries
             * briefly instead of returning SHARING_VIOLATION against a reservation
             * that has not been parked yet (durable-open.open2-lease). */
            conn->disconnecting = 1;
            /* Test hook: delay disconnect processing to deterministically widen
             * the window between a client's TCP close and the server-side
             * teardown that parks its durable handles.  A request racing into
             * that window on another connection exercises the
             * disconnect-vs-conflicting-open paths (close-not-park, yielded
             * reclaim, parked-CREATE re-arbitration) that otherwise only a
             * loaded CI machine hits.  Inert unless the environment variable is
             * set; used by the smbtorture durable-open ctest entries. */
            {
                static int delay_ms = -1;

                if (delay_ms < 0) {
                    const char *d = getenv("CHIMERA_SMB_TEST_DISCONNECT_DELAY_MS");
                    delay_ms = d ? atoi(d) : 0;
                }
                if (delay_ms > 0) {
                    usleep(delay_ms * 1000);
                }
            }
            chimera_smb_conn_free(thread, conn);
            break;
        case EVPL_NOTIFY_RECV_MSG:
            conn->requests_completed++;

            if (chimera_smb_conn_is_direct(conn)) {
                chimera_smb_server_handle_rdma(evpl, thread, conn,
                                               notify->recv_msg.iovec,
                                               notify->recv_msg.niov,
                                               notify->recv_msg.length);
            } else {
                chimera_smb_server_handle_tcp(evpl, thread, conn,
                                              notify->recv_msg.iovec,
                                              notify->recv_msg.niov,
                                              notify->recv_msg.length);
            }

            for (int i = 0; i < notify->recv_msg.niov; i++) {
                evpl_iovec_release(evpl, &notify->recv_msg.iovec[i]);
            }
            break;
        case EVPL_NOTIFY_SENT:
            break;
    } /* switch */
} /* smb_server_notify */

static int
chimera_smb_server_segment(
    struct evpl      *evpl,
    struct evpl_bind *bind,
    void             *private_data)
{
    uint32_t hdr;
    int      len;


    len = evpl_peek(evpl, bind, &hdr, 4);

    /* Not enough buffered yet to read the NBSS length prefix.  Zero means
    * "no complete segment available", which leaves the connection alone
    * until more arrives; a negative return would ask evpl to close it. */
    if (len < 4) {
        return 0;
    }

    hdr = chimera_bswap32(hdr);

    hdr &= 0x00ffffff;

    return 4 + hdr;

} /* smb_server_segment */

static void
chimera_smb_server_accept(
    struct evpl             *evpl,
    struct evpl_bind        *bind,
    evpl_notify_callback_t  *notify_callback,
    evpl_segment_callback_t *segment_callback,
    void                   **conn_private_data,
    void                    *private_data)
{
    struct chimera_server_smb_thread *thread = private_data;
    struct chimera_smb_conn          *conn;

    conn = chimera_smb_conn_alloc(thread);

    conn->thread   = thread;
    conn->bind     = bind;
    conn->protocol = evpl_bind_get_protocol(bind);
    conn->smbvers  = chimera_smb_conn_is_direct(conn) ? 2 : 0;
#ifdef CHIMERA_HAVE_GSSAPI
    conn->gss_flags         = 0;
    conn->gss_major         = 0;
    conn->gss_minor         = 0;
    conn->gss_output.value  = NULL;
    conn->gss_output.length = 0;
    conn->nascent_ctx       = GSS_C_NO_CONTEXT;
#endif /* ifdef CHIMERA_HAVE_GSSAPI */
    conn->ntlm_output     = NULL;
    conn->ntlm_output_len = 0;
    smb_ntlm_ctx_init(&conn->ntlm_ctx);
    memset(&conn->gssapi_ctx, 0, sizeof(conn->gssapi_ctx));
    /* SMB 3.1.1 preauth-integrity hash starts at zero for each connection. */
    memset(conn->preauth_hash, 0, sizeof(conn->preauth_hash));
    memset(conn->negotiate_preauth_hash, 0, sizeof(conn->negotiate_preauth_hash));
    conn->session_setup_in_progress = 0;
    conn->rdma_reasm_niov           = 0;
    conn->rdma_reasm_length         = 0;
    conn->rdma_reasm_total          = 0;
    conn->rdma_recv_credits         = 0;
    conn->rdma_recv_credit_target   = 0;
    conn->rdma_msgs_sent            = 0;
    conn->rdma_credit_grants        = 0;
    conn->rdma_recv_overdrafts      = 0;
    conn->rdma_send_credits         = 0;
    conn->rdma_empty_owed           = 0;
    conn->rdma_tx_head              = NULL;
    conn->rdma_tx_tail              = NULL;
    conn->rdma_tx_waits             = 0;
    /* Conns are pooled; clear per-connection negotiate state so the
    * "NEGOTIATE after NEGOTIATE" guard (MS-SMB2 3.3.5.4) does not trip on
    * a dialect inherited from a previously torn-down connection. */
    conn->dialect            = 0;
    conn->flags              = 0;
    conn->requests_completed = 0;
    conn->async_outstanding  = 0;
    conn->lsarpc_parked      = 0;
    conn->lsarpc_pending     = NULL;
    conn->credits_balance    = 0;
    /* Connection.CommandSequenceWindow starts holding exactly MessageId 0 -- the
     * one implicit credit a client may use for its first request (NEGOTIATE)
     * before any credits are granted (MS-SMB2 3.3.1.1).  Each credit granted in a
     * response extends the window (chimera_smb_grant_credits). */
    conn->seq_low  = 0;
    conn->seq_high = 1;
    memset(conn->seq_bitmap, 0, sizeof(conn->seq_bitmap));
    conn->seq_bitmap[0] = 1ULL;

    evpl_bind_get_local_address(bind, conn->local_addr, sizeof(conn->local_addr));
    evpl_bind_get_remote_address(bind, conn->remote_addr, sizeof(conn->remote_addr));

    /* Track this connection on its owning thread's active list so the
     * lease-break resume doorbell can walk it for parked CREATEs. */
    DL_APPEND2(thread->active_conns, conn, active_prev, active_next);

    *notify_callback   = chimera_smb_server_notify;
    *segment_callback  = chimera_smb_server_segment;
    *conn_private_data = conn;

} /* smb_server_accept */


/* Interval between durable-handle reconnect-grace sweeps. */
#define CHIMERA_SMB_DURABLE_SWEEP_INTERVAL_US (1 * 1000 * 1000)

static void
chimera_smb_durable_sweeper_fire(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct chimera_server_smb_thread *thread =
        container_of(timer, struct chimera_server_smb_thread, durable_sweeper);

    chimera_smb_durable_sweep(thread);
} /* chimera_smb_durable_sweeper_fire */

static void *
chimera_smb_server_thread_init(
    struct evpl               *evpl,
    struct chimera_vfs_thread *vfs_thread,
    void                      *data)
{
    struct chimera_server_smb_shared *shared = data;
    struct chimera_server_smb_thread *thread = calloc(1, sizeof(*thread));

    if (!thread) {
        return NULL;
    }

    thread->vfs_thread   = vfs_thread;
    thread->shared       = shared;
    thread->evpl         = evpl;
    thread->signing_ctx  = chimera_smb_signing_ctx_create();
    thread->encrypt_ctx  = chimera_smb_encrypt_ctx_create();
    thread->compress_ctx = chimera_smb_compress_ctx_create();

    chimera_smb_iconv_init(&thread->iconv_ctx);
    chimera_smb_notify_thread_init(thread);
    chimera_smb_lease_break_thread_init(thread);

    /* Resume doorbell: a peer thread settling a lease break rings this so this
     * thread re-scans its own connections for parked CREATEs to complete. */
    evpl_add_doorbell(evpl, &thread->lease_resume_doorbell,
                      chimera_smb_create_resume_doorbell_callback);

    /* Register in the process-global thread list so resume broadcasts reach
     * this thread. */
    evpl_mutex_lock(&shared->threads_lock);
    thread->next_thread = shared->threads;
    shared->threads     = thread;
    evpl_mutex_unlock(&shared->threads_lock);

    if (shared->config.persistent_handles) {
        evpl_add_timer(evpl, &thread->durable_sweeper,
                       chimera_smb_durable_sweeper_fire,
                       CHIMERA_SMB_DURABLE_SWEEP_INTERVAL_US);
    }

    thread->binding = evpl_listener_attach(
        evpl,
        shared->listener,
        chimera_smb_server_accept,
        thread);

    return thread;
} /* smb_server_thread_init */

static void
chimera_smb_server_thread_destroy(void *data)
{
    struct chimera_server_smb_thread  *thread = data;
    struct chimera_smb_open_file      *open_file;
    struct chimera_smb_request        *request;
    struct chimera_smb_conn           *conn;
    struct chimera_smb_compound       *compound;
    struct chimera_smb_session_handle *session_handle;
    struct chimera_server_smb_thread **tpp;
    bool                               last_thread;

    /* Unregister from the process-global thread list first so a peer thread's
     * resume broadcast can no longer ring this thread's (about-to-be-removed)
     * resume doorbell.  evpl_remove_doorbell below then runs on this thread. */
    evpl_mutex_lock(&thread->shared->threads_lock);
    for (tpp = &thread->shared->threads; *tpp; tpp = &(*tpp)->next_thread) {
        if (*tpp == thread) {
            *tpp = thread->next_thread;
            break;
        }
    }
    last_thread = thread->shared->threads == NULL;
    evpl_mutex_unlock(&thread->shared->threads_lock);

    /* libevpl closes a worker's binds before calling thread_destroy, but peer
     * workers may still have live connections.  Only the last SMB worker can
     * drain the global registry: doing it earlier frees opens still hashed in
     * a peer's tree, which that peer will walk during connection teardown.
     *
     * Release the parked handles while this last worker's vfs_thread is alive.
     * Each parked open pins a VFS open handle; leaving it referenced makes the VFS close
     * thread spin and chimera_vfs_destroy hang.  Must run before the
     * free_open_files drain below so the released opens are reclaimed. */
    if (last_thread && thread->shared->config.persistent_handles) {
        chimera_smb_durable_drain_all(thread);
    }

    while (thread->free_compounds) {
        compound = thread->free_compounds;
        LL_DELETE(thread->free_compounds, compound);
        free(compound);
    }

    while (thread->free_open_files) {
        open_file = thread->free_open_files;
        LL_DELETE(thread->free_open_files, open_file);
        free(open_file);
    }

    while (thread->free_conns) {
        conn = thread->free_conns;
        LL_DELETE(thread->free_conns, conn);
        free(conn);
    }

    while (thread->free_requests) {
        request = thread->free_requests;
        LL_DELETE(thread->free_requests, request);
        free(request);
    }

    while (thread->free_session_handles) {
        session_handle = thread->free_session_handles;
        LL_DELETE(thread->free_session_handles, session_handle);
        free(session_handle);
    }

    if (thread->shared->config.persistent_handles) {
        evpl_remove_timer(thread->evpl, &thread->durable_sweeper);
    }

    evpl_listener_detach(thread->evpl, thread->binding);
    evpl_remove_doorbell(thread->evpl, &thread->lease_resume_doorbell);
    chimera_smb_notify_thread_destroy(thread);
    chimera_smb_lease_break_thread_destroy(thread);

    chimera_smb_iconv_destroy(&thread->iconv_ctx);
    chimera_smb_signing_ctx_destroy(thread->signing_ctx);
    chimera_smb_encrypt_ctx_destroy(thread->encrypt_ctx);
    chimera_smb_compress_ctx_destroy(thread->compress_ctx);

    free(thread);
} /* smb_server_thread_destroy */


SYMBOL_EXPORT void
chimera_smb_add_share(
    void       *smb_shared,
    const char *name,
    const char *path,
    int         continuous_availability)
{
    struct chimera_server_smb_shared *shared = smb_shared;
    struct chimera_smb_share         *share  = calloc(1, sizeof(*share));

    snprintf(share->name, sizeof(share->name), "%s", name);
    snprintf(share->path, sizeof(share->path), "%s", path);
    chimera_smb_sharemode_init(&share->sharemode);

    /* A share is continuously available (and thus eligible to grant persistent
     * handles) only when the feature is enabled AND the share opts in. */
    share->continuous_availability = shared->config.persistent_handles &&
        continuous_availability;

    /* One reference for the shares list itself; each TREE_CONNECT adds its
     * own (see chimera_smb_share_release). */
    share->refcnt = 1;

    evpl_mutex_lock(&shared->shares_lock);
    LL_PREPEND(shared->shares, share);
    evpl_mutex_unlock(&shared->shares_lock);

} /* chimera_smb_add_share */

SYMBOL_EXPORT int
chimera_smb_share_set_access_based_enum(
    void       *smb_shared,
    const char *name)
{
    struct chimera_server_smb_shared *shared = smb_shared;
    struct chimera_smb_share         *cur;
    int                               rc = -1;

    evpl_mutex_lock(&shared->shares_lock);
    LL_FOREACH(shared->shares, cur)
    {
        if (strcasecmp(cur->name, name) == 0) {
            cur->access_based_enum = 1;
            rc                     = 0;
            break;
        }
    }
    evpl_mutex_unlock(&shared->shares_lock);

    return rc;
} /* chimera_smb_share_set_access_based_enum */

SYMBOL_EXPORT int
chimera_smb_share_set_encrypt_data(
    void       *smb_shared,
    const char *name)
{
    struct chimera_server_smb_shared *shared = smb_shared;
    struct chimera_smb_share         *cur;
    int                               rc = -1;

    evpl_mutex_lock(&shared->shares_lock);
    LL_FOREACH(shared->shares, cur)
    {
        if (strcasecmp(cur->name, name) == 0) {
            cur->encrypt_data         = true;
            shared->any_share_encrypt = 1;
            rc                        = 0;
            break;
        }
    }
    evpl_mutex_unlock(&shared->shares_lock);

    return rc;
} /* chimera_smb_share_set_encrypt_data */

SYMBOL_EXPORT int
chimera_smb_share_set_force_level2_oplock(
    void       *smb_shared,
    const char *name)
{
    struct chimera_server_smb_shared *shared = smb_shared;
    struct chimera_smb_share         *cur;
    int                               rc = -1;

    evpl_mutex_lock(&shared->shares_lock);
    LL_FOREACH(shared->shares, cur)
    {
        if (strcasecmp(cur->name, name) == 0) {
            cur->force_level2_oplock = true;
            rc                       = 0;
            break;
        }
    }
    evpl_mutex_unlock(&shared->shares_lock);

    return rc;
} /* chimera_smb_share_set_force_level2_oplock */

SYMBOL_EXPORT int
chimera_smb_share_set_anonymous_access(
    void       *smb_shared,
    const char *name)
{
    struct chimera_server_smb_shared *shared = smb_shared;
    struct chimera_smb_share         *cur;
    int                               rc = -1;

    evpl_mutex_lock(&shared->shares_lock);
    LL_FOREACH(shared->shares, cur)
    {
        if (strcasecmp(cur->name, name) == 0) {
            cur->anonymous_access = true;
            rc                    = 0;
            break;
        }
    }
    evpl_mutex_unlock(&shared->shares_lock);

    return rc;
} /* chimera_smb_share_set_anonymous_access */


SYMBOL_EXPORT int
chimera_smb_remove_share(
    void       *smb_shared,
    const char *name)
{
    struct chimera_server_smb_shared *shared = smb_shared;
    struct chimera_smb_share         *share;
    int                               found = 0;

    evpl_mutex_lock(&shared->shares_lock);
    LL_FOREACH(shared->shares, share)
    {
        if (strcmp(share->name, name) == 0) {
            /* Unlink first, so no further TREE_CONNECT can find it, then drop
             * the list reference OUTSIDE the lock.  The share is only actually
             * freed once the last tree connected to it has gone away: a
             * connection teardown runs asynchronously and its open files
             * release their sharemode reservations through &share->sharemode
             * on the way out, so freeing here regardless was a
             * heap-use-after-free. */
            LL_DELETE(shared->shares, share);
            found = 1;
            break;
        }
    }
    evpl_mutex_unlock(&shared->shares_lock);

    if (found) {
        chimera_smb_share_release(share);
    }

    return found ? 0 : -1;
} /* chimera_smb_remove_share */

SYMBOL_EXPORT const struct chimera_smb_share *
chimera_smb_get_share(
    void       *smb_shared,
    const char *name)
{
    struct chimera_server_smb_shared *shared = smb_shared;
    struct chimera_smb_share         *share;

    evpl_mutex_lock(&shared->shares_lock);
    LL_FOREACH(shared->shares, share)
    {
        if (strcmp(share->name, name) == 0) {
            evpl_mutex_unlock(&shared->shares_lock);
            return share;
        }
    }
    evpl_mutex_unlock(&shared->shares_lock);

    return NULL;
} /* chimera_smb_get_share */

SYMBOL_EXPORT void
chimera_smb_iterate_shares(
    void                        *smb_shared,
    chimera_smb_share_iterate_cb callback,
    void                        *data)
{
    struct chimera_server_smb_shared *shared = smb_shared;
    struct chimera_smb_share         *share;

    evpl_mutex_lock(&shared->shares_lock);
    LL_FOREACH(shared->shares, share)
    {
        if (callback(share, data) != 0) {
            break;
        }
    }
    evpl_mutex_unlock(&shared->shares_lock);
} /* chimera_smb_iterate_shares */

SYMBOL_EXPORT const char *
chimera_smb_share_get_name(const struct chimera_smb_share *share)
{
    return share->name;
} /* chimera_smb_share_get_name */

SYMBOL_EXPORT const char *
chimera_smb_share_get_path(const struct chimera_smb_share *share)
{
    return share->path;
} /* chimera_smb_share_get_path */

SYMBOL_EXPORT int
chimera_smb_share_get_anonymous_access(const struct chimera_smb_share *share)
{
    return share->anonymous_access ? 1 : 0;
} /* chimera_smb_share_get_anonymous_access */

SYMBOL_EXPORT struct chimera_server_protocol smb_protocol = {
    .init           = chimera_smb_server_init,
    .destroy        = chimera_smb_server_destroy,
    .start          = chimera_smb_server_start,
    .stop           = chimera_smb_server_stop,
    .thread_init    = chimera_smb_server_thread_init,
    .thread_destroy = chimera_smb_server_thread_destroy,
};
