// SPDX-FileCopyrightText: 2025-2027 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/export.h"
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#ifdef _WIN32
#include "common/platform.h"
#else // ifdef _WIN32
#include <unistd.h>
#endif // ifdef _WIN32
#include "common/thread.h"
#ifndef _WIN32
#include <sys/resource.h>
#endif // ifndef _WIN32

#include "evpl/evpl.h"
#include "server_internal.h"
#include "protocol.h"
#include "nfs/nfs.h"
#include "vfs/vfs.h"

struct chimera_server_config;
struct chimera_server;
struct chimera_thread;
struct prometheus_metrics;
struct chimera_vfs_user;
struct chimera_nfs_export;
struct chimera_smb_share;
struct s3_bucket;


struct chimera_server_config_smb_nic {
    char     address[80];
    uint64_t speed; /* link speed in Gbps */
    uint8_t  rdma;  /* advertise RDMA_CAPABLE and listen for SMB Direct */
    uint8_t  rss;   /* advertise RSS_CAPABLE (client-side gate only) */
};


SYMBOL_EXPORT struct chimera_server_config *
chimera_server_config_init(
    void);

SYMBOL_EXPORT void
chimera_server_config_set_tcp_flavor(
    struct chimera_server_config *config,
    enum chimera_tcp_flavor       flavor);

SYMBOL_EXPORT enum chimera_tcp_flavor
chimera_server_config_get_tcp_flavor(
    const struct chimera_server_config *config);

SYMBOL_EXPORT enum evpl_protocol_id
chimera_server_config_get_tcp_stream_protocol(
    const struct chimera_server_config *config);

/* How a listener picks the worker thread for each connection it accepts, by
 * libevpl policy name (evpl_listener_placement_name() lists them).  A protocol
 * value overrides the server-wide one; with neither set the policy is
 * CHIMERA_CONNECTION_PLACEMENT_DEFAULT.  The setters copy the name.  NULL or
 * "" unsets; an unknown name is logged and unsets.  The getters return the
 * policy in effect, never NULL. */
#define CHIMERA_CONNECTION_PLACEMENT_DEFAULT "client_balanced"

SYMBOL_EXPORT void
chimera_server_config_set_connection_placement(
    struct chimera_server_config *config,
    const char                   *name);

SYMBOL_EXPORT const char *
chimera_server_config_get_connection_placement(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_connection_placement(
    struct chimera_server_config *config,
    const char                   *name);

SYMBOL_EXPORT const char *
chimera_server_config_get_nfs_connection_placement(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_connection_placement(
    struct chimera_server_config *config,
    const char                   *name);

SYMBOL_EXPORT const char *
chimera_server_config_get_smb_connection_placement(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_s3_connection_placement(
    struct chimera_server_config *config,
    const char                   *name);

SYMBOL_EXPORT const char *
chimera_server_config_get_s3_connection_placement(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_core_threads(
    struct chimera_server_config *config,
    int                           threads);

SYMBOL_EXPORT void
chimera_server_config_set_sync_delegation(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT void
chimera_server_config_set_sync_delegation_threads(
    struct chimera_server_config *config,
    int                           threads);

SYMBOL_EXPORT void
chimera_server_config_set_async_delegation(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT void
chimera_server_config_set_async_delegation_threads(
    struct chimera_server_config *config,
    int                           threads);

SYMBOL_EXPORT void
chimera_server_config_set_smb_persistent_handles(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_smb_persistent_handles(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_directory_leases(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_smb_directory_leases(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_named_streams(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_smb_named_streams(
    const struct chimera_server_config *config);

SYMBOL_EXPORT int
chimera_server_config_get_named_streams(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_signing_required(
    struct chimera_server_config *config,
    int                           required);

SYMBOL_EXPORT int
chimera_server_config_get_smb_signing_required(
    const struct chimera_server_config *config);

/* smb_encryption modes.  The setter treats any other value as required, and
 * logs it.  "available" is last so that 0, 1 and 2 keep their meaning in the
 * integer form. */
#define CHIMERA_SMB_ENCRYPTION_OFF       0  /* not offered (per-share encrypt_data aside) */
#define CHIMERA_SMB_ENCRYPTION_ENABLED   1  /* offered; capable clients' sessions encrypt-all */
#define CHIMERA_SMB_ENCRYPTION_REQUIRED  2  /* as enabled; sessions that cannot encrypt refused */
#define CHIMERA_SMB_ENCRYPTION_AVAILABLE 3  /* offered; a client encrypts only if it chooses to */

SYMBOL_EXPORT void
chimera_server_config_set_smb_encryption(
    struct chimera_server_config *config,
    int                           mode);

SYMBOL_EXPORT int
chimera_server_config_get_smb_encryption(
    const struct chimera_server_config *config);

/* smb_encryption_ciphers: the ciphers the server may select, one bit per
 * MS-SMB2 cipher id (bit id - 1).  A cipher left out is never selected,
 * whatever the client offers.  Default: all four. */
#define CHIMERA_SMB_CIPHER_AES_128_CCM (1u << 0)
#define CHIMERA_SMB_CIPHER_AES_128_GCM (1u << 1)
#define CHIMERA_SMB_CIPHER_AES_256_CCM (1u << 2)
#define CHIMERA_SMB_CIPHER_AES_256_GCM (1u << 3)
#define CHIMERA_SMB_CIPHERS_ALL        (CHIMERA_SMB_CIPHER_AES_128_CCM | \
                                        CHIMERA_SMB_CIPHER_AES_128_GCM | \
                                        CHIMERA_SMB_CIPHER_AES_256_CCM | \
                                        CHIMERA_SMB_CIPHER_AES_256_GCM)

SYMBOL_EXPORT void
chimera_server_config_set_smb_encryption_ciphers(
    struct chimera_server_config *config,
    uint32_t                      ciphers);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_smb_encryption_ciphers(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_compression(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_smb_compression(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_leases(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_smb_leases(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_oplocks(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_smb_oplocks(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_allow_anonymous_access(
    struct chimera_server_config *config,
    int                           allow);

SYMBOL_EXPORT int
chimera_server_config_get_smb_allow_anonymous_access(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_notify_disabled(
    struct chimera_server_config *config,
    int                           disabled);

SYMBOL_EXPORT int
chimera_server_config_get_smb_notify_disabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_acl_inherited_canonicalize(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_smb_acl_inherited_canonicalize(
    const struct chimera_server_config *config);

/* Emit the POSIX mode as a modefromsid ACE on QUERY SECURITY (default off) so a
 * POSIX/CIFS-style client reads the exact mode rather than the translated
 * Windows ACL.  Used by the POSIX-over-SMB loopback. */
SYMBOL_EXPORT void
chimera_server_config_set_smb_mode_from_sid(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_smb_mode_from_sid(
    const struct chimera_server_config *config);

/* POSIX rename semantics: skip the SMB contained-open recall and destination-
 * parent share probe so a rename never fails because of open handles (POSIX
 * rename does not).  Default 0; the POSIX-over-SMB loopback enables it. */
SYMBOL_EXPORT void
chimera_server_config_set_smb_posix_rename(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_smb_posix_rename(
    const struct chimera_server_config *config);

/* Answer a replayed durable-v2 CREATE that collides with a still-deferred
 * CREATE the way Windows servers do (STATUS_ACCESS_DENIED, and no replay
 * detection while the original is deferred on a share conflict) instead of the
 * default Samba behaviour (STATUS_FILE_NOT_AVAILABLE, which clients retry).
 * The two are mutually exclusive; see the default in chimera_server_config_init. */
SYMBOL_EXPORT void
chimera_server_config_set_smb_replay_pending_windows(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_smb_replay_pending_windows(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb2_max_async_credits(
    struct chimera_server_config *config,
    int                           value);

SYMBOL_EXPORT int
chimera_server_config_get_smb2_max_async_credits(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_fs_physical_bytes_per_sector(
    struct chimera_server_config *config,
    uint32_t                      value);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_smb_fs_physical_bytes_per_sector(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_fs_sector_size_flags(
    struct chimera_server_config *config,
    uint32_t                      value);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_smb_fs_sector_size_flags(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_cache_ttl(
    struct chimera_server_config *config,
    int                           ttl);

SYMBOL_EXPORT int
chimera_server_config_get_cache_ttl(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_rcu_reclaim_threads(
    struct chimera_server_config *config,
    int                           threads);

/* Bound on how long umount waits for a mount's open handles to be dropped
 * before reporting EBUSY (milliseconds). */
SYMBOL_EXPORT void
chimera_server_config_set_umount_timeout(
    struct chimera_server_config *config,
    int                           timeout_ms);

SYMBOL_EXPORT void
chimera_server_config_set_attr_cache_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT void
chimera_server_config_set_name_cache_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT void
chimera_server_config_set_nfs4_session_slots(
    struct chimera_server_config *config,
    int                           slots);

SYMBOL_EXPORT int
chimera_server_config_get_nfs4_session_slots(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs4_delegations(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs4_delegations(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs4_drc(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs4_drc(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs3_drc(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs3_drc(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs3_nsm_persist(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs3_nsm_persist(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs3_drc_persist(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs3_drc_persist(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_nsm_name(
    struct chimera_server_config *config,
    const char                   *name);

SYMBOL_EXPORT const char *
chimera_server_config_get_nfs_nsm_name(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs3_nsm_monitor_expiry(
    struct chimera_server_config *config,
    uint32_t                      seconds);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs3_nsm_monitor_expiry(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs4_lease_time(
    struct chimera_server_config *config,
    uint32_t                      seconds);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs4_lease_time(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs4_grace_time(
    struct chimera_server_config *config,
    uint32_t                      seconds);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs4_grace_time(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs4_node_id(
    struct chimera_server_config *config,
    int                           node_id);

SYMBOL_EXPORT int
chimera_server_config_get_nfs4_node_id(
    const struct chimera_server_config *config);

/* The NFSv4 client ID allocator configuration (a JSON object as text; see
 * src/server/nfs/clientid_allocator.h).  Returns -1 if it is too long. */
SYMBOL_EXPORT int
chimera_server_config_set_nfs4_clientid_allocator(
    struct chimera_server_config *config,
    const char                   *json_text);

/* NULL when not configured. */
SYMBOL_EXPORT const char *
chimera_server_config_get_nfs4_clientid_allocator(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs4_courtesy_time(
    struct chimera_server_config *config,
    uint32_t                      seconds);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs4_courtesy_time(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_kv_module(
    struct chimera_server_config *config,
    const char                   *kv_module);

SYMBOL_EXPORT const char *
chimera_server_config_get_kv_module(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_max_open_files(
    struct chimera_server_config *config,
    int                           open_files);

SYMBOL_EXPORT int
chimera_server_config_get_external_portmap(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_external_portmap(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT void
chimera_server_config_set_portmap_hostname(
    struct chimera_server_config *config,
    const char                   *hostname);

SYMBOL_EXPORT const char *
chimera_server_config_get_portmap_hostname(
    const struct chimera_server_config *config);

/*
 * Resolve a hostname or IPv4 dotted-quad string to an IPv4 dotted-quad string.
 * Writes the result (NUL-terminated) into out_buf. out_size must be at least
 * INET_ADDRSTRLEN (16). Aborts startup with a clear error on resolution
 * failure.
 */
SYMBOL_EXPORT void
chimera_server_resolve_ipv4(
    const char *hostname,
    char       *out_buf,
    size_t      out_size);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_soft_fail_bad_req(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_soft_fail_bad_req(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_rdma(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_rdma(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_pnfs_enabled(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_pnfs_enabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT int
chimera_server_config_add_pnfs_ds(
    struct chimera_server_config *config,
    const char                   *netid,
    const char                   *uaddr,
    const char                   *rdma_uaddr,
    const char                   *backing_path,
    int                           version,
    int                           minorversion);

/* After mounts are established, resolve each pNFS data server's backing root
 * (its nfs-mounted export directory) into the device table so the MDS can
 * create backing files there.  Returns 0 on success. */
SYMBOL_EXPORT int
chimera_server_pnfs_resolve(
    struct chimera_server *server);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_s3_port(
    struct chimera_server_config *config,
    int                           port);

/* Identity an S3 access key acts as when its configuration binds it to no
 * user: nobody/nogroup, the conventional unprivileged pair.  An unbound key
 * must not inherit privilege by omission. */
#define CHIMERA_S3_ANON_UID 65534
#define CHIMERA_S3_ANON_GID 65534

SYMBOL_EXPORT void
chimera_server_config_set_s3_anon_ids(
    struct chimera_server_config *config,
    uint32_t                      uid,
    uint32_t                      gid);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_s3_anon_uid(
    const struct chimera_server_config *config);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_s3_anon_gid(
    const struct chimera_server_config *config);

SYMBOL_EXPORT int
chimera_server_config_get_s3_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_smb_port(
    const struct chimera_server_config *config);

/* Protocols are opt-in: each serves only when its config explicitly enables
 * it (default off).  The corresponding port settings above keep the customary
 * defaults and matter only once the protocol is enabled. */
SYMBOL_EXPORT void
chimera_server_config_set_nfs_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_enabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_smb_enabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_s3_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_s3_enabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_fuse_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_fuse_enabled(
    const struct chimera_server_config *config);

/* Carry FUSE requests over io_uring when the kernel offers it (default on);
 * off keeps every mount on plain /dev/fuse reads. */
SYMBOL_EXPORT void
chimera_server_config_set_fuse_io_uring(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_fuse_io_uring(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_data_server(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_data_server(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs3_disabled(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs3_disabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_server_scope(
    struct chimera_server_config *config,
    uint64_t                      scope);

/* RFC 8881 caps the server scope and the owner major ID at 1024 opaque bytes. */
#ifndef CHIMERA_NFS_IDENTITY_MAX
#define CHIMERA_NFS_IDENTITY_MAX 1024
#endif // ifndef CHIMERA_NFS_IDENTITY_MAX

/* Set the scope from raw bytes (len 1..CHIMERA_NFS_IDENTITY_MAX).  The u64
 * form above stores the value as 8 little-endian bytes. */
SYMBOL_EXPORT int
chimera_server_config_set_nfs_server_scope_bytes(
    struct chimera_server_config *config,
    const void                   *data,
    uint32_t                      len);

/* Returns the configured scope length (0 = unset: derive from machine ID) and
 * points *data at the bytes. */
SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs_server_scope(
    const struct chimera_server_config *config,
    const uint8_t                     **data);

/* Owner major ID override.  Independent of the scope and of the node ID. */
SYMBOL_EXPORT void
chimera_server_config_set_nfs_owner_major(
    struct chimera_server_config *config,
    uint64_t                      major);

SYMBOL_EXPORT int
chimera_server_config_set_nfs_owner_major_bytes(
    struct chimera_server_config *config,
    const void                   *data,
    uint32_t                      len);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs_owner_major(
    const struct chimera_server_config *config,
    const uint8_t                     **data);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_rdma_hostname(
    struct chimera_server_config *config,
    const char                   *hostname);

SYMBOL_EXPORT const char *
chimera_server_config_get_nfs_rdma_hostname(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_rdma_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_rdma_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_tcp_rdma_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_tcp_rdma_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_lockmgr_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_lockmgr_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_nsm_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_nsm_port(
    const struct chimera_server_config *config);

/* The MOUNT and portmap service numbers (default 20048 / 111).  Configurable
 * so two NFS servers can share one address space -- the in-process pNFS proxy
 * suite runs a metadata server and the proxy in front of it in one test
 * process, and the second server to bind a well-known number would abort. */
SYMBOL_EXPORT void
chimera_server_config_set_nfs_mount_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_mount_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_portmap_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_portmap_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_state_dir(
    struct chimera_server_config *config,
    const char                   *dir);

SYMBOL_EXPORT const char *
chimera_server_config_get_state_dir(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_add_module(
    struct chimera_server_config *config,
    const char                   *module_name,
    const char                   *module_path,
    const char                   *config_data);

SYMBOL_EXPORT void
chimera_server_config_set_metrics_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT void
chimera_server_config_set_rest_http_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_rest_http_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_rest_hostname(
    struct chimera_server_config *config,
    const char                   *hostname);

SYMBOL_EXPORT const char *
chimera_server_config_get_rest_hostname(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_rest_https_port(
    struct chimera_server_config *config,
    int                           port);

SYMBOL_EXPORT int
chimera_server_config_get_rest_https_port(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_rest_debug_fsops(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_rest_debug_fsops(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_rest_auth_enabled(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_rest_auth_enabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_rest_ssl_cert(
    struct chimera_server_config *config,
    const char                   *cert_path);

SYMBOL_EXPORT const char *
chimera_server_config_get_rest_ssl_cert(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_rest_ssl_key(
    struct chimera_server_config *config,
    const char                   *key_path);

SYMBOL_EXPORT const char *
chimera_server_config_get_rest_ssl_key(
    const struct chimera_server_config *config);

SYMBOL_EXPORT int
chimera_server_config_get_smb_num_dialects(
    const struct chimera_server_config *config);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_smb_dialects(
    const struct chimera_server_config *config,
    int                                 index);

SYMBOL_EXPORT void
chimera_server_config_set_smb_min_dialect(
    struct chimera_server_config *config,
    uint32_t                      min_dialect);

SYMBOL_EXPORT int
chimera_server_config_get_smb_num_nic_info(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_nic_info(
    struct chimera_server_config               *config,
    int                                         num_nic_info,
    const struct chimera_server_config_smb_nic *smb_nic_info);

SYMBOL_EXPORT const struct chimera_server_config_smb_nic *
chimera_server_config_get_smb_nic_info(
    const struct chimera_server_config *config,
    int                                 index);

SYMBOL_EXPORT void
chimera_server_config_set_anonuid(
    struct chimera_server_config *config,
    uint32_t                      anonuid);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_anonuid(
    const struct chimera_server_config *config);

/* Concurrent NFS export count cap (default CHIMERA_NFS_MAX_EXPORTS_DEFAULT).
 * Bounds how many exports may exist at once; the export id space
 * (1..CHIMERA_NFS_EXPORT_ID_MAX) is fixed by the wire format and unaffected.
 * Values outside 1..CHIMERA_NFS_EXPORT_ID_MAX are clamped into range with an
 * error logged (0 would reject every create; a larger cap could never be
 * reached, ids being unique per export). */
SYMBOL_EXPORT void
chimera_server_config_set_nfs_max_exports(
    struct chimera_server_config *config,
    uint32_t                      nfs_max_exports);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs_max_exports(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_principal_map_only(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_principal_map_only(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_anongid(
    struct chimera_server_config *config,
    uint32_t                      anongid);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_anongid(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_fh_sign(
    struct chimera_server_config *config,
    int                           enable);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_fh_sign(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_fh_key(
    struct chimera_server_config *config,
    const char                   *hexkey);

SYMBOL_EXPORT const char *
chimera_server_config_get_nfs_fh_key(
    const struct chimera_server_config *config);

static void
chimera_server_thread_wake(
    struct evpl       *evpl,
    struct evpl_timer *timer);

SYMBOL_EXPORT int
chimera_server_mount(
    struct chimera_server *server,
    const char            *mount_path,
    const char            *module_name,
    const char            *module_path,
    const char            *options);

/* Create a named filesystem inside a CAP_MKFS module (memfs, diskfs, cairn).
 * Returns 0 on success or a chimera_vfs_error (EEXIST if the name is taken,
 * ENOTSUP if the module has no filesystem support). */
SYMBOL_EXPORT int
chimera_server_mkfs(
    struct chimera_server *server,
    const char            *module_name,
    const char            *fsname,
    const char            *options);

/* Remove a named filesystem.  Returns 0 on success or a chimera_vfs_error
 * (EBUSY while the filesystem still has active mounts). */
SYMBOL_EXPORT int
chimera_server_rmfs(
    struct chimera_server *server,
    const char            *module_name,
    const char            *fsname);

/* Ensure module_path exists inside module_name (creating intermediate dirs with
 * the given mode, owner 0/0) before it is mounted -- backs the "create" mount
 * option.  Returns 0 on success, -1 if any component could not be created. */
SYMBOL_EXPORT int
chimera_server_mkpath(
    struct chimera_server *server,
    const char            *module_name,
    const char            *module_path,
    uint32_t               mode);

/* Seed the symbolic-link fixtures the WPTS MS-SMB2 CreateClose symlink cases
 * expect to pre-exist on a memfs-backed share (a directory holding an in-path
 * link, plus a dangling root-level link).  A test-harness aid -- the server
 * never resolves these links (it returns STATUS_STOPPED_ON_SYMLINK).  Returns
 * 0 on success, -1 otherwise. */
SYMBOL_EXPORT int
chimera_server_seed_symlinks(
    struct chimera_server *server,
    const char            *module_name,
    const char            *module_path);

/* Seed the fixtures the WPTS MS-FSA suite expects to pre-exist on a memfs-backed
 * share: a directory (ExistingFolder) and a regular file (ExistingFile.txt).  A
 * test-harness aid.  Returns 0 on success, -1 otherwise. */
SYMBOL_EXPORT int
chimera_server_seed_fsa(
    struct chimera_server *server,
    const char            *module_name,
    const char            *module_path);

SYMBOL_EXPORT int
chimera_server_unmount(
    struct chimera_server *server,
    const char            *mount_path);

/* Query share/export/bucket references without a VFS thread context or RCU
 * reader registration. */
SYMBOL_EXPORT int
chimera_server_mount_in_use(
    struct chimera_server *server,
    const char            *mount_path);

typedef int (*chimera_server_mount_iterate_cb)(
    const char *mount_path,
    const char *module_name,
    const char *module_path,
    const char *options,
    void       *data);

/* Enumerate a snapshot of the mount metadata. Callback strings are valid for
 * that callback only; returning nonzero stops enumeration. The callback runs
 * without the mount-table lock and may call server APIs. No VFS thread context
 * or RCU reader registration is required. */
SYMBOL_EXPORT void
chimera_server_iterate_mounts(
    struct chimera_server          *server,
    chimera_server_mount_iterate_cb callback,
    void                           *data);

SYMBOL_EXPORT int
chimera_server_create_bucket(
    struct chimera_server *server,
    const char            *bucket_name,
    const char            *bucket_path);

SYMBOL_EXPORT int
chimera_server_set_s3_bucket_root(
    struct chimera_server *server,
    const char            *bucket_root_path);

SYMBOL_EXPORT int
chimera_server_create_share(
    struct chimera_server *server,
    const char            *share_name,
    const char            *share_path,
    int                    continuous_availability);

/* Register a FUSE mountpoint (Linux only; the kernel mount happens at server
 * start).  Returns -1 when FUSE is disabled or unsupported on this build. */
SYMBOL_EXPORT int
chimera_server_create_fuse_mount(
    struct chimera_server *server,
    const char            *mountpoint,
    const char            *path,
    const char            *options);

/* Serve a FUSE session over a caller-supplied descriptor rather than a real
 * kernel mount (see chimera_fuse_add_synthetic_mount).  Test-only. */
SYMBOL_EXPORT int
chimera_server_create_fuse_synthetic_mount(
    struct chimera_server *server,
    const char            *path,
    int                    fd);

SYMBOL_EXPORT int
chimera_server_share_set_access_based_enum(
    struct chimera_server *server,
    const char            *share_name);

SYMBOL_EXPORT int
chimera_server_share_set_encrypt_data(
    struct chimera_server *server,
    const char            *share_name);

SYMBOL_EXPORT int
chimera_server_share_set_force_level2_oplock(
    struct chimera_server *server,
    const char            *share_name);

/* Let an anonymous (null-session) SMB logon TREE_CONNECT to this share.  A
 * share refuses it by default with STATUS_ACCESS_DENIED.  IPC$ is not a
 * configured share and is always open to it. */
SYMBOL_EXPORT int
chimera_server_share_set_anonymous_access(
    struct chimera_server *server,
    const char            *share_name);

/*
 * Create an NFS export.  export_id pins the stable id embedded in wire file
 * handles (1..CHIMERA_NFS_EXPORT_ID_MAX); 0 auto-assigns the next free id.
 * opts (may be NULL) applies per-export settings atomically at creation, so
 * the export is never live half-configured; see struct chimera_nfs_export_opts
 * in nfs/nfs.h.  Returns 0 on success, -EINVAL for an out-of-range id,
 * -EEXIST if an export with the same name exists, -EADDRINUSE if the id is
 * already in use, -ENOSPC if the configured export limit (nfs_max_exports)
 * is reached, -ENOMEM on allocation failure, -1 if the NFS protocol is not
 * initialized.
 */
SYMBOL_EXPORT int
chimera_server_create_export(
    struct chimera_server                *server,
    const char                           *share_name,
    const char                           *share_path,
    uint32_t                              export_id,
    const struct chimera_nfs_export_opts *opts);

/* Per-session state report: returns 0 and fills the lifecycle state name and
 * the admitted-compound count if the session exists, -1 otherwise.  For
 * tests and diagnostics. */
SYMBOL_EXPORT int
chimera_nfs4_session_dump_lookup(
    struct chimera_server *server,
    const uint8_t         *sessionid,
    const char           **state,
    uint32_t              *admitted);

/* Per-session association report: returns 0 and fills the number of FORE,
 * BACK and BOTH associations and, for each association (up to max, in
 * conn_sessions), the number of sessions its connection is associated with;
 * *nconn is the number of associations.  Returns -1 if the session does not
 * exist.  For tests and diagnostics. */
SYMBOL_EXPORT int
chimera_nfs4_session_dump_assocs(
    struct chimera_server *server,
    const uint8_t         *sessionid,
    uint32_t              *fore,
    uint32_t              *back,
    uint32_t              *both,
    uint32_t              *conn_sessions,
    uint32_t               max,
    uint32_t              *nconn);

SYMBOL_EXPORT int
chimera_server_export_set_options(
    struct chimera_server *server,
    const char            *name,
    uint32_t               access,
    uint32_t               squash,
    uint32_t               anonuid,
    uint32_t               anongid);

SYMBOL_EXPORT int
chimera_server_export_set_sec(
    struct chimera_server *server,
    const char            *name,
    uint32_t               sec_allowed);

SYMBOL_EXPORT struct chimera_server *
chimera_server_init(
    const struct chimera_server_config *config,
    struct prometheus_metrics          *metrics);

SYMBOL_EXPORT void
chimera_server_start(
    struct chimera_server *server);

SYMBOL_EXPORT void
chimera_server_destroy(
    struct chimera_server *server);

SYMBOL_EXPORT int
chimera_server_add_user(
    struct chimera_server *server,
    const char            *username,
    const char            *password,
    const char            *smbpasswd,
    const char            *sid,
    uint32_t               uid,
    uint32_t               gid,
    uint32_t               ngids,
    const uint32_t        *gids,
    int                    pinned);

SYMBOL_EXPORT int
chimera_server_remove_user(
    struct chimera_server *server,
    const char            *username);

/* A group the server knows natively, with the SID a native-SID backend stores
 * for it.  Mirrors chimera_server_add_user for the group half of an identity;
 * the same pinning rules apply. */
SYMBOL_EXPORT int
chimera_server_add_group(
    struct chimera_server *server,
    const char            *groupname,
    const char            *sid,
    uint32_t               gid,
    int                    pinned);

SYMBOL_EXPORT int
chimera_server_remove_group(
    struct chimera_server *server,
    const char            *groupname);

SYMBOL_EXPORT const struct chimera_vfs_user *
chimera_server_get_user(
    struct chimera_server *server,
    const char            *username);

typedef int (*chimera_server_user_iterate_cb)(
    const struct chimera_vfs_user *user,
    void                          *data);

SYMBOL_EXPORT void
chimera_server_iterate_users(
    struct chimera_server         *server,
    chimera_server_user_iterate_cb callback,
    void                          *data);

SYMBOL_EXPORT int
chimera_server_remove_export(
    struct chimera_server *server,
    const char            *name);

SYMBOL_EXPORT const struct chimera_nfs_export *
chimera_server_get_export(
    struct chimera_server *server,
    const char            *name);

typedef int (*chimera_server_export_iterate_cb)(
    const struct chimera_nfs_export *export,
    void *data);

SYMBOL_EXPORT void
chimera_server_iterate_exports(
    struct chimera_server           *server,
    chimera_server_export_iterate_cb callback,
    void                            *data);

SYMBOL_EXPORT int
chimera_server_remove_share(
    struct chimera_server *server,
    const char            *name);

SYMBOL_EXPORT const struct chimera_smb_share *
chimera_server_get_share(
    struct chimera_server *server,
    const char            *name);

typedef int (*chimera_server_share_iterate_cb)(
    const struct chimera_smb_share *share,
    void                           *data);

SYMBOL_EXPORT void
chimera_server_iterate_shares(
    struct chimera_server          *server,
    chimera_server_share_iterate_cb callback,
    void                           *data);

SYMBOL_EXPORT int
chimera_server_remove_bucket(
    struct chimera_server *server,
    const char            *name);

SYMBOL_EXPORT const struct s3_bucket *
chimera_server_get_bucket(
    struct chimera_server *server,
    const char            *name);

SYMBOL_EXPORT void
chimera_server_release_bucket(
    struct chimera_server *server);

typedef int (*chimera_server_bucket_iterate_cb)(
    const struct s3_bucket *bucket,
    void                   *data);

SYMBOL_EXPORT void
chimera_server_iterate_buckets(
    struct chimera_server           *server,
    chimera_server_bucket_iterate_cb callback,
    void                            *data);

SYMBOL_EXPORT struct chimera_vfs *
chimera_server_get_vfs(
    struct chimera_server *server);

SYMBOL_EXPORT int
chimera_server_add_s3_cred(
    struct chimera_server *server,
    const char            *access_key,
    const char            *secret_key,
    const char            *username,
    const char            *canon_id,
    const char            *display_name,
    int                    pinned);

SYMBOL_EXPORT int
chimera_server_remove_s3_cred(
    struct chimera_server *server,
    const char            *access_key);

/* Advance the S3 credential cache's synthetic clock and sweep expired
 * credentials synchronously (test instrumentation; see
 * chimera_s3_advance_cred_clock). */
SYMBOL_EXPORT void
chimera_server_advance_s3_cred_clock(
    struct chimera_server *server,
    int64_t                seconds);

SYMBOL_EXPORT void
chimera_server_config_set_smb_winbind_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_smb_winbind_enabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_winbind_domain(
    struct chimera_server_config *config,
    const char                   *domain);

SYMBOL_EXPORT const char *
chimera_server_config_get_smb_winbind_domain(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_kerberos_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_smb_kerberos_enabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_smb_kerberos_keytab(
    struct chimera_server_config *config,
    const char                   *keytab);

SYMBOL_EXPORT const char *
chimera_server_config_get_smb_kerberos_keytab(
    const struct chimera_server_config *config);

/* Serve an authenticated Kerberos principal as uid/gid 65534 when no identity
 * source can map it (winbind off).  Off by default: a winbind-less Kerberos
 * logon is then refused.  Ignored when winbind is enabled. */
SYMBOL_EXPORT void
chimera_server_config_set_smb_kerberos_anonymous_fallback(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_smb_kerberos_anonymous_fallback(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_kerberos_enabled(
    struct chimera_server_config *config,
    int                           enabled);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_kerberos_enabled(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_kerberos_keytab(
    struct chimera_server_config *config,
    const char                   *keytab);

SYMBOL_EXPORT const char *
chimera_server_config_get_nfs_kerberos_keytab(
    const struct chimera_server_config *config);

/*
 * Bounds on the server's table of established Kerberos contexts.  A context
 * is reaped when its ticket expires or after `idle_s` seconds without a
 * request; `max` caps the table (default 3600 s and 65536 contexts).
 */
SYMBOL_EXPORT void
chimera_server_config_set_nfs_kerberos_context_idle_s(
    struct chimera_server_config *config,
    uint32_t                      seconds);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs_kerberos_context_idle_s(
    const struct chimera_server_config *config);

SYMBOL_EXPORT void
chimera_server_config_set_nfs_kerberos_context_max(
    struct chimera_server_config *config,
    uint32_t                      max_contexts);

SYMBOL_EXPORT uint32_t
chimera_server_config_get_nfs_kerberos_context_max(
    const struct chimera_server_config *config);

/*
 * The static principal map: an authenticated Kerberos principal and the UNIX
 * identity it stands for.  Consulted before nsswitch, which stays the
 * fallback.  See the struct comment in server.c for why an explicit map
 * exists at all.
 */
SYMBOL_EXPORT int
chimera_server_config_add_nfs_principal_map(
    struct chimera_server_config *config,
    const char                   *principal,
    uint32_t                      uid,
    uint32_t                      gid,
    uint32_t                      num_gids,
    const uint32_t               *gids);

SYMBOL_EXPORT int
chimera_server_config_get_nfs_principal_map_count(
    const struct chimera_server_config *config);

/* Returns the principal, or NULL when index is out of range. */
SYMBOL_EXPORT const char *
chimera_server_config_get_nfs_principal_map_entry(
    const struct chimera_server_config *config,
    int                                 index,
    uint32_t                           *uid,
    uint32_t                           *gid,
    uint32_t                           *num_gids,
    const uint32_t                    **gids);

SYMBOL_EXPORT void
chimera_server_config_set_smb_kerberos_realm(
    struct chimera_server_config *config,
    const char                   *realm);

SYMBOL_EXPORT const char *
chimera_server_config_get_smb_kerberos_realm(
    const struct chimera_server_config *config);
