// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once
#include <stdint.h>
#include "common/export.h"

#ifdef CHIMERA_NFS_BUILD
#define CHIMERA_NFS_DATA                CHIMERA_DATA_EXPORT
#else // ifdef CHIMERA_NFS_BUILD
#define CHIMERA_NFS_DATA                CHIMERA_DATA_IMPORT
#endif // ifdef CHIMERA_NFS_BUILD

extern CHIMERA_NFS_DATA struct chimera_server_protocol nfs_protocol;

struct chimera_nfs_export;

/*
 * Largest single READ or WRITE payload the NFS server serves, and the framing
 * that rides with it inside one RPC message.
 *
 * Declared here rather than beside the protocol code because the daemon has to
 * turn it into libevpl's RPC2 message ceiling: one payload plus its framing
 * must fit a single message, and a message must fit a single iovec buffer.
 * The chain matters under RPCSEC_GSS privacy, where a sealed call is one
 * opaque that gss_unwrap needs contiguous -- so a transfer size that outgrows
 * a message does not degrade, it fails to unseal.  Stating both numbers in one
 * place is what lets evpl_init refuse such a configuration instead of leaving
 * it to be discovered at that size, under that flavor.
 */
#define CHIMERA_NFS_MAX_XFER            (1024 * 1024)

/* RPC and record-marking headers, the RPCSEC_GSS credential and verifier, and
 * the header/confounder/padding/trailer a krb5p seal adds.  Loose: it only
 * sizes a ceiling, and being generous costs nothing. */
#define CHIMERA_NFS_RPC_OVERHEAD        (64 * 1024)

/* RFC 8881 caps the NFSv4.1 server scope and owner major ID at 1024 bytes.
 * Also defined in server.h; the definitions are identical. */
#ifndef CHIMERA_NFS_IDENTITY_MAX
#define CHIMERA_NFS_IDENTITY_MAX        1024
#endif // ifndef CHIMERA_NFS_IDENTITY_MAX

/*
 * Per-export access-control constants (see struct chimera_nfs_export).
 * Declared here so the daemon JSON config parser can translate user-supplied
 * access strings into these values.
 */
#define CHIMERA_NFS_EXPORT_ACCESS_RO    0x00000001u
#define CHIMERA_NFS_EXPORT_ACCESS_RW    0x00000002u

#define CHIMERA_NFS_SQUASH_NONE         0u /* no_root_squash (default): pass through   */
#define CHIMERA_NFS_SQUASH_ROOT         1u /* root_squash: uid 0 -> anon                */
#define CHIMERA_NFS_SQUASH_ALL          2u /* all_squash: every caller -> anon          */

/*
 * Per-export allowed RPC security flavors, as a bitmask.  sec_allowed == 0
 * permits any flavor (the historical pass-through default); a non-zero mask
 * restricts the export to exactly those flavors (others -> NFS4ERR_WRONGSEC).
 * krb5/krb5i/krb5p all ride RPCSEC_GSS, distinguished by the GSS service.
 */
#define CHIMERA_NFS_SEC_SYS             0x01u /* AUTH_SYS (and AUTH_NONE)         */
#define CHIMERA_NFS_SEC_KRB5            0x02u /* RPCSEC_GSS, service = none       */
#define CHIMERA_NFS_SEC_KRB5I           0x04u /* RPCSEC_GSS, service = integrity  */
#define CHIMERA_NFS_SEC_KRB5P           0x08u /* RPCSEC_GSS, service = privacy    */
#define CHIMERA_NFS_SEC_ALL \
        (CHIMERA_NFS_SEC_SYS | CHIMERA_NFS_SEC_KRB5 | \
         CHIMERA_NFS_SEC_KRB5I | CHIMERA_NFS_SEC_KRB5P)

/*
 * Largest export id an operator may assign.  Ids are embedded in wire file
 * handles as a 16-bit field, so the id space is the full uint16_t range with
 * id 0 reserved as invalid/pseudo-root.  The id space is distinct from the
 * concurrent-export count cap (server.protocols.nfs.max_exports, default
 * CHIMERA_NFS_MAX_EXPORTS_DEFAULT): any id in 1..65535 may be pinned
 * regardless of how many exports the cap allows to exist at once.
 */
#define CHIMERA_NFS_EXPORT_ID_MAX       65535u

/* Default concurrent-export count cap (server.protocols.nfs.max_exports). */
#define CHIMERA_NFS_MAX_EXPORTS_DEFAULT 4096u

/* Longest acceptor name an export may name, NUL included. */
#define CHIMERA_NFS_ACCEPTOR_MAX        256

/*
 * Optional per-export settings applied atomically at creation time, so an
 * export is never visible to NFS request threads half-configured (an export
 * published with defaults and tightened afterward would be briefly rw and
 * unsquashed).  Each field is applied only when its has_ flag is set; a NULL
 * pointer or zeroed struct leaves every field at its default (rw, no
 * squashing, configured global anon ids, any security flavor).
 */
struct chimera_nfs_export_opts {
    unsigned    has_access  : 1;
    unsigned    has_squash  : 1;
    unsigned    has_anonuid : 1;
    unsigned    has_anongid : 1;
    unsigned    has_sec     : 1;
    unsigned    has_acceptor : 1;
    uint32_t    access;    /* CHIMERA_NFS_EXPORT_ACCESS_* */
    uint32_t    squash;    /* CHIMERA_NFS_SQUASH_*        */
    uint32_t    anonuid;
    uint32_t    anongid;
    uint32_t    sec_allowed; /* CHIMERA_NFS_SEC_* bitmask   */
    /* Server principal a caller's RPCSEC_GSS context must have been accepted
     * by (the name the mechanism reports for the accepting side).  NULL or
     * "" means any; a request under another acceptor, or not under
     * RPCSEC_GSS, is refused.  With an acceptor, sec_allowed may not include
     * CHIMERA_NFS_SEC_SYS, and 0 means the three Kerberos flavors. */
    const char *acceptor;
};

/**
 * @brief Tests whether an export name is reachable over NFSv4.
 *
 * A name must be a single path component with at most one leading slash
 * ("/share" or "share"), or the root export "/".  Chimera builds no
 * intermediate pseudo-fs nodes, so a nested name such as "/a/b" would be
 * created but unmountable: the pseudo-root has no "a" to LOOKUP and skips
 * the entry when listing (RFC 7530 section 7.7).
 *
 * chimera_nfs_add_export() applies this itself; callers that want to report
 * a bad name in their own terms (the REST API answers 400) can test first.
 *
 * @param name Export name to test (NULL is invalid).
 * @return Non-zero if the name is usable as an export name, 0 otherwise.
 */
SYMBOL_EXPORT int
chimera_nfs_export_name_valid(
    const char *name);


/**
 * @brief Adds a new NFS export to the shared context.
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @param name       Name of the export.
 * @param path       Filesystem path for the export.
 * @param export_id  Explicit export id (1..CHIMERA_NFS_EXPORT_ID_MAX), or 0
 *                   to auto-assign the next free id.  The id is embedded in
 *                   wire file handles, so clustered servers exporting the
 *                   same directory must pin identical ids.
 * @param opts       Optional per-export settings (may be NULL); see
 *                   struct chimera_nfs_export_opts.
 * @return 0 on success, -EINVAL if export_id is out of range or the name is
 *         not a single path component (see chimera_nfs_export_name_valid()),
 *         -EEXIST if an export with the same name exists, -EADDRINUSE if the
 *         id is already in use, -ENOSPC if the configured export limit
 *         (server.protocols.nfs.max_exports) is reached, -ENOMEM on
 *         allocation failure.
 */
SYMBOL_EXPORT int chimera_nfs_add_export(
    void                                 *nfs_shared,
    const char                           *name,
    const char                           *path,
    uint32_t                              export_id,
    const struct chimera_nfs_export_opts *opts);


/**
 * @brief Removes an NFS export from the shared context.
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @param name       Name of the export to remove.
 * @return 0 on success, negative value on error.
 */
SYMBOL_EXPORT int
chimera_nfs_remove_export(
    void       *nfs_shared,
    const char *name);


/**
 * @brief Returns the number of NFS exports in the shared context.
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @return Number of exports.
 */
SYMBOL_EXPORT int
chimera_nfs_export_count(
    void *nfs_shared);


/**
 * @brief Retrieves the full filesystem path for a given NFS export path.
 *        This function is used to resolve the export path during NFS mount operations.
 *        The function will search for the longest matching export path prefix and return the corresponding full path.
 * @param nfs_shared    Pointer to the NFS shared context.
 * @param path          The export path to resolve (not necessarily null-terminated).
 * @param path_len      Length of the export path.
 * @param out_full_path Output pointer to receive the allocated full path string. The caller is responsible for freeing this string.
 * @param out_export    Optional output (may be NULL) receiving the matched export.
 * @return 0 on success, non-zero if the export was not found or an error occurred.
 */
SYMBOL_EXPORT int
chimera_nfs_find_export_path(
    void                             *nfs_shared,
    const char                       *path,
    uint32_t                          path_len,
    char                            **out_full_path,
    const struct chimera_nfs_export **out_export);


/**
 * @brief Retrieves an NFS export by name.
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @param name       Name of the export.
 * @return Pointer to the export if found, NULL otherwise.
 */
SYMBOL_EXPORT const struct chimera_nfs_export *
chimera_nfs_get_export(
    void       *nfs_shared,
    const char *name);


/**
 * @brief Copies an NFS export by name into caller-owned storage.
 *
 * Unlike chimera_nfs_get_export, the snapshot stays valid after a concurrent
 * export removal frees the live record, so it is safe to use across
 * asynchronous work.
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @param name       Name of the export.
 * @param out        Receives a by-value copy of the export.
 * @return 0 on success, -1 if no export has that name.
 */
SYMBOL_EXPORT int
chimera_nfs_get_export_copy(
    void                      *nfs_shared,
    const char                *name,
    struct chimera_nfs_export *out);


/**
 * @brief Copies the NFS export whose name is the given single path component.
 *
 * Matches export names by their single component with any leading slashes
 * ignored ("/backup" matches the component "backup").  Exports whose names are
 * not a single non-empty component -- including the root ("/") export -- never
 * match.  Used to resolve junction entries in the NFSv4 namespace root.
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @param name       Component name (not NUL-terminated).
 * @param name_len   Length of the component name.
 * @param out        Receives a by-value copy of the export.
 * @return 0 on success, -1 if no export matches the component.
 */
SYMBOL_EXPORT int
chimera_nfs_get_export_by_component(
    void                      *nfs_shared,
    const char                *name,
    uint32_t                   name_len,
    struct chimera_nfs_export *out);


/**
 * @brief Callback type for iterating over NFS exports.
 *
 * @param export Pointer to the current export.
 * @param data   User data pointer.
 * @return Implementation-defined.
 */
typedef int (*chimera_nfs_export_iterate_cb)(
    const struct chimera_nfs_export *export,
    void *data);


/**
 * @brief Iterates over all NFS exports, invoking a callback for each.
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @param callback   Callback function to invoke for each export.
 * @param data       User data pointer passed to the callback.
 */
SYMBOL_EXPORT void
chimera_nfs_iterate_exports(
    void                         *nfs_shared,
    chimera_nfs_export_iterate_cb callback,
    void                         *data);


/**
 * @brief Returns the name of the specified NFS export.
 *
 * @param export Pointer to the export.
 * @return Name of the export.
 */
SYMBOL_EXPORT const char *
chimera_nfs_export_get_name(
    const struct chimera_nfs_export *export);


/**
 * @brief Returns the path of the specified NFS export.
 *
 * @param export Pointer to the export.
 * @return Path of the export.
 */
SYMBOL_EXPORT const char *
chimera_nfs_export_get_path(
    const struct chimera_nfs_export *export);

/**
 * @brief Sets per-export options (RO/RW access mode, squash, anon uid/gid).
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @param name       Name of the export.
 * @param access     CHIMERA_NFS_EXPORT_ACCESS_* bitmask.
 * @param squash     CHIMERA_NFS_SQUASH_* policy.
 * @param anonuid    Anonymous uid squashed callers are mapped to.
 * @param anongid    Anonymous gid squashed callers are mapped to.
 * @return 0 on success, -1 if no export with that name exists.
 */
SYMBOL_EXPORT int
chimera_nfs_export_set_options(
    void       *nfs_shared,
    const char *name,
    uint32_t    access,
    uint32_t    squash,
    uint32_t    anonuid,
    uint32_t    anongid);

/**
 * @brief Sets the security flavors an export permits.
 *
 * @param nfs_shared  Pointer to the NFS shared context.
 * @param name        Name of the export.
 * @param sec_allowed CHIMERA_NFS_SEC_* bitmask; 0 permits any flavor, or the
 *                    three Kerberos flavors on an export with an acceptor.
 * @return 0 on success, -1 if no export with that name exists, -EINVAL for
 *         CHIMERA_NFS_SEC_SYS on an export with an acceptor.
 */
SYMBOL_EXPORT int
chimera_nfs_export_set_sec(
    void       *nfs_shared,
    const char *name,
    uint32_t    sec_allowed);

/**
 * @brief Retrieves an NFS export by its stable id (as embedded in file handles).
 *
 * @param nfs_shared Pointer to the NFS shared context.
 * @param id         Export id (1-based; 0 is invalid).
 * @return Pointer to the export if found, NULL otherwise.
 */
SYMBOL_EXPORT const struct chimera_nfs_export *
chimera_nfs_get_export_by_id(
    void    *nfs_shared,
    uint16_t id);

/**
 * @brief Per-export attribute accessors.
 */
SYMBOL_EXPORT uint16_t
chimera_nfs_export_get_id(
    const struct chimera_nfs_export *export);

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_access(
    const struct chimera_nfs_export *export);

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_squash(
    const struct chimera_nfs_export *export);

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_anonuid(
    const struct chimera_nfs_export *export);

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_anongid(
    const struct chimera_nfs_export *export);

SYMBOL_EXPORT uint32_t
chimera_nfs_export_get_sec(
    const struct chimera_nfs_export *export);

/* Per-session state report for a running server: nfs_shared is the NFS
 * protocol's shared context.  Returns 0 and fills the lifecycle state name
 * (HYDRATING, ACTIVE, RETIRING, RECLAIMABLE) and the admitted-compound count if the session
 * exists, -1 otherwise. */
SYMBOL_EXPORT int
chimera_nfs_session_dump_lookup(
    void          *nfs_shared,
    const uint8_t *sessionid,
    const char   **state,
    uint32_t      *admitted);

/* The export's acceptor, "" when it has none. */
SYMBOL_EXPORT const char *
chimera_nfs_export_get_acceptor(
    const struct chimera_nfs_export *export);

/* Per-session association report: the counts of FORE, BACK and BOTH
 * associations, and for each association the number of sessions its
 * connection is associated with.  Returns 0 if the session exists, -1
 * otherwise. */
SYMBOL_EXPORT int
chimera_nfs_session_dump_assocs(
    void          *nfs_shared,
    const uint8_t *sessionid,
    uint32_t      *fore,
    uint32_t      *back,
    uint32_t      *both,
    uint32_t      *conn_sessions,
    uint32_t       max,
    uint32_t      *nconn);

#define CHIMERA_NFS_PRINCIPAL_MAX 256

struct chimera_vfs_cred;

struct chimera_nfs_principal_map_entry_info {
    const char     *acceptor;   /* "" when the entry names none */
    const char     *principal;
    uint32_t        uid;
    uint32_t        gid;
    uint32_t        num_gids;
    const uint32_t *gids;
};

typedef int (*chimera_nfs_principal_map_iter_cb)(
    const struct chimera_nfs_principal_map_entry_info *entry,
    void                                              *private_data);

/* Add or replace the entry for (acceptor, principal).  acceptor NULL or ""
 * makes an entry that applies under any acceptor.  0, or -EINVAL (empty or
 * over-long name, more than CHIMERA_VFS_CRED_MAX_GIDS groups), -ENOMEM. */
SYMBOL_EXPORT int chimera_nfs_principal_map_upsert(
    const char     *acceptor,
    const char     *principal,
    uint32_t        uid,
    uint32_t        gid,
    uint32_t        num_gids,
    const uint32_t *gids);

/* 0, or -ENOENT when there is no such entry. */
SYMBOL_EXPORT int chimera_nfs_principal_map_remove(
    const char *acceptor,
    const char *principal);

/* Calls cb for every entry under the writer lock until cb returns non-zero.
 * Returns the number of entries visited. */
SYMBOL_EXPORT int chimera_nfs_principal_map_iterate(
    chimera_nfs_principal_map_iter_cb cb,
    void                             *private_data);

/* 1 and fills cred when (acceptor, principal) has an entry, else 0.  Lock
 * free; the caller is an RCU-registered thread (every NFS request thread). */
SYMBOL_EXPORT int chimera_nfs_principal_map_lookup(
    const char              *acceptor,
    const char              *principal,
    struct chimera_vfs_cred *cred);

SYMBOL_EXPORT void chimera_nfs_principal_map_set_only(
    int on);
SYMBOL_EXPORT int chimera_nfs_principal_map_get_only(
    void);

/* Drop every entry (tests). */
SYMBOL_EXPORT void chimera_nfs_principal_map_clear(
    void);

/* End every RPCSEC_GSS context accepted under `acceptor`.  Call it after that
 * principal's keys are gone from the keytab: clients holding such a context
 * get RPCSEC_GSS_CTXPROBLEM and must set up a new one, which needs a key that
 * is still there.  Connections and NFSv4 client state stay.  Returns the
 * number of contexts ended, always 0 in a build without Kerberos, or -EINVAL
 * for an empty name. */
SYMBOL_EXPORT int chimera_nfs_gss_revoke(
    const char *acceptor);
