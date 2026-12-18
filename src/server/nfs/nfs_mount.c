// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdio.h>
#include <string.h>
#include <utlist.h>

#include "nfs.h"
#include "nfs_common.h"
#include "nfs_internal.h"
#include "nfs_mount.h"
#include "vfs/vfs.h"
#include "vfs/vfs_procs.h"

/*
 * Derive the rmtab hostname for a connection: the caller's remote address with
 * the transport port stripped (IPv4 "addr:port" and IPv6 "[addr]:port").
 */
static void
chimera_nfs_mount_client_host(
    struct evpl_rpc2_conn *conn,
    char                  *out,
    int                    out_len)
{
    char   addr[64];
    char  *rbracket, *colon;
    size_t n;

    evpl_rpc2_conn_get_remote_address(conn, addr, sizeof(addr));

    if (addr[0] == '[') {
        /* IPv6 "[addr]:port" -> addr */
        rbracket = strchr(addr, ']');
        if (rbracket) {
            n = rbracket - (addr + 1);
            if (n >= (size_t) out_len) {
                n = out_len - 1;
            }
            memcpy(out, addr + 1, n);
            out[n] = '\0';
            return;
        }
    }

    /* IPv4 "addr:port" -> addr */
    snprintf(out, out_len, "%s", addr);
    colon = strrchr(out, ':');
    if (colon) {
        *colon = '\0';
    }
} /* chimera_nfs_mount_client_host */

/*
 * Record a mount entry in the rmtab.  Deduplicates on (hostname, directory)
 * so a re-mount does not create a second entry.
 */
static void
chimera_nfs_mount_record(
    struct chimera_server_nfs_shared *shared,
    const char                       *hostname,
    const char                       *directory)
{
    struct chimera_nfs_mount_entry *entry;

    evpl_mutex_lock(&shared->mount_entries_lock);

    LL_FOREACH(shared->mount_entries, entry)
    {
        if (strcmp(entry->hostname, hostname) == 0 &&
            strcmp(entry->directory, directory) == 0) {
            evpl_mutex_unlock(&shared->mount_entries_lock);
            return;
        }
    }

    entry = calloc(1, sizeof(*entry));
    snprintf(entry->hostname, sizeof(entry->hostname), "%s", hostname);
    snprintf(entry->directory, sizeof(entry->directory), "%s", directory);
    LL_PREPEND(shared->mount_entries, entry);
    shared->num_mount_entries++;

    evpl_mutex_unlock(&shared->mount_entries_lock);
} /* chimera_nfs_mount_record */

/* Remove the rmtab entry matching (hostname, directory), if any (UMNT). */
static void
chimera_nfs_mount_remove(
    struct chimera_server_nfs_shared *shared,
    const char                       *hostname,
    const char                       *directory)
{
    struct chimera_nfs_mount_entry *entry;

    evpl_mutex_lock(&shared->mount_entries_lock);
    LL_FOREACH(shared->mount_entries, entry)
    {
        if (strcmp(entry->hostname, hostname) == 0 &&
            strcmp(entry->directory, directory) == 0) {
            LL_DELETE(shared->mount_entries, entry);
            shared->num_mount_entries--;
            chimera_nfs_abort_if(shared->num_mount_entries < 0,
                                 "num_mount_entries went negative");
            free(entry);
            break;
        }
    }
    evpl_mutex_unlock(&shared->mount_entries_lock);
} /* chimera_nfs_mount_remove */

/* Remove all rmtab entries for a host (UMNTALL). */
static void
chimera_nfs_mount_remove_host(
    struct chimera_server_nfs_shared *shared,
    const char                       *hostname)
{
    struct chimera_nfs_mount_entry *entry, *next, *keep = NULL;

    evpl_mutex_lock(&shared->mount_entries_lock);
    /* Single pass partitioning the list: free entries for this host, re-link
     * the survivors.  next is captured before any free so the cursor never
     * touches freed memory. */
    entry = shared->mount_entries;
    while (entry) {
        next = entry->next;
        if (strcmp(entry->hostname, hostname) == 0) {
            shared->num_mount_entries--;
            chimera_nfs_abort_if(shared->num_mount_entries < 0,
                                 "num_mount_entries went negative");
            free(entry);
        } else {
            entry->next = keep;
            keep        = entry;
        }
        entry = next;
    }
    shared->mount_entries = keep;
    evpl_mutex_unlock(&shared->mount_entries_lock);
} /* chimera_nfs_mount_remove_host */

/* Copy an XDR mount path argument into a NUL-terminated, length-bounded buffer. */
static void
chimera_nfs_mount_copy_path(
    const xdr_string *path,
    char             *out,
    int               out_len)
{
    uint32_t len = path->len;

    if (len > (uint32_t) (out_len - 1)) {
        len = out_len - 1;
    }
    memcpy(out, path->str, len);
    out[len] = '\0';
} /* chimera_nfs_mount_copy_path */

void
chimera_nfs_mount_null(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct chimera_server_nfs_thread *thread = private_data;
    struct chimera_server_nfs_shared *shared = thread->shared;
    int                               rc;

    rc = shared->mount_v3.send_reply_MOUNTPROC3_NULL(evpl, NULL, encoding);
    chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");
} /* chimera_nfs_mount_null */

static void
chimera_nfs_mount_lookup_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct nfs_request               *req    = private_data;
    struct chimera_server_nfs_thread *thread = req->thread;
    struct evpl                      *evpl   = thread->evpl;
    struct chimera_server_nfs_shared *shared = thread->shared;
    int32_t                           auth_flavors[3];
    struct mountres3                  res;
    int                               rc;

    if (error_code == CHIMERA_VFS_OK) {
        const struct chimera_nfs_export *export =
            chimera_nfs_get_export_by_id(shared, req->export_id);
        uint32_t                         sec = export ? export->sec_allowed : 0;
        int                              nf  = 0;

        res.fhs_status = MNT3_OK;

        /* Advertise the export's allowed flavors.  MOUNT carries bare flavor
         * numbers, so krb5/krb5i/krb5p collapse to RPCSEC_GSS (6).  An export
         * with no explicit policy keeps the historical [AUTH_NONE, AUTH_SYS]. */
        if (sec == 0) {
            auth_flavors[nf++] = AUTH_NONE;
            auth_flavors[nf++] = AUTH_SYS;
        } else {
            if (sec & CHIMERA_NFS_SEC_SYS) {
                auth_flavors[nf++] = AUTH_SYS;
            }
            if (sec & (CHIMERA_NFS_SEC_KRB5 | CHIMERA_NFS_SEC_KRB5I |
                       CHIMERA_NFS_SEC_KRB5P)) {
                auth_flavors[nf++] = 6;   /* RPCSEC_GSS */
            }
        }
        res.mountinfo.num_auth_flavors = nf;
        res.mountinfo.auth_flavors     = auth_flavors;

        uint8_t wire[CHIMERA_NFS_FH_MAX];
        int     wirelen;

        chimera_nfs_abort_if(!(attr->va_set_mask & CHIMERA_VFS_ATTR_FH),
                             "NFS mount: no file handle was returned");

        /* Wrap the export root handle with its export id (and sign it) before
         * handing it to the client, so subsequent NFSv3 ops can attribute it. */
        chimera_nfs_fh_encode(req, attr->va_fh, attr->va_fh_len, wire, &wirelen);

        rc = xdr_dbuf_alloc_opaque(&res.mountinfo.fhandle,
                                   wirelen,
                                   req->encoding->dbuf);
        chimera_nfs_abort_if(rc, "Failed to allocate opaque");
        memcpy(res.mountinfo.fhandle.data, wire, wirelen);
    } else {
        /* Map the export-root lookup failure to the matching mountstat3 rather
         * than collapsing everything to NOENT (RFC 1813 App. I). */
        switch (error_code) {
            case CHIMERA_VFS_EACCES:  res.fhs_status = MNT3ERR_ACCES; break;
            case CHIMERA_VFS_ENOTDIR: res.fhs_status = MNT3ERR_NOTDIR; break;
            case CHIMERA_VFS_EINVAL:  res.fhs_status = MNT3ERR_INVAL; break;
            case CHIMERA_VFS_ENOENT:  res.fhs_status = MNT3ERR_NOENT; break;
            default:                  res.fhs_status = MNT3ERR_SERVERFAULT; break;
        } /* switch */
    }

    rc = shared->mount_v3.send_reply_MOUNTPROC3_MNT(evpl, NULL, &res, req->encoding);
    chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");

    nfs_request_free(thread, req);
} /* chimera_nfs_mount_lookup_complete */

/*
 * A path below an export name is resolved in two stages so that it cannot
 * leave the export: the export's own path first, as the administrator wrote it
 * (symlinks followed), then the client's suffix from the directory that names,
 * following no symlink at all.  The suffix's "." and ".." components are
 * refused before either stage runs (chimera_nfs_mount_has_dot_component).
 */
struct chimera_nfs_mount_ctx {
    struct nfs_request *req;
    char                suffix[];
};

/* True when `path` has a "." or ".." component.  Empty components ("//", a
 * trailing "/") name nothing and are not counted. */
static int
chimera_nfs_mount_has_dot_component(const char *path)
{
    const char *p = path;
    const char *start;

    while (*p) {
        while (*p == '/') {
            p++;
        }
        start = p;
        while (*p && *p != '/') {
            p++;
        }
        if ((p - start == 1 && start[0] == '.') ||
            (p - start == 2 && start[0] == '.' && start[1] == '.')) {
            return 1;
        }
    }
    return 0;
} /* chimera_nfs_mount_has_dot_component */

static void
chimera_nfs_mount_suffix_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    /* ELOOP is CHIMERA_VFS_LOOKUP_NO_SYMLINKS refusing the suffix: it met a
     * symlink, a way out of the export, or it holds more than one component
     * on a path-only mount, where a symlink cannot be ruled out.  Either way
     * the mount is refused. */
    if (error_code == CHIMERA_VFS_ELOOP) {
        error_code = CHIMERA_VFS_EACCES;
    }

    chimera_nfs_mount_lookup_complete(error_code, attr, private_data);
} /* chimera_nfs_mount_suffix_complete */

static void
chimera_nfs_mount_export_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct chimera_nfs_mount_ctx     *ctx    = private_data;
    struct nfs_request               *req    = ctx->req;
    struct chimera_server_nfs_thread *thread = req->thread;

    if (error_code != CHIMERA_VFS_OK) {
        free(ctx);
        chimera_nfs_mount_lookup_complete(error_code, NULL, req);
        return;
    }

    chimera_nfs_abort_if(!(attr->va_set_mask & CHIMERA_VFS_ATTR_FH),
                         "NFS mount: no file handle was returned");

    /* The lookup copies the path and the starting handle, and the reply may
    * be sent (and req freed) before it returns: touch only ctx after it. */
    chimera_vfs_lookup(thread->vfs_thread,
                       &req->cred,
                       attr->va_fh,
                       attr->va_fh_len,
                       ctx->suffix,
                       strlen(ctx->suffix),
                       CHIMERA_VFS_ATTR_FH,
                       CHIMERA_VFS_LOOKUP_NO_SYMLINKS,
                       chimera_nfs_mount_suffix_complete,
                       req);
    free(ctx);
} /* chimera_nfs_mount_export_complete */

void
chimera_nfs_mount_mnt(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct mountarg3          *args,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct chimera_server_nfs_thread *thread = private_data;
    struct chimera_server_nfs_shared *shared = thread->shared;
    struct nfs_request               *req;
    struct chimera_nfs_mount_ctx     *ctx;
    chimera_vfs_lookup_callback_t     callback;
    void                             *callback_arg;
    int                               rc;
    char                             *full_path = NULL;
    const char                       *suffix;
    size_t                            suffix_offset, suffix_len;
    uint8_t                           root_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                          root_fh_len;
    char                              hostname[64];
    char                              directory[MNTPATHLEN + 1];

    const struct chimera_nfs_export  *export = NULL;

    req = nfs_request_alloc(thread, conn, encoding);

    chimera_nfs_map_cred_req(req, cred);

    rc = chimera_nfs_find_export_split(shared, args->path.str, args->path.len,
                                       &full_path, &suffix_offset, &export);
    if (rc) {
        // Export not found, return error
        chimera_nfs_debug("NFS mount request for unknown export '%.*s'",
                          args->path.len, args->path.str);
        if (full_path) {
            free(full_path);
        }
        chimera_nfs_mount_lookup_complete(CHIMERA_VFS_ENOENT, NULL, req);
        return;
    }

    /*
     * RFC 2623 §2.3.2: a MNT that does not satisfy the export's security
     * policy is refused rather than handed the export root handle.  The
     * per-op path already rejects such a handle (chimera_nfs_fh_decode
     * returns WRONGSEC), so this only stops MOUNT itself from being the one
     * place the policy is not applied.
     */
    if (chimera_nfs_export_sec_check(export, req) != CHIMERA_NFS_SEC_PERMIT) {
        chimera_nfs_debug("NFS mount of export '%s' refused: caller flavor or "
                          "acceptor not permitted by the export", export->name);
        if (full_path) {
            free(full_path);
        }
        chimera_nfs_mount_lookup_complete(CHIMERA_VFS_EACCES, NULL, req);
        return;
    }

    /* The client's suffix below the export name may not climb out of it. */
    suffix = full_path + suffix_offset;

    if (chimera_nfs_mount_has_dot_component(suffix)) {
        chimera_nfs_debug("NFS mount of '%.*s' refused: \".\" or \"..\" "
                          "below the export name", args->path.len,
                          args->path.str);
        free(full_path);
        chimera_nfs_mount_lookup_complete(CHIMERA_VFS_EACCES, NULL, req);
        return;
    }

    /*
     * Record the mount in the rmtab keyed by the client-requested path (which
     * is what UMNT will present and what showmount displays).  The export
     * resolved, so the subsequent VFS lookup of its root is expected to
     * succeed; recording here keeps the advisory rmtab simple without
     * threading the path through the async completion.
     */
    /* Adopt the matched export so the MNT reply's root handle is wrapped with
     * its id (and the export's squash applies to this request). */
    chimera_nfs_set_export(req, export);

    chimera_nfs_mount_client_host(conn, hostname, sizeof(hostname));
    chimera_nfs_mount_copy_path(&args->path, directory, sizeof(directory));
    chimera_nfs_mount_record(shared, hostname, directory);

    callback     = chimera_nfs_mount_lookup_complete;
    callback_arg = req;

    if (suffix[strspn(suffix, "/")] != '\0') {
        /* A suffix that names something: resolve only the export's path here
         * and the suffix from there (chimera_nfs_mount_export_complete). */
        suffix_len = strlen(suffix);
        ctx        = malloc(sizeof(*ctx) + suffix_len + 1);
        chimera_nfs_abort_if(ctx == NULL, "Failed to allocate mount context");
        ctx->req = req;
        memcpy(ctx->suffix, suffix, suffix_len + 1);
        full_path[suffix_offset] = '\0';
        callback                 = chimera_nfs_mount_export_complete;
        callback_arg             = ctx;
    }

    chimera_vfs_get_root_fh(thread->vfs_thread->vfs, root_fh, &root_fh_len);
    chimera_vfs_lookup(thread->vfs_thread,
                       &req->cred,
                       root_fh,
                       root_fh_len,
                       full_path,
                       strlen(full_path),
                       CHIMERA_VFS_ATTR_FH,
                       CHIMERA_VFS_LOOKUP_FOLLOW,
                       callback,
                       callback_arg);
    if (full_path) {
        free(full_path);
    }

} /* chimera_nfs_mount_mnt */

void
chimera_nfs_mount_dump(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct chimera_server_nfs_thread *thread = private_data;
    struct chimera_server_nfs_shared *shared = thread->shared;
    struct chimera_nfs_mount_entry   *entry;
    struct mountdumpres               res;
    struct mountbody                 *head = NULL, *tail = NULL, *node;
    int                               rc;

    evpl_mutex_lock(&shared->mount_entries_lock);
    LL_FOREACH(shared->mount_entries, entry)
    {
        node = xdr_dbuf_alloc_space(sizeof(*node), encoding->dbuf);
        if (!node) {
            chimera_nfs_error("MOUNTPROC3_DUMP: reply buffer exhausted, truncating mount list");
            break;
        }
        node->ml_next = NULL;

        if (xdr_dbuf_alloc_string(&node->ml_hostname, entry->hostname,
                                  strlen(entry->hostname), encoding->dbuf) ||
            xdr_dbuf_alloc_string(&node->ml_directory, entry->directory,
                                  strlen(entry->directory), encoding->dbuf)) {
            chimera_nfs_error("MOUNTPROC3_DUMP: reply buffer exhausted, truncating mount list");
            break;
        }

        if (tail) {
            tail->ml_next = node;
        } else {
            head = node;
        }
        tail = node;
    }
    evpl_mutex_unlock(&shared->mount_entries_lock);

    res.mounts = head;

    rc = shared->mount_v3.send_reply_MOUNTPROC3_DUMP(evpl, NULL, &res, encoding);
    chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");
} /* chimera_nfs_mount_dump */

void
chimera_nfs_mount_umnt(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct mountarg3          *args,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct chimera_server_nfs_thread *thread = private_data;
    struct chimera_server_nfs_shared *shared = thread->shared;
    char                              hostname[64];
    char                              directory[MNTPATHLEN + 1];
    int                               rc;

    chimera_nfs_mount_client_host(conn, hostname, sizeof(hostname));
    chimera_nfs_mount_copy_path(&args->path, directory, sizeof(directory));
    chimera_nfs_mount_remove(shared, hostname, directory);

    rc = shared->mount_v3.send_reply_MOUNTPROC3_UMNT(evpl, NULL, encoding);
    chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");
} /* chimera_nfs_mount_umnt */

void
chimera_nfs_mount_umntall(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct chimera_server_nfs_thread *thread = private_data;
    struct chimera_server_nfs_shared *shared = thread->shared;
    char                              hostname[64];
    int                               rc;

    chimera_nfs_mount_client_host(conn, hostname, sizeof(hostname));
    chimera_nfs_mount_remove_host(shared, hostname);

    rc = shared->mount_v3.send_reply_MOUNTPROC3_UMNTALL(evpl, NULL, encoding);
    chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");
} /* chimera_nfs_mount_umntall */

void
chimera_nfs_mount_export(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct chimera_server_nfs_thread *thread = private_data;
    struct chimera_server_nfs_shared *shared = thread->shared;
    struct chimera_nfs_export        *export;
    struct exportres                  res;
    struct exportnode                *head = NULL, *tail = NULL, *node;
    int                               rc;

    evpl_mutex_lock(&shared->exports_lock);
    LL_FOREACH(shared->exports, export)
    {
        node = xdr_dbuf_alloc_space(sizeof(*node), encoding->dbuf);
        if (!node) {
            chimera_nfs_error("MOUNTPROC3_EXPORT: reply buffer exhausted, truncating export list");
            break;
        }
        /* No per-export group restriction; ex_groups == NULL means exported to
         * everyone.  Per-client access control is tracked separately (#69). */
        node->ex_groups = NULL;
        node->ex_next   = NULL;

        if (xdr_dbuf_alloc_string(&node->ex_dir, export->name,
                                  strlen(export->name), encoding->dbuf)) {
            chimera_nfs_error("MOUNTPROC3_EXPORT: reply buffer exhausted, truncating export list");
            break;
        }

        if (tail) {
            tail->ex_next = node;
        } else {
            head = node;
        }
        tail = node;
    }
    evpl_mutex_unlock(&shared->exports_lock);

    res.exports = head;

    rc = shared->mount_v3.send_reply_MOUNTPROC3_EXPORT(evpl, NULL, &res, encoding);
    chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");
} /* chimera_nfs_mount_export */
