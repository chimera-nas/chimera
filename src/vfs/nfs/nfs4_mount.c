// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <utlist.h>
#include "common/thread.h"
#include <time.h>

#include "nfs_internal.h"
#include "evpl/evpl_rpc2.h"
#include "vfs/vfs_internal.h"
#include "vfs/sdk/vfs_fh.h"

#define CHIMERA_NFS4_DEFAULT_PORT          2049
#define CHIMERA_NFS4_RDMA_PORT             20049

/* Default fore-channel slots requested at CREATE_SESSION when the `slots=`
 * mount option is absent.  Generous so the client is not the artificial limit;
 * the server clamps it to its own
 * server.protocols.nfs.versions.4.session_slots. */
#define CHIMERA_NFS4_DEFAULT_SESSION_SLOTS 1024

struct chimera_nfs4_mount_ctx {
    struct chimera_nfs_client_server_thread *server_thread;
    struct chimera_nfs_client_mount         *mount;
    /* 1 when the mount compound carried an OP_LOOKUP (a path-bearing mount),
     * 0 for a bare pseudo-fs root mount.  Recorded where the compound is
     * built so the reply is indexed by what was requested rather than by how
     * long the reply is: a compound stops at its first failing op, so
     * num_resarray says nothing about which ops were sent. */
    int                                      lookup_included;
};

/* Forward declarations */
static void chimera_nfs4_mount_get_root_fh(
    struct chimera_nfs_client_server_thread *server_thread,
    struct chimera_vfs_request              *request);

/* Slot-exhaustion replay shims: chimera_nfs4_compound_call parks a request when
 * no session slot is free and replays it through these when one frees.  ctx is
 * the server_thread; each just re-runs its mount step (which rebuilds args). */
static void
chimera_nfs4_mount_get_root_fh_retry(
    struct chimera_nfs_thread  *thread,
    struct chimera_nfs_shared  *shared,
    struct chimera_vfs_request *request,
    void                       *ctx)
{
    (void) thread;
    (void) shared;
    chimera_nfs4_mount_get_root_fh((struct chimera_nfs_client_server_thread *) ctx, request);
} /* chimera_nfs4_mount_get_root_fh_retry */

static void
chimera_nfs4_mount_reclaim_complete(
    struct chimera_nfs_client_server_thread *server_thread,
    struct chimera_vfs_request              *request);

static void
chimera_nfs4_mount_reclaim_complete_retry(
    struct chimera_nfs_thread  *thread,
    struct chimera_nfs_shared  *shared,
    struct chimera_vfs_request *request,
    void                       *ctx)
{
    (void) thread;
    (void) shared;
    chimera_nfs4_mount_reclaim_complete((struct chimera_nfs_client_server_thread *) ctx, request);
} /* chimera_nfs4_mount_reclaim_complete_retry */

/* Get the RDMA protocol from mount options */
static enum evpl_protocol_id
chimera_nfs4_mount_get_rdma_protocol(
    const struct chimera_vfs_mount_options *options,
    enum chimera_tcp_flavor                 flavor)
{
    int i;

    for (i = 0; i < options->num_options; i++) {
        if (strcmp(options->options[i].key, "rdma") == 0) {
            /* Under the in-process transport there is no socket to run
             * either emulation over; DATAGRAM_INPROC is the chunk-bearing
             * protocol there, whichever rdma= spelling asked for one. */
            if (flavor == CHIMERA_TCP_FLAVOR_INPROC) {
                return EVPL_DATAGRAM_INPROC;
            }

            if (options->options[i].value &&
                strcmp(options->options[i].value, "tcp") == 0) {
                return EVPL_DATAGRAM_TCP_RDMA;
            }
            return EVPL_DATAGRAM_RDMACM_RC;
        }
    }

    return 0;
} /* chimera_nfs4_mount_get_rdma_protocol */

/* Get the port from mount options */
static int
chimera_nfs4_mount_get_port(
    const struct chimera_vfs_mount_options *options,
    int                                     default_port)
{
    int i;

    for (i = 0; i < options->num_options; i++) {
        if (strcmp(options->options[i].key, "port") == 0) {
            if (options->options[i].value) {
                return atoi(options->options[i].value);
            }
        }
    }

    return default_port;
} /* chimera_nfs4_mount_get_port */

/* Get the requested fore-channel session slot count (ca_maxrequests) from the
 * `slots=` mount option, or default_slots when absent/invalid. */
static int
chimera_nfs4_mount_get_session_slots(
    const struct chimera_vfs_mount_options *options,
    int                                     default_slots)
{
    int i;

    for (i = 0; i < options->num_options; i++) {
        if (strcmp(options->options[i].key, "slots") == 0) {
            if (options->options[i].value) {
                int slots = atoi(options->options[i].value);

                if (slots > 0) {
                    return slots;
                }
            }
        }
    }

    return default_slots;
} /* chimera_nfs4_mount_get_session_slots */

/* Return 1 if the `pnfs` mount option is present (enables pNFS-MDS). */
static int
chimera_nfs4_mount_get_pnfs(const struct chimera_vfs_mount_options *options)
{
    int i;

    for (i = 0; i < options->num_options; i++) {
        if (strcmp(options->options[i].key, "pnfs") == 0) {
            if (!options->options[i].value ||
                strcmp(options->options[i].value, "0") != 0) {
                return 1;
            }
        }
    }

    return 0;
} /* chimera_nfs4_mount_get_pnfs */

/*
 * Fail an in-progress NFSv4 mount: undo the bookkeeping the attempt has
 * accumulated -- the mount record published on shared->mounts and the server
 * reference taken with it -- then complete the request with the given status.
 *
 * Without this a failed mount stayed on shared->mounts in MOUNTING state
 * forever (chimera_nfs_destroy frees only the list head).  That was nearly
 * invisible while a chimera server could not refuse PUTROOTFH; a "/" export
 * with a security policy now makes a refused mount an ordinary, repeatable
 * event, so the attempt must clean up after itself.
 */
static void
chimera_nfs4_mount_fail(
    struct chimera_vfs_request *request,
    enum chimera_vfs_error      status)
{
    struct chimera_nfs4_mount_ctx *ctx = request->plugin_data;

    if (ctx->mount) {
        struct chimera_nfs_client_server *server = ctx->mount->server;
        struct chimera_nfs_shared        *shared = server->shared;

        evpl_mutex_lock(&shared->lock);
        DL_DELETE(shared->mounts, ctx->mount);
        server->refcnt--;
        evpl_mutex_unlock(&shared->lock);

        free(ctx->mount);
        ctx->mount = NULL;
    }

    request->status = status;
    request->complete(request);
} /* chimera_nfs4_mount_fail */

/*
 * Callback for SEQUENCE + PUTROOTFH + GETFH + GETATTR compound
 * This is the final step of mount - we have the root file handle
 */
static void
chimera_nfs4_mount_get_root_fh_callback(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *res,
    int                          status,
    void                        *private_data)
{
    struct chimera_vfs_request      *request = private_data;
    struct chimera_nfs4_mount_ctx   *ctx     = request->plugin_data;
    struct chimera_nfs_client_mount *mount   = ctx->mount;
    struct chimera_nfs_shared       *shared  = mount->server->shared;
    struct nfs_resop4               *getfh_res;
    xdr_opaque                      *remote_fh;
    uint8_t                          fh_fragment[CHIMERA_VFS_FH_SIZE];
    uint8_t                          fsid_buf[CHIMERA_VFS_FSID_SIZE];
    uint8_t                          hash_input[256 + CHIMERA_NFS_PROXY_REMOTE_FH_MAX];
    int                              hash_input_len;
    int                              fh_fragment_len;
    int                              hostname_len;
    int                              op;
    int                              expected_ops;
    XXH128_hash_t                    fsid_hash;

    if (status != 0) {
        chimera_nfsclient_error("NFS4 mount get_root_fh RPC failed: %d", status);
        chimera_nfs4_mount_fail(request, CHIMERA_VFS_EIO);
        return;
    }

    /* The compound is SEQUENCE + PUTROOTFH [+ LOOKUP] + GETFH + GETATTR; the
     * LOOKUP is omitted when the mount targets the bare pseudo-fs root, which
     * ctx->lookup_included records -- do not infer it from num_resarray.
     *
     * A compound stops at its first failing op, so a partial reply carries one
     * result per op up to and including the one that failed.  Every op present
     * is therefore inspected in order, before falling back to the compound
     * status; checking the compound status first would collapse every per-op
     * failure into one error, which is what let a mount of a nonexistent export
     * report EIO rather than ENOENT.  Each access is bounds-checked
     * individually because a partial reply is short by construction.
     *
     * The filesystem-level ops carry statuses that mean something to the
     * caller, so they go through chimera_nfs4_status_to_errno.  SEQUENCE is the
     * exception: its failures are session-level (BADSESSION, BADSLOT,
     * SEQ_MISORDERED) with no faithful errno, and the mapper's default would
     * report them as EINVAL, so it stays EIO. */
    if (res->num_resarray >= 1 &&
        res->resarray[0].opsequence.sr_status != NFS4_OK) {
        chimera_nfsclient_error("NFS4 SEQUENCE failed: %d", res->resarray[0].opsequence.sr_status);
        chimera_nfs4_mount_fail(request, CHIMERA_VFS_EIO);
        return;
    }

    if (res->num_resarray >= 2 &&
        res->resarray[1].opputrootfh.status != NFS4_OK) {
        /* Mapped rather than fixed at EIO for spec generality: RFC 7530 §8
         * lets a server refuse PUTROOTFH for the client's security flavor with
         * NFS4ERR_WRONGSEC.  A chimera server does exactly that when a "/"
         * export's security policy disallows the client's flavor. */
        chimera_nfsclient_error("NFS4 PUTROOTFH failed: %d", res->resarray[1].opputrootfh.status);
        chimera_nfs4_mount_fail(request,
                                chimera_nfs4_status_to_errno(res->resarray[1].opputrootfh.status));
        return;
    }

    op = 2;

    if (ctx->lookup_included) {
        if (res->num_resarray >= 3 &&
            res->resarray[2].oplookup.status != NFS4_OK) {
            /* Mounting an export the server does not have lands here: the
             * LOOKUP's NFS4ERR_NOENT becomes ENOENT for the caller.  This is
             * also where a chimera server's NFS4ERR_WRONGSEC arrives, raised
             * from its pseudo-fs root when the export disallows the client's
             * security flavor; the mapper turns that into EPERM rather than
             * the EINVAL its default gave. */
            chimera_nfsclient_error("NFS4 LOOKUP failed: %d", res->resarray[2].oplookup.status);
            chimera_nfs4_mount_fail(request,
                                    chimera_nfs4_status_to_errno(res->resarray[2].oplookup.status));
            return;
        }
        op++;
    }

    if (res->num_resarray > op &&
        res->resarray[op].opgetfh.status != NFS4_OK) {
        chimera_nfsclient_error("NFS4 GETFH failed: %d", res->resarray[op].opgetfh.status);
        chimera_nfs4_mount_fail(request,
                                chimera_nfs4_status_to_errno(res->resarray[op].opgetfh.status));
        return;
    }

    /* Anything the per-op checks above did not explain: a GETATTR failure, or a
     * reply whose failing op carried no result of its own. */
    if (res->status != NFS4_OK) {
        chimera_nfsclient_error("NFS4 mount get_root_fh compound failed: %d", res->status);
        chimera_nfs4_mount_fail(request, chimera_nfs4_status_to_errno(res->status));
        return;
    }

    expected_ops = 4 + ctx->lookup_included;

    if (res->num_resarray < expected_ops) {
        chimera_nfsclient_error("NFS4 mount get_root_fh: incomplete response");
        chimera_nfs4_mount_fail(request, CHIMERA_VFS_EIO);
        return;
    }

    getfh_res = &res->resarray[op];
    remote_fh = &getfh_res->opgetfh.resok4.object;

    /* The server chose this length and the generated decoder does not enforce
     * the `<NFS4_FHSIZE>` bound, so it is checked before it reaches either the
     * fh_fragment or hash_input buffer below.  A root handle chimera cannot
     * embed makes the whole mount unusable, so the mount fails here the way the
     * GETFH failure above does. */
    if (remote_fh->len > CHIMERA_NFS_PROXY_REMOTE_FH_MAX) {
        chimera_nfsclient_error("NFS4 mount root file handle too large: %u bytes (max %d)",
                                remote_fh->len, CHIMERA_NFS_PROXY_REMOTE_FH_MAX);
        chimera_nfs4_mount_fail(request, CHIMERA_VFS_EIO);
        return;
    }

    /*
     * Build the local file handle:
     * - fh_fragment = [server_index (1 byte)][remote_root_fh]
     * - FSID = XXH3_128bits(server_hostname || remote_root_fh)
     */
    fh_fragment[0] = mount->server->index;
    memcpy(fh_fragment + 1, remote_fh->data, remote_fh->len);
    fh_fragment_len = 1 + remote_fh->len;

    /* Remember the export root's wire handle so lookups can clamp ".." at the
     * mount root (see chimera_nfs_client_mount). */
    memcpy(mount->root_fh, remote_fh->data, remote_fh->len);
    mount->root_fh_len = remote_fh->len;

    /* Compute FSID by hashing server hostname + remote root FH */
    hostname_len = strlen(mount->server->hostname);
    memcpy(hash_input, mount->server->hostname, hostname_len);
    memcpy(hash_input + hostname_len, remote_fh->data, remote_fh->len);
    hash_input_len = hostname_len + remote_fh->len;

    fsid_hash = XXH3_128bits(hash_input, hash_input_len);
    memcpy(fsid_buf, &fsid_hash, CHIMERA_VFS_FSID_SIZE);

    request->mount.r_attr.va_set_mask = CHIMERA_VFS_ATTR_FH;
    request->mount.r_attr.va_fh_len   = chimera_vfs_encode_fh_mount(
        fsid_buf, fh_fragment, fh_fragment_len, request->mount.r_attr.va_fh);

    request->mount.r_mount_private = mount;

    evpl_mutex_lock(&shared->lock);
    mount->status = CHIMERA_NFS_CLIENT_MOUNT_STATE_MOUNTED;
    evpl_mutex_unlock(&shared->lock);

    chimera_nfsclient_info("NFS4 mount complete: %s", mount->path);

    request->status = CHIMERA_VFS_OK;
    request->complete(request);
} /* chimera_nfs4_mount_get_root_fh_callback */

/*
 * Send SEQUENCE + PUTROOTFH + GETFH + GETATTR compound to get root FH
 */
static void
chimera_nfs4_mount_get_root_fh(
    struct chimera_nfs_client_server_thread *server_thread,
    struct chimera_vfs_request              *request)
{
    struct chimera_nfs_shared          *shared  = server_thread->shared;
    struct chimera_nfs_client_server   *server  = server_thread->server;
    struct chimera_nfs4_client_session *session = server->nfs4_session;
    struct chimera_nfs4_mount_ctx      *ctx     = request->plugin_data;
    struct chimera_nfs_client_mount    *mount   = ctx->mount;
    struct COMPOUND4args                args;
    struct nfs_argop4                   argarray[5];
    uint32_t                            attr_request[2];
    const char                         *path;
    int                                 pathlen;

    /* Skip leading '/' in mount path to get the share name */
    path = mount->path;
    if (path[0] == '/') {
        path++;
    }
    pathlen = strlen(path);

    int op = 0;

    memset(&args, 0, sizeof(args));
    args.tag.len      = 0;
    args.minorversion = 1;
    args.argarray     = argarray;

    /* SEQUENCE (slot fields filled by chimera_nfs4_compound_call) */
    argarray[op++].argop = OP_SEQUENCE;

    /* PUTROOTFH */
    argarray[op++].argop = OP_PUTROOTFH;

    /* LOOKUP the export/share name.  A mount of the bare pseudo-fs root
     * ("server:/") has no name to look up; the root FH itself is the mount
     * point. */
    if (pathlen > 0) {
        argarray[op].argop                 = OP_LOOKUP;
        argarray[op].oplookup.objname.data = (uint8_t *) path;
        argarray[op].oplookup.objname.len  = pathlen;
        op++;
    }

    /* Re-stamped on every slot-exhaustion replay: this function rebuilds args
     * from scratch each time it runs, so the flag cannot go stale. */
    ctx->lookup_included = pathlen > 0;

    /* GETFH */
    argarray[op++].argop = OP_GETFH;

    /* GETATTR - request basic attributes */
    argarray[op].argop = OP_GETATTR;
    chimera_nfs4_attr_request_stat(attr_request);
    argarray[op].opgetattr.attr_request     = attr_request;
    argarray[op].opgetattr.num_attr_request = 2;
    op++;

    args.num_argarray = op;

    (void) session;

    chimera_nfs4_compound_call(
        server_thread->thread, shared, server_thread, request,
        &args, NULL, 0, 0, NULL, 0, 0,
        chimera_nfs4_mount_get_root_fh_callback, request,
        chimera_nfs4_mount_get_root_fh_retry, server_thread);
} /* chimera_nfs4_mount_get_root_fh */

/*
 * Callback for the RECLAIM_COMPLETE compound.
 */
static void
chimera_nfs4_mount_reclaim_complete_callback(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *res,
    int                          status,
    void                        *private_data)
{
    struct chimera_vfs_request              *request       = private_data;
    struct chimera_nfs4_mount_ctx           *ctx           = request->plugin_data;
    struct chimera_nfs_client_server_thread *server_thread = ctx->server_thread;

    if (status != 0) {
        chimera_nfsclient_error("NFS4 RECLAIM_COMPLETE RPC failed: %d", status);
        chimera_nfs4_mount_fail(request, CHIMERA_VFS_EIO);
        return;
    }

    /* RFC 8881 §18.51.4: a duplicate global RECLAIM_COMPLETE yields
     * NFS4ERR_COMPLETE_ALREADY, which (like NFS4_OK) means reclaim is done.
     * Any other compound-level failure is fatal to the mount. */
    if (res->status != NFS4_OK &&
        res->status != NFS4ERR_COMPLETE_ALREADY) {
        chimera_nfsclient_error("NFS4 RECLAIM_COMPLETE compound failed: %d", res->status);
        chimera_nfs4_mount_fail(request, CHIMERA_VFS_EIO);
        return;
    }

    /* Reclaim phase declared complete; proceed to resolve the export root. */
    chimera_nfs4_mount_get_root_fh(server_thread, request);
} /* chimera_nfs4_mount_reclaim_complete_callback */

/*
 * Send the RECLAIM_COMPLETE compound (RFC 8881 §18.51).  A client that has
 * just established a new client ID and session must declare it has no state to
 * reclaim before issuing non-reclaim locking operations; otherwise the server
 * may (and chimera's server does) return NFS4ERR_GRACE for those operations.
 */
static void
chimera_nfs4_mount_reclaim_complete(
    struct chimera_nfs_client_server_thread *server_thread,
    struct chimera_vfs_request              *request)
{
    struct chimera_nfs_shared          *shared  = server_thread->shared;
    struct chimera_nfs_client_server   *server  = server_thread->server;
    struct chimera_nfs4_client_session *session = server->nfs4_session;
    struct COMPOUND4args                args;
    struct nfs_argop4                   argarray[2];

    memset(&args, 0, sizeof(args));
    args.tag.len      = 0;
    args.minorversion = 1;
    args.argarray     = argarray;
    args.num_argarray = 2;

    /* Op 0: SEQUENCE (slot fields filled by chimera_nfs4_compound_call). */
    argarray[0].argop = OP_SEQUENCE;

    /* Op 1: RECLAIM_COMPLETE, global (rca_one_fs == FALSE). */
    argarray[1].argop                         = OP_RECLAIM_COMPLETE;
    argarray[1].opreclaim_complete.rca_one_fs = 0;

    (void) session;

    chimera_nfs4_compound_call(
        server_thread->thread, shared, server_thread, request,
        &args, NULL, 0, 0, NULL, 0, 0,
        chimera_nfs4_mount_reclaim_complete_callback, request,
        chimera_nfs4_mount_reclaim_complete_retry, server_thread);
} /* chimera_nfs4_mount_reclaim_complete */

/*
 * EXCHANGE_ID + CREATE_SESSION are no longer issued here.  Session
 * establishment moved to the dedicated back-channel control thread
 * (chimera_nfs4_cb_establish_session in nfs4_cb.c), which runs them on a
 * persistent connection so the back channel survives this transient mount
 * connection; the mount resumes at chimera_nfs4_mount_resume_after_session().
 */

/*
 * Process mount after server connection is established
 */
static void
chimera_nfs4_mount_process_mount(
    struct chimera_nfs_client_server_thread *server_thread,
    struct chimera_vfs_request              *request)
{
    struct chimera_nfs_client_server *server = server_thread->server;
    struct chimera_nfs_shared        *shared = server_thread->shared;
    struct chimera_nfs_client_mount  *mount;
    struct chimera_nfs4_mount_ctx    *ctx;
    int                               i;
    const char                       *path = NULL;

    /* Parse path from "hostname:path" format */
    for (i = 0; i < request->mount.pathlen; i++) {
        if (request->mount.path[i] == ':') {
            path = request->mount.path + i + 1;
            break;
        }
    }

    if (!path) {
        chimera_nfsclient_error("NFS4 mount failed: invalid path %s", request->mount.path);
        request->status = CHIMERA_VFS_EINVAL;
        request->complete(request);
        return;
    }

    mount = calloc(1, sizeof(*mount));

    mount->server        = server;
    mount->nfsvers       = 4;
    mount->status        = CHIMERA_NFS_CLIENT_MOUNT_STATE_MOUNTING;
    mount->mount_request = request;

    memcpy(mount->path, path, strlen(path) + 1);

    evpl_mutex_lock(&shared->lock);
    DL_APPEND(shared->mounts, mount);
    evpl_mutex_unlock(&shared->lock);

    /* Store mount context in request */
    ctx                = request->plugin_data;
    ctx->server_thread = server_thread;
    ctx->mount         = mount;

    /* Establish the NFSv4.1 session on the persistent control connection (so the
     * back channel survives this transient mount connection), then resume here
     * via chimera_nfs4_mount_resume_after_session().  shared->lock is NOT held
     * across this async chain: the control thread (a different evpl thread) takes
     * shared->lock to publish server->nfs4_session, so holding it here would
     * deadlock the handoff. */
    chimera_nfs4_cb_establish_session(server_thread, request);
} /* chimera_nfs4_mount_process_mount */

/*
 * Resume a mount once its session exists (the control thread established it on
 * the back-channel connection).  RECLAIM_COMPLETE + root-FH run on this mount's
 * own connection, which binds to the session via bind-on-SEQUENCE.
 */
void
chimera_nfs4_mount_resume_after_session(
    struct chimera_nfs_client_server_thread *server_thread,
    struct chimera_vfs_request              *request)
{
    chimera_nfs4_mount_reclaim_complete(server_thread, request);
} /* chimera_nfs4_mount_resume_after_session */

/*
 * Callback after NFS4 NULL call (connection test)
 */
static void
chimera_nfs4_mount_null_callback(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    int                          status,
    void                        *private_data)
{
    struct chimera_vfs_request              *request       = private_data;
    struct chimera_nfs4_mount_ctx           *ctx           = request->plugin_data;
    struct chimera_nfs_client_server_thread *server_thread = ctx->server_thread;
    struct chimera_nfs_client_server        *server        = server_thread->server;
    struct chimera_nfs_shared               *shared        = server_thread->shared;

    if (status != 0) {
        chimera_nfsclient_error("NFS4 NULL call failed: %d", status);
        request->status = CHIMERA_VFS_EIO;
        request->complete(request);
        return;
    }

    evpl_mutex_lock(&shared->lock);
    server->state = CHIMERA_NFS_CLIENT_SERVER_STATE_DISCOVERED;
    evpl_mutex_unlock(&shared->lock);

    chimera_nfs4_mount_process_mount(server_thread, request);
} /* chimera_nfs4_mount_null_callback */

void
chimera_vfs_nfs4_mount(
    struct chimera_nfs_thread  *thread,
    struct chimera_nfs_shared  *shared,
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    const char                              *path     = request->mount.path;
    const char                              *hostname = NULL;
    struct chimera_nfs_client_server       **new_servers, *server = NULL;
    struct chimera_nfs_client_server_thread *server_thread;
    struct chimera_nfs4_mount_ctx           *ctx;
    int                                      hostnamelen = 0;
    int                                      i, idx = -1;
    int                                      need_discover = 0;
    int                                      port;
    enum evpl_protocol_id                    rdma_protocol;

    /* Parse hostname from "hostname:path" */
    for (i = 0; i < request->mount.pathlen; i++) {
        if (path[i] == ':') {
            hostname    = path;
            hostnamelen = i;
            break;
        }
    }

    if (hostnamelen == 0) {
        chimera_nfsclient_error("NFS4 mount: invalid path format (expected hostname:path)");
        request->status = CHIMERA_VFS_EINVAL;
        request->complete(request);
        return;
    }

    rdma_protocol = chimera_nfs4_mount_get_rdma_protocol(&request->mount.options,
                                                         shared->tcp_flavor);
    port = chimera_nfs4_mount_get_port(&request->mount.options,
                                       rdma_protocol ? CHIMERA_NFS4_RDMA_PORT : CHIMERA_NFS4_DEFAULT_PORT);

    evpl_mutex_lock(&shared->lock);

    /* Share connections only for the same endpoint and transport.  Separate
     * data servers can export the same path on different ports of one host. */
    for (i = 0; i < shared->max_servers; i++) {
        if (shared->servers[i] &&
            strncmp(shared->servers[i]->hostname, hostname, hostnamelen) == 0 &&
            shared->servers[i]->hostname[hostnamelen] == '\0' &&
            shared->servers[i]->nfsvers == 4 &&
            shared->servers[i]->nfs_port == port &&
            shared->servers[i]->rdma_protocol == rdma_protocol) {
            server = shared->servers[i];
            break;
        }
    }

    if (server) {
        server->refcnt++;

        if (server->state == CHIMERA_NFS_CLIENT_SERVER_STATE_DISCOVERING) {
            /* Someone else is discovering this server, wait for them */
            DL_APPEND(server->pending_mounts, request);
            evpl_mutex_unlock(&shared->lock);
            return;
        }
    } else {
        /* Find a free slot for the new server */
        for (i = 0; i < shared->max_servers; i++) {
            if (shared->servers[i] == NULL) {
                idx = i;
                break;
            }
        }

        if (idx < 0 || idx >= shared->max_servers) {
            /* Expand server array */
            shared->max_servers *= 2;
            new_servers          = calloc(shared->max_servers, sizeof(*new_servers));
            memcpy(new_servers, shared->servers, (shared->max_servers / 2) * sizeof(*new_servers));
            free(shared->servers);
            shared->servers = new_servers;
            idx             = i;
        }

        server          = calloc(1, sizeof(*server));
        server->state   = CHIMERA_NFS_CLIENT_SERVER_STATE_DISCOVERING;
        server->refcnt  = 1;
        server->nfsvers = 4;
        server->shared  = shared;

        /* Parse RDMA options */
        server->rdma_protocol = rdma_protocol;
        server->use_rdma      = server->rdma_protocol != 0;

        /* pNFS opt-in (default off); confirmed against eir_flags at EXCHANGE_ID. */
        server->pnfs_requested = chimera_nfs4_mount_get_pnfs(&request->mount.options);

        /* Fore-channel session slots to request at CREATE_SESSION. */
        server->requested_session_slots = chimera_nfs4_mount_get_session_slots(
            &request->mount.options, CHIMERA_NFS4_DEFAULT_SESSION_SLOTS);

        /* Endpoint selected before looking for a reusable connection. */
        server->nfs_port = port;

        strncpy(server->hostname, hostname, hostnamelen);
        server->hostname[hostnamelen] = '\0';

        shared->servers[idx] = server;
        server->index        = idx;

        evpl_mutex_init(&server->open_state_lock, NULL);

        need_discover = 1;

        DL_APPEND(server->pending_mounts, request);
    }

    evpl_mutex_unlock(&shared->lock);

    /* Create server thread context */
    server_thread         = calloc(1, sizeof(*server_thread));
    server_thread->thread = thread;
    server_thread->shared = shared;
    server_thread->server = server;

    /* Store context in request plugin_data */
    ctx                = request->plugin_data;
    ctx->server_thread = server_thread;

    if (thread->max_server_threads != shared->max_servers) {
        thread->max_server_threads = shared->max_servers;
        thread->server_threads     = realloc(thread->server_threads,
                                             thread->max_server_threads * sizeof(*thread->server_threads));
    }

    thread->server_threads[server->index] = server_thread;

    if (need_discover) {
        /* First mount to this server: create the shared endpoint. */
        server->nfs_endpoint = chimera_tcp_flavor_endpoint_create(
            shared->tcp_flavor, server->hostname, server->nfs_port);
    }

    /*
     * Every mount opens its OWN transient connection to the server.  The NFSv4.1
     * session and back channel live on the persistent control connection; this
     * connection only carries RECLAIM_COMPLETE + the root-FH lookup, which bind
     * to the session via bind-on-SEQUENCE.  A prior mount to the same server may
     * have come and gone (the control connection keeps the server alive), so a
     * reused server still needs a fresh connection here -- otherwise
     * server_thread->nfs_conn is NULL and RECLAIM_COMPLETE dereferences it.
     */
    {
        enum evpl_protocol_id proto = server->use_rdma
            ? server->rdma_protocol : shared->tcp_protocol;

        server_thread->nfs_conn = evpl_rpc2_client_connect(
            thread->rpc2_thread,
            proto,
            server->nfs_endpoint,
            NULL, 0, NULL);

        if (!server_thread->nfs_conn) {
            chimera_nfsclient_error("NFS4 mount: failed to connect to %s:%d",
                                    server->hostname, server->nfs_port);
            request->status = CHIMERA_VFS_EIO;
            request->complete(request);
            return;
        }

        chimera_nfsclient_info("NFS4 connecting to %s:%d", server->hostname, server->nfs_port);

        /* Send NULL call to verify the connection, then proceed to mount. */
        shared->nfs_v4.send_call_NFSPROC4_NULL(
            &shared->nfs_v4.rpc2,
            thread->evpl,
            server_thread->nfs_conn,
            NULL,
            0, 0, NULL, 0, 0,
            chimera_nfs4_mount_null_callback,
            request);
    }
} /* chimera_vfs_nfs4_mount */
