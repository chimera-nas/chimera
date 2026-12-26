// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/export.h"

#include <stdint.h>
#include <stddef.h>
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif // ifdef _WIN32
#include "nfs_common.h"
#include "nfs_internal.h"

/* Static root file handle for the nfs4_root pseudo-filesystem */
static const uint8_t *nfs4_root_fh     = (const uint8_t *) "CHIMERA NFS4 ROOT FH";
static uint32_t       nfs4_root_fh_len = 21; /* strlen("CHIMERA NFS4 ROOT FH") */

/**
 * Check if a file handle corresponds to the NFSv4 root pseudo-filesystem.
 *
 * @param fh      Pointer to the file handle buffer.
 * @param fh_len  Length of the file handle buffer.
 * @return        1 if the file handle matches the NFSv4 root, 0 otherwise.
 */
static inline int
fh_is_nfs4_root(
    const uint8_t *fh,
    uint32_t       fh_len)
{
    return (fh_len == nfs4_root_fh_len) && (memcmp(fh, nfs4_root_fh, nfs4_root_fh_len) == 0);
} /* fh_is_nfs4_root */


/**
 * Retrieve the NFSv4 pseudo-root file handle.
 *
 * @param fh      Output buffer to receive the root file handle.
 * @param fh_len  Output pointer to receive the length of the file handle.
 */
static inline void
nfs4_root_get_fh(
    uint8_t  *fh,
    uint32_t *fh_len)
{
    memcpy(fh, nfs4_root_fh, nfs4_root_fh_len);
    *fh_len = nfs4_root_fh_len;
} /* nfs4_root_get_fh */

static inline int
chimera_nfs4_cred_has_mode_access(
    const struct chimera_vfs_attrs *attr,
    const struct chimera_vfs_cred  *cred,
    int                             need_read,
    int                             need_write,
    int                             need_exec)
{
    uint32_t mode = attr->va_mode;
    int      r, w, x;

    if (cred->uid == 0) {
        r = 1;
        w = 1;
        x = !!(mode & (S_IXUSR | S_IXGRP | S_IXOTH));
    } else if ((uint64_t) cred->uid == attr->va_uid) {
        r = !!(mode & S_IRUSR);
        w = !!(mode & S_IWUSR);
        x = !!(mode & S_IXUSR);
    } else {
        int in_group = ((uint64_t) cred->gid == attr->va_gid);

        if (!in_group) {
            for (uint32_t i = 0; i < cred->ngids; i++) {
                if ((uint64_t) cred->gids[i] == attr->va_gid) {
                    in_group = 1;
                    break;
                }
            }
        }

        if (in_group) {
            r = !!(mode & S_IRGRP);
            w = !!(mode & S_IWGRP);
            x = !!(mode & S_IXGRP);
        } else {
            r = !!(mode & S_IROTH);
            w = !!(mode & S_IWOTH);
            x = !!(mode & S_IXOTH);
        }
    }

    return (!need_read || r) &&
           (!need_write || w) &&
           (!need_exec || x);
} /* chimera_nfs4_cred_has_mode_access */

/**
 * Populate attributes for the NFSv4 pseudo-root directory.
 *
 * @param thread     Pointer to the NFS server thread context.
 * @param attr       Output pointer to the attribute structure to populate.
 * @param attr_mask  Attribute mask specifying which attributes to retrieve.
 */
SYMBOL_EXPORT void
nfs4_root_getattr(
    struct chimera_server_nfs_thread *thread,
    struct chimera_vfs_attrs         *attr,
    uint64_t                          attr_mask);

SYMBOL_EXPORT void
nfs4_root_lookup(
    struct chimera_server_nfs_thread *nfs_thread,
    struct nfs_request               *req);

/**
 * Enter an export from the namespace root: enforce the export's security
 * policy (NFS4ERR_WRONGSEC on violation), adopt its identity and squash
 * policy, and resolve full_path from the VFS root into the LOOKUP result
 * handle.  Completes the current LOOKUP op.
 *
 * @param nfs_thread Pointer to the NFS server thread context.
 * @param req        Pointer to the NFS request structure.
 * @param export     Export being entered (caller-owned snapshot or live).
 * @param full_path  VFS path to resolve (leading slashes ignored);
 *                   caller-owned, not retained after return.
 */
SYMBOL_EXPORT void
nfs4_root_lookup_export(
    struct chimera_server_nfs_thread *nfs_thread,
    struct nfs_request               *req,
    const struct chimera_nfs_export *export,
    const char                       *full_path);

/**
 * Callback for nfs4_root_export_fh_get.  On success fh/fh_len hold the "/"
 * export's resolved backend root FH; on failure fh is NULL.
 */
typedef void (*nfs4_root_export_fh_callback_t)(
    enum chimera_vfs_error            error_code,
    const uint8_t                    *fh,
    uint32_t                          fh_len,
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req);

/**
 * Obtain the "/" export's backend root FH, from the shared cache when warm or
 * by resolving the export's path (priming the cache) when not.  The callback
 * may run synchronously.  Fails with CHIMERA_VFS_ENOENT when no "/" export is
 * configured.
 */
SYMBOL_EXPORT void
nfs4_root_export_fh_get(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    nfs4_root_export_fh_callback_t    callback);

/**
 * As nfs4_root_export_fh_get, but always resolves the export's path afresh
 * (re-priming the cache) instead of serving the cached FH.  Used by PUTROOTFH
 * so a backend whose root FH changed (e.g. a remount under a live export)
 * heals on the next mount rather than serving a stale handle forever.
 */
SYMBOL_EXPORT void
nfs4_root_export_fh_resolve(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    nfs4_root_export_fh_callback_t    callback);

/**
 * Decide whether the request's current filehandle is the root of the "/"
 * export, and continue the operation via resume(thread, req, at_root_export).
 * The decision is immediate (and resume runs synchronously) unless the root
 * FH cache is cold and req's handle was minted under the "/" export, in which
 * case the export path is resolved first.  With no "/" export configured this
 * is a cheap lockless check that always resumes with at_root_export == 0.
 */
SYMBOL_EXPORT void
nfs4_root_junction_check(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    nfs4_root_junction_resume_t       resume);

/**
 * Shared PUTROOTFH/PUTPUBFH implementation: install the NFSv4 namespace root
 * (the "/" export's real backend root when one is configured, the synthetic
 * pseudo-root otherwise) as the current filehandle and complete the op.
 */
void
chimera_nfs4_putrootfh_common(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req);

/**
 * Populate directory entries for the NFSv4 pseudo-root directory.
 *
 * @param thread Pointer to the NFS server thread context.
 * @param req    Pointer to the NFS request structure.
 */
SYMBOL_EXPORT void
nfs4_root_readdir(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req);


void
chimera_nfs4_access(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_getfh(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_putrootfh(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_verify(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_nverify(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_putpubfh(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_renew(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_release_lockowner(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_putfh(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_savefh(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_restorefh(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_link(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_rename(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

SYMBOL_EXPORT void
chimera_nfs4_getattr(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_setattr(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_lookup(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_openattr(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_lookupp(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_read(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_write(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_copy(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_commit(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_open(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

/*
 * Resume an OPEN that parked on a 4.0 CB_NULL probe (see
 * NFS4_CB_GRANT_DEFER in nfs4_callback.h).  Called by
 * nfs4_cb_null_complete on the channel's owner thread, once cb_state has
 * been written to UP or DOWN.  Re-runs the delegation grant decision and
 * completes the OPEN.
 */
void
chimera_nfs4_open_resume_after_probe(
    struct nfs_request *req);

void
chimera_nfs4_create(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_readdir(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_readlink(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_remove(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_close(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_delegreturn(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_delegpurge(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_setclientid(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_renew(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_open_confirm(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_open_downgrade(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_release_lockowner(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_setclientid_confirm(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_exchange_id(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_create_session(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_destroy_session(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_destroy_clientid(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

/* The reply of a successful SEQUENCE (exported for the tests of its flags). */
SYMBOL_EXPORT void
nfs4_sequence_fill_resok(
    struct SEQUENCE4res  *res,
    struct nfs4_session  *session,
    struct SEQUENCE4args *args);

void
chimera_nfs4_sequence(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_reclaim_complete(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_test_stateid(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_set_ssv(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_free_stateid(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_backchannel_ctl(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_bind_conn_to_session(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_secinfo(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_secinfo_no_name(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_allocate(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_deallocate(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_seek(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_read_plus(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_io_advise(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_write_same(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_clone(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

/* pNFS (NFSv4.1 file layout) operations — see nfs4_pnfs.c */
void
chimera_nfs4_getdeviceinfo(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_getdevicelist(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_layoutget(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_layoutreturn(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_layoutcommit(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_layoutstats(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_layouterror(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_getxattr(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_setxattr(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_listxattrs(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_removexattr(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

SYMBOL_EXPORT void
chimera_nfs4_lock(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

SYMBOL_EXPORT void
chimera_nfs4_lockt(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

SYMBOL_EXPORT void
chimera_nfs4_locku(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop);

void
chimera_nfs4_compound_process(
    struct nfs_request *req,
    nfsstat4            status);

/* Validate that [p, p+len) is well-formed UTF-8 (RFC 3629): rejects stray
 * continuation bytes, overlong encodings, UTF-16 surrogates, the U+FFFE/FFFF
 * non-characters, and anything above U+10FFFF. Returns true if well-formed. */
/*
 * NFS4.1 "current stateid" (RFC 8881 §16.2.3.1.2).  The special value
 * { seqid = 1, other = all zeros } means "use the COMPOUND's current stateid",
 * which stateid-returning operations (OPEN, LOCK, OPEN_DOWNGRADE, ...) set.
 */
static inline bool
chimera_nfs4_stateid_is_current(const struct stateid4 *sid)
{
    static const uint8_t zero[NFS4_OTHER_SIZE] = { 0 };

    return sid->seqid == 1 &&
           memcmp(sid->other, zero, NFS4_OTHER_SIZE) == 0;
} /* chimera_nfs4_stateid_is_current */

/* Record the current stateid produced by a stateid-returning op (4.1+). */
static inline void
chimera_nfs4_set_current_stateid(
    struct nfs_request    *req,
    const struct stateid4 *sid)
{
    if (req->minorversion >= 1) {
        req->current_stateid       = *sid;
        req->current_stateid_valid = true;
    }
} /* chimera_nfs4_set_current_stateid */

/* Clear the COMPOUND's current stateid -- done by ops that change the current
 * filehandle (RFC 8881 §16.2.3.1.2). */
static inline void
chimera_nfs4_clear_current_stateid(struct nfs_request *req)
{
    req->current_stateid_valid = false;
} /* chimera_nfs4_clear_current_stateid */

/* What `req` may reach by stateid; see struct nfs_state_scope. */
static inline struct nfs_state_scope
chimera_nfs4_request_scope(const struct nfs_request *req)
{
    struct nfs_state_scope scope;

    scope.acceptor       = req->acceptor_principal;
    scope.has_session    = req->minorversion != 0;
    scope.session_client = NULL;
    if (scope.has_session && req->session) {
        scope.session_client = req->session->client_unified;
    }
    return scope;
} /* chimera_nfs4_request_scope */

/* Acquire the state of a stateid that `req` presented.  Every operation that
 * takes a stateid from the wire comes through here, so none can use state
 * outside the scope of its request. */
static inline nfsstat4
chimera_nfs4_state_acquire(
    const struct nfs_request *req,
    struct nfs_state_table   *table,
    const struct stateid4    *sid,
    uint8_t                   want_type,
    void                    **out_state,
    uint8_t                  *out_type)
{
    struct nfs_state_scope scope = chimera_nfs4_request_scope(req);

    return nfs_state_table_acquire_scoped(table, &scope, sid, want_type,
                                          out_state, out_type);
} /* chimera_nfs4_state_acquire */

/* If `sid` is the special current-stateid value, replace it in place with the
 * COMPOUND's current stateid (4.1+).  No-op otherwise. */
static inline void
chimera_nfs4_resolve_current_stateid(
    struct nfs_request *req,
    struct stateid4    *sid)
{
    if (req->minorversion >= 1 &&
        req->current_stateid_valid &&
        chimera_nfs4_stateid_is_current(sid)) {
        *sid = req->current_stateid;
    }
} /* chimera_nfs4_resolve_current_stateid */

/* Grace gate (nfs_recovery_op_check) for an op on the current filehandle.  The
 * answer depends on the backend only in grace, where a session backend
 * (CHIMERA_VFS_CAP_CLAIM_SESSION) turns NFS4ERR_GRACE for LOCK, LOCKT and I/O
 * into NFS4_OK; every other refusal, the claims-lost window's included, is
 * the same for any backend.  So the file's backend is looked up only when the
 * gate refuses without it -- in grace, or for LOCK and LOCKT while the
 * claims-lost window is open -- and any other request pays nothing for it. */
static inline nfsstat4
chimera_nfs4_grace_check(
    struct nfs_request      *req,
    const struct nfs_client *client,
    enum nfs_recovery_op     op,
    bool                     is_reclaim)
{
    struct nfs_recovery *rec    = &req->thread->shared->nfs4_recovery;
    nfsstat4             status = nfs_recovery_op_check(rec, client, op,
                                                        is_reclaim, false);

    if (status == NFS4ERR_GRACE &&
        (chimera_vfs_module_capabilities(req->thread->vfs_thread,
                                         req->fh, req->fhlen) &
         CHIMERA_VFS_CAP_CLAIM_SESSION)) {
        status = nfs_recovery_op_check(rec, client, op, is_reclaim, true);
    }
    return status;
} /* chimera_nfs4_grace_check */

/* Whether a conflict found for a non-reclaim LOCK or LOCKT on a file of
 * `module` is answered NFS4ERR_GRACE instead of NFS4ERR_DENIED. */
static inline bool
chimera_nfs4_conflict_is_grace(
    struct nfs_request              *req,
    const struct chimera_vfs_module *module)
{
    return nfs_recovery_conflict_is_grace(
        &req->thread->shared->nfs4_recovery,
        module->capabilities & CHIMERA_VFS_CAP_CLAIM_SESSION);
} /* chimera_nfs4_conflict_is_grace */

/* The answer to `client`'s reclaim LOCK that was not granted (`result`,
 * `conflict`), on a file whose backend declares a reclaim retry window of
 * `window_s` seconds.
 *   - A holder being recalled, or a backend that could not decide (an I/O or
 *     transport error): NFS4ERR_DELAY.  Both are transient; the recall has its
 *     own revoke deadline and grace bounds the rest.
 *   - The backend's retry: NFS4ERR_DELAY until the window has passed since
 *     the client entered the recovery set, NFS4ERR_RECLAIM_CONFLICT after: by
 *     then only a live holder can be answered "retry".
 *   - A refusal, by the backend or the claim core: NFS4ERR_RECLAIM_CONFLICT.
 *     The range is not the client's to take back. */
static inline nfsstat4
chimera_nfs4_reclaim_denied_status(
    struct nfs_recovery                     *rec,
    const struct nfs_client                 *client,
    uint32_t                                 window_s,
    enum chimera_vfs_claim_result            result,
    const struct chimera_vfs_claim_conflict *conflict)
{
    if (result == CHIMERA_CLAIM_BREAKING ||
        (conflict && (conflict->breaking || conflict->error))) {
        return NFS4ERR_DELAY;
    }
    if (conflict && conflict->retry) {
        return nfs_recovery_reclaim_window_passed(rec, client, window_s)
            ? NFS4ERR_RECLAIM_CONFLICT : NFS4ERR_DELAY;
    }
    return NFS4ERR_RECLAIM_CONFLICT;
} /* chimera_nfs4_reclaim_denied_status */

static inline bool
chimera_nfs4_utf8_valid(
    const char *data,
    uint32_t    len)
{
    const unsigned char *p = (const unsigned char *) data;
    uint32_t             i;

    for (i = 0; i < len; ) {
        unsigned char c     = p[i];
        uint32_t      extra = 0;

        if (c < 0x80) {
            i++;
            continue;
        } else if (c < 0xC2) {
            /* 0x80-0xBF: stray continuation byte; 0xC0-0xC1: overlong encoding */
            return false;
        } else if (c < 0xE0) {
            extra = 1;
        } else if (c < 0xF0) {
            unsigned char c2;
            /* 3-byte sequence: need at least one more byte to range-check */
            if (i + 1 >= len || (p[i + 1] & 0xC0) != 0x80) {
                return false;
            }
            c2    = p[i + 1];
            extra = 2;
            /* 0xE0 0x80-0x9F: overlong (encodes U+0000-U+07FF in 3 bytes) */
            if (c == 0xE0 && c2 < 0xA0) {
                return false;
            }
            /* 0xED 0xA0-0xBF: surrogate (U+D800-U+DFFF) */
            if (c == 0xED && c2 >= 0xA0) {
                return false;
            }
            /* 0xEF 0xBF 0xBE/0xBF: U+FFFE and U+FFFF are non-characters */
            if (c == 0xEF && c2 == 0xBF && i + 2 < len) {
                unsigned char c3 = p[i + 2];
                if (c3 == 0xBE || c3 == 0xBF) {
                    return false;
                }
            }
        } else if (c <= 0xF4) {
            unsigned char c2;
            /* 4-byte sequence: need at least one more byte to range-check */
            if (i + 1 >= len || (p[i + 1] & 0xC0) != 0x80) {
                return false;
            }
            c2    = p[i + 1];
            extra = 3;
            /* 0xF0 0x80-0x8F: overlong (encodes U+0000-U+FFFF in 4 bytes) */
            if (c == 0xF0 && c2 < 0x90) {
                return false;
            }
            /* 0xF4 0x90-0xBF: above U+10FFFF */
            if (c == 0xF4 && c2 > 0x8F) {
                return false;
            }
        } else {
            return false;
        }

        i++;
        while (extra--) {
            if (i >= len || (p[i] & 0xC0) != 0x80) {
                return false;
            }
            i++;
        }
    }

    return true;
} /* chimera_nfs4_utf8_valid */

static inline nfsstat4
chimera_nfs4_validate_name(const xdr_opaque *name)
{
    const char *p = (const char *) name->data;
    uint32_t    i;

    if (name->len == 0) {
        return NFS4ERR_INVAL;
    }

    if (name->len > 255) {
        return NFS4ERR_NAMETOOLONG;
    }

    if ((name->len == 1 && p[0] == '.') ||
        (name->len == 2 && p[0] == '.' && p[1] == '.')) {
        return NFS4ERR_BADNAME;
    }

    /* A component name may not contain a path separator or NUL. */
    for (i = 0; i < name->len; i++) {
        if (p[i] == '/' || p[i] == '\0') {
            return NFS4ERR_BADCHAR;
        }
    }

    if (!chimera_nfs4_utf8_valid(p, name->len)) {
        return NFS4ERR_INVAL;
    }

    return NFS4_OK;
} /* chimera_nfs4_validate_name */

/*
 * Fill in the result of an operation that will not be dispatched, with the
 * status it is to fail on.  Zeroes the result, sets its discriminant from the
 * argument, and releases any WRITE payload the XDR unmarshal cloned -- which
 * nothing else will, because the op never runs.
 *
 * Used by the compound dispatcher for an op refused before dispatch, and by the
 * SEQUENCE handler to place NFS4ERR_RETRY_UNCACHED_REP on the operation after
 * SEQUENCE, where RFC 8881 Section 2.10.6.1.3 requires it to go.
 */
void
nfs4_fail_undispatched_op(
    struct chimera_server_nfs_thread *thread,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop,
    nfsstat4                          status);

/* Test only: release COMPOUNDs parked by the test gate, unrun (see
 * nfs4_compound_test_gate.h). */
void
nfs4_compound_gate_thread_destroy(
    struct chimera_server_nfs_thread *thread);

/* True if the WRITE's payload is the RFC 8166 Read chunk the rpc2 request still
 * owns, rather than XDR clones the WRITE handler would have taken over (see the
 * take_read_chunk call in chimera_nfs4_write).  Releasing those drops a
 * reference the request frees again. */
static inline bool
nfs4_write_data_in_read_chunk(
    const struct nfs_request *req,
    const struct nfs_argop4  *ap)
{
    const struct evpl_rpc2_rdma_chunk *rc = req->encoding ?
        req->encoding->read_chunk : NULL;

    return rc && rc->niov && ap->opwrite.data.iov == rc->iov;
} /* nfs4_write_data_in_read_chunk */

static inline void
chimera_nfs4_compound_complete(
    struct nfs_request *req,
    nfsstat4            status)
{
    struct chimera_server_nfs_thread *thread = req->thread;

    if (status != NFS4_OK) {
        req->res_compound.status = status;

        /* Set the status for the failed operation */
        req->res_compound.resarray[req->index].opillegal.status = status;

        /* XDR unmarshall of any WRITE4args in the compound clones the data
         * iovecs (via xdr_iovec_copy_private / evpl_iovec_clone), taking a
         * +1 refcount that is normally dropped by chimera_nfs4_write_complete.
         * When a prior op fails and the compound is truncated, those
         * WRITE ops never dispatch and their clones would leak.  Release
         * the unmarshalled iovecs of every WRITE past the failed op.  Over RDMA
         * a WRITE's payload is the Read chunk the rpc2 request still owns and
         * frees itself (see nfs4_write_data_in_read_chunk), so that one is left alone. */
        for (uint32_t i = req->index + 1; i < req->args_compound->num_argarray;
             i++) {
            struct nfs_argop4 *ap = &req->args_compound->argarray[i];
            if (ap->argop == OP_WRITE && ap->opwrite.data.niov &&
                !nfs4_write_data_in_read_chunk(req, ap)) {
                evpl_iovecs_release(thread->evpl,
                                    ap->opwrite.data.iov,
                                    ap->opwrite.data.niov);
                ap->opwrite.data.niov = 0;
            }
        }

        /* Per RFC 7530 section 15.2, the response must only include
         * operations up to and including the one that failed. Truncate
         * num_resarray so that the XDR encoder does not attempt to
         * serialize subsequent entries whose resop discriminant is
         * uninitialized, which produces a malformed response. */
        req->res_compound.num_resarray = req->index + 1;
        req->index                     = req->res_compound.num_resarray;
    }

    if (thread->active) {
        thread->again = 1;
    } else {
        req->index++;
        chimera_nfs4_compound_process(req, status);
    }

} /* chimera_nfs4_compound_complete */

void
chimera_nfs4_null(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data);

void
chimera_nfs4_compound(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct COMPOUND4args      *args,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data);
