// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif // ifdef _WIN32

#include "nfs_internal.h"
#include "vfs/sdk/vfs_error.h"
#include "vfs/vfs_claim_types.h"
#include "vfs/vfs_claim.h"

static inline nfsstat4
chimera_nfs4_errno_to_nfsstat4(enum chimera_vfs_error err)
{
    switch (err) {
        case CHIMERA_VFS_OK:
            return NFS4_OK;
        case CHIMERA_VFS_EPERM:
            return NFS4ERR_PERM;
        case CHIMERA_VFS_ENOENT:
            return NFS4ERR_NOENT;
        case CHIMERA_VFS_EIO:
            return NFS4ERR_IO;
        case CHIMERA_VFS_ENXIO:
            return NFS4ERR_NXIO;
        case CHIMERA_VFS_EACCES:
            return NFS4ERR_ACCESS;
        case CHIMERA_VFS_EEXIST:
            return NFS4ERR_EXIST;
        case CHIMERA_VFS_EXDEV:
            return NFS4ERR_XDEV;
        case CHIMERA_VFS_ENOTDIR:
            return NFS4ERR_NOTDIR;
        case CHIMERA_VFS_EISDIR:
            return NFS4ERR_ISDIR;
        case CHIMERA_VFS_EINVAL:
            return NFS4ERR_INVAL;
        case CHIMERA_VFS_EFBIG:
            return NFS4ERR_FBIG;
        case CHIMERA_VFS_ENOSPC:
            return NFS4ERR_NOSPC;
        case CHIMERA_VFS_EROFS:
            return NFS4ERR_ROFS;
        case CHIMERA_VFS_EMLINK:
            return NFS4ERR_MLINK;
        case CHIMERA_VFS_ENAMETOOLONG:
            return NFS4ERR_NAMETOOLONG;
        case CHIMERA_VFS_ENOTEMPTY:
            return NFS4ERR_NOTEMPTY;
        case CHIMERA_VFS_EDQUOT:
            return NFS4ERR_DQUOT;
        case CHIMERA_VFS_ESTALE:
            return NFS4ERR_STALE;
        case CHIMERA_VFS_EBADCOOKIE:
            return NFS4ERR_NOT_SAME;
        case CHIMERA_VFS_EBADF:
            return NFS4ERR_BADHANDLE;
        case CHIMERA_VFS_ENOTSUP:
            return NFS4ERR_NOTSUPP;
        case CHIMERA_VFS_ENODATA:
            return NFS4ERR_NOXATTR;
        case CHIMERA_VFS_ERANGE:
            return NFS4ERR_XATTR2BIG;
        case CHIMERA_VFS_EOVERFLOW:
            return NFS4ERR_TOOSMALL;
        case CHIMERA_VFS_EFAULT:
            return NFS4ERR_SERVERFAULT;
        case CHIMERA_VFS_ESYMLINK:
            return NFS4ERR_SYMLINK;
        case CHIMERA_VFS_ELOOP:
            return NFS4ERR_SERVERFAULT;
        case CHIMERA_VFS_ERETRY:
            return NFS4ERR_DELAY;
        default:
            chimera_nfs_error("Unknown VFS error code: %d", err);
            return NFS4ERR_SERVERFAULT;
    } /* switch */
} /* chimera_nfs4_errno_to_nfsstat4 */

/* What a wait for the backend token ended with, as an NFS status.  OK, a bound
 * that passed (or a backend that asked the caller to try again) and a refusal
 * have their own answers; any other error is the generic mapping. */
static inline nfsstat4
chimera_nfs4_cover_status(enum chimera_vfs_error result)
{
    switch (result) {
        case CHIMERA_VFS_OK:
            return NFS4_OK;
        case CHIMERA_VFS_ERETRY:
            return NFS4ERR_DELAY;
        case CHIMERA_VFS_EACCES:
            return NFS4ERR_ACCESS;
        default:
            return chimera_nfs4_errno_to_nfsstat4(result);
    } /* switch */
} /* chimera_nfs4_cover_status */

/* The token bits an OPEN needs: the access it asks for, without the
 * want-delegation field that shares the word. */
static inline uint8_t
chimera_nfs4_open_cover_need(uint32_t share_access)
{
    uint8_t need = 0;

    if (share_access & OPEN4_SHARE_ACCESS_READ) {
        need |= CHIMERA_CLAIM_R;
    }
    if (share_access & OPEN4_SHARE_ACCESS_WRITE) {
        need |= CHIMERA_CLAIM_W;
    }
    return need;
} /* chimera_nfs4_open_cover_need */

/* A file the OPEN just created has no other holder and cannot be created a
 * second time, so its wait has no bound; any other OPEN can be retried. */
static inline uint32_t
chimera_nfs4_open_cover_bound(bool created)
{
    return created ? CHIMERA_VFS_COVER_UNBOUNDED : CHIMERA_VFS_COVER_BOUND_MS;
} /* chimera_nfs4_open_cover_bound */

enum chimera_nfs4_open_cover_outcome {
    CHIMERA_NFS4_OPEN_COVER_PROCEED,           /* install the state, offer a delegation */
    CHIMERA_NFS4_OPEN_COVER_PROCEED_NO_DELEG,  /* install the state, offer none */
    CHIMERA_NFS4_OPEN_COVER_ANSWER,            /* install nothing, answer the status */
};

/* What an OPEN does with the end of its wait.  An OPEN that created the file
 * must not answer an error: the create is done and a retry would find the
 * file already there. */
static inline enum chimera_nfs4_open_cover_outcome
chimera_nfs4_open_cover_outcome(
    bool                   created,
    enum chimera_vfs_error result)
{
    if (result == CHIMERA_VFS_OK) {
        return CHIMERA_NFS4_OPEN_COVER_PROCEED;
    }
    return created ? CHIMERA_NFS4_OPEN_COVER_PROCEED_NO_DELEG
                   : CHIMERA_NFS4_OPEN_COVER_ANSWER;
} /* chimera_nfs4_open_cover_outcome */

/* A refused range claim is DENIED, unless the backend only has no answer yet
 * (the client is told to try again) or refused the cover outright (a retry
 * would not help, so ACCESS). */
static inline nfsstat4
chimera_nfs4_claim_denied_status(const struct chimera_vfs_claim_conflict *c)
{
    if (c && c->retry) {
        return NFS4ERR_DELAY;
    }
    return (c && c->refused) ? NFS4ERR_ACCESS : NFS4ERR_DENIED;
} /* chimera_nfs4_claim_denied_status */

/*
 * Status for a data-path op -- READ, WRITE, COMMIT, LOCKT, SETATTR(size) and
 * the RFC 7862 sparse ops -- whose current filehandle is not a regular file.
 *
 * A directory is NFS4ERR_ISDIR and a symbolic link is NFS4ERR_SYMLINK; every
 * other non-regular type is NFS4ERR_INVAL.  This is deliberately NOT
 * chimera_nfs4_open_nonreg_status(): OPEN reports NFS4ERR_WRONG_TYPE for
 * fifos, sockets and devices under 4.1+, but the data-path ops must keep
 * answering INVAL for those -- pynfs RD7b/RD7c (st_read.testBlock/testChar)
 * assert INVAL exactly.  Splitting out the symlink arm is safe because
 * RFC 7530 Table 7 lists both SYMLINK and INVAL for a symlink cfh and pynfs
 * RD7a accepts either.
 */
static inline nfsstat4
chimera_nfs4_data_nonreg_status(mode_t mode)
{
    if (S_ISDIR(mode)) {
        return NFS4ERR_ISDIR;
    }
    if (S_ISLNK(mode)) {
        return NFS4ERR_SYMLINK;
    }
    return NFS4ERR_INVAL;
} /* chimera_nfs4_data_nonreg_status */

/*
 * Status for an RFC 7862 sparse op -- ALLOCATE, DEALLOCATE, SEEK -- whose
 * current filehandle is not a regular file.
 *
 * These are NFSv4.2-only, so there is no 4.0 minor version to be bug-compatible
 * with, and RFC 7862 §15.1.3/§15.4.3 make a non-regular CURRENT_FH
 * NFS4ERR_WRONG_TYPE.  A directory still answers NFS4ERR_ISDIR and a symlink
 * NFS4ERR_SYMLINK, the more specific errors both the RFC error tables and the
 * quint model predict; WRONG_TYPE covers the fifos, sockets and devices where
 * chimera_nfs4_data_nonreg_status has to keep saying INVAL for pynfs's sake.
 */
static inline nfsstat4
chimera_nfs4_sparse_nonreg_status(mode_t mode)
{
    if (S_ISDIR(mode)) {
        return NFS4ERR_ISDIR;
    }
    if (S_ISLNK(mode)) {
        return NFS4ERR_SYMLINK;
    }
    return NFS4ERR_WRONG_TYPE;
} /* chimera_nfs4_sparse_nonreg_status */
