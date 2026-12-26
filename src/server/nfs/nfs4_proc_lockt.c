// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include <string.h>
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */
#include <xxhash.h>

#include "nfs4_procs.h"
#include "nfs4_status.h"
#include "nfs4_state.h"
#include "nfs4_session.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_claim.h"

/* Fill the LOCKT DENIED reply from a conflict on a file of `module`, whether
 * this node found it or the backend did.  During grace on a session backend
 * the holder may be a range nobody reclaims, gone once grace ends, so the
 * answer is NFS4ERR_GRACE: ask again, rather than DENIED. */
static void
chimera_nfs4_lockt_fill_denied(
    struct nfs_request                      *req,
    const struct chimera_vfs_module         *module,
    const struct chimera_vfs_claim_conflict *conflict)
{
    struct LOCKT4res *res = &req->res_compound.resarray[req->index].oplockt;

    if (chimera_nfs4_conflict_is_grace(req, module)) {
        res->status = NFS4ERR_GRACE;
        return;
    }

    res->status        = NFS4ERR_DENIED;
    res->denied.offset = conflict->offset;
    /* conflict->length already uses UINT64_MAX for a to-EOF holder, so it
     * maps directly to the NFSv4 denied length. */
    res->denied.length = conflict->length;
    /* WRITE_LT iff the holder writes: a write delegation (CW) must report
     * WRITE_LT though it holds no LW. */
    res->denied.locktype = (conflict->used & (CHIMERA_CLAIM_W |
                                              CHIMERA_CLAIM_CW |
                                              CHIMERA_CLAIM_LW))
                           ? WRITE_LT : READ_LT;
    nfs4_fill_denied_owner(&req->thread->shared->nfs4_shared_clients,
                           conflict, &res->denied.owner,
                           req->encoding->dbuf);
} /* chimera_nfs4_lockt_fill_denied */

/* Backend answer to the LOCKT probe.  Runs once, possibly inline inside
 * chimera_vfs_claim_backend_test_range.  It releases the handle the probe
 * held and completes the compound. */
static void
chimera_nfs4_lockt_backend_complete(
    enum chimera_vfs_error                     error_code,
    uint8_t                                    granted,
    uint64_t                                   token,
    const struct chimera_claim_range_conflict *bconflict,
    void                                      *private_data)
{
    struct nfs_request               *req    = private_data;
    struct LOCKT4res                 *res    = &req->res_compound.resarray[req->index].oplockt;
    const struct chimera_vfs_module  *module = req->handle->vfs_module;
    struct chimera_vfs_claim_conflict conflict;

    (void) granted;
    (void) token;

    chimera_vfs_release(req->thread->vfs_thread, req->handle);
    req->handle = NULL;

    if (error_code == CHIMERA_VFS_ENOTSUP) {
        /* The backend does not arbitrate byte ranges, so no other node can
         * hold one through it. */
        res->status = NFS4_OK;
    } else if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
    } else if (!bconflict || bconflict->type == CHIMERA_VFS_LOCK_UNLOCK) {
        res->status = NFS4_OK;
    } else {
        /* The holder lives on another node, so the backend gives only the
         * range and the pid.  The owner stays empty in the DENIED reply. */
        memset(&conflict, 0, sizeof(conflict));
        conflict.offset = bconflict->offset;
        conflict.length = bconflict->length;
        conflict.used   = (bconflict->type == CHIMERA_VFS_LOCK_WRITE)
            ? (CHIMERA_CLAIM_LR | CHIMERA_CLAIM_LW) : CHIMERA_CLAIM_LR;
        chimera_nfs4_lockt_fill_denied(req, module, &conflict);
    }

    /* LOCKT NFS4ERR_DENIED is a successful query result. */
    chimera_nfs4_compound_complete(req, res->status);
} /* chimera_nfs4_lockt_backend_complete */

/* The claim session of the client issuing the LOCKT.  4.1+ names the client
 * through the session; 4.0 through the clientid in the lock owner, which the
 * top of chimera_nfs4_lockt already validated.  0 when the client is gone. */
static uint64_t
chimera_nfs4_lockt_claim_session(
    struct nfs_request      *req,
    const struct LOCKT4args *args)
{
    uint64_t             id = 0;
    struct nfs4_session *s;

    if (req->minorversion > 0 && req->session && req->session->client_unified) {
        return req->session->client_unified->claim_session_id;
    }

    s = nfs4_session_find_by_clientid(&req->thread->shared->nfs4_shared_clients,
                                      args->owner.clientid);
    if (s) {
        if (s->client_unified) {
            id = s->client_unified->claim_session_id;
        }
        nfs4_session_put_for(s, NFS4_REF_CALLER);
    }
    return id;
} /* chimera_nfs4_lockt_claim_session */

/* The probe proper, once the file is known to be a regular file and, for a
 * backend that keeps a token, the token covers the probe. */
static void
chimera_nfs4_lockt_run_probe(struct nfs_request *req)
{
    struct LOCKT4args                *args      = &req->args_compound->argarray[req->index].oplockt;
    struct LOCKT4res                 *res       = &req->res_compound.resarray[req->index].oplockt;
    struct chimera_vfs_open_handle   *handle    = req->handle;
    struct chimera_vfs_state         *vfs_state = req->thread->vfs->vfs_state;
    struct chimera_vfs_file_state    *file_state;
    struct chimera_vfs_claim          probe;
    struct chimera_claim_owner        owner;
    struct chimera_vfs_claim_conflict conflict;
    enum chimera_vfs_claim_result     result;
    uint64_t                          vfs_length;
    uint8_t                           exclusive;

    /* NFSv4 and the claim core both use UINT64_MAX as the "to EOF"
     * sentinel, so the wire length passes through unchanged. */
    vfs_length = args->length;

    memset(&owner, 0, sizeof(owner));
    owner.proto = CHIMERA_CLAIM_PROTO_NFSV4;
    /* RFC 8881 §2.4: in 4.1+ the client is identified by the session, not by
     * the clientid embedded in lock_owner4 -- clients routinely leave that
     * field zero or stale.  LOCK registers its claims under the server-assigned
     * client id (nfs4_proc_lock.c), so keying the probe on the wire field would
     * make the caller's own locks look foreign and defeat the SHOULD-exclude-
     * self rule of RFC 7530 §16.11.5. */
    if (req->minorversion > 0 && req->session && req->session->client_unified) {
        owner.client_key = req->session->client_unified->client_id;
    } else {
        owner.client_key = args->owner.clientid;
    }
    owner.owner_lo = XXH3_64bits(args->owner.owner.data,
                                 args->owner.owner.len);
    owner.owner_hi = 0;
    nfs_claim_owner_set_session(&owner, chimera_nfs4_lockt_claim_session(req, args), false);

    chimera_vfs_claim_init_range(&probe,
                                 !(args->locktype == READ_LT ||
                                   args->locktype == READW_LT),
                                 /*smb=*/ false,
                                 args->offset, vfs_length,
                                 &owner);

    exclusive = !(args->locktype == READ_LT || args->locktype == READW_LT);

    /* Node-local holders first: the backend's F_GETLK-style answer does not
     * see this process's own locks, so this check must run either way. */
    file_state = chimera_vfs_state_get(vfs_state,
                                       handle->fh, handle->fh_len,
                                       handle->fh_hash, false);

    if (file_state) {
        memset(&conflict, 0, sizeof(conflict));
        conflict.length = UINT64_MAX;

        result = chimera_vfs_claim_test(file_state, &probe, &conflict);

        if (result != CHIMERA_CLAIM_GRANTED) {
            chimera_nfs4_lockt_fill_denied(req, handle->vfs_module, &conflict);
            chimera_vfs_state_put(vfs_state, file_state);
            chimera_vfs_release(req->thread->vfs_thread, handle);
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
    }

    /* Nothing on this node conflicts.  Holders on other nodes are visible only
     * to the backend, and this node may hold no state for the file at all, so
     * ask the backend whether or not file_state exists.  The callback releases
     * the handle and completes the compound. */
    chimera_vfs_claim_backend_test_range(req->thread->vfs_thread, vfs_state,
                                         file_state,
                                         handle->fh, handle->fh_len,
                                         handle->fh_hash,
                                         exclusive,
                                         args->offset, vfs_length, &owner,
                                         chimera_nfs4_lockt_backend_complete,
                                         req);

    if (file_state) {
        chimera_vfs_state_put(vfs_state, file_state);
    }
} /* chimera_nfs4_lockt_run_probe */

static void
chimera_nfs4_lockt_cover_done(
    enum chimera_vfs_error result,
    void                  *private_data)
{
    struct nfs_request *req = private_data;

    if (result == CHIMERA_VFS_OK) {
        chimera_nfs4_lockt_run_probe(req);
        return;
    }

    nfsstat4            status = chimera_nfs4_cover_status(result);

    chimera_vfs_release(req->thread->vfs_thread, req->handle);
    req->handle                                           = NULL;
    req->res_compound.resarray[req->index].oplockt.status = status;
    chimera_nfs4_compound_complete(req, status);
} /* chimera_nfs4_lockt_cover_done */

static void
chimera_nfs4_lockt_probe(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct nfs_request             *req    = private_data;
    struct LOCKT4args              *args   = &req->args_compound->argarray[req->index].oplockt;
    struct LOCKT4res               *res    = &req->res_compound.resarray[req->index].oplockt;
    struct chimera_vfs_open_handle *handle = req->handle;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_vfs_release(req->thread->vfs_thread, handle);
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* RFC 7530 §16.11.4: byte-range locking is defined only for regular
     * files.  A directory target is NFS4ERR_ISDIR; any other non-regular
     * type is NFS4ERR_INVAL. */
    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) && !S_ISREG(attr->va_mode)) {
        chimera_vfs_release(req->thread->vfs_thread, handle);
        res->status = chimera_nfs4_data_nonreg_status(attr->va_mode);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* A backend that keeps a token must see the probe before it answers: the
     * wait takes nothing, so no claim exists and nothing is kept after the
     * token's idle stamp.  Any other backend goes straight to the probe. */
    if (chimera_vfs_backend_has_token(req->thread->vfs_thread, handle->fh, handle->fh_len)) {
        chimera_vfs_cover_wait(req->thread->vfs_thread, &req->cred,
                               handle->fh, handle->fh_len, handle->fh_hash,
                               (args->locktype == READ_LT || args->locktype == READW_LT) ?
                               CHIMERA_CLAIM_R : CHIMERA_CLAIM_W,
                               CHIMERA_VFS_COVER_BOUND_MS,
                               chimera_nfs4_lockt_cover_done, req);
        return;
    }

    chimera_nfs4_lockt_run_probe(req);
} /* chimera_nfs4_lockt_probe */

static void
chimera_nfs4_lockt_open_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request *req  = private_data;
    struct LOCKT4args  *args = &req->args_compound->argarray[req->index].oplockt;
    struct LOCKT4res   *res  = &req->res_compound.resarray[req->index].oplockt;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* RFC 7530 §16.11.4: same length rules as LOCK */
    if (args->length == 0 ||
        (args->length != UINT64_MAX && args->offset > UINT64_MAX - args->length)) {
        chimera_vfs_release(req->thread->vfs_thread, handle);
        res->status = NFS4ERR_INVAL;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* Fetch the target's type before probing -- LOCKT is only valid on a
     * regular file (see chimera_nfs4_lockt_probe). */
    req->handle = handle;
    chimera_vfs_getattr(req->thread->vfs_thread, &req->cred, handle,
                        CHIMERA_VFS_ATTR_MASK_STAT,
                        chimera_nfs4_lockt_probe, req);
} /* chimera_nfs4_lockt_open_complete */

void
chimera_nfs4_lockt(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct LOCKT4args *args = &argop->oplockt;
    struct LOCKT4res  *res  = &resop->oplockt;

    if (req->fhlen == 0) {
        res->status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_compound_complete(req, res->status);
        return;
    }

    /* RFC 7530 §9.6.2: inside the server-reboot grace window the byte-range
     * locks held before the restart have not all been reclaimed, so LOCKT
     * would report a range as available that another client is about to
     * reclaim.  Refuse it with NFS4ERR_GRACE rather than answer from
     * half-rebuilt state.  A session backend holds every node's ranges, so
     * there the probe runs and only a conflict is NFS4ERR_GRACE
     * (chimera_nfs4_lockt_fill_denied). */
    {
        nfsstat4 g_status = chimera_nfs4_grace_check(
            req, NULL, NFS_RECOVERY_OP_LOCKT, false);

        if (g_status != NFS4_OK) {
            res->status = g_status;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
    }

    /* RFC 7530 §9.1.4: the lock-owner names a clientid; reject one the server
     * has no record of.  4.1+ identifies the client via the session instead. */
    if (req->minorversion == 0) {
        struct nfs4_session *s = nfs4_session_find_by_clientid(
            &thread->shared->nfs4_shared_clients, args->owner.clientid);
        if (s) {
            nfsstat4 acc = nfs4_clientid_acceptor_status(
                &thread->shared->nfs4_shared_clients, args->owner.clientid,
                req->acceptor_principal);

            if (acc != NFS4_OK) {
                nfs4_session_put_for(s, NFS4_REF_CALLER);
                res->status = acc;
                chimera_nfs4_compound_complete(req, res->status);
                return;
            }
            /* RFC 7530 §9.5: LOCKT is a clientid-bearing operation and renews
             * all of the client's leases. */
            nfs_client_touch(s->client_unified);
            nfs4_session_put_for(s, NFS4_REF_CALLER);
        } else {
            res->status = NFS4ERR_STALE_CLIENTID;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
    }

    /* LOCKT operates on CURRENT_FH - open it temporarily to validate. */
    chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                        req->fh,
                        req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED |
                        CHIMERA_VFS_OPEN_PATH |
                        CHIMERA_VFS_OPEN_NOFOLLOW,
                        chimera_nfs4_lockt_open_complete,
                        req);
} /* chimera_nfs4_lockt */
