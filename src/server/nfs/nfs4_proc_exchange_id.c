// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/platform.h"
#include "common/thread.h"
#include "nfs4_procs.h"
#include "nfs4_recovery.h"
#include "server/server.h"
#include "vfs/vfs_pnfs.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "nfs4_registration.h"
#include "evpl/evpl_rpc2.h"

/* Flag bits a client is permitted to set in eia_flags (RFC 8881 §18.35.3).
 * EXCHGID4_FLAG_CONFIRMED_R is result-only; any other bit is undefined. */
#define NFS4_EID_VALID_INPUT_FLAGS                                       \
        (EXCHGID4_FLAG_SUPP_MOVED_REFER | EXCHGID4_FLAG_SUPP_MOVED_MIGR |     \
         EXCHGID4_FLAG_BIND_PRINC_STATEID | EXCHGID4_FLAG_USE_NON_PNFS |      \
         EXCHGID4_FLAG_USE_PNFS_MDS | EXCHGID4_FLAG_USE_PNFS_DS |             \
         EXCHGID4_FLAG_UPD_CONFIRMED_REC_A)

/* State-management operations chimera enforces under SP4_MACH_CRED, as a
 * bitmap4 (RFC 8881 §2.10.8.3): DELEGPURGE(7) in word 0, and
 * BIND_CONN_TO_SESSION(41), EXCHANGE_ID(42), CREATE_SESSION(43),
 * DESTROY_SESSION(44), DESTROY_CLIENTID(57) in word 1.  Bit op N is
 * word[N/32] bit (N%32).
 *
 * This is exactly the set §18.35.3 names as the one a client typically
 * requests, and the set whose members the result spo_must_enforce MUST include
 * whenever the client asked for them.  Advertising the whole set unconditionally
 * -- which §18.35.3 permits, "the result MAY be different" -- satisfies that
 * MUST for every client without having to remember each client's requested
 * bitmap across the confirmed-record replay below. */
#define NFS4_MACH_ENFORCE_WORD0 (1u << 7)
#define NFS4_MACH_ENFORCE_WORD1                                                 \
        ((1u << (41 - 32)) | (1u << (42 - 32)) | (1u << (43 - 32)) |            \
         (1u << (44 - 32)) | (1u << (57 - 32)))

/*
 * Build the EXCHANGE_ID reply's state-protection result (RFC 8881 §18.35.3)
 * and return the negotiated mode (stored on the client record for per-op
 * enforcement).  SP4_MACH_CRED is honored when requested: the server echoes
 * the operations it will enforce against the machine credential.
 *
 * SP4_SSV is declined -- we fall back to SP4_NONE.  Although the wire encoding
 * could be negotiated, chimera does not actually enforce the SSV-derived
 * RPCSEC_GSS credential on the spo_must_enforce state-management operations,
 * SET_SSV does not compute the ssr_digest proof-of-knowledge, and
 * nfs4_client_mach_cred_ok never checks an SSV credential (RFC 8881
 * §2.10.8.3 / §18.47.3).  Advertising SP4_SSV would therefore be both a
 * protocol lie (claiming a capability we cannot back) and a security
 * overstatement (a client would believe its session-management operations are
 * cryptographically bound to a shared secret when they are not).  Until real
 * SSV enforcement is implemented we decline it.  Any case we cannot satisfy
 * falls back to SP4_NONE.
 */
static uint32_t
nfs4_set_state_protect(
    uint32_t                 spa_how,
    struct state_protect4_r *res_sp,
    xdr_dbuf                *dbuf)
{
    if (spa_how == SP4_MACH_CRED) {
        static const uint32_t      enforce[2] = { NFS4_MACH_ENFORCE_WORD0, NFS4_MACH_ENFORCE_WORD1 };
        struct state_protect_ops4 *ops        = &res_sp->spr_mach_ops;

        chimera_nfs_debug("EXCHANGE_ID: negotiated SP4_MACH_CRED state protection");
        res_sp->spr_how           = SP4_MACH_CRED;
        ops->num_spo_must_enforce = 2;
        ops->spo_must_enforce     = xdr_dbuf_alloc_space(sizeof(enforce), dbuf);
        chimera_nfs_abort_if(ops->spo_must_enforce == NULL, "Failed to allocate space");
        memcpy(ops->spo_must_enforce, enforce, sizeof(enforce));
        ops->num_spo_must_allow = 0;
        ops->spo_must_allow     = NULL;
        return SP4_MACH_CRED;
    }

    /* SP4_SSV is declined: chimera cannot enforce SSV-derived credentials, so
     * it falls through to the SP4_NONE result below rather than advertising a
     * capability it does not back.  See the function comment above. */
    if (spa_how == SP4_SSV) {
        chimera_nfs_debug(
            "EXCHANGE_ID: client requested SP4_SSV; declining (not enforced), "
            "negotiating SP4_NONE instead");
    }

    res_sp->spr_how = SP4_NONE;
    return SP4_NONE;
} /* nfs4_set_state_protect */

void
chimera_nfs4_exchange_id(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct EXCHANGE_ID4args *args = &argop->opexchange_id;
    struct EXCHANGE_ID4res  *res  = &resop->opexchange_id;
    struct nfs4_reg_args     ra;
    uint8_t                  scoped[NFS4_OPAQUE_LIMIT];
    uint32_t                 scoped_len;

    /* While the persistent cold-start reconstruction is still in flight, hold
     * the client off so it cannot create a fresh record that races the
     * reconstructed one for the same owner (NFS4ERR_DELAY = retry shortly).  The
     * load finishes in nfs_server_start before any listener exists, so this is a
     * defensive gate, not a path a client normally hits. */
    if (chimera_server_config_get_nfs4_drc(thread->shared->config) &&
        nfs_recovery_loading(&thread->shared->nfs4_recovery)) {
        res->eir_status = NFS4ERR_DELAY;
        chimera_nfs4_compound_complete(req, res->eir_status);
        return;
    }

    /* RFC 8881 §18.35.3: when used outside a session (no preceding SEQUENCE),
     * EXCHANGE_ID must be the sole operation in its COMPOUND.  Inside a
     * session it may appear as an ordinary operation. */
    if (!req->seen_sequence && req->args_compound->num_argarray != 1) {
        res->eir_status = NFS4ERR_NOT_ONLY_OP;
        chimera_nfs4_compound_complete(req, res->eir_status);
        return;
    }

    /* The client impl-id is XDR array<1>; more than one element is malformed. */
    if (args->num_eia_client_impl_id > 1) {
        res->eir_status = NFS4ERR_BADXDR;
        chimera_nfs4_compound_complete(req, res->eir_status);
        return;
    }

    /* RFC 8881 §18.35.3: undefined flag bits (and the result-only
    * EXCHGID4_FLAG_CONFIRMED_R) must not be set by the client. */
    if (args->eia_flags & ~NFS4_EID_VALID_INPUT_FLAGS) {
        res->eir_status = NFS4ERR_INVAL;
        chimera_nfs4_compound_complete(req, res->eir_status);
        return;
    }

    /* RFC 8881 §18.35.3 makes three of the SP4_SSV protection parameters
     * unconditionally invalid: "If ssp_hash_algs is empty, the server MUST
     * return NFS4ERR_INVAL", likewise for ssp_encr_algs, and "If ssp_window is
     * zero, the server MUST return NFS4ERR_INVAL".  These are argument
     * checks, independent of whether the server goes on to accept SP4_SSV
     * (chimera declines it -- see nfs4_set_state_protect), so they run on the
     * spa_how the client actually sent rather than the mode the negotiation
     * below may replay from a confirmed record. */
    if (args->eia_state_protect.spa_how == SP4_SSV &&
        (args->eia_state_protect.spa_ssv_parms.num_ssp_hash_algs == 0 ||
         args->eia_state_protect.spa_ssv_parms.num_ssp_encr_algs == 0 ||
         args->eia_state_protect.spa_ssv_parms.ssp_window == 0)) {
        res->eir_status = NFS4ERR_INVAL;
        chimera_nfs4_compound_complete(req, res->eir_status);
        return;
    }

    memset(&ra, 0, sizeof(ra));
    ra.kind                      = NFS4_REG_EXCHANGE_ID;
    ra.owner                     = args->eia_clientowner.co_ownerid.data;
    ra.owner_len                 = args->eia_clientowner.co_ownerid.len;
    ra.verifier                  = *(uint64_t *) args->eia_clientowner.co_verifier;
    ra.principal.flavor          = req->principal_flavor;
    ra.principal.uid             = req->principal_uid;
    ra.principal.gid             = req->principal_gid;
    ra.principal.machinename     = req->principal_machinename;
    ra.principal.machinename_len = req->principal_machinename_len;
    ra.minorversion              = req->minorversion;
    ra.update                    = (args->eia_flags & EXCHGID4_FLAG_UPD_CONFIRMED_REC_A) != 0;
    ra.eia_flags                 = args->eia_flags;
    ra.spa_how                   = args->eia_state_protect.spa_how;

    ra.principal.acceptor = req->acceptor_principal;

    /* The record key is the owner scoped by the acceptor, so the same owner
     * string sent to two server principals names two clients.  Scoped here,
     * before the registration keys its pending table and the allocator's
     * context on it.  An owner too long to scope is left with a negative
     * length, which nfs4_client_reg_begin refuses as NFS4ERR_INVAL. */
    if (nfs4_client_owner_scope(scoped, &scoped_len, ra.owner, (uint32_t) ra.owner_len,
                                ra.principal.acceptor) == 0) {
        ra.owner     = scoped;
        ra.owner_len = (int) scoped_len;
    } else {
        ra.owner_len = -1;
    }

    /* RFC 8881 §18.35.4 record matching.  A fresh client ID comes from the
     * client ID allocator; the reply is sent once it answers
     * (nfs4_registration.h). */
    nfs4_registration_run(thread, req, argop, resop, &ra);
} /* chimera_nfs4_exchange_id */

void
chimera_nfs4_exchange_id_reply(
    struct chimera_server_nfs_thread     *thread,
    struct nfs_request                   *req,
    struct nfs_argop4                    *argop,
    struct nfs_resop4                    *resop,
    const struct nfs4_exchange_id_result *eid,
    bool                                  primary)
{
    struct EXCHANGE_ID4args *args = &argop->opexchange_id;
    struct EXCHANGE_ID4res  *res  = &resop->opexchange_id;
    /* NFSv4.1 server identity.  A client treats two server addresses as the same
     * server (shared state, eligible for trunking) when both the server-owner
     * major id AND the server scope match (RFC 8881 sec 2.10.5); the Linux
     * trunking-detection path keys on the major id.  Independent chimera servers
     * that do not share state -- e.g. a pNFS data server co-deployed with its
     * MDS -- must therefore differ in both, or the client coalesces them and
     * misroutes the data path.  The "server.protocols.nfs.server_scope" knob
     * sets both (default 42, preserving prior behavior). */
    uint64_t        server_scope = chimera_server_config_get_nfs_server_scope(
        thread->shared->config);
    uint64_t        owner_major = server_scope;
    uint64_t        owner_minor = 42;
    struct timespec now;
    int             rc;

    clock_gettime(CLOCK_REALTIME, &now);

    if (eid->status != NFS4_OK) {
        res->eir_status = eid->status;
        chimera_nfs4_compound_complete(req, res->eir_status);
        return;
    }

    /* Negotiate state protection (RFC 8881 §18.35.3) and record the chosen mode
     * on the client so per-op enforcement (SP4_MACH_CRED) can consult it.
     *
     * The mode is a property of the client ID, and §18.35.3 states that "once
     * the client ID is confirmed, this property cannot be updated by subsequent
     * EXCHANGE_ID operations".  So whenever the record this call resolved to is
     * already confirmed -- the case-2 trunking match and the case-6 update --
     * the negotiation replays the mode stored at creation instead of this
     * call's spa_how, and the store below is skipped.  Re-deriving it would let
     * a later EXCHANGE_ID downgrade a confirmed SP4_MACH_CRED client to
     * SP4_NONE and silently disable the WRONG_CRED enforcement that client
     * asked for on CREATE_SESSION / BIND_CONN_TO_SESSION / DESTROY_*.
     *
     * The negotiation runs under the client-table lock because the stored mode
     * it may replay must be read there; EXCHANGE_ID is a per-client-lifetime
     * operation, not a hot path.
     *
     * Phase 5: 4.1+ EXCHANGE_ID is the moment of identity establishment;
     * stub-persist the unified client so a future stable-storage backend
     * can pick it up after a restart. */
    {
        struct nfs4_client *c       = NULL;
        struct nfs_client  *uc      = NULL;
        uint32_t            spa_how = args->eia_state_protect.spa_how;
        uint32_t            sp_how;
        int                 immutable = 0;

        evpl_mutex_lock(&thread->shared->nfs4_shared_clients.nfs4_ct_lock);
        HASH_FIND(nfs4_client_hh_by_id,
                  thread->shared->nfs4_shared_clients.nfs4_ct_clients_by_id,
                  &eid->clientid, sizeof(eid->clientid), c);
        if (c && eid->confirmed) {
            spa_how   = c->nfs4_client_sp_how;
            immutable = 1;
        }

        sp_how = nfs4_set_state_protect(spa_how,
                                        &res->eir_resok4.eir_state_protect,
                                        req->encoding->dbuf);

        if (c) {
            if (!immutable) {
                c->nfs4_client_sp_how = sp_how;
            }
            uc = c->unified;
            /* EXCHANGE_ID is client liveness: renew the lease so a client
             * mid-handshake (EXCHANGE_ID -> CREATE_SESSION -> first SEQUENCE)
             * is not expired by the lease sweep before it establishes a
             * session. */
            if (uc) {
                nfs_client_touch(uc);
            }
        }
        evpl_mutex_unlock(&thread->shared->nfs4_shared_clients.nfs4_ct_lock);
        /* Persist once per registration, not once per coalesced duplicate. */
        if (uc && primary) {
            nfs_recovery_persist(thread->vfs_thread,
                                 &thread->shared->nfs4_recovery, uc);
        }
    }

    /* Advertise our pNFS role (RFC 8881 §13.1): a data server confirms
     * USE_PNFS_DS so the client will route layout I/O to it; a metadata server
     * advertises USE_PNFS_MDS; otherwise plain NFS. */
    uint32_t pnfs_flags;
    if (chimera_server_config_get_nfs_data_server(thread->shared->config)) {
        pnfs_flags = EXCHGID4_FLAG_USE_PNFS_DS;
    } else if (chimera_vfs_pnfs_feature_enabled(thread->shared->vfs)) {
        pnfs_flags = EXCHGID4_FLAG_USE_PNFS_MDS;
    } else {
        pnfs_flags = EXCHGID4_FLAG_USE_NON_PNFS;
    }

    res->eir_status                = NFS4_OK;
    res->eir_resok4.eir_clientid   = eid->clientid;
    res->eir_resok4.eir_sequenceid = eid->sequenceid;
    res->eir_resok4.eir_flags      = pnfs_flags |
        (eid->confirmed ? EXCHGID4_FLAG_CONFIRMED_R : 0);
    /* eir_state_protect was already filled (and the mode recorded on the
     * client) above. */
    res->eir_resok4.num_eir_server_impl_id = 1;

    res->eir_resok4.eir_server_impl_id = xdr_dbuf_alloc_space(sizeof(struct nfs_impl_id4), req->encoding->dbuf);
    chimera_nfs_abort_if(res->eir_resok4.eir_server_impl_id == NULL, "Failed to allocate space");

    rc = xdr_dbuf_opaque_copy(&res->eir_resok4.eir_server_impl_id[0].nii_domain,
                              "chimera.org", sizeof("chimera.org"), req->encoding->dbuf);

    chimera_nfs_abort_if(rc, "Failed to copy opaque");

    rc = xdr_dbuf_opaque_copy(&res->eir_resok4.eir_server_impl_id[0].nii_name,
                              "chimera", sizeof("chimera"), req->encoding->dbuf);

    chimera_nfs_abort_if(rc, "Failed to allocate string");

    res->eir_resok4.eir_server_impl_id[0].nii_date.seconds  = now.tv_sec;
    res->eir_resok4.eir_server_impl_id[0].nii_date.nseconds = now.tv_nsec;

    res->eir_resok4.eir_server_owner.so_major_id.len  = sizeof(owner_major);
    res->eir_resok4.eir_server_owner.so_major_id.data = xdr_dbuf_alloc_space(res->eir_resok4.eir_server_owner.
                                                                             so_major_id.len, req->encoding->dbuf);
    chimera_nfs_abort_if(res->eir_resok4.eir_server_owner.so_major_id.data == NULL, "Failed to allocate space");
    memcpy(res->eir_resok4.eir_server_owner.so_major_id.data, &owner_major, res->eir_resok4.eir_server_owner.so_major_id
           .len);

    res->eir_resok4.eir_server_scope.len  = sizeof(server_scope);
    res->eir_resok4.eir_server_scope.data = xdr_dbuf_alloc_space(res->eir_resok4.eir_server_scope.len, req->encoding->
                                                                 dbuf);
    chimera_nfs_abort_if(res->eir_resok4.eir_server_scope.data == NULL, "Failed to allocate space");
    memcpy(res->eir_resok4.eir_server_scope.data, &server_scope, res->eir_resok4.eir_server_scope.len);

    res->eir_resok4.eir_server_owner.so_minor_id = owner_minor;


    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_exchange_id_reply */
