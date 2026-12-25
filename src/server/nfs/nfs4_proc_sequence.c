// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "nfs4_drc.h"

/*
 * The SEQUENCE result of a successful slot acquisition.
 *
 * RFC 8881 Section 2.10.6.1.1 requires this reply to be cached, and permits a
 * replier to recompute the slot-usage fields rather than store them; that is
 * what this does, which is also why the uncached-retry path can be answered
 * from it: the reply the client should have received is reconstructible from
 * the session and the args alone.
 */
SYMBOL_EXPORT void
nfs4_sequence_fill_resok(
    struct SEQUENCE4res  *res,
    struct nfs4_session  *session,
    struct SEQUENCE4args *args)
{
    res->sr_status = NFS4_OK;
    memcpy(res->sr_resok4.sr_sessionid, session->nfs4_session_id,
           NFS4_SESSIONID_SIZE);
    res->sr_resok4.sr_sequenceid = args->sa_sequenceid;
    res->sr_resok4.sr_slotid     = args->sa_slotid;
    /* RFC 5661 18.46.3: sr_highest_slotid is the *maximum slot id*, not
     * the count.  Linux nfsd returns max_slots - 1. */
    res->sr_resok4.sr_highest_slotid =
        session->replay_max_slots ? session->replay_max_slots - 1 : 0;
    res->sr_resok4.sr_target_highest_slotid = res->sr_resok4.sr_highest_slotid;
    res->sr_resok4.sr_status_flags          = 0;

    /* RFC 8881 §18.46.3: a client rebuilt here after its node died must
     * reclaim its state (nfs4_drc_session_hydrate); without an error to
     * prompt it, this flag is what tells it to, on every one of its sessions.
     * Lowered once it has sent RECLAIM_COMPLETE. */
    if (session->client_unified &&
        atomic_load_explicit(&session->client_unified->reclaim_needed,
                             memory_order_relaxed)) {
        res->sr_resok4.sr_status_flags |= SEQ4_STATUS_RESTART_RECLAIM_NEEDED;
    }

    /* RFC 8881 §2.10.6.3 / §18.46.3: signal the client that one or more of its
     * recallable objects (delegations) have been revoked, so it issues
     * TEST_STATEID / FREE_STATEID to recover.  Cleared once the client has
     * freed every revoked delegation. */
    if (session->client_unified &&
        atomic_load_explicit(&session->client_unified->revoked_deleg_count,
                             memory_order_acquire) > 0) {
        res->sr_resok4.sr_status_flags |= SEQ4_STATUS_RECALLABLE_STATE_REVOKED;
    }

    /* RFC 8881 §18.46.3: SEQ4_STATUS_CB_PATH_DOWN tells the client the server
     * has no usable callback path to it, so it re-establishes one (in 4.1 via
     * BIND_CONN_TO_SESSION on a fresh connection).  4.0 signals the same
     * condition with NFS4ERR_CB_PATH_DOWN from RENEW (nfs4_proc_renew.c); 4.1
     * has no RENEW, so without this bit a client whose backchannel died was
     * never told, and delegation recall stayed broken silently.  It is the
     * client's callback path: set while the stored state is down (a lost
     * backchannel, or a recall that failed on the connection); cb_state
     * returns to UNINIT when the backchannel is rebound, which clears it. */
    if (session->client_unified &&
        atomic_load_explicit(&session->client_unified->cb_path.cb_state,
                             memory_order_acquire) == NFS4_CB_DOWN) {
        res->sr_resok4.sr_status_flags |= SEQ4_STATUS_CB_PATH_DOWN;
    }

    /* SEQ4_STATUS_CB_PATH_DOWN_SESSION is this session's own back channel: down
     * while it has no BACK or BOTH association, read from the registry's count
     * rather than latched, so it clears as soon as one is bound.  RFC 8881
     * Section 2.10.3.1 has the server report a back channel that is down, and
     * Section 18.46.3 defines the bit; a session that never asked for a back
     * channel (no CONN_BACK_CHAN at CREATE_SESSION, no BACK bind) has none to
     * lose, so it is not told, and a client that wants none does not see the
     * bit on every SEQUENCE. */
    if (nfs4_session_back_ever(session) && !nfs4_session_has_back(session)) {
        res->sr_resok4.sr_status_flags |= SEQ4_STATUS_CB_PATH_DOWN_SESSION;
    }
} /* nfs4_sequence_fill_resok */

void
chimera_nfs4_sequence(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct SEQUENCE4args       *args = &argop->opsequence;
    struct SEQUENCE4res        *res  = &resop->opsequence;
    struct nfs4_session        *session;
    bool                        is_replay = false;
    nfsstat4                    status;
    struct nfs4_conn_assocs    *ca;
    struct nfs4_assoc          *known;
    enum nfs4_assoc_bind_result bind_rc  = NFS4_ASSOC_BIND_OK;
    bool                        enforced = false;

    session = nfs4_session_lookup(
        &thread->shared->nfs4_shared_clients,
        args->sa_sessionid);

    if (!session) {
        /* The client may have failed over from another node: its session
         * record can live in the shared KV store.  Reconstruct it lazily,
         * holding the client off with NFS4ERR_DELAY until the (idempotent)
         * scan settles -- the retry then finds the live session.  A sessionid
         * that is genuinely unknown resolves to NFS4ERR_BADSESSION. */
        nfsstat4 hs = (nfs4_drc_session_hydrate(thread, args->sa_sessionid) ==
                       NFS4_DRC_HYDRATE_INFLIGHT) ? NFS4ERR_DELAY
                                                  : NFS4ERR_BADSESSION;
        res->sr_status = hs;
        chimera_nfs4_compound_complete(req, hs);
        return;
    }

    /* The session state owns the answer for a session that exists; the call
     * only restarts a failed reply scan.  Admission below answers the same
     * DELAY for a hydrate that has not finished by then. */
    if (nfs4_session_is_hydrating(session)) {
        nfs4_drc_session_hydrate_resume(thread, args->sa_sessionid);
        nfs4_session_put_for(session, NFS4_REF_CALLER);
        res->sr_status = NFS4ERR_DELAY;
        chimera_nfs4_compound_complete(req, NFS4ERR_DELAY);
        return;
    }

    /* A session belongs to the client record it was created under, and a
     * record created under an acceptor to that server principal: a request
     * another principal accepted may not use it.  One with no acceptor may: a
     * client that registered under Kerberos uses AUTH_SYS on a sec=sys mount.
     * Checked before connection
     * association: no BIND_CONN_TO_SESSION can make this request acceptable,
     * so it must not be told to try one.  A session whose record is already
     * gone is on its way out with its retired client, so it is refused as
     * a bad session rather than let through unchecked. */
    switch (nfs4_session_acceptor_check(session, req->acceptor_principal)) {
        case NFS4_ACCEPTOR_OK:
            break;
        case NFS4_ACCEPTOR_NO_CLIENT:
            nfs4_session_put_for(session, NFS4_REF_CALLER);
            res->sr_status = NFS4ERR_BADSESSION;
            chimera_nfs4_compound_complete(req, NFS4ERR_BADSESSION);
            return;
        default:
            nfs4_session_put_for(session, NFS4_REF_CALLER);
            res->sr_status = NFS4ERR_WRONG_CRED;
            chimera_nfs4_compound_complete(req, NFS4ERR_WRONG_CRED);
            return;
    } /* switch */

    /* RFC 8881 Section 18.46.3: with connection association enforced, a
     * SEQUENCE on a connection not associated with the session is refused,
     * and the client associates it with BIND_CONN_TO_SESSION, which checks
     * the machine credential.  Enforcement is on when spo_must_enforce holds
     * BIND_CONN_TO_SESSION (Section 18.35.3), which chimera always puts there
     * under SP4_MACH_CRED.  Binding the connection here instead would let any
     * principal that knows a session id attach a connection to it. */
    ca    = nfs4_conn_assocs_get(thread, req->conn);
    known = ca ? nfs4_assoc_find(ca, session) : NULL;

    /* Looked up only when the connection lacks the fore channel: an
     * association that has it needs neither the refusal nor the bind below. */
    if (!known || !(known->dir & NFS4_ASSOC_FORE)) {
        enforced = nfs4_session_mach_cred_enforced(
            &thread->shared->nfs4_shared_clients, session);
    }

    if (!known && enforced) {
        nfs4_session_put_for(session, NFS4_REF_CALLER);
        res->sr_status = NFS4ERR_CONN_NOT_BOUND_TO_SESSION;
        chimera_nfs4_compound_complete(req, NFS4ERR_CONN_NOT_BOUND_TO_SESSION);
        return;
    }

    /* Admit the request on the session (HYDRATING or retired sessions are
     * refused). */
    status = nfs4_request_admit(req, session);

    if (status != NFS4_OK) {
        /* HYDRATING: DELAY.  Retired: BADSESSION, as for a destroyed id. */
        nfs4_session_put_for(session, NFS4_REF_CALLER);
        res->sr_status = status;
        chimera_nfs4_compound_complete(req, status);
        return;
    }

    /* Without SP4_MACH_CRED a SEQUENCE associates its connection with the
     * session for the fore channel (RFC 8881 Section 2.10.3.1) when it is not
     * yet, widening a back-channel-only association to both.  The session
     * becomes the connection's current one, as a compound without SEQUENCE
     * starts on it.
     *
     * Under SP4_MACH_CRED a connection reaching here is already associated
     * (refused above), and the fore channel is gained only through
     * BIND_CONN_TO_SESSION, which checks the machine credential: a SEQUENCE on
     * a back-channel-only association is served, but the association stays
     * back only and does not become the connection's current one.
     *
     * Drop the +1 ref returned by nfs4_session_lookup -- the request now holds
     * its own ref, which keeps the session alive for the rest of this
     * compound. */
    if (known && (known->dir & NFS4_ASSOC_FORE)) {
        ca->cur = known;
    } else if (!enforced) {
        bind_rc = nfs4_conn_bind(thread, req->conn, session, NFS4_ASSOC_FORE);
    }
    nfs4_request_set_session(req, session);
    nfs4_session_put_for(session, NFS4_REF_CALLER);

    /* The session retired, or the connection began closing, since the checks
     * above.  Nothing was linked; the request is already admitted and
     * completing it releases that. */
    if (bind_rc != NFS4_ASSOC_BIND_OK) {
        status         = nfs4_assoc_bind_status(bind_rc);
        res->sr_status = status;
        chimera_nfs4_compound_complete(req, status);
        return;
    }

    /*
     * The COMPOUND-shape limits are checked before the slot is touched.
     *
     * RFC 8881 §2.10.6.1.2 and §18.46.3: when SEQUENCE returns an error "the
     * sequence ID of the slot MUST NOT change" and the replier "MUST NOT
     * modify the reply cache entry for the slot".  Checking these after
     * nfs4_replay_slot_acquire left the slot CAS-advanced to the new seqid and
     * finalized as COMPLETED with no cached bytes, so the client's retry at the
     * old seqid was answered NFS4ERR_RETRY_UNCACHED_REP forever -- one
     * over-large COMPOUND permanently wedged the slot.  None of these limits
     * depend on slot state, so they can simply be evaluated first.
     */
    if (session->nfs4_session_fore_attrs.ca_maxrequestsize &&
        (int64_t) marshall_length_COMPOUND4args(req->args_compound) >
        (int64_t) session->nfs4_session_fore_attrs.ca_maxrequestsize) {
        res->sr_status = NFS4ERR_REQ_TOO_BIG;
        chimera_nfs4_compound_complete(req, NFS4ERR_REQ_TOO_BIG);
        return;
    }

    /* RFC 8881 §2.10.6.4: a COMPOUND with more operations than the session's
     * negotiated fore-channel ca_maxoperations (SEQUENCE counts as one) is
     * rejected with NFS4ERR_TOO_MANY_OPS. */
    if (session->nfs4_session_fore_attrs.ca_maxoperations &&
        req->args_compound->num_argarray >
        session->nfs4_session_fore_attrs.ca_maxoperations) {
        res->sr_status = NFS4ERR_TOO_MANY_OPS;
        chimera_nfs4_compound_complete(req, NFS4ERR_TOO_MANY_OPS);
        return;
    }

    /* The reply is reconstructible from the session and the args alone, so it
     * can be built before the slot is claimed; that is what lets the
     * cacheability check below also run without disturbing the slot. */
    nfs4_sequence_fill_resok(res, session, args);

    /* A session that negotiated a cached-reply size of 0 caches nothing, so a
     * request that asks for its reply to be cached cannot be satisfied: refuse
     * it here, where the rest of the reply-size handling can rely on a nonzero
     * limit for every reply that is captured. */
    if (args->sa_cachethis &&
        marshall_length_nfs_resop4(resop) >
        (int) session->nfs4_session_fore_attrs.ca_maxresponsesize_cached) {
        res->sr_status = NFS4ERR_REP_TOO_BIG_TO_CACHE;
        chimera_nfs4_compound_complete(req, NFS4ERR_REP_TOO_BIG_TO_CACHE);
        return;
    }

    status = nfs4_replay_slot_acquire(session,
                                      args->sa_slotid,
                                      args->sa_sequenceid,
                                      args->sa_cachethis,
                                      req,
                                      &is_replay);

    /*
     * A retry of a request whose reply was not cached.
     *
     * RFC 8881 Section 2.10.6.1.1: "When a SEQUENCE or CB_SEQUENCE operation is
     * successfully executed, its reply MUST always be cached" -- even when the
     * client did not ask for the rest of the COMPOUND to be.  So a retry has a
     * SEQUENCE reply to be answered from, and Section 2.10.6.1.3 says what the
     * rest of the COMPOUND gets: the replier "enters into its reply cache a
     * reply consisting of the original results to the SEQUENCE ... operation,
     * and with the next operation in COMPOUND ... having the error
     * NFS4ERR_RETRY_UNCACHED_REP", and it "MUST NOT return
     * NFS4ERR_RETRY_UNCACHED_REP in reply to a Sequence operation if the
     * Sequence operation is the first operation" -- which it always is, since
     * a COMPOUND that does not begin with SEQUENCE is refused earlier.
     *
     * A lone SEQUENCE has no next operation, and nothing but the SEQUENCE reply
     * to cache, so the cached success is the whole answer.
     */
    if (status == NFS4ERR_RETRY_UNCACHED_REP) {
        /* res already carries the reconstructed SEQUENCE reply. */
        if (req->args_compound->num_argarray > 1) {
            req->index = 1;
            nfs4_fail_undispatched_op(thread,
                                      &req->args_compound->argarray[1],
                                      &req->res_compound.resarray[1],
                                      NFS4ERR_RETRY_UNCACHED_REP);
            chimera_nfs4_compound_complete(req, NFS4ERR_RETRY_UNCACHED_REP);
        } else {
            chimera_nfs4_compound_complete(req, NFS4_OK);
        }
        return;
    }

    if (status != NFS4_OK) {
        res->sr_status = status;
        chimera_nfs4_compound_complete(req, status);
        return;
    }

    if (is_replay) {
        /* Phase 2 will short-circuit the compound dispatcher and send
         * the cached reply bytes verbatim.  Phase 1 has no cache so
         * this branch is unreachable today; nfs4_replay_slot_acquire
         * returns NFS4ERR_RETRY_UNCACHED_REP instead. */
        nfs_client_touch(session->client_unified);
        chimera_nfs4_compound_complete(req, NFS4_OK);
        return;
    }

    /* SEQUENCE is the 4.1+ lease tick (RFC 8881 §8.4).  §18.46.3 requires the
     * lease be renewed only when SEQUENCE returns NFS4_OK and the slot state
     * advances -- never on a BADSLOT/MISORDERED/REQ_TOO_BIG/TOO_MANY_OPS error
     * -- so the touch happens here, after every validation has passed, rather
     * than up front. */
    nfs_client_touch(session->client_unified);

    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_sequence */
