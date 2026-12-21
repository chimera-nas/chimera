// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "nfs4_reply_bound.h"
#include "common/ratelimit.h"
#include "nfs_fh_wrap.h"
#include "nfs4_recovery.h"
#include "evpl/evpl.h"
#include "evpl/evpl_rpc2.h"
#include "evpl/evpl_rpc2_gss.h"
#include "evpl/evpl_rpc2_program.h"
#include "evpl/evpl_bind.h"
#include "nfs4_dump.h"
#include "nfs4_trace.h"
#include "nfs4_op_matrix.h"
#include "nfs4_rofs.h"
#include "nfs_drc_reply.h"
#include "nfs4_v40_drc.h"
#include "nfs4_compound_test_gate.h"

static int
nfs4_send_cached_reply(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req)
{
    return nfs_drc_send_cached_reply(thread,
                                     req->encoding,
                                     req->replay_slot->cached_buf,
                                     req->replay_slot->cached_len);
} /* nfs4_send_cached_reply */

/* Release the unmarshalled payload of every WRITE from args[from] on that was
 * never dispatched. */
static void
nfs4_release_write_args_from(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct COMPOUND4args             *args,
    uint32_t                          from)
{
    for (uint32_t i = from; i < args->num_argarray; i++) {
        struct nfs_argop4 *ap = &args->argarray[i];

        if (ap->argop != OP_WRITE || !ap->opwrite.data.niov) {
            continue;
        }

        /* Over RDMA the payload arrived in a Read chunk and
         * opwrite.data.iov points straight at it rather than at XDR clones.
         * The rpc2 request still owns those iovecs on this path, because the
         * WRITE handler that would have taken ownership never runs -- so
         * releasing them here would drop a reference the request frees again,
         * which ASAN catches as a use-after-free on the very next
         * retransmit. */
        if (nfs4_write_data_in_read_chunk(req, ap)) {
            continue;
        }

        evpl_iovecs_release(thread->evpl,
                            ap->opwrite.data.iov,
                            ap->opwrite.data.niov);
        ap->opwrite.data.niov = 0;
    }
} /* nfs4_release_write_args_from */

static void
nfs4_release_write_args(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct COMPOUND4args             *args)
{
    nfs4_release_write_args_from(thread, req, args, 0);
} /* nfs4_release_write_args */

/*
 * Enforce per-export read-only policy at dispatch time.  Extracts the inputs
 * nfs4_rofs_check needs from the request and the op's arguments; that header
 * carries the policy itself and the reasoning behind each branch.
 *
 * This gate covers only mutations reached through the current filehandle.  Ops
 * that mutate a handle carried by a stateid cannot use it to escape: ALLOCATE,
 * DEALLOCATE, COPY, and a size-changing SETATTR through an open or lock
 * stateid call nfs_state_check_write_for_fh, so the stateid must name the
 * gated filehandle; a size-changing SETATTR through a delegation stateid
 * checks that the delegation names the current filehandle and then opens
 * that filehandle itself.  WRITE instead relies on its NFS4ERR_OPENMODE
 * check: a write-mode open can only have been granted through a writable
 * export.  (After a runtime flip to read-only, existing write-mode opens keep
 * writing -- the same window the COMMIT rationale in nfs4_rofs.h accepts.)
 *
 * Only call this after nfs4_op_check_minor has accepted the op (argop is then a
 * valid matrix index).
 */
static nfsstat4
nfs4_rofs_gate(
    struct nfs_request      *req,
    const struct nfs_argop4 *argop)
{
    struct chimera_server_nfs_shared *shared = req->thread->shared;
    struct nfs4_rofs_input            in     = {
        .op            = argop->argop,
        .export_ro     = chimera_nfs_export_id_is_ro(shared, req->export_id),
        .have_saved_fh = req->saved_fhlen != 0,
    };

    if (in.have_saved_fh) {
        in.saved_export_ro = chimera_nfs_export_id_is_ro(shared,
                                                         req->saved_export_id);
    }

    if (argop->argop == OP_OPEN) {
        in.open_writes =
            (argop->opopen.share_access & OPEN4_SHARE_ACCESS_WRITE) != 0 ||
            argop->opopen.openhow.opentype == OPEN4_CREATE;
    } else if (argop->argop == OP_OPENATTR) {
        in.openattr_creates = argop->opopenattr.createdir != 0;
    }

    return nfs4_rofs_check(&in);
} /* nfs4_rofs_gate */

/*
 * Prepare the result slot of an op that failed before any handler ran.
 *
 * The per-op result union is uninitialized dbuf memory (xdr_dbuf_alloc_space
 * does not zero), and some result types marshal fields even on the error
 * branch -- SETATTR4res carries num_attrsset and attrsset outside any union --
 * so an un-zeroed slot encodes heap contents onto the wire or crashes the
 * encoder.  Zero it and set the discriminant.
 *
 * A WRITE that never dispatches also still holds the +1 the XDR unmarshal
 * cloned onto its data iovecs: chimera_nfs4_compound_complete sweeps only the
 * WRITEs past the failed op, and the release that normally happens in the
 * WRITE completion will never run.  Releasing here is idempotent with that
 * sweep and with the replay path, both of which skip a niov already zeroed.
 *
 * WRITE is the only op needing the release: xdr_iovecr appears only on
 * WRITE4args.data, while SETXATTR, SETATTR and CREATE payloads are xdr_opaque
 * in dbuf memory freed with the encoding.
 */
void
nfs4_fail_undispatched_op(
    struct chimera_server_nfs_thread *thread,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop,
    nfsstat4                          status)
{
    memset(resop, 0, sizeof(*resop));

    /* An out-of-range argop is not a valid result discriminant. */
    resop->resop = (status == NFS4ERR_OP_ILLEGAL) ? OP_ILLEGAL : argop->argop;

    if (argop->argop == OP_WRITE && argop->opwrite.data.niov) {
        evpl_iovecs_release(thread->evpl,
                            argop->opwrite.data.iov,
                            argop->opwrite.data.niov);
        argop->opwrite.data.niov = 0;
    }
} /* nfs4_fail_undispatched_op */

/* Drop the data references held by a successful READ result that will not be
 * encoded.  Zeroing niov makes a second call a no-op. */
static void
nfs4_release_read_result(
    struct chimera_server_nfs_thread *thread,
    struct nfs_resop4                *resop)
{
    if (resop->resop == OP_READ && resop->opread.status == NFS4_OK &&
        resop->opread.resok4.data.niov) {
        evpl_iovecs_release(thread->evpl,
                            resop->opread.resok4.data.iov,
                            resop->opread.resok4.data.niov);
        resop->opread.resok4.data.niov = 0;
    }
} /* nfs4_release_read_result */

/* Test-only seam (nfs4_compound_test_gate.h); never armed unless a test arms
 * it. */
SYMBOL_EXPORT struct chimera_nfs4_compound_test_gate    chimera_nfs4_compound_test_gate;
SYMBOL_EXPORT struct chimera_nfs4_reply_bound_test_hook chimera_nfs4_reply_bound_test_hook;

/* How often a COMPOUND parked by the test gate looks for its release. */
#define NFS4_COMPOUND_GATE_POLL_US 1000

/* A COMPOUND parked by the test gate, kept on its thread's compound_parked
 * list.  Its connection closing does not cancel it. */
struct nfs4_compound_gate_ctx {
    struct evpl_timer                 timer;
    struct chimera_server_nfs_thread *thread;
    struct nfs_request               *req;
    unsigned int                      seq;  /* `released` when parked */
    struct nfs4_compound_gate_ctx    *prev, *next;
};

static void
nfs4_compound_gate_fire(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct nfs4_compound_gate_ctx    *gc = container_of(timer,
                                                        struct nfs4_compound_gate_ctx,
                                                        timer);
    struct chimera_server_nfs_thread *thread = gc->thread;
    struct nfs_request               *req    = gc->req;

    if (atomic_load(&chimera_nfs4_compound_test_gate.released) == gc->seq) {
        evpl_add_oneshot_timer(evpl, &gc->timer, nfs4_compound_gate_fire,
                               NFS4_COMPOUND_GATE_POLL_US);
        return;
    }

    atomic_fetch_sub(&chimera_nfs4_compound_test_gate.parked, 1);
    DL_DELETE2(thread->compound_parked, gc, prev, next);
    free(gc);

    chimera_nfs4_compound_process(req, NFS4_OK);
} /* nfs4_compound_gate_fire */

/* Park req after its SEQUENCE if the test gate is armed.  Returns 1 if parked. */
static int
nfs4_compound_gate_take(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req)
{
    struct nfs4_compound_gate_ctx *gc;

    if (!atomic_load(&chimera_nfs4_compound_test_gate.armed)) {
        return 0;
    }

    /* Allocate before the gate is disarmed: a failure here must be a clear
     * error, not a COMPOUND that runs unparked while the test waits. */
    gc = calloc(1, sizeof(*gc));
    chimera_nfs_abort_if(!gc, "compound test gate: allocation failed");

    if (!atomic_exchange(&chimera_nfs4_compound_test_gate.armed, 0)) {
        free(gc);
        return 0;
    }

    gc->thread = thread;
    gc->req    = req;
    gc->seq    = atomic_load(&chimera_nfs4_compound_test_gate.released);
    DL_APPEND2(thread->compound_parked, gc, prev, next);
    atomic_fetch_add(&chimera_nfs4_compound_test_gate.parked, 1);
    evpl_add_oneshot_timer(thread->evpl, &gc->timer, nfs4_compound_gate_fire,
                           NFS4_COMPOUND_GATE_POLL_US);
    return 1;
} /* nfs4_compound_gate_take */

/* Server shutdown: release every parked COMPOUND unrun. */
void
nfs4_compound_gate_thread_destroy(struct chimera_server_nfs_thread *thread)
{
    struct nfs4_compound_gate_ctx *gc, *tmp;

    DL_FOREACH_SAFE2(thread->compound_parked, gc, tmp, next)
    {
        evpl_remove_timer(thread->evpl, &gc->timer);
        atomic_fetch_sub(&chimera_nfs4_compound_test_gate.parked, 1);
        chimera_nfs_abort_if(!thread->compound_parked,
                             "nfs4_compound_gate_thread_destroy: parked "
                             "compound %p but the parked list is empty", gc);
        DL_DELETE2(thread->compound_parked, gc, prev, next);
        evpl_rpc2_discard_request(thread->evpl, gc->req->encoding);
        nfs4_release_write_args(thread, gc->req, gc->req->args_compound);
        nfs_request_free(thread, gc->req);
        free(gc);
    }
} /* nfs4_compound_gate_thread_destroy */

/* The RPC accepted-reply header every reply carries, with a null verifier:
 * xid, message type, reply status, verifier flavor and length, accept status. */
#define NFS4_RPC_REPLY_HDR_MIN     24

/* A successful GETFH result on the wire: operation, status, the handle's length
 * and the handle padded to four bytes, for the largest handle chimera produces. */
#define NFS4_GETFH_RES_MAX         (12 + ((CHIMERA_NFS_FH_MAX + 3) & ~3))

/* A successful SEQUENCE result on the wire: operation, status, session id,
 * and five 32-bit fields. */
#define NFS4_SEQUENCE_RES_WIRE_LEN (4 + 4 + NFS4_SESSIONID_SIZE + 5 * 4)


/* The size of the COMPOUND4res as it will be encoded with only its first
 * `done` results. */
static int
nfs4_compound_reply_len(
    struct COMPOUND4res *res,
    uint32_t             done)
{
    uint32_t total_ops = res->num_resarray;
    int      len, seq_len;

    res->num_resarray = done;
    len               = marshall_length_COMPOUND4res(res);
    res->num_resarray = total_ops;

    seq_len = marshall_length_nfs_resop4(&res->resarray[0]);

    if (seq_len < NFS4_SEQUENCE_RES_WIRE_LEN) {
        len += NFS4_SEQUENCE_RES_WIRE_LEN - seq_len;

        for (uint32_t i = 1; i < done; i++) {
            len += nfs4_resop_unmeasured_bytes(&res->resarray[i]);
        }
    }

    return len;
} /* nfs4_compound_reply_len */


/*
 * What RPCSEC_GSS adds to a reply after the size check has run: the reply
 * verifier (a MIC instead of the null verifier counted in
 * NFS4_RPC_REPLY_HDR_MIN, for every GSS service) and, for krb5i, the sequence number, length and
 * checksum around the body (RFC 2203 section 5.3.2.2), for krb5p, the wrap
 * token's header, confounder and checksum and its padding.  RFC 8881 18.36.3
 * counts all of it in the size of a reply, and the reply-capture callback is
 * handed the body before it.  The figures are derived, with some room, and
 * not measured: they err high.  The MIC token of a Kerberos encryption type is
 * a 16-byte header and its checksum: 12 bytes for aes128/aes256-cts-hmac-sha1-96
 * (RFC 3962), 16 for aes128-cts-hmac-sha256-128 and 24 for
 * aes256-cts-hmac-sha384-192 (RFC 8009), so 40 at most, plus the verifier's
 * length word; 48 covers all of them.
 */
#define NFS4_GSS_NONE_MARGIN      48
#define NFS4_GSS_INTEGRITY_MARGIN 96
#define NFS4_GSS_PRIVACY_MARGIN   160

static uint32_t
nfs4_reply_gss_margin(const struct nfs_request *req)
{
    switch (req->gss_service) {
        case EVPL_RPC2_GSS_SVC_NONE:
            return NFS4_GSS_NONE_MARGIN;
        case EVPL_RPC2_GSS_SVC_INTEGRITY:
            return NFS4_GSS_INTEGRITY_MARGIN;
        case EVPL_RPC2_GSS_SVC_PRIVACY:
            return NFS4_GSS_PRIVACY_MARGIN;
        default:
            return 0;
    } /* switch */
} /* nfs4_reply_gss_margin */

/* The bound for an operation about to be dispatched; an operation code with no
 * entry is answered with a status-only error. */
static uint32_t
nfs4_resop_max_success_len(const struct nfs_argop4 *argop)
{
    uint32_t len = nfs4_resop_table_len(argop->argop);
    int      ov  = atomic_load_explicit(&chimera_nfs4_reply_bound_test_hook.override_op,
                                        memory_order_relaxed);

    if (ov && (uint32_t) ov == argop->argop) {
        return atomic_load_explicit(&chimera_nfs4_reply_bound_test_hook.override_len,
                                    memory_order_relaxed);
    }

    return len == NFS4_RESOP_NO_ENTRY ? 8 : len;
} /* nfs4_resop_max_success_len */

/*
 * Before an operation that changes state is dispatched: would its result, at
 * its worst, push the reply over the session's cached-reply size?  If so it is
 * refused and does not run, so a state-changing operation is never the one whose
 * result is thrown away after it took effect (the client would hold a stateid,
 * a lock or a created object it was told it did not get).  Read-only operations
 * are not refused here: their result is not worth a bound (a READ of a short
 * file fits however large its count) and they are measured after they ran.
 *
 * Returns the status the operation is failed with, or NFS4_OK to run it.
 */
static nfsstat4
nfs4_compound_reply_precheck(
    struct nfs_request *req,
    struct nfs_argop4  *argop)
{
    struct COMPOUND4res *res = &req->res_compound;
    uint32_t             limit, bound;
    uint64_t             used;
    int                  len;

    req->reply_room               = -1;
    req->layoutget_maxcount_asked = 0;

    if (req->index < 1 || res->status != NFS4_OK) {
        return NFS4_OK;
    }

    limit = nfs4_replay_capture_limit(req);
    bound = limit ? nfs4_resop_max_success_len(argop) : 0;

    if (!bound) {
        return NFS4_OK;
    }

    len = nfs4_compound_reply_len(res, (uint32_t) req->index);

    if (len <= 0) {
        return NFS4_OK;
    }

    used = (uint64_t) len + NFS4_RPC_REPLY_HDR_MIN + bound +
        nfs4_reply_gss_margin(req);

    /* RFC 8881 2.10.6.4: a client MUST send GETFH after a filehandle-changing,
     * non-idempotent operation, so that it can recover the file handle if the
     * reply has to be replayed, and a server SHOULD refuse such an operation
     * when the reply would be too large on the next one.  Reserve the GETFH
     * that follows an OPEN or CREATE, sized with the largest handle chimera
     * hands out.  Only a GETFH is reserved for: any other next operation has a
     * result that is measured after it runs. */
    if ((argop->argop == OP_OPEN || argop->argop == OP_CREATE) &&
        req->index + 1 < req->args_compound->num_argarray &&
        req->args_compound->argarray[req->index + 1].argop == OP_GETFH) {
        used += NFS4_GETFH_RES_MAX;
    }

    if (used > limit) {
        return NFS4ERR_REP_TOO_BIG_TO_CACHE;
    }

    if (argop->argop == OP_OPEN) {
        req->reply_room = (int32_t) (limit - used);
    }

    /* A LAYOUTGET's result is as large as the layouts it returns, up to the
     * client's loga_maxcount.  Hold that to the room this reply has left, and
     * remember what the client asked for: the layout code refuses a layout that
     * does not fit before it takes any layout state, so nothing is registered
     * for a result that would be thrown away, and answers
     * NFS4ERR_REP_TOO_BIG_TO_CACHE when the client's own count would have been
     * enough (see nfs4_layoutget_too_big_status). */
    if (argop->argop == OP_LAYOUTGET &&
        argop->oplayoutget.loga_maxcount > limit - used) {
        req->layoutget_maxcount_asked    = argop->oplayoutget.loga_maxcount;
        argop->oplayoutget.loga_maxcount = (uint32_t) (limit - used);
    }

    return NFS4_OK;
} /* nfs4_compound_reply_precheck */

/*
 * RFC 8881 Section 2.10.6.4: a reply that does not fit in the session's
 * cached-reply size, to a COMPOUND that asked for it to be cached, is answered
 * NFS4ERR_REP_TOO_BIG_TO_CACHE on the operation whose result made it too big,
 * and "even if NFS4ERR_REP_TOO_BIG_TO_CACHE ... is returned on an operation
 * other than the first operation (SEQUENCE), then the reply MUST be cached".
 * The operation that overflowed has run; the operations after it do not.
 *
 * Called with every result of ops 0 .. req->index - 1 in place.  When the
 * reply as it now stands is over the limit, the last of them is replaced by the
 * error and the COMPOUND is ended there, exactly as a failed operation ends
 * it, so that the (now small) reply is the one that gets captured and replayed.
 * Returns true if it did.
 *
 * The size is the encoded COMPOUND4res plus the RPC accepted-reply header, as
 * RFC 8881 Section 18.36.3 counts it (RPC headers and verifiers, not transport
 * framing).  NFS4_RPC_REPLY_HDR_MIN is the part of the header every reply has,
 * with a null verifier; with RPCSEC_GSS the verifier and the integrity or
 * privacy wrapping are added inside rpc2 at send time, where this layer cannot
 * see them, so nfs4_reply_gss_margin() adds an estimate of them.
 * The reply-capture callback is handed the encoded COMPOUND4res alone (rpc2
 * calls it before the header is prepended and before any wrapping), so a reply
 * this lets through is always one the capture accepts, with every flavor.  The
 * capture can still demote it for the per-session byte budget
 * (NFS4_MAX_REPLY_CACHE_BYTES), which no single request can know, and for an
 * allocation failure; those leave the slot uncached and a retransmit gets
 * NFS4ERR_RETRY_UNCACHED_REP, as before.
 *
 * marshall_length counts READ data whether it will travel inline or in an RDMA
 * write chunk.  A chunked payload is not in the captured message, so over RDMA
 * this can be stricter than the capture, never looser.
 */
static bool
nfs4_compound_reply_cap(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req)
{
    struct COMPOUND4res *res  = &req->res_compound;
    uint32_t             done = (uint32_t) req->index;
    uint32_t             limit, last;
    struct nfs_resop4   *resop;
    int                  len;

    /* Only a COMPOUND that is still succeeding, and whose last result is not
     * the SEQUENCE (that one is bounded in nfs4_proc_sequence.c).  The one
     * failure that is also measured is a LOCK or LOCKT that was denied: its
     * result names the conflicting owner, a string another client chose, so it
     * can be far larger than the success result the pre-dispatch check bounds,
     * and it changed nothing, so it can be replaced like a read-only result. */
    if (done < 2 || done > res->num_resarray) {
        return false;
    }

    if (res->status != NFS4_OK &&
        !(res->status == NFS4ERR_DENIED &&
          (res->resarray[done - 1].resop == OP_LOCK ||
           res->resarray[done - 1].resop == OP_LOCKT))) {
        return false;
    }

    limit = nfs4_replay_capture_limit(req);

    if (!limit) {
        return false;
    }

    /* Once an executed state-changing result has been kept over the limit the
     * reply cannot be cached, whatever follows: leave the rest of the COMPOUND
     * as it is (the GETFH after an OPEN is the client's way to recover the
     * handle, and striking it would not make the reply fit). */
    if (req->replay_over_limit) {
        return false;
    }

    len = nfs4_compound_reply_len(res, done);

    if (len <= 0 ||
        (uint32_t) len + NFS4_RPC_REPLY_HDR_MIN + nfs4_reply_gss_margin(req) <= limit) {
        return false;
    }

    last  = done - 1;
    resop = &res->resarray[last];

    /* An operation that changed state has already taken effect: replacing its
     * result with an error would tell the client it failed when it did not.
     * The pre-dispatch check bounds these, so this means a bound was too low.
     * Keep the result and say so.  The reply is over the limit and will not be
     * cached (the capture counts and logs that), so a retransmit is answered
     * NFS4ERR_RETRY_UNCACHED_REP, as it would be without this check.  The
     * COMPOUND goes on: later state-changing operations are refused by the
     * pre-dispatch check, which compares against the real limit. */
    if (!req->replay_over_limit && resop->opillegal.status == NFS4_OK &&
        nfs4_resop_max_success_len(&req->args_compound->argarray[last]) != 0) {
        static struct chimera_ratelimit backstop_log;
        uint64_t                        suppressed;

        if (chimera_ratelimit_allow(&backstop_log, 10ULL * 1000000000ULL,
                                    &suppressed)) {
            const uint8_t *sid = req->replay_session ?
                req->replay_session->nfs4_session_id : NULL;

            chimera_nfs_error("NFS4.1 reply cache: result of op %u (%u) is %d "
                              "bytes with the reply over the cached-reply size "
                              "%u; the size table bound for it is too low.  "
                              "Kept the result; the reply will not be cached "
                              "(session %02x%02x%02x%02x slot %u, %llu more "
                              "like this suppressed)",
                              last, (unsigned) resop->resop, len, limit,
                              sid ? sid[0] : 0, sid ? sid[1] : 0,
                              sid ? sid[2] : 0, sid ? sid[3] : 0,
                              req->replay_slot_id,
                              (unsigned long long) suppressed);
        }
        req->replay_over_limit = true;
        atomic_fetch_add_explicit(&chimera_nfs4_reply_bound_test_hook.backstop_hits,
                                  1, memory_order_relaxed);
#ifndef NDEBUG
        /* A correct table never gets here: make it loud where it is tested. */
        chimera_nfs_abort_if(!atomic_load_explicit(
                                 &chimera_nfs4_reply_bound_test_hook.expect_backstop,
                                 memory_order_relaxed),
                             "size table bound too low for an executed operation");
#endif /* ifndef NDEBUG */
        return false;
    }

    /* The only result that owns references is READ's data (xdr_iovecr appears
     * on READ4resok only; the others live in the encoding's dbuf).  The encoder
     * would have taken them; it will not see them now, so drop them here, once. */
    nfs4_release_read_result(thread, resop);

    memset(resop, 0, sizeof(*resop));
    resop->resop            = req->args_compound->argarray[last].argop;
    resop->opillegal.status = NFS4ERR_REP_TOO_BIG_TO_CACHE;

    res->status = NFS4ERR_REP_TOO_BIG_TO_CACHE;

    /* The unmarshalled data of every later WRITE holds a reference that its
     * completion would have dropped; it will not run.  A payload that sits in
     * an RDMA Read chunk is the request's to free, not ours. */
    nfs4_release_write_args_from(thread, req, req->args_compound, done);

    res->num_resarray = done;
    req->index        = done;
    return true;
} /* nfs4_compound_reply_cap */

void
chimera_nfs4_compound_process(
    struct nfs_request *req,
    nfsstat4            status)
{
    struct chimera_server_nfs_thread *thread = req->thread;
    struct chimera_server_nfs_shared *shared = thread->shared;
    struct nfs_argop4                *argop;
    struct nfs_resop4                *resop;
    int                               rc;

 again:

    /* Close out the previous operation's span (if any).  Every continuation --
     * the synchronous goto-again below and the async re-entry from
     * compound_complete -- lands here with req->index already advanced, so this
     * ends each op's span exactly once. */
    nfs4_trace_op_end(req);

    /* SEQUENCE replay short-circuit: the SEQUENCE op detected a
     * retransmit on a CACHED slot.  Resend the cached COMPOUND body through
     * the current RPC request so the reply carries the retransmit's XID, then
     * skip compound execution entirely.  The cached buf is alive because the
     * slot stays CACHED until the next seqid+1 advances it. */
    if (req->replay_action == NFS4_REPLAY_ACTION_FROM_CACHE &&
        req->replay_slot && req->replay_slot->cached_buf) {
        /* XDR clones a +1 ref on every WRITE4args.data; the retransmit
         * we are about to discard had its args unmarshalled but will
         * never dispatch, so release any cloned iovecs here. */
        nfs4_release_write_args(thread, req, req->args_compound);
        rc = nfs4_send_cached_reply(thread, req);
        if (rc == 0) {
            /* Release the slot the retransmit path claimed (IN_PROGRESS) back
             * to CACHED now that the pinned buffer has been sent; this re-arms
             * the slot for further retransmits and lets a waiting advance
             * proceed. */
            nfs4_replay_slot_replay_done(req);
            nfs_request_free(thread, req);
            return;
        }

        /* The cached bytes may have come from a peer through the KV store; a
         * resend failure must not take the server down with it.  Answer as an
         * uncached retry instead, falling through to the ordinary send: going
         * round `again` would end this op's span twice. */
        chimera_nfs_error("NFS4.1 DRC: cached reply for slot %u could not be "
                          "replayed (%u bytes); answering RETRY_UNCACHED_REP",
                          req->replay_slot_id, req->replay_slot->cached_len);
        req->res_compound.status = nfs4_replay_slot_replay_failed(req);
        req->index               = req->res_compound.num_resarray;
    }

    /* Test only: the gate parks a COMPOUND whose SEQUENCE has just completed. */
    if (status == NFS4_OK && req->index == 1 && req->seen_sequence &&
        nfs4_compound_gate_take(thread, req)) {
        return;
    }

    if (status != NFS4_OK) {
        req->res_compound.status = status;
        req->index               = req->res_compound.num_resarray;
    }

    /* After every operation, before the final block so the last one is covered
     * too.  On a hit the COMPOUND ends here with index == num_resarray; on any
     * later entry res_compound.status is no longer NFS4_OK, so an operation is
     * never counted twice. */
    (void) nfs4_compound_reply_cap(thread, req);

    if (req->index >= req->res_compound.num_resarray) {

        //dump_COMPOUND4res("res", &req->res_compound);

        if (req->session &&
            req->res_compound.status == NFS4_OK &&
            req->res_compound.num_resarray > 0 &&
            req->session->nfs4_session_fore_attrs.ca_maxresponsesize &&
            (int64_t) marshall_length_COMPOUND4res(&req->res_compound) >
            (int64_t) req->session->nfs4_session_fore_attrs.ca_maxresponsesize) {
            req->index = req->res_compound.num_resarray - 1;

            /* The last result is about to be replaced by the error.  If it is
             * a READ its data references would never reach the encoder, so
             * drop them here. */
            nfs4_release_read_result(
                thread, &req->res_compound.resarray[req->index]);

            chimera_nfs4_compound_complete(req, NFS4ERR_REP_TOO_BIG);
            return;
        }

        if (nfs4_replay_hold_possible(req) &&
            nfs4_replay_hold_begin(req, marshall_length_COMPOUND4res(
                                       &req->res_compound))) {
            /* A cachethis reply on a persistent session: encode it here, as the
             * generated send-reply does, so it can be stored in the slot and
             * kept until its record is written. */
            struct evpl_iovec *msg_iov;
            struct evpl_iovec  iov;
            uint32_t           reserve = req->encoding->program->reserve;
            int                msg_niov = 260, niov, len;

            msg_iov = xdr_dbuf_alloc_space(sizeof(*msg_iov) * 260,
                                           req->encoding->dbuf);
            chimera_nfs_abort_if(!msg_iov, "Failed to send RPC2 reply");
            niov = evpl_iovec_reserve(thread->evpl, 128 * 1024, 8, 1, &iov);
            chimera_nfs_abort_if(niov != 1, "Failed to send RPC2 reply");
            /* No write chunk: the stored bytes carry the whole reply inline,
             * which is what a replay sends. */
            len = marshall_COMPOUND4res(&req->res_compound, &iov, msg_iov,
                                        &msg_niov, NULL, reserve);
            chimera_nfs_abort_if(len < 0, "Failed to send RPC2 reply");
            xdr_iovec_set_len(&iov, len + reserve);
            evpl_iovec_commit(thread->evpl, 0, &iov, 1);
            evpl_iovec_release(thread->evpl, &iov);

            if (nfs4_replay_hold_reply(req, msg_iov, msg_niov, len)) {
                /* Kept: the reply goes out, and the request is freed, when the
                 * record write completes or its deadline passes. */
                return;
            }

            /* Not held after all (the session stopped being ACTIVE, an
             * allocation failed, or the session-wide byte cap was crossed by
             * another thread since nfs4_replay_hold_begin measured it): send
             * the encoded message now.  The write chunk is empty here because
             * the reply was encoded inline above (the stored form must carry
             * the whole reply); a reply that was over the caps when measured
             * never reaches this path, it takes the generated send below. */
            evpl_rpc2_send_reply_dispatch(thread->evpl, req->encoding, NULL,
                                          msg_iov, msg_niov, len);
        } else {
            rc = shared->nfs_v4.send_reply_NFSPROC4_COMPOUND(
                thread->evpl,
                NULL,
                &req->res_compound,
                req->encoding);
            chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");
        }

        /* Advance the SEQUENCE replay slot to CACHED/COMPLETED.  Must
         * run *after* send_reply because the reply-capture callback
         * (armed in nfs4_replay_slot_acquire when sa_cachethis was set)
         * fires from inside send_reply and writes the captured bytes
         * onto slot->cached_buf, which finalize then promotes to
         * CACHED state. */
        nfs4_replay_slot_finalize(req);

        nfs_request_free(thread, req);
        return;
    }

    argop = &req->args_compound->argarray[req->index];
    resop = &req->res_compound.resarray[req->index];

    resop->resop = argop->argop;

    /* Open a span for this operation (child of the compound span) and re-point
     * the VFS parent at it so the op's VFS work nests under the op, not the
     * whole compound. */
    nfs4_trace_op_begin(req, argop);

    thread->active = 1;

    {
        nfsstat4 gate;

        /* If the response buffer is running low, fail early with RESOURCE
         * rather than letting individual procs abort on allocation failure */
        if (req->encoding->dbuf->size - req->encoding->dbuf->used < 8192) {
            gate = NFS4ERR_RESOURCE;
        } else {
            gate = nfs4_op_check_minor(argop->argop,
                                       req->minorversion,
                                       (uint32_t) req->index,
                                       req->seen_sequence);

            if (gate == NFS4_OK) {
                gate = nfs4_rofs_gate(req, argop);
            }

            if (gate == NFS4_OK) {
                gate = nfs4_compound_reply_precheck(req, argop);
            }
        }

        if (gate != NFS4_OK) {
            /* A WRITE refused here still has its payload in the Read chunk the
             * request owns, when it came over RDMA: let the release below see
             * nothing to drop. */
            if (argop->argop == OP_WRITE &&
                nfs4_write_data_in_read_chunk(req, argop)) {
                argop->opwrite.data.niov = 0;
            }
            nfs4_fail_undispatched_op(thread, argop, resop, gate);
            chimera_nfs4_compound_complete(req, gate);
        } else {
            /* NFS4.1 current-stateid lifecycle (RFC 8881 §16.2.3.1.2):
             * ops that change the current filehandle clear the current
             * stateid, while SAVEFH/RESTOREFH carry it alongside the
             * saved filehandle.  Stateid-returning ops set it in their
             * own handlers. */
            switch (argop->argop) {
                case OP_PUTFH:
                case OP_PUTROOTFH:
                case OP_PUTPUBFH:
                case OP_LOOKUP:
                case OP_LOOKUPP:
                case OP_CREATE:
                case OP_OPENATTR:
                    chimera_nfs4_clear_current_stateid(req);
                    break;
                case OP_SAVEFH:
                    req->saved_current_stateid_valid = req->current_stateid_valid;
                    req->saved_current_stateid       = req->current_stateid;
                    break;
                case OP_RESTOREFH:
                    req->current_stateid_valid = req->saved_current_stateid_valid;
                    req->current_stateid       = req->saved_current_stateid;
                    break;
                default:
                    break;
            } /* switch */

            switch (argop->argop) {
                case OP_ACCESS:
                    chimera_nfs4_access(thread, req, argop, resop);
                    break;
                case OP_GETFH:
                    chimera_nfs4_getfh(thread, req, argop, resop);
                    break;
                case OP_PUTROOTFH:
                    chimera_nfs4_putrootfh(thread, req, argop, resop);
                    break;
                case OP_PUTPUBFH:
                    chimera_nfs4_putpubfh(thread, req, argop, resop);
                    break;
                case OP_GETATTR:
                    chimera_nfs4_getattr(thread, req, argop, resop);
                    break;
                case OP_SETATTR:
                    chimera_nfs4_setattr(thread, req, argop, resop);
                    break;
                case OP_CREATE:
                    chimera_nfs4_create(thread, req, argop, resop);
                    break;
                case OP_LOOKUP:
                    chimera_nfs4_lookup(thread, req, argop, resop);
                    break;
                case OP_OPENATTR:
                    chimera_nfs4_openattr(thread, req, argop, resop);
                    break;
                case OP_LOOKUPP:
                    chimera_nfs4_lookupp(thread, req, argop, resop);
                    break;
                case OP_PUTFH:
                    chimera_nfs4_putfh(thread, req, argop, resop);
                    break;
                case OP_SAVEFH:
                    chimera_nfs4_savefh(thread, req, argop, resop);
                    break;
                case OP_RESTOREFH:
                    chimera_nfs4_restorefh(thread, req, argop, resop);
                    break;
                case OP_LINK:
                    chimera_nfs4_link(thread, req, argop, resop);
                    break;
                case OP_RENAME:
                    chimera_nfs4_rename(thread, req, argop, resop);
                    break;
                case OP_OPEN:
                    chimera_nfs4_open(thread, req, argop, resop);
                    break;
                case OP_READDIR:
                    chimera_nfs4_readdir(thread, req, argop, resop);
                    break;
                case OP_READ:
                    chimera_nfs4_read(thread, req, argop, resop);
                    break;
                case OP_WRITE:
                    chimera_nfs4_write(thread, req, argop, resop);
                    break;
                case OP_COPY:
                    chimera_nfs4_copy(thread, req, argop, resop);
                    break;
                case OP_COMMIT:
                    chimera_nfs4_commit(thread, req, argop, resop);
                    break;
                case OP_CLOSE:
                    chimera_nfs4_close(thread, req, argop, resop);
                    break;
                case OP_REMOVE:
                    chimera_nfs4_remove(thread, req, argop, resop);
                    break;
                case OP_READLINK:
                    chimera_nfs4_readlink(thread, req, argop, resop);
                    break;
                case OP_SETCLIENTID:
                    chimera_nfs4_setclientid(thread, req, argop, resop);
                    break;
                case OP_SETCLIENTID_CONFIRM:
                    chimera_nfs4_setclientid_confirm(thread, req, argop, resop);
                    break;
                case OP_RENEW:
                    chimera_nfs4_renew(thread, req, argop, resop);
                    break;
                case OP_OPEN_CONFIRM:
                    chimera_nfs4_open_confirm(thread, req, argop, resop);
                    break;
                case OP_OPEN_DOWNGRADE:
                    chimera_nfs4_open_downgrade(thread, req, argop, resop);
                    break;
                case OP_RELEASE_LOCKOWNER:
                    chimera_nfs4_release_lockowner(thread, req, argop, resop);
                    break;
                case OP_EXCHANGE_ID:
                    chimera_nfs4_exchange_id(thread, req, argop, resop);
                    break;
                case OP_CREATE_SESSION:
                    chimera_nfs4_create_session(thread, req, argop, resop);
                    break;
                case OP_DESTROY_SESSION:
                    chimera_nfs4_destroy_session(thread, req, argop, resop);
                    break;
                case OP_DESTROY_CLIENTID:
                    chimera_nfs4_destroy_clientid(thread, req, argop, resop);
                    break;
                case OP_SEQUENCE:
                    req->seen_sequence = true;
                    chimera_nfs4_sequence(thread, req, argop, resop);
                    break;
                case OP_RECLAIM_COMPLETE:
                    chimera_nfs4_reclaim_complete(thread, req, argop, resop);
                    break;
                case OP_SECINFO:
                    chimera_nfs4_secinfo(thread, req, argop, resop);
                    break;
                case OP_SECINFO_NO_NAME:
                    chimera_nfs4_secinfo_no_name(thread, req, argop, resop);
                    break;
                case OP_FREE_STATEID:
                    chimera_nfs4_free_stateid(thread, req, argop, resop);
                    break;
                case OP_BACKCHANNEL_CTL:
                    chimera_nfs4_backchannel_ctl(thread, req, argop, resop);
                    break;
                case OP_BIND_CONN_TO_SESSION:
                    chimera_nfs4_bind_conn_to_session(thread, req, argop, resop);
                    break;
                case OP_TEST_STATEID:
                    chimera_nfs4_test_stateid(thread, req, argop, resop);
                    break;
                case OP_SET_SSV:
                    chimera_nfs4_set_ssv(thread, req, argop, resop);
                    break;
                case OP_ALLOCATE:
                    chimera_nfs4_allocate(thread, req, argop, resop);
                    break;
                case OP_DEALLOCATE:
                    chimera_nfs4_deallocate(thread, req, argop, resop);
                    break;
                case OP_SEEK:
                    chimera_nfs4_seek(thread, req, argop, resop);
                    break;
                case OP_READ_PLUS:
                    chimera_nfs4_read_plus(thread, req, argop, resop);
                    break;
                case OP_IO_ADVISE:
                    chimera_nfs4_io_advise(thread, req, argop, resop);
                    break;
                case OP_WRITE_SAME:
                    chimera_nfs4_write_same(thread, req, argop, resop);
                    break;
                case OP_CLONE:
                    chimera_nfs4_clone(thread, req, argop, resop);
                    break;
                case OP_GETXATTR:
                    chimera_nfs4_getxattr(thread, req, argop, resop);
                    break;
                case OP_SETXATTR:
                    chimera_nfs4_setxattr(thread, req, argop, resop);
                    break;
                case OP_LISTXATTRS:
                    chimera_nfs4_listxattrs(thread, req, argop, resop);
                    break;
                case OP_REMOVEXATTR:
                    chimera_nfs4_removexattr(thread, req, argop, resop);
                    break;
                case OP_GETDEVICEINFO:
                    chimera_nfs4_getdeviceinfo(thread, req, argop, resop);
                    break;
                case OP_LAYOUTGET:
                    chimera_nfs4_layoutget(thread, req, argop, resop);
                    break;
                case OP_LAYOUTRETURN:
                    chimera_nfs4_layoutreturn(thread, req, argop, resop);
                    break;
                case OP_LAYOUTCOMMIT:
                    chimera_nfs4_layoutcommit(thread, req, argop, resop);
                    break;
                case OP_LAYOUTSTATS:
                    chimera_nfs4_layoutstats(thread, req, argop, resop);
                    break;
                case OP_LAYOUTERROR:
                    chimera_nfs4_layouterror(thread, req, argop, resop);
                    break;
                case OP_GETDEVICELIST:
                    chimera_nfs4_getdevicelist(thread, req, argop, resop);
                    break;
                case OP_LOCK:
                    chimera_nfs4_lock(thread, req, argop, resop);
                    break;
                case OP_LOCKT:
                    chimera_nfs4_lockt(thread, req, argop, resop);
                    break;
                case OP_LOCKU:
                    chimera_nfs4_locku(thread, req, argop, resop);
                    break;
                case OP_VERIFY:
                    chimera_nfs4_verify(thread, req, argop, resop);
                    break;
                case OP_NVERIFY:
                    chimera_nfs4_nverify(thread, req, argop, resop);
                    break;
                case OP_DELEGRETURN:
                    chimera_nfs4_delegreturn(thread, req, argop, resop);
                    break;
                case OP_DELEGPURGE:
                    chimera_nfs4_delegpurge(thread, req, argop, resop);
                    break;
                default:
                    chimera_nfs_error("Unsupported operation: %d", argop->argop);
                    if (argop->argop >= OP_ACCESS && argop->argop <= OP_REMOVEXATTR) {
                        chimera_nfs4_compound_complete(req, NFS4ERR_NOTSUPP);
                    } else {
                        resop->resop = OP_ILLEGAL;
                        chimera_nfs4_compound_complete(req, NFS4ERR_OP_ILLEGAL);
                    }
                    break;
            } /* switch */

        }
    }
    thread->active = 0;

    if (thread->again) {
        thread->again = 0;
        req->index++;
        goto again;
    }
} /* chimera_nfs4_compound_process */

void
chimera_nfs4_compound(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct COMPOUND4args      *args,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct chimera_server_nfs_thread *thread = private_data;
    struct nfs_request               *req;
    int                               rc;

    req = nfs_request_alloc(thread, conn, encoding);

    chimera_nfs_map_cred_req(req, cred);
    req->export_id = 0;

    req->gss_service = (cred && cred->flavor == EVPL_RPC2_AUTH_RPCSEC_GSS) ?
        cred->gss.service : 0;

    /* Capture the RPC principal for EXCHANGE_ID record-matching. */
    if (cred && cred->flavor == EVPL_RPC2_AUTH_SYS) {
        req->principal_flavor          = cred->flavor;
        req->principal_uid             = cred->authsys.uid;
        req->principal_gid             = cred->authsys.gid;
        req->principal_machinename     = cred->authsys.machinename;
        req->principal_machinename_len = cred->authsys.machinename_len > 0 ?
            (uint32_t) cred->authsys.machinename_len : 0;
    } else if (cred && cred->flavor == EVPL_RPC2_AUTH_RPCSEC_GSS &&
               cred->gss.principal) {
        /* For RPCSEC_GSS the "machine credential" identity is the GSS principal
         * name; carry it as the machinename so EXCHANGE_ID can bind it for
         * SP4_MACH_CRED and per-op enforcement can compare against it. */
        req->principal_flavor          = cred->flavor;
        req->principal_uid             = 0;
        req->principal_gid             = 0;
        req->principal_machinename     = cred->gss.principal;
        req->principal_machinename_len = (uint32_t) strlen(cred->gss.principal);
    } else {
        req->principal_flavor          = cred ? cred->flavor : EVPL_RPC2_AUTH_NONE;
        req->principal_uid             = 0;
        req->principal_gid             = 0;
        req->principal_machinename     = NULL;
        req->principal_machinename_len = 0;
    }

    nfs4_dump_compound(req, args);
    nfs4_trace_compound(req, args);

    /* A compound starts out on the session its connection last bound (the
     * connection's current association); the association holds a refcount on
     * it, which keeps it valid while we take the request's own reference
     * below.  This is not an association test: those use nfs4_assoc_find.
     * However the session may already have been destroyed by a prior
     * DESTROY_SESSION compound -- in that case treat it as empty so that the
     * lookup-by-id paths produce the appropriate BADSESSION/BAD_STATEID
     * errors. */
    {
        struct nfs4_session *cached;

        nfs4_session_assert_conn_thread(thread, conn, "compound start");
        cached = nfs4_conn_current_session(thread, conn);

        nfs4_request_set_session(req, cached);

        /* A v4.0 compound runs on its implicit session and has no SEQUENCE,
         * so it is admitted here, once, at compound start.  A refusal (the
         * session was retired since is_live) leaves the compound without a
         * session, exactly as a retired cached session did before.  4.1+
         * compounds are admitted by SEQUENCE. */
        if (args->minorversion == 0 && req->session &&
            req->session->nfs4_session_implicit &&
            nfs4_request_admit(req, req->session) != NFS4_OK) {
            nfs4_request_set_session(req, NULL);
        }
    }
    req->args_compound       = args;
    req->res_compound.status = NFS4_OK;
    /* RFC 7530 §16.2.4: the server MUST echo the request tag back to the
     * client unchanged. xdr_opaque .data is owned by the request msg buffer
     * which lives until the response is sent. */
    req->res_compound.tag = args->tag;
    req->fhlen            = 0;
    req->saved_fhlen      = 0;
    /* Requests are recycled from a per-thread free list without being zeroed,
     * and only SAVEFH ever writes saved_export_id -- reset it so a policy
     * check on the saved side cannot read a previous compound's export. */
    req->saved_export_id             = 0;
    req->minorversion                = (uint8_t) args->minorversion;
    req->seen_sequence               = false;
    req->current_stateid_valid       = false;
    req->saved_current_stateid_valid = false;
    req->open_4_0_owner              = NULL;
    req->lock_4_0_open_owner         = NULL;
    req->lock_4_0_lock_owner         = NULL;

    /* NFSv4.0 duplicate-request caching is handled before the compound is
     * decoded, by the dispatcher wrapper in nfs4_v40_drc.c.  That wrapper cannot
     * see the operations -- they are still XDR at that point -- so it arms the
     * reply capture for every 4.0 COMPOUND and we disarm it here, now that the
     * argarray is decoded, unless the compound actually carries something that
     * must not be re-executed.
     *
     * Disarming means the reply is never cached, which is also what stops it
     * ever being replayed: the cache key covers a checksum of the request, so a
     * read-only COMPOUND can only ever match another read-only COMPOUND's entry,
     * and those are never created.
     *
     * 4.1+ arms its own capture from nfs4_replay_slot_acquire, which runs later,
     * in the SEQUENCE handler; nfs4_v40_drc_cancel_capture only clears a capture
     * this cache owns, so the two cannot interfere. */
    if (args->minorversion == 0 &&
        !nfs4_v40_drc_compound_cacheable(args)) {
        nfs4_v40_drc_cancel_capture(req->encoding);
    }

    /* Chimera implements NFS v4.0, v4.1 and v4.2 (minorversions 0–2).
     * Reject unknown minor versions with NFS4ERR_MINOR_VERS_MISMATCH per
     * RFC 7530 §16.2.4 / RFC 5661 §15.1.5.4. */
    if (args->minorversion > 2) {
        req->res_compound.status       = NFS4ERR_MINOR_VERS_MISMATCH;
        req->res_compound.num_resarray = 0;
        req->res_compound.resarray     = NULL;

        rc = thread->shared->nfs_v4.send_reply_NFSPROC4_COMPOUND(
            thread->evpl,
            NULL,
            &req->res_compound,
            req->encoding);
        chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");

        nfs_request_free(thread, req);
        return;
    }

    /* Remember which NFSv4 minor versions this connection has used, for
     * connection inspection.  Only the connection's own thread writes it. */
    uint64_t minor_bit = 1ULL << args->minorversion;
    uint64_t observed  = evpl_rpc2_conn_get_application_tag(conn);

    if (!(observed & minor_bit)) {
        evpl_rpc2_conn_set_application_tag(conn, observed | minor_bit);
    }

    /* RFC 7530 §16.2.3: the COMPOUND tag is a utf8str_cs; a malformed tag
     * is rejected with NFS4ERR_INVAL before any operation runs. */
    if (args->tag.len &&
        !chimera_nfs4_utf8_valid(args->tag.data, args->tag.len)) {
        req->res_compound.status       = NFS4ERR_INVAL;
        req->res_compound.num_resarray = 0;
        req->res_compound.resarray     = NULL;

        rc = thread->shared->nfs_v4.send_reply_NFSPROC4_COMPOUND(
            thread->evpl,
            NULL,
            &req->res_compound,
            req->encoding);
        chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");

        nfs_request_free(thread, req);
        return;
    }

    rc = xdr_dbuf_alloc_array(&req->res_compound, resarray, args->num_argarray, req->encoding->dbuf);

    if (rc) {
        req->res_compound.status       = NFS4ERR_RESOURCE;
        req->res_compound.num_resarray = 0;
        req->res_compound.resarray     = NULL;

        rc = thread->shared->nfs_v4.send_reply_NFSPROC4_COMPOUND(
            thread->evpl,
            NULL,
            &req->res_compound,
            req->encoding);
        chimera_nfs_abort_if(rc, "Failed to send RPC2 reply");

        nfs_request_free(thread, req);
        return;
    }

    req->index = 0;

    chimera_nfs4_compound_process(req, NFS4_OK);

} /* chimera_nfs4_compound */
