// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Ground-truth probe for how NFSv4.1 connections are associated with sessions,
 * against the in-process server, for the cases where one connection serves
 * several sessions or one session has several connections.  Each check drives
 * the server only through the NFS wire protocol and the session dump, and is
 * meant to be run from a sanitizer build: a recall sent over a connection that
 * has gone, or a session used after it was freed, is an AddressSanitizer
 * report.  The callback service on every client connection records which
 * connection carried each CB_RECALL.
 *
 *   p1       a session's backchannel is on connection C; a COMPOUND for another
 *            session of the client moves C to that session (SEQUENCE); C closes;
 *            a recall for a delegation on the first session follows.  No
 *            sanitizer report, and SEQUENCE on the first session reports
 *            SEQ4_STATUS_CB_PATH_DOWN_SESSION, while SEQUENCE on a session
 *            that never asked for a back channel does not.
 *   p1chain  the same, with C moved through BIND_CONN_TO_SESSION to a second and
 *            then a third session before it closes.
 *   p1alt    the same, with C moved away from the first session and back to it
 *            before a third session takes it.
 *   p1multi  two sessions of the client have C as their backchannel, a third
 *            takes C, and C closes.
 *   p2       two sessions on one connection, each bound in both directions:
 *            both keep working for fore-channel COMPOUNDs and callbacks, also
 *            after one of them is destroyed.
 *   p2b      two backchannel connections for one session: a recall uses the
 *            newer; when the newer closes, a recall uses the older.  When the
 *            older closes too, SEQUENCE reports CB_PATH_DOWN_SESSION until a
 *            back channel is bound again.
 *   p3       DESTROY_SESSION from a connection that is not associated with the
 *            session is NFS4ERR_CONN_NOT_BOUND_TO_SESSION, also when the
 *            connection is associated with another session of the same client
 *            or only with another client's session; from an associated
 *            connection it succeeds.  A client that never
 *            asked for a back channel is told of no callback path down.
 *   p4       BIND_CONN_TO_SESSION in each direction is answered FORE, BACK,
 *            BOTH and BOTH, and the dump records it.  Again on the same
 *            connections, a request that changes no channel is answered with
 *            the channels in effect and one that demands a change is
 *            NFS4ERR_INVAL and changes nothing; FORE_OR_BOTH on a fore-only
 *            connection adds the back channel.
 *   p5       SP4_MACH_CRED: SEQUENCE on a connection that is not associated
 *            with the session is refused, also when the connection is
 *            associated with another session of the same client; so is
 *            DESTROY_SESSION from such a connection.  A SEQUENCE on a
 *            connection bound for the back channel only is served, and the
 *            association stays back only.
 *   p6       destroying a session that has several connections: the later close
 *            of those connections is clean and the client's other session keeps
 *            working; the dump's counts drop with the retirement, and a
 *            connection that served two sessions then serves one.
 *   p7       DESTROY_SESSION followed at once by the close of the session's
 *            connections, repeated, so the close can arrive before the
 *            per-connection part of the retirement has run.
 *   p7b      the same with that part held (test seam) until the connections
 *            have closed, so every close comes first: the retired sessions
 *            stay referenced while it is held, and are all freed once the
 *            connections are gone.  Nothing is pinned, and the held removals
 *            never run against a closed connection.
 *   p8       a conflicting OPEN that recalls a delegation sent while the
 *            backchannel connection is closed, repeated with varying delay.
 *   p8b      a session with two backchannel connections; a conflicting OPEN
 *            that recalls a delegation sent while the newer one closes,
 *            repeated with varying delay.  The recall is selected on one
 *            thread and sent from the connection's own; it must never be sent
 *            on the closed connection from another thread, and recalls fall
 *            back to the older connection.  Statistical: whether a round hits
 *            the window depends on timing; p8c drives it deterministically.
 *   p8c      the same window, held open by the route test seam: the recall
 *            picks the newer connection's thread, the newer closes before it is
 *            queued there, so that thread selects the older connection, which
 *            belongs to another thread.  The recall must reach the older
 *            connection from its own thread (a send from the selecting thread
 *            is a libevpl abort, a send on the closed one a sanitizer report).
 *   p8d      a recall held by the route test seam on the newer connection's
 *            own thread, after it selected that connection and before the
 *            re-check that the association is still there; the session is
 *            destroyed from the older connection meanwhile.  Released, the
 *            recall must find no path and send nothing.  (Closing the newer
 *            connection cannot open this window: its disconnect runs on the
 *            held thread.)
 *   p9       a SEQUENCE that is in flight while its connection closes,
 *            repeated, and a COMPOUND parked after SEQUENCE while its
 *            connection closes; afterwards the sessions can be destroyed and
 *            are gone.
 *   p10      a COMPOUND that is parked after SEQUENCE and carries a
 *            CREATE_SESSION asking for a back channel, whose connection closes
 *            while it is parked: when it resumes it must not associate the
 *            dead connection with the new session (nothing would ever
 *            disconnect it again), and the new session must be destroyable and
 *            freed.  Needs a sanitizer build to see the leak.  Two guards stop
 *            it, the closed registry left on the connection and the connection
 *            state check in nfs4_conn_bind; p10 detects the removal of both,
 *            not of either one alone.
 *   p11      one long-lived connection serving many CREATE_SESSION /
 *            DESTROY_SESSION cycles: no destroyed session stays referenced by
 *            the connection (the sessions-by-state gauge has none left
 *            reclaimable), and the connection keeps working.
 *   p12      two backchannel connections for one session; the newer one
 *            stops answering callbacks while it stays open, with a recall
 *            outstanding on it.  BIND_CONN_TO_SESSION(BACK) on the older one,
 *            already BOTH, is NFS4ERR_INVAL and changes nothing: no recall is
 *            sent again.  BACK_OR_BOTH there moves callbacks to it: the
 *            outstanding recall is sent again over it, and so is the next
 *            recall.  Refused FORE and BACK binds on the newer one, refused
 *            BACK and BACK_OR_BOTH binds on a fore-only third connection,
 *            and a SEQUENCE on the newer one do not move them;
 *            FORE_OR_BOTH and BACK_OR_BOTH on a BOTH connection do.  The late answer to the recall
 *            on the newer one does not mark the path down.
 *
 * The registry's counts are read from the state dump (assoc_dump_counts).
 */

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"
#include "server/nfs/nfs4_compound_test_gate.h"
#include "server/nfs/nfs4_assoc_test_gate.h"

#define A_DELAY      10008
#define A_MAX_RECALL 16
#define A_PROG       0x40000000u

static int             failures = 0;
static struct mbt_env *a_genv;

static void
expect(
    const char *label,
    int         ok,
    const char *fmt,
    ...)
{
    va_list ap;

    printf("  %s %s: ", ok ? "ok  " : "FAIL", label);
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
    if (!ok) {
        failures++;
    }
} /* expect */

/* ---- one client connection ------------------------------------------------ */

struct aconn {
    struct evpl_rpc2_conn     *conn;
    int                        nrecalls;
    uint8_t                    recalls[A_MAX_RECALL][12];
    /* While `hold` is set, the next CB_COMPOUND is recorded but not answered
     * (a back channel that stopped answering and is still open); its reply
     * waits in held_* for a_release_held. */
    int                        hold;
    struct evpl               *held_evpl;
    struct evpl_rpc2_encoding *held_enc;
};

static struct aconn *a_all[1024];
static int           a_nall;

struct asess {
    uint8_t  id[NFS4_SESSIONID_SIZE];
    uint32_t seq;
};

/* The callback service: answer CB_SEQUENCE, record CB_RECALL on the connection
 * that carried it. */
static void
a_cb_compound(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct CB_COMPOUND4args   *args,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct aconn          *ac = private_data;
    struct CB_COMPOUND4res res;
    struct nfs_cb_resop4  *resarray;
    uint32_t               i;
    int                    rc;

    (void) conn;
    (void) cred;
    memset(&res, 0, sizeof(res));
    resarray = xdr_dbuf_alloc_space(
        sizeof(*resarray) * (args->num_argarray ? args->num_argarray : 1),
        encoding->dbuf);
    if (!resarray) {
        res.status = NFS4ERR_RESOURCE;
        rc         = a_genv->nfs_v4_cb.send_reply_CB_COMPOUND(evpl, NULL, &res,
                                                              encoding);
        (void) rc;
        return;
    }

    for (i = 0; i < args->num_argarray; i++) {
        struct nfs_cb_argop4 *argop = &args->argarray[i];
        struct nfs_cb_resop4 *resop = &resarray[i];

        memset(resop, 0, sizeof(*resop));
        resop->resop = argop->argop;
        switch (argop->argop) {
            case OP_CB_SEQUENCE:
                memcpy(resop->opcbsequence.csr_resok4.csr_sessionid,
                       argop->opcbsequence.csa_sessionid, 16);
                resop->opcbsequence.csr_resok4.csr_sequenceid =
                    argop->opcbsequence.csa_sequenceid;
                resop->opcbsequence.csr_resok4.csr_slotid =
                    argop->opcbsequence.csa_slotid;
                resop->opcbsequence.csr_resok4.csr_highest_slotid =
                    argop->opcbsequence.csa_highest_slotid;
                resop->opcbsequence.csr_resok4.csr_target_highest_slotid =
                    argop->opcbsequence.csa_highest_slotid;
                resop->opcbsequence.csr_status = NFS4_OK;
                break;
            case OP_CB_RECALL:
                if (ac->nrecalls < A_MAX_RECALL) {
                    memcpy(ac->recalls[ac->nrecalls],
                           argop->opcbrecall.stateid.other, 12);
                    ac->nrecalls++;
                }
                resop->opcbrecall.status = NFS4_OK;
                break;
            default:
                resop->opcbrecall.status = NFS4ERR_NOTSUPP;
                break;
        } /* switch */
    }
    if (ac->hold && !ac->held_enc) {
        ac->held_evpl = evpl;
        ac->held_enc  = encoding;
        return;
    }
    res.status       = NFS4_OK;
    res.num_resarray = args->num_argarray;
    res.resarray     = resarray;
    rc               = a_genv->nfs_v4_cb.send_reply_CB_COMPOUND(evpl, NULL, &res, encoding);
    (void) rc;
} /* a_cb_compound */

/* Answer the CB_COMPOUND ac held, late and with an error (NFS4ERR_DELAY), and
 * stop holding. */
static void
a_release_held(struct aconn *ac)
{
    struct CB_COMPOUND4res res;
    int                    rc;

    ac->hold = 0;
    if (!ac->held_enc) {
        return;
    }
    memset(&res, 0, sizeof(res));
    res.status = NFS4ERR_DELAY;
    rc         = a_genv->nfs_v4_cb.send_reply_CB_COMPOUND(ac->held_evpl, NULL,
                                                          &res, ac->held_enc);
    (void) rc;
    ac->held_enc  = NULL;
    ac->held_evpl = NULL;
} /* a_release_held */

/* Everything a check reads out of one COMPOUND's reply. */
struct areply {
    int             done;
    int             rpc_err;
    uint32_t        status;
    int             nres;
    uint32_t        st[8];
    uint32_t        seq_flags;
    uint32_t        bind_dir;
    struct mbt_fh   fh;
    uint32_t        deleg_type;
    struct stateid4 deleg_sid;
    uint64_t        clientid;
    uint32_t        eir_seq;
    uint8_t         sessionid[NFS4_SESSIONID_SIZE];
};

static void
a_reply_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct areply *r = private_data;
    uint32_t       i;

    (void) evpl;
    (void) verf;
    r->rpc_err = status;
    if (status == 0) {
        r->status = reply->status;
        r->nres   = (int) reply->num_resarray;
        for (i = 0; i < reply->num_resarray && i < 8; i++) {
            const struct nfs_resop4 *op = &reply->resarray[i];

            switch (op->resop) {
                case OP_SEQUENCE:
                    r->st[i] = op->opsequence.sr_status;
                    if (r->st[i] == NFS4_OK) {
                        r->seq_flags =
                            op->opsequence.sr_resok4.sr_status_flags;
                    }
                    break;
                case OP_PUTFH:
                    r->st[i] = op->opputfh.status;
                    break;
                case OP_PUTROOTFH:
                    r->st[i] = op->opputrootfh.status;
                    break;
                case OP_LOOKUP:
                    r->st[i] = op->oplookup.status;
                    break;
                case OP_GETFH:
                    r->st[i] = op->opgetfh.status;
                    if (r->st[i] == NFS4_OK) {
                        mbt_copy_fh(&r->fh, &op->opgetfh.resok4.object);
                    }
                    break;
                case OP_OPEN:
                    r->st[i] = op->opopen.status;
                    if (r->st[i] == NFS4_OK) {
                        r->deleg_type =
                            op->opopen.resok4.delegation.delegation_type;
                        if (r->deleg_type == OPEN_DELEGATE_READ) {
                            r->deleg_sid =
                                op->opopen.resok4.delegation.read.stateid;
                        } else if (r->deleg_type == OPEN_DELEGATE_WRITE) {
                            r->deleg_sid =
                                op->opopen.resok4.delegation.write.stateid;
                        }
                    }
                    break;
                case OP_EXCHANGE_ID:
                    r->st[i] = op->opexchange_id.eir_status;
                    if (r->st[i] == NFS4_OK) {
                        r->clientid = op->opexchange_id.eir_resok4.eir_clientid;
                        r->eir_seq  =
                            op->opexchange_id.eir_resok4.eir_sequenceid;
                    }
                    break;
                case OP_CREATE_SESSION:
                    r->st[i] = op->opcreate_session.csr_status;
                    if (r->st[i] == NFS4_OK) {
                        memcpy(r->sessionid,
                               op->opcreate_session.csr_resok4.csr_sessionid,
                               NFS4_SESSIONID_SIZE);
                    }
                    break;
                case OP_DESTROY_SESSION:
                    r->st[i] = op->opdestroy_session.dsr_status;
                    break;
                case OP_BIND_CONN_TO_SESSION:
                    r->st[i] = op->opbind_conn_to_session.bctsr_status;
                    if (r->st[i] == NFS4_OK) {
                        r->bind_dir =
                            op->opbind_conn_to_session.bctsr_resok4.bctsr_dir;
                    }
                    break;
                case OP_RECLAIM_COMPLETE:
                    r->st[i] = op->opreclaim_complete.rcr_status;
                    break;
                default:
                    r->st[i] = 0;
                    break;
            } /* switch */
        }
    }
    r->done = 1;
} /* a_reply_cb */

/* Send ops on ac, preceded by SEQUENCE on `sess` unless it is NULL, and return
 * without waiting.  `r` must outlive the call: a COMPOUND whose connection is
 * closed may be answered, with an error, long after. */
static void
a_send(
    struct mbt_env    *env,
    struct aconn      *ac,
    struct asess      *sess,
    struct nfs_argop4 *ops,
    int                nops,
    struct areply     *r)
{
    struct nfs_argop4    argarray[8];
    struct COMPOUND4args args;
    int                  base = 0;
    int                  i;

    memset(r, 0, sizeof(*r));
    memset(&args, 0, sizeof(args));
    memset(argarray, 0, sizeof(argarray));

    if (sess) {
        argarray[0].argop = OP_SEQUENCE;
        memcpy(argarray[0].opsequence.sa_sessionid, sess->id,
               NFS4_SESSIONID_SIZE);
        argarray[0].opsequence.sa_sequenceid = sess->seq + 1;
        base                                 = 1;
    }
    for (i = 0; i < nops; i++) {
        argarray[base + i] = ops[i];
    }
    args.minorversion = 1;
    args.argarray     = argarray;
    args.num_argarray = (uint32_t) (base + nops);

    env->nfs_v4.send_call_NFSPROC4_COMPOUND(&env->nfs_v4.rpc2, env->evpl,
                                            ac->conn, &env->cred, &args,
                                            0, 0, NULL, 0, 0,
                                            a_reply_cb, r);
} /* a_send */

static void
a_wait(
    struct mbt_env *env,
    struct areply  *r)
{
    while (!r->done) {
        evpl_continue(env->evpl);
    }
    if (r->rpc_err) {
        fprintf(stderr, "transport error %d\n", r->rpc_err);
        exit(2);
    }
} /* a_wait */

static struct areply
a_compound(
    struct mbt_env    *env,
    struct aconn      *ac,
    struct asess      *sess,
    struct nfs_argop4 *ops,
    int                nops)
{
    struct areply r;

    a_send(env, ac, sess, ops, nops, &r);
    a_wait(env, &r);
    if (sess && r.nres > 0 && r.st[0] == NFS4_OK) {
        sess->seq++;
    }
    return r;
} /* a_compound */

/* A connection whose client side serves the callback program, so the server
 * may run a backchannel over it. */
static struct aconn *
a_connect(struct mbt_env *env)
{
    static struct evpl_rpc2_program *progs[1];
    struct aconn                    *ac = calloc(1, sizeof(*ac));
    struct evpl_endpoint            *ep;

    /* Kept reachable until exit so a leak report names only the server's. */
    if (a_nall < 1024) {
        a_all[a_nall++] = ac;
    }

    progs[0] = &env->nfs_v4_cb.rpc2;
    ep       = chimera_tcp_flavor_endpoint_create(CHIMERA_TCP_FLAVOR_INPROC,
                                                  "127.0.0.1", 2049);
    ac->conn = evpl_rpc2_client_connect(env->rpc2_thread, EVPL_STREAM_INPROC,
                                        ep, progs, 1, ac);
    if (!ac->conn) {
        fprintf(stderr, "cannot open a connection\n");
        exit(2);
    }
    return ac;
} /* a_connect */

/* ---- waiting -------------------------------------------------------------- */

struct a_tick {
    struct evpl_timer timer;
    volatile int      ticks;
};

static void
a_tick_cb(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    (void) evpl;
    ((struct a_tick *) timer)->ticks++;
} /* a_tick_cb */

/* Pump the client's event loop for `ms` milliseconds, or until the gate holds
 * `parked` COMPOUNDs when `parked` is not negative.  A long wait counts ticks
 * of 50 ms, not 1 ms: where timers fire no finer than about 15 ms (Windows),
 * 2500 ticks of 1 ms take close to 40 s, past the watchdog. */
static int
a_pump(
    struct mbt_env *env,
    int             ms,
    int             parked)
{
    struct a_tick t;
    int           met;
    int           coarse = ms >= 100;
    int           want   = coarse ? (ms + 49) / 50 : ms;

    t.ticks = 0;
    evpl_add_timer(env->evpl, &t.timer, a_tick_cb, coarse ? 50000 : 1000);
    while (!(met = parked >= 0 &&
                 atomic_load(&chimera_nfs4_compound_test_gate.parked) == parked) &&
           t.ticks < want) {
        evpl_continue(env->evpl);
    }
    evpl_remove_timer(env->evpl, &t.timer);
    return met;
} /* a_pump */

static int
a_wait_gone(
    struct mbt_env     *env,
    const struct asess *sess)
{
    const char *state;
    uint32_t    admitted;
    int         i;

    for (i = 0; i < 10000; i++) {
        if (chimera_nfs4_session_dump_lookup(env->server, sess->id, &state,
                                             &admitted) != 0) {
            return 1;
        }
        a_pump(env, 1, -1);
    }
    return 0;
} /* a_wait_gone */

static void
a_close(
    struct mbt_env *env,
    struct aconn   *ac)
{
    evpl_rpc2_client_disconnect(env->rpc2_thread, ac->conn);
} /* a_close */

/* ---- session setup -------------------------------------------------------- */

static uint64_t
a_exchange_id(
    struct mbt_env    *env,
    struct aconn      *ac,
    const char        *owner,
    state_protect_how4 how,
    uint32_t          *csa_seq)
{
    /* The set RFC 8881 Section 18.35.3 names as the one a client requests. */
    static uint32_t   enforce[2] = {
        1u << 7,
            (1u << (41 - 32)) | (1u << (42 - 32)) | (1u << (43 - 32)) |
            (1u << (44 - 32)) | (1u << (57 - 32)),
    };
    struct nfs_argop4 op;
    struct areply     r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_EXCHANGE_ID;
    memset(op.opexchange_id.eia_clientowner.co_verifier, 0x5b, 8);
    op.opexchange_id.eia_clientowner.co_ownerid.data = (void *) owner;
    op.opexchange_id.eia_clientowner.co_ownerid.len  = (uint32_t) strlen(owner);
    op.opexchange_id.eia_state_protect.spa_how       = how;
    if (how == SP4_MACH_CRED) {
        op.opexchange_id.eia_state_protect.spa_mach_ops.num_spo_must_enforce = 2;
        op.opexchange_id.eia_state_protect.spa_mach_ops.spo_must_enforce     =
            enforce;
    }

    r = a_compound(env, ac, NULL, &op, 1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "EXCHANGE_ID (%s) failed: %u\n", owner, r.status);
        exit(2);
    }
    *csa_seq = r.eir_seq;
    return r.clientid;
} /* a_exchange_id */

/* CREATE_SESSION over ac, which associates it with the new session; with
 * CREATE_SESSION4_FLAG_CONN_BACK_CHAN ac is also its backchannel. */
static void
a_create_session(
    struct mbt_env *env,
    struct aconn   *ac,
    uint64_t        clientid,
    uint32_t       *csa_seq,
    uint32_t        flags,
    struct asess   *sess)
{
    static struct channel_attrs4      chan = {
        .ca_maxrequestsize         = 1048576,
        .ca_maxresponsesize        = 1048576,
        .ca_maxresponsesize_cached = 65536,
        .ca_maxoperations          = 16,
        .ca_maxrequests            = 8,
    };
    static struct callback_sec_parms4 sec = { .cb_secflavor = AUTH_NONE };
    struct nfs_argop4                 op;
    struct areply                     r;

    memset(&op, 0, sizeof(op));
    op.argop                                = OP_CREATE_SESSION;
    op.opcreate_session.csa_clientid        = clientid;
    op.opcreate_session.csa_flags           = flags;
    op.opcreate_session.csa_cb_program      = A_PROG;
    op.opcreate_session.csa_sequence        = (*csa_seq)++;
    op.opcreate_session.csa_fore_chan_attrs = chan;
    op.opcreate_session.csa_back_chan_attrs = chan;
    op.opcreate_session.num_csa_sec_parms   = 1;
    op.opcreate_session.csa_sec_parms       = &sec;
    r                                       = a_compound(env, ac, NULL, &op, 1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "CREATE_SESSION failed: %u\n", r.status);
        exit(2);
    }
    memcpy(sess->id, r.sessionid, NFS4_SESSIONID_SIZE);
    sess->seq = 0;
} /* a_create_session */

static void
a_reclaim_complete(
    struct mbt_env *env,
    struct aconn   *ac,
    struct asess   *sess)
{
    struct nfs_argop4 op;
    struct areply     r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_RECLAIM_COMPLETE;
    r        = a_compound(env, ac, sess, &op, 1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "RECLAIM_COMPLETE failed: %u\n", r.status);
        exit(2);
    }
} /* a_reclaim_complete */

static uint32_t
a_destroy_session(
    struct mbt_env *env,
    struct aconn   *ac,
    struct asess   *sess)
{
    struct nfs_argop4 op;
    struct areply     r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_DESTROY_SESSION;
    memcpy(op.opdestroy_session.dsa_sessionid, sess->id, NFS4_SESSIONID_SIZE);
    r = a_compound(env, ac, NULL, &op, 1);
    return r.nres >= 1 ? r.st[0] : r.status;
} /* a_destroy_session */

static uint32_t
a_bind(
    struct mbt_env          *env,
    struct aconn            *ac,
    const struct asess      *sess,
    channel_dir_from_client4 dir,
    uint32_t                *reply_dir)
{
    struct nfs_argop4 op;
    struct areply     r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_BIND_CONN_TO_SESSION;
    memcpy(op.opbind_conn_to_session.bctsa_sessid, sess->id,
           NFS4_SESSIONID_SIZE);
    op.opbind_conn_to_session.bctsa_dir = dir;
    r                                   = a_compound(env, ac, NULL, &op, 1);
    if (reply_dir) {
        *reply_dir = r.bind_dir;
    }
    return r.nres >= 1 ? r.st[0] : r.status;
} /* a_bind */

/* SEQUENCE alone; returns its status and, when it succeeds, its flags. */
static uint32_t
a_sequence(
    struct mbt_env *env,
    struct aconn   *ac,
    struct asess   *sess,
    uint32_t       *flags)
{
    struct areply r = a_compound(env, ac, sess, NULL, 0);

    if (flags) {
        *flags = r.seq_flags;
    }
    return r.nres >= 1 ? r.st[0] : r.status;
} /* a_sequence */

/* ---- delegations and recalls ---------------------------------------------- */

static struct nfs_argop4
a_op_putfh(const struct mbt_fh *fh)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop               = OP_PUTFH;
    a.opputfh.object.data = (void *) fh->data;
    a.opputfh.object.len  = fh->len;
    return a;
} /* a_op_putfh */

static void
a_open_ops(
    struct nfs_argop4   *ops,
    const struct mbt_fh *root,
    uint64_t             clientid,
    const char          *owner,
    const char          *name)
{
    ops[0] = a_op_putfh(root);
    memset(&ops[1], 0, sizeof(ops[1]));
    ops[1].argop                   = OP_OPEN;
    ops[1].opopen.share_access     = 3;
    ops[1].opopen.owner.clientid   = clientid;
    ops[1].opopen.owner.owner.data = (void *) owner;
    ops[1].opopen.owner.owner.len  = (uint32_t) strlen(owner);
    ops[1].opopen.openhow.opentype = OPEN4_CREATE;
    ops[1].opopen.openhow.how.mode = UNCHECKED4;
    ops[1].opopen.claim.claim      = CLAIM_NULL;
    ops[1].opopen.claim.file.data  = (void *) name;
    ops[1].opopen.claim.file.len   = (uint32_t) strlen(name);
} /* a_open_ops */

/* The client the checks use to raise conflicts, and the export root. */
struct actx {
    struct mbt_env *env;
    struct aconn   *oc;
    struct asess    os;
    uint64_t        ocid;
    struct mbt_fh   root;
};

static void
actx_init(
    struct actx    *x,
    struct mbt_env *env)
{
    struct nfs_argop4 ops[3];
    struct areply     r;
    uint32_t          csa_seq;

    memset(x, 0, sizeof(*x));
    x->env  = env;
    x->oc   = a_connect(env);
    x->ocid = a_exchange_id(env, x->oc, "assoc-other", SP4_NONE, &csa_seq);
    a_create_session(env, x->oc, x->ocid, &csa_seq,
                     CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &x->os);
    a_reclaim_complete(env, x->oc, &x->os);

    memset(ops, 0, sizeof(ops));
    ops[0].argop                 = OP_PUTROOTFH;
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = "fs0";
    ops[1].oplookup.objname.len  = 3;
    ops[2].argop                 = OP_GETFH;
    r                            = a_compound(env, x->oc, &x->os, ops, 3);
    if (r.status != NFS4_OK || !r.fh.has) {
        fprintf(stderr, "cannot resolve the export root: %u\n", r.status);
        exit(2);
    }
    x->root = r.fh;
} /* actx_init */

/* The delegation type granted to `clientid` by the second of two OPENs of a
 * fresh file over (ac, sess); the first may only kick the path probe. */
static uint32_t
a_deleg(
    struct actx     *x,
    struct aconn    *ac,
    struct asess    *sess,
    uint64_t         clientid,
    const char      *owner,
    const char      *name,
    struct stateid4 *sid)
{
    struct nfs_argop4 ops[2];
    struct areply     r;
    char              kick[64];

    snprintf(kick, sizeof(kick), "%s-kick", name);
    a_open_ops(ops, &x->root, clientid, owner, kick);
    (void) a_compound(x->env, ac, sess, ops, 2);
    a_open_ops(ops, &x->root, clientid, owner, name);
    r = a_compound(x->env, ac, sess, ops, 2);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "OPEN %s failed: %u\n", name, r.status);
        exit(2);
    }
    if (sid) {
        *sid = r.deleg_sid;
    }
    return r.deleg_type;
} /* a_deleg */

static int
a_recalled_on(
    const struct aconn    *ac,
    const struct stateid4 *sid)
{
    int i;

    for (i = 0; i < ac->nrecalls; i++) {
        if (memcmp(ac->recalls[i], sid->other, 12) == 0) {
            return 1;
        }
    }
    return 0;
} /* a_recalled_on */

/* The conflicting OPEN that recalls a delegation, from the other client; then
 * pump until one of `holders` has seen the recall, or give up.  Returns the
 * OPEN's status. */
static uint32_t
a_conflict(
    struct actx           *x,
    const char            *name,
    const struct stateid4 *sid,
    struct aconn         **holders,
    int                    nholders)
{
    struct nfs_argop4 ops[2];
    struct areply     r;
    int               i, k, seen = 0;

    a_open_ops(ops, &x->root, x->ocid, "assoc-conflict", name);
    r = a_compound(x->env, x->oc, &x->os, ops, 2);
    for (i = 0; i < 200 && !seen; i++) {
        for (k = 0; k < nholders; k++) {
            seen |= a_recalled_on(holders[k], sid);
        }
        if (!seen) {
            a_pump(x->env, 5, -1);
        }
    }
    return r.nres >= 3 ? r.st[2] : r.status;
} /* a_conflict */

/* Either callback-path-down status bit: the client's (CB_PATH_DOWN) or the
 * session's own back channel (CB_PATH_DOWN_SESSION). */
#define A_DOWN_BITS (SEQ4_STATUS_CB_PATH_DOWN | SEQ4_STATUS_CB_PATH_DOWN_SESSION)

/* Poll SEQUENCE on (ac, sess) for up to about two seconds until it reports the
 * session's back channel down.  Returns the last flags. */
static uint32_t
a_wait_path_down(
    struct mbt_env *env,
    struct aconn   *ac,
    struct asess   *sess)
{
    uint32_t flags = 0;
    int      i;

    for (i = 0; i < 200; i++) {
        if (a_sequence(env, ac, sess, &flags) != NFS4_OK) {
            return 0;
        }
        if (flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION) {
            break;
        }
        a_pump(env, 10, -1);
    }
    return flags;
} /* a_wait_path_down */

static const char *
a_dt_name(uint32_t t)
{
    return t == 0 ? "none" : t == 1 ? "read" : t == 2 ? "write" : "?";
} /* a_dt_name */

/*
 * Retired sessions the server still holds a reference on (cleanup done, not
 * freed), from the sessions-by-state gauge.  The lease sweep publishes it once
 * a second, so callers pump past a sweep first.  -1 when it is not there.
 */
static long long
a_reclaimable(struct mbt_env *env)
{
    static char       buf[1 << 20];
    static const char want[] =
        "\nchimera_nfs4_sessions_by_state{state=\"reclaimable\"} ";
    const char       *p;
    int               n;

    n = prometheus_metrics_scrape(env->metrics, buf, sizeof(buf) - 1);
    if (n <= 0) {
        return -1;
    }
    buf[n] = '\0';
    p      = strstr(buf, want);
    return p ? atoll(p + strlen(want)) : -1;
} /* a_reclaimable */

/* Pump past two lease sweeps, then read a_reclaimable. */
static long long
a_reclaimable_settled(struct mbt_env *env)
{
    a_pump(env, 2500, -1);
    return a_reclaimable(env);
} /* a_reclaimable_settled */

/* The registry's counts for a session, from the state dump: associations by
 * direction, and for each association the number of sessions its connection
 * is associated with (sorted, ascending).  Returns -1 when the dump no longer
 * has the session. */
#define A_MAX_ASSOC 16

static int
assoc_dump_counts(
    struct mbt_env     *env,
    const struct asess *sess,
    int                *fore,
    int                *back,
    int                *both,
    uint32_t           *conns,
    uint32_t           *nconn)
{
    uint32_t f, b, o, i, j, n = 0;

    *fore  = *back = *both = 0;
    *nconn = 0;
    if (chimera_nfs4_session_dump_assocs(env->server, sess->id, &f, &b, &o,
                                         conns, A_MAX_ASSOC, &n) != 0) {
        return -1;
    }
    *fore  = f;
    *back  = b;
    *both  = o;
    *nconn = n;
    for (i = 1; i < n && i < A_MAX_ASSOC; i++) {
        uint32_t v = conns[i];

        for (j = i; j > 0 && conns[j - 1] > v; j--) {
            conns[j] = conns[j - 1];
        }
        conns[j] = v;
    }
    return 0;
} /* assoc_dump_counts */

/* ---- p1 ------------------------------------------------------------------- */

/* How the connection C that carries session A's backchannel is moved to other
 * sessions before it closes. */
enum {
    MOVE_SEQUENCE,      /* SEQUENCE(B) on C */
    MOVE_BIND_CHAIN,    /* BIND(B), BIND(D) on C */
    MOVE_ALT,           /* SEQUENCE(B), SEQUENCE(A), SEQUENCE(D) on C */
    MOVE_MULTI,         /* B also has C as backchannel; SEQUENCE(D) on C */
};

static void
check_p1(
    struct mbt_env *env,
    int             move)
{
    struct actx     x;
    struct aconn   *c, *d, *e;
    struct asess    sa, sb, sd;
    struct stateid4 sid;
    uint64_t        cid;
    uint32_t        csa_seq, st, flags, dt;

    actx_init(&x, env);
    c   = a_connect(env);
    d   = a_connect(env);
    e   = a_connect(env);
    cid = a_exchange_id(env, c, "assoc-p1", SP4_NONE, &csa_seq);
    a_create_session(env, c, cid, &csa_seq,
                     CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
    a_reclaim_complete(env, c, &sa);
    a_create_session(env, d, cid, &csa_seq, 0, &sb);
    a_create_session(env, e, cid, &csa_seq, 0, &sd);

    dt = a_deleg(&x, c, &sa, cid, "p1-oo", "p1", &sid);
    expect("p1", dt == OPEN_DELEGATE_WRITE,
           "a delegation while the backchannel is up: %s", a_dt_name(dt));
    st = a_sequence(env, d, &sb, &flags);
    expect("p1", st == NFS4_OK && !(flags & A_DOWN_BITS),
           "SEQUENCE(B), which never asked for a back channel, while A's is "
           "up: %u flags 0x%x", st, flags);

    switch (move) {
        case MOVE_SEQUENCE:
            st = a_sequence(env, c, &sb, NULL);
            expect("p1", st == NFS4_OK, "SEQUENCE(B) on C: %u", st);
            break;
        case MOVE_BIND_CHAIN:
            st = a_bind(env, c, &sb, CDFC4_FORE, NULL);
            expect("p1", st == NFS4_OK, "BIND(B, FORE) on C: %u", st);
            st = a_bind(env, c, &sd, CDFC4_FORE, NULL);
            expect("p1", st == NFS4_OK, "BIND(D, FORE) on C: %u", st);
            break;
        case MOVE_ALT:
            st = a_sequence(env, c, &sb, NULL);
            expect("p1", st == NFS4_OK, "SEQUENCE(B) on C: %u", st);
            st = a_sequence(env, c, &sa, NULL);
            expect("p1", st == NFS4_OK, "SEQUENCE(A) on C: %u", st);
            st = a_sequence(env, c, &sd, NULL);
            expect("p1", st == NFS4_OK, "SEQUENCE(D) on C: %u", st);
            break;
        case MOVE_MULTI:
            st = a_bind(env, c, &sb, CDFC4_BACK_OR_BOTH, NULL);
            expect("p1", st == NFS4_OK, "BIND(B, BACK_OR_BOTH) on C: %u", st);
            st = a_sequence(env, c, &sd, NULL);
            expect("p1", st == NFS4_OK, "SEQUENCE(D) on C: %u", st);
            break;
    } /* switch */

    a_close(env, c);

    /* The server sees the disconnect on its own thread, in its own time. */
    flags = a_wait_path_down(env, d, &sa);
    expect("p1", (flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION) != 0,
           "SEQUENCE(A) reports CB_PATH_DOWN_SESSION once C is gone: flags "
           "0x%x", flags);
    /* B never had a back channel, except in MOVE_MULTI, where C was B's too:
     * only then is B told its own is down (the client-wide bit may be set
     * either way, for A's). */
    if (move == MOVE_MULTI) {
        /* The same disconnect walk takes A's and B's, in either order. */
        flags = a_wait_path_down(env, d, &sb);
        expect("p1", (flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION) != 0,
               "SEQUENCE(B), whose back channel C was too, reports "
               "CB_PATH_DOWN_SESSION: flags 0x%x", flags);
    } else {
        st = a_sequence(env, d, &sb, &flags);
        expect("p1", st == NFS4_OK &&
               !(flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION),
               "SEQUENCE(B), which never asked for a back channel, does not "
               "report CB_PATH_DOWN_SESSION: %u flags 0x%x", st, flags);
    }

    /* The recall: the connection is gone, so it must not be sent on it. */
    st = a_conflict(&x, "p1", &sid, &c, 1);
    expect("p1", st == A_DELAY,
           "a conflicting OPEN with no backchannel is delayed: %u", st);
    expect("p1", !a_recalled_on(c, &sid), "no recall on the closed connection");

    st = a_sequence(env, d, &sb, NULL);
    expect("p1", st == NFS4_OK, "the server still answers: %u", st);
    a_close(env, d);
    a_close(env, e);
    a_close(env, x.oc);
} /* check_p1 */

/* ---- p2 ------------------------------------------------------------------- */

static void
check_p2(struct mbt_env *env)
{
    struct actx     x;
    struct aconn   *c;
    struct asess    sa, sb;
    struct stateid4 sid;
    uint64_t        cid;
    uint32_t        csa_seq, st, flags, dt, bd;

    actx_init(&x, env);
    c   = a_connect(env);
    cid = a_exchange_id(env, c, "assoc-p2", SP4_NONE, &csa_seq);
    a_create_session(env, c, cid, &csa_seq, 0, &sa);
    a_reclaim_complete(env, c, &sa);
    a_create_session(env, c, cid, &csa_seq, 0, &sb);

    /* C is associated with both sessions for the fore channel only (their
     * CREATE_SESSIONs).  BACK_OR_BOTH there demands the back channel, a
     * change to the connection's channels: refused (RFC 8881 Section
     * 18.34.3).  FORE_OR_BOTH adds it. */
    st = a_bind(env, c, &sa, CDFC4_BACK_OR_BOTH, &bd);
    expect("p2", st == NFS4ERR_INVAL,
           "BIND(A, BACK_OR_BOTH) on C, fore only: %u (want %u)", st,
           NFS4ERR_INVAL);
    st = a_bind(env, c, &sa, CDFC4_FORE_OR_BOTH, &bd);
    expect("p2", st == NFS4_OK && bd == CDFS4_BOTH,
           "BIND(A, FORE_OR_BOTH) on C: %u dir %u", st, bd);
    st = a_bind(env, c, &sb, CDFC4_FORE_OR_BOTH, &bd);
    expect("p2", st == NFS4_OK && bd == CDFS4_BOTH,
           "BIND(B, FORE_OR_BOTH) on C: %u dir %u", st, bd);

    st = a_sequence(env, c, &sa, &flags);
    expect("p2", st == NFS4_OK && !(flags & A_DOWN_BITS),
           "fore COMPOUND on A: %u flags 0x%x", st, flags);
    st = a_sequence(env, c, &sb, &flags);
    expect("p2", st == NFS4_OK && !(flags & A_DOWN_BITS),
           "fore COMPOUND on B: %u flags 0x%x", st, flags);

    dt = a_deleg(&x, c, &sb, cid, "p2-oo", "p2a", &sid);
    expect("p2", dt == OPEN_DELEGATE_WRITE, "a delegation: %s", a_dt_name(dt));
    (void) a_conflict(&x, "p2a", &sid, &c, 1);
    expect("p2", a_recalled_on(c, &sid), "the recall reaches C");

    /* The session that was bound first goes; the other keeps both channels. */
    st = a_destroy_session(env, c, &sa);
    expect("p2", st == NFS4_OK, "DESTROY_SESSION(A) from C: %u", st);
    st = a_sequence(env, c, &sb, &flags);
    expect("p2", st == NFS4_OK && !(flags & A_DOWN_BITS),
           "fore COMPOUND on B after A is gone: %u flags 0x%x", st, flags);
    dt = a_deleg(&x, c, &sb, cid, "p2-oo", "p2b", &sid);
    expect("p2", dt == OPEN_DELEGATE_WRITE,
           "a delegation after A is gone: %s", a_dt_name(dt));
    if (dt == OPEN_DELEGATE_WRITE) {
        (void) a_conflict(&x, "p2b", &sid, &c, 1);
        expect("p2", a_recalled_on(c, &sid),
               "the recall reaches C after A is gone");
    }
    a_close(env, c);
    a_close(env, x.oc);
} /* check_p2 */

/* ---- p2b ------------------------------------------------------------------ */

static void
check_p2b(struct mbt_env *env)
{
    struct actx     x;
    struct aconn   *c1, *c2, *c3;
    struct asess    sa;
    struct stateid4 sid1, sid2;
    uint64_t        cid;
    uint32_t        csa_seq, st, flags, dt1, dt2;

    actx_init(&x, env);
    c1  = a_connect(env);
    c2  = a_connect(env);
    cid = a_exchange_id(env, c1, "assoc-p2b", SP4_NONE, &csa_seq);
    a_create_session(env, c1, cid, &csa_seq,
                     CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
    a_reclaim_complete(env, c1, &sa);
    st = a_bind(env, c2, &sa, CDFC4_BACK_OR_BOTH, NULL);
    expect("p2b", st == NFS4_OK, "BIND(A, BACK_OR_BOTH) on the second "
           "connection: %u", st);

    dt1 = a_deleg(&x, c1, &sa, cid, "p2b-oo", "p2b1", &sid1);
    dt2 = a_deleg(&x, c1, &sa, cid, "p2b-oo", "p2b2", &sid2);
    expect("p2b", dt1 == OPEN_DELEGATE_WRITE && dt2 == OPEN_DELEGATE_WRITE,
           "two delegations: %s, %s", a_dt_name(dt1), a_dt_name(dt2));

    {
        struct aconn *both[2] = { c1, c2 };

        (void) a_conflict(&x, "p2b1", &sid1, both, 2);
    }
    expect("p2b", a_recalled_on(c2, &sid1) && !a_recalled_on(c1, &sid1),
           "the recall uses the newer backchannel connection: second %d, "
           "first %d", a_recalled_on(c2, &sid1), a_recalled_on(c1, &sid1));

    a_close(env, c2);
    a_pump(env, 300, -1);
    st = a_sequence(env, c1, &sa, &flags);
    expect("p2b", st == NFS4_OK && !(flags & A_DOWN_BITS),
           "A still has a backchannel after the newer closes: %u flags 0x%x",
           st, flags);
    {
        struct aconn *only[1] = { c1 };

        (void) a_conflict(&x, "p2b2", &sid2, only, 1);
    }
    expect("p2b", a_recalled_on(c1, &sid2),
           "the recall falls back to the older connection");

    /* The last back channel goes too: A is told, on a fore connection, that
     * its own back channel is down, and no longer once it binds another. */
    c3 = a_connect(env);
    st = a_bind(env, c3, &sa, CDFC4_FORE, NULL);
    expect("p2b", st == NFS4_OK, "BIND(A, FORE) on a third connection: %u", st);
    a_close(env, c1);
    flags = a_wait_path_down(env, c3, &sa);
    expect("p2b", (flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION) != 0,
           "A reports CB_PATH_DOWN_SESSION once both back channels are gone: "
           "flags 0x%x", flags);
    /* c3 is fore only for A: FORE_OR_BOTH adds the back channel (BACK_OR_BOTH
     * would demand a change and be refused). */
    st = a_bind(env, c3, &sa, CDFC4_FORE_OR_BOTH, NULL);
    expect("p2b", st == NFS4_OK, "BIND(A, FORE_OR_BOTH) on the third: %u", st);
    st = a_sequence(env, c3, &sa, &flags);
    expect("p2b", st == NFS4_OK && !(flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION),
           "CB_PATH_DOWN_SESSION clears once A has a back channel again: %u "
           "flags 0x%x", st, flags);
    a_close(env, c3);
    a_close(env, x.oc);
} /* check_p2b */

/* ---- p3 ------------------------------------------------------------------- */

static void
check_p3(struct mbt_env *env)
{
    struct aconn *c = a_connect(env);
    struct aconn *d = a_connect(env);
    struct aconn *e = a_connect(env);
    struct aconn *f = a_connect(env);
    struct asess  sa, sa2, sb, sf;
    uint64_t      cid, fcid;
    uint32_t      csa_seq, fseq, st, flags;

    cid = a_exchange_id(env, c, "assoc-p3", SP4_NONE, &csa_seq);
    a_create_session(env, c, cid, &csa_seq, 0, &sa);
    a_create_session(env, d, cid, &csa_seq, 0, &sb);

    st = a_destroy_session(env, e, &sa);
    expect("p3", st == NFS4ERR_CONN_NOT_BOUND_TO_SESSION,
           "DESTROY_SESSION(A) from a connection with no association: %u "
           "(want %u)", st, NFS4ERR_CONN_NOT_BOUND_TO_SESSION);
    /* A connection associated only with another client's session is no
     * better than an unassociated one. */
    fcid = a_exchange_id(env, f, "assoc-p3-other", SP4_NONE, &fseq);
    a_create_session(env, f, fcid, &fseq, 0, &sf);
    st = a_destroy_session(env, f, &sa);
    expect("p3", st == NFS4ERR_CONN_NOT_BOUND_TO_SESSION,
           "DESTROY_SESSION(A) from a connection associated only with another "
           "client's session: %u (want %u)", st,
           NFS4ERR_CONN_NOT_BOUND_TO_SESSION);
    st = a_destroy_session(env, d, &sa);
    expect("p3", st == NFS4ERR_CONN_NOT_BOUND_TO_SESSION,
           "DESTROY_SESSION(A) from a connection associated with B only: %u "
           "(want %u)", st, NFS4ERR_CONN_NOT_BOUND_TO_SESSION);
    st = a_sequence(env, c, &sa, &flags);
    expect("p3", st == NFS4_OK, "the refused DESTROY_SESSION left A alive: %u",
           st);
    /* No session of this client ever asked for a back channel: nothing to
     * report down, for the client or the session. */
    expect("p3", !(flags & A_DOWN_BITS), "SEQUENCE(A) with no back channel "
           "ever requested reports no callback path down: flags 0x%x", flags);

    /* A session of its own for the success path, so what an earlier answer
     * got wrong does not carry over. */
    a_create_session(env, c, cid, &csa_seq, 0, &sa2);
    st = a_bind(env, e, &sa2, CDFC4_FORE, NULL);
    expect("p3", st == NFS4_OK, "BIND(A2, FORE) on the fresh connection: %u",
           st);
    st = a_destroy_session(env, e, &sa2);
    expect("p3", st == NFS4_OK,
           "DESTROY_SESSION(A2) from the connection just bound: %u", st);
    st = a_destroy_session(env, c, &sa2);
    expect("p3", st == NFS4ERR_BADSESSION,
           "DESTROY_SESSION(A2) again: %u (want %u)", st, NFS4ERR_BADSESSION);
    st = a_sequence(env, d, &sb, NULL);
    expect("p3", st == NFS4_OK, "B is unaffected: %u", st);
    st = a_sequence(env, f, &sf, NULL);
    expect("p3", st == NFS4_OK, "the other client's session is unaffected: %u",
           st);
    a_close(env, c);
    a_close(env, d);
    a_close(env, e);
    a_close(env, f);
} /* check_p3 */

/* ---- p4 ------------------------------------------------------------------- */

/* BIND_CONN_TO_SESSION's directions asked, and the replies wanted. */
static const channel_dir_from_client4 p4_ask[] = {
    CDFC4_FORE, CDFC4_BACK, CDFC4_FORE_OR_BOTH, CDFC4_BACK_OR_BOTH
};
static const uint32_t                 p4_want[] = {
    CDFS4_FORE, CDFS4_BACK, CDFS4_BOTH, CDFS4_BOTH
};
static const char *const              p4_name[] = {
    "FORE", "BACK", "FORE_OR_BOTH", "BACK_OR_BOTH"
};

static const char *
p4_dir_name(channel_dir_from_client4 d)
{
    switch (d) {
        case CDFC4_FORE:
            return "FORE";
        case CDFC4_BACK:
            return "BACK";
        case CDFC4_FORE_OR_BOTH:
            return "FORE_OR_BOTH";
        case CDFC4_BACK_OR_BOTH:
            return "BACK_OR_BOTH";
        default:
            return "?";
    } /* switch */
} /* p4_dir_name */

/* A bind on n[conn], already associated with the session: the status wanted,
 * and the reply direction wanted when that is NFS4_OK. */
static void
p4_rebind(
    struct mbt_env          *env,
    struct aconn           **n,
    const struct asess      *sa,
    int                      conn,
    channel_dir_from_client4 ask,
    uint32_t                 want_st,
    uint32_t                 want_dir)
{
    uint32_t st, bd = 0;

    st = a_bind(env, n[conn], sa, ask, &bd);
    expect("p4", st == want_st && (st != NFS4_OK || bd == want_dir),
           "BIND_CONN_TO_SESSION(%s) again on the %s connection: status %u, "
           "reply direction %u (want %u, %u)", p4_dir_name(ask),
           p4_name[conn], st, bd, want_st, want_dir);
} /* p4_rebind */

static void
p4_expect_counts(
    struct mbt_env     *env,
    const struct asess *sa,
    int                 wfore,
    int                 wback,
    int                 wboth,
    const char         *when)
{
    int      rc, fore = 0, back = 0, both = 0;
    uint32_t conns[A_MAX_ASSOC], nconn = 0;

    rc = assoc_dump_counts(env, sa, &fore, &back, &both, conns, &nconn);
    expect("p4", rc == 0, "the dump has the session (%s)", when);
    expect("p4", fore == wfore && back == wback && both == wboth,
           "%s: the dump records FORE %d, BACK %d, BOTH %d (want %d, %d, %d)",
           when, fore, back, both, wfore, wback, wboth);
    expect("p4", nconn == 5 && conns[0] == 1 && conns[4] == 1,
           "%s: the dump has %u associations, each connection serving one "
           "session (%u..%u)", when, nconn, conns[0],
           conns[nconn ? nconn - 1 : 0]);
} /* p4_expect_counts */

static void
check_p4(struct mbt_env *env)
{
    struct aconn *c = a_connect(env);
    struct aconn *n[4];
    struct asess  sa;
    uint64_t      cid;
    uint32_t      csa_seq, st, bd;
    size_t        i;

    cid = a_exchange_id(env, c, "assoc-p4", SP4_NONE, &csa_seq);
    a_create_session(env, c, cid, &csa_seq, 0, &sa);

    /* Fresh connections: the direction asked, the _OR_BOTH pair as both. */
    for (i = 0; i < 4; i++) {
        n[i] = a_connect(env);
        st   = a_bind(env, n[i], &sa, p4_ask[i], &bd);
        expect("p4", st == NFS4_OK && bd == p4_want[i],
               "BIND_CONN_TO_SESSION(%s): status %u, reply direction %u "
               "(want %u)", p4_name[i], st, bd, p4_want[i]);
    }
    /* The creating connection and the FORE bind, the BACK bind, and the
     * FORE_OR_BOTH and BACK_OR_BOTH binds as BOTH. */
    p4_expect_counts(env, &sa, 2, 1, 2, "after the fresh binds");

    /* The same connections again (RFC 8881 Section 18.34.3): FORE, BACK,
     * BOTH and BOTH.  None of these changes the channels: each is a
     * no-change request answered with what is in effect, or a change that is
     * refused. */
    p4_rebind(env, n, &sa, 0, CDFC4_FORE, NFS4_OK, CDFS4_FORE);
    p4_rebind(env, n, &sa, 0, CDFC4_BACK, NFS4ERR_INVAL, 0);
    p4_rebind(env, n, &sa, 0, CDFC4_BACK_OR_BOTH, NFS4ERR_INVAL, 0);
    p4_rebind(env, n, &sa, 1, CDFC4_BACK, NFS4_OK, CDFS4_BACK);
    p4_rebind(env, n, &sa, 1, CDFC4_FORE, NFS4ERR_INVAL, 0);
    p4_rebind(env, n, &sa, 1, CDFC4_FORE_OR_BOTH, NFS4ERR_INVAL, 0);
    p4_rebind(env, n, &sa, 1, CDFC4_BACK_OR_BOTH, NFS4_OK, CDFS4_BACK);
    p4_rebind(env, n, &sa, 2, CDFC4_FORE, NFS4ERR_INVAL, 0);
    p4_rebind(env, n, &sa, 2, CDFC4_BACK, NFS4ERR_INVAL, 0);
    p4_rebind(env, n, &sa, 2, CDFC4_FORE_OR_BOTH, NFS4_OK, CDFS4_BOTH);
    p4_rebind(env, n, &sa, 2, CDFC4_BACK_OR_BOTH, NFS4_OK, CDFS4_BOTH);
    p4_rebind(env, n, &sa, 3, CDFC4_FORE, NFS4ERR_INVAL, 0);
    p4_rebind(env, n, &sa, 3, CDFC4_BACK, NFS4ERR_INVAL, 0);
    p4_expect_counts(env, &sa, 2, 1, 2, "after binding them again");

    /* FORE_OR_BOTH on a fore-only connection adds the back channel; then it
     * is BOTH and plain FORE is a change. */
    st = a_bind(env, n[0], &sa, CDFC4_FORE_OR_BOTH, &bd);
    expect("p4", st == NFS4_OK && bd == CDFS4_BOTH,
           "BIND_CONN_TO_SESSION(FORE_OR_BOTH) on the FORE connection: status "
           "%u, reply direction %u (want %u)", st, bd, CDFS4_BOTH);
    st = a_bind(env, n[0], &sa, CDFC4_FORE, &bd);
    expect("p4", st == NFS4ERR_INVAL,
           "BIND_CONN_TO_SESSION(FORE) on it now: status %u (want %u)", st,
           NFS4ERR_INVAL);
    p4_expect_counts(env, &sa, 1, 1, 3, "after FORE_OR_BOTH widened FORE");

    /* The creating connection, fore only: BACK and BACK_OR_BOTH are refused,
     * FORE is no change. */
    st = a_bind(env, c, &sa, CDFC4_BACK, &bd);
    expect("p4", st == NFS4ERR_INVAL, "BIND_CONN_TO_SESSION(BACK) on the "
           "creating connection: status %u (want %u)", st, NFS4ERR_INVAL);
    st = a_bind(env, c, &sa, CDFC4_BACK_OR_BOTH, &bd);
    expect("p4", st == NFS4ERR_INVAL, "BIND_CONN_TO_SESSION(BACK_OR_BOTH) on "
           "the creating connection: status %u (want %u)", st, NFS4ERR_INVAL);
    st = a_bind(env, c, &sa, CDFC4_FORE, &bd);
    expect("p4", st == NFS4_OK && bd == CDFS4_FORE, "BIND_CONN_TO_SESSION(FORE) "
           "on the creating connection: status %u, reply direction %u", st, bd);
    p4_expect_counts(env, &sa, 1, 1, 3, "after the creating connection");

    for (i = 0; i < 4; i++) {
        a_close(env, n[i]);
    }
    a_close(env, c);
} /* check_p4 */

/* ---- p5 ------------------------------------------------------------------- */

static void
check_p5(struct mbt_env *env)
{
    struct aconn *c = a_connect(env);
    struct aconn *d = a_connect(env);
    struct aconn *e = a_connect(env);
    struct aconn *g = a_connect(env);
    struct asess  sa, sb;
    uint64_t      cid;
    uint32_t      csa_seq, st, bd = 0;
    int           rc, fore = 0, back = 0, both = 0;
    uint32_t      conns[A_MAX_ASSOC], nconn = 0;

    cid = a_exchange_id(env, c, "assoc-p5", SP4_MACH_CRED, &csa_seq);
    a_create_session(env, c, cid, &csa_seq, 0, &sa);
    a_create_session(env, d, cid, &csa_seq, 0, &sb);

    st = a_sequence(env, c, &sa, NULL);
    expect("p5", st == NFS4_OK, "SEQUENCE(A) on the connection that created "
           "it: %u", st);
    st = a_sequence(env, e, &sa, NULL);
    expect("p5", st == NFS4ERR_CONN_NOT_BOUND_TO_SESSION,
           "SEQUENCE(A) on a connection with no association: %u (want %u)",
           st, NFS4ERR_CONN_NOT_BOUND_TO_SESSION);
    st = a_sequence(env, d, &sa, NULL);
    expect("p5", st == NFS4ERR_CONN_NOT_BOUND_TO_SESSION,
           "SEQUENCE(A) on a connection associated with B only: %u (want %u)",
           st, NFS4ERR_CONN_NOT_BOUND_TO_SESSION);
    st = a_sequence(env, d, &sa, NULL);
    expect("p5", st == NFS4ERR_CONN_NOT_BOUND_TO_SESSION,
           "and the refused SEQUENCE did not associate it: %u", st);
    /* The same holds for DESTROY_SESSION: with SP4_MACH_CRED the connection's
     * own association with the session decides, not its client's. */
    st = a_destroy_session(env, d, &sa);
    expect("p5", st == NFS4ERR_CONN_NOT_BOUND_TO_SESSION,
           "DESTROY_SESSION(A) from a connection associated with B only: %u "
           "(want %u)", st, NFS4ERR_CONN_NOT_BOUND_TO_SESSION);
    st = a_destroy_session(env, e, &sa);
    expect("p5", st == NFS4ERR_CONN_NOT_BOUND_TO_SESSION,
           "DESTROY_SESSION(A) from a connection with no association: %u "
           "(want %u)", st, NFS4ERR_CONN_NOT_BOUND_TO_SESSION);
    st = a_sequence(env, c, &sa, NULL);
    expect("p5", st == NFS4_OK, "the refused DESTROY_SESSION left A alive: %u",
           st);
    st = a_bind(env, d, &sa, CDFC4_FORE, NULL);
    expect("p5", st == NFS4_OK, "BIND(A, FORE) on it: %u", st);
    st = a_sequence(env, d, &sa, NULL);
    expect("p5", st == NFS4_OK, "SEQUENCE(A) after the bind: %u", st);
    st = a_sequence(env, d, &sb, NULL);
    expect("p5", st == NFS4_OK, "and SEQUENCE(B) there still works: %u", st);

    /* A connection bound for the back channel only, with the machine
     * credential, is served a SEQUENCE, but under SP4_MACH_CRED the SEQUENCE
     * does not add the fore channel: only BIND_CONN_TO_SESSION does that.  A
     * has c and d for the fore channel; g stays back only. */
    st = a_bind(env, g, &sa, CDFC4_BACK, &bd);
    expect("p5", st == NFS4_OK && bd == CDFS4_BACK,
           "BIND(A, BACK) on a fresh connection: status %u, reply direction "
           "%u (want %u)", st, bd, CDFS4_BACK);
    st = a_sequence(env, g, &sa, NULL);
    expect("p5", st == NFS4_OK,
           "SEQUENCE(A) on the back-channel-only connection: %u", st);
    rc = assoc_dump_counts(env, &sa, &fore, &back, &both, conns, &nconn);
    expect("p5", rc == 0, "the dump has session A");
    expect("p5", fore == 2 && back == 1 && both == 0,
           "after SEQUENCE(A) on it the back-channel-only connection is still "
           "back only: the dump records FORE %d, BACK %d, BOTH %d (want 2, 1, "
           "0)", fore, back, both);

    a_close(env, c);
    a_close(env, d);
    a_close(env, e);
    a_close(env, g);
} /* check_p5 */

/* ---- p6 ------------------------------------------------------------------- */

/* Pump until the dump reports `want` associations for the session, or give up;
 * 1 if it does.  A closed connection leaves the registry on its own thread. */
static int
a_wait_assocs(
    struct mbt_env     *env,
    const struct asess *sess,
    uint32_t            want,
    uint32_t           *conns,
    uint32_t           *nconn)
{
    int fore, back, both, i;

    for (i = 0; i < 10000; i++) {
        if (assoc_dump_counts(env, sess, &fore, &back, &both, conns,
                              nconn) == 0 && *nconn == want) {
            return 1;
        }
        a_pump(env, 1, -1);
    }
    return 0;
} /* a_wait_assocs */

static void
check_p6(struct mbt_env *env)
{
    struct aconn *c  = a_connect(env);
    struct aconn *c2 = a_connect(env);
    struct aconn *d  = a_connect(env);
    struct asess  sa, sb;
    uint64_t      cid;
    uint32_t      csa_seq, st, nconn = 0;
    uint32_t      conns[A_MAX_ASSOC];
    int           fore = 0, back = 0, both = 0, rc;

    cid = a_exchange_id(env, c, "assoc-p6", SP4_NONE, &csa_seq);
    a_create_session(env, c, cid, &csa_seq,
                     CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
    a_create_session(env, d, cid, &csa_seq, 0, &sb);
    st = a_bind(env, c2, &sa, CDFC4_BACK_OR_BOTH, NULL);
    expect("p6", st == NFS4_OK, "BIND(A, BACK_OR_BOTH) on a second "
           "connection: %u", st);
    st = a_bind(env, d, &sa, CDFC4_FORE, NULL);
    expect("p6", st == NFS4_OK, "BIND(A, FORE) on the connection that "
           "serves B: %u", st);

    rc = assoc_dump_counts(env, &sa, &fore, &back, &both, conns, &nconn);
    expect("p6", rc == 0 &&
           fore == 1 && back == 0 && both == 2 && nconn == 3 &&
           conns[0] == 1 && conns[1] == 1 && conns[2] == 2,
           "A: FORE %d, BACK %d, BOTH %d, %u associations, the connection "
           "serving two sessions shows %u (want 1, 0, 2, 3, then 1, 1, 2)",
           fore, back, both, nconn, conns[nconn ? nconn - 1 : 0]);
    rc = assoc_dump_counts(env, &sb, &fore, &back, &both, conns, &nconn);
    expect("p6", rc == 0 &&
           fore == 1 && nconn == 1 && conns[0] == 2,
           "B: one FORE association whose connection serves %u sessions "
           "(want 2)", conns[0]);

    /* A closed connection no longer counts. */
    a_close(env, c2);
    expect("p6", a_wait_assocs(env, &sa, 2, conns, &nconn),
           "A loses the closed connection's association (%u left)", nconn);

    st = a_destroy_session(env, c, &sa);
    expect("p6", st == NFS4_OK, "DESTROY_SESSION(A): %u", st);
    /* A retired session counts nothing: it reports no association, or is
     * already gone from the dump. */
    rc = assoc_dump_counts(env, &sa, &fore, &back, &both, conns, &nconn);
    expect("p6", rc != 0 ||
           (fore + back + both == 0 && nconn == 0),
           "A's association counts after retirement: %d %d %d, %u "
           "associations", fore, back, both, nconn);
    expect("p6", a_wait_gone(env, &sa), "A is gone");
    /* The connection that served both now serves one. */
    rc = assoc_dump_counts(env, &sb, &fore, &back, &both, conns, &nconn);
    expect("p6", rc == 0 && nconn == 1 && conns[0] == 1,
           "B's connection shows %u sessions after A's retirement (want 1)",
           conns[0]);

    a_close(env, c);
    a_pump(env, 300, -1);
    st = a_sequence(env, d, &sb, NULL);
    expect("p6", st == NFS4_OK, "B keeps working after the closes: %u", st);
    a_close(env, d);
    expect("p6", a_wait_assocs(env, &sb, 0, conns, &nconn),
           "B has no association once its last connection is closed (%u)",
           nconn);
} /* check_p6 */

/* ---- p7 ------------------------------------------------------------------- */

#define A_ROUNDS 40

static void
check_p7(struct mbt_env *env)
{
    struct aconn *d = a_connect(env);
    struct asess  sb;
    uint64_t      cid;
    uint32_t      csa_seq, st;
    int           i, gone = 0, destroyed = 0;

    cid = a_exchange_id(env, d, "assoc-p7", SP4_NONE, &csa_seq);
    a_create_session(env, d, cid, &csa_seq, 0, &sb);

    for (i = 0; i < A_ROUNDS; i++) {
        struct aconn *c  = a_connect(env);
        struct aconn *c2 = a_connect(env);
        struct asess  sa;

        a_create_session(env, c, cid, &csa_seq,
                         CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
        (void) a_bind(env, c2, &sa, CDFC4_BACK_OR_BOTH, NULL);
        st         = a_destroy_session(env, c, &sa);
        destroyed += st == NFS4_OK;
        /* No pause: the close can reach the server before the part of the
         * retirement that runs on each connection's thread. */
        a_close(env, c);
        a_close(env, c2);
        gone += a_wait_gone(env, &sa);
    }
    expect("p7", destroyed == A_ROUNDS && gone == A_ROUNDS,
           "%d rounds: DESTROY_SESSION ok in %d, session gone in %d", A_ROUNDS,
           destroyed, gone);
    st = a_sequence(env, d, &sb, NULL);
    expect("p7", st == NFS4_OK, "the server still answers: %u", st);
    a_close(env, d);
} /* check_p7 */

/* ---- p7b ------------------------------------------------------------------ */

#define A_HELD_ROUNDS 8

/* Progress marks, printed with the other check output, so a run that stops
 * (a watchdog timeout in a slow environment) shows where. */
static void
p7b_mark(const char *what)
{
    fprintf(stderr, "  mark p7b: %s\n", what);
    fflush(stderr);
} /* p7b_mark */

static void
check_p7b(struct mbt_env *env)
{
    struct aconn *d = a_connect(env);
    struct aconn *cs[A_HELD_ROUNDS][2];
    struct asess  sb;
    uint64_t      cid;
    uint32_t      csa_seq, st;
    long long     base, held, after;
    int           i, destroyed = 0;

    cid = a_exchange_id(env, d, "assoc-p7b", SP4_NONE, &csa_seq);
    a_create_session(env, d, cid, &csa_seq, 0, &sb);
    base = a_reclaimable_settled(env);
    expect("p7b", base == 0, "no retired session held before: %lld", base);

    atomic_store(&chimera_nfs4_assoc_test_gate.hold, 1);
    for (i = 0; i < A_HELD_ROUNDS; i++) {
        struct asess sa;

        cs[i][0] = a_connect(env);
        cs[i][1] = a_connect(env);
        a_create_session(env, cs[i][0], cid, &csa_seq,
                         CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
        (void) a_bind(env, cs[i][1], &sa, CDFC4_BACK_OR_BOTH, NULL);
        st         = a_destroy_session(env, cs[i][0], &sa);
        destroyed += st == NFS4_OK;
    }
    expect("p7b", destroyed == A_HELD_ROUNDS, "DESTROY_SESSION ok in %d of %d",
           destroyed, A_HELD_ROUNDS);

    /* The held removals keep every destroyed session referenced: the window
     * the closes below fall into is real. */
    held = a_reclaimable_settled(env);
    expect("p7b", held == A_HELD_ROUNDS, "retired sessions still referenced "
           "while their removals are held: %lld (want %d)", held,
           A_HELD_ROUNDS);

    p7b_mark("closing the connections");
    for (i = 0; i < A_HELD_ROUNDS; i++) {
        a_close(env, cs[i][0]);
        a_close(env, cs[i][1]);
    }
    p7b_mark("connections closed");
    /* The client's callback channel still rides the last session destroyed
     * (a reference of its own, not an association's): move it. */
    st = a_bind(env, d, &sb, CDFC4_FORE_OR_BOTH, NULL);
    expect("p7b", st == NFS4_OK, "BIND(B, FORE_OR_BOTH) moves the callback "
           "channel off the destroyed sessions: %u", st);
    p7b_mark("pumping before the count");
    a_pump(env, 2500, -1);
    p7b_mark("pumped; reading the count");
    after = a_reclaimable(env);
    p7b_mark("count read");
    expect("p7b", after == 0, "every retired session freed once its "
           "connections closed, with the removals still held: %lld", after);

    /* Let the threads drain whatever is left (nothing should be). */
    atomic_store(&chimera_nfs4_assoc_test_gate.hold, 0);
    p7b_mark("hold released");
    st = a_sequence(env, d, &sb, NULL);
    expect("p7b", st == NFS4_OK, "the server still answers: %u", st);
    a_close(env, d);
} /* check_p7b */

/* ---- p8 ------------------------------------------------------------------- */

static struct areply p8_reply[A_ROUNDS];

static void
check_p8(struct mbt_env *env)
{
    struct actx x;
    uint64_t    cid;
    uint32_t    csa_seq, st, dt;
    int         i, granted = 0;

    actx_init(&x, env);
    {
        struct aconn *d = a_connect(env);
        struct asess  sb;

        cid = a_exchange_id(env, d, "assoc-p8", SP4_NONE, &csa_seq);
        a_create_session(env, d, cid, &csa_seq, 0, &sb);
        a_reclaim_complete(env, d, &sb);

        for (i = 0; i < A_ROUNDS; i++) {
            struct aconn     *c = a_connect(env);
            struct asess      sa;
            struct stateid4   sid;
            struct nfs_argop4 ops[2];
            char              name[32];

            snprintf(name, sizeof(name), "p8-%d", i);
            a_create_session(env, c, cid, &csa_seq,
                             CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
            dt = a_deleg(&x, c, &sa, cid, "p8-oo", name, &sid);
            if (dt != OPEN_DELEGATE_WRITE) {
                a_close(env, c);
                continue;
            }
            granted++;
            /* The conflict that recalls it, and the close of the connection
             * that carries the recall, a few milliseconds apart. */
            a_open_ops(ops, &x.root, x.ocid, "assoc-conflict", name);
            a_send(env, x.oc, &x.os, ops, 2, &p8_reply[i]);
            x.os.seq++;
            if (i % 4) {
                a_pump(env, i % 4, -1);
            }
            a_close(env, c);
            a_wait(env, &p8_reply[i]);
            a_pump(env, 20, -1);
        }
        expect("p8", granted > 0, "delegations granted in %d of %d rounds",
               granted, A_ROUNDS);
        st = a_sequence(env, d, &sb, NULL);
        expect("p8", st == NFS4_OK, "the server still answers: %u", st);
        a_close(env, d);
    }
    a_close(env, x.oc);
} /* check_p8 */

/* ---- p8b ------------------------------------------------------------------ */

static struct areply p8b_reply[A_ROUNDS];

static void
check_p8b(struct mbt_env *env)
{
    struct actx x;
    uint32_t    csa_seq, st, dt;
    int         i, granted = 0, on_older = 0, on_newer = 0, answered = 0;

    actx_init(&x, env);

    /* A client of its own each round, so a recall lost with the closed
     * connection (which may store that client's callback path down) does not
     * carry over into the next round. */
    for (i = 0; i < A_ROUNDS; i++) {
        struct aconn     *c1 = a_connect(env);
        struct aconn     *c2 = a_connect(env);
        struct asess      sa;
        struct stateid4   sid;
        struct nfs_argop4 ops[2];
        char              name[32], owner[32];
        uint64_t          cid;
        int               k;

        snprintf(owner, sizeof(owner), "assoc-p8b-%d", i);
        snprintf(name, sizeof(name), "p8b-%d", i);
        cid = a_exchange_id(env, c1, owner, SP4_NONE, &csa_seq);
        a_create_session(env, c1, cid, &csa_seq,
                         CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
        a_reclaim_complete(env, c1, &sa);
        st = a_bind(env, c2, &sa, CDFC4_BACK_OR_BOTH, NULL);
        expect("p8b", st == NFS4_OK, "BIND(A, BACK_OR_BOTH) on the newer: %u",
               st);

        dt = a_deleg(&x, c1, &sa, cid, "p8b-oo", name, &sid);
        if (dt != OPEN_DELEGATE_WRITE) {
            a_close(env, c2);
            a_close(env, c1);
            continue;
        }
        granted++;

        /* The conflict selects the newer connection on the conflicting
         * OPEN's thread; the newer closes on its own thread a few
         * milliseconds apart. */
        a_open_ops(ops, &x.root, x.ocid, "assoc-conflict", name);
        a_send(env, x.oc, &x.os, ops, 2, &p8b_reply[i]);
        x.os.seq++;
        if (i % 4) {
            a_pump(env, i % 4, -1);
        }
        a_close(env, c2);
        a_wait(env, &p8b_reply[i]);
        answered++;
        for (k = 0; k < 100 && !a_recalled_on(c1, &sid) &&
             !a_recalled_on(c2, &sid); k++) {
            a_pump(env, 5, -1);
        }
        on_older += a_recalled_on(c1, &sid);
        on_newer += a_recalled_on(c2, &sid);

        st = a_sequence(env, c1, &sa, NULL);
        expect("p8b", st == NFS4_OK, "A still answers on the older: %u", st);
        a_close(env, c1);
    }
    expect("p8b", granted > 0, "delegations granted in %d of %d rounds",
           granted, A_ROUNDS);
    expect("p8b", answered == granted, "every conflicting OPEN answered: %d "
           "of %d", answered, granted);
    /* Which connection a round's recall lands on is a race (one sent on the
     * newer just before it closed is lost with it, until
     * callbacks are tracked per session); over all rounds some must reach the
     * older one after the newer closed. */
    printf("  info p8b: recalls on the older connection %d, on the newer %d, "
           "of %d\n", on_older, on_newer, granted);
    expect("p8b", on_older > 0, "recalls fall back to the older connection: "
           "%d", on_older);
    a_close(env, x.oc);
} /* check_p8b */

/* ---- p8c ------------------------------------------------------------------ */

#define A_P8C_ROUNDS 16
#define A_P8C_WANT   3

/* p8c_state: 0 idle, 1 armed, 2 holding the recall before it is queued,
 * 3 released after the newer connection's association went, 4 gave up waiting
 * (the hold was on the newer connection's own thread, which then cannot run
 * its disconnect).  p8c_cross: -1 not seen, else whether the first selection
 * after the release named a connection of another thread. */
static atomic_int p8c_state;
static atomic_int p8c_cross;

/* Runs on a server thread with no lock held. */
static void
p8c_route(
    int                    point,
    struct nfs4_session   *session,
    struct evpl_rpc2_conn *conn,
    bool                   cross_thread,
    bool (                *selected )(
        struct nfs4_session   *session,
        struct evpl_rpc2_conn *conn))
{
    int expect_state = 1, unseen = -1, i;

    if (point == NFS4_ASSOC_TEST_ENQUEUED) {
        if (!atomic_compare_exchange_strong(&p8c_state, &expect_state, 2)) {
            return;
        }
        /* Hold until the newer connection's disconnect has taken its
         * association off the session, so the thread this recall is about to
         * be queued to no longer finds it. */
        for (i = 0; i < 3000 && selected(session, conn); i++) {
            usleep(1000);
        }
        atomic_store(&p8c_state, selected(session, conn) ? 4 : 3);
        return;
    }
    if (atomic_load(&p8c_state) == 3) {
        (void) atomic_compare_exchange_strong(&p8c_cross, &unseen,
                                              cross_thread ? 1 : 0);
    }
} /* p8c_route */

static void
check_p8c(struct mbt_env *env)
{
    struct actx   x;
    struct areply r;
    uint32_t      csa_seq, st, dt;
    int           i, k, cross = 0, same = 0, gaveup = 0;

    actx_init(&x, env);
    atomic_store(&chimera_nfs4_assoc_test_gate.route, p8c_route);

    for (i = 0; i < A_P8C_ROUNDS && cross < A_P8C_WANT; i++) {
        struct aconn     *c1 = a_connect(env);
        struct aconn     *c2 = a_connect(env);
        struct asess      sa;
        struct stateid4   sid;
        struct nfs_argop4 ops[2];
        char              name[32], owner[32];
        uint64_t          cid;
        int               state;

        snprintf(owner, sizeof(owner), "assoc-p8c-%d", i);
        snprintf(name, sizeof(name), "p8c-%d", i);
        cid = a_exchange_id(env, c1, owner, SP4_NONE, &csa_seq);
        a_create_session(env, c1, cid, &csa_seq,
                         CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
        a_reclaim_complete(env, c1, &sa);
        st = a_bind(env, c2, &sa, CDFC4_BACK_OR_BOTH, NULL);
        expect("p8c", st == NFS4_OK, "BIND(A, BACK_OR_BOTH) on the newer: %u",
               st);
        dt = a_deleg(&x, c1, &sa, cid, "p8c-oo", name, &sid);
        if (dt != OPEN_DELEGATE_WRITE) {
            a_close(env, c2);
            a_close(env, c1);
            continue;
        }

        atomic_store(&p8c_cross, -1);
        atomic_store(&p8c_state, 1);
        a_open_ops(ops, &x.root, x.ocid, "assoc-conflict", name);
        a_send(env, x.oc, &x.os, ops, 2, &r);
        x.os.seq++;
        for (k = 0; k < 2000 && atomic_load(&p8c_state) == 1; k++) {
            a_pump(env, 1, -1);
        }
        expect("p8c", atomic_load(&p8c_state) == 2,
               "round %d: the recall is held before it is queued: state %d",
               i, atomic_load(&p8c_state));
        a_close(env, c2);
        for (k = 0; k < 5000 && atomic_load(&p8c_state) == 2; k++) {
            a_pump(env, 1, -1);
        }
        a_wait(env, &r);
        for (k = 0; k < 400 && !a_recalled_on(c1, &sid); k++) {
            a_pump(env, 5, -1);
        }
        state = atomic_load(&p8c_state);
        atomic_store(&p8c_state, 0);

        expect("p8c", !a_recalled_on(c2, &sid),
               "round %d: no recall on the closed newer connection", i);
        if (state == 3 && atomic_load(&p8c_cross) == 1) {
            cross++;
            expect("p8c", a_recalled_on(c1, &sid), "round %d: the recall "
                   "selected on another thread reaches the older connection",
                   i);
        } else if (state == 3) {
            same++;
        } else {
            gaveup++;
        }
        a_close(env, c1);
    }
    atomic_store(&chimera_nfs4_assoc_test_gate.route, NULL);

    printf("  info p8c: %d rounds selected across threads, %d on one thread, "
           "%d held on the newer connection's own thread\n", cross, same,
           gaveup);
    expect("p8c", cross > 0, "rounds where the selection named another "
           "thread's connection: %d", cross);
    a_close(env, x.oc);
} /* check_p8c */

/* ---- p8d ------------------------------------------------------------------ */

#define A_P8D_ROUNDS 8
#define A_P8D_WANT   3

/* p8d_state: 0 idle, 1 armed, 2 holding the recall on its connection's thread
 * between the selection and its re-check, 3 released after the session's
 * associations were detached, 4 gave up waiting (the DESTROY_SESSION was
 * queued behind the hold on the same thread). */
static atomic_int p8d_state;

/* Runs on a server thread with no lock held. */
static void
p8d_route(
    int                    point,
    struct nfs4_session   *session,
    struct evpl_rpc2_conn *conn,
    bool                   cross_thread,
    bool (                *selected )(
        struct nfs4_session   *session,
        struct evpl_rpc2_conn *conn))
{
    int expect_state = 1, i;

    /* Only the selection on the thread that owns the connection, the one the
     * recall is sent from once the re-check passes. */
    if (point != NFS4_ASSOC_TEST_SELECTED || cross_thread ||
        !atomic_compare_exchange_strong(&p8d_state, &expect_state, 2)) {
        return;
    }
    for (i = 0; i < 2000 && selected(session, conn); i++) {
        usleep(1000);
    }
    atomic_store(&p8d_state, selected(session, conn) ? 4 : 3);
} /* p8d_route */

static void
check_p8d(struct mbt_env *env)
{
    struct actx   x;
    struct areply r;
    uint32_t      csa_seq, st, dt;
    int           i, k, held = 0, gaveup = 0;

    actx_init(&x, env);
    atomic_store(&chimera_nfs4_assoc_test_gate.route, p8d_route);

    for (i = 0; i < A_P8D_ROUNDS && held < A_P8D_WANT; i++) {
        struct aconn     *c1 = a_connect(env);
        struct aconn     *c2 = a_connect(env);
        struct asess      sa;
        struct stateid4   sid;
        struct nfs_argop4 ops[2];
        char              name[32], owner[32];
        uint64_t          cid;
        int               state;

        snprintf(owner, sizeof(owner), "assoc-p8d-%d", i);
        snprintf(name, sizeof(name), "p8d-%d", i);
        cid = a_exchange_id(env, c1, owner, SP4_NONE, &csa_seq);
        a_create_session(env, c1, cid, &csa_seq,
                         CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
        a_reclaim_complete(env, c1, &sa);
        st = a_bind(env, c2, &sa, CDFC4_BACK_OR_BOTH, NULL);
        expect("p8d", st == NFS4_OK, "BIND(A, BACK_OR_BOTH) on the newer: %u",
               st);
        dt = a_deleg(&x, c1, &sa, cid, "p8d-oo", name, &sid);
        if (dt != OPEN_DELEGATE_WRITE) {
            a_close(env, c2);
            a_close(env, c1);
            continue;
        }

        /* The recall selects the newer connection on that connection's own
         * thread and is held there; the session is destroyed from the older
         * connection meanwhile, which queues the removal of the newer one's
         * association to the held thread.  Released, the recall must see that
         * the association it selected is gone and find no path. */
        atomic_store(&p8d_state, 1);
        a_open_ops(ops, &x.root, x.ocid, "assoc-conflict", name);
        a_send(env, x.oc, &x.os, ops, 2, &r);
        x.os.seq++;
        for (k = 0; k < 2000 && atomic_load(&p8d_state) == 1; k++) {
            a_pump(env, 1, -1);
        }
        expect("p8d", atomic_load(&p8d_state) == 2,
               "round %d: the recall is held after its selection: state %d",
               i, atomic_load(&p8d_state));
        st = a_destroy_session(env, c1, &sa);
        expect("p8d", st == NFS4_OK, "round %d: DESTROY_SESSION(A) on the "
               "older: %u", i, st);
        for (k = 0; k < 5000 && atomic_load(&p8d_state) == 2; k++) {
            a_pump(env, 1, -1);
        }
        a_wait(env, &r);
        a_pump(env, 300, -1);
        state = atomic_load(&p8d_state);
        atomic_store(&p8d_state, 0);

        if (state == 3) {
            held++;
            expect("p8d", !a_recalled_on(c2, &sid) && !a_recalled_on(c1, &sid),
                   "round %d: no recall sent for the destroyed session "
                   "(newer %d, older %d)", i, a_recalled_on(c2, &sid),
                   a_recalled_on(c1, &sid));
        } else {
            gaveup++;
        }
        a_close(env, c2);
        a_close(env, c1);
    }
    atomic_store(&chimera_nfs4_assoc_test_gate.route, NULL);

    printf("  info p8d: %d rounds held across the destroy, %d where the "
           "destroy ran on the held thread\n", held, gaveup);
    expect("p8d", held > 0, "rounds held across the destroy: %d", held);
    a_close(env, x.oc);
} /* check_p8d */

/* ---- p11 ------------------------------------------------------------------ */

#define A_CYCLES 64

static void
check_p11(struct mbt_env *env)
{
    struct aconn *l = a_connect(env);
    struct asess  sb;
    uint64_t      cid;
    uint32_t      csa_seq, st;
    long long     held;
    int           i, ok = 0;

    cid = a_exchange_id(env, l, "assoc-p11", SP4_NONE, &csa_seq);
    a_create_session(env, l, cid, &csa_seq, 0, &sb);

    for (i = 0; i < A_CYCLES; i++) {
        struct asess sa;

        /* Every other one with the back channel on the same connection. */
        a_create_session(env, l, cid, &csa_seq,
                         (i & 1) ? CREATE_SESSION4_FLAG_CONN_BACK_CHAN : 0,
                         &sa);
        st = a_sequence(env, l, &sa, NULL);
        if (st == NFS4_OK && a_destroy_session(env, l, &sa) == NFS4_OK) {
            ok++;
        }
    }
    expect("p11", ok == A_CYCLES, "%d of %d create / use / destroy cycles on "
           "one connection", ok, A_CYCLES);

    /* The client's callback channel still rides the last session destroyed
     * with a back channel (a reference of its own, not an association's):
     * move it to the surviving session. */
    st = a_bind(env, l, &sb, CDFC4_FORE_OR_BOTH, NULL);
    expect("p11", st == NFS4_OK, "BIND(B, FORE_OR_BOTH): %u", st);

    /* The connection is still open: if it still held the destroyed sessions
     * (their associations left on its list), they would stay referenced. */
    held = a_reclaimable_settled(env);
    expect("p11", held == 0, "destroyed sessions the open connection still "
           "holds: %lld (want 0)", held);
    st = a_sequence(env, l, &sb, NULL);
    expect("p11", st == NFS4_OK, "the connection keeps working: %u", st);
    a_close(env, l);
} /* check_p11 */

/* ---- p12 ------------------------------------------------------------------ */

/* Pump until ac has seen the recall of sid, for up to about two seconds, in
 * 100 ms steps (which a_pump counts in 50 ms ticks). */
static int
a_wait_recalled(
    struct mbt_env        *env,
    const struct aconn    *ac,
    const struct stateid4 *sid)
{
    int i;

    for (i = 0; i < 20 && !a_recalled_on(ac, sid); i++) {
        a_pump(env, 100, -1);
    }
    return a_recalled_on(ac, sid);
} /* a_wait_recalled */

static void
p12_expect_counts(
    struct mbt_env     *env,
    const struct asess *sa,
    int                 wfore,
    int                 wback,
    int                 wboth,
    const char         *when)
{
    int      rc, fore = 0, back = 0, both = 0;
    uint32_t conns[A_MAX_ASSOC], nconn = 0;

    rc = assoc_dump_counts(env, sa, &fore, &back, &both, conns, &nconn);
    expect("p12", rc == 0 && fore == wfore && back == wback && both == wboth,
           "%s: the dump records FORE %d, BACK %d, BOTH %d (want %d, %d, %d)",
           when, fore, back, both, wfore, wback, wboth);
} /* p12_expect_counts */

static void
check_p12(struct mbt_env *env)
{
    struct actx     x;
    struct aconn   *c1, *c2, *c3;
    struct aconn   *both[2], *three[3];
    struct asess    sa;
    struct stateid4 sid1, sid2, sid3, sid4, sid5;
    uint64_t        cid;
    uint32_t        csa_seq, st, flags, bd, dt;

    actx_init(&x, env);
    c1      = a_connect(env);
    c2      = a_connect(env);
    both[0] = c1;
    both[1] = c2;
    cid     = a_exchange_id(env, c1, "assoc-p12", SP4_NONE, &csa_seq);
    a_create_session(env, c1, cid, &csa_seq,
                     CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &sa);
    a_reclaim_complete(env, c1, &sa);
    st = a_bind(env, c2, &sa, CDFC4_BACK_OR_BOTH, NULL);
    expect("p12", st == NFS4_OK, "BIND(A, BACK_OR_BOTH) on the newer "
           "connection: %u", st);

    /* The newer back channel is the one used. */
    dt = a_deleg(&x, c1, &sa, cid, "p12-oo", "p12-1", &sid1);
    expect("p12", dt == OPEN_DELEGATE_WRITE, "a delegation: %s", a_dt_name(dt));
    (void) a_conflict(&x, "p12-1", &sid1, both, 2);
    expect("p12", a_recalled_on(c2, &sid1) && !a_recalled_on(c1, &sid1),
           "the recall uses the newer connection: newer %d, older %d",
           a_recalled_on(c2, &sid1), a_recalled_on(c1, &sid1));

    /* The newer one stops answering, open, with a recall outstanding on it. */
    dt = a_deleg(&x, c1, &sa, cid, "p12-oo", "p12-2", &sid2);
    expect("p12", dt == OPEN_DELEGATE_WRITE, "a second delegation: %s",
           a_dt_name(dt));
    c2->hold = 1;
    (void) a_conflict(&x, "p12-2", &sid2, &c2, 1);
    expect("p12", a_recalled_on(c2, &sid2) && c2->held_enc != NULL,
           "the recall is outstanding on the newer connection: %d, held %d",
           a_recalled_on(c2, &sid2), c2->held_enc != NULL);

    /* Plain BACK on the older one, already BOTH, demands a change to its
     * channels: refused, and it neither moves the callbacks nor sends the
     * outstanding recall again (RFC 8881 Section 18.34.3). */
    st = a_bind(env, c1, &sa, CDFC4_BACK, &bd);
    expect("p12", st == NFS4ERR_INVAL,
           "BIND(A, BACK) on the older connection, BOTH: %u (want %u)", st,
           NFS4ERR_INVAL);
    a_pump(env, 300, -1);
    expect("p12", !a_recalled_on(c1, &sid2),
           "the refused bind sent no recall over the older connection");
    p12_expect_counts(env, &sa, 0, 0, 2, "after the refused BACK");

    /* The client moves its callbacks to the older one with BACK_OR_BOTH, which
     * asks for no change there. */
    st = a_bind(env, c1, &sa, CDFC4_BACK_OR_BOTH, &bd);
    expect("p12", st == NFS4_OK && bd == CDFS4_BOTH,
           "BIND(A, BACK_OR_BOTH) on the older connection: %u dir %u", st, bd);
    expect("p12", a_wait_recalled(env, c1, &sid2),
           "the outstanding recall is sent again over the older connection");

    /* A third connection, fore only for A: BACK and BACK_OR_BOTH there demand
     * the back channel and are refused. */
    c3 = a_connect(env);
    st = a_bind(env, c3, &sa, CDFC4_FORE, &bd);
    expect("p12", st == NFS4_OK && bd == CDFS4_FORE,
           "BIND(A, FORE) on a third connection: %u dir %u", st, bd);
    st = a_bind(env, c3, &sa, CDFC4_BACK, &bd);
    expect("p12", st == NFS4ERR_INVAL,
           "BIND(A, BACK) on the fore-only third connection: %u (want %u)",
           st, NFS4ERR_INVAL);
    st = a_bind(env, c3, &sa, CDFC4_BACK_OR_BOTH, &bd);
    expect("p12", st == NFS4ERR_INVAL,
           "BIND(A, BACK_OR_BOTH) on the fore-only third connection: %u "
           "(want %u)", st, NFS4ERR_INVAL);
    p12_expect_counts(env, &sa, 1, 0, 2, "after the refused binds on the "
                      "third connection");

    /* Neither FORE nor BACK on the newer one, BOTH, is a request it can take:
     * refused, and the callbacks stay on the older one.  Nor does a SEQUENCE
     * there move them. */
    st = a_bind(env, c2, &sa, CDFC4_FORE, &bd);
    expect("p12", st == NFS4ERR_INVAL,
           "BIND(A, FORE) on the newer connection, BOTH: %u (want %u)", st,
           NFS4ERR_INVAL);
    st = a_bind(env, c2, &sa, CDFC4_BACK, &bd);
    expect("p12", st == NFS4ERR_INVAL,
           "BIND(A, BACK) on the newer connection, BOTH: %u (want %u)", st,
           NFS4ERR_INVAL);
    p12_expect_counts(env, &sa, 1, 0, 2, "after the refused binds on the "
                      "newer connection");
    st = a_sequence(env, c2, &sa, &flags);
    expect("p12", st == NFS4_OK && !(flags & A_DOWN_BITS),
           "SEQUENCE(A) on the newer connection: %u flags 0x%x", st, flags);
    dt = a_deleg(&x, c1, &sa, cid, "p12-oo", "p12-3", &sid3);
    expect("p12", dt == OPEN_DELEGATE_WRITE, "a third delegation: %s",
           a_dt_name(dt));
    three[0] = c1;
    three[1] = c2;
    three[2] = c3;
    (void) a_conflict(&x, "p12-3", &sid3, three, 3);
    expect("p12", a_recalled_on(c1, &sid3) && !a_recalled_on(c2, &sid3) &&
           !a_recalled_on(c3, &sid3),
           "the next recall uses the older connection: older %d, newer %d, "
           "third %d", a_recalled_on(c1, &sid3), a_recalled_on(c2, &sid3),
           a_recalled_on(c3, &sid3));

    /* The newer one answers its outstanding recall, late and with an error:
     * the path stays up. */
    a_release_held(c2);
    a_pump(env, 300, -1);
    st = a_sequence(env, c1, &sa, &flags);
    expect("p12", st == NFS4_OK && !(flags & A_DOWN_BITS),
           "the late error on the old channel leaves the path up: %u flags "
           "0x%x", st, flags);

    /* FORE_OR_BOTH (both directions) on the newer one moves them back there,
     * BACK_OR_BOTH on the older one to the older again. */
    st = a_bind(env, c2, &sa, CDFC4_FORE_OR_BOTH, &bd);
    expect("p12", st == NFS4_OK && bd == CDFS4_BOTH,
           "BIND(A, FORE_OR_BOTH) on the newer connection: %u dir %u", st, bd);
    dt = a_deleg(&x, c1, &sa, cid, "p12-oo", "p12-4", &sid4);
    expect("p12", dt == OPEN_DELEGATE_WRITE, "a fourth delegation: %s",
           a_dt_name(dt));
    (void) a_conflict(&x, "p12-4", &sid4, both, 2);
    expect("p12", a_recalled_on(c2, &sid4) && !a_recalled_on(c1, &sid4),
           "the recall uses the newer connection again: newer %d, older %d",
           a_recalled_on(c2, &sid4), a_recalled_on(c1, &sid4));

    st = a_bind(env, c1, &sa, CDFC4_BACK_OR_BOTH, &bd);
    expect("p12", st == NFS4_OK && bd == CDFS4_BOTH,
           "BIND(A, BACK_OR_BOTH) on the older connection: %u dir %u", st, bd);
    dt = a_deleg(&x, c1, &sa, cid, "p12-oo", "p12-5", &sid5);
    expect("p12", dt == OPEN_DELEGATE_WRITE, "a fifth delegation: %s",
           a_dt_name(dt));
    (void) a_conflict(&x, "p12-5", &sid5, both, 2);
    expect("p12", a_recalled_on(c1, &sid5) && !a_recalled_on(c2, &sid5),
           "the recall uses the older connection again: older %d, newer %d",
           a_recalled_on(c1, &sid5), a_recalled_on(c2, &sid5));

    st = a_sequence(env, c1, &sa, &flags);
    expect("p12", st == NFS4_OK && !(flags & A_DOWN_BITS),
           "the session still answers with its path up: %u flags 0x%x", st,
           flags);
    a_close(env, c3);
    a_close(env, c2);
    a_close(env, c1);
    a_close(env, x.oc);
} /* check_p12 */

/* ---- p9 ------------------------------------------------------------------- */

static struct areply p9_reply[A_ROUNDS];
static struct areply p9_parked;

static void
check_p9(struct mbt_env *env)
{
    struct aconn     *d = a_connect(env);
    struct aconn     *f = a_connect(env);
    struct asess      sb, sc;
    struct nfs_argop4 op;
    uint64_t          cid;
    uint32_t          csa_seq, st;
    int               i;

    cid = a_exchange_id(env, d, "assoc-p9", SP4_NONE, &csa_seq);
    a_create_session(env, d, cid, &csa_seq, 0, &sb);
    a_create_session(env, d, cid, &csa_seq, 0, &sc);

    /* A SEQUENCE in flight when its connection closes, repeated with the close
     * following the send by 0..3 ms. */
    memset(&op, 0, sizeof(op));
    op.argop = OP_PUTROOTFH;
    for (i = 0; i < A_ROUNDS; i++) {
        struct aconn *x  = a_connect(env);
        struct asess  sx = sb;

        a_send(env, x, &sx, &op, 1, &p9_reply[i]);
        if (i % 4) {
            a_pump(env, i % 4, -1);
        }
        a_close(env, x);
        a_pump(env, 5, -1);
    }
    a_pump(env, 300, -1);

    /* A COMPOUND parked after its SEQUENCE while its connection closes. */
    atomic_store(&chimera_nfs4_compound_test_gate.armed, 1);
    a_send(env, f, &sc, &op, 1, &p9_parked);
    if (!a_pump(env, 10000, 1)) {
        atomic_store(&chimera_nfs4_compound_test_gate.armed, 0);
        fprintf(stderr, "the gate did not take the COMPOUND\n");
        exit(2);
    }
    a_close(env, f);
    a_pump(env, 300, -1);
    atomic_fetch_add(&chimera_nfs4_compound_test_gate.released, 1);
    if (!a_pump(env, 10000, 0)) {
        fprintf(stderr, "the parked COMPOUND was not released\n");
        exit(2);
    }
    a_pump(env, 300, -1);

    /* No connection may still hold either session: destroying them frees them. */
    st = a_destroy_session(env, d, &sb);
    expect("p9", st == NFS4_OK, "DESTROY_SESSION(B) after the closes: %u", st);
    expect("p9", a_wait_gone(env, &sb),
           "B is gone: no connection holds it");
    st = a_destroy_session(env, d, &sc);
    expect("p9", st == NFS4_OK, "DESTROY_SESSION(C) after the closes: %u", st);
    expect("p9", a_wait_gone(env, &sc),
           "C is gone: no connection holds it");
    a_close(env, d);
} /* check_p9 */

/* ---- p10 ------------------------------------------------------------------ */

static struct areply p10_parked;

static void
check_p10(struct mbt_env *env)
{
    static struct channel_attrs4      chan = {
        .ca_maxrequestsize         = 1048576,
        .ca_maxresponsesize        = 1048576,
        .ca_maxresponsesize_cached = 65536,
        .ca_maxoperations          = 16,
        .ca_maxrequests            = 8,
    };
    static struct callback_sec_parms4 sec = { .cb_secflavor = AUTH_NONE };
    struct aconn                     *d   = a_connect(env);
    struct aconn                     *f   = a_connect(env);
    struct asess                      sc, sn;
    struct nfs_argop4                 op;
    uint64_t                          cid;
    uint32_t                          csa_seq, st;

    cid = a_exchange_id(env, d, "assoc-p10", SP4_NONE, &csa_seq);
    a_create_session(env, d, cid, &csa_seq, 0, &sc);

    /* SEQUENCE(C) then CREATE_SESSION with CONN_BACK_CHAN, on f, parked after
     * the SEQUENCE. */
    memset(&op, 0, sizeof(op));
    op.argop                                = OP_CREATE_SESSION;
    op.opcreate_session.csa_clientid        = cid;
    op.opcreate_session.csa_flags           = CREATE_SESSION4_FLAG_CONN_BACK_CHAN;
    op.opcreate_session.csa_cb_program      = A_PROG;
    op.opcreate_session.csa_sequence        = csa_seq++;
    op.opcreate_session.csa_fore_chan_attrs = chan;
    op.opcreate_session.csa_back_chan_attrs = chan;
    op.opcreate_session.num_csa_sec_parms   = 1;
    op.opcreate_session.csa_sec_parms       = &sec;
    atomic_store(&chimera_nfs4_compound_test_gate.armed, 1);
    a_send(env, f, &sc, &op, 1, &p10_parked);
    if (!a_pump(env, 10000, 1)) {
        atomic_store(&chimera_nfs4_compound_test_gate.armed, 0);
        fprintf(stderr, "the gate did not take the COMPOUND\n");
        exit(2);
    }
    a_close(env, f);
    a_pump(env, 300, -1);
    atomic_fetch_add(&chimera_nfs4_compound_test_gate.released, 1);
    if (!a_pump(env, 10000, 0)) {
        fprintf(stderr, "the parked COMPOUND was not released\n");
        exit(2);
    }
    a_pump(env, 300, -1);

    /* The new session exists (its reply was cached and lost with the
     * connection).  Find it through the retransmit on another connection, then
     * destroy it: no dead connection may still hold it. */
    csa_seq--;
    a_create_session(env, d, cid, &csa_seq, 0, &sn);
    st = a_bind(env, d, &sn, CDFC4_FORE, NULL);
    expect("p10", st == NFS4_OK, "BIND(N, FORE) on d: %u", st);
    st = a_destroy_session(env, d, &sn);
    expect("p10", st == NFS4_OK, "DESTROY_SESSION(N): %u", st);
    expect("p10", a_wait_gone(env, &sn), "N is gone: no connection holds it");
    st = a_destroy_session(env, d, &sc);
    expect("p10", st == NFS4_OK, "DESTROY_SESSION(C): %u", st);
    expect("p10", a_wait_gone(env, &sc), "C is gone");
    a_close(env, d);
} /* check_p10 */

int
main(
    int    argc,
    char **argv)
{
    struct mbt_env_opts opts = {
        .nfs4_delegations = 1,
        .disable_caches   = 1,
    };
    struct mbt_env     *env   = malloc(sizeof(*env));
    const char         *check = NULL;
    int                 i;

    for (i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--check") == 0 && i + 1 < argc) {
            check = argv[++i];
        }
    }
    opts.sec = mbt_sec_scan_argv(argc, argv);
    if (opts.sec != MBT_SEC_SYS) {
        printf("AUTH_SYS only; skipping\n");
        free(env);
        return 77;
    }
    if (!check) {
        fprintf(stderr,
                "usage: %s --check p1|p1chain|p1alt|p1multi|p2|p2b|p3|p4|p5|p6|p7|p7b|"
                "p8|p8b|p8c|p8d|p9|p10|p11|p12\n",
                argv[0]);
        free(env);
        return 2;
    }

    setvbuf(stdout, NULL, _IONBF, 0);
    mbt_watchdog_arm(90);
    mbt_env_start_opts(env, &opts);
    a_genv                               = env;
    env->nfs_v4_cb.recv_call_CB_COMPOUND = a_cb_compound;

    printf("%s\n", check);
    if (strcmp(check, "p1") == 0) {
        check_p1(env, MOVE_SEQUENCE);
    } else if (strcmp(check, "p1chain") == 0) {
        check_p1(env, MOVE_BIND_CHAIN);
    } else if (strcmp(check, "p1alt") == 0) {
        check_p1(env, MOVE_ALT);
    } else if (strcmp(check, "p1multi") == 0) {
        check_p1(env, MOVE_MULTI);
    } else if (strcmp(check, "p2") == 0) {
        check_p2(env);
    } else if (strcmp(check, "p2b") == 0) {
        check_p2b(env);
    } else if (strcmp(check, "p3") == 0) {
        check_p3(env);
    } else if (strcmp(check, "p4") == 0) {
        check_p4(env);
    } else if (strcmp(check, "p5") == 0) {
        check_p5(env);
    } else if (strcmp(check, "p6") == 0) {
        check_p6(env);
    } else if (strcmp(check, "p7") == 0) {
        check_p7(env);
    } else if (strcmp(check, "p7b") == 0) {
        check_p7b(env);
    } else if (strcmp(check, "p8") == 0) {
        check_p8(env);
    } else if (strcmp(check, "p8b") == 0) {
        check_p8b(env);
    } else if (strcmp(check, "p8c") == 0) {
        check_p8c(env);
    } else if (strcmp(check, "p8d") == 0) {
        check_p8d(env);
    } else if (strcmp(check, "p11") == 0) {
        check_p11(env);
    } else if (strcmp(check, "p12") == 0) {
        check_p12(env);
    } else if (strcmp(check, "p9") == 0) {
        check_p9(env);
    } else if (strcmp(check, "p10") == 0) {
        check_p10(env);
    } else {
        fprintf(stderr, "unknown check %s\n", check);
        mbt_env_stop(env);
        free(env);
        return 2;
    }

    mbt_env_stop(env);
    free(env);

    if (failures) {
        printf("\n%d check(s) failed\n", failures);
        return 1;
    }
    printf("\nall checks passed\n");
    return 0;
} /* main */
