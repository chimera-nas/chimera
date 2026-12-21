// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * What happens to an NFSv4.1 session under a COMPOUND that is running on it,
 * against the in-process server.  The server's test gate
 * (nfs4_compound_test_gate.h) parks a COMPOUND after its SEQUENCE; the check
 * then changes the connection or the session underneath it and releases it.
 * A COMPOUND that uses the session after it was freed is reported by ASan, so
 * run it from a sanitizer build.
 *
 *   close     the parked COMPOUND's connection is closed and the session is
 *             then destroyed from another connection; the COMPOUND completes.
 *   rebind    the session is destroyed from another connection and a second
 *             COMPOUND on the same connection binds a different session; the
 *             first COMPOUND completes.
 *   destroy   the session is destroyed from another connection and the parked
 *             COMPOUND's connection is then closed; the COMPOUND completes.
 *   replay    SEQUENCE(S1) + CREATE_SESSION in one COMPOUND, retransmitted:
 *             the retransmit is answered from S1's slot.
 *
 *   badsession  SEQUENCE on a destroyed session is NFS4ERR_BADSESSION.
 *   bind        BIND_CONN_TO_SESSION on a destroyed session is
 *               NFS4ERR_BADSESSION.
 *   race        a SEQUENCE sent while another connection destroys the session
 *               either runs (SEQUENCE ok) or is refused with
 *               NFS4ERR_BADSESSION, never anything else, never a hang.
 *   admitted    a COMPOUND past SEQUENCE when the session is destroyed
 *               completes; its retransmit afterwards is NFS4ERR_BADSESSION,
 *               not a replay of the reply.
 *   cbcleanup   a session created with a backchannel is destroyed while a
 *               COMPOUND is parked on it; after the release and the close of
 *               the backchannel connection the session is gone.
 *   cbshutdown  the same, but the server is stopped with the COMPOUND still
 *               parked, so the session's callback cleanup is still queued
 *               when the owner thread is destroyed.
 *   dump        the session's state and admitted count, as the server reports
 *               them, are RETIRING and nonzero while a COMPOUND is parked on a
 *               destroyed session, and the session is gone after release.
 *
 * Sessions are created under SP4_NONE, so any connection may use them.
 */

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"
#include "server/nfs/nfs4_compound_test_gate.h"

static int failures = 0;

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

/* ---- one COMPOUND --------------------------------------------------------- */

struct sl_reply {
    int      done;
    int      rpc_err;
    uint32_t status;
    int      nres;
    uint32_t st[8];
    uint64_t clientid;
    uint32_t eir_seq;
    uint8_t  sessionid[NFS4_SESSIONID_SIZE];
};

static void
sl_reply_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct sl_reply *r = private_data;
    uint32_t         i;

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
                    break;
                case OP_PUTROOTFH:
                    r->st[i] = op->opputrootfh.status;
                    break;
                default:
                    r->st[i] = 0;
                    break;
            } /* switch */
        }
    }
    r->done = 1;
} /* sl_reply_cb */

/* A session as the probe tracks it: its id and slot 0's sequence id. */
struct sl_session {
    uint8_t  id[NFS4_SESSIONID_SIZE];
    uint32_t seq;
};

/* Send ops on conn, preceded by SEQUENCE on `sess` unless it is NULL, and
 * return without waiting.  `r` must outlive the call: a COMPOUND whose
 * connection is closed may be answered, with an error, long after. */
static void
sl_send(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct sl_session     *sess,
    int                    cachethis,
    struct nfs_argop4     *ops,
    int                    nops,
    struct sl_reply       *r)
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
        argarray[0].opsequence.sa_cachethis  = cachethis;
        base                                 = 1;
    }
    for (i = 0; i < nops; i++) {
        argarray[base + i] = ops[i];
    }
    args.minorversion = 1;
    args.argarray     = argarray;
    args.num_argarray = (uint32_t) (base + nops);

    env->nfs_v4.send_call_NFSPROC4_COMPOUND(&env->nfs_v4.rpc2, env->evpl, conn,
                                            &env->cred, &args,
                                            0, 0, NULL, 0, 0,
                                            sl_reply_cb, r);
} /* sl_send */

static void
sl_wait(
    struct mbt_env  *env,
    struct sl_reply *r)
{
    while (!r->done) {
        evpl_continue(env->evpl);
    }
    if (r->rpc_err) {
        fprintf(stderr, "transport error %d\n", r->rpc_err);
        exit(2);
    }
} /* sl_wait */

static struct sl_reply
sl_compound(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct sl_session     *sess,
    struct nfs_argop4     *ops,
    int                    nops)
{
    struct sl_reply r;

    sl_send(env, conn, sess, 0, ops, nops, &r);
    sl_wait(env, &r);
    if (sess && r.nres > 0 && r.st[0] == NFS4_OK) {
        sess->seq++;
    }
    return r;
} /* sl_compound */

static struct evpl_rpc2_conn *
sl_connect(struct mbt_env *env)
{
    struct evpl_endpoint  *ep;
    struct evpl_rpc2_conn *conn;

    ep = chimera_tcp_flavor_endpoint_create(CHIMERA_TCP_FLAVOR_INPROC,
                                            "127.0.0.1", 2049);
    conn = evpl_rpc2_client_connect(env->rpc2_thread, EVPL_STREAM_INPROC, ep,
                                    NULL, 0, NULL);
    if (!conn) {
        fprintf(stderr, "cannot open a connection\n");
        exit(2);
    }
    return conn;
} /* sl_connect */

/* ---- waiting -------------------------------------------------------------- */

struct sl_tick {
    struct evpl_timer timer;
    volatile int      ticks;
};

static void
sl_tick_cb(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    (void) evpl;
    ((struct sl_tick *) timer)->ticks++;
} /* sl_tick_cb */

/* Pump the client's event loop for `ms` milliseconds, or until the gate holds
 * `parked` COMPOUNDs when `parked` is not negative. */
static int
sl_pump(
    struct mbt_env *env,
    int             ms,
    int             parked)
{
    struct sl_tick t;
    int            met;

    t.ticks = 0;
    evpl_add_timer(env->evpl, &t.timer, sl_tick_cb, 1000);
    while (!(met = parked >= 0 &&
                 atomic_load(&chimera_nfs4_compound_test_gate.parked) == parked) &&
           t.ticks < ms) {
        evpl_continue(env->evpl);
    }
    evpl_remove_timer(env->evpl, &t.timer);
    return met;
} /* sl_pump */

/* Wait, up to a deadline, until the server no longer knows the session: its
* cleanup has run and its last reference is gone.  Returns whether it is. */
static int
sl_wait_gone(
    struct mbt_env          *env,
    const struct sl_session *sess)
{
    int         i;
    const char *state;
    uint32_t    admitted;

    for (i = 0; i < 10000; i++) {
        if (chimera_nfs4_session_dump_lookup(env->server, sess->id, &state,
                                             &admitted) != 0) {
            return 1;
        }
        sl_pump(env, 1, -1);
    }
    return 0;
} /* sl_wait_gone */

/* ---- session setup -------------------------------------------------------- */

static uint64_t
sl_exchange_id(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    const char            *owner,
    uint32_t              *csa_seq)
{
    struct nfs_argop4 op;
    struct sl_reply   r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_EXCHANGE_ID;
    memset(op.opexchange_id.eia_clientowner.co_verifier, 0x5b, 8);
    op.opexchange_id.eia_clientowner.co_ownerid.data = (void *) owner;
    op.opexchange_id.eia_clientowner.co_ownerid.len  = (uint32_t) strlen(owner);
    op.opexchange_id.eia_state_protect.spa_how       = SP4_NONE;

    r = sl_compound(env, conn, NULL, &op, 1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "EXCHANGE_ID (%s) failed: %u\n", owner, r.status);
        exit(2);
    }
    *csa_seq = r.eir_seq;
    return r.clientid;
} /* sl_exchange_id */

static void
sl_create_session_op(
    struct nfs_argop4 *op,
    uint64_t           clientid,
    uint32_t           csa_seq,
    uint32_t           flags)
{
    static struct channel_attrs4      chan = {
        .ca_maxrequestsize         = 1048576,
        .ca_maxresponsesize        = 1048576,
        .ca_maxresponsesize_cached = 65536,
        .ca_maxoperations          = 16,
        .ca_maxrequests            = 8,
    };
    static struct callback_sec_parms4 sec = { .cb_secflavor = 0 };

    memset(op, 0, sizeof(*op));
    op->argop                                = OP_CREATE_SESSION;
    op->opcreate_session.csa_clientid        = clientid;
    op->opcreate_session.csa_flags           = flags;
    op->opcreate_session.csa_cb_program      = 0x40000000;
    op->opcreate_session.csa_sequence        = csa_seq;
    op->opcreate_session.csa_fore_chan_attrs = chan;
    op->opcreate_session.csa_back_chan_attrs = chan;
    op->opcreate_session.num_csa_sec_parms   = 1;
    op->opcreate_session.csa_sec_parms       = &sec;
} /* sl_create_session_op */

/* CREATE_SESSION over conn, which binds the new session.  With
 * CREATE_SESSION4_FLAG_CONN_BACK_CHAN in `flags`, conn is also its
 * backchannel. */
static void
sl_create_session_flags(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    uint64_t               clientid,
    uint32_t              *csa_seq,
    uint32_t               flags,
    struct sl_session     *sess)
{
    struct nfs_argop4 op;
    struct sl_reply   r;

    sl_create_session_op(&op, clientid, (*csa_seq)++, flags);
    r = sl_compound(env, conn, NULL, &op, 1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "CREATE_SESSION failed: %u\n", r.status);
        exit(2);
    }
    memcpy(sess->id, r.sessionid, NFS4_SESSIONID_SIZE);
    sess->seq = 0;
} /* sl_create_session_flags */

static void
sl_create_session(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    uint64_t               clientid,
    uint32_t              *csa_seq,
    struct sl_session     *sess)
{
    sl_create_session_flags(env, conn, clientid, csa_seq, 0, sess);
} /* sl_create_session */

static uint32_t
sl_destroy_session(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct sl_session     *sess)
{
    struct nfs_argop4 op;
    struct sl_reply   r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_DESTROY_SESSION;
    memcpy(op.opdestroy_session.dsa_sessionid, sess->id, NFS4_SESSIONID_SIZE);
    r = sl_compound(env, conn, NULL, &op, 1);
    return r.st[0];
} /* sl_destroy_session */

static uint32_t sl_bind(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct sl_session     *sess);

/* DESTROY_SESSION is accepted only on a connection associated with the very
 * session (RFC 8881 Section 18.37.3), not merely one of the same client.  Send
 * it from a throwaway connection that is associated for the purpose and closed
 * again before this returns, so that the association it held is gone and the
 * references that settle the session's end -- the parked COMPOUND's, the
 * session's own connection's -- are the last ones again, as when the destroy
 * came from a sibling session's connection. */
static uint32_t
sl_destroy_session_assoc(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct sl_session     *sess)
{
    struct evpl_rpc2_conn *x  = sl_connect(env);
    uint32_t               st = sl_bind(env, x, sess);

    (void) conn;
    if (st == NFS4_OK) {
        st = sl_destroy_session(env, x, sess);
    }
    evpl_rpc2_client_disconnect(env->rpc2_thread, x);
    sl_pump(env, 300, -1);
    return st;
} /* sl_destroy_session_assoc */

static uint32_t
sl_sequence(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct sl_session     *sess)
{
    struct sl_reply r = sl_compound(env, conn, sess, NULL, 0);

    return r.st[0];
} /* sl_sequence */

/* Park SEQUENCE(sess) + PUTROOTFH sent on conn.  `r` outlives the call. */
static int
sl_park(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct sl_session     *sess,
    struct sl_reply       *r)
{
    struct nfs_argop4 op;

    memset(&op, 0, sizeof(op));
    op.argop = OP_PUTROOTFH;
    atomic_store(&chimera_nfs4_compound_test_gate.armed, 1);
    sl_send(env, conn, sess, 0, &op, 1, r);
    sess->seq++;
    if (!sl_pump(env, 10000, 1)) {
        atomic_store(&chimera_nfs4_compound_test_gate.armed, 0);
        fprintf(stderr, "the gate did not take the COMPOUND\n");
        exit(2);
    }
    return 1;
} /* sl_park */

/* Let the parked COMPOUND run, and wait until it has. */
static void
sl_release(struct mbt_env *env)
{
    atomic_fetch_add(&chimera_nfs4_compound_test_gate.released, 1);
    if (!sl_pump(env, 10000, 0)) {
        fprintf(stderr, "the parked COMPOUND was not released\n");
        exit(2);
    }
    /* Whatever it does after the gate lets go of it happens on the server's
     * thread; give it time, and let the server answer something after. */
    sl_pump(env, 200, -1);
} /* sl_release */

/* ---- the checks ----------------------------------------------------------- */

/* Parked replies are written to long after the check that sent them returns
 * when their connection is closed, so they are not on any stack. */
static struct sl_reply parked_reply;
static struct sl_reply second_reply;

static void
check_close(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s3;
    uint64_t               clientid;
    uint32_t               csa_seq, st;

    printf("close: connection closed, then the session destroyed, under a "
           "parked COMPOUND\n");
    clientid = sl_exchange_id(env, a, "sl-close", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s3);

    sl_park(env, a, &s1, &parked_reply);
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    sl_pump(env, 300, -1);
    st = sl_destroy_session_assoc(env, b, &s1);
    expect("close", st == NFS4_OK, "DESTROY_SESSION(S1) from another "
           "connection: %u", st);
    sl_release(env);
    expect("close", sl_wait_gone(env, &s1),
           "the session is gone once the COMPOUND is released");

    st = sl_sequence(env, b, &s3);
    expect("close", st == NFS4_OK, "the server still answers: %u", st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_close */

static void
check_rebind(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s2;
    struct nfs_argop4      op;
    uint64_t               clientid;
    uint32_t               csa_seq, st;

    printf("rebind: the session destroyed, then the connection bound to "
           "another, under a parked COMPOUND\n");
    clientid = sl_exchange_id(env, a, "sl-rebind", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s2);

    sl_park(env, a, &s1, &parked_reply);
    st = sl_destroy_session_assoc(env, b, &s1);
    expect("rebind", st == NFS4_OK, "DESTROY_SESSION(S1) from another "
           "connection: %u", st);

    memset(&op, 0, sizeof(op));
    op.argop = OP_PUTROOTFH;
    sl_send(env, a, &s2, 0, &op, 1, &second_reply);
    sl_wait(env, &second_reply);
    s2.seq++;
    expect("rebind", second_reply.status == NFS4_OK,
           "SEQUENCE(S2) on the same connection: %u", second_reply.status);
    sl_release(env);

    st = sl_sequence(env, b, &s2);
    expect("rebind", st == NFS4_OK, "the server still answers: %u", st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_rebind */

static void
check_destroy(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s3;
    uint64_t               clientid;
    uint32_t               csa_seq, st;

    printf("destroy: the session destroyed, then the connection closed, "
           "under a parked COMPOUND\n");
    clientid = sl_exchange_id(env, a, "sl-destroy", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s3);

    sl_park(env, a, &s1, &parked_reply);
    st = sl_destroy_session_assoc(env, b, &s1);
    expect("destroy", st == NFS4_OK, "DESTROY_SESSION(S1) from another "
           "connection: %u", st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    sl_pump(env, 300, -1);
    sl_release(env);
    expect("destroy", sl_wait_gone(env, &s1),
           "the session is gone once the COMPOUND is released");

    st = sl_sequence(env, b, &s3);
    expect("destroy", st == NFS4_OK, "the server still answers: %u", st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_destroy */

static void
check_replay(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct sl_session      s1;
    struct nfs_argop4      ops[1];
    struct sl_reply        first, again;
    uint64_t               clientid;
    uint32_t               csa_seq, cs_seq, seq;

    printf("replay: SEQUENCE(S1) + CREATE_SESSION, retransmitted\n");
    clientid = sl_exchange_id(env, a, "sl-replay", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);

    cs_seq = csa_seq;
    seq    = s1.seq;
    sl_create_session_op(&ops[0], clientid, cs_seq, 0);
    sl_send(env, a, &s1, 1, ops, 1, &first);
    sl_wait(env, &first);
    expect("replay", first.status == NFS4_OK && first.nres == 2 &&
           first.st[0] == NFS4_OK && first.st[1] == NFS4_OK,
           "the COMPOUND: %u, SEQUENCE %u, CREATE_SESSION %u", first.status,
           first.st[0], first.st[1]);

    /* The same slot, sequence id and operations again. */
    s1.seq = seq;
    sl_create_session_op(&ops[0], clientid, cs_seq, 0);
    sl_send(env, a, &s1, 1, ops, 1, &again);
    sl_wait(env, &again);
    expect("replay", again.status == NFS4_OK && again.nres == 2 &&
           again.st[0] == NFS4_OK && again.st[1] == NFS4_OK &&
           memcmp(again.sessionid, first.sessionid, NFS4_SESSIONID_SIZE) == 0,
           "the retransmit: %u, SEQUENCE %u, CREATE_SESSION %u, same new "
           "session %s", again.status, again.st[0], again.st[1],
           memcmp(again.sessionid, first.sessionid,
                  NFS4_SESSIONID_SIZE) == 0 ? "yes" : "no");

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_replay */

static void
check_badsession(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s2;
    uint64_t               clientid;
    uint32_t               csa_seq, st;

    printf("badsession: SEQUENCE after DESTROY_SESSION\n");
    clientid = sl_exchange_id(env, a, "sl-badsession", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s2);

    st = sl_sequence(env, a, &s1);
    expect("badsession", st == NFS4_OK, "SEQUENCE before: %u", st);
    st = sl_destroy_session_assoc(env, b, &s1);
    expect("badsession", st == NFS4_OK, "DESTROY_SESSION: %u", st);
    st = sl_sequence(env, a, &s1);
    expect("badsession", st == NFS4ERR_BADSESSION,
           "SEQUENCE on the bound connection after: %u", st);
    st = sl_sequence(env, b, &s1);
    expect("badsession", st == NFS4ERR_BADSESSION,
           "SEQUENCE on another connection after: %u", st);
    st = sl_sequence(env, b, &s2);
    expect("badsession", st == NFS4_OK, "the other session still works: %u",
           st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_badsession */

static uint32_t
sl_bind(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct sl_session     *sess)
{
    static struct sl_reply r;
    struct nfs_argop4      op;

    memset(&op, 0, sizeof(op));
    op.argop = OP_BIND_CONN_TO_SESSION;
    memcpy(op.opbind_conn_to_session.bctsa_sessid, sess->id,
           NFS4_SESSIONID_SIZE);
    op.opbind_conn_to_session.bctsa_dir = CDFC4_FORE;
    sl_send(env, conn, NULL, 0, &op, 1, &r);
    sl_wait(env, &r);
    return r.st[0];
} /* sl_bind */

static void
check_bind(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s2;
    uint64_t               clientid;
    uint32_t               csa_seq, st;

    printf("bind: BIND_CONN_TO_SESSION on a destroyed session\n");
    clientid = sl_exchange_id(env, a, "sl-bind", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s2);

    st = sl_bind(env, b, &s1);
    expect("bind", st == NFS4_OK, "BIND before DESTROY_SESSION: %u", st);
    st = sl_destroy_session(env, b, &s2);
    expect("bind", st == NFS4_OK, "DESTROY_SESSION: %u", st);
    st = sl_bind(env, b, &s2);
    expect("bind", st == NFS4ERR_BADSESSION,
           "BIND on the destroyed session: %u", st);
    st = sl_sequence(env, a, &s1);
    expect("bind", st == NFS4_OK, "the other session still works: %u", st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_bind */

#define SL_RACE_ROUNDS 40

static void
check_race(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s2;
    struct nfs_argop4      op, dop;
    static struct sl_reply racer, destroyer;
    uint64_t               clientid;
    uint32_t               csa_seq;
    int                    i, bad_racer = 0, ran = 0, refused = 0;

    printf("race: SEQUENCE racing DESTROY_SESSION, %d rounds\n",
           SL_RACE_ROUNDS);
    clientid = sl_exchange_id(env, a, "sl-race", &csa_seq);
    for (i = 0; i < SL_RACE_ROUNDS; i++) {
        sl_create_session(env, a, clientid, &csa_seq, &s1);
        sl_create_session(env, b, clientid, &csa_seq, &s2);

        memset(&op, 0, sizeof(op));
        op.argop = OP_PUTROOTFH;
        sl_send(env, a, &s1, 0, &op, 1, &racer);
        memset(&dop, 0, sizeof(dop));
        dop.argop = OP_DESTROY_SESSION;
        memcpy(dop.opdestroy_session.dsa_sessionid, s1.id, NFS4_SESSIONID_SIZE);
        sl_send(env, b, NULL, 0, &dop, 1, &destroyer);
        sl_wait(env, &destroyer);
        sl_wait(env, &racer);
        if (racer.st[0] == NFS4_OK) {
            ran++;
        } else if (racer.st[0] == NFS4ERR_BADSESSION) {
            refused++;
        } else {
            bad_racer++;
        }
        sl_sequence(env, b, &s2);
    }
    expect("race", bad_racer == 0, "SEQUENCE neither ok nor BADSESSION in %d "
           "rounds (ok %d, refused %d)", bad_racer, ran, refused);
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_race */

static void
check_admitted(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s2;
    struct nfs_argop4      op;
    uint64_t               clientid;
    uint32_t               csa_seq, st, seq;

    printf("admitted: a COMPOUND past SEQUENCE when its session is "
           "destroyed\n");
    clientid = sl_exchange_id(env, a, "sl-admitted", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s2);

    memset(&op, 0, sizeof(op));
    op.argop = OP_PUTROOTFH;
    seq      = s1.seq;
    atomic_store(&chimera_nfs4_compound_test_gate.armed, 1);
    sl_send(env, a, &s1, 1, &op, 1, &parked_reply);
    s1.seq++;
    if (!sl_pump(env, 10000, 1)) {
        atomic_store(&chimera_nfs4_compound_test_gate.armed, 0);
        fprintf(stderr, "the gate did not take the COMPOUND\n");
        exit(2);
    }
    st = sl_destroy_session_assoc(env, b, &s1);
    expect("admitted", st == NFS4_OK, "DESTROY_SESSION: %u", st);

    /* The admitted COMPOUND still holds the destroyed session: a SEQUENCE on
     * its id must be BADSESSION.  This probe has no KV store, so hydrate never rebuilds
     * anything here: the early record delete is not covered end to end. */
    st = sl_sequence(env, b, &s1);
    expect("admitted", st == NFS4ERR_BADSESSION,
           "SEQUENCE on the destroyed session while work is admitted: %u", st);
    sl_release(env);
    sl_wait(env, &parked_reply);
    expect("admitted", parked_reply.status == NFS4_OK &&
           parked_reply.nres == 2 && parked_reply.st[0] == NFS4_OK &&
           parked_reply.st[1] == NFS4_OK,
           "the COMPOUND admitted before DESTROY_SESSION completed: %u, "
           "SEQUENCE %u, PUTROOTFH %u", parked_reply.status,
           parked_reply.st[0], parked_reply.st[1]);

    /* The same slot and sequence id again, on both connections. */
    s1.seq = seq;
    sl_send(env, a, &s1, 1, &op, 1, &second_reply);
    sl_wait(env, &second_reply);
    expect("admitted", second_reply.status == NFS4ERR_BADSESSION,
           "the retransmit on the same connection: %u (not a replay)",
           second_reply.status);
    sl_send(env, b, &s1, 1, &op, 1, &second_reply);
    sl_wait(env, &second_reply);
    expect("admitted", second_reply.status == NFS4ERR_BADSESSION,
           "the retransmit on another connection: %u (not a replay)",
           second_reply.status);

    st = sl_sequence(env, b, &s2);
    expect("admitted", st == NFS4_OK, "the server still answers: %u", st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_admitted */

static void
check_dump(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s2;
    const char            *state = "";
    uint32_t               admitted = 0, csa_seq, st;
    uint64_t               clientid;
    int                    rc;

    printf("dump: state and admitted count while parked, and after release\n");
    clientid = sl_exchange_id(env, a, "sl-dump", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s2);

    rc = chimera_nfs4_session_dump_lookup(env->server, s1.id, &state, &admitted);
    expect("dump", rc == 0 && strcmp(state, "ACTIVE") == 0 && admitted == 0,
           "idle session: rc %d state %s admitted %u", rc, state, admitted);

    sl_park(env, a, &s1, &parked_reply);
    st = sl_destroy_session_assoc(env, b, &s1);
    expect("dump", st == NFS4_OK, "DESTROY_SESSION: %u", st);
    rc = chimera_nfs4_session_dump_lookup(env->server, s1.id, &state, &admitted);
    expect("dump", rc == 0 && strcmp(state, "RETIRING") == 0 && admitted >= 1,
           "parked on a destroyed session: rc %d state %s admitted %u", rc,
           state, admitted);

    sl_release(env);
    expect("dump", sl_wait_gone(env, &s1),
           "the session is gone after release");
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_dump */

/* Every reference class the server holds on a session is exercised while the
 * session is retired and freed: CALLER (create, lookup), CONN (bind, rebind,
 * disconnect), REQ_SESSION / REQ_ADMITTED / REQ_REPLAY (a parked COMPOUND and
 * its slot), TABLE (the reclaim cleanup).  In a debug build the server aborts
 * from nfs4_session_refs_check (retire, cleanup) or from the put that frees the
 * session if refcount and the per-class counts ever disagree, so this check
 * passes by the process still answering; a release build only runs the same
 * traffic. */
static void
check_refs(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct evpl_rpc2_conn *c = sl_connect(env);
    struct sl_session      s1, s2, s3;
    struct nfs_argop4      op;
    uint64_t               clientid;
    uint32_t               csa_seq, st;

    printf("refs: bind, rebind, destroy and park, with the session reference "
           "classes checked\n");
    clientid = sl_exchange_id(env, a, "sl-refs", &csa_seq);
    sl_create_session(env, a, clientid, &csa_seq, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s2);
    sl_create_session(env, c, clientid, &csa_seq, &s3);

    /* BIND_CONN_TO_SESSION moves b from s2 to s1 (rebind: old CONN ref put,
     * new one taken), then back. */
    st = sl_bind(env, b, &s1);
    expect("refs", st == NFS4_OK, "BIND(S1) on b: %u", st);
    st = sl_sequence(env, b, &s2);
    expect("refs", st == NFS4_OK, "SEQUENCE(S2) on b: %u", st);

    /* Park a COMPOUND on s1, destroy s1 under it (retire with admitted work),
     * rebind a to s2 while it is parked, then release it: the cleanup runs
     * from the last unadmit. */
    sl_park(env, a, &s1, &parked_reply);
    st = sl_destroy_session_assoc(env, c, &s1);
    expect("refs", st == NFS4_OK, "DESTROY_SESSION(S1): %u", st);

    memset(&op, 0, sizeof(op));
    op.argop = OP_PUTROOTFH;
    sl_send(env, a, &s2, 0, &op, 1, &second_reply);
    sl_wait(env, &second_reply);
    s2.seq++;
    expect("refs", second_reply.status == NFS4_OK,
           "SEQUENCE(S2) on a, after a was bound to the retired S1: %u",
           second_reply.status);
    sl_release(env);

    /* Destroy with nothing admitted (retire straight to the reclaim list). */
    st = sl_destroy_session(env, c, &s3);
    expect("refs", st == NFS4_OK, "DESTROY_SESSION(S3): %u", st);
    st = sl_sequence(env, b, &s2);
    expect("refs", st == NFS4_OK, "the server still answers: %u", st);

    /* Disconnects drop the remaining CONN refs; destroying the last session
     * then frees it through the table put. */
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
    sl_pump(env, 300, -1);
    st = sl_destroy_session(env, b, &s2);
    expect("refs", st == NFS4_OK, "DESTROY_SESSION(S2): %u", st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
    sl_pump(env, 300, -1);
} /* check_refs */

/* A session with a backchannel, destroyed under a parked COMPOUND: the
 * cleanup runs when the COMPOUND is released and is handed to the thread that
 * owns the backchannel connection, which drops the reference it held. */
static void
check_cbcleanup(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s2;
    uint64_t               clientid;
    uint32_t               csa_seq, st;

    printf("cbcleanup: a session with a backchannel destroyed under a parked "
           "COMPOUND\n");
    clientid = sl_exchange_id(env, a, "sl-cbcleanup", &csa_seq);
    sl_create_session_flags(env, a, clientid, &csa_seq,
                            CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s2);

    sl_park(env, a, &s1, &parked_reply);
    st = sl_destroy_session_assoc(env, b, &s1);
    expect("cbcleanup", st == NFS4_OK, "DESTROY_SESSION(S1) from another "
           "connection: %u", st);
    sl_release(env);
    sl_wait(env, &parked_reply);
    expect("cbcleanup", parked_reply.status == NFS4_OK,
           "the parked COMPOUND completed: %u", parked_reply.status);

    /* The backchannel connection held the last reference. */
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    expect("cbcleanup", sl_wait_gone(env, &s1),
           "the session is gone after its backchannel connection closed");

    st = sl_sequence(env, b, &s2);
    expect("cbcleanup", st == NFS4_OK, "the server still answers: %u", st);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_cbcleanup */

/* The same, but the COMPOUND is still parked when the server stops: stopping
 * releases it unrun, which runs the session's cleanup after the owner thread
 * has stopped serving, so the cleanup is queued and only the owner's destroy
 * can drain it.  Passing means the server stops without an abort or a leak
 * report from a sanitizer build. */
static void
check_cbshutdown(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = sl_connect(env);
    struct evpl_rpc2_conn *b = sl_connect(env);
    struct sl_session      s1, s2;
    uint64_t               clientid;
    uint32_t               csa_seq, st;

    printf("cbshutdown: the server stopped with a COMPOUND parked on a "
           "destroyed session with a backchannel\n");
    clientid = sl_exchange_id(env, a, "sl-cbshutdown", &csa_seq);
    sl_create_session_flags(env, a, clientid, &csa_seq,
                            CREATE_SESSION4_FLAG_CONN_BACK_CHAN, &s1);
    sl_create_session(env, b, clientid, &csa_seq, &s2);

    sl_park(env, a, &s1, &parked_reply);
    st = sl_destroy_session_assoc(env, b, &s1);
    expect("cbshutdown", st == NFS4_OK, "DESTROY_SESSION(S1) from another "
           "connection: %u", st);
    /* Left parked: mbt_env_stop stops the server. */
} /* check_cbshutdown */

int
main(
    int    argc,
    char **argv)
{
    struct mbt_env_opts opts  = { .disable_caches = 1 };
    struct mbt_env     *env   = malloc(sizeof(*env));
    const char         *check = NULL;
    int                 i;

    for (i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--backend") == 0 && i + 1 < argc) {
            opts.module = argv[++i];
        } else if (strcmp(argv[i], "--check") == 0 && i + 1 < argc) {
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
                "usage: %s --check close|rebind|destroy|replay|badsession|bind|race|admitted|dump|refs|cbcleanup|cbshutdown\n",
                argv[0]);
        free(env);
        return 2;
    }

    setvbuf(stdout, NULL, _IONBF, 0);
    mbt_watchdog_arm(60);
    mbt_env_start_opts(env, &opts);

    if (strcmp(check, "close") == 0) {
        check_close(env);
    } else if (strcmp(check, "rebind") == 0) {
        check_rebind(env);
    } else if (strcmp(check, "destroy") == 0) {
        check_destroy(env);
    } else if (strcmp(check, "replay") == 0) {
        check_replay(env);
    } else if (strcmp(check, "badsession") == 0) {
        check_badsession(env);
    } else if (strcmp(check, "bind") == 0) {
        check_bind(env);
    } else if (strcmp(check, "race") == 0) {
        check_race(env);
    } else if (strcmp(check, "admitted") == 0) {
        check_admitted(env);
    } else if (strcmp(check, "dump") == 0) {
        check_dump(env);
    } else if (strcmp(check, "refs") == 0) {
        check_refs(env);
    } else if (strcmp(check, "cbcleanup") == 0) {
        check_cbcleanup(env);
    } else if (strcmp(check, "cbshutdown") == 0) {
        check_cbshutdown(env);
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
