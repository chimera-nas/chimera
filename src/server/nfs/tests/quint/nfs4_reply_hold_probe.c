// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The persistent-session reply hold (nfs4_replay_hold_*, nfs4_hold_*), against
 * the in-process server with server.nfs4_drc on.  A cachethis reply on a
 * session that was granted CREATE_SESSION4_FLAG_PERSIST is not sent until its
 * record is durable or NFS4_DRC_PERSIST_DEADLINE_MS passes.  The test hooks in
 * nfs4_drc_test_hooks.h widen the write (put_delay_ms), fail it (put_fail) and
 * shorten the deadline (hold_deadline_ms), which a real-daemon test cannot do
 * for DESTROY_SESSION or a connection close.  Run it from a sanitizer build.
 *
 *   hold_basic     the reply arrives after the put delay; a retransmit during
 *                  the hold is NFS4ERR_DELAY; after it, a retransmit replays
 *                  the same reply (a re-execution of the CREATE would be
 *                  NFS4ERR_EXIST); an uncached request is not delayed.
 *   hold_destroy   DESTROY_SESSION during the hold returns at once; the held
 *                  reply is still delivered; the session then answers
 *                  NFS4ERR_BADSESSION and is gone.
 *   hold_close     the connection is closed during the hold; the reply is
 *                  dropped; on a new connection bound to the session the
 *                  retransmit replays it.
 *   hold_putfail   a failed put sends the reply at once, not at the deadline;
 *                  the retransmit replays.
 *   hold_deadline  a put slower than the (shortened) deadline sends the reply
 *                  at the deadline and counts it; the late put is harmless.
 *   drc_off        with server.nfs4_drc off the persist flag is not granted
 *                  and the hooks delay nothing.
 *   hold_nodelay   no hooks: the record is written at once (the put may complete
 *                  inline) and the retransmit replays.
 *   hold_decline   the dispatcher's own send takes over when the hold is declined
 *                  after the reply was encoded; the slot is then uncached.
 *   hold_record    the record, read back from the store: written before the
 *                  reply, deleted on advance, also when it lands after the
 *                  deadline, and when it lands after the client advanced.
 *   hold_shutdown_held / hold_shutdown_deadline
 *                  the server is stopped with a reply still held, or sent by the
 *                  deadline with its write outstanding; the pass condition is a
 *                  clean exit under the sanitizers (no use after free, no leak).
 */

#include <time.h>

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"
#include "server/nfs/nfs4_drc.h"
#include "server/nfs/nfs4_drc_test_hooks.h"
#include "server/nfs/nfs_kv_keys.h"
#include "vfs/vfs.h"
#include "vfs/vfs_procs.h"
#include "prometheus-c.h"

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

static uint64_t
now_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t) ts.tv_sec * 1000 + (uint64_t) ts.tv_nsec / 1000000;
} /* now_ms */

/* ---- one COMPOUND --------------------------------------------------------- */

struct hp_reply {
    int      done;
    int      rpc_err;
    uint64_t sent_ms;
    uint64_t done_ms;
    uint32_t status;
    int      nres;
    uint32_t st[8];
    uint64_t clientid;
    uint32_t eir_seq;
    uint32_t csr_flags;
    uint64_t cinfo_after; /* CREATE's change_info4.after */
    uint8_t  sessionid[NFS4_SESSIONID_SIZE];
};

static void
hp_reply_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct hp_reply *r = private_data;
    uint32_t         i;

    (void) evpl;
    (void) verf;

    r->done_ms = now_ms();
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
                        r->csr_flags =
                            op->opcreate_session.csr_resok4.csr_flags;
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
                case OP_LOOKUP:
                    r->st[i] = op->oplookup.status;
                    break;
                case OP_CREATE:
                    r->st[i] = op->opcreate.status;
                    if (r->st[i] == NFS4_OK) {
                        r->cinfo_after = op->opcreate.resok4.cinfo.after;
                    }
                    break;
                default:
                    r->st[i] = 0;
                    break;
            } /* switch */
        }
    }
    r->done = 1;
} /* hp_reply_cb */

struct hp_session {
    uint8_t  id[NFS4_SESSIONID_SIZE];
    uint32_t seq;
};

/* Send ops on conn, preceded by SEQUENCE on `sess` (slot 0, sequence id
 * sess->seq + 1) unless it is NULL, and return without waiting.  `r` must
 * outlive the call. */
static void
hp_send(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct hp_session     *sess,
    int                    cachethis,
    struct nfs_argop4     *ops,
    int                    nops,
    struct hp_reply       *r)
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

    r->sent_ms = now_ms();
    env->nfs_v4.send_call_NFSPROC4_COMPOUND(&env->nfs_v4.rpc2, env->evpl, conn,
                                            &env->cred, &args,
                                            0, 0, NULL, 0, 0,
                                            hp_reply_cb, r);
} /* hp_send */

static void
hp_wait(
    struct mbt_env  *env,
    struct hp_reply *r)
{
    while (!r->done) {
        evpl_continue(env->evpl);
    }
    if (r->rpc_err) {
        fprintf(stderr, "transport error %d\n", r->rpc_err);
        exit(2);
    }
} /* hp_wait */

/* Unheld, uncached helper: send, wait, and advance the session's sequence id
 * when the SEQUENCE succeeded. */
static struct hp_reply
hp_compound(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct hp_session     *sess,
    struct nfs_argop4     *ops,
    int                    nops)
{
    struct hp_reply r;

    hp_send(env, conn, sess, 0, ops, nops, &r);
    hp_wait(env, &r);
    if (sess && r.nres > 0 && r.st[0] == NFS4_OK) {
        sess->seq++;
    }
    return r;
} /* hp_compound */

static struct evpl_rpc2_conn *
hp_connect(struct mbt_env *env)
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
} /* hp_connect */

/* ---- waiting -------------------------------------------------------------- */

struct hp_tick {
    struct evpl_timer timer;
    volatile int      ticks;
};

static void
hp_tick_cb(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    (void) evpl;
    ((struct hp_tick *) timer)->ticks++;
} /* hp_tick_cb */

/* Pump the client's event loop for `ms` milliseconds of wall time.  The timer
 * only wakes the loop; the elapsed time is read from the clock, because a
 * platform whose timers are coarser than a millisecond fires fewer ticks than
 * the time that passed. */
static void
hp_pump(
    struct mbt_env *env,
    int             ms)
{
    struct hp_tick t;
    uint64_t       start = now_ms();

    t.ticks = 0;
    evpl_add_timer(env->evpl, &t.timer, hp_tick_cb, 1000);
    while (now_ms() - start < (uint64_t) ms) {
        evpl_continue(env->evpl);
    }
    evpl_remove_timer(env->evpl, &t.timer);
} /* hp_pump */

static int
hp_wait_gone(
    struct mbt_env          *env,
    const struct hp_session *sess)
{
    int         i;
    const char *state;
    uint32_t    admitted;

    for (i = 0; i < 10000; i++) {
        if (chimera_nfs4_session_dump_lookup(env->server, sess->id, &state,
                                             &admitted) != 0) {
            return 1;
        }
        hp_pump(env, 1);
    }
    return 0;
} /* hp_wait_gone */

/* One sample of chimera_nfs4_replay_cache{op="<op>"}; -1 when it is not there. */
static long long
hp_metric(
    struct mbt_env *env,
    const char     *op)
{
    static char buf[1 << 20];
    char        want[160];
    const char *p;
    int         n;

    n = prometheus_metrics_scrape(env->metrics, buf, sizeof(buf) - 1);
    if (n <= 0) {
        return -1;
    }
    buf[n] = '\0';
    snprintf(want, sizeof(want), "\nchimera_nfs4_replay_cache{op=\"%s\"} ", op);
    p = strstr(buf, want);
    return p ? atoll(p + strlen(want)) : -1;
} /* hp_metric */

/* ---- session setup -------------------------------------------------------- */

static uint64_t
hp_exchange_id(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    const char            *owner,
    uint32_t              *csa_seq)
{
    struct nfs_argop4 op;
    struct hp_reply   r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_EXCHANGE_ID;
    memset(op.opexchange_id.eia_clientowner.co_verifier, 0x5b, 8);
    op.opexchange_id.eia_clientowner.co_ownerid.data = (void *) owner;
    op.opexchange_id.eia_clientowner.co_ownerid.len  = (uint32_t) strlen(owner);
    op.opexchange_id.eia_state_protect.spa_how       = SP4_NONE;

    r = hp_compound(env, conn, NULL, &op, 1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "EXCHANGE_ID (%s) failed: %u\n", owner, r.status);
        exit(2);
    }
    *csa_seq = r.eir_seq;
    return r.clientid;
} /* hp_exchange_id */

/* CREATE_SESSION over conn (which binds it), asking for the persist flag;
 * returns the flags the server granted. */
static uint32_t
hp_create_session(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    uint64_t               clientid,
    uint32_t              *csa_seq,
    struct hp_session     *sess)
{
    static struct channel_attrs4      chan = {
        .ca_maxrequestsize         = 1048576,
        .ca_maxresponsesize        = 1048576,
        .ca_maxresponsesize_cached = 65536,
        .ca_maxoperations          = 16,
        .ca_maxrequests            = 8,
    };
    static struct callback_sec_parms4 sec = { .cb_secflavor = 0 };
    struct nfs_argop4                 op;
    struct hp_reply                   r;

    memset(&op, 0, sizeof(op));
    op.argop                                = OP_CREATE_SESSION;
    op.opcreate_session.csa_clientid        = clientid;
    op.opcreate_session.csa_flags           = CREATE_SESSION4_FLAG_PERSIST;
    op.opcreate_session.csa_cb_program      = 0x40000000;
    op.opcreate_session.csa_sequence        = (*csa_seq)++;
    op.opcreate_session.csa_fore_chan_attrs = chan;
    op.opcreate_session.csa_back_chan_attrs = chan;
    op.opcreate_session.num_csa_sec_parms   = 1;
    op.opcreate_session.csa_sec_parms       = &sec;
    r                                       = hp_compound(env, conn, NULL, &op, 1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "CREATE_SESSION failed: %u\n", r.status);
        exit(2);
    }
    memcpy(sess->id, r.sessionid, NFS4_SESSIONID_SIZE);
    sess->seq = 0;
    return r.csr_flags;
} /* hp_create_session */

static uint32_t
hp_destroy_session(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct hp_session     *sess)
{
    struct nfs_argop4 op;
    struct hp_reply   r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_DESTROY_SESSION;
    memcpy(op.opdestroy_session.dsa_sessionid, sess->id, NFS4_SESSIONID_SIZE);
    r = hp_compound(env, conn, NULL, &op, 1);
    return r.st[0];
} /* hp_destroy_session */

static uint32_t
hp_bind(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct hp_session     *sess)
{
    struct hp_reply   r;
    struct nfs_argop4 op;

    memset(&op, 0, sizeof(op));
    op.argop = OP_BIND_CONN_TO_SESSION;
    memcpy(op.opbind_conn_to_session.bctsa_sessid, sess->id,
           NFS4_SESSIONID_SIZE);
    op.opbind_conn_to_session.bctsa_dir = CDFC4_FORE;
    hp_send(env, conn, NULL, 0, &op, 1, &r);
    hp_wait(env, &r);
    return r.st[0];
} /* hp_bind */

/* A sequence-only COMPOUND on slot 0, cachethis off. */
static uint32_t
hp_sequence(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct hp_session     *sess)
{
    struct hp_reply r = hp_compound(env, conn, sess, NULL, 0);

    return r.st[0];
} /* hp_sequence */

/* SEQUENCE(cachethis) + PUTROOTFH + LOOKUP fs0 + CREATE dir <name>: a
 * non-idempotent request, so a re-execution is NFS4ERR_EXIST.  `r` outlives
 * the call. */
static void
hp_send_create(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct hp_session     *sess,
    const char            *name,
    struct hp_reply       *r)
{
    struct nfs_argop4 ops[3];

    memset(ops, 0, sizeof(ops));
    ops[0].argop                 = OP_PUTROOTFH;
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = "fs0";
    ops[1].oplookup.objname.len  = 3;
    ops[2].argop                 = OP_CREATE;
    ops[2].opcreate.objtype.type = NF4DIR;
    ops[2].opcreate.objname.data = (void *) name;
    ops[2].opcreate.objname.len  = (uint32_t) strlen(name);
    hp_send(env, conn, sess, 1, ops, 3, r);
} /* hp_send_create */

static int
hp_create_ok(const struct hp_reply *r)
{
    return r->status == NFS4_OK && r->nres == 4 && r->st[0] == NFS4_OK &&
           r->st[3] == NFS4_OK && r->cinfo_after != 0;
} /* hp_create_ok */

static void
hooks_reset(void)
{
    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 0);
    atomic_store(&chimera_nfs4_drc_test_hooks.put_fail, 0);
    atomic_store(&chimera_nfs4_drc_test_hooks.hold_deadline_ms, 0);
    atomic_store(&chimera_nfs4_drc_test_hooks.hold_decline, 0);
} /* hooks_reset */

/* ---- the reply record, read back from the store --------------------------- */

struct hp_kv {
    int      done;
    int      error;
    uint32_t len;
};

static void
hp_kv_get_done(
    enum chimera_vfs_error error_code,
    const void            *value,
    uint32_t               value_len,
    void                  *private_data)
{
    struct hp_kv *w = private_data;

    (void) value;
    w->error = (int) error_code;
    w->len   = error_code == CHIMERA_VFS_OK ? value_len : 0;
    w->done  = 1;
} /* hp_kv_get_done */

static struct chimera_vfs_thread *hp_vfs_thr;

/* Whether the store holds the reply record of `sess`, slot 0, sequence id
 * `seqid` (the id on the wire, not hp_session.seq). */
static int
hp_record_exists(
    struct mbt_env          *env,
    const struct hp_session *sess,
    uint32_t                 seqid)
{
    uint8_t      key[CHIMERA_KV_NFS_KEY_MAX];
    struct hp_kv w = { 0 };
    uint32_t     key_len;

    if (!hp_vfs_thr) {
        hp_vfs_thr = chimera_vfs_thread_init(env->evpl,
                                             chimera_server_get_vfs(env->server));
        if (!hp_vfs_thr) {
            fprintf(stderr, "cannot open a VFS thread\n");
            exit(2);
        }
    }
    key_len = nfs_kv_reply_key(key, sess->id, 0, seqid);
    chimera_vfs_get_key(hp_vfs_thr, key, key_len, hp_kv_get_done, &w);
    while (!w.done) {
        evpl_continue(env->evpl);
    }
    return w.error == CHIMERA_VFS_OK && w.len > 0;
} /* hp_record_exists */

/* Poll until the record is gone (a delete is fire-and-forget) or `ms` pass. */
static int
hp_wait_record_gone(
    struct mbt_env          *env,
    const struct hp_session *sess,
    uint32_t                 seqid,
    int                      ms)
{
    uint64_t start = now_ms();

    do {
        if (!hp_record_exists(env, sess, seqid)) {
            return 1;
        }
        hp_pump(env, 20);
    } while (now_ms() - start < (uint64_t) ms);
    return !hp_record_exists(env, sess, seqid);
} /* hp_wait_record_gone */

/* Replies are written to long after the check that sent them returns when
 * their connection is closed, so they are not on any stack. */
static struct hp_reply held_reply, retry_reply;

/* ---- the checks ----------------------------------------------------------- */

static void
check_hold_basic(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct hp_session      s;
    struct hp_reply        again, plain, early;
    uint64_t               clientid;
    uint32_t               csa_seq, flags, seq;
    long long              held0;

    printf("hold_basic: a cachethis reply is held until its record is "
           "durable\n");
    clientid = hp_exchange_id(env, a, "hp-basic", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("hold_basic", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    held0 = hp_metric(env, "persist_held");
    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 300);
    seq = s.seq;
    hp_send_create(env, a, &s, "hold_basic_dir", &held_reply);

    hp_pump(env, 100);
    expect("hold_basic", !held_reply.done,
           "no reply 100 ms into a 300 ms put");

    /* The same slot and sequence id while the reply is held. */
    hp_send_create(env, a, &s, "hold_basic_dir", &retry_reply);
    hp_wait(env, &retry_reply);
    expect("hold_basic", retry_reply.st[0] == NFS4ERR_DELAY &&
           retry_reply.status == NFS4ERR_DELAY,
           "a retransmit during the hold: COMPOUND %u, SEQUENCE %u "
           "(NFS4ERR_DELAY = %u)", retry_reply.status, retry_reply.st[0],
           NFS4ERR_DELAY);
    expect("hold_basic", !held_reply.done,
           "the held reply is still held after the DELAY");

    /* The next sequence id on the slot while the reply is held: also DELAY,
     * or it would free the bytes the held send is about to copy. */
    s.seq = seq + 1;
    hp_send(env, a, &s, 0, NULL, 0, &early);
    hp_wait(env, &early);
    expect("hold_basic", early.st[0] == NFS4ERR_DELAY &&
           early.status == NFS4ERR_DELAY,
           "seqid+1 during the hold: COMPOUND %u, SEQUENCE %u "
           "(NFS4ERR_DELAY = %u)", early.status, early.st[0], NFS4ERR_DELAY);
    s.seq = seq;
    expect("hold_basic", !held_reply.done,
           "the held reply is still held after the seqid+1 DELAY");

    hp_wait(env, &held_reply);
    expect("hold_basic", held_reply.done_ms - held_reply.sent_ms >= 280,
           "the reply arrived after %llu ms (put delay 300)",
           (unsigned long long) (held_reply.done_ms - held_reply.sent_ms));
    expect("hold_basic", hp_create_ok(&held_reply),
           "the CREATE succeeded: COMPOUND %u, %d results, CREATE %u",
           held_reply.status, held_reply.nres, held_reply.st[3]);
    expect("hold_basic", hp_metric(env, "persist_held") == held0 + 1,
           "persist_held moved by one: %lld -> %lld", held0,
           hp_metric(env, "persist_held"));

    /* Retransmit again, after the reply: the cached reply, not a re-run. */
    s.seq = seq;
    hp_send_create(env, a, &s, "hold_basic_dir", &again);
    hp_wait(env, &again);
    expect("hold_basic", hp_create_ok(&again) &&
           again.cinfo_after == held_reply.cinfo_after &&
           again.nres == held_reply.nres,
           "the retransmit replays the reply: COMPOUND %u, CREATE %u, "
           "change id %llu vs %llu", again.status, again.st[3],
           (unsigned long long) again.cinfo_after,
           (unsigned long long) held_reply.cinfo_after);
    expect("hold_basic", again.done_ms - again.sent_ms < 200,
           "the replay is not held: %llu ms",
           (unsigned long long) (again.done_ms - again.sent_ms));
    s.seq = seq + 1;

    /* A request that does not ask for its reply to be cached is not held,
     * though the put delay is still set. */
    hp_send(env, a, &s, 0, NULL, 0, &plain);
    hp_wait(env, &plain);
    expect("hold_basic", plain.st[0] == NFS4_OK &&
           plain.done_ms - plain.sent_ms < 150,
           "seqid+1 once the reply is delivered proceeds, uncached, at once: "
           "SEQUENCE %u, %llu ms",
           plain.st[0], (unsigned long long) (plain.done_ms - plain.sent_ms));

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_hold_basic */

static void
check_hold_destroy(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct evpl_rpc2_conn *b = hp_connect(env);
    struct hp_session      s1, s2;
    const char            *state = "";
    uint32_t               csa_seq, flags, st, admitted = 0;
    uint64_t               clientid, t0, t1;
    int                    rc;

    printf("hold_destroy: DESTROY_SESSION while a reply is held\n");
    clientid = hp_exchange_id(env, a, "hp-destroy", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s1);
    hp_create_session(env, b, clientid, &csa_seq, &s2);
    expect("hold_destroy", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 500);
    hp_send_create(env, a, &s1, "hold_destroy_dir", &held_reply);
    hp_pump(env, 100);
    expect("hold_destroy", !held_reply.done, "the reply is held");

    /* DESTROY_SESSION is accepted only on a connection associated with the
     * very session, so associate b with S1 first; the time measured below is
     * the destroy's. */
    st = hp_bind(env, b, &s1);
    expect("hold_destroy", st == NFS4_OK, "BIND(S1) on b: %u", st);

    t0 = now_ms();
    st = hp_destroy_session(env, b, &s1);
    t1 = now_ms();
    expect("hold_destroy", st == NFS4_OK && t1 - t0 < 250,
           "DESTROY_SESSION(S1) from another connection: %u in %llu ms "
           "(it must not wait for the hold)", st, (unsigned long long) (t1 - t0));
    expect("hold_destroy", !held_reply.done,
           "the reply is still held after the DESTROY");

    rc = chimera_nfs4_session_dump_lookup(env->server, s1.id, &state,
                                          &admitted);
    expect("hold_destroy", rc == 0 && strcmp(state, "RETIRING") == 0 &&
           admitted >= 1,
           "the session is RETIRING under the held reply: rc %d state %s "
           "admitted %u", rc, state, admitted);

    hp_wait(env, &held_reply);
    expect("hold_destroy", hp_create_ok(&held_reply) &&
           held_reply.done_ms - held_reply.sent_ms >= 450,
           "the held reply is delivered when the put completes: CREATE %u "
           "after %llu ms", held_reply.st[3],
           (unsigned long long) (held_reply.done_ms - held_reply.sent_ms));

    expect("hold_destroy", hp_wait_gone(env, &s1),
           "the session is gone once the hold is released");

    /* A retry of the held request (slot 0, the same sequence id: hp_send_create
     * does not advance s1.seq) on the old connection. */
    hp_send_create(env, a, &s1, "hold_destroy_dir", &retry_reply);
    hp_wait(env, &retry_reply);
    expect("hold_destroy", retry_reply.status == NFS4ERR_BADSESSION ||
           retry_reply.st[0] == NFS4ERR_BADSESSION,
           "a retry on the destroyed session: COMPOUND %u, SEQUENCE %u "
           "(NFS4ERR_BADSESSION = %u)", retry_reply.status, retry_reply.st[0],
           NFS4ERR_BADSESSION);

    st = hp_sequence(env, b, &s2);
    expect("hold_destroy", st == NFS4_OK, "the server still answers: %u", st);

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
} /* check_hold_destroy */

static void
check_hold_close(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct evpl_rpc2_conn *c;
    struct hp_session      s;
    struct hp_reply        again;
    uint64_t               clientid;
    uint32_t               csa_seq, flags, seq, st;

    printf("hold_close: the connection is closed while a reply is held\n");
    clientid = hp_exchange_id(env, a, "hp-close", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("hold_close", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 300);
    seq = s.seq;
    hp_send_create(env, a, &s, "hold_close_dir", &held_reply);
    hp_pump(env, 100);
    expect("hold_close", !held_reply.done, "the reply is held");

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    hp_pump(env, 500);   /* the put completes, the dropped reply is released */
    expect("hold_close", !held_reply.done || held_reply.rpc_err != 0,
           "the reply did not reach the closed connection (%s)",
           held_reply.done ? "call failed with the connection" : "no reply");

    c  = hp_connect(env);
    st = hp_bind(env, c, &s);
    expect("hold_close", st == NFS4_OK,
           "BIND_CONN_TO_SESSION on a new connection: %u", st);
    s.seq = seq;
    hp_send_create(env, c, &s, "hold_close_dir", &again);
    hp_wait(env, &again);
    expect("hold_close", hp_create_ok(&again),
           "the retransmit on the new connection replays the CREATE: "
           "COMPOUND %u, SEQUENCE %u, CREATE %u", again.status, again.st[0],
           again.st[3]);
    expect("hold_close", again.done_ms - again.sent_ms < 200,
           "the replay is not held: %llu ms",
           (unsigned long long) (again.done_ms - again.sent_ms));
    s.seq = seq + 1;
    st    = hp_sequence(env, c, &s);
    expect("hold_close", st == NFS4_OK, "the session carries on: %u", st);

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* check_hold_close */

static void
check_hold_putfail(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct hp_session      s;
    struct hp_reply        again;
    uint64_t               clientid;
    uint32_t               csa_seq, flags, seq;
    long long              failed0;

    printf("hold_putfail: the reply record cannot be written\n");
    clientid = hp_exchange_id(env, a, "hp-putfail", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("hold_putfail", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    failed0 = hp_metric(env, "persist_failed");
    atomic_store(&chimera_nfs4_drc_test_hooks.put_fail, 1);
    seq = s.seq;
    hp_send_create(env, a, &s, "hold_putfail_dir", &held_reply);
    hp_wait(env, &held_reply);
    expect("hold_putfail", hp_create_ok(&held_reply),
           "the reply is sent: COMPOUND %u, CREATE %u", held_reply.status,
           held_reply.st[3]);
    expect("hold_putfail", held_reply.done_ms - held_reply.sent_ms < 1000,
           "promptly, not at the %d ms deadline: %llu ms",
           NFS4_DRC_PERSIST_DEADLINE_MS,
           (unsigned long long) (held_reply.done_ms - held_reply.sent_ms));
    expect("hold_putfail", hp_metric(env, "persist_failed") == failed0 + 1,
           "persist_failed moved by one: %lld -> %lld", failed0,
           hp_metric(env, "persist_failed"));

    s.seq = seq;
    hp_send_create(env, a, &s, "hold_putfail_dir", &again);
    hp_wait(env, &again);
    expect("hold_putfail", hp_create_ok(&again) &&
           again.cinfo_after == held_reply.cinfo_after,
           "the retransmit replays from memory: COMPOUND %u, CREATE %u, "
           "change id %llu vs %llu", again.status, again.st[3],
           (unsigned long long) again.cinfo_after,
           (unsigned long long) held_reply.cinfo_after);

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_hold_putfail */

static void
check_hold_deadline(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct hp_session      s;
    struct hp_reply        again;
    uint64_t               clientid;
    uint32_t               csa_seq, flags, seq, st;
    long long              dl0;

    printf("hold_deadline: the put is slower than the deadline\n");
    clientid = hp_exchange_id(env, a, "hp-deadline", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("hold_deadline", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    dl0 = hp_metric(env, "persist_deadline");
    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 2000);
    atomic_store(&chimera_nfs4_drc_test_hooks.hold_deadline_ms, 300);
    seq = s.seq;
    hp_send_create(env, a, &s, "hold_deadline_dir", &held_reply);
    hp_wait(env, &held_reply);
    expect("hold_deadline", hp_create_ok(&held_reply),
           "the reply is sent: COMPOUND %u, CREATE %u", held_reply.status,
           held_reply.st[3]);
    expect("hold_deadline", held_reply.done_ms - held_reply.sent_ms >= 280 &&
           held_reply.done_ms - held_reply.sent_ms < 1500,
           "at the 300 ms deadline, not after the 2000 ms put: %llu ms",
           (unsigned long long) (held_reply.done_ms - held_reply.sent_ms));
    expect("hold_deadline", hp_metric(env, "persist_deadline") == dl0 + 1,
           "persist_deadline moved by one: %lld -> %lld", dl0,
           hp_metric(env, "persist_deadline"));

    s.seq = seq;
    hp_send_create(env, a, &s, "hold_deadline_dir", &again);
    hp_wait(env, &again);
    expect("hold_deadline", hp_create_ok(&again) &&
           again.cinfo_after == held_reply.cinfo_after,
           "the retransmit replays: COMPOUND %u, CREATE %u, change id %llu "
           "vs %llu", again.status, again.st[3],
           (unsigned long long) again.cinfo_after,
           (unsigned long long) held_reply.cinfo_after);
    s.seq = seq + 1;

    /* The put is still parked; let it land into a hold that has already sent. */
    hp_pump(env, 2000);
    st = hp_sequence(env, a, &s);
    expect("hold_deadline", st == NFS4_OK,
           "the late put is harmless, the session answers: %u", st);

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_hold_deadline */

static void
check_hold_nodelay(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct hp_session      s;
    struct hp_reply        again;
    uint64_t               clientid;
    uint32_t               csa_seq, flags, seq;
    long long              held0;

    printf("hold_nodelay: the record is written with no hooks set\n");
    clientid = hp_exchange_id(env, a, "hp-nodelay", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("hold_nodelay", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    held0 = hp_metric(env, "persist_held");
    seq   = s.seq;
    hp_send_create(env, a, &s, "hold_nodelay_dir", &held_reply);
    hp_wait(env, &held_reply);
    expect("hold_nodelay", hp_create_ok(&held_reply),
           "the reply is sent: COMPOUND %u, CREATE %u", held_reply.status,
           held_reply.st[3]);
    expect("hold_nodelay", hp_metric(env, "persist_held") == held0 + 1,
           "the reply went through the hold: persist_held %lld -> %lld", held0,
           hp_metric(env, "persist_held"));
    expect("hold_nodelay", hp_record_exists(env, &s, seq + 1),
           "the record is in the store once the reply has arrived");

    hp_send_create(env, a, &s, "hold_nodelay_dir", &again);
    hp_wait(env, &again);
    expect("hold_nodelay", hp_create_ok(&again) &&
           again.cinfo_after == held_reply.cinfo_after,
           "the retransmit replays: COMPOUND %u, CREATE %u, change id %llu vs "
           "%llu", again.status, again.st[3],
           (unsigned long long) again.cinfo_after,
           (unsigned long long) held_reply.cinfo_after);

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_hold_nodelay */

/* The dispatcher sends the reply itself when the hold is declined after the
 * reply was encoded: mode 1 takes the stored bytes back out (the session
 * stopped caching), mode 2 never stores them. */
static void
hold_decline_round(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *a,
    struct hp_session     *s,
    unsigned int           mode,
    const char            *name)
{
    struct hp_reply again;
    struct hp_reply plain;
    uint32_t        seq   = s->seq;
    long long       held0 = hp_metric(env, "persist_held");

    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 500);
    atomic_store(&chimera_nfs4_drc_test_hooks.hold_decline, mode);
    hp_send_create(env, a, s, name, &held_reply);
    hp_wait(env, &held_reply);
    expect("hold_decline", hp_create_ok(&held_reply) &&
           held_reply.done_ms - held_reply.sent_ms < 250,
           "mode %u: the reply is sent at once, not held: CREATE %u, %llu ms",
           mode, held_reply.st[3],
           (unsigned long long) (held_reply.done_ms - held_reply.sent_ms));
    expect("hold_decline", hp_metric(env, "persist_held") == held0,
           "mode %u: nothing was held: persist_held %lld -> %lld", mode, held0,
           hp_metric(env, "persist_held"));

    /* The slot ends COMPLETED: a retransmit is not replayed, and is not
     * executed again. */
    hp_send_create(env, a, s, name, &again);
    hp_wait(env, &again);
    expect("hold_decline", again.status == NFS4ERR_RETRY_UNCACHED_REP &&
           again.st[0] != NFS4ERR_RETRY_UNCACHED_REP,
           "mode %u: the retransmit is NFS4ERR_RETRY_UNCACHED_REP on the "
           "COMPOUND, never on SEQUENCE: COMPOUND %u, SEQUENCE %u (= %u)",
           mode, again.status, again.st[0], NFS4ERR_RETRY_UNCACHED_REP);
    hp_pump(env, 700);
    expect("hold_decline", !hp_record_exists(env, s, seq + 1),
           "mode %u: no record was written", mode);

    atomic_store(&chimera_nfs4_drc_test_hooks.hold_decline, 0);
    s->seq = seq + 1;
    hp_send(env, a, s, 0, NULL, 0, &plain);
    hp_wait(env, &plain);
    expect("hold_decline", plain.st[0] == NFS4_OK,
           "mode %u: the next sequence id is accepted: %u", mode, plain.st[0]);
    s->seq = seq + 2;
} /* hold_decline_round */

static void
check_hold_decline(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct hp_session      s;
    uint64_t               clientid;
    uint32_t               csa_seq, flags;

    printf("hold_decline: the hold is declined after the reply was encoded\n");
    clientid = hp_exchange_id(env, a, "hp-decline", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("hold_decline", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    hold_decline_round(env, a, &s, 1, "hold_decline_dir1");
    hold_decline_round(env, a, &s, 2, "hold_decline_dir2");

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_hold_decline */

/* The record in the store, through the three ways a reply's life can go: the
 * client advances after the put landed; after a put that landed past the
 * deadline (`persisted` must still be set then); and before it landed (the
 * put's own completion must delete it). */
static void
check_hold_record(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct hp_session      s;
    uint64_t               clientid;
    uint32_t               csa_seq, flags, seq, st;

    printf("hold_record: the reply record, read back from the store\n");
    clientid = hp_exchange_id(env, a, "hp-record", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("hold_record", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    /* 1. A put that completes before the reply is sent. */
    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 200);
    seq = s.seq;
    hp_send_create(env, a, &s, "hold_record_dir1", &held_reply);
    hp_wait(env, &held_reply);
    expect("hold_record", hp_create_ok(&held_reply) &&
           hp_record_exists(env, &s, seq + 1),
           "the record is in the store when the reply arrives");
    s.seq = seq + 1;
    st    = hp_sequence(env, a, &s);
    expect("hold_record", st == NFS4_OK &&
           hp_wait_record_gone(env, &s, seq + 1, 2000),
           "the advance (%u) deletes it", st);

    /* 2. A put that lands after the deadline: the reply goes out first, the
     * record appears later, and the advance must still delete it. */
    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 1500);
    atomic_store(&chimera_nfs4_drc_test_hooks.hold_deadline_ms, 300);
    seq = s.seq;
    hp_send_create(env, a, &s, "hold_record_dir2", &held_reply);
    hp_wait(env, &held_reply);
    expect("hold_record", hp_create_ok(&held_reply) &&
           !hp_record_exists(env, &s, seq + 1),
           "the deadline sends the reply with its record not yet written");
    hp_pump(env, 1800);
    expect("hold_record", hp_record_exists(env, &s, seq + 1),
           "the record lands after the deadline");
    s.seq = seq + 1;
    st    = hp_sequence(env, a, &s);
    expect("hold_record", st == NFS4_OK &&
           hp_wait_record_gone(env, &s, seq + 1, 2000),
           "the advance (%u) deletes the late record: persisted stayed set", st);

    /* 3. The client advances before the late put lands. */
    seq = s.seq;
    hp_send_create(env, a, &s, "hold_record_dir3", &held_reply);
    hp_wait(env, &held_reply);
    expect("hold_record", hp_create_ok(&held_reply), "the deadline reply: CREATE %u",
           held_reply.st[3]);
    s.seq = seq + 1;
    st    = hp_sequence(env, a, &s);
    expect("hold_record", st == NFS4_OK, "the advance before the put lands: %u",
           st);
    hp_pump(env, 1800);
    expect("hold_record", hp_wait_record_gone(env, &s, seq + 1, 2000),
           "the late put's own completion deleted the record");

    /* 4. The session is destroyed after the deadline, before the late put
     * lands: the slot never moves on, so only the session's state says the
     * record is orphaned. */
    {
        struct hp_session s4;
        uint32_t          flags4;

        flags4 = hp_create_session(env, a, clientid, &csa_seq, &s4);
        expect("hold_record", (flags4 & CREATE_SESSION4_FLAG_PERSIST) != 0,
               "a second persistent session: csr_flags 0x%x", flags4);
        seq = s4.seq;
        hp_send_create(env, a, &s4, "hold_record_dir4", &held_reply);
        hp_wait(env, &held_reply);
        expect("hold_record", hp_create_ok(&held_reply),
               "the deadline reply: CREATE %u", held_reply.st[3]);
        st = hp_destroy_session(env, a, &s4);
        expect("hold_record", st == NFS4_OK, "DESTROY_SESSION: %u", st);
        hp_pump(env, 1800);
        expect("hold_record", hp_wait_record_gone(env, &s4, seq + 1, 2000),
               "the late put's completion deleted the record of the destroyed "
               "session");
    }

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_hold_record */

/* The server is stopped by main() right after the check returns, with the
 * client still connected: the pass condition is a clean exit under the
 * sanitizers. */
static void
check_hold_shutdown(
    struct mbt_env *env,
    int             deadline_first)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct hp_session      s;
    uint64_t               clientid;
    uint32_t               csa_seq, flags;

    printf("hold_shutdown: the server stops with a reply %s\n",
           deadline_first ? "sent by the deadline, its write outstanding" :
           "still held");
    clientid = hp_exchange_id(env, a, "hp-shutdown", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("hold_shutdown", (flags & CREATE_SESSION4_FLAG_PERSIST) != 0,
           "the persist flag is granted: csr_flags 0x%x", flags);

    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 5000);
    if (deadline_first) {
        atomic_store(&chimera_nfs4_drc_test_hooks.hold_deadline_ms, 300);
        hp_send_create(env, a, &s, "hold_shutdown_dir", &held_reply);
        hp_wait(env, &held_reply);
        expect("hold_shutdown", hp_create_ok(&held_reply),
               "the deadline reply: CREATE %u", held_reply.st[3]);
    } else {
        hp_send_create(env, a, &s, "hold_shutdown_dir", &held_reply);
        hp_pump(env, 100);
        expect("hold_shutdown", !held_reply.done, "the reply is held");
    }
    /* No pumping: the server goes down with the hold outstanding. */
} /* check_hold_shutdown */

static void
check_drc_off(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = hp_connect(env);
    struct hp_session      s;
    struct hp_reply        again;
    uint64_t               clientid;
    uint32_t               csa_seq, flags, seq;

    printf("drc_off: server.nfs4_drc off\n");
    clientid = hp_exchange_id(env, a, "hp-off", &csa_seq);
    flags    = hp_create_session(env, a, clientid, &csa_seq, &s);
    expect("drc_off", (flags & CREATE_SESSION4_FLAG_PERSIST) == 0,
           "the persist flag is not granted: csr_flags 0x%x", flags);

    atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms, 500);
    seq = s.seq;
    hp_send_create(env, a, &s, "drc_off_dir", &held_reply);
    hp_wait(env, &held_reply);
    expect("drc_off", hp_create_ok(&held_reply) &&
           held_reply.done_ms - held_reply.sent_ms < 250,
           "a cachethis reply is not delayed by the hooks: CREATE %u, "
           "%llu ms", held_reply.st[3],
           (unsigned long long) (held_reply.done_ms - held_reply.sent_ms));

    s.seq = seq;
    hp_send_create(env, a, &s, "drc_off_dir", &again);
    hp_wait(env, &again);
    expect("drc_off", hp_create_ok(&again) &&
           again.cinfo_after == held_reply.cinfo_after,
           "the retransmit still replays from memory: CREATE %u",
           again.st[3]);
    expect("drc_off", hp_metric(env, "persist_held") <= 0,
           "nothing was held: persist_held %lld",
           hp_metric(env, "persist_held"));

    hooks_reset();
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_drc_off */

int
main(
    int    argc,
    char **argv)
{
    struct mbt_env_opts opts  = { .disable_caches = 1, .nfs4_drc = 1 };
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
                "usage: %s --check hold_basic|hold_destroy|hold_close|hold_putfail|hold_deadline|hold_nodelay|hold_decline|hold_record|hold_shutdown_held|hold_shutdown_deadline|drc_off\n",
                argv[0]);
        free(env);
        return 2;
    }
    if (strcmp(check, "drc_off") == 0) {
        opts.nfs4_drc = 0;
    }

    setvbuf(stdout, NULL, _IONBF, 0);
    mbt_watchdog_arm(60);
    mbt_env_start_opts(env, &opts);

    if (strcmp(check, "hold_basic") == 0) {
        check_hold_basic(env);
    } else if (strcmp(check, "hold_destroy") == 0) {
        check_hold_destroy(env);
    } else if (strcmp(check, "hold_close") == 0) {
        check_hold_close(env);
    } else if (strcmp(check, "hold_putfail") == 0) {
        check_hold_putfail(env);
    } else if (strcmp(check, "hold_deadline") == 0) {
        check_hold_deadline(env);
    } else if (strcmp(check, "hold_nodelay") == 0) {
        check_hold_nodelay(env);
    } else if (strcmp(check, "hold_decline") == 0) {
        check_hold_decline(env);
    } else if (strcmp(check, "hold_record") == 0) {
        check_hold_record(env);
    } else if (strcmp(check, "hold_shutdown_held") == 0) {
        check_hold_shutdown(env, 0);
    } else if (strcmp(check, "hold_shutdown_deadline") == 0) {
        check_hold_shutdown(env, 1);
    } else if (strcmp(check, "drc_off") == 0) {
        check_drc_off(env);
    } else {
        fprintf(stderr, "unknown check %s\n", check);
        mbt_env_stop(env);
        free(env);
        return 2;
    }

    if (hp_vfs_thr) {
        chimera_vfs_thread_destroy(hp_vfs_thr);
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
