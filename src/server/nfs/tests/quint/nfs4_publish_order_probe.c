// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * When a session slot becomes final, as a client sees it, against the
 * in-process server.  A reply cache entry has to be complete before any byte
 * of its reply can reach the client: a client that sends sequence id n+1 the
 * instant it sees the reply to n must never be refused with
 * NFS4ERR_SEQ_MISORDERED, and a retry of n must find the entry the original
 * left.  The server's test gate (nfs4_compound_test_gate.h) parks a COMPOUND
 * after its SEQUENCE for the checks that need the original still running.  Run
 * from a sanitizer build.
 *
 *   seq_loop           one session, one slot, sequence id n+1 sent as soon as
 *                      the reply to n arrives: with cachethis set, with it
 *                      clear, and with a reply too big for the session's
 *                      cached-reply size.  Never MISORDERED, never BADSLOT.
 *   retransmit         a retransmit of n is answered with the original results
 *                      when cachethis was set, and with
 *                      NFS4ERR_RETRY_UNCACHED_REP after the SEQUENCE result
 *                      when it was clear.  A reply too big to cache is cut
 *                      at the operation that made it so, with
 *                      NFS4ERR_REP_TOO_BIG_TO_CACHE, and that cut reply is the
 *                      one cached and replayed; the largest reply that fits is
 *                      cached whole.
 *   cache_limit_no_side_effect_on_overflow
 *                      an operation that changes state (CREATE, OPEN, WRITE) whose
 *                      worst-case result would not fit is refused and does not run;
 *                      with room it runs.
 *   cache_limit_getfh_reserve
 *                      a CREATE followed by GETFH is refused unrun when the
 *                      reply has room for the CREATE but not for the GETFH.
 *   cache_limit_backstop
 *                      an executed operation whose result outgrew its size-table
 *                      bound keeps its result and the compound runs on; the
 *                      reply is not cached, so a retransmit is answered
 *                      NFS4ERR_RETRY_UNCACHED_REP and does not run it again.
 *   cache_limit_denied_lock
 *                      a denied LOCK whose conflicting-owner string makes the
 *                      reply too big to cache is replaced by
 *                      NFS4ERR_REP_TOO_BIG_TO_CACHE; with room it is answered
 *                      NFS4ERR_DENIED with the owner.
 *   cache_limit_zero_limit
 *                      sa_cachethis on a session with a cached-reply size of 0
 *                      is refused at SEQUENCE and nothing runs.
 *   cache_limit_after_write
 *                      the same, for a reply that overflows after an operation
 *                      with a side effect: the WRITE ran once, a retransmit
 *                      with other bytes is answered from the cache and does not
 *                      write, and an operation after the overflowing one does
 *                      not run.
 *   close_retry        a WRITE is parked, its connection closed and the WRITE
 *                      released; the retry of the same slot and sequence id
 *                      over a new connection bound to the session is answered
 *                      from the slot, and the file holds one write.
 *   retry_in_progress  a retry of a slot whose WRITE is parked is answered
 *                      NFS4ERR_DELAY and does not run; after the release the
 *                      file holds one write and a later retry is replayed.
 *
 * The retry of a WRITE carries different bytes from the original, so a retry
 * that ran would show in the file.
 *
 * A session destroyed under a running COMPOUND, then retried, is covered by
 * the "admitted" check of nfs4_session_lifetime_probe.c.
 *
 * Sessions are created under SP4_NONE, so any connection may use them.
 */

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"
#include "server/nfs/nfs4_compound_test_gate.h"
#include "prometheus-c.h"

#define PB_LOOP_ROUNDS 2000
#define PB_CACHED_CAP  2048
#define PB_FILE_LEN    4096
#define PB_SMALL_READ  16
#define PB_WRITE_LEN   64
#define PB_RPC_HDR     24
#define PB_EDGE_READ   (PB_CACHED_CAP - 80 - PB_RPC_HDR)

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

struct pb_reply {
    int             done;
    int             rpc_err;
    uint32_t        status;
    int             nres;
    uint32_t        st[8];
    uint64_t        clientid;
    uint32_t        eir_seq;
    uint8_t         sessionid[NFS4_SESSIONID_SIZE];
    struct mbt_fh   fh;
    struct stateid4 open_sid;
    uint32_t        write_count;
    uint32_t        read_len;
    struct stateid4 lock_sid;
    uint32_t        denied_owner_len;
    uint8_t         read_buf[PB_FILE_LEN];
};

static void
pb_reply_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct pb_reply *r = private_data;
    uint32_t         i;
    int              k;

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
                case OP_BIND_CONN_TO_SESSION:
                    r->st[i] = op->opbind_conn_to_session.bctsr_status;
                    break;
                case OP_PUTROOTFH:
                    r->st[i] = op->opputrootfh.status;
                    break;
                case OP_PUTFH:
                    r->st[i] = op->opputfh.status;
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
                        r->open_sid = op->opopen.resok4.stateid;
                    }
                    break;
                case OP_CLOSE:
                    r->st[i] = op->opclose.status;
                    break;
                case OP_LOCK:
                    r->st[i] = op->oplock.status;
                    if (r->st[i] == NFS4_OK) {
                        r->lock_sid = op->oplock.resok4.lock_stateid;
                    } else if (r->st[i] == NFS4ERR_DENIED) {
                        r->denied_owner_len = op->oplock.denied.owner.owner.len;
                    }
                    break;
                case OP_CREATE:
                    r->st[i] = op->opcreate.status;
                    break;
                case OP_LOOKUP:
                    r->st[i] = op->oplookup.status;
                    break;
                case OP_WRITE:
                    r->st[i] = op->opwrite.status;
                    if (r->st[i] == NFS4_OK) {
                        r->write_count = op->opwrite.resok4.count;
                    }
                    break;
                case OP_READ:
                    r->st[i] = op->opread.status;
                    if (r->st[i] == NFS4_OK) {
                        uint32_t off = 0;

                        r->read_len = op->opread.resok4.data.length;
                        if (r->read_len > sizeof(r->read_buf)) {
                            r->read_len = sizeof(r->read_buf);
                        }
                        /* The reply's data iovecs carry references the
                         * caller now owns. */
                        for (k = 0; k < op->opread.resok4.data.niov; k++) {
                            const struct evpl_iovec *v =
                                &op->opread.resok4.data.iov[k];
                            uint32_t                 n = v->length;

                            if (off + n > r->read_len) {
                                n = r->read_len - off;
                            }
                            memcpy(r->read_buf + off, v->data, n);
                            off += n;
                            evpl_iovec_release(evpl, (struct evpl_iovec *) v);
                        }
                    }
                    break;
                default:
                    r->st[i] = 0;
                    break;
            } /* switch */
        }
    }
    r->done = 1;
} /* pb_reply_cb */

/* A session as the probe tracks it: its id and slot 0's sequence id. */
struct pb_session {
    uint8_t  id[NFS4_SESSIONID_SIZE];
    uint32_t seq;
};

/* Send ops on conn, preceded by SEQUENCE on `sess` unless it is NULL, at
 * sess->seq + 1, and return without waiting.  `r` must outlive the call: a
 * COMPOUND whose connection is closed may be answered, with an error, long
 * after. */
static void
pb_send(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess,
    int                    cachethis,
    struct nfs_argop4     *ops,
    int                    nops,
    struct pb_reply       *r)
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
                                            pb_reply_cb, r);
} /* pb_send */

static void
pb_wait(
    struct mbt_env  *env,
    struct pb_reply *r)
{
    while (!r->done) {
        evpl_continue(env->evpl);
    }
    if (r->rpc_err) {
        fprintf(stderr, "transport error %d\n", r->rpc_err);
        exit(2);
    }
} /* pb_wait */

/* Send, wait, and advance the session's sequence id if SEQUENCE succeeded. */
static void
pb_compound(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess,
    struct nfs_argop4     *ops,
    int                    nops,
    struct pb_reply       *r)
{
    pb_send(env, conn, sess, 0, ops, nops, r);
    pb_wait(env, r);
    if (sess && r->nres > 0 && r->st[0] == NFS4_OK) {
        sess->seq++;
    }
} /* pb_compound */

static struct evpl_rpc2_conn *
pb_connect(struct mbt_env *env)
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
} /* pb_connect */

/* ---- waiting -------------------------------------------------------------- */

struct pb_tick {
    struct evpl_timer timer;
    volatile int      ticks;
};

static void
pb_tick_cb(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    (void) evpl;
    ((struct pb_tick *) timer)->ticks++;
} /* pb_tick_cb */

/* Pump the client's event loop for `ms` milliseconds, or until the gate holds
 * `parked` COMPOUNDs when `parked` is not negative. */
static int
pb_pump(
    struct mbt_env *env,
    int             ms,
    int             parked)
{
    struct pb_tick t;
    int            met;

    t.ticks = 0;
    evpl_add_timer(env->evpl, &t.timer, pb_tick_cb, 1000);
    while (!(met = parked >= 0 &&
                 atomic_load(&chimera_nfs4_compound_test_gate.parked) == parked) &&
           t.ticks < ms) {
        evpl_continue(env->evpl);
    }
    evpl_remove_timer(env->evpl, &t.timer);
    return met;
} /* pb_pump */

/* ---- session setup -------------------------------------------------------- */

static uint64_t
pb_exchange_id(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    const char            *owner,
    uint32_t              *csa_seq)
{
    struct nfs_argop4      op;
    static struct pb_reply r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_EXCHANGE_ID;
    memset(op.opexchange_id.eia_clientowner.co_verifier, 0x5b, 8);
    op.opexchange_id.eia_clientowner.co_ownerid.data = (void *) owner;
    op.opexchange_id.eia_clientowner.co_ownerid.len  = (uint32_t) strlen(owner);
    op.opexchange_id.eia_state_protect.spa_how       = SP4_NONE;

    pb_compound(env, conn, NULL, &op, 1, &r);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "EXCHANGE_ID (%s) failed: %u\n", owner, r.status);
        exit(2);
    }
    *csa_seq = r.eir_seq;
    return r.clientid;
} /* pb_exchange_id */

/* CREATE_SESSION over conn, which binds the new session.  The cached-reply
 * size is small so that a READ of the whole file does not fit in it. */
static void
pb_create_session_cap(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    uint64_t               clientid,
    uint32_t              *csa_seq,
    struct pb_session     *sess,
    uint32_t               cached_cap)
{
    static struct channel_attrs4      chan = {
        .ca_maxrequestsize  = 1048576,
        .ca_maxresponsesize = 1048576,
        .ca_maxoperations   = 16,
        .ca_maxrequests     = 8,
    };
    static struct callback_sec_parms4 sec = { .cb_secflavor = 0 };
    static struct pb_reply            r;
    struct nfs_argop4                 op;

    chan.ca_maxresponsesize_cached = cached_cap;

    memset(&op, 0, sizeof(op));
    op.argop                                = OP_CREATE_SESSION;
    op.opcreate_session.csa_clientid        = clientid;
    op.opcreate_session.csa_flags           = 0;
    op.opcreate_session.csa_cb_program      = 0x40000000;
    op.opcreate_session.csa_sequence        = (*csa_seq)++;
    op.opcreate_session.csa_fore_chan_attrs = chan;
    op.opcreate_session.csa_back_chan_attrs = chan;
    op.opcreate_session.num_csa_sec_parms   = 1;
    op.opcreate_session.csa_sec_parms       = &sec;

    pb_compound(env, conn, NULL, &op, 1, &r);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "CREATE_SESSION failed: %u\n", r.status);
        exit(2);
    }
    memcpy(sess->id, r.sessionid, NFS4_SESSIONID_SIZE);
    sess->seq = 0;
} /* pb_create_session_cap */

static void
pb_create_session(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    uint64_t               clientid,
    uint32_t              *csa_seq,
    struct pb_session     *sess)
{
    pb_create_session_cap(env, conn, clientid, csa_seq, sess, PB_CACHED_CAP);
} /* pb_create_session */

static uint32_t
pb_bind(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess)
{
    static struct pb_reply r;
    struct nfs_argop4      op;

    memset(&op, 0, sizeof(op));
    op.argop = OP_BIND_CONN_TO_SESSION;
    memcpy(op.opbind_conn_to_session.bctsa_sessid, sess->id,
           NFS4_SESSIONID_SIZE);
    op.opbind_conn_to_session.bctsa_dir = CDFC4_FORE;
    pb_send(env, conn, NULL, 0, &op, 1, &r);
    pb_wait(env, &r);
    return r.st[0];
} /* pb_bind */

/* ---- operations ----------------------------------------------------------- */

static struct nfs_argop4
op_putfh(const struct mbt_fh *fh)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop               = OP_PUTFH;
    a.opputfh.object.data = (void *) fh->data;
    a.opputfh.object.len  = fh->len;
    return a;
} /* op_putfh */

static void
pack_be32(
    uint8_t *p,
    uint32_t v)
{
    p[0] = (uint8_t) ((v >> 24) & 0xff);
    p[1] = (uint8_t) ((v >> 16) & 0xff);
    p[2] = (uint8_t) ((v >> 8) & 0xff);
    p[3] = (uint8_t) (v & 0xff);
} /* pack_be32 */

/* OPEN(CLAIM_NULL) creating `name` with mode 0644.  The bitmap and value blob
 * are static because the argument only borrows them. */
static struct nfs_argop4
op_open_create(
    uint64_t    clientid,
    const char *owner,
    const char *name)
{
    static uint32_t   bitmap[2];
    static uint8_t    blob[4];
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop                   = OP_OPEN;
    a.opopen.share_access     = OPEN4_SHARE_ACCESS_BOTH;
    a.opopen.owner.clientid   = clientid;
    a.opopen.owner.owner.data = (void *) owner;
    a.opopen.owner.owner.len  = (uint32_t) strlen(owner);

    bitmap[0] = 0;
    bitmap[1] = 1U << (FATTR4_MODE - 32);
    pack_be32(blob, 0644);

    a.opopen.openhow.opentype                       = OPEN4_CREATE;
    a.opopen.openhow.how.mode                       = UNCHECKED4;
    a.opopen.openhow.how.createattrs.num_attrmask   = 2;
    a.opopen.openhow.how.createattrs.attrmask       = bitmap;
    a.opopen.openhow.how.createattrs.attr_vals.data = blob;
    a.opopen.openhow.how.createattrs.attr_vals.len  = 4;
    a.opopen.claim.claim                            = CLAIM_NULL;
    a.opopen.claim.file.data                        = (void *) name;
    a.opopen.claim.file.len                         = (uint32_t) strlen(name);
    return a;
} /* op_open_create */

/* WRITE of `len` bytes at offset 0 through the anonymous stateid; byte i is
 * fill + i.  The iovec struct is static (the argument only borrows it) but its
 * buffer is allocated afresh on every call: the send releases its reference. */
static struct nfs_argop4
op_write(
    struct evpl *evpl,
    uint8_t      fill,
    uint32_t     len)
{
    static struct evpl_iovec iov;
    struct nfs_argop4        a;
    uint32_t                 i;

    if (evpl_iovec_alloc(evpl, len, 4096, 1, 0, &iov) < 0) {
        fprintf(stderr, "iovec alloc failed\n");
        exit(2);
    }
    for (i = 0; i < len; i++) {
        ((uint8_t *) iov.data)[i] = (uint8_t) (fill + i);
    }
    iov.length = len;

    memset(&a, 0, sizeof(a));
    a.argop               = OP_WRITE;
    a.opwrite.offset      = 0;
    a.opwrite.stable      = FILE_SYNC4;
    a.opwrite.data.iov    = &iov;
    a.opwrite.data.niov   = 1;
    a.opwrite.data.length = len;
    return a;
} /* op_write */

static struct nfs_argop4
op_lookup(const char *name)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop                 = OP_LOOKUP;
    a.oplookup.objname.data = (void *) name;
    a.oplookup.objname.len  = (uint32_t) strlen(name);
    return a;
} /* op_lookup */

static struct nfs_argop4
op_create_dir(const char *name)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop                             = OP_CREATE;
    a.opcreate.objtype.type             = NF4DIR;
    a.opcreate.objname.data             = (void *) name;
    a.opcreate.objname.len              = (uint32_t) strlen(name);
    a.opcreate.createattrs.num_attrmask = 0;
    return a;
} /* op_create_dir */

static struct nfs_argop4
op_read(uint32_t len)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop         = OP_READ;
    a.opread.offset = 0;
    a.opread.count  = len;
    return a;
} /* op_read */

/* OPEN(CLAIM_NULL) of an existing `name`, read and write, deny none. */
static struct nfs_argop4
op_open_existing(
    uint64_t    clientid,
    const char *owner,
    const char *name)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop                   = OP_OPEN;
    a.opopen.share_access     = OPEN4_SHARE_ACCESS_BOTH;
    a.opopen.owner.clientid   = clientid;
    a.opopen.owner.owner.data = (void *) owner;
    a.opopen.owner.owner.len  = (uint32_t) strlen(owner);
    a.opopen.openhow.opentype = OPEN4_NOCREATE;
    a.opopen.claim.claim      = CLAIM_NULL;
    a.opopen.claim.file.data  = (void *) name;
    a.opopen.claim.file.len   = (uint32_t) strlen(name);
    return a;
} /* op_open_existing */

/* LOCK of the whole file for writing by a new lock owner, whose owner string is
 * `owner_len` bytes.  The argument only borrows the string. */
static struct nfs_argop4
op_lock_new(
    uint64_t               clientid,
    const struct stateid4 *open_sid,
    const void            *owner,
    uint32_t               owner_len)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop                                          = OP_LOCK;
    a.oplock.locktype                                = WRITE_LT;
    a.oplock.offset                                  = 0;
    a.oplock.length                                  = UINT64_MAX;
    a.oplock.locker.new_lock_owner                   = 1;
    a.oplock.locker.open_owner.open_seqid            = 1;
    a.oplock.locker.open_owner.open_stateid          = *open_sid;
    a.oplock.locker.open_owner.lock_seqid            = 0;
    a.oplock.locker.open_owner.lock_owner.clientid   = clientid;
    a.oplock.locker.open_owner.lock_owner.owner.data = (void *) owner;
    a.oplock.locker.open_owner.lock_owner.owner.len  = owner_len;
    return a;
} /* op_lock_new */

/* Setup, not measurement: each step is followed by a short pause so that the
 * measured traffic starts from a settled slot.  Complete the client's reclaim,
 * create `name` in the export, write `len` bytes into it (byte i is fill + i),
 * close it, and return its handle. */
static struct mbt_fh
pb_make_file(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess,
    uint64_t               clientid,
    const char            *name,
    uint8_t                fill,
    uint32_t               len)
{
    static struct pb_reply r;
    struct nfs_argop4      ops[4];
    struct mbt_fh          fh;
    struct stateid4        sid;

    /* An OPEN is refused while the client has not completed its reclaim. */
    memset(&ops[0], 0, sizeof(ops[0]));
    ops[0].argop                         = OP_RECLAIM_COMPLETE;
    ops[0].opreclaim_complete.rca_one_fs = 0;
    pb_compound(env, conn, sess, ops, 1, &r);
    pb_pump(env, 20, -1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "RECLAIM_COMPLETE failed: %u\n", r.status);
        exit(2);
    }

    memset(&ops[0], 0, sizeof(ops[0]));
    ops[0].argop = OP_PUTROOTFH;
    memset(&ops[1], 0, sizeof(ops[1]));
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = "fs0";
    ops[1].oplookup.objname.len  = 3;
    ops[2]                       = op_open_create(clientid, name, name);
    memset(&ops[3], 0, sizeof(ops[3]));
    ops[3].argop = OP_GETFH;
    pb_compound(env, conn, sess, ops, 4, &r);
    pb_pump(env, 20, -1);
    if (r.status != NFS4_OK || !r.fh.has) {
        fprintf(stderr, "create %s failed: %u\n", name, r.status);
        exit(2);
    }
    fh  = r.fh;
    sid = r.open_sid;

    ops[0] = op_putfh(&fh);
    ops[1] = op_write(env->evpl, fill, len);
    memset(&ops[2], 0, sizeof(ops[2]));
    ops[2].argop                = OP_CLOSE;
    ops[2].opclose.open_stateid = sid;
    /* The write goes through the open stateid's file with the anonymous
     * stateid, then the open is closed. */
    pb_compound(env, conn, sess, ops, 3, &r);
    pb_pump(env, 20, -1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "fill %s failed: %u (WRITE %u)\n", name, r.status,
                r.st[2]);
        exit(2);
    }
    return fh;
} /* pb_make_file */

/* ---- the checks ----------------------------------------------------------- */

/* Parked replies are written to long after the check that sent them returns
 * when their connection is closed, so they are not on any stack. */
static struct pb_reply parked_reply;
static struct pb_reply retry_reply;
static struct pb_reply scratch_reply;

static const char *
pb_status_name(uint32_t st)
{
    switch (st) {
        case NFS4_OK:
            return "NFS4_OK";
        case NFS4ERR_SEQ_MISORDERED:
            return "NFS4ERR_SEQ_MISORDERED";
        case NFS4ERR_BADSLOT:
            return "NFS4ERR_BADSLOT";
        case NFS4ERR_DELAY:
            return "NFS4ERR_DELAY";
        case NFS4ERR_RETRY_UNCACHED_REP:
            return "NFS4ERR_RETRY_UNCACHED_REP";
        case NFS4ERR_REP_TOO_BIG_TO_CACHE:
            return "NFS4ERR_REP_TOO_BIG_TO_CACHE";
        case NFS4ERR_BADSESSION:
            return "NFS4ERR_BADSESSION";
        default:
            return "other";
    } /* switch */
} /* pb_status_name */

/* PB_LOOP_ROUNDS COMPOUNDs on one slot, each sent the instant the previous
 * reply arrives.  A MISORDERED answer is counted and the same sequence id is
 * sent again (a bounded number of times).  With overcap set the reply is
 * expected to be cut at the READ with NFS4ERR_REP_TOO_BIG_TO_CACHE, and that
 * cut reply is checked; otherwise the READ must succeed in full. */
static void
loop_phase(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess,
    const struct mbt_fh   *fh,
    int                    cachethis,
    uint32_t               readlen,
    int                    overcap,
    const char            *label)
{
    int      i, tries, misordered = 0, badslot = 0, other = 0, first = -1;
    uint32_t first_st = 0;

    for (i = 0; i < PB_LOOP_ROUNDS; i++) {
        struct nfs_argop4 ops[2];

        for (tries = 0; tries < 50; tries++) {
            ops[0] = op_putfh(fh);
            ops[1] = op_read(readlen);
            pb_send(env, conn, sess, cachethis, ops, 2, &scratch_reply);
            pb_wait(env, &scratch_reply);
            if (scratch_reply.st[0] == NFS4_OK) {
                break;
            }
            if (first < 0) {
                first    = i;
                first_st = scratch_reply.st[0];
            }
            if (scratch_reply.st[0] == NFS4ERR_SEQ_MISORDERED) {
                misordered++;
            } else if (scratch_reply.st[0] == NFS4ERR_BADSLOT) {
                badslot++;
            } else {
                other++;
                break;
            }
        }
        if (scratch_reply.st[0] != NFS4_OK) {
            break;
        }
        sess->seq++;
        /* A reply over the cache size is cut at the READ and says so; that
         * is the answer, not a failure. */
        if (overcap) {
            if (scratch_reply.status != NFS4ERR_REP_TOO_BIG_TO_CACHE ||
                scratch_reply.st[1] != NFS4_OK ||
                scratch_reply.st[2] != NFS4ERR_REP_TOO_BIG_TO_CACHE) {
                other++;
                break;
            }
        } else if (scratch_reply.status != NFS4_OK ||
                   scratch_reply.st[1] != NFS4_OK ||
                   scratch_reply.read_len != readlen) {
            other++;
            break;
        }
    }
    expect(label, misordered == 0 && badslot == 0 && other == 0 &&
           i == PB_LOOP_ROUNDS,
           "%d rounds, %d NFS4ERR_SEQ_MISORDERED, %d NFS4ERR_BADSLOT, %d other"
           "%s%s", i, misordered, badslot, other,
           first >= 0 ? ", first failure: " : "",
           first >= 0 ? pb_status_name(first_st) : "");
    if (first >= 0) {
        printf("    first failing SEQUENCE status %u (%s) at round %d\n",
               first_st, pb_status_name(first_st), first);
    }
} /* loop_phase */

static void
check_seq_loop(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct pb_session      s1;
    struct mbt_fh          fh;
    uint64_t               clientid;
    uint32_t               csa_seq;

    printf("seq_loop: sequence id n+1 sent as soon as the reply to n arrives, "
           "%d rounds per phase\n", PB_LOOP_ROUNDS);
    clientid = pb_exchange_id(env, a, "pb-seq-loop", &csa_seq);
    pb_create_session(env, a, clientid, &csa_seq, &s1);
    fh = pb_make_file(env, a, &s1, clientid, "pb-seq-loop-file", 'A',
                      PB_FILE_LEN);

    loop_phase(env, a, &s1, &fh, 1, PB_SMALL_READ, 0,
               "cachethis set");
    loop_phase(env, a, &s1, &fh, 0, PB_SMALL_READ, 0, "cachethis clear");
    loop_phase(env, a, &s1, &fh, 1, PB_FILE_LEN, 1,
               "reply over the cache size");
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_seq_loop */

/* The decoded results of two replies to the same request are the same. */
static int
same_results(
    const struct pb_reply *x,
    const struct pb_reply *y)
{
    int i;

    if (x->status != y->status || x->nres != y->nres ||
        x->read_len != y->read_len || x->write_count != y->write_count ||
        memcmp(x->read_buf, y->read_buf, x->read_len) != 0) {
        return 0;
    }
    for (i = 0; i < x->nres && i < 8; i++) {
        if (x->st[i] != y->st[i]) {
            return 0;
        }
    }
    return 1;
} /* same_results */

/* What a retransmit of a COMPOUND whose original was answered is answered with:
 * RT_UNCACHED  NFS4ERR_RETRY_UNCACHED_REP after the SEQUENCE result
 * RT_CACHED    the original results
 * RT_TOO_BIG   the original results, which end in NFS4ERR_REP_TOO_BIG_TO_CACHE
 *              on the READ */
enum rt_answer {
    RT_UNCACHED,
    RT_CACHED,
    RT_TOO_BIG
};

static void
retransmit_case(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess,
    const struct mbt_fh   *fh,
    int                    cachethis,
    uint32_t               readlen,
    enum rt_answer         answer,
    const char            *label)
{
    static struct pb_reply first;
    struct nfs_argop4      ops[2];
    uint32_t               seq0 = sess->seq;

    ops[0] = op_putfh(fh);
    ops[1] = op_read(readlen);
    pb_send(env, conn, sess, cachethis, ops, 2, &first);
    pb_wait(env, &first);
    if (answer == RT_TOO_BIG) {
        expect(label, first.status == NFS4ERR_REP_TOO_BIG_TO_CACHE &&
               first.nres == 3 && first.st[0] == NFS4_OK &&
               first.st[1] == NFS4_OK &&
               first.st[2] == NFS4ERR_REP_TOO_BIG_TO_CACHE,
               "the original: %u (%s), SEQUENCE %u, READ %u (%s)",
               first.status, pb_status_name(first.status), first.st[0],
               first.st[2], pb_status_name(first.st[2]));
    } else {
        expect(label, first.status == NFS4_OK && first.nres == 3 &&
               first.st[0] == NFS4_OK && first.st[2] == NFS4_OK &&
               first.read_len == readlen,
               "the original: %u, SEQUENCE %u, READ %u bytes", first.status,
               first.st[0], first.read_len);
    }

    /* The same slot and sequence id, same operations. */
    ops[0] = op_putfh(fh);
    ops[1] = op_read(readlen);
    pb_send(env, conn, sess, cachethis, ops, 2, &retry_reply);
    pb_wait(env, &retry_reply);
    if (answer != RT_UNCACHED) {
        expect(label, same_results(&first, &retry_reply),
               "the retransmit: %u (%s), SEQUENCE %u, READ %u (%s) %u bytes, "
               "the original results", retry_reply.status,
               pb_status_name(retry_reply.status), retry_reply.st[0],
               retry_reply.st[2], pb_status_name(retry_reply.st[2]),
               retry_reply.read_len);
    } else {
        expect(label, retry_reply.status == NFS4ERR_RETRY_UNCACHED_REP &&
               retry_reply.nres == 2 && retry_reply.st[0] == NFS4_OK &&
               retry_reply.st[1] == NFS4ERR_RETRY_UNCACHED_REP,
               "the retransmit: %u (%s), SEQUENCE %u, next op %u (%s)",
               retry_reply.status, pb_status_name(retry_reply.status),
               retry_reply.st[0], retry_reply.st[1],
               pb_status_name(retry_reply.st[1]));
    }
    sess->seq = seq0 + 1;
} /* retransmit_case */

static void
check_retransmit(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct pb_session      s1;
    struct mbt_fh          fh;
    uint64_t               clientid;
    uint32_t               csa_seq;

    printf("retransmit: retransmit of n after its reply\n");
    clientid = pb_exchange_id(env, a, "pb-retransmit", &csa_seq);
    pb_create_session(env, a, clientid, &csa_seq, &s1);
    fh = pb_make_file(env, a, &s1, clientid, "pb-retransmit-file", 'A',
                      PB_FILE_LEN);

    retransmit_case(env, a, &s1, &fh, 1, PB_SMALL_READ, RT_CACHED,
                    "cachethis set");
    retransmit_case(env, a, &s1, &fh, 0, PB_SMALL_READ, RT_UNCACHED,
                    "cachethis clear");
    retransmit_case(env, a, &s1, &fh, 1, PB_FILE_LEN, RT_TOO_BIG,
                    "reply over the cache size");
    /* The reply is the encoded COMPOUND4res, 12 bytes of status, empty tag and
     * result count, SEQUENCE 44, PUTFH 8, and READ 16 + data padded to four,
     * plus the 24-byte RPC reply header.  PB_EDGE_READ makes it exactly
     * PB_CACHED_CAP; one byte more pads to four more. */
    retransmit_case(env, a, &s1, &fh, 1, PB_EDGE_READ, RT_CACHED,
                    "largest reply that fits");
    retransmit_case(env, a, &s1, &fh, 1, PB_EDGE_READ + 1, RT_TOO_BIG,
                    "one byte more");
    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
} /* check_retransmit */

/* The file reads back as the original's bytes, not the fill and not the
 * retry's. */
static void
expect_one_write(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess,
    const struct mbt_fh   *fh,
    const char            *label)
{
    static struct pb_reply r;
    struct nfs_argop4      ops[2];
    uint32_t               i;
    int                    ok = 1;

    ops[0] = op_putfh(fh);
    ops[1] = op_read(PB_FILE_LEN);
    pb_compound(env, conn, sess, ops, 2, &r);
    for (i = 0; i < r.read_len; i++) {
        if (r.read_buf[i] != (uint8_t) ('A' + i)) {
            ok = 0;
        }
    }
    expect(label, r.status == NFS4_OK && r.read_len == PB_WRITE_LEN && ok,
           "the file holds %u bytes, %s the original's", r.read_len,
           ok ? "all" : "not all");
} /* expect_one_write */

/* One pass over the first PB_WRITE_LEN bytes of the file: byte i is fill + i,
 * and the rest is still the original fill of pb_make_file. */
static void
expect_file_prefix(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess,
    const struct mbt_fh   *fh,
    uint8_t                fill,
    const char            *label)
{
    static struct pb_reply r;
    struct nfs_argop4      ops[2];
    uint32_t               i;
    int                    ok = 1;

    ops[0] = op_putfh(fh);
    ops[1] = op_read(PB_WRITE_LEN + 16);
    pb_compound(env, conn, sess, ops, 2, &r);
    for (i = 0; i < r.read_len; i++) {
        uint8_t want = i < PB_WRITE_LEN ? (uint8_t) (fill + i) :
            (uint8_t) ('A' + i);

        if (r.read_buf[i] != want) {
            ok = 0;
        }
    }
    expect(label, r.status == NFS4_OK && r.read_len == PB_WRITE_LEN + 16 && ok,
           "the file holds %u bytes, %s as the one write left them",
           r.read_len, ok ? "all" : "not all");
} /* expect_file_prefix */

static void
check_cache_limit_after_write(struct mbt_env *env)
{
    static struct pb_reply first;
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct evpl_rpc2_conn *c = pb_connect(env);
    struct pb_session      s1, s2;
    struct nfs_argop4      ops[4];
    struct mbt_fh          fh;
    uint64_t               clientid;
    uint32_t               csa_seq, seq0;
    const char            *tag = "cache_limit_after_write";

    printf("cache_limit_after_write: WRITE, then a READ that overflows the "
           "cached-reply size\n");
    clientid = pb_exchange_id(env, a, tag, &csa_seq);
    pb_create_session(env, a, clientid, &csa_seq, &s1);
    pb_create_session(env, c, clientid, &csa_seq, &s2);
    fh = pb_make_file(env, c, &s2, clientid, tag, 'A', PB_FILE_LEN);

    /* SEQUENCE PUTFH WRITE PUTFH READ, the READ over the cache size. */
    seq0   = s1.seq;
    ops[0] = op_putfh(&fh);
    ops[1] = op_write(env->evpl, 'a', PB_WRITE_LEN);
    ops[2] = op_putfh(&fh);
    ops[3] = op_read(PB_FILE_LEN);
    pb_send(env, a, &s1, 1, ops, 4, &first);
    pb_wait(env, &first);
    expect(tag, first.status == NFS4ERR_REP_TOO_BIG_TO_CACHE &&
           first.nres == 5 && first.st[0] == NFS4_OK && first.st[1] == NFS4_OK &&
           first.st[2] == NFS4_OK && first.write_count == PB_WRITE_LEN &&
           first.st[3] == NFS4_OK &&
           first.st[4] == NFS4ERR_REP_TOO_BIG_TO_CACHE,
           "the original: %u (%s), %d results, WRITE %u count %u, READ %u (%s)",
           first.status, pb_status_name(first.status), first.nres, first.st[2],
           first.write_count, first.st[4], pb_status_name(first.st[4]));

    /* The same slot and sequence id with other bytes: answered from the cache,
     * not run. */
    s1.seq = seq0;
    ops[0] = op_putfh(&fh);
    ops[1] = op_write(env->evpl, 'k', PB_WRITE_LEN);
    ops[2] = op_putfh(&fh);
    ops[3] = op_read(PB_FILE_LEN);
    pb_send(env, a, &s1, 1, ops, 4, &retry_reply);
    pb_wait(env, &retry_reply);
    expect(tag, same_results(&first, &retry_reply) &&
           retry_reply.st[4] == NFS4ERR_REP_TOO_BIG_TO_CACHE,
           "the retransmit: %u (%s), %d results, READ %u (%s), the original "
           "results", retry_reply.status, pb_status_name(retry_reply.status),
           retry_reply.nres, retry_reply.st[4],
           pb_status_name(retry_reply.st[4]));
    s1.seq = seq0 + 1;
    expect_file_prefix(env, c, &s2, &fh, 'a', tag);

    /* An operation after the one that overflows does not run: SEQUENCE PUTFH
     * READ WRITE.  Its result is absent and the file is as it was. */
    seq0   = s1.seq;
    ops[0] = op_putfh(&fh);
    ops[1] = op_read(PB_FILE_LEN);
    ops[2] = op_write(env->evpl, 'q', PB_WRITE_LEN);
    pb_send(env, a, &s1, 1, ops, 3, &first);
    pb_wait(env, &first);
    expect(tag, first.status == NFS4ERR_REP_TOO_BIG_TO_CACHE &&
           first.nres == 3 && first.st[1] == NFS4_OK &&
           first.st[2] == NFS4ERR_REP_TOO_BIG_TO_CACHE,
           "the original: %u (%s), %d results, READ %u (%s), the WRITE after "
           "it has no result", first.status, pb_status_name(first.status),
           first.nres, first.st[2], pb_status_name(first.st[2]));
    s1.seq = seq0;
    ops[0] = op_putfh(&fh);
    ops[1] = op_read(PB_FILE_LEN);
    ops[2] = op_write(env->evpl, 'q', PB_WRITE_LEN);
    pb_send(env, a, &s1, 1, ops, 3, &retry_reply);
    pb_wait(env, &retry_reply);
    expect(tag, same_results(&first, &retry_reply),
           "the retransmit: %u (%s), %d results, the original results",
           retry_reply.status, pb_status_name(retry_reply.status),
           retry_reply.nres);
    s1.seq = seq0 + 1;
    expect_file_prefix(env, c, &s2, &fh, 'a', tag);

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* check_cache_limit_after_write */

/* The export's root directory, as a handle. */
static struct mbt_fh
pb_dir_fh(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess)
{
    static struct pb_reply r;
    struct nfs_argop4      ops[3];

    memset(ops, 0, sizeof(ops));
    ops[0].argop                 = OP_PUTROOTFH;
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = "fs0";
    ops[1].oplookup.objname.len  = 3;
    ops[2].argop                 = OP_GETFH;
    pb_compound(env, conn, sess, ops, 3, &r);
    if (r.status != NFS4_OK || !r.fh.has) {
        fprintf(stderr, "no handle for the export: %u\n", r.status);
        exit(2);
    }
    return r.fh;
} /* pb_dir_fh */

enum se_kind {
    SE_CREATE,
    SE_OPEN,
    SE_WRITE
};

/* SEQUENCE(cachethis) PUTFH(file) READ(readlen) PUTFH(target) OP, where OP
 * changes state.  With a READ large enough that the reply before OP leaves room
 * for OP's result but not for the most it can be (a WRITE's result is always
 * its bound, so for WRITE the reply simply does not fit), OP is refused unrun with
 * NFS4ERR_REP_TOO_BIG_TO_CACHE and the reply, cut there, is what a retransmit
 * gets; with a smaller READ OP runs. */
static void
side_effect_round(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *a,
    struct evpl_rpc2_conn *c,
    struct pb_session     *s1,
    struct pb_session     *s2,
    uint64_t               clientid,
    const struct mbt_fh   *file,
    const struct mbt_fh   *dir,
    enum se_kind           kind,
    uint32_t               readlen,
    int                    refused,
    const char            *name,
    const char            *tag)
{
    static struct pb_reply first;
    struct nfs_argop4      ops[4];
    uint32_t               seq0 = s1->seq;
    int                    pass;

    for (pass = 0; pass < (refused ? 2 : 1); pass++) {
        struct pb_reply *r = pass == 0 ? &first : &retry_reply;

        s1->seq = seq0;
        ops[0]  = op_putfh(file);
        ops[1]  = op_read(readlen);
        ops[2]  = op_putfh(kind == SE_WRITE ? file : dir);
        if (kind == SE_CREATE) {
            ops[3] = op_create_dir(name);
        } else if (kind == SE_OPEN) {
            ops[3] = op_open_create(clientid, name, name);
        } else {
            /* The retransmit carries other bytes: a retransmit that ran
             * would show. */
            ops[3] = op_write(env->evpl, pass == 0 ? 'w' : 'z', PB_WRITE_LEN);
        }
        pb_send(env, a, s1, 1, ops, 4, r);
        pb_wait(env, r);

        if (refused) {
            expect(tag, r->status == NFS4ERR_REP_TOO_BIG_TO_CACHE &&
                   r->nres == 5 && r->st[0] == NFS4_OK && r->st[2] == NFS4_OK &&
                   r->read_len == readlen && r->st[3] == NFS4_OK &&
                   r->st[4] == NFS4ERR_REP_TOO_BIG_TO_CACHE,
                   "%s: %u (%s), %d results, READ %u bytes, the operation %u "
                   "(%s)", pass == 0 ? "the original" : "the retransmit",
                   r->status, pb_status_name(r->status), r->nres, r->read_len,
                   r->st[4], pb_status_name(r->st[4]));
        } else {
            expect(tag, r->status == NFS4_OK && r->nres == 5 &&
                   r->st[4] == NFS4_OK,
                   "control, READ %u: %u (%s), %d results, the operation %u "
                   "(%s)", readlen, r->status, pb_status_name(r->status),
                   r->nres, r->st[4], pb_status_name(r->st[4]));
        }
    }
    if (refused) {
        expect(tag, same_results(&first, &retry_reply),
               "the retransmit is the original's reply");
    }
    s1->seq = seq0 + 1;

    if (kind == SE_WRITE) {
        expect_file_prefix(env, c, s2, file, refused ? 'A' : 'w', tag);
    } else {
        static struct pb_reply l;

        ops[0] = op_putfh(dir);
        ops[1] = op_lookup(name);
        pb_compound(env, c, s2, ops, 2, &l);
        expect(tag, l.nres == 3 && l.st[2] == (refused ? NFS4ERR_NOENT : NFS4_OK),
               "LOOKUP afterwards: %u, the object %s", l.st[2],
               refused ? "was not created" : "exists");
    }
} /* side_effect_round */

static void
check_cache_limit_no_side_effect_on_overflow(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct evpl_rpc2_conn *c = pb_connect(env);
    struct pb_session      s1, s2;
    struct mbt_fh          file, dir;
    uint64_t               clientid;
    uint32_t               csa_seq;
    const char            *tag = "cache_limit_no_side_effect_on_overflow";

    printf("cache_limit_no_side_effect_on_overflow: an operation that changes "
           "state is refused, not run, when its result might not fit\n");
    clientid = pb_exchange_id(env, a, tag, &csa_seq);
    pb_create_session(env, a, clientid, &csa_seq, &s1);
    pb_create_session(env, c, clientid, &csa_seq, &s2);
    file = pb_make_file(env, c, &s2, clientid, tag, 'A', PB_FILE_LEN);
    dir  = pb_dir_fh(env, c, &s2);

    /* The reply before the operation is 88 bytes and the READ data, with the 24
     * bytes of RPC header; CREATE's bound is 44 and its result 32 here (no
     * attributes are asked for, so the attrset is empty), OPEN's bound 80 and
     * its result at most that (delegations are off in this configuration, so
     * the decline for a delegation that would not fit is not reached here),
     * WRITE's both 24.  Each control sits 4 bytes under its edge, so a check
     * that refuses earlier than the bound says would show. */
    side_effect_round(env, a, c, &s1, &s2, clientid, &file, &dir, SE_CREATE,
                      1892, 0, "se-dir-control", tag);
    side_effect_round(env, a, c, &s1, &s2, clientid, &file, &dir, SE_CREATE,
                      1896, 1, "se-dir", tag);
    side_effect_round(env, a, c, &s1, &s2, clientid, &file, &dir, SE_OPEN,
                      1856, 0, "se-open-control", tag);
    side_effect_round(env, a, c, &s1, &s2, clientid, &file, &dir, SE_OPEN,
                      1860, 1, "se-open", tag);
    side_effect_round(env, a, c, &s1, &s2, clientid, &file, &dir, SE_WRITE,
                      1916, 1, "se-write", tag);
    side_effect_round(env, a, c, &s1, &s2, clientid, &file, &dir, SE_WRITE,
                      1912, 0, "se-write-control", tag);

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* check_cache_limit_no_side_effect_on_overflow */

/* One sample of chimera_nfs4_replay_cache{op="<op>"}; -1 when it is not there. */
static long long
pb_replay_metric(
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
} /* pb_replay_metric */

/* A state-changing result that turns out larger than the bound the size table
 * gave it.  The result of an executed operation is never replaced by an error,
 * so the whole reply is sent, the rest of the compound runs, and the reply is
 * not cached because it is over the session's cached-reply size.  A retransmit
 * is answered NFS4ERR_RETRY_UNCACHED_REP and does not run the CREATE again.
 * CREATE's bound is set to 4 through the test hook so the pre-dispatch check
 * lets it run; its result is 32. */
static void
check_cache_limit_backstop(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct evpl_rpc2_conn *c = pb_connect(env);
    struct pb_session      s1, s2;
    struct mbt_fh          file, dir;
    uint64_t               clientid;
    uint32_t               csa_seq, seq0;
    const char            *tag = "cache_limit_backstop";
    static struct pb_reply first, again, l;
    struct nfs_argop4      ops[5];
    int                    pass;
    long long              demoted0, uncached0;

    printf("cache_limit_backstop: an executed operation whose result outgrew "
           "its bound keeps its result; the reply is not cached\n");
    clientid = pb_exchange_id(env, a, tag, &csa_seq);
    pb_create_session(env, a, clientid, &csa_seq, &s1);
    pb_create_session(env, c, clientid, &csa_seq, &s2);
    file = pb_make_file(env, c, &s2, clientid, tag, 'A', PB_FILE_LEN);
    dir  = pb_dir_fh(env, c, &s2);

    atomic_store(&chimera_nfs4_reply_bound_test_hook.override_len, 4);
    atomic_store(&chimera_nfs4_reply_bound_test_hook.override_op, OP_CREATE);
    atomic_store(&chimera_nfs4_reply_bound_test_hook.expect_backstop, 1);
    atomic_store(&chimera_nfs4_reply_bound_test_hook.backstop_hits, 0);
    demoted0  = pb_replay_metric(env, "demoted");
    uncached0 = pb_replay_metric(env, "retry_uncached");

    seq0 = s1.seq;
    for (pass = 0; pass < 2; pass++) {
        struct pb_reply *r = pass == 0 ? &first : &again;

        s1.seq = seq0;
        ops[0] = op_putfh(&file);
        ops[1] = op_read(1932);
        ops[2] = op_putfh(&dir);
        ops[3] = op_create_dir("bs-dir");
        ops[4] = op_putfh(&dir);
        pb_send(env, a, &s1, 1, ops, 5, r);
        pb_wait(env, r);

        if (pass == 0) {
            expect(tag, r->status == NFS4_OK && r->nres == 6 &&
                   r->st[4] == NFS4_OK && r->st[5] == NFS4_OK &&
                   r->read_len == 1932,
                   "the original: %u (%s), %d results, READ %u bytes, the "
                   "CREATE %u (%s), the PUTFH after it %u",
                   r->status, pb_status_name(r->status), r->nres, r->read_len,
                   r->st[4], pb_status_name(r->st[4]), r->st[5]);
        } else {
            expect(tag, r->status == NFS4ERR_RETRY_UNCACHED_REP &&
                   r->nres == 2 && r->st[0] == NFS4_OK &&
                   r->st[1] == NFS4ERR_RETRY_UNCACHED_REP,
                   "the retransmit: %u (%s), %d results, the one after "
                   "SEQUENCE %u (%s)", r->status, pb_status_name(r->status),
                   r->nres, r->st[1], pb_status_name(r->st[1]));
        }
    }
    expect(tag, atomic_load(&chimera_nfs4_reply_bound_test_hook.backstop_hits) == 1,
           "the backstop was reached once (%d)",
           atomic_load(&chimera_nfs4_reply_bound_test_hook.backstop_hits));
    expect(tag, demoted0 >= 0 &&
           pb_replay_metric(env, "demoted") == demoted0 + 1,
           "the reply that was not cached was counted as demoted once "
           "(%lld -> %lld)", demoted0, pb_replay_metric(env, "demoted"));
    expect(tag, uncached0 >= 0 &&
           pb_replay_metric(env, "retry_uncached") == uncached0 + 1,
           "the retransmit was counted as an uncached retry once "
           "(%lld -> %lld)", uncached0, pb_replay_metric(env, "retry_uncached"));
    s1.seq = seq0 + 1;

    atomic_store(&chimera_nfs4_reply_bound_test_hook.override_op, 0);
    atomic_store(&chimera_nfs4_reply_bound_test_hook.expect_backstop, 0);

    ops[0] = op_putfh(&dir);
    ops[1] = op_lookup("bs-dir");
    pb_compound(env, c, &s2, ops, 2, &l);
    expect(tag, l.nres == 3 && l.st[2] == NFS4_OK,
           "LOOKUP afterwards: %u, the object exists", l.st[2]);

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* check_cache_limit_backstop */

/* RFC 8881 2.10.6.4: a CREATE followed by the GETFH the client must send is
 * refused before it runs when the reply has room for the CREATE but not for the
 * GETFH after it.  With the same READ and no GETFH the CREATE runs (see
 * cache_limit_no_side_effect_on_overflow); with a smaller READ both run. */
static void
check_cache_limit_getfh_reserve(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct evpl_rpc2_conn *c = pb_connect(env);
    struct pb_session      s1, s2;
    struct mbt_fh          file, dir;
    uint64_t               clientid;
    uint32_t               csa_seq, seq0;
    const char            *tag = "cache_limit_getfh_reserve";
    static struct pb_reply r, l;
    struct nfs_argop4      ops[5];

    printf("cache_limit_getfh_reserve: a CREATE is refused unrun when the "
           "GETFH after it would not fit\n");
    clientid = pb_exchange_id(env, a, tag, &csa_seq);
    pb_create_session(env, a, clientid, &csa_seq, &s1);
    pb_create_session(env, c, clientid, &csa_seq, &s2);
    file = pb_make_file(env, c, &s2, clientid, tag, 'A', PB_FILE_LEN);
    dir  = pb_dir_fh(env, c, &s2);

    seq0 = s1.seq;

    /* READ 1860: 88 + 24 + 1860 + 44 fits, with the 88 the GETFH reserves it
     * does not. */
    ops[0] = op_putfh(&file);
    ops[1] = op_read(1860);
    ops[2] = op_putfh(&dir);
    ops[3] = op_create_dir("gr-refused");
    memset(&ops[4], 0, sizeof(ops[4]));
    ops[4].argop = OP_GETFH;
    pb_send(env, a, &s1, 1, ops, 5, &r);
    pb_wait(env, &r);
    expect(tag, r.status == NFS4ERR_REP_TOO_BIG_TO_CACHE && r.nres == 5 &&
           r.st[3] == NFS4_OK && r.st[4] == NFS4ERR_REP_TOO_BIG_TO_CACHE,
           "READ 1860, CREATE, GETFH: %u (%s), %d results, the CREATE %u (%s)",
           r.status, pb_status_name(r.status), r.nres, r.st[4],
           pb_status_name(r.st[4]));
    s1.seq = seq0 + 1;

    ops[0] = op_putfh(&dir);
    ops[1] = op_lookup("gr-refused");
    pb_compound(env, c, &s2, ops, 2, &l);
    expect(tag, l.nres == 3 && l.st[2] == NFS4ERR_NOENT,
           "LOOKUP afterwards: %u, the directory was not created", l.st[2]);

    /* The same READ and CREATE with no GETFH after it: the reserve is taken
     * only when a GETFH follows, so this one runs. */
    ops[0] = op_putfh(&file);
    ops[1] = op_read(1860);
    ops[2] = op_putfh(&dir);
    ops[3] = op_create_dir("gr-nogetfh");
    pb_send(env, a, &s1, 1, ops, 4, &r);
    pb_wait(env, &r);
    expect(tag, r.status == NFS4_OK && r.nres == 5 && r.st[4] == NFS4_OK,
           "READ 1860, CREATE, no GETFH: %u (%s), %d results, CREATE %u (%s)",
           r.status, pb_status_name(r.status), r.nres, r.st[4],
           pb_status_name(r.st[4]));
    s1.seq++;

    ops[0] = op_putfh(&file);
    ops[1] = op_read(1804);
    ops[2] = op_putfh(&dir);
    ops[3] = op_create_dir("gr-control");
    memset(&ops[4], 0, sizeof(ops[4]));
    ops[4].argop = OP_GETFH;
    pb_send(env, a, &s1, 1, ops, 5, &r);
    pb_wait(env, &r);
    expect(tag, r.status == NFS4_OK && r.nres == 6 && r.st[4] == NFS4_OK &&
           r.st[5] == NFS4_OK,
           "control, READ 1804: %u (%s), %d results, CREATE %u, GETFH %u",
           r.status, pb_status_name(r.status), r.nres, r.st[4], r.st[5]);

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* check_cache_limit_getfh_reserve */

/* A WRITE parked on a, a closed, the WRITE released, then the same slot and
 * sequence id retried over a new connection bound to the session. */
static void
close_retry_round(
    struct mbt_env *env,
    int             cachethis,
    const char     *tag)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct evpl_rpc2_conn *c = pb_connect(env);
    struct evpl_rpc2_conn *b;
    struct pb_session      s1, s2;
    struct nfs_argop4      ops[2];
    struct mbt_fh          fh;
    uint64_t               clientid;
    uint32_t               csa_seq, seq0, st;

    printf("close_retry (%s): WRITE parked, its connection closed, released, "
           "retried over a new connection\n", tag);
    clientid = pb_exchange_id(env, a, tag, &csa_seq);
    pb_create_session(env, a, clientid, &csa_seq, &s1);
    pb_create_session(env, c, clientid, &csa_seq, &s2);
    fh = pb_make_file(env, c, &s2, clientid, tag, 'Z', PB_WRITE_LEN);

    seq0   = s1.seq;
    ops[0] = op_putfh(&fh);
    ops[1] = op_write(env->evpl, 'A', PB_WRITE_LEN);
    atomic_store(&chimera_nfs4_compound_test_gate.armed, 1);
    pb_send(env, a, &s1, cachethis, ops, 2, &parked_reply);
    s1.seq++;
    if (!pb_pump(env, 10000, 1)) {
        atomic_store(&chimera_nfs4_compound_test_gate.armed, 0);
        fprintf(stderr, "the gate did not take the COMPOUND\n");
        exit(2);
    }

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    pb_pump(env, 300, -1);

    atomic_fetch_add(&chimera_nfs4_compound_test_gate.released, 1);
    if (!pb_pump(env, 10000, 0)) {
        fprintf(stderr, "the parked COMPOUND was not released\n");
        exit(2);
    }
    pb_pump(env, 200, -1);

    b  = pb_connect(env);
    st = pb_bind(env, b, &s1);
    expect(tag, st == NFS4_OK, "BIND_CONN_TO_SESSION over the new connection: "
           "%u", st);

    s1.seq = seq0;
    ops[0] = op_putfh(&fh);
    ops[1] = op_write(env->evpl, 'B', PB_WRITE_LEN);
    pb_send(env, b, &s1, cachethis, ops, 2, &retry_reply);
    pb_wait(env, &retry_reply);
    if (cachethis) {
        expect(tag, retry_reply.status == NFS4_OK && retry_reply.nres == 3 &&
               retry_reply.st[0] == NFS4_OK && retry_reply.st[1] == NFS4_OK &&
               retry_reply.st[2] == NFS4_OK &&
               retry_reply.write_count == PB_WRITE_LEN,
               "the retry: %u, SEQUENCE %u, WRITE %u count %u (the cached "
               "reply)", retry_reply.status, retry_reply.st[0],
               retry_reply.st[2], retry_reply.write_count);
    } else {
        expect(tag, retry_reply.status == NFS4ERR_RETRY_UNCACHED_REP &&
               retry_reply.nres == 2 && retry_reply.st[0] == NFS4_OK &&
               retry_reply.st[1] == NFS4ERR_RETRY_UNCACHED_REP,
               "the retry: %u (%s), SEQUENCE %u", retry_reply.status,
               pb_status_name(retry_reply.status), retry_reply.st[0]);
    }
    s1.seq = seq0 + 1;
    ops[0] = op_putfh(&fh);
    pb_compound(env, b, &s1, ops, 1, &scratch_reply);
    st = scratch_reply.st[0];
    expect(tag, st == NFS4_OK, "the next sequence id on the new connection: "
           "%u", st);

    expect_one_write(env, c, &s2, &fh, tag);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* close_retry_round */

static void
check_close_retry(struct mbt_env *env)
{
    close_retry_round(env, 1, "pb-close-retry-cached");
    close_retry_round(env, 0, "pb-close-retry-uncached");
} /* check_close_retry */

static void
check_retry_in_progress(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct evpl_rpc2_conn *b = pb_connect(env);
    struct evpl_rpc2_conn *c = pb_connect(env);
    struct pb_session      s1, s2;
    struct nfs_argop4      ops[2];
    struct mbt_fh          fh;
    static struct pb_reply r;
    uint64_t               clientid;
    uint32_t               csa_seq, seq0;
    int                    i;

    printf("retry_in_progress: retry of a slot whose WRITE is parked\n");
    clientid = pb_exchange_id(env, a, "pb-retry-in-progress", &csa_seq);
    pb_create_session(env, a, clientid, &csa_seq, &s1);
    pb_create_session(env, c, clientid, &csa_seq, &s2);
    fh = pb_make_file(env, c, &s2, clientid, "pb-retry-in-progress-file",
                      'Z', PB_WRITE_LEN);

    seq0   = s1.seq;
    ops[0] = op_putfh(&fh);
    ops[1] = op_write(env->evpl, 'A', PB_WRITE_LEN);
    atomic_store(&chimera_nfs4_compound_test_gate.armed, 1);
    pb_send(env, a, &s1, 1, ops, 2, &parked_reply);
    s1.seq++;
    if (!pb_pump(env, 10000, 1)) {
        atomic_store(&chimera_nfs4_compound_test_gate.armed, 0);
        fprintf(stderr, "the gate did not take the COMPOUND\n");
        exit(2);
    }

    for (i = 0; i < 3; i++) {
        s1.seq = seq0;
        ops[0] = op_putfh(&fh);
        ops[1] = op_write(env->evpl, 'B', PB_WRITE_LEN);
        pb_send(env, b, &s1, 1, ops, 2, &retry_reply);
        pb_wait(env, &retry_reply);
        expect("retry_in_progress", retry_reply.st[0] == NFS4ERR_DELAY,
               "retry %d while the original is parked: SEQUENCE %u (%s)",
               i + 1, retry_reply.st[0], pb_status_name(retry_reply.st[0]));
    }
    s1.seq = seq0 + 1;

    ops[0] = op_putfh(&fh);
    ops[1] = op_read(PB_FILE_LEN);
    pb_compound(env, c, &s2, ops, 2, &r);
    expect("retry_in_progress", r.status == NFS4_OK &&
           r.read_len == PB_WRITE_LEN && r.read_buf[0] == 'Z',
           "no retry ran: the file still holds the first fill, %u bytes", r.read_len);

    atomic_fetch_add(&chimera_nfs4_compound_test_gate.released, 1);
    if (!pb_pump(env, 10000, 0)) {
        fprintf(stderr, "the parked COMPOUND was not released\n");
        exit(2);
    }
    pb_wait(env, &parked_reply);
    expect("retry_in_progress", parked_reply.status == NFS4_OK &&
           parked_reply.nres == 3 && parked_reply.st[0] == NFS4_OK &&
           parked_reply.st[2] == NFS4_OK &&
           parked_reply.write_count == PB_WRITE_LEN,
           "the original completed: %u, SEQUENCE %u, WRITE %u count %u",
           parked_reply.status, parked_reply.st[0], parked_reply.st[2],
           parked_reply.write_count);

    s1.seq = seq0;
    ops[0] = op_putfh(&fh);
    ops[1] = op_write(env->evpl, 'B', PB_WRITE_LEN);
    pb_send(env, b, &s1, 1, ops, 2, &retry_reply);
    pb_wait(env, &retry_reply);
    expect("retry_in_progress", retry_reply.status == NFS4_OK &&
           retry_reply.nres == 3 && retry_reply.st[0] == NFS4_OK &&
           retry_reply.st[2] == NFS4_OK &&
           retry_reply.write_count == PB_WRITE_LEN,
           "the retry after the release: %u, SEQUENCE %u, WRITE %u count %u "
           "(replayed)", retry_reply.status, retry_reply.st[0],
           retry_reply.st[2], retry_reply.write_count);
    s1.seq = seq0 + 1;

    ops[0] = op_putfh(&fh);
    pb_compound(env, b, &s1, ops, 1, &r);
    expect("retry_in_progress", r.st[0] == NFS4_OK,
           "the next sequence id: %u", r.st[0]);
    expect_one_write(env, c, &s2, &fh, "retry_in_progress");

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, b);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* check_retry_in_progress */

/* RECLAIM_COMPLETE for the client behind `sess`: an OPEN is refused until it. */
static void
pb_reclaim_complete(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct pb_session     *sess)
{
    static struct pb_reply r;
    struct nfs_argop4      op;

    memset(&op, 0, sizeof(op));
    op.argop                         = OP_RECLAIM_COMPLETE;
    op.opreclaim_complete.rca_one_fs = 0;
    pb_compound(env, conn, sess, &op, 1, &r);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "RECLAIM_COMPLETE failed: %u\n", r.status);
        exit(2);
    }
} /* pb_reclaim_complete */

/* A LOCK that is denied answers with the conflicting owner, a string another
 * client chose, so its result can be far larger than the success result the
 * pre-dispatch check bounds.  It changed nothing, so when it makes the reply too
 * big to cache it is replaced by NFS4ERR_REP_TOO_BIG_TO_CACHE, and that reply is
 * what a retransmit gets.  With a small READ in front, the same denial fits and
 * is answered NFS4ERR_DENIED with the owner. */
static void
check_cache_limit_denied_lock(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct evpl_rpc2_conn *c = pb_connect(env);
    struct pb_session      sa, sb;
    struct mbt_fh          file, dir;
    uint64_t               client_a, client_b;
    uint32_t               csa_seq;
    struct stateid4        sid_a, sid_b;
    const char            *tag = "cache_limit_denied_lock";
    static uint8_t         owner_a[1000];
    static struct pb_reply first, again, r;
    struct nfs_argop4      ops[4];
    uint32_t               seq0;
    int                    round;

    printf("cache_limit_denied_lock: a denied LOCK whose owner makes the reply "
           "too big to cache is replaced by REP_TOO_BIG_TO_CACHE\n");
    memset(owner_a, 'o', sizeof(owner_a));

    /* Client A holds a write lock on the whole file under a 1000 byte owner. */
    client_a = pb_exchange_id(env, c, "dl-a", &csa_seq);
    pb_create_session(env, c, client_a, &csa_seq, &sa);
    file = pb_make_file(env, c, &sa, client_a, "dl-file", 'A', PB_FILE_LEN);
    dir  = pb_dir_fh(env, c, &sa);

    ops[0] = op_putfh(&dir);
    ops[1] = op_open_existing(client_a, "dl-a-open", "dl-file");
    pb_compound(env, c, &sa, ops, 2, &r);
    expect(tag, r.status == NFS4_OK, "client A opens the file: %u (%s)",
           r.status, pb_status_name(r.status));
    sid_a = r.open_sid;

    ops[0] = op_putfh(&file);
    ops[1] = op_lock_new(client_a, &sid_a, owner_a, sizeof(owner_a));
    pb_compound(env, c, &sa, ops, 2, &r);
    expect(tag, r.status == NFS4_OK, "client A locks the file: %u (%s)",
           r.status, pb_status_name(r.status));

    /* Client B opens the same file; its lock will be denied. */
    client_b = pb_exchange_id(env, a, "dl-b", &csa_seq);
    pb_create_session(env, a, client_b, &csa_seq, &sb);
    pb_reclaim_complete(env, a, &sb);

    ops[0] = op_putfh(&dir);
    ops[1] = op_open_existing(client_b, "dl-b-open", "dl-file");
    pb_compound(env, a, &sb, ops, 2, &r);
    expect(tag, r.status == NFS4_OK, "client B opens the file: %u (%s)",
           r.status, pb_status_name(r.status));
    sid_b = r.open_sid;

    seq0 = sb.seq;
    for (round = 0; round < 2; round++) {
        /* Round 0: a READ big enough that the denied result does not fit.
         * Round 1: a small READ, so it does. */
        uint32_t readlen = round == 0 ? 1000 : 100;
        int      pass;

        for (pass = 0; pass < 2; pass++) {
            struct pb_reply *x = pass == 0 ? &first : &again;

            sb.seq = seq0;
            ops[0] = op_putfh(&file);
            ops[1] = op_read(readlen);
            ops[2] = op_lock_new(client_b, &sid_b, "dl-b-owner", 10);
            pb_send(env, a, &sb, 1, ops, 3, x);
            pb_wait(env, x);

            if (round == 0) {
                expect(tag, x->status == NFS4ERR_REP_TOO_BIG_TO_CACHE &&
                       x->nres == 4 && x->st[3] == NFS4ERR_REP_TOO_BIG_TO_CACHE,
                       "READ %u, denied LOCK, %s: %u (%s), %d results, the LOCK "
                       "%u (%s)", readlen,
                       pass == 0 ? "the original" : "the retransmit",
                       x->status, pb_status_name(x->status), x->nres, x->st[3],
                       pb_status_name(x->st[3]));
            } else {
                expect(tag, x->status == NFS4ERR_DENIED && x->nres == 4 &&
                       x->st[3] == NFS4ERR_DENIED &&
                       x->denied_owner_len == sizeof(owner_a),
                       "control, READ %u, denied LOCK, %s: %u (%s), %d results, "
                       "owner of %u bytes", readlen,
                       pass == 0 ? "the original" : "the retransmit",
                       x->status, pb_status_name(x->status), x->nres,
                       x->denied_owner_len);
            }
        }
        expect(tag, same_results(&first, &again),
               "READ %u: the retransmit is the original's reply", readlen);
        sb.seq = seq0 + 1 + (uint32_t) round;
        seq0   = sb.seq;
    }

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* check_cache_limit_denied_lock */

/* A session that negotiated a cached-reply size of 0 caches nothing, so a
 * request that sets sa_cachethis cannot be satisfied: its SEQUENCE is refused
 * with NFS4ERR_REP_TOO_BIG_TO_CACHE and nothing in the compound runs.  The same
 * compound without cachethis runs. */
static void
check_cache_limit_zero_limit(struct mbt_env *env)
{
    struct evpl_rpc2_conn *a = pb_connect(env);
    struct evpl_rpc2_conn *c = pb_connect(env);
    struct pb_session      s0, s2;
    struct mbt_fh          file, dir;
    uint64_t               clientid;
    uint32_t               csa_seq;
    const char            *tag = "cache_limit_zero_limit";
    static struct pb_reply r, l;
    struct nfs_argop4      ops[2];

    printf("cache_limit_zero_limit: cachethis on a session with no cached-reply "
           "size is refused, and nothing runs\n");
    clientid = pb_exchange_id(env, a, tag, &csa_seq);
    pb_create_session_cap(env, a, clientid, &csa_seq, &s0, 0);
    pb_create_session(env, c, clientid, &csa_seq, &s2);
    file = pb_make_file(env, c, &s2, clientid, tag, 'A', PB_FILE_LEN);
    (void) file;
    dir = pb_dir_fh(env, c, &s2);

    ops[0] = op_putfh(&dir);
    ops[1] = op_create_dir("zl-refused");
    pb_send(env, a, &s0, 1, ops, 2, &r);
    pb_wait(env, &r);
    expect(tag, r.status == NFS4ERR_REP_TOO_BIG_TO_CACHE && r.nres == 1 &&
           r.st[0] == NFS4ERR_REP_TOO_BIG_TO_CACHE,
           "cachethis: %u (%s), %d results, SEQUENCE %u (%s)", r.status,
           pb_status_name(r.status), r.nres, r.st[0],
           pb_status_name(r.st[0]));

    ops[0] = op_putfh(&dir);
    ops[1] = op_lookup("zl-refused");
    pb_compound(env, c, &s2, ops, 2, &l);
    expect(tag, l.nres == 3 && l.st[2] == NFS4ERR_NOENT,
           "LOOKUP afterwards: %u, the directory was not created", l.st[2]);

    /* The refused SEQUENCE did not use the sequence id: the same compound
     * without cachethis is the next request on the slot and runs. */
    ops[0] = op_putfh(&dir);
    ops[1] = op_create_dir("zl-control");
    pb_send(env, a, &s0, 0, ops, 2, &r);
    pb_wait(env, &r);
    expect(tag, r.status == NFS4_OK && r.nres == 3 && r.st[2] == NFS4_OK,
           "no cachethis: %u (%s), %d results, CREATE %u (%s)", r.status,
           pb_status_name(r.status), r.nres, r.st[2], pb_status_name(r.st[2]));
    s0.seq++;

    ops[0] = op_putfh(&dir);
    ops[1] = op_lookup("zl-control");
    pb_compound(env, c, &s2, ops, 2, &l);
    expect(tag, l.nres == 3 && l.st[2] == NFS4_OK,
           "LOOKUP afterwards: %u, the directory exists", l.st[2]);

    evpl_rpc2_client_disconnect(env->rpc2_thread, a);
    evpl_rpc2_client_disconnect(env->rpc2_thread, c);
} /* check_cache_limit_zero_limit */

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
                "usage: %s --check seq_loop|retransmit|cache_limit_after_write|cache_limit_no_side_effect_on_overflow|cache_limit_getfh_reserve|cache_limit_backstop|cache_limit_denied_lock|cache_limit_zero_limit|close_retry|retry_in_progress\n",
                argv[0]);
        free(env);
        return 2;
    }

    setvbuf(stdout, NULL, _IONBF, 0);
    mbt_watchdog_arm(60);
    mbt_env_start_opts(env, &opts);

    if (strcmp(check, "seq_loop") == 0) {
        check_seq_loop(env);
    } else if (strcmp(check, "retransmit") == 0) {
        check_retransmit(env);
    } else if (strcmp(check, "cache_limit_getfh_reserve") == 0) {
        check_cache_limit_getfh_reserve(env);
    } else if (strcmp(check, "cache_limit_backstop") == 0) {
        check_cache_limit_backstop(env);
    } else if (strcmp(check, "cache_limit_denied_lock") == 0) {
        check_cache_limit_denied_lock(env);
    } else if (strcmp(check, "cache_limit_zero_limit") == 0) {
        check_cache_limit_zero_limit(env);
    } else if (strcmp(check, "cache_limit_after_write") == 0) {
        check_cache_limit_after_write(env);
    } else if (strcmp(check, "cache_limit_no_side_effect_on_overflow") == 0) {
        check_cache_limit_no_side_effect_on_overflow(env);
    } else if (strcmp(check, "close_retry") == 0) {
        check_close_retry(env);
    } else if (strcmp(check, "retry_in_progress") == 0) {
        check_retry_in_progress(env);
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
