/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * NFSv4 byte-range locks during grace on a backend that holds conflicts
 * across nodes (CHIMERA_VFS_CAP_CLAIM_SESSION).
 *
 * Such a backend can check a non-reclaim LOCK or LOCKT itself, so grace does
 * not refuse them: a lock that conflicts with nothing is granted.  A conflict
 * proves nothing during grace -- the holder may be a range nobody reclaims,
 * gone once grace ends -- so it is answered NFS4ERR_GRACE (ask again later)
 * rather than NFS4ERR_DENIED.  Once grace is over the same conflict is
 * NFS4ERR_DENIED, naming the holder.  Every non-reclaim OPEN is still refused
 * during grace, with or without deny bits: share reservations conflict both
 * ways, so an open served now could conflict with a reclaim not made yet.
 *
 * The probe embeds memfs and declares the capability on it, and keeps the
 * server's state in "gracekv", a KV module that delegates to memkv but
 * outlives a server restart.  Boot 1 registers clients X and P; boot 2 finds
 * their records and opens grace.  memfs does not survive the restart, so the
 * file is created over NFSv3 (not gated by NFSv4 grace) and P opens it with
 * a reclaim OPEN (CLAIM_PREVIOUS), the only OPEN grace admits.  P's lock-owners
 * A and B lock through that open.  X's RECLAIM_COMPLETE ends grace.
 *
 * Client R, registered on boot 1 as well, reclaims locks on boot 2.  The
 * backend refuses some of them and answers others "retry" (CHIMERA_VFS_ERETRY,
 * a holder not yet evicted), and declares a 2 s reclaim retry window.  A
 * refusal is NFS4ERR_RECLAIM_CONFLICT at once.  A retry is NFS4ERR_DELAY until
 * the window has passed since R entered the recovery set (boot 2's cold
 * start), and NFS4ERR_RECLAIM_CONFLICT after: by then the holder can only be
 * live.  A backend I/O error is transient: NFS4ERR_DELAY.
 *
 * Last, after grace, the backend reports that kept claims may be lost
 * (chimera_vfs_claims_maybe_lost).  For one grace time every non-reclaim LOCK
 * and LOCKT is NFS4ERR_GRACE, conflicting or not, though the node is not in
 * grace; OPEN is still served.
 */

#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"
#include "common/export.h"
#include "vfs/sdk/vfs_fh_magic.h"
#include "vfs/sdk/vfs_module.h"
#include "vfs/sdk/vfs_request.h"
#include "vfs/sdk/vfs_utils.h"

static int failures = 0;

static void
expect(
    const char *label,
    int         ok,
    const char *detail)
{
    if (!ok) {
        printf("  FAIL %s: %s\n", label, detail);
        failures++;
    } else {
        printf("  ok  %s: %s\n", label, detail);
    }
} /* expect */

/* ---- the session backend: memfs with CLAIM_SESSION ------------------------ */

/* Embedded (chimera_vfs_memfs_objs), so the VFS finds this copy by dlsym. */
extern struct chimera_vfs_module vfs_memfs;

static void                      (*memfs_dispatch)(
    struct chimera_vfs_request *request,
    void                       *private_data);

/* The backend's answer to a reclaim range acquire: memfs's own, a refusal
 * naming no holder, "retry", or an I/O error. */
enum reclaim_answer {
    RECLAIM_PASS,
    RECLAIM_REFUSE,
    RECLAIM_RETRY,
    RECLAIM_ERROR,
};

static const enum chimera_vfs_error reclaim_status[] = {
    [RECLAIM_REFUSE] = CHIMERA_VFS_OK,
    [RECLAIM_RETRY]  = CHIMERA_VFS_ERETRY,
    [RECLAIM_ERROR]  = CHIMERA_VFS_EIO,
};

static enum reclaim_answer          reclaim_answer = RECLAIM_PASS;

/* memfs keeps no claim sessions, so the end of one has nothing to drop. */
static void
session_memfs_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_SESSION_END) {
        request->status = CHIMERA_VFS_OK;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE &&
        (request->claim_acquire.flags & CHIMERA_VFS_CLAIM_RECLAIM) &&
        reclaim_answer != RECLAIM_PASS) {
        request->status = reclaim_status[reclaim_answer];
        request->complete(request);
        return;
    }
    memfs_dispatch(request, private_data);
} /* session_memfs_dispatch */

/* ---- gracekv: memkv that survives a server restart ------------------------ */

static struct chimera_vfs_module *memkv;
static void                      *gracekv_store;

static void *
gracekv_init(
    const char                *cfgdata,
    struct prometheus_metrics *metrics)
{
    if (!gracekv_store) {
        gracekv_store = memkv->init(cfgdata, metrics);
    }
    return gracekv_store;
} /* gracekv_init */

/* The store is kept for the next boot; main frees it at the end. */
static void
gracekv_destroy(void *private_data)
{
    (void) private_data;
} /* gracekv_destroy */

static void *
gracekv_thread_init(
    struct evpl *evpl,
    void        *private_data)
{
    return memkv->thread_init(evpl, private_data);
} /* gracekv_thread_init */

static void
gracekv_thread_destroy(void *private_data)
{
    memkv->thread_destroy(private_data);
} /* gracekv_thread_destroy */

static void
gracekv_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    memkv->dispatch(request, private_data);
} /* gracekv_dispatch */

/* Found by chimera_vfs_init via dlsym("vfs_gracekv"), which is why the probe
 * is linked with ENABLE_EXPORTS.  Its name is not "memkv", so the NFSv4
 * recovery code persists client records in it. */
SYMBOL_EXPORT struct chimera_vfs_module vfs_gracekv = {
    .sdk_version    = CHIMERA_VFS_SDK_VERSION,
    .name           = "gracekv",
    .fh_magic       = CHIMERA_VFS_FH_MAGIC_VENDOR15,
    .capabilities   = CHIMERA_VFS_CAP_KV,
    .init           = gracekv_init,
    .destroy        = gracekv_destroy,
    .thread_init    = gracekv_thread_init,
    .thread_destroy = gracekv_thread_destroy,
    .dispatch       = gracekv_dispatch,
};

static void
load_memkv(void)
{
    void *h = dlopen(GRACE_PROBE_MEMKV_PATH, RTLD_NOW | RTLD_LOCAL);

    if (!h) {
        fprintf(stderr, "dlopen(%s): %s\n", GRACE_PROBE_MEMKV_PATH, dlerror());
        exit(2);
    }
    memkv = dlsym(h, "vfs_memkv");
    if (!memkv) {
        fprintf(stderr, "vfs_memkv not found in %s\n", GRACE_PROBE_MEMKV_PATH);
        exit(2);
    }
} /* load_memkv */

/* ---- one probed 4.1 client ------------------------------------------------ */

struct pc {
    struct mbt_env        *env;
    struct evpl_rpc2_conn *conn;
    uint64_t               clientid;
    uint8_t                sessionid[16];
    uint32_t               slot_seq;
};

/* Answer CB_SEQUENCE (and refuse the rest) to keep the back channel clean. */
static void
gp_cb_compound(
    struct evpl               *evpl,
    struct evpl_rpc2_conn     *conn,
    struct evpl_rpc2_cred     *cred,
    struct CB_COMPOUND4args   *args,
    struct evpl_rpc2_encoding *encoding,
    void                      *private_data)
{
    struct pc             *pc = private_data;
    struct CB_COMPOUND4res res;
    struct nfs_cb_resop4   resarray[4];
    uint32_t               i;
    int                    rc;

    (void) conn;
    (void) cred;

    memset(&res, 0, sizeof(res));
    memset(resarray, 0, sizeof(resarray));

    for (i = 0; i < args->num_argarray && i < 4; i++) {
        const struct nfs_cb_argop4 *argop = &args->argarray[i];
        struct nfs_cb_resop4       *resop = &resarray[i];

        resop->resop = argop->argop;
        if (argop->argop == OP_CB_SEQUENCE) {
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
        } else {
            resop->opcbrecall.status = NFS4ERR_NOTSUPP;
        }
    }
    res.status       = NFS4_OK;
    res.num_resarray = i;
    res.resarray     = resarray;
    rc               = pc->env->nfs_v4_cb.send_reply_CB_COMPOUND(evpl, NULL, &res,
                                                                 encoding);
    (void) rc;
} /* gp_cb_compound */

/* One compound's parsed reply: the status of the op measured (the last OPEN,
 * LOCK, LOCKT or RECLAIM_COMPLETE) and what it returned. */
struct prep {
    int             done;
    int             rpc_err;
    uint32_t        status;
    int             meas;             /* 1 once the measured op answered */
    uint32_t        st;               /* its status */
    struct mbt_fh   fh;               /* last GETFH */
    struct stateid4 open_sid;
    uint32_t        deleg;            /* OPEN: delegation_type granted */
    struct stateid4 lock_sid;
    nfs_lock_type4  d_type;           /* NFS4ERR_DENIED: the conflicting lock */
    uint64_t        d_offset;
    uint64_t        d_length;
    uint64_t        clientid;         /* EXCHANGE_ID */
    uint32_t        eir_seq;
    uint8_t         sessionid[16];    /* CREATE_SESSION */
};

static void
prep_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct prep *p = private_data;
    uint32_t     i;

    (void) evpl;
    (void) verf;
    p->rpc_err = status;
    if (status == 0) {
        p->status = reply->status;
        for (i = 0; i < reply->num_resarray; i++) {
            const struct nfs_resop4 *r = &reply->resarray[i];

            switch (r->resop) {
                case OP_GETFH:
                    if (r->opgetfh.status == NFS4_OK) {
                        mbt_copy_fh(&p->fh, &r->opgetfh.resok4.object);
                    }
                    break;
                case OP_OPEN:
                    p->meas = 1;
                    p->st   = r->opopen.status;
                    if (p->st == NFS4_OK) {
                        p->open_sid = r->opopen.resok4.stateid;
                        p->deleg    = r->opopen.resok4.delegation.delegation_type;
                    }
                    break;
                case OP_LOCK:
                    p->meas = 1;
                    p->st   = r->oplock.status;
                    if (p->st == NFS4_OK) {
                        p->lock_sid = r->oplock.resok4.lock_stateid;
                    } else if (p->st == NFS4ERR_DENIED) {
                        p->d_type   = r->oplock.denied.locktype;
                        p->d_offset = r->oplock.denied.offset;
                        p->d_length = r->oplock.denied.length;
                    }
                    break;
                case OP_LOCKT:
                    p->meas = 1;
                    p->st   = r->oplockt.status;
                    if (p->st == NFS4ERR_DENIED) {
                        p->d_type   = r->oplockt.denied.locktype;
                        p->d_offset = r->oplockt.denied.offset;
                        p->d_length = r->oplockt.denied.length;
                    }
                    break;
                case OP_RECLAIM_COMPLETE:
                    p->meas = 1;
                    p->st   = r->opreclaim_complete.rcr_status;
                    break;
                case OP_EXCHANGE_ID:
                    if (r->opexchange_id.eir_status == NFS4_OK) {
                        p->clientid = r->opexchange_id.eir_resok4.eir_clientid;
                        p->eir_seq  = r->opexchange_id.eir_resok4.eir_sequenceid;
                    }
                    break;
                case OP_CREATE_SESSION:
                    if (r->opcreate_session.csr_status == NFS4_OK) {
                        memcpy(p->sessionid,
                               r->opcreate_session.csr_resok4.csr_sessionid, 16);
                    }
                    break;
                default:
                    break;
            } /* switch */
        }
    }
    p->done = 1;
} /* prep_cb */

static struct prep
pc_compound(
    struct pc         *pc,
    struct nfs_argop4 *ops,
    int                nops,
    int                with_seq)
{
    struct nfs_argop4    argarray[8];
    struct COMPOUND4args args;
    struct prep          p;
    int                  base = 0;
    int                  i;

    memset(&p, 0, sizeof(p));
    memset(&args, 0, sizeof(args));

    if (with_seq) {
        memset(&argarray[0], 0, sizeof(argarray[0]));
        argarray[0].argop = OP_SEQUENCE;
        memcpy(argarray[0].opsequence.sa_sessionid, pc->sessionid, 16);
        argarray[0].opsequence.sa_sequenceid = ++pc->slot_seq;
        base                                 = 1;
    }
    for (i = 0; i < nops; i++) {
        argarray[base + i] = ops[i];
    }
    args.minorversion = 1;
    args.argarray     = argarray;
    args.num_argarray = (uint32_t) (base + nops);

    pc->env->nfs_v4.send_call_NFSPROC4_COMPOUND(&pc->env->nfs_v4.rpc2,
                                                pc->env->evpl, pc->conn,
                                                &pc->env->cred, &args,
                                                0, 0, NULL, 0, 0,
                                                prep_cb, &p);
    while (!p.done) {
        evpl_continue(pc->env->evpl);
    }
    if (p.rpc_err) {
        fprintf(stderr, "transport error %d\n", p.rpc_err);
        exit(2);
    }
    return p;
} /* pc_compound */

/* EXCHANGE_ID + CREATE_SESSION for `owner`. */
static void
pc_setup(
    struct pc      *pc,
    struct mbt_env *env,
    const char     *owner)
{
    struct evpl_rpc2_program         *cb_programs[1];
    struct evpl_endpoint             *ep;
    struct nfs_argop4                 op;
    struct prep                       p;
    struct channel_attrs4             chan = {
        .ca_maxrequestsize         = 1048576,
        .ca_maxresponsesize        = 1048576,
        .ca_maxresponsesize_cached = 65536,
        .ca_maxoperations          = 16,
        .ca_maxrequests            = 32,
    };
    static struct callback_sec_parms4 sec = { .cb_secflavor = 0 };

    memset(pc, 0, sizeof(*pc));
    pc->env = env;

    cb_programs[0] = &env->nfs_v4_cb.rpc2;
    ep             = chimera_tcp_flavor_endpoint_create(CHIMERA_TCP_FLAVOR_INPROC,
                                                        "127.0.0.1", 2049);
    pc->conn = evpl_rpc2_client_connect(env->rpc2_thread,
                                        EVPL_STREAM_INPROC, ep,
                                        cb_programs, 1, pc);

    memset(&op, 0, sizeof(op));
    op.argop = OP_EXCHANGE_ID;
    memset(op.opexchange_id.eia_clientowner.co_verifier, 1, 8);
    op.opexchange_id.eia_clientowner.co_ownerid.data = (void *) owner;
    op.opexchange_id.eia_clientowner.co_ownerid.len  = (uint32_t) strlen(owner);
    op.opexchange_id.eia_state_protect.spa_how       = SP4_NONE;
    p                                                = pc_compound(pc, &op, 1, 0);
    if (p.status != NFS4_OK) {
        fprintf(stderr, "EXCHANGE_ID(%s) failed: %u\n", owner, p.status);
        exit(2);
    }
    pc->clientid = p.clientid;

    memset(&op, 0, sizeof(op));
    op.argop                                = OP_CREATE_SESSION;
    op.opcreate_session.csa_clientid        = pc->clientid;
    op.opcreate_session.csa_sequence        = p.eir_seq;
    op.opcreate_session.csa_flags           = CREATE_SESSION4_FLAG_CONN_BACK_CHAN;
    op.opcreate_session.csa_fore_chan_attrs = chan;
    op.opcreate_session.csa_back_chan_attrs = chan;
    op.opcreate_session.csa_cb_program      = 0x40000000;
    op.opcreate_session.num_csa_sec_parms   = 1;
    op.opcreate_session.csa_sec_parms       = &sec;
    p                                       = pc_compound(pc, &op, 1, 0);
    if (p.status != NFS4_OK) {
        fprintf(stderr, "CREATE_SESSION(%s) failed: %u\n", owner, p.status);
        exit(2);
    }
    memcpy(pc->sessionid, p.sessionid, 16);
} /* pc_setup */

static uint32_t
pc_reclaim_complete(struct pc *pc)
{
    struct nfs_argop4 op;
    struct prep       p;

    memset(&op, 0, sizeof(op));
    op.argop = OP_RECLAIM_COMPLETE;
    p        = pc_compound(pc, &op, 1, 1);
    return p.meas ? p.st : p.status;
} /* pc_reclaim_complete */

static void
pc_teardown(struct pc *pc)
{
    evpl_rpc2_client_disconnect(pc->env->rpc2_thread, pc->conn);
} /* pc_teardown */

/* ---- op builders ---------------------------------------------------------- */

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

static struct nfs_argop4
op_getfh(void)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop = OP_GETFH;
    return a;
} /* op_getfh */

/* A creating OPEN(CLAIM_NULL) for read and write with the given deny bits;
 * no create attributes. */
static struct nfs_argop4
op_open_create(
    uint64_t    clientid,
    const char *owner,
    const char *name,
    uint32_t    share_deny)
{
    static uint32_t   bitmap[1];
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop                                       = OP_OPEN;
    a.opopen.share_access                         = OPEN4_SHARE_ACCESS_BOTH;
    a.opopen.share_deny                           = share_deny;
    a.opopen.owner.clientid                       = clientid;
    a.opopen.owner.owner.data                     = (void *) owner;
    a.opopen.owner.owner.len                      = (uint32_t) strlen(owner);
    a.opopen.openhow.opentype                     = OPEN4_CREATE;
    a.opopen.openhow.how.mode                     = UNCHECKED4;
    a.opopen.openhow.how.createattrs.num_attrmask = 1;
    a.opopen.openhow.how.createattrs.attrmask     = bitmap;
    a.opopen.claim.claim                          = CLAIM_NULL;
    a.opopen.claim.file.data                      = (void *) name;
    a.opopen.claim.file.len                       = (uint32_t) strlen(name);
    return a;
} /* op_open_create */

/* A reclaim OPEN (CLAIM_PREVIOUS) of the current filehandle, for read and
 * write, reclaiming no delegation. */
static struct nfs_argop4
op_open_reclaim(
    uint64_t    clientid,
    const char *owner)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop                      = OP_OPEN;
    a.opopen.share_access        = OPEN4_SHARE_ACCESS_BOTH;
    a.opopen.share_deny          = OPEN4_SHARE_DENY_NONE;
    a.opopen.owner.clientid      = clientid;
    a.opopen.owner.owner.data    = (void *) owner;
    a.opopen.owner.owner.len     = (uint32_t) strlen(owner);
    a.opopen.openhow.opentype    = OPEN4_NOCREATE;
    a.opopen.claim.claim         = CLAIM_PREVIOUS;
    a.opopen.claim.delegate_type = OPEN_DELEGATE_NONE;
    return a;
} /* op_open_reclaim */

static struct nfs_argop4
op_lock(
    uint64_t               clientid,
    const char            *lock_owner,
    const struct stateid4 *open_sid,
    const struct stateid4 *lock_sid,
    uint64_t               offset,
    uint64_t               length)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop           = OP_LOCK;
    a.oplock.locktype = WRITE_LT;
    a.oplock.offset   = offset;
    a.oplock.length   = length;
    if (lock_sid) {
        a.oplock.locker.lock_owner.lock_stateid = *lock_sid;
    } else {
        a.oplock.locker.new_lock_owner                   = 1;
        a.oplock.locker.open_owner.open_stateid          = *open_sid;
        a.oplock.locker.open_owner.lock_owner.clientid   = clientid;
        a.oplock.locker.open_owner.lock_owner.owner.data = (void *) lock_owner;
        a.oplock.locker.open_owner.lock_owner.owner.len  = (uint32_t) strlen(lock_owner);
    }
    return a;
} /* op_lock */

static struct nfs_argop4
op_lockt(
    uint64_t    clientid,
    const char *lock_owner,
    uint64_t    offset,
    uint64_t    length)
{
    struct nfs_argop4 a;

    memset(&a, 0, sizeof(a));
    a.argop                    = OP_LOCKT;
    a.oplockt.locktype         = WRITE_LT;
    a.oplockt.offset           = offset;
    a.oplockt.length           = length;
    a.oplockt.owner.clientid   = clientid;
    a.oplockt.owner.owner.data = (void *) lock_owner;
    a.oplockt.owner.owner.len  = (uint32_t) strlen(lock_owner);
    return a;
} /* op_lockt */

/* ---- checks --------------------------------------------------------------- */

static const char *
status_name(uint32_t st)
{
    static char buf[32];

    switch (st) {
        case NFS4_OK:
            return "OK";
        case NFS4ERR_DENIED:
            return "DENIED";
        case NFS4ERR_GRACE:
            return "GRACE";
        case NFS4ERR_DELAY:
            return "DELAY";
        case NFS4ERR_RECLAIM_CONFLICT:
            return "RECLAIM_CONFLICT";
        default:
            snprintf(buf, sizeof(buf), "status %u", st);
            return buf;
    } /* switch */
} /* status_name */

/* Check one measured reply.  For an expected DENIED the reply must name the
 * holder: WRITE [hold_off, hold_off + hold_len). */
static void
check(
    const char        *label,
    const char        *what,
    const struct prep *p,
    uint32_t           want,
    uint64_t           hold_off,
    uint64_t           hold_len)
{
    char     buf[256];
    uint32_t got = p->meas ? p->st : p->status;
    int      ok  = p->meas && got == want;

    if (ok && want == NFS4ERR_DENIED) {
        ok = p->d_type == WRITE_LT && p->d_offset == hold_off &&
            p->d_length == hold_len;
    }
    if (got == NFS4ERR_DENIED) {
        snprintf(buf, sizeof(buf), "%s: expected %s, got DENIED by %s [%llu,+%llu)",
                 what, status_name(want),
                 p->d_type == WRITE_LT ? "WRITE" : "READ",
                 (unsigned long long) p->d_offset,
                 (unsigned long long) p->d_length);
    } else {
        snprintf(buf, sizeof(buf), "%s: expected %s, got %s", what,
                 status_name(want), status_name(got));
    }
    expect(label, ok, buf);
} /* check */

static struct mbt_fh
resolve_root(struct mbt_env *env)
{
    struct nfs_argop4    ops[3];
    struct COMPOUND4args args;
    struct prep          rp;

    memset(ops, 0, sizeof(ops));
    ops[0].argop                 = OP_PUTROOTFH;
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = "fs0";
    ops[1].oplookup.objname.len  = 3;
    ops[2].argop                 = OP_GETFH;

    memset(&args, 0, sizeof(args));
    args.minorversion = 0;
    args.argarray     = ops;
    args.num_argarray = 3;
    memset(&rp, 0, sizeof(rp));
    env->nfs_v4.send_call_NFSPROC4_COMPOUND(&env->nfs_v4.rpc2, env->evpl,
                                            env->nfs_conn, &env->cred, &args,
                                            0, 0, NULL, 0, 0, prep_cb, &rp);
    while (!rp.done) {
        evpl_continue(env->evpl);
    }
    if (rp.status != NFS4_OK || !rp.fh.has) {
        fprintf(stderr, "resolve export root failed: %u\n", rp.status);
        exit(2);
    }
    return rp.fh;
} /* resolve_root */

#define CLIENT_X       "grace-probe-X"
#define CLIENT_P       "grace-probe-P"
#define CLIENT_R       "grace-probe-R"
#define OWNER_A        "grace-probe-A"
#define OWNER_B        "grace-probe-B"
#define OWNER_R        "grace-probe-RL"
#define OWNER_C        "grace-probe-C"

/* The reclaim retry window the backend declares, in seconds. */
#define RETRY_WINDOW_S 2

/* R's reclaim LOCK of [offset, offset + 10) through `open_sid`, answered by
 * the backend as `answer`. */
static struct prep
reclaim_lock(
    struct pc             *r,
    const struct mbt_fh   *fh,
    const struct stateid4 *open_sid,
    uint64_t               offset,
    enum reclaim_answer    answer)
{
    struct nfs_argop4 ops[2];

    reclaim_answer        = answer;
    ops[0]                = op_putfh(fh);
    ops[1]                = op_lock(r->clientid, OWNER_R, open_sid, NULL, offset, 10);
    ops[1].oplock.reclaim = 1;
    return pc_compound(r, ops, 2, 1);
} /* reclaim_lock */

int
main(void)
{
    struct mbt_env_opts opts;
    struct mbt_env     *env = malloc(sizeof(*env));
    struct pc           x, pc, r;
    struct mbt_fh       root, fh;
    struct mbt_result  *cr;
    struct nfs_argop4   ops[3];
    struct prep         p;
    struct stateid4     open_sid, sid_b, r_open_sid;
    uint32_t            st;
    char                buf[128];

    setvbuf(stdout, NULL, _IONBF, 0);
    mbt_watchdog_arm(60);

    load_memkv();
    memfs_dispatch                   = vfs_memfs.dispatch;
    vfs_memfs.dispatch               = session_memfs_dispatch;
    vfs_memfs.capabilities          |= CHIMERA_VFS_CAP_CLAIM_SESSION;
    vfs_memfs.reclaim_retry_window_s = RETRY_WINDOW_S;

    memset(&opts, 0, sizeof(opts));
    opts.module           = "memfs";
    opts.kv_module        = "gracekv";
    opts.nfs4_delegations = 1;

    printf("# --- NFSv4 locks during grace on a session backend (memfs) ---\n");

    /* Boot 1: clients X and P register; boot 2 owes both a reclaim. */
    mbt_env_start_opts(env, &opts);
    env->nfs_v4_cb.recv_call_CB_COMPOUND = gp_cb_compound;
    pc_setup(&x, env, CLIENT_X);
    pc_teardown(&x);
    pc_setup(&pc, env, CLIENT_P);
    pc_teardown(&pc);
    pc_setup(&r, env, CLIENT_R);
    pc_teardown(&r);
    mbt_env_stop(env);

    /* Boot 2: grace is open until X and P have reclaimed. */
    mbt_env_start_opts(env, &opts);
    env->nfs_v4_cb.recv_call_CB_COMPOUND = gp_cb_compound;
    root                                 = resolve_root(env);

    cr = mbt_create(env, &root, "g0", 2, UNCHECKED, 0644, NULL);
    if (cr->status != NFS3_OK || !cr->obj_fh.has) {
        fprintf(stderr, "NFSv3 CREATE g0 failed: %u\n", cr->status);
        return 2;
    }
    fh = cr->obj_fh;

    /* R reclaims, within the retry window of its entry at the cold start. */
    pc_setup(&r, env, CLIENT_R);
    ops[0] = op_putfh(&fh);
    ops[1] = op_open_reclaim(r.clientid, "grace-probe-r-open");
    p      = pc_compound(&r, ops, 2, 1);
    check("reclaim/open", "R OPEN CLAIM_PREVIOUS", &p, NFS4_OK, 0, 0);
    if (!p.meas || p.st != NFS4_OK) {
        fprintf(stderr, "cannot continue without R's open\n");
        return 1;
    }
    r_open_sid = p.open_sid;

    /* A holder not yet evicted: ask again. */
    p = reclaim_lock(&r, &fh, &r_open_sid, 1000, RECLAIM_RETRY);
    check("reclaim/retry", "R reclaim LOCK [1000,1010), backend retry",
          &p, NFS4ERR_DELAY, 0, 0);

    /* A backend that cannot decide is transient: ask again. */
    p = reclaim_lock(&r, &fh, &r_open_sid, 1500, RECLAIM_ERROR);
    check("reclaim/error", "R reclaim LOCK [1500,1510), backend I/O error",
          &p, NFS4ERR_DELAY, 0, 0);

    /* A refusal is final at once. */
    p = reclaim_lock(&r, &fh, &r_open_sid, 2000, RECLAIM_REFUSE);
    check("reclaim/refused", "R reclaim LOCK [2000,2010), backend refusal",
          &p, NFS4ERR_RECLAIM_CONFLICT, 0, 0);

    /* Past the window a retry can only come from a live holder. */
    sleep(RETRY_WINDOW_S + 1);
    p = reclaim_lock(&r, &fh, &r_open_sid, 1000, RECLAIM_RETRY);
    check("reclaim/retry-late", "R reclaim LOCK [1000,1010), backend retry "
          "after the window", &p, NFS4ERR_RECLAIM_CONFLICT, 0, 0);

    /* A reclaim the backend grants is served whenever it comes. */
    p = reclaim_lock(&r, &fh, &r_open_sid, 3000, RECLAIM_PASS);
    check("reclaim/granted", "R reclaim LOCK [3000,3010), backend grant",
          &p, NFS4_OK, 0, 0);

    st = pc_reclaim_complete(&r);
    snprintf(buf, sizeof(buf), "R RECLAIM_COMPLETE: %s", status_name(st));
    expect("reclaim/done", st == NFS4_OK, buf);

    pc_setup(&pc, env, CLIENT_P);

    /* The reclaim OPEN is served, and gives the open the locks go through. */
    ops[0] = op_putfh(&fh);
    ops[1] = op_open_reclaim(pc.clientid, "grace-probe-open");
    p      = pc_compound(&pc, ops, 2, 1);
    check("grace/reclaim-open", "OPEN CLAIM_PREVIOUS", &p, NFS4_OK, 0, 0);
    if (!p.meas || p.st != NFS4_OK) {
        fprintf(stderr, "cannot continue without the open\n");
        return 1;
    }
    open_sid = p.open_sid;

    /* P is done reclaiming; grace stays open for X. */
    st = pc_reclaim_complete(&pc);
    snprintf(buf, sizeof(buf), "P RECLAIM_COMPLETE: %s", status_name(st));
    expect("grace/p-reclaimed", st == NFS4_OK, buf);

    /* Every non-reclaim OPEN is refused, deny bits or not. */
    ops[0] = op_putfh(&root);
    ops[1] = op_open_create(pc.clientid, "grace-probe-open-none", "gn",
                            OPEN4_SHARE_DENY_NONE);
    p = pc_compound(&pc, ops, 2, 1);
    check("grace/open", "OPEN deny=NONE", &p, NFS4ERR_GRACE, 0, 0);

    ops[0] = op_putfh(&root);
    ops[1] = op_open_create(pc.clientid, "grace-probe-open-deny", "gd",
                            OPEN4_SHARE_DENY_WRITE);
    p = pc_compound(&pc, ops, 2, 1);
    check("grace/open-deny", "OPEN deny=WRITE", &p, NFS4ERR_GRACE, 0, 0);

    /* 1. A non-reclaim LOCK that conflicts with nothing is granted. */
    ops[0] = op_putfh(&fh);
    ops[1] = op_lock(pc.clientid, OWNER_A, &open_sid, NULL, 0, 100);
    p      = pc_compound(&pc, ops, 2, 1);
    check("grace/1", "A LOCK WRITE [0,100)", &p, NFS4_OK, 0, 0);

    /* 2. A conflicting one is told to ask again after grace. */
    ops[0] = op_putfh(&fh);
    ops[1] = op_lock(pc.clientid, OWNER_B, &open_sid, NULL, 50, 10);
    p      = pc_compound(&pc, ops, 2, 1);
    check("grace/2", "B LOCK WRITE [50,60)", &p, NFS4ERR_GRACE, 0, 0);

    /* 3. B's lock elsewhere is granted. */
    ops[0] = op_putfh(&fh);
    ops[1] = op_lock(pc.clientid, OWNER_B, &open_sid, NULL, 200, 100);
    p      = pc_compound(&pc, ops, 2, 1);
    check("grace/3", "B LOCK WRITE [200,300)", &p, NFS4_OK, 0, 0);
    sid_b = p.lock_sid;

    /* 4. LOCKT on the conflict: GRACE too. */
    ops[0] = op_putfh(&fh);
    ops[1] = op_lockt(pc.clientid, OWNER_B, 50, 10);
    p      = pc_compound(&pc, ops, 2, 1);
    check("grace/4", "B LOCKT WRITE [50,60)", &p, NFS4ERR_GRACE, 0, 0);

    /* X comes back and reclaims nothing: the last owed reclaim ends grace. */
    pc_setup(&x, env, CLIENT_X);
    st = pc_reclaim_complete(&x);
    snprintf(buf, sizeof(buf), "X RECLAIM_COMPLETE: %s", status_name(st));
    expect("grace/end", st == NFS4_OK, buf);

    /* 5. After grace the same conflict is DENIED, naming A's lock. */
    ops[0] = op_putfh(&fh);
    ops[1] = op_lock(pc.clientid, OWNER_B, NULL, &sid_b, 50, 10);
    p      = pc_compound(&pc, ops, 2, 1);
    check("after/1", "B LOCK WRITE [50,60)", &p, NFS4ERR_DENIED, 0, 100);

    ops[0] = op_putfh(&fh);
    ops[1] = op_lockt(pc.clientid, OWNER_B, 50, 10);
    p      = pc_compound(&pc, ops, 2, 1);
    check("after/2", "B LOCKT WRITE [50,60)", &p, NFS4ERR_DENIED, 0, 100);

    /* 6. OPENs are served again, and a fresh file opened for write earns a
     * write delegation (a 4.1 client's back channel is up from
     * CREATE_SESSION). */
    ops[0] = op_putfh(&root);
    ops[1] = op_open_create(pc.clientid, "grace-probe-open-after", "g1",
                            OPEN4_SHARE_DENY_NONE);
    p = pc_compound(&pc, ops, 2, 1);
    check("after/3", "OPEN deny=NONE", &p, NFS4_OK, 0, 0);
    snprintf(buf, sizeof(buf), "OPEN deny=NONE: delegation type %u, expected %u",
             p.deleg, OPEN_DELEGATE_WRITE);
    expect("after/delegation", p.deleg == OPEN_DELEGATE_WRITE, buf);

    /* 7. Kept claims may be lost: outside grace, LOCK and LOCKT are told to
     * ask again, conflicting or not.  OPEN is still served. */
    chimera_vfs_claims_maybe_lost();

    ops[0] = op_putfh(&fh);
    ops[1] = op_lock(pc.clientid, OWNER_C, &open_sid, NULL, 5000, 10);
    p      = pc_compound(&pc, ops, 2, 1);
    check("lost/1", "C LOCK WRITE [5000,5010)", &p, NFS4ERR_GRACE, 0, 0);

    ops[0] = op_putfh(&fh);
    ops[1] = op_lockt(pc.clientid, OWNER_C, 5000, 10);
    p      = pc_compound(&pc, ops, 2, 1);
    check("lost/2", "C LOCKT WRITE [5000,5010)", &p, NFS4ERR_GRACE, 0, 0);

    ops[0] = op_putfh(&fh);
    ops[1] = op_lock(pc.clientid, OWNER_B, NULL, &sid_b, 50, 10);
    p      = pc_compound(&pc, ops, 2, 1);
    check("lost/3", "B LOCK WRITE [50,60), A holds it", &p, NFS4ERR_GRACE, 0, 0);

    ops[0] = op_putfh(&fh);
    ops[1] = op_lockt(pc.clientid, OWNER_B, 50, 10);
    p      = pc_compound(&pc, ops, 2, 1);
    check("lost/4", "B LOCKT WRITE [50,60), A holds it", &p, NFS4ERR_GRACE, 0, 0);

    ops[0] = op_putfh(&root);
    ops[1] = op_open_create(pc.clientid, "grace-probe-open-lost", "g2",
                            OPEN4_SHARE_DENY_NONE);
    p = pc_compound(&pc, ops, 2, 1);
    check("lost/open", "OPEN deny=NONE", &p, NFS4_OK, 0, 0);

    pc_teardown(&x);
    pc_teardown(&pc);
    pc_teardown(&r);
    mbt_env_stop(env);
    free(env);
    memkv->destroy(gracekv_store);

    if (failures) {
        fprintf(stderr, "%d grace lock check(s) FAILED\n", failures);
        return 1;
    }
    printf("all grace lock checks passed\n");
    return 0;
} /* main */
