// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Per-export acceptor: a handle or a name of an export that names an acceptor
 * is refused to a caller whose Kerberos context another server principal
 * accepted, at each place the export's security policy is checked:
 *
 *   MOUNT                          (nfs_mount.c)
 *   decode of the current handle   (NFSv3 GETATTR, NFSv4 PUTFH)
 *   second handle of RENAME        (nfs3_procs.h)
 *   LOOKUP from the pseudo-root    (nfs4_root.c)
 *   PUTROOTFH of a "/" export      (nfs4_proc_putrootfh.c)
 *   LOOKUPP back into "/" export   (nfs4_proc_lookupp.c)
 *   LOOKUP of a sibling export under a "/" export
 *
 * An AUTH_SYS caller has no acceptor.  An export that names one takes the
 * Kerberos flavors alone, so that caller is told to renegotiate, SECINFO does
 * not offer it AUTH_SYS, and the SECINFO it may send under a "/" export that
 * refuses it leaves it no filehandle to go on with.
 *
 * Two service keys live in one MEMORY: keytab; the server accepts with any.
 * Export "/ea" names the realm's own service, "/eb" a second one.  A ticket
 * that names the first service and is sealed with the second's key is either
 * refused or treated as the second service.
 */

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"
#include "server/nfs/nfs.h"

static int failures;

static void
expect_u32(
    const char *label,
    uint32_t    got,
    uint32_t    want)
{
    if (got != want) {
        printf("  FAIL %s: got %u, expected %u\n", label, got, want);
        failures++;
    } else {
        printf("  ok  %s: %u\n", label, got);
    }
} /* expect_u32 */

/* A GSS credential on `conn`, established as `id`.  Returns 0, or -1 when
 * the server refused the context. */
static int
probe_gss_cred(
    struct mbt_env             *env,
    struct evpl_rpc2_program   *program,
    struct evpl_rpc2_conn      *conn,
    struct krb5_local_identity *id,
    struct evpl_rpc2_cred      *out)
{
    struct mbt_gss_wait w = { 0 };
    int                 spins;

    evpl_rpc2_gss_client_create(env->evpl, program, conn,
                                krb5_local_initiator_provider(),
                                krb5_local_identity_arg(id),
                                mbt_sec_service(env->sec),
                                MBT_KRB5_PRINCIPAL, mbt_gss_ready, &w);

    for (spins = 0; !w.done && spins < 100000; spins++) {
        evpl_continue(env->evpl);
    }

    memset(out, 0, sizeof(*out));
    if (!w.client) {
        return -1;
    }
    out->flavor      = EVPL_RPC2_AUTH_RPCSEC_GSS;
    out->gss.service = mbt_sec_service(env->sec);
    out->gss.client  = w.client;
    return 0;
} /* probe_gss_cred */

/* One NFSv4 compound's per-op statuses and last GETFH. */
struct v4res {
    int             done;
    int             rpc_err;
    uint32_t        status;
    int             nres;
    uint32_t        st[8];
    struct mbt_fh   fh;
    uint64_t        clientid;
    uint32_t        eir_seq;
    uint8_t         sessionid[16];
    int             nflavors;   /* SECINFO: entries offered ... */
    int             offers_sys; /* ... and whether AUTH_SYS is one of them */
    uint8_t         confirm[8];
    struct stateid4 open_sid;   /* of OPEN or OPEN_CONFIRM */
    uint32_t        rflags;     /* of OPEN */
};

static void
v4_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct v4res *r = private_data;
    uint32_t      i, j;

    (void) evpl;
    (void) verf;

    r->rpc_err = status;
    if (status == 0) {
        r->status = reply->status;
        r->nres   = (int) reply->num_resarray;
        for (i = 0; i < reply->num_resarray && i < 8; i++) {
            const struct nfs_resop4 *op = &reply->resarray[i];

            switch (op->resop) {
                case OP_PUTFH:
                    r->st[i] = op->opputfh.status;
                    break;
                case OP_PUTROOTFH:
                    r->st[i] = op->opputrootfh.status;
                    break;
                case OP_LOOKUP:
                    r->st[i] = op->oplookup.status;
                    break;
                case OP_LOOKUPP:
                    r->st[i] = op->oplookupp.status;
                    break;
                case OP_GETFH:
                    r->st[i] = op->opgetfh.status;
                    if (r->st[i] == NFS4_OK) {
                        mbt_copy_fh(&r->fh, &op->opgetfh.resok4.object);
                    }
                    break;
                case OP_SECINFO:
                    r->st[i] = op->opsecinfo.status;
                    if (r->st[i] == NFS4_OK) {
                        r->nflavors = (int) op->opsecinfo.num_resok4;
                        for (j = 0; j < op->opsecinfo.num_resok4; j++) {
                            r->offers_sys |=
                                op->opsecinfo.resok4[j].flavor == 1;
                        }
                    }
                    break;
                case OP_SEQUENCE:
                    r->st[i] = op->opsequence.sr_status;
                    break;
                case OP_EXCHANGE_ID:
                    r->st[i] = op->opexchange_id.eir_status;
                    if (r->st[i] == NFS4_OK) {
                        r->clientid = op->opexchange_id.eir_resok4.eir_clientid;
                        r->eir_seq  = op->opexchange_id.eir_resok4.eir_sequenceid;
                    }
                    break;
                case OP_CREATE_SESSION:
                    r->st[i] = op->opcreate_session.csr_status;
                    if (r->st[i] == NFS4_OK) {
                        memcpy(r->sessionid,
                               op->opcreate_session.csr_resok4.csr_sessionid,
                               16);
                    }
                    break;
                case OP_BIND_CONN_TO_SESSION:
                    r->st[i] = op->opbind_conn_to_session.bctsr_status;
                    break;
                case OP_DESTROY_SESSION:
                    r->st[i] = op->opdestroy_session.dsr_status;
                    break;
                case OP_DESTROY_CLIENTID:
                    r->st[i] = op->opdestroy_clientid.dcr_status;
                    break;
                case OP_RECLAIM_COMPLETE:
                    r->st[i] = op->opreclaim_complete.rcr_status;
                    break;
                case OP_SETCLIENTID:
                    r->st[i] = op->opsetclientid.status;
                    if (r->st[i] == NFS4_OK) {
                        r->clientid = op->opsetclientid.resok4.clientid;
                        memcpy(r->confirm,
                               op->opsetclientid.resok4.setclientid_confirm, 8);
                    }
                    break;
                case OP_SETCLIENTID_CONFIRM:
                    r->st[i] = op->opsetclientid_confirm.status;
                    break;
                case OP_RENEW:
                    r->st[i] = op->oprenew.status;
                    break;
                case OP_BACKCHANNEL_CTL:
                    r->st[i] = op->opbackchannel_ctl.bcr_status;
                    break;
                case OP_OPEN:
                    r->st[i] = op->opopen.status;
                    if (r->st[i] == NFS4_OK) {
                        r->open_sid = op->opopen.resok4.stateid;
                        r->rflags   = op->opopen.resok4.rflags;
                    }
                    break;
                case OP_OPEN_CONFIRM:
                    r->st[i] = op->opopen_confirm.status;
                    if (r->st[i] == NFS4_OK) {
                        r->open_sid = op->opopen_confirm.resok4.open_stateid;
                    }
                    break;
                case OP_CLOSE:
                    r->st[i] = op->opclose.status;
                    break;
                default:
                    r->st[i] = 0;
                    break;
            } /* switch */
        }
    }
    r->done = 1;
} /* v4_cb */

static struct v4res
probe_v4(
    struct mbt_env        *env,
    struct evpl_rpc2_cred *cred,
    uint32_t               minor,
    struct nfs_argop4     *ops,
    int                    nops)
{
    struct COMPOUND4args args;
    struct v4res         r;

    memset(&r, 0, sizeof(r));
    memset(&args, 0, sizeof(args));
    args.minorversion = minor;
    args.argarray     = ops;
    args.num_argarray = (uint32_t) nops;

    env->nfs_v4.send_call_NFSPROC4_COMPOUND(&env->nfs_v4.rpc2, env->evpl,
                                            env->nfs_conn, cred, &args,
                                            0, 0, NULL, 0, 0, v4_cb, &r);
    while (!r.done) {
        evpl_continue(env->evpl);
    }
    if (r.rpc_err) {
        fprintf(stderr, "NFSv4 transport error %d\n", r.rpc_err);
        exit(2);
    }
    return r;
} /* probe_v4 */

static void
add_export(
    struct mbt_env *env,
    const char     *name,
    const char     *path,
    const char     *acceptor)
{
    struct chimera_nfs_export_opts o;

    memset(&o, 0, sizeof(o));
    o.has_acceptor = 1;
    o.acceptor     = acceptor;
    if (chimera_server_create_export(env->server, name, path, 0, &o) != 0) {
        fprintf(stderr, "create export %s failed\n", name);
        exit(2);
    }
} /* add_export */

/* chimera_server_create_export itself: what it accepts as an acceptor. */
static void
probe_create_limits(struct mbt_env *env)
{
    struct chimera_nfs_export_opts o;
    char                           name[CHIMERA_NFS_ACCEPTOR_MAX + 1];

    printf("limits on the acceptor of an export\n");

    memset(name, 'a', sizeof(name));
    name[CHIMERA_NFS_ACCEPTOR_MAX] = '\0';

    memset(&o, 0, sizeof(o));
    o.has_acceptor = 1;
    o.acceptor     = name;
    expect_u32("acceptor of CHIMERA_NFS_ACCEPTOR_MAX bytes is refused",
               chimera_server_create_export(env->server, "/long", "/fs0", 0,
                                            &o) != 0, 1);

    name[CHIMERA_NFS_ACCEPTOR_MAX - 1] = '\0';
    expect_u32("acceptor one byte shorter is accepted",
               chimera_server_create_export(env->server, "/long", "/fs0", 0,
                                            &o) == 0, 1);
    chimera_server_remove_export(env->server, "/long");

    o.acceptor    = "nfs/a.example@EXAMPLE.COM";
    o.has_sec     = 1;
    o.sec_allowed = CHIMERA_NFS_SEC_SYS | CHIMERA_NFS_SEC_KRB5;
    expect_u32("acceptor with the sys flavor is refused",
               chimera_server_create_export(env->server, "/sys", "/fs0", 0,
                                            &o) != 0, 1);

    /* Nor can a later change of the flavors let AUTH_SYS in. */
    o.has_sec = 0;
    expect_u32("export with an acceptor and no sec is created",
               chimera_server_create_export(env->server, "/set", "/fs0", 0,
                                            &o) == 0, 1);
    expect_u32("setting sys on it is refused",
               chimera_server_export_set_sec(env->server, "/set",
                                             CHIMERA_NFS_SEC_SYS) != 0, 1);
    expect_u32("setting krb5p on it is accepted",
               chimera_server_export_set_sec(env->server, "/set",
                                             CHIMERA_NFS_SEC_KRB5P) == 0, 1);
    chimera_server_remove_export(env->server, "/set");
    o.has_sec = 1;

    /* An empty acceptor is no restriction, so sys stays allowed with it. */
    o.acceptor = "";
    expect_u32("empty acceptor with the sys flavor is accepted",
               chimera_server_create_export(env->server, "/sys", "/fs0", 0,
                                            &o) == 0, 1);
    chimera_server_remove_export(env->server, "/sys");
} /* probe_create_limits */

static struct v4res
v4_exchange_id(
    struct mbt_env        *env,
    struct evpl_rpc2_cred *cred,
    const char            *owner,
    uint8_t                verifier)
{
    struct nfs_argop4 op;

    memset(&op, 0, sizeof(op));
    op.argop = OP_EXCHANGE_ID;
    memset(op.opexchange_id.eia_clientowner.co_verifier, verifier, 8);
    op.opexchange_id.eia_clientowner.co_ownerid.data = (char *) owner;
    op.opexchange_id.eia_clientowner.co_ownerid.len  = (uint32_t) strlen(owner);
    op.opexchange_id.eia_state_protect.spa_how       = SP4_NONE;
    return probe_v4(env, cred, 1, &op, 1);
} /* v4_exchange_id */

static struct v4res
v4_create_session(
    struct mbt_env        *env,
    struct evpl_rpc2_cred *cred,
    uint64_t               clientid,
    uint32_t               seq)
{
    struct nfs_argop4                 op;
    struct channel_attrs4             chan = {
        .ca_headerpadsize          = 0,
        .ca_maxrequestsize         = 1048576,
        .ca_maxresponsesize        = 1048576,
        .ca_maxresponsesize_cached = 65536,
        .ca_maxoperations          = 16,
        .ca_maxrequests            = 8,
        .num_ca_rdma_ird           = 0,
    };
    static struct callback_sec_parms4 sec = { .cb_secflavor = 0 };

    memset(&op, 0, sizeof(op));
    op.argop                                = OP_CREATE_SESSION;
    op.opcreate_session.csa_clientid        = clientid;
    op.opcreate_session.csa_sequence        = seq;
    op.opcreate_session.csa_fore_chan_attrs = chan;
    op.opcreate_session.csa_back_chan_attrs = chan;
    op.opcreate_session.csa_cb_program      = 0x40000000;
    op.opcreate_session.num_csa_sec_parms   = 1;
    op.opcreate_session.csa_sec_parms       = &sec;
    return probe_v4(env, cred, 1, &op, 1);
} /* v4_create_session */

static uint32_t
v4_sequence(
    struct mbt_env        *env,
    struct evpl_rpc2_cred *cred,
    const uint8_t         *sessionid,
    uint32_t              *slot_seq)
{
    struct nfs_argop4 op;
    struct v4res      r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_SEQUENCE;
    memcpy(op.opsequence.sa_sessionid, sessionid, 16);
    op.opsequence.sa_sequenceid = *slot_seq + 1;
    r                           = probe_v4(env, cred, 1, &op, 1);
    if (r.st[0] == NFS4_OK) {
        (*slot_seq)++;
    }
    return r.st[0];
} /* v4_sequence */

/* An NFSv4.0 client: SETCLIENTID and SETCLIENTID_CONFIRM under `cred`.
 * Returns the confirmed client id. */
static uint64_t
v40_client(
    struct mbt_env        *env,
    struct evpl_rpc2_cred *cred,
    const char            *owner)
{
    struct nfs_argop4 op;
    struct v4res      r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_SETCLIENTID;
    memset(op.opsetclientid.client.verifier, 3, 8);
    op.opsetclientid.client.id.data                      = (char *) owner;
    op.opsetclientid.client.id.len                       = (uint32_t) strlen(owner);
    op.opsetclientid.callback.cb_program                 = 0x40000000;
    op.opsetclientid.callback.cb_location.na_r_netid.str = "tcp";
    op.opsetclientid.callback.cb_location.na_r_netid.len = 3;
    op.opsetclientid.callback.cb_location.na_r_addr.str  = "0.0.0.0.0.0";
    op.opsetclientid.callback.cb_location.na_r_addr.len  = 11;
    op.opsetclientid.callback_ident                      = 1;
    r                                                    = probe_v4(env, cred, 0, &op, 1);
    expect_u32("SETCLIENTID under A", r.st[0], NFS4_OK);

    memset(&op, 0, sizeof(op));
    op.argop                          = OP_SETCLIENTID_CONFIRM;
    op.opsetclientid_confirm.clientid = r.clientid;
    memcpy(op.opsetclientid_confirm.setclientid_confirm, r.confirm, 8);
    expect_u32("SETCLIENTID_CONFIRM under A",
               probe_v4(env, cred, 0, &op, 1).st[0], NFS4_OK);
    return r.clientid;
} /* v40_client */

static uint32_t
v40_renew(
    struct mbt_env        *env,
    struct evpl_rpc2_cred *cred,
    uint64_t               clientid)
{
    struct nfs_argop4 op;

    memset(&op, 0, sizeof(op));
    op.argop            = OP_RENEW;
    op.oprenew.clientid = clientid;
    return probe_v4(env, cred, 0, &op, 1).st[0];
} /* v40_renew */

/* Two clients send one owner string and one principal name to two server
 * principals: two records, each session usable only under its own.  An
 * NFSv4.0 client id is usable only under its own too. */
static void
client_records(
    struct mbt_env            *env,
    struct evpl_rpc2_cred     *cred_a,
    struct krb5_local_service *svc_b)
{
    struct krb5_local_identity *id;
    struct evpl_rpc2_cred       cred_b;
    struct v4res                ea, eb, r;
    uint8_t                     sess_a[16], sess_b[16];
    uint32_t                    seq_a = 0, seq_b = 0;

    printf("NFSv4.1 client records scoped by acceptor\n");

    /* The same principal name as the A context, under the second service. */
    id = krb5_local_identity_create_for(env->krb5, MBT_KRB5_PRINCIPAL, svc_b,
                                        svc_b);
    if (!id || probe_gss_cred(env, &env->nfs_v3.rpc2, env->nfs_conn, id,
                              &cred_b)) {
        fprintf(stderr, "could not establish the second client's context\n");
        exit(2);
    }

    ea = v4_exchange_id(env, cred_a, "probe-node1", 1);
    expect_u32("EXCHANGE_ID under A", ea.st[0], NFS4_OK);
    r = v4_create_session(env, cred_a, ea.clientid, ea.eir_seq);
    expect_u32("CREATE_SESSION under A", r.st[0], NFS4_OK);
    memcpy(sess_a, r.sessionid, 16);
    expect_u32("SEQUENCE A's session under A",
               v4_sequence(env, cred_a, sess_a, &seq_a), NFS4_OK);

    eb = v4_exchange_id(env, &cred_b, "probe-node1", 2);
    expect_u32("EXCHANGE_ID, same owner and name, under B", eb.st[0], NFS4_OK);
    expect_u32("B got its own clientid", eb.clientid != ea.clientid, 1);
    r = v4_create_session(env, &cred_b, eb.clientid, eb.eir_seq);
    expect_u32("CREATE_SESSION under B", r.st[0], NFS4_OK);
    memcpy(sess_b, r.sessionid, 16);

    expect_u32("A's session survives B",
               v4_sequence(env, cred_a, sess_a, &seq_a), NFS4_OK);
    expect_u32("SEQUENCE B's session under B",
               v4_sequence(env, &cred_b, sess_b, &seq_b), NFS4_OK);
    expect_u32("SEQUENCE A's session under B",
               v4_sequence(env, &cred_b, sess_a, &seq_a), NFS4ERR_WRONG_CRED);
    expect_u32("SEQUENCE B's session under A",
               v4_sequence(env, cred_a, sess_b, &seq_b), NFS4ERR_WRONG_CRED);

    printf("NFSv4.1 session operations scoped by acceptor\n");
    {
        struct nfs_argop4 op;

        r = v4_create_session(env, &cred_b, ea.clientid, ea.eir_seq + 1);
        expect_u32("CREATE_SESSION on A's client under B", r.st[0],
                   NFS4ERR_WRONG_CRED);

        memset(&op, 0, sizeof(op));
        op.argop = OP_BIND_CONN_TO_SESSION;
        memcpy(op.opbind_conn_to_session.bctsa_sessid, sess_a, 16);
        op.opbind_conn_to_session.bctsa_dir = CDFC4_FORE_OR_BOTH;
        expect_u32("BIND_CONN_TO_SESSION to A's session under B",
                   probe_v4(env, &cred_b, 1, &op, 1).st[0], NFS4ERR_WRONG_CRED);
        expect_u32("BIND_CONN_TO_SESSION to A's session under A",
                   probe_v4(env, cred_a, 1, &op, 1).st[0], NFS4_OK);

        memset(&op, 0, sizeof(op));
        op.argop = OP_DESTROY_SESSION;
        memcpy(op.opdestroy_session.dsa_sessionid, sess_a, 16);
        expect_u32("DESTROY_SESSION of A's session under B",
                   probe_v4(env, &cred_b, 1, &op, 1).st[0], NFS4ERR_WRONG_CRED);
        expect_u32("DESTROY_SESSION of A's session under A",
                   probe_v4(env, cred_a, 1, &op, 1).st[0], NFS4_OK);

        memset(&op, 0, sizeof(op));
        op.argop                           = OP_DESTROY_CLIENTID;
        op.opdestroy_clientid.dca_clientid = ea.clientid;
        expect_u32("DESTROY_CLIENTID of A's client under B",
                   probe_v4(env, &cred_b, 1, &op, 1).st[0], NFS4ERR_WRONG_CRED);
        expect_u32("DESTROY_CLIENTID of A's client under A",
                   probe_v4(env, cred_a, 1, &op, 1).st[0], NFS4_OK);
    }

    printf("NFSv4.0 client id scoped by acceptor\n");
    {
        uint64_t clientid = v40_client(env, cred_a, "probe-node40");

        expect_u32("RENEW A's client id under A",
                   v40_renew(env, cred_a, clientid), NFS4_OK);
        expect_u32("RENEW A's client id under B",
                   v40_renew(env, &cred_b, clientid), NFS4ERR_WRONG_CRED);
    }

    evpl_rpc2_gss_client_destroy(env->evpl, cred_b.gss.client);
    krb5_local_identity_destroy(id);
} /* client_records */

/* A client of the mixed-credential cases, its session on 4.1, and the seqid of
 * its open owner on 4.0. */
struct mixed_client {
    struct mbt_env *env;
    uint32_t        minor;
    uint64_t        clientid;
    uint8_t         sessionid[16];
    uint32_t        slot_seq;
    uint32_t        owner_seq;
};

/* `op` on `fh` (or on none), in a session of the client on 4.1.  The status is
 * the operation's, or the first one that failed before it. */
static struct v4res
mixed_call(
    struct mixed_client     *mc,
    struct evpl_rpc2_cred   *cred,
    const struct mbt_fh     *fh,
    const struct nfs_argop4 *op)
{
    struct nfs_argop4 ops[3];
    struct v4res      r;
    int               n = 0, i;

    memset(ops, 0, sizeof(ops));
    if (mc->minor) {
        ops[n].argop = OP_SEQUENCE;
        memcpy(ops[n].opsequence.sa_sessionid, mc->sessionid, 16);
        ops[n].opsequence.sa_sequenceid = mc->slot_seq + 1;
        n++;
    }
    if (fh) {
        ops[n].argop               = OP_PUTFH;
        ops[n].opputfh.object.data = (void *) fh->data;
        ops[n].opputfh.object.len  = fh->len;
        n++;
    }
    ops[n++] = *op;

    r = probe_v4(mc->env, cred, mc->minor, ops, n);
    if (mc->minor && r.st[0] == NFS4_OK) {
        mc->slot_seq++;
    }
    for (i = 0; i < n - 1 && r.st[i] == NFS4_OK; i++) {
    }
    r.status = r.st[i];
    return r;
} /* mixed_call */

/* A client registered under `cred`. */
static void
mixed_register(
    struct mixed_client   *mc,
    struct mbt_env        *env,
    uint32_t               minor,
    struct evpl_rpc2_cred *cred,
    const char            *owner)
{
    struct nfs_argop4 op;
    struct v4res      e, c;

    memset(mc, 0, sizeof(*mc));
    mc->env   = env;
    mc->minor = minor;
    if (minor == 0) {
        mc->clientid = v40_client(env, cred, owner);
        return;
    }
    e = v4_exchange_id(env, cred, owner, 7);
    expect_u32("EXCHANGE_ID", e.st[0], NFS4_OK);
    c = v4_create_session(env, cred, e.clientid, e.eir_seq);
    expect_u32("CREATE_SESSION", c.st[0], NFS4_OK);
    mc->clientid = e.clientid;
    memcpy(mc->sessionid, c.sessionid, 16);

    /* Until then the server holds its opens in grace. */
    memset(&op, 0, sizeof(op));
    op.argop = OP_RECLAIM_COMPLETE;
    expect_u32("RECLAIM_COMPLETE", mixed_call(mc, cred, NULL, &op).status,
               NFS4_OK);
} /* mixed_register */

/* OPEN of the existing file "mixed" in `dir`, confirmed on 4.0 if asked for. */
static struct v4res
mixed_open(
    struct mixed_client   *mc,
    struct evpl_rpc2_cred *cred,
    const struct mbt_fh   *dir,
    const struct mbt_fh   *file,
    const char            *owner)
{
    struct nfs_argop4 op;
    struct v4res      r, c;

    memset(&op, 0, sizeof(op));
    op.argop                   = OP_OPEN;
    op.opopen.seqid            = ++mc->owner_seq;
    op.opopen.share_access     = OPEN4_SHARE_ACCESS_READ;
    op.opopen.owner.clientid   = mc->clientid;
    op.opopen.owner.owner.data = (void *) owner;
    op.opopen.owner.owner.len  = (uint32_t) strlen(owner);
    op.opopen.openhow.opentype = OPEN4_NOCREATE;
    op.opopen.claim.claim      = CLAIM_NULL;
    op.opopen.claim.file.data  = "mixed";
    op.opopen.claim.file.len   = 5;
    r                          = mixed_call(mc, cred, dir, &op);
    if (r.status == NFS4_OK && mc->minor == 0 &&
        (r.rflags & OPEN4_RESULT_CONFIRM)) {
        memset(&op, 0, sizeof(op));
        op.argop                       = OP_OPEN_CONFIRM;
        op.opopen_confirm.open_stateid = r.open_sid;
        op.opopen_confirm.seqid        = ++mc->owner_seq;
        c                              = mixed_call(mc, cred, file, &op);
        expect_u32("OPEN_CONFIRM", c.status, NFS4_OK);
        r.open_sid = c.open_sid;
    }
    return r;
} /* mixed_open */

/* CLOSE of `sid`, whose owner is at `seqid` on 4.0. */
static uint32_t
mixed_close(
    struct mixed_client   *mc,
    struct evpl_rpc2_cred *cred,
    const struct mbt_fh   *file,
    const struct stateid4 *sid,
    uint32_t               seqid)
{
    struct nfs_argop4 op;

    memset(&op, 0, sizeof(op));
    op.argop                = OP_CLOSE;
    op.opclose.seqid        = seqid;
    op.opclose.open_stateid = *sid;
    return mixed_call(mc, cred, file, &op).status;
} /* mixed_close */

/*
 * A client registers with one credential and sends its file operations with
 * another.  A host with a keytab registers under Kerberos and uses AUTH_SYS on a
 * sec=sys mount; one without registers under AUTH_SYS, and its users have
 * tickets.  Both work, and neither opens the Kerberos state to others.
 *
 * "/fs0" takes both flavors, and "/ea" is the same directory for acceptor A
 * alone.
 */
static void
mixed_credentials(
    struct mbt_env        *env,
    struct evpl_rpc2_cred *cred_a,
    struct evpl_rpc2_cred *cred_b,
    struct evpl_rpc2_cred *cred_sys,
    const struct mbt_fh   *dir,
    const struct mbt_fh   *dir_a,
    const struct mbt_fh   *dir_b)
{
    struct mixed_client        krb, sys, other;
    struct nfs_argop4          op;
    struct callback_sec_parms4 sec = { .cb_secflavor = 0 };
    struct mbt_result         *res;
    struct mbt_fh              file, file_a;
    struct v4res               r;
    uint32_t                   minor;
    char                       owner[32];

    res = mbt_create(env, dir_a, "mixed", 5, UNCHECKED, 0666, NULL);
    expect_u32("CREATE mixed", res->status, NFS3_OK);
    file_a = res->obj_fh;
    res    = mbt_lookup(env, dir, "mixed", 5);
    expect_u32("LOOKUP mixed", res->status, NFS3_OK);
    file = res->obj_fh;

    for (minor = 0; minor <= 1; minor++) {
        printf("NFSv4.%u: registered under Kerberos, files under AUTH_SYS\n",
               minor);
        snprintf(owner, sizeof(owner), "mixed-krb-%u", minor);
        mixed_register(&krb, env, minor, cred_a, owner);
        if (minor == 0) {
            expect_u32("RENEW under AUTH_SYS",
                       v40_renew(env, cred_sys, krb.clientid), NFS4_OK);
        }
        r = mixed_open(&krb, cred_sys, dir, &file, "u-sys");
        expect_u32("OPEN under AUTH_SYS", r.status, NFS4_OK);
        expect_u32("CLOSE under AUTH_SYS",
                   mixed_close(&krb, cred_sys, &file, &r.open_sid,
                               ++krb.owner_seq), NFS4_OK);

        /* Another client: with no session on 4.0, with its own on 4.1. */
        snprintf(owner, sizeof(owner), "mixed-other-%u", minor);
        mixed_register(&other, env, minor, cred_sys, owner);

        krb.owner_seq = 0;
        r             = mixed_open(&krb, cred_a, dir_a, &file_a, "u-krb");
        expect_u32("OPEN under A", r.status, NFS4_OK);
        expect_u32("CLOSE of it by another client under AUTH_SYS",
                   mixed_close(&other, cred_sys, &file, &r.open_sid,
                               krb.owner_seq + 1), NFS4ERR_BAD_STATEID);
        if (minor == 0) {
            struct v4res j = mixed_open(&krb, cred_sys, dir, &file, "u-krb");

            expect_u32("OPEN of it by the same owner under AUTH_SYS", j.status,
                       NFS4ERR_ACCESS);
        }
        expect_u32("CLOSE of it under A",
                   mixed_close(&krb, cred_a, &file_a, &r.open_sid,
                               ++krb.owner_seq), NFS4_OK);

        printf("NFSv4.%u: registered under AUTH_SYS, files under Kerberos\n",
               minor);
        snprintf(owner, sizeof(owner), "mixed-sys-%u", minor);
        mixed_register(&sys, env, minor, cred_sys, owner);
        r = mixed_open(&sys, cred_a, dir_a, &file_a, "u-krb");
        expect_u32("OPEN under A", r.status, NFS4_OK);
        expect_u32("CLOSE of it by another client under AUTH_SYS",
                   mixed_close(&other, cred_sys, &file, &r.open_sid,
                               sys.owner_seq + 1), NFS4ERR_BAD_STATEID);
        expect_u32("CLOSE of it by another client under B",
                   mixed_close(&other, cred_b, dir_b, &r.open_sid,
                               sys.owner_seq + 1), NFS4ERR_BAD_STATEID);
        if (minor) {
            struct mixed_client v40;

            /* A 4.1 open's owner has no seqid of its own: 1 would be next. */
            memset(&v40, 0, sizeof(v40));
            v40.env = env;
            expect_u32("CLOSE of it by a 4.0 request under A",
                       mixed_close(&v40, cred_a, &file_a, &r.open_sid, 1),
                       NFS4ERR_BAD_STATEID);
        }
        expect_u32("CLOSE of it under A",
                   mixed_close(&sys, cred_a, &file_a, &r.open_sid,
                               ++sys.owner_seq), NFS4_OK);
    }

    printf("AUTH_SYS does not manage a client registered under Kerberos\n");
    r = v4_create_session(env, cred_sys, krb.clientid, 2);
    expect_u32("CREATE_SESSION", r.st[0], NFS4ERR_WRONG_CRED);
    memset(&op, 0, sizeof(op));
    op.argop                               = OP_BACKCHANNEL_CTL;
    op.opbackchannel_ctl.bca_cb_program    = 0x40000001;
    op.opbackchannel_ctl.num_bca_sec_parms = 1;
    op.opbackchannel_ctl.bca_sec_parms     = &sec;
    expect_u32("BACKCHANNEL_CTL", mixed_call(&krb, cred_sys, NULL, &op).status,
               NFS4ERR_WRONG_CRED);
    expect_u32("BACKCHANNEL_CTL under A",
               mixed_call(&krb, cred_a, NULL, &op).status, NFS4_OK);
    memset(&op, 0, sizeof(op));
    op.argop = OP_BIND_CONN_TO_SESSION;
    memcpy(op.opbind_conn_to_session.bctsa_sessid, krb.sessionid, 16);
    op.opbind_conn_to_session.bctsa_dir = CDFC4_FORE_OR_BOTH;
    expect_u32("BIND_CONN_TO_SESSION", probe_v4(env, cred_sys, 1, &op, 1).st[0],
               NFS4ERR_WRONG_CRED);
    memset(&op, 0, sizeof(op));
    op.argop = OP_DESTROY_SESSION;
    memcpy(op.opdestroy_session.dsa_sessionid, krb.sessionid, 16);
    expect_u32("DESTROY_SESSION", probe_v4(env, cred_sys, 1, &op, 1).st[0],
               NFS4ERR_WRONG_CRED);
    expect_u32("DESTROY_SESSION under A", probe_v4(env, cred_a, 1, &op, 1).st[0],
               NFS4_OK);
    memset(&op, 0, sizeof(op));
    op.argop                           = OP_DESTROY_CLIENTID;
    op.opdestroy_clientid.dca_clientid = krb.clientid;
    expect_u32("DESTROY_CLIENTID", probe_v4(env, cred_sys, 1, &op, 1).st[0],
               NFS4ERR_WRONG_CRED);
} /* mixed_credentials */

int
main(
    int    argc,
    char **argv)
{
    struct mbt_env             *env = calloc(1, sizeof(*env));
    struct mbt_env_opts         opts;
    struct krb5_local_service  *svc_a, *svc_b;
    struct krb5_local_identity *id_b, *id_forged;
    struct evpl_rpc2_cred       cred_a, mount_a, cred_b, mount_b, cred_f;
    struct evpl_rpc2_cred       cred_sys;
    struct mbt_result          *res;
    struct mbt_fh               fh_a, fh_b, fh_open, fh_bf;
    struct nfs_argop4           ops[3];
    struct v4res                r;
    int                         forged_ok;

    (void) argc;
    (void) argv;

    setvbuf(stdout, NULL, _IONBF, 0);
    mbt_watchdog_arm(60);

    memset(&opts, 0, sizeof(opts));
    opts.module = "memfs";
    opts.sec    = MBT_SEC_KRB5;
    mbt_env_start_opts(env, &opts);  /* exits 77 without MIT krb5 */

    /* A second filesystem, so "/eb" sits on a mount root of its own. */
    mbt_env_fs_setup(env, "fs1");
    chimera_server_remove_export(env->server, "/fs1");

    svc_a = krb5_local_default_service(env->krb5);
    svc_b = krb5_local_service_add(env->krb5, "nfs/b.example");
    if (!svc_a || !svc_b) {
        fprintf(stderr, "could not set up two service keys\n");
        return 2;
    }

    add_export(env, "/ea", "/fs0", krb5_local_service_name(svc_a));
    add_export(env, "/eb", "/fs1", krb5_local_service_name(svc_b));

    cred_a  = env->cred;
    mount_a = env->mount_cred;

    id_b = krb5_local_identity_create_for(env->krb5, "nfs/clientb", svc_b,
                                          svc_b);
    if (!id_b ||
        probe_gss_cred(env, &env->nfs_v3.rpc2, env->nfs_conn, id_b,
                       &cred_b) ||
        probe_gss_cred(env, &env->mount_v3.rpc2, env->mount_conn, id_b,
                       &mount_b)) {
        fprintf(stderr, "could not establish contexts under the second "
                "service\n");
        return 2;
    }

    memset(&cred_sys, 0, sizeof(cred_sys));
    cred_sys.flavor                  = EVPL_RPC2_AUTH_SYS;
    cred_sys.authsys.machinename     = "probe";
    cred_sys.authsys.machinename_len = 5;

    probe_create_limits(env);

    printf("MOUNT\n");
    env->mount_cred = mount_a;
    res             = mbt_mnt(env, "/ea");
    expect_u32("MNT /ea under A", res->status, MNT3_OK);
    fh_a = res->obj_fh;
    res  = mbt_mnt(env, "/eb");
    expect_u32("MNT /eb under A", res->status, MNT3ERR_ACCES);
    env->mount_cred = mount_b;
    res             = mbt_mnt(env, "/eb");
    expect_u32("MNT /eb under B", res->status, MNT3_OK);
    fh_b = res->obj_fh;
    res  = mbt_mnt(env, "/ea");
    expect_u32("MNT /ea under B", res->status, MNT3ERR_ACCES);
    res = mbt_mnt(env, "/fs0");
    expect_u32("MNT /fs0 (no acceptor) under B", res->status, MNT3_OK);
    fh_open         = res->obj_fh;
    env->mount_cred = mount_a;

    printf("decode of the current handle (NFSv3)\n");
    env->cred = cred_b;
    expect_u32("GETATTR /ea handle under B", mbt_getattr(env, &fh_a)->status,
               NFS3ERR_ACCES);
    expect_u32("GETATTR /eb handle under B", mbt_getattr(env, &fh_b)->status,
               NFS3_OK);
    expect_u32("GETATTR /fs0 handle under B",
               mbt_getattr(env, &fh_open)->status, NFS3_OK);
    env->cred = cred_a;
    expect_u32("GETATTR /ea handle under A", mbt_getattr(env, &fh_a)->status,
               NFS3_OK);
    expect_u32("GETATTR /eb handle under A", mbt_getattr(env, &fh_b)->status,
               NFS3ERR_ACCES);

    printf("second handle of RENAME\n");
    env->cred = cred_b;
    res       = mbt_create(env, &fh_b, "f", 1, UNCHECKED, 0644, NULL);
    expect_u32("CREATE f in /eb under B", res->status, NFS3_OK);
    fh_bf = res->obj_fh;
    if (!fh_bf.has) {
        printf("  FAIL CREATE f in /eb under B returned no handle\n");
        failures++;
    }
    expect_u32("RENAME /eb/f -> /ea/f under B",
               mbt_rename(env, &fh_b, "f", 1, &fh_a, "f", 1)->status,
               NFS3ERR_ACCES);
    env->cred = cred_a;

    printf("decode of the current handle (NFSv4 PUTFH)\n");
    memset(ops, 0, sizeof(ops));
    ops[0].argop               = OP_PUTFH;
    ops[0].opputfh.object.data = fh_a.data;
    ops[0].opputfh.object.len  = fh_a.len;
    r                          = probe_v4(env, &cred_b, 0, ops, 1);
    expect_u32("PUTFH /ea under B", r.st[0], NFS4ERR_ACCESS);
    r = probe_v4(env, &cred_a, 0, ops, 1);
    expect_u32("PUTFH /ea under A", r.st[0], NFS4_OK);

    printf("LOOKUP from the pseudo-root\n");
    memset(ops, 0, sizeof(ops));
    ops[0].argop                 = OP_PUTROOTFH;
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = "ea";
    ops[1].oplookup.objname.len  = 2;
    r                            = probe_v4(env, &cred_b, 0, ops, 2);
    expect_u32("LOOKUP ea under B", r.st[1], NFS4ERR_ACCESS);
    r = probe_v4(env, &cred_a, 0, ops, 2);
    expect_u32("LOOKUP ea under A", r.st[1], NFS4_OK);
    ops[1].oplookup.objname.data = "eb";
    r                            = probe_v4(env, &cred_b, 0, ops, 2);
    expect_u32("LOOKUP eb under B", r.st[1], NFS4_OK);

    /* Phase 0 case: a client that mounted /ea reuses A's context for /eb. */
    printf("A's context on B's export (NFSv4)\n");
    r = probe_v4(env, &cred_a, 0, ops, 2);
    expect_u32("LOOKUP eb under A", r.st[1], NFS4ERR_ACCESS);
    memset(ops, 0, sizeof(ops));
    ops[0].argop               = OP_PUTFH;
    ops[0].opputfh.object.data = fh_b.data;
    ops[0].opputfh.object.len  = fh_b.len;
    r                          = probe_v4(env, &cred_a, 0, ops, 1);
    expect_u32("PUTFH /eb root under A", r.st[0], NFS4ERR_ACCESS);
    ops[0].opputfh.object.data = fh_bf.data;
    ops[0].opputfh.object.len  = fh_bf.len;
    r                          = probe_v4(env, &cred_a, 0, ops, 1);
    expect_u32("PUTFH /eb/f under A", r.st[0], NFS4ERR_ACCESS);
    r = probe_v4(env, &cred_b, 0, ops, 1);
    expect_u32("PUTFH /eb/f under B", r.st[0], NFS4_OK);
    expect_u32("GETATTR /eb/f handle under A (NFSv3)",
               mbt_getattr(env, &fh_bf)->status, NFS3ERR_ACCES);

    printf("AUTH_SYS caller\n");
    env->mount_cred = cred_sys;
    expect_u32("MNT /ea under AUTH_SYS", mbt_mnt(env, "/ea")->status,
               MNT3ERR_ACCES);
    env->mount_cred = mount_a;
    env->cred       = cred_sys;
    expect_u32("GETATTR /ea handle under AUTH_SYS",
               mbt_getattr(env, &fh_a)->status, NFS3ERR_ACCES);
    env->cred = cred_a;
    memset(ops, 0, sizeof(ops));
    ops[0].argop               = OP_PUTFH;
    ops[0].opputfh.object.data = fh_a.data;
    ops[0].opputfh.object.len  = fh_a.len;
    r                          = probe_v4(env, &cred_sys, 0, ops, 1);
    expect_u32("PUTFH /ea under AUTH_SYS", r.st[0], NFS4ERR_WRONGSEC);
    memset(ops, 0, sizeof(ops));
    ops[0].argop                 = OP_PUTROOTFH;
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = "ea";
    ops[1].oplookup.objname.len  = 2;
    r                            = probe_v4(env, &cred_sys, 0, ops, 2);
    expect_u32("LOOKUP ea under AUTH_SYS", r.st[1], NFS4ERR_WRONGSEC);
    memset(ops, 0, sizeof(ops));
    ops[0].argop               = OP_PUTROOTFH;
    ops[1].argop               = OP_SECINFO;
    ops[1].opsecinfo.name.data = "ea";
    ops[1].opsecinfo.name.len  = 2;
    ops[2].argop               = OP_GETFH;
    r                          = probe_v4(env, &cred_sys, 0, ops, 3);
    expect_u32("SECINFO ea under AUTH_SYS", r.st[1], NFS4_OK);
    expect_u32("SECINFO ea offers a flavor", r.nflavors > 0, 1);
    expect_u32("SECINFO ea offers AUTH_SYS", r.offers_sys, 0);
    expect_u32("GETFH after it (pseudo-root, 4.0)", r.st[2], NFS4_OK);

    printf("forged ticket: names A, sealed with B's key\n");
    id_forged = krb5_local_identity_create_for(env->krb5, "nfs/forger", svc_a,
                                               svc_b);
    forged_ok = id_forged &&
        probe_gss_cred(env, &env->nfs_v3.rpc2, env->nfs_conn, id_forged,
                       &cred_f) == 0;
    if (!forged_ok) {
        printf("  ok  forged context refused at establishment\n");
    } else {
        env->cred = cred_f;
        expect_u32("GETATTR /ea handle under the forged context",
                   mbt_getattr(env, &fh_a)->status, NFS3ERR_ACCES);
        env->cred = cred_a;
    }

    client_records(env, &cred_a, svc_b);
    mixed_credentials(env, &cred_a, &cred_b, &cred_sys, &fh_open, &fh_a, &fh_b);

    printf("PUTROOTFH and LOOKUPP with a \"/\" export\n");
    add_export(env, "/", "/fs0", krb5_local_service_name(svc_a));
    memset(ops, 0, sizeof(ops));
    ops[0].argop = OP_PUTROOTFH;
    r            = probe_v4(env, &cred_b, 0, ops, 1);
    expect_u32("PUTROOTFH under B", r.st[0], NFS4ERR_ACCESS);
    r = probe_v4(env, &cred_a, 0, ops, 1);
    expect_u32("PUTROOTFH under A", r.st[0], NFS4_OK);

    memset(ops, 0, sizeof(ops));
    ops[0].argop               = OP_PUTFH;
    ops[0].opputfh.object.data = fh_b.data;
    ops[0].opputfh.object.len  = fh_b.len;
    ops[1].argop               = OP_LOOKUPP;
    r                          = probe_v4(env, &cred_b, 0, ops, 2);
    expect_u32("PUTFH /eb root under B", r.st[0], NFS4_OK);
    expect_u32("LOOKUPP into \"/\" under B", r.st[1], NFS4ERR_ACCESS);

    printf("SECINFO in a \"/\" export that refuses the caller\n");
    res = mbt_create(env, &fh_a, "g", 1, UNCHECKED, 0644, NULL);
    expect_u32("CREATE g in /ea under A", res->status, NFS3_OK);
    memset(ops, 0, sizeof(ops));
    ops[0].argop               = OP_PUTROOTFH;
    ops[1].argop               = OP_SECINFO;
    ops[1].opsecinfo.name.data = "eb";
    ops[1].opsecinfo.name.len  = 2;
    ops[2].argop               = OP_GETFH;
    r                          = probe_v4(env, &cred_sys, 0, ops, 3);
    expect_u32("SECINFO eb (an export) under AUTH_SYS", r.st[1], NFS4_OK);
    expect_u32("SECINFO eb offers AUTH_SYS", r.offers_sys, 0);
    expect_u32("GETFH after it", r.st[2], NFS4ERR_NOFILEHANDLE);
    r = probe_v4(env, &cred_a, 0, ops, 3);
    expect_u32("GETFH after it under A (4.0 keeps the handle)", r.st[2],
               NFS4_OK);
    ops[1].opsecinfo.name.data = "g";
    ops[1].opsecinfo.name.len  = 1;
    r                          = probe_v4(env, &cred_sys, 0, ops, 3);
    expect_u32("SECINFO g (a file) under AUTH_SYS", r.st[1], NFS4_OK);
    expect_u32("GETFH after it", r.st[2], NFS4ERR_NOFILEHANDLE);
    r = probe_v4(env, &cred_a, 0, ops, 3);
    expect_u32("GETFH after it under A (4.0 keeps the handle)", r.st[2],
               NFS4_OK);

    printf("siblings under a \"/\" export with no acceptor\n");
    chimera_server_remove_export(env->server, "/");
    add_export(env, "/", "/fs0", "");
    memset(ops, 0, sizeof(ops));
    ops[0].argop                 = OP_PUTROOTFH;
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = "ea";
    ops[1].oplookup.objname.len  = 2;
    r                            = probe_v4(env, &cred_b, 0, ops, 2);
    expect_u32("PUTROOTFH under B", r.st[0], NFS4_OK);
    expect_u32("LOOKUP ea under B", r.st[1], NFS4ERR_ACCESS);
    ops[1].oplookup.objname.data = "eb";
    r                            = probe_v4(env, &cred_b, 0, ops, 2);
    expect_u32("LOOKUP eb under B", r.st[1], NFS4_OK);
    r = probe_v4(env, &cred_a, 0, ops, 2);
    expect_u32("LOOKUP eb under A", r.st[1], NFS4ERR_ACCESS);

    evpl_rpc2_gss_client_destroy(env->evpl, cred_b.gss.client);
    evpl_rpc2_gss_client_destroy(env->evpl, mount_b.gss.client);
    if (forged_ok) {
        evpl_rpc2_gss_client_destroy(env->evpl, cred_f.gss.client);
    }
    krb5_local_identity_destroy(id_b);
    krb5_local_identity_destroy(id_forged);

    chimera_server_remove_export(env->server, "/");
    chimera_server_remove_export(env->server, "/ea");
    chimera_server_remove_export(env->server, "/eb");
    mbt_env_fs_teardown(env, "fs1");
    mbt_env_stop(env);
    free(env);

    if (failures) {
        printf("%d failure(s)\n", failures);
        return 1;
    }
    printf("NFS export acceptor: PASS\n");
    return 0;
} /* main */
