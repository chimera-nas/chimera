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
    int           done;
    int           rpc_err;
    uint32_t      status;
    int           nres;
    uint32_t      st[8];
    struct mbt_fh fh;
    uint64_t      clientid;
    uint32_t      eir_seq;
    uint8_t       sessionid[16];
    int           nflavors;     /* SECINFO: entries offered ... */
    int           offers_sys;   /* ... and whether AUTH_SYS is one of them */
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
