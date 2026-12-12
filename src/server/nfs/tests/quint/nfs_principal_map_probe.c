// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The runtime principal map seen from the wire.  A file created by a
 * Kerberos user is owned by the uid the map gave that request, so:
 *
 *   - an update takes effect on the next request;
 *   - one principal under two acceptors gets two identities;
 *   - in map-only mode an unmapped principal, and a service principal that
 *     the usual rules make root, create files as the anonymous uid.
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

static struct evpl_rpc2_cred
cred_for(
    struct mbt_env             *env,
    struct krb5_local_identity *id)
{
    struct evpl_rpc2_cred c;
    struct mbt_gss_wait   w = { 0 };
    int                   spins;

    evpl_rpc2_gss_client_create(env->evpl, &env->nfs_v3.rpc2, env->nfs_conn,
                                krb5_local_initiator_provider(),
                                krb5_local_identity_arg(id),
                                mbt_sec_service(env->sec),
                                MBT_KRB5_PRINCIPAL, mbt_gss_ready, &w);
    for (spins = 0; !w.done && spins < 100000; spins++) {
        evpl_continue(env->evpl);
    }
    if (!w.client) {
        fprintf(stderr, "context establishment failed\n");
        exit(2);
    }
    memset(&c, 0, sizeof(c));
    c.flavor      = EVPL_RPC2_AUTH_RPCSEC_GSS;
    c.gss.service = mbt_sec_service(env->sec);
    c.gss.client  = w.client;
    return c;
} /* cred_for */

/* Create `name` in `dir` under `cred` and return the owner uid. */
static uint32_t
owner_of_new_file(
    struct mbt_env        *env,
    struct evpl_rpc2_cred *cred,
    const struct mbt_fh   *dir,
    const char            *name)
{
    struct mbt_result *res;
    struct mbt_fh      fh;

    env->cred = *cred;
    res       = mbt_create(env, dir, name, (uint32_t) strlen(name), UNCHECKED,
                           0644, NULL);
    if (res->status != NFS3_OK || !res->obj_fh.has) {
        printf("  FAIL CREATE %s: status %u\n", name, res->status);
        failures++;
        return UINT32_MAX;
    }
    fh  = res->obj_fh;
    res = mbt_getattr(env, &fh);
    return res->status == NFS3_OK ? res->obj_attrs.a.uid : UINT32_MAX;
} /* owner_of_new_file */

int
main(void)
{
    struct mbt_env             *env = calloc(1, sizeof(*env));
    struct mbt_env_opts         opts;
    struct krb5_local_service  *svc_a, *svc_b;
    struct krb5_local_identity *u_a, *u_b, *machine;
    struct evpl_rpc2_cred       root_cred, c_ua, c_ub, c_machine;
    struct mbt_result          *res;
    struct mbt_fh               root, pub;
    char                        user[96];

    setvbuf(stdout, NULL, _IONBF, 0);
    mbt_watchdog_arm(60);

    memset(&opts, 0, sizeof(opts));
    opts.module = "memfs";
    opts.sec    = MBT_SEC_KRB5;
    mbt_env_start_opts(env, &opts);

    svc_a = krb5_local_default_service(env->krb5);
    svc_b = krb5_local_service_add(env->krb5, "nfs/b.example");
    snprintf(user, sizeof(user), "u7000@TEST.LIBEVPL");

    u_a     = krb5_local_identity_create_for(env->krb5, "u7000", svc_a, svc_a);
    u_b     = krb5_local_identity_create_for(env->krb5, "u7000", svc_b, svc_b);
    machine = krb5_local_identity_create_for(env->krb5, "nfs/clienthost",
                                             svc_a, svc_a);
    if (!svc_a || !svc_b || !u_a || !u_b || !machine) {
        fprintf(stderr, "realm setup failed\n");
        return 2;
    }

    root_cred = env->cred;
    c_ua      = cred_for(env, u_a);
    c_ub      = cred_for(env, u_b);
    c_machine = cred_for(env, machine);

    res = mbt_mnt(env, "/fs0");
    if (res->status != MNT3_OK) {
        fprintf(stderr, "MNT /fs0 failed: %u\n", res->status);
        return 2;
    }
    root = res->obj_fh;

    /* A world-writable directory, made as root before map-only is on. */
    env->cred = root_cred;
    res       = mbt_mkdir(env, &root, "pub", 3, 0777);
    if (res->status != NFS3_OK) {
        fprintf(stderr, "MKDIR pub failed: %u\n", res->status);
        return 2;
    }
    pub = res->obj_fh;
    mbt_setattr(env, &pub, 0777, -1, NULL);

    printf("an update takes effect on the next request\n");
    chimera_nfs_principal_map_upsert(krb5_local_service_name(svc_a), user,
                                     7001, 7001, 0, NULL);
    expect_u32("u7000 under A, first mapping",
               owner_of_new_file(env, &c_ua, &pub, "f1"), 7001);
    chimera_nfs_principal_map_upsert(krb5_local_service_name(svc_a), user,
                                     7011, 7011, 0, NULL);
    expect_u32("u7000 under A, after the update",
               owner_of_new_file(env, &c_ua, &pub, "f2"), 7011);

    printf("one principal, two acceptors\n");
    chimera_nfs_principal_map_upsert(krb5_local_service_name(svc_b), user,
                                     7002, 7002, 0, NULL);
    expect_u32("u7000 under B", owner_of_new_file(env, &c_ub, &pub, "f3"),
               7002);

    printf("map-only\n");
    chimera_nfs_principal_map_set_only(1);
    expect_u32("service principal without an entry is anonymous",
               owner_of_new_file(env, &c_machine, &pub, "f4"),
               CHIMERA_VFS_ANON_UID);
    chimera_nfs_principal_map_remove(krb5_local_service_name(svc_b), user);
    expect_u32("unmapped user is anonymous",
               owner_of_new_file(env, &c_ub, &pub, "f5"),
               CHIMERA_VFS_ANON_UID);
    expect_u32("mapped user keeps its uid",
               owner_of_new_file(env, &c_ua, &pub, "f6"), 7011);
    chimera_nfs_principal_map_set_only(0);
    chimera_nfs_principal_map_clear();

    env->cred = root_cred;
    evpl_rpc2_gss_client_destroy(env->evpl, c_ua.gss.client);
    evpl_rpc2_gss_client_destroy(env->evpl, c_ub.gss.client);
    evpl_rpc2_gss_client_destroy(env->evpl, c_machine.gss.client);
    krb5_local_identity_destroy(u_a);
    krb5_local_identity_destroy(u_b);
    krb5_local_identity_destroy(machine);

    mbt_env_stop(env);
    free(env);

    if (failures) {
        printf("%d failure(s)\n", failures);
        return 1;
    }
    printf("NFS principal map: PASS\n");
    return 0;
} /* main */
