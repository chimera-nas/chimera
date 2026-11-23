/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * Issue #1377 under the quick tier: an NFSv4.0 client ID issued before a
 * server restart is never issued again after it, and presenting it to the
 * restarted server is NFS4ERR_STALE_CLIENTID.
 *
 * Before the client ID allocator, IDs were node_id << 48 | counter with the
 * counter restarting at every boot, so the first client of the new boot got
 * the same number as the first client of the old one, and the old client's
 * RENEW was answered NFS4_OK on someone else's record.  The extended-tier
 * v40_stale_clientid test crashes and restarts a real daemon in a network
 * namespace; this probe makes the same check with an in-process server, so
 * the merge-queue gate covers it.  The harness gives each start a fresh
 * supervisor Generation (src/common/test_clientid_env.h), as a supervisor
 * must.
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"

static int failures = 0;

static void
expect(
    const char *label,
    int         ok,
    const char *detail)
{
    printf("  %s %s: %s\n", ok ? "ok  " : "FAIL", label, detail);
    if (!ok) {
        failures++;
    }
} /* expect */

struct rep {
    int      done;
    int      rpc_err;
    uint32_t status;
    uint64_t clientid;
    uint8_t  confirm[NFS4_VERIFIER_SIZE];
};

static void
rep_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct rep *p = private_data;

    (void) evpl;
    (void) verf;
    p->rpc_err = status;
    if (status == 0) {
        p->status = reply->status;
        if (reply->num_resarray == 1 &&
            reply->resarray[0].resop == OP_SETCLIENTID &&
            reply->resarray[0].opsetclientid.status == NFS4_OK) {
            p->clientid = reply->resarray[0].opsetclientid.resok4.clientid;
            memcpy(p->confirm,
                   reply->resarray[0].opsetclientid.resok4.setclientid_confirm,
                   NFS4_VERIFIER_SIZE);
        }
    }
    p->done = 1;
} /* rep_cb */

/* One single-op NFSv4.0 COMPOUND on the env's own connection. */
static struct rep
call40(
    struct mbt_env    *env,
    struct nfs_argop4 *op)
{
    struct COMPOUND4args args;
    struct rep           p;

    memset(&p, 0, sizeof(p));
    memset(&args, 0, sizeof(args));
    args.minorversion = 0;
    args.argarray     = op;
    args.num_argarray = 1;
    env->nfs_v4.send_call_NFSPROC4_COMPOUND(&env->nfs_v4.rpc2, env->evpl,
                                            env->nfs_conn, &env->cred, &args,
                                            0, 0, NULL, 0, 0, rep_cb, &p);
    while (!p.done) {
        evpl_continue(env->evpl);
    }
    if (p.rpc_err) {
        fprintf(stderr, "transport error %d\n", p.rpc_err);
        exit(2);
    }
    return p;
} /* call40 */

/* SETCLIENTID + SETCLIENTID_CONFIRM for `owner`; returns the client ID. */
static uint64_t
register40(
    struct mbt_env *env,
    const char     *owner)
{
    struct nfs_argop4 op;
    struct rep        p;
    static char       netid[] = "tcp";
    static char       addr[]  = "127.0.0.1.0.0";
    uint64_t          clientid;

    memset(&op, 0, sizeof(op));
    op.argop = OP_SETCLIENTID;
    memset(op.opsetclientid.client.verifier, 0x5A, NFS4_VERIFIER_SIZE);
    op.opsetclientid.client.id.data                      = (void *) owner;
    op.opsetclientid.client.id.len                       = (uint32_t) strlen(owner);
    op.opsetclientid.callback.cb_program                 = 0x40000000;
    op.opsetclientid.callback.cb_location.na_r_netid.str = netid;
    op.opsetclientid.callback.cb_location.na_r_netid.len = 3;
    op.opsetclientid.callback.cb_location.na_r_addr.str  = addr;
    op.opsetclientid.callback.cb_location.na_r_addr.len  = (uint32_t) strlen(addr);
    op.opsetclientid.callback_ident                      = 1;
    p                                                    = call40(env, &op);
    if (p.status != NFS4_OK) {
        fprintf(stderr, "SETCLIENTID(%s) failed: %u\n", owner, p.status);
        exit(2);
    }
    clientid = p.clientid;

    memset(&op, 0, sizeof(op));
    op.argop                          = OP_SETCLIENTID_CONFIRM;
    op.opsetclientid_confirm.clientid = clientid;
    memcpy(op.opsetclientid_confirm.setclientid_confirm, p.confirm, NFS4_VERIFIER_SIZE);
    p = call40(env, &op);
    if (p.status != NFS4_OK) {
        fprintf(stderr, "SETCLIENTID_CONFIRM(%s) failed: %u\n", owner, p.status);
        exit(2);
    }
    return clientid;
} /* register40 */

static uint32_t
renew40(
    struct mbt_env *env,
    uint64_t        clientid)
{
    struct nfs_argop4 op;

    memset(&op, 0, sizeof(op));
    op.argop            = OP_RENEW;
    op.oprenew.clientid = clientid;
    return call40(env, &op).status;
} /* renew40 */

int
main(void)
{
    struct mbt_env *env = malloc(sizeof(*env));
    uint64_t        before, after;
    uint32_t        st;
    char            buf[160];

    setvbuf(stdout, NULL, _IONBF, 0);
    umask(0);
    mbt_watchdog_arm(60);

    printf("# --- NFSv4.0 client IDs across a server restart (#1377) ---\n");

    /* Boot 1: client A registers and its lease is good. */
    mbt_env_start(env);
    before = register40(env, "restart-probe-client-A");
    st     = renew40(env, before);
    snprintf(buf, sizeof(buf), "RENEW(%#" PRIx64 ") = %u", before, st);
    expect("boot 1: client A's lease renews", st == NFS4_OK, buf);
    mbt_env_stop(env);

    /* Boot 2 (a fresh Generation): client B registers first. */
    mbt_env_start(env);
    after = register40(env, "restart-probe-client-B");
    snprintf(buf, sizeof(buf), "before %#" PRIx64 ", after %#" PRIx64, before, after);
    expect("boot 2: the new client's ID is not the old one", after != before, buf);

    /* Client A comes back with its old ID: it must be told its lease is gone,
     * never be renewed on client B's record. */
    st = renew40(env, before);
    snprintf(buf, sizeof(buf), "RENEW(%#" PRIx64 ") = %u, expected %u",
             before, st, NFS4ERR_STALE_CLIENTID);
    expect("boot 2: the pre-restart ID is stale", st == NFS4ERR_STALE_CLIENTID, buf);
    st = renew40(env, after);
    snprintf(buf, sizeof(buf), "RENEW(%#" PRIx64 ") = %u", after, st);
    expect("boot 2: client B's lease renews", st == NFS4_OK, buf);
    mbt_env_stop(env);
    free(env);

    if (failures) {
        fprintf(stderr, "%d client ID restart check(s) FAILED\n", failures);
        return 1;
    }
    printf("all client ID restart checks passed\n");
    return 0;
} /* main */
