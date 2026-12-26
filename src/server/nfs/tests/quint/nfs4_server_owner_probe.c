/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * The NFSv4.1 EXCHANGE_ID server owner and scope (RFC 8881 sec 2.10.5).
 *
 * By default the server-owner major id is the 8-byte server scope.  With
 * server.protocols.nfs.server_owner_major set, the major id is exactly the
 * configured bytes and the scope and minor id are unchanged.  Servers that
 * share a scope and change the major id on every start rely on this: a client
 * that sees the same scope and a new major id reclaims its state.
 */

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"

#define OWNER_PROBE_MAX 1024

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

struct owner_rep {
    int      done;
    int      rpc_err;
    uint32_t status;
    uint8_t  major[OWNER_PROBE_MAX];
    uint32_t major_len;
    uint8_t  scope[OWNER_PROBE_MAX];
    uint32_t scope_len;
    uint64_t minor;
};

static void
owner_rep_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct owner_rep *p = private_data;

    (void) evpl;
    (void) verf;
    p->rpc_err = status;
    if (status == 0) {
        p->status = reply->status;
        if (reply->num_resarray == 1 &&
            reply->resarray[0].resop == OP_EXCHANGE_ID &&
            reply->resarray[0].opexchange_id.eir_status == NFS4_OK) {
            const struct EXCHANGE_ID4resok *ok = &reply->resarray[0].opexchange_id.eir_resok4;

            if (ok->eir_server_owner.so_major_id.len <= OWNER_PROBE_MAX &&
                ok->eir_server_scope.len <= OWNER_PROBE_MAX) {
                p->major_len = ok->eir_server_owner.so_major_id.len;
                memcpy(p->major, ok->eir_server_owner.so_major_id.data, p->major_len);
                p->scope_len = ok->eir_server_scope.len;
                memcpy(p->scope, ok->eir_server_scope.data, p->scope_len);
                p->minor = ok->eir_server_owner.so_minor_id;
            }
        }
    }
    p->done = 1;
} /* owner_rep_cb */

/* One EXCHANGE_ID over NFSv4.1 on the env's own connection. */
static struct owner_rep
exchange_id(
    struct mbt_env *env,
    const char     *owner)
{
    struct COMPOUND4args args;
    struct nfs_argop4    op;
    struct owner_rep     p;

    memset(&p, 0, sizeof(p));
    memset(&op, 0, sizeof(op));
    op.argop = OP_EXCHANGE_ID;
    memset(op.opexchange_id.eia_clientowner.co_verifier, 1, NFS4_VERIFIER_SIZE);
    op.opexchange_id.eia_clientowner.co_ownerid.data = (void *) owner;
    op.opexchange_id.eia_clientowner.co_ownerid.len  = (uint32_t) strlen(owner);
    op.opexchange_id.eia_state_protect.spa_how       = SP4_NONE;

    memset(&args, 0, sizeof(args));
    args.minorversion = 1;
    args.argarray     = &op;
    args.num_argarray = 1;
    env->nfs_v4.send_call_NFSPROC4_COMPOUND(&env->nfs_v4.rpc2, env->evpl,
                                            env->nfs_conn, &env->cred, &args,
                                            0, 0, NULL, 0, 0, owner_rep_cb, &p);
    while (!p.done) {
        evpl_continue(env->evpl);
    }
    if (p.rpc_err) {
        fprintf(stderr, "transport error %d\n", p.rpc_err);
        exit(2);
    }
    if (p.status != NFS4_OK) {
        fprintf(stderr, "EXCHANGE_ID(%s) failed: %u\n", owner, p.status);
        exit(2);
    }
    return p;
} /* exchange_id */

int
main(void)
{
    struct mbt_env     *env      = malloc(sizeof(*env));
    const uint64_t      scope    = 42;
    const char          major1[] = "17-0123456789abcdef";
    const char          major2[] = "17-fedcba9876543210";
    struct mbt_env_opts opts;
    struct owner_rep    def, set1, set2;
    char                buf[160];

    setvbuf(stdout, NULL, _IONBF, 0);
    umask(0);
    mbt_watchdog_arm(60);

    printf("# --- NFSv4.1 EXCHANGE_ID server owner and scope ---\n");

    /* Default: the major id is the 8-byte scope. */
    mbt_env_start(env);
    def = exchange_id(env, "server-owner-probe-client");
    mbt_env_stop(env);
    snprintf(buf, sizeof(buf), "major len %u, scope len %u", def.major_len, def.scope_len);
    expect("default: the major id is the scope",
           def.major_len == sizeof(scope) && memcmp(def.major, &scope, sizeof(scope)) == 0, buf);
    expect("default: the scope is 42",
           def.scope_len == sizeof(scope) && memcmp(def.scope, &scope, sizeof(scope)) == 0, buf);

    /* Set: the major id is the configured bytes, nothing else changes. */
    memset(&opts, 0, sizeof(opts));
    opts.server_owner_major = major1;
    mbt_env_start_opts(env, &opts);
    set1 = exchange_id(env, "server-owner-probe-client");
    mbt_env_stop(env);
    snprintf(buf, sizeof(buf), "major \"%.*s\"", (int) set1.major_len, (const char *) set1.major);
    expect("set: the major id is the configured bytes",
           set1.major_len == strlen(major1) && memcmp(set1.major, major1, set1.major_len) == 0, buf);
    expect("set: the scope is unchanged",
           set1.scope_len == def.scope_len && memcmp(set1.scope, def.scope, def.scope_len) == 0,
           "scope as by default");
    snprintf(buf, sizeof(buf), "minor %" PRIu64 ", default %" PRIu64, set1.minor, def.minor);
    expect("set: the minor id is unchanged", set1.minor == def.minor, buf);

    /* A new start with a new value: same scope, new major id. */
    opts.server_owner_major = major2;
    mbt_env_start_opts(env, &opts);
    set2 = exchange_id(env, "server-owner-probe-client");
    mbt_env_stop(env);
    snprintf(buf, sizeof(buf), "major \"%.*s\"", (int) set2.major_len, (const char *) set2.major);
    expect("restart: the major id is the new value",
           set2.major_len == strlen(major2) && memcmp(set2.major, major2, set2.major_len) == 0, buf);
    expect("restart: the scope is unchanged",
           set2.scope_len == set1.scope_len && memcmp(set2.scope, set1.scope, set1.scope_len) == 0,
           "scope as before the restart");
    free(env);

    if (failures) {
        fprintf(stderr, "%d server owner check(s) FAILED\n", failures);
        return 1;
    }
    printf("all server owner checks passed\n");
    return 0;
} /* main */
