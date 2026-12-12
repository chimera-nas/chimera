// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * A stateid belongs to the client it was issued to.  On NFSv4.1 the session
 * names the client of a request, and no other client may use the stateid.  An
 * NFSv4.0 request names no client, so there the RPCSEC_GSS acceptor of the
 * request that created the state is compared.  To a request outside the scope
 * the stateid does not exist (NFS4ERR_BAD_STATEID), and the state is left
 * exactly as it was.
 *
 * Client records are registered as EXCHANGE_ID and SETCLIENTID do: client A
 * under one acceptor, once per minor version, and client B under another.  A
 * holds an open and a lock.  Requests under B's acceptor then present A's
 * stateids to the real op handlers: on NFSv4.1 with B's session, and on NFSv4.0
 * with no session.  Each case checks the answer and that A's state is
 * untouched.
 *
 * The handlers run on hand-built requests, as in test_locku_split.c; with
 * thread.active set the compound completion only records the status.
 *
 * The state table is then checked directly for every kind of state, for the
 * acceptor rules and for the CLOSE replay cache.  Last, the checks every
 * NFSv4.1 request runs must not take the client table's lock: they are run
 * with that lock held, so taking it would hang the test until its CTest timeout.
 */

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "evpl/evpl.h"
#include "vfs/vfs.h"
#include "vfs/vfs_internal.h"
#include "vfs/sdk/vfs_cred.h"
#include "common/logging.h"
#include "prometheus-c.h"

#include "nfs_common.h"
#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "nfs4_state.h"
#include "nfs4_stateid.h"
#include "nfs4_status.h"

#define ACC_A "nfs/one.example@EXAMPLE.COM"
#define ACC_B "nfs/two.example@EXAMPLE.COM"

static int failures;

/* Checks are explicit rather than assert()-based: release builds define
 * NDEBUG.  A failed check is counted, not fatal, so every case reports. */
#define CHECK(cond, name)                                                  \
        do {                                                               \
            if (cond) {                                                    \
                fprintf(stderr, "  PASS: %s\n", name);                     \
            } else {                                                       \
                fprintf(stderr, "  FAIL: %s (%s:%d)\n", name, __FILE__,    \
                        __LINE__);                                         \
                failures++;                                                \
            }                                                              \
        } while (0)

#define REQUIRE(cond, name) do {                                           \
            if (!(cond)) {                                                 \
                fprintf(stderr, "  SETUP FAILED: %s (%s:%d)\n", name,      \
                        __FILE__, __LINE__);                               \
                abort();                                                   \
            }                                                              \
} while (0)

/* Referenced from nfs4_callback.c (linked in); unused here. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

struct env {
    struct evpl                      *evpl;
    struct chimera_vfs               *vfs;
    struct chimera_vfs_thread        *vfs_thread;
    struct prometheus_metrics        *metrics;
    struct chimera_server_nfs_shared *shared;
    struct chimera_server_nfs_thread  thread;
    struct nfs_client                *client_a;     /* 4.1 */
    struct nfs_client                *client_a40;   /* 4.0 */
    struct nfs_client                *client_b;
    struct nfs4_session              *session_b;
};

static uint32_t next_clientid_seq = 300000;

/* Register and confirm `owner` under `acceptor`, as EXCHANGE_ID and
 * CREATE_SESSION do, and return the record's state client.  When that replaces
 * the record of an earlier instance of the client, `replaced` is its state
 * client, for the caller to destroy. */
static struct nfs_client *
register_instance(
    struct nfs4_client_table *table,
    const char               *owner,
    const char               *acceptor,
    uint8_t                   minor,
    uint64_t                  verifier,
    struct nfs_client       **replaced)
{
    struct nfs4_client_principal   p;
    struct nfs4_exchange_id_result r;
    struct nfs4_client            *c;
    uint8_t                        key[NFS4_OPAQUE_LIMIT];
    uint32_t                       key_len;
    uint64_t                       candidate;

    memset(&p, 0, sizeof(p));
    p.flavor   = 6; /* RPCSEC_GSS */
    p.acceptor = acceptor;

    candidate = (1ULL << 60) | (1ULL << 48) | (1ULL << 24) |
        (uint64_t) next_clientid_seq++;

    REQUIRE(nfs4_client_owner_scope(key, &key_len, owner, strlen(owner),
                                    acceptor) == 0, "owner scope");
    memset(&r, 0, sizeof(r));
    nfs4_client_exchange_id(table, key, (int) key_len, verifier, &p, false,
                            minor, candidate, &r);
    REQUIRE(r.status == NFS4_OK, "exchange_id");
    REQUIRE(nfs4_client_confirm(table, r.clientid, replaced), "confirm");

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &r.clientid, sizeof(r.clientid), c);
    REQUIRE(c && c->unified, "record and its state client");
    REQUIRE(strcmp(c->nfs4_client_acceptor, acceptor) == 0, "record acceptor");
    return c->unified;
} /* register_instance */

static struct nfs_client *
register_client(
    struct nfs4_client_table *table,
    const char               *owner,
    const char               *acceptor,
    uint8_t                   minor)
{
    struct nfs_client *replaced = NULL;
    struct nfs_client *client   = register_instance(table, owner, acceptor,
                                                    minor, 0x1234, &replaced);

    REQUIRE(replaced == NULL, "a new client");
    return client;
} /* register_client */

static void
env_open(struct env *env)
{
    struct chimera_vfs_module_cfg module_cfgs[2];

    memset(env, 0, sizeof(*env));

    env->metrics = prometheus_metrics_create(NULL, NULL, 0);
    REQUIRE(env->metrics != NULL, "metrics");

    memset(module_cfgs, 0, sizeof(module_cfgs));
    strncpy(module_cfgs[0].module_name, "memfs",
            sizeof(module_cfgs[0].module_name) - 1);
    strncpy(module_cfgs[1].module_name, "memkv",
            sizeof(module_cfgs[1].module_name) - 1);

    env->evpl = evpl_create(NULL);
    REQUIRE(env->evpl != NULL, "evpl");
    env->vfs = chimera_vfs_init(0, 0, module_cfgs, 2, "memkv", 60, 0, 0, 0,
                                env->metrics);
    REQUIRE(env->vfs != NULL, "vfs");
    env->vfs_thread = chimera_vfs_thread_init(env->evpl, env->vfs);
    REQUIRE(env->vfs_thread != NULL, "vfs thread");

    env->shared = calloc(1, sizeof(*env->shared));
    REQUIRE(env->shared != NULL, "shared");
    nfs4_client_table_init(&env->shared->nfs4_shared_clients);
    nfs_state_table_init(&env->shared->nfs4_state_table, 1);
    nfs_layout_table_init(&env->shared->nfs4_layout_table);
    /* No restart to recover from: LOCK is not held off by a grace period. */
    evpl_mutex_init(&env->shared->nfs4_recovery.lock, NULL);
    env->shared->nfs4_recovery.persistence_disabled = true;

    env->thread.shared     = env->shared;
    env->thread.vfs_thread = env->vfs_thread;
    env->thread.vfs        = env->vfs;
    env->thread.evpl       = env->evpl;
    env->thread.active     = 1;

    env->client_a = register_client(&env->shared->nfs4_shared_clients,
                                    "host-a", ACC_A, 1);
    env->client_a40 = register_client(&env->shared->nfs4_shared_clients,
                                      "host-a40", ACC_A, 0);
    env->client_b = register_client(&env->shared->nfs4_shared_clients,
                                    "host-b", ACC_B, 1);

    /* B's session, as SEQUENCE leaves it on a 4.1 request: only the client
     * it names is read by the handlers under test. */
    env->session_b = calloc(1, sizeof(*env->session_b));
    REQUIRE(env->session_b != NULL, "session");
    env->session_b->client_unified = env->client_b;
} /* env_open */

static void
env_close(struct env *env)
{
    nfs4_client_table_destroy_unified(&env->shared->nfs4_shared_clients,
                                      &env->shared->nfs4_state_table,
                                      env->vfs_thread);
    nfs4_client_table_free(&env->shared->nfs4_shared_clients);
    nfs_state_table_free(&env->shared->nfs4_state_table, env->vfs_thread);
    nfs_layout_table_destroy(&env->shared->nfs4_layout_table);
    evpl_mutex_destroy(&env->shared->nfs4_recovery.lock);
    free(env->session_b);
    free(env->shared);
    chimera_vfs_thread_destroy(env->vfs_thread);
    chimera_vfs_destroy(env->vfs);
    evpl_destroy(env->evpl);
    prometheus_metrics_destroy(env->metrics);
} /* env_close */

/* Client A as a request of this minor version knows it. */
static struct nfs_client *
client_a_of(
    struct env *env,
    int         minorversion)
{
    return minorversion ? env->client_a : env->client_a40;
} /* client_a_of */

/* An open of `client` by a request under `acceptor`, under a fresh open owner,
 * and optionally a lock on it. */
static struct nfs_open_state *
make_open_under(
    struct env        *env,
    struct nfs_client *client,
    const char        *acceptor,
    const char        *owner_name,
    struct stateid4   *open_sid,
    struct stateid4   *lock_sid)
{
    struct nfs_open_owner *oo;
    struct nfs_open_state *os;
    struct nfs_lock_owner *lo;
    struct nfs_lock_state *ls;
    struct stateid4        sid;
    bool                   created;
    uint8_t                fh[4] = { 0x5A, 0x1D, 0x00, 0x01 };

    oo = nfs_open_owner_find_or_create(client, owner_name, strlen(owner_name),
                                       &created);
    os = nfs_open_state_create(oo, 0, NULL, 0, acceptor, fh, sizeof(fh),
                               OPEN4_SHARE_ACCESS_BOTH, OPEN4_SHARE_DENY_NONE,
                               NULL, &env->shared->nfs4_state_table, open_sid);
    REQUIRE(os != NULL, "open state");
    /* As A's OPEN_CONFIRM would leave it on 4.0. */
    oo->confirmed = true;
    if (lock_sid) {
        lo = nfs_lock_owner_find_or_create(client, owner_name,
                                           strlen(owner_name), &created);
        ls = nfs_lock_state_create(lo, os, NULL, &env->shared->nfs4_state_table,
                                   &sid);
        REQUIRE(ls != NULL, "lock state");
        *lock_sid = sid;
        nfs_lock_owner_put(lo);
    }
    nfs_open_owner_put(oo);
    return os;
} /* make_open_under */

static struct nfs_open_state *
make_open(
    struct env        *env,
    struct nfs_client *client,
    const char        *owner_name,
    struct stateid4   *open_sid,
    struct stateid4   *lock_sid)
{
    return make_open_under(env, client, client->scope_acceptor, owner_name,
                           open_sid, lock_sid);
} /* make_open */

/* Whether `sid` still names live state of `want_type`. */
static bool
state_alive(
    struct env            *env,
    const struct stateid4 *sid,
    uint8_t                want_type)
{
    void    *state;
    uint8_t  type;
    nfsstat4 status;

    status = nfs_state_table_acquire(&env->shared->nfs4_state_table, sid,
                                     want_type, &state, &type);
    if (status != NFS4_OK) {
        return false;
    }
    nfs_state_table_release(&env->shared->nfs4_state_table, state, type,
                            env->vfs_thread);
    return true;
} /* state_alive */

struct call {
    struct nfs_request   req;
    struct COMPOUND4args args_compound;
    struct nfs_argop4    argop;
    struct nfs_resop4    resop;
};

/* A one-op request under B's acceptor: NFSv4.1 with B's session, or NFSv4.0 with
 * none.  A current file handle is set (an FH of B's own would pass PUTFH). */
static void
call_init(
    struct env  *env,
    struct call *c,
    int          minorversion)
{
    memset(c, 0, sizeof(*c));
    c->args_compound.num_argarray    = 1;
    c->args_compound.argarray        = &c->argop;
    c->req.res_compound.resarray     = &c->resop;
    c->req.res_compound.num_resarray = 1;
    c->req.thread                    = &env->thread;
    c->req.args_compound             = &c->args_compound;
    c->req.minorversion              = (uint8_t) minorversion;
    c->req.session                   = minorversion ? env->session_b : NULL;
    c->req.acceptor_principal        = ACC_B;
    c->req.principal_flavor          = 6;
    c->req.principal_machinename     = "host-b";
    c->req.principal_machinename_len = 6;
    c->req.fhlen                     = 4;
    c->req.index                     = 0;
    env->thread.again                = 0;
} /* call_init */

static void
test_reference_check(struct env *env)
{
    struct nfs_open_state *os;
    struct stateid4        open_sid;

    fprintf(stderr, "\nREAD and WRITE on 4.1 compare the state's client with "
            "the session's\n");
    os = make_open(env, env->client_a, "owner-ref", &open_sid, NULL);
    CHECK(nfs_state_check_client(os, NFS4_SLOT_TYPE_OPEN, env->client_b) ==
          NFS4ERR_BAD_STATEID, "B's session client is refused A's open");
    /* For the record: with no session (4.0) the owner check has nothing to
     * compare and passes, so it cannot be what fences 4.0. */
    fprintf(stderr, "  note: with no session the owner check answers %d\n",
            nfs_state_check_client(os, NFS4_SLOT_TYPE_OPEN, NULL));
} /* test_reference_check */

static void
test_close(
    struct env *env,
    int         minorversion)
{
    struct call            c;
    struct nfs_open_state *os;
    struct stateid4        open_sid;
    char                   name[96];

    fprintf(stderr, "\nCLOSE on 4.%d: acceptor B presents A's open stateid\n",
            minorversion);
    snprintf(name, sizeof(name), "owner-close-%d", minorversion);
    os = make_open(env, client_a_of(env, minorversion), name, &open_sid, NULL);

    call_init(env, &c, minorversion);
    c.argop.argop                = OP_CLOSE;
    c.argop.opclose.open_stateid = open_sid;
    /* 4.0: the next owner seqid, as the owner's own CLOSE would carry. */
    c.argop.opclose.seqid = os->owner->seqid + 1;

    chimera_nfs4_close(&env->thread, &c.req, &c.argop, &c.resop);
    fprintf(stderr, "  answer: %d\n", c.resop.opclose.status);

    CHECK(c.resop.opclose.status == NFS4ERR_BAD_STATEID, "answered BAD_STATEID");
    CHECK(state_alive(env, &open_sid, NFS4_SLOT_TYPE_OPEN), "A's open is still there");
} /* test_close */

static void
test_open_downgrade(
    struct env *env,
    int         minorversion)
{
    struct call            c;
    struct nfs_open_state *os;
    struct stateid4        open_sid;
    char                   name[96];
    uint32_t               seqid;

    fprintf(stderr, "\nOPEN_DOWNGRADE on 4.%d: acceptor B presents A's open stateid\n",
            minorversion);
    snprintf(name, sizeof(name), "owner-downgrade-%d", minorversion);
    os = make_open(env, client_a_of(env, minorversion), name, &open_sid, NULL);

    call_init(env, &c, minorversion);
    c.argop.argop                         = OP_OPEN_DOWNGRADE;
    c.argop.opopen_downgrade.open_stateid = open_sid;
    c.argop.opopen_downgrade.seqid        = os->owner->seqid + 1;
    /* A downgrade A itself could make: to the access it opened with (a
     * downgrade must name a pair the owner has opened).  Accepting it
     * advances the open's seqid. */
    c.argop.opopen_downgrade.share_access = OPEN4_SHARE_ACCESS_BOTH;
    c.argop.opopen_downgrade.share_deny   = OPEN4_SHARE_DENY_NONE;

    seqid = os->seqid;
    chimera_nfs4_open_downgrade(&env->thread, &c.req, &c.argop, &c.resop);
    fprintf(stderr, "  answer: %d, A's open seqid %u -> %u\n",
            c.resop.opopen_downgrade.status, seqid, os->seqid);

    CHECK(c.resop.opopen_downgrade.status == NFS4ERR_BAD_STATEID,
          "answered BAD_STATEID");
    CHECK(os->seqid == seqid, "A's open stateid did not advance");
} /* test_open_downgrade */

static void
test_free_stateid(struct env *env)
{
    struct call     c;
    struct stateid4 open_sid, lock_sid;

    fprintf(stderr, "\nFREE_STATEID on 4.1: acceptor B presents A's lock stateid\n");
    (void) make_open(env, env->client_a, "owner-free", &open_sid, &lock_sid);

    call_init(env, &c, 1);
    c.argop.argop                      = OP_FREE_STATEID;
    c.argop.opfree_stateid.fsa_stateid = lock_sid;

    chimera_nfs4_free_stateid(&env->thread, &c.req, &c.argop, &c.resop);
    fprintf(stderr, "  answer: %d\n", c.resop.opfree_stateid.fsr_status);

    CHECK(c.resop.opfree_stateid.fsr_status == NFS4ERR_BAD_STATEID,
          "answered BAD_STATEID");
    CHECK(state_alive(env, &lock_sid, NFS4_SLOT_TYPE_LOCK), "A's lock is still there");
} /* test_free_stateid */

/* The remaining handlers that use A's state by stateid, each in turn. */
static void
test_other_handlers(struct env *env)
{
    struct call            c;
    struct nfs_client     *a;
    struct nfs_open_state *os;
    struct stateid4        open_sid, lock_sid, deleg_sid;
    uint8_t                fh[4] = { 0x5A, 0x1D, 0x00, 0x02 };
    int                    minor;

    for (minor = 0; minor <= 1; minor++) {
        fprintf(stderr, "\nLOCKU, LOCK and DELEGRETURN on 4.%d: acceptor B presents "
                "A's stateids\n", minor);
        a  = client_a_of(env, minor);
        os = make_open(env, a, "other", &open_sid, &lock_sid);

        call_init(env, &c, minor);
        c.argop.argop                = OP_LOCKU;
        c.argop.oplocku.locktype     = WRITE_LT;
        c.argop.oplocku.lock_stateid = lock_sid;
        c.argop.oplocku.seqid        = 1;
        c.argop.oplocku.length       = 4;
        chimera_nfs4_locku(&env->thread, &c.req, &c.argop, &c.resop);
        CHECK(c.resop.oplocku.status == NFS4ERR_BAD_STATEID, "LOCKU refused");

        call_init(env, &c, minor);
        c.argop.argop                                 = OP_LOCK;
        c.argop.oplock.locktype                       = WRITE_LT;
        c.argop.oplock.length                         = 4;
        c.argop.oplock.locker.new_lock_owner          = 0;
        c.argop.oplock.locker.lock_owner.lock_stateid = lock_sid;
        c.argop.oplock.locker.lock_owner.lock_seqid   = 1;
        chimera_nfs4_lock(&env->thread, &c.req, &c.argop, &c.resop);
        CHECK(c.resop.oplock.status == NFS4ERR_BAD_STATEID,
              "LOCK of an existing lock owner refused");

        call_init(env, &c, minor);
        c.argop.argop                                          = OP_LOCK;
        c.argop.oplock.locktype                                = WRITE_LT;
        c.argop.oplock.length                                  = 4;
        c.argop.oplock.locker.new_lock_owner                   = 1;
        c.argop.oplock.locker.open_owner.open_stateid          = open_sid;
        c.argop.oplock.locker.open_owner.open_seqid            = os->owner->seqid + 1;
        c.argop.oplock.locker.open_owner.lock_owner.clientid   = a->client_id;
        c.argop.oplock.locker.open_owner.lock_owner.owner.data = "new";
        c.argop.oplock.locker.open_owner.lock_owner.owner.len  = 3;
        chimera_nfs4_lock(&env->thread, &c.req, &c.argop, &c.resop);
        CHECK(c.resop.oplock.status == NFS4ERR_BAD_STATEID,
              "LOCK of a new lock owner refused");

        fh[3]++;
        REQUIRE(nfs_delegation_create(a, ACC_A, OPEN_DELEGATE_READ, fh,
                                      sizeof(fh), 7, 0,
                                      &env->shared->nfs4_state_table,
                                      &deleg_sid) != NULL, "delegation");
        call_init(env, &c, minor);
        c.argop.argop                       = OP_DELEGRETURN;
        c.argop.opdelegreturn.deleg_stateid = deleg_sid;
        chimera_nfs4_delegreturn(&env->thread, &c.req, &c.argop, &c.resop);
        CHECK(c.resop.opdelegreturn.status == NFS4ERR_BAD_STATEID,
              "DELEGRETURN refused");
        CHECK(state_alive(env, &deleg_sid, NFS4_SLOT_TYPE_DELEG),
              "A's delegation is still there");
    }

    fprintf(stderr, "\nOPEN_CONFIRM on 4.0: acceptor B presents A's open stateid\n");
    os                   = make_open(env, env->client_a40, "confirm", &open_sid, NULL);
    os->owner->confirmed = false;
    call_init(env, &c, 0);
    c.argop.argop                       = OP_OPEN_CONFIRM;
    c.argop.opopen_confirm.open_stateid = open_sid;
    c.argop.opopen_confirm.seqid        = os->owner->seqid + 1;
    chimera_nfs4_open_confirm(&env->thread, &c.req, &c.argop, &c.resop);
    CHECK(c.resop.opopen_confirm.status == NFS4ERR_BAD_STATEID, "refused");
    CHECK(!os->owner->confirmed, "A's open owner stays unconfirmed");

    /* The owner's own requests still work: acceptor A, no session. */
    call_init(env, &c, 0);
    c.req.acceptor_principal            = ACC_A;
    c.argop.argop                       = OP_OPEN_CONFIRM;
    c.argop.opopen_confirm.open_stateid = open_sid;
    c.argop.opopen_confirm.seqid        = os->owner->seqid + 1;
    chimera_nfs4_open_confirm(&env->thread, &c.req, &c.argop, &c.resop);
    CHECK(c.resop.opopen_confirm.status == NFS4_OK, "A's own is accepted");
} /* test_other_handlers */

/* Look `sid` up as a request under `acceptor`: of a 4.1 session of
 * `session_client`, or of NFSv4.0 when that is NULL. */
static nfsstat4
acquire(
    struct env            *env,
    const char            *acceptor,
    struct nfs_client     *session_client,
    const struct stateid4 *sid)
{
    struct nfs_state_table *table = &env->shared->nfs4_state_table;
    struct nfs_state_scope  scope = { acceptor, session_client != NULL, session_client };
    void                   *state;
    uint8_t                 type;
    nfsstat4                status;

    status = nfs_state_table_acquire_scoped(table, &scope, sid, 0, &state, &type);
    if (status == NFS4_OK) {
        nfs_state_table_release(table, state, type, env->vfs_thread);
    }
    return status;
} /* acquire */

/* Every kind of state: whose requests find it; then revoked, and with A's lease
 * reclaimed. */
static void
test_table(struct env *env)
{
    struct nfs_state_table  *table = &env->shared->nfs4_state_table;
    struct nfs_client       *a     = env->client_a;
    struct nfs_client       *b     = env->client_b;
    struct nfs_client       *same  = register_client(&env->shared->nfs4_shared_clients,
                                                     "host-same", ACC_A, 1);
    struct nfs_state_scope   scope_b = { ACC_B, true, b };
    struct nfs_state_scope   nobody  = { ACC_A, true, NULL };
    struct nfs_open_state   *os;
    struct nfs_delegation   *deleg;
    struct nfs_layout_state *ly;
    struct stateid4          sid[4], sid40[3];
    static const char *const kind[4] = { "open", "lock", "delegation", "layout" };
    uint8_t                  fh[4]   = { 0x5A, 0x1D, 0x01, 0x01 };
    void                    *state;
    uint8_t                  type;
    uint64_t                 touched;
    uint32_t                 refs;
    nfsstat4                 status = NFS4_OK;
    int                      i;

    os    = make_open(env, a, "table", &sid[0], &sid[1]);
    deleg = nfs_delegation_create(a, ACC_A, OPEN_DELEGATE_READ, fh, sizeof(fh),
                                  7, 0, table, &sid[2]);
    ly = nfs_layout_state_create(a, fh, sizeof(fh), 1, LAYOUTIOMODE4_RW, table,
                                 &env->shared->nfs4_layout_table, &sid[3], NULL,
                                 NULL, &status);
    REQUIRE(deleg && ly, "delegation and layout");

    for (i = 0; i < 4; i++) {
        fprintf(stderr, "\nstate table: %s of a 4.1 client\n", kind[i]);
        CHECK(acquire(env, ACC_A, a, &sid[i]) == NFS4_OK, "its own session");
        CHECK(acquire(env, NULL, a, &sid[i]) == NFS4_OK,
              "its own session, request without an acceptor");
        CHECK(acquire(env, ACC_B, b, &sid[i]) == NFS4ERR_BAD_STATEID,
              "a client of another acceptor");
        CHECK(acquire(env, NULL, b, &sid[i]) == NFS4ERR_BAD_STATEID,
              "the same, request without an acceptor");
        CHECK(acquire(env, ACC_A, same, &sid[i]) == NFS4ERR_BAD_STATEID,
              "another client of the same acceptor");
        CHECK(nfs_state_table_test(table, &sid[i], same) ==
              NFS4ERR_BAD_STATEID, "the same, by TEST_STATEID");
        CHECK(acquire(env, ACC_A, NULL, &sid[i]) == NFS4ERR_BAD_STATEID,
              "a 4.0 request under the same acceptor");
        CHECK(nfs_state_table_acquire_scoped(table, &nobody, &sid[i], 0, &state,
                                             &type) == NFS4ERR_BAD_STATEID,
              "a session without a client");
    }

    (void) make_open(env, env->client_a40, "table", &sid40[0], &sid40[1]);
    fh[3]++;
    REQUIRE(nfs_delegation_create(env->client_a40, ACC_A, OPEN_DELEGATE_READ, fh,
                                  sizeof(fh), 7, 0, table, &sid40[2]) != NULL,
            "4.0 delegation");
    for (i = 0; i < 3; i++) {
        fprintf(stderr, "\nstate table: %s of a 4.0 client\n", kind[i]);
        CHECK(acquire(env, ACC_A, NULL, &sid40[i]) == NFS4_OK, "same acceptor");
        CHECK(acquire(env, ACC_B, NULL, &sid40[i]) == NFS4ERR_BAD_STATEID,
              "another acceptor");
        CHECK(acquire(env, NULL, NULL, &sid40[i]) == NFS4ERR_BAD_STATEID,
              "no acceptor");
        CHECK(acquire(env, ACC_A, a, &sid40[i]) == NFS4ERR_BAD_STATEID,
              "a 4.1 session under the same acceptor");
    }

    fprintf(stderr, "\nstate table: a refused lookup leaves no trace\n");
    a->last_touch_ns = 1;
    touched          = a->last_touch_ns;
    refs             = atomic_load(&os->refcount);
    (void) acquire(env, ACC_B, b, &sid[0]);
    CHECK(a->last_touch_ns == touched, "A's lease is not renewed");
    CHECK(atomic_load(&os->refcount) == refs, "no reference is kept");
    a->last_touch_ns = nfs_lease_now_ns();

    fprintf(stderr, "\nstate table: a revoked delegation\n");
    atomic_store(&deleg->revoked, 1);
    atomic_fetch_add(&a->revoked_deleg_count, 1);
    CHECK(acquire(env, ACC_A, a, &sid[2]) == NFS4ERR_DELEG_REVOKED,
          "client A is told");
    CHECK(acquire(env, ACC_B, b, &sid[2]) == NFS4ERR_BAD_STATEID,
          "client B is not");
    CHECK(nfs_state_table_test(table, &sid[2], b) == NFS4ERR_BAD_STATEID,
          "nor by TEST_STATEID");
    CHECK(nfs_state_table_free_revoked_deleg(table, &scope_b, &sid[2],
                                             env->vfs_thread) ==
          NFS4ERR_BAD_STATEID, "client B cannot free it");
    CHECK(acquire(env, ACC_A, a, &sid[2]) == NFS4ERR_DELEG_REVOKED,
          "it is still there");

    fprintf(stderr, "\nstate table: A's lease is reclaimed\n");
    atomic_store(&a->reclaim_pending, 1);
    CHECK(acquire(env, ACC_A, a, &sid[0]) == NFS4ERR_EXPIRED,
          "client A is told");
    CHECK(acquire(env, ACC_B, b, &sid[0]) == NFS4ERR_BAD_STATEID,
          "client B is not");
    atomic_store(&a->reclaim_pending, 0);
} /* test_table */

/* The acceptor rules on NFSv4.0 and for a session, for a client registered
 * under `rec`, an open made by a request under `made`, and a request under
 * `acc`. */
static void
acceptor_case(
    struct env *env,
    const char *rec,
    const char *made,
    const char *acc)
{
    static uint64_t          next_id = 900;
    struct nfs_state_table  *table   = &env->shared->nfs4_state_table;
    struct nfs_state_scope   scope   = { acc, false, NULL };
    struct nfs4_replay_cache out;
    struct nfs4_session      sess;
    struct nfs_client       *client;
    struct nfs_open_state   *os;
    struct stateid4          sid;
    bool                     may_use    = !*rec || !*acc || !strcmp(rec, acc);
    bool                     may_manage = !*rec || !strcmp(rec, acc);
    bool                     may_state  = !strcmp(made, acc);

    fprintf(stderr, " registered under \"%s\", opened under \"%s\", request "
            "under \"%s\":\n", rec, made, acc);
    client = nfs_client_alloc(next_id, "acc", 3, next_id, 0);
    next_id++;
    nfs_client_set_scope(client, rec);
    os = make_open_under(env, client, made, "acc", &sid, NULL);
    CHECK((acquire(env, acc, NULL, &sid) == NFS4_OK) == may_state, "stateid");

    memset(&sess, 0, sizeof(sess));
    sess.client_unified = client;
    CHECK((nfs4_session_acceptor_check(&sess, acc) == NFS4_ACCEPTOR_OK) ==
          may_use, "SEQUENCE");
    CHECK(nfs4_session_may_manage(&sess, acc) == may_manage,
          "BIND_CONN_TO_SESSION, BACKCHANNEL_CTL, DESTROY_SESSION");

    nfs4_replay_record(&os->owner->replay, 5, OP_CLOSE, NFS4_OK, &sid);
    nfs_open_state_destroy(os, table, env->vfs_thread);
    CHECK((nfs_state_table_lookup_replay(table, &scope, &sid, OP_CLOSE, 5,
                                         &out) == NFS4_OK) == may_state,
          "CLOSE replay");
    nfs_client_destroy(client, table, env->vfs_thread, true);
} /* acceptor_case */

static void
test_acceptor_rules(struct env *env)
{
    static const char *const acc[3] = { "", ACC_A, ACC_B };
    int                      i, j, k;

    fprintf(stderr, "\nacceptor rules\n");
    for (i = 0; i < 2; i++) {
        for (j = 0; j < 3; j++) {
            for (k = 0; k < 3; k++) {
                acceptor_case(env, acc[i], acc[j], acc[k]);
            }
        }
    }
} /* test_acceptor_rules */

/* A client that registered with EXCHANGE_ID and then sends SETCLIENTID with the
 * same owner, verifier and principal keeps its record, and must be able to use
 * the stateids it gets on NFSv4.0. */
static void
test_minor_change(struct env *env)
{
    struct nfs4_client_table      *table = &env->shared->nfs4_shared_clients;
    struct nfs4_client_principal   p;
    struct nfs4_setclientid_result r;
    struct nfs_client             *c;
    struct stateid4                sid;
    uint8_t                        key[NFS4_OPAQUE_LIMIT];
    uint32_t                       key_len;

    fprintf(stderr, "\na 4.1 client that sends SETCLIENTID\n");
    c = register_client(table, "host-minor", ACC_A, 1);
    (void) make_open(env, c, "minor", &sid, NULL);
    CHECK(acquire(env, ACC_A, NULL, &sid) == NFS4ERR_BAD_STATEID,
          "a 4.0 request is refused before");

    memset(&p, 0, sizeof(p));
    p.flavor   = 6; /* RPCSEC_GSS */
    p.acceptor = ACC_A;
    REQUIRE(nfs4_client_owner_scope(key, &key_len, "host-minor", 10, ACC_A) ==
            0, "owner scope");
    memset(&r, 0, sizeof(r));
    nfs4_client_setclientid(table, key, (int) key_len, 0x1234, &p, 0,
                            next_clientid_seq++, &r);
    REQUIRE(r.status == NFS4_OK && r.clientid == c->client_id, "same record");
    CHECK(acquire(env, ACC_A, NULL, &sid) == NFS4_OK, "and accepted after");
    CHECK(acquire(env, ACC_A, c, &sid) == NFS4_OK, "its session still works");
    CHECK(acquire(env, ACC_B, NULL, &sid) == NFS4ERR_BAD_STATEID,
          "another acceptor is refused");
} /* test_minor_change */

/* A session outlives its client record: SEQUENCE must refuse it. */
static void
test_record_gone(struct env *env)
{
    struct nfs4_client_table *table = &env->shared->nfs4_shared_clients;
    struct nfs4_session       sess;
    struct nfs_client        *c;

    fprintf(stderr, "\na session whose client record is gone\n");
    memset(&sess, 0, sizeof(sess));
    CHECK(nfs4_session_acceptor_check(&sess, ACC_B) ==
          NFS4_ACCEPTOR_NO_CLIENT, "no client at all");

    c                   = nfs_client_get(register_client(table, "host-gone", ACC_B, 1));
    sess.client_unified = c;
    CHECK(nfs4_session_acceptor_check(&sess, ACC_B) == NFS4_ACCEPTOR_OK,
          "accepted while the record is there");
    nfs4_client_table_destroy_unified(table, &env->shared->nfs4_state_table,
                                      env->vfs_thread);
    CHECK(nfs4_session_acceptor_check(&sess, ACC_B) ==
          NFS4_ACCEPTOR_NO_CLIENT, "refused once it is gone");
    CHECK(nfs4_session_acceptor_check(&sess, ACC_A) ==
          NFS4_ACCEPTOR_NO_CLIENT, "and gone wins over a wrong acceptor");
    CHECK(nfs4_session_acceptor_check(&sess, NULL) ==
          NFS4_ACCEPTOR_NO_CLIENT, "and over none");
    nfs_client_put(c);
} /* test_record_gone */

/* A client restarts, and its new record replaces the old one: the old session
 * is refused from then on, and only the client's own acceptor learns that the
 * old stateid expired. */
static void
test_client_restarted(struct env *env)
{
    struct nfs4_client_table *table = &env->shared->nfs4_shared_clients;
    struct nfs4_session       sess;
    struct nfs_client        *replaced = NULL;
    struct nfs_client        *c;
    struct stateid4           sid;

    fprintf(stderr, "\na client whose record a restart replaced\n");
    c = nfs_client_get(register_client(table, "host-restart", ACC_A, 1));
    (void) make_open(env, c, "restart", &sid, NULL);
    memset(&sess, 0, sizeof(sess));
    sess.client_unified = c;
    CHECK(nfs4_session_acceptor_check(&sess, ACC_A) == NFS4_ACCEPTOR_OK,
          "its session is accepted before");
    (void) register_instance(table, "host-restart", ACC_A, 1, 0x5678, &replaced);
    REQUIRE(replaced == c, "the old instance is handed out");
    nfs_client_destroy(replaced, &env->shared->nfs4_state_table,
                       env->vfs_thread, false);
    CHECK(nfs4_session_acceptor_check(&sess, ACC_A) ==
          NFS4_ACCEPTOR_NO_CLIENT, "and refused after");
    CHECK(acquire(env, ACC_A, NULL, &sid) == NFS4ERR_EXPIRED,
          "acceptor A is told its stateid expired");
    CHECK(acquire(env, ACC_B, NULL, &sid) == NFS4ERR_BAD_STATEID,
          "acceptor B is not");
    CHECK(acquire(env, NULL, NULL, &sid) == NFS4ERR_BAD_STATEID,
          "nor is a 4.0 request without an acceptor");
    CHECK(acquire(env, NULL, env->client_a, &sid) == NFS4ERR_EXPIRED,
          "one of a 4.1 session is: its client may use AUTH_SYS too");
    CHECK(nfs_state_table_test(&env->shared->nfs4_state_table, &sid,
                               env->client_a) == NFS4ERR_EXPIRED,
          "TEST_STATEID tells acceptor A");
    CHECK(nfs_state_table_test(&env->shared->nfs4_state_table, &sid,
                               env->client_b) == NFS4ERR_BAD_STATEID,
          "and not acceptor B");
    nfs_client_put(c);
} /* test_client_restarted */

/* An operation of a client's session may still be running when the client is
 * destroyed.  It must not leave state behind on it: nothing would ever remove
 * that state, and the lookup would read its client after the last session let
 * go of it. */
static void
test_create_after_destroy(struct env *env)
{
    static const uint8_t      fh[]     = "late-fh";
    struct nfs4_client_table *table    = &env->shared->nfs4_shared_clients;
    struct nfs_state_table   *st       = &env->shared->nfs4_state_table;
    struct nfs_client        *replaced = NULL;
    struct nfs_client        *c;
    struct nfs_open_owner    *oo;
    struct nfs_open_state    *os;
    struct nfs_delegation    *deleg;
    struct nfs_layout_state  *ly;
    struct stateid4           sid[3];
    nfsstat4                  status = NFS4_OK;
    bool                      created;

    fprintf(stderr, "\nstate created after the client was destroyed\n");
    c = nfs_client_get(register_client(table, "host-late", ACC_A, 1));
    (void) register_instance(table, "host-late", ACC_A, 1, 0x5678, &replaced);
    REQUIRE(replaced == c, "the old instance is handed out");
    nfs_client_destroy(replaced, st, env->vfs_thread, false);

    ly = nfs_layout_state_create(c, fh, sizeof(fh), 1, LAYOUTIOMODE4_RW, st,
                                 &env->shared->nfs4_layout_table, &sid[0],
                                 env->vfs_thread, NULL, &status);
    CHECK(ly == NULL && status == NFS4ERR_LAYOUTUNAVAILABLE,
          "a layout is refused");
    deleg = nfs_delegation_create(c, ACC_A, OPEN_DELEGATE_READ, fh, sizeof(fh), 7, 0,
                                  st, &sid[1]);
    CHECK(deleg == NULL, "a delegation is refused");
    oo = nfs_open_owner_find_or_create(c, "late", 4, &created);
    os = nfs_open_state_create(oo, 0, NULL, 0, ACC_A, fh, sizeof(fh),
                               OPEN4_SHARE_ACCESS_READ, OPEN4_SHARE_DENY_NONE,
                               NULL, st, &sid[2]);
    CHECK(os == NULL, "an open is refused");
    nfs_open_owner_put(oo);

    /* The last session goes; any state left would now name a freed client. */
    nfs_client_put(c);
    if (ly) {
        (void) acquire(env, ACC_A, NULL, &sid[0]);
    }
    if (deleg) {
        (void) acquire(env, ACC_A, NULL, &sid[1]);
    }
    if (os) {
        (void) acquire(env, ACC_A, NULL, &sid[2]);
    }
} /* test_create_after_destroy */

/* Taking the client table's lock on the way of every request is what this
 * must not do; it is held here, so doing so hangs until the CTest timeout. */
static void
test_no_table_lock(struct env *env)
{
    struct nfs4_client_table *table = &env->shared->nfs4_shared_clients;
    struct nfs4_session       sess;
    struct stateid4           sid, sid40;

    fprintf(stderr, "\nthe per-request checks take no client table lock\n");
    (void) make_open(env, env->client_a, "cost", &sid, NULL);
    (void) make_open(env, env->client_a40, "cost", &sid40, NULL);
    memset(&sess, 0, sizeof(sess));
    sess.client_unified = env->client_a;

    evpl_mutex_lock(&table->nfs4_ct_lock);
    CHECK(nfs4_session_acceptor_check(&sess, ACC_A) == NFS4_ACCEPTOR_OK,
          "SEQUENCE's check");
    CHECK(acquire(env, ACC_A, env->client_a, &sid) == NFS4_OK,
          "stateid on A's session");
    CHECK(acquire(env, ACC_A, NULL, &sid40) == NFS4_OK, "stateid on 4.0");
    CHECK(acquire(env, ACC_B, NULL, &sid40) == NFS4ERR_BAD_STATEID,
          "refused stateid");
    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* test_no_table_lock */

int
main(
    int    argc,
    char **argv)
{
    struct env env;

    (void) argc;
    (void) argv;
    chimera_log_init();
    env_open(&env);

    test_reference_check(&env);
    test_close(&env, 1);
    test_close(&env, 0);
    test_open_downgrade(&env, 1);
    test_open_downgrade(&env, 0);
    test_free_stateid(&env);
    test_other_handlers(&env);
    test_table(&env);
    test_acceptor_rules(&env);
    test_minor_change(&env);
    test_client_restarted(&env);
    test_create_after_destroy(&env);
    test_no_table_lock(&env);
    /* Drops every client's state, so it comes last. */
    test_record_gone(&env);

    env_close(&env);

    if (failures) {
        fprintf(stderr, "\n%d check(s) failed\n", failures);
        return 1;
    }
    fprintf(stderr, "\nAll stateid scope tests passed!\n");
    return 0;
} /* main */

/* The compound continues here when a handler completes on an inactive
 * thread; this test always runs with thread.active set, so never. */
void
chimera_nfs4_compound_process(
    struct nfs_request *req,
    nfsstat4            status)
{
    (void) req;
    (void) status;
    fprintf(stderr, "  SETUP FAILED: compound continued on an active thread\n");
    abort();
} /* chimera_nfs4_compound_process */
