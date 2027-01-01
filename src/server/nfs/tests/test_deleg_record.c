// SPDX-FileCopyrightText: 2026-2027 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/* The OPEN path's confirmation of a delegation with a backend that confirms
 * cache records: a test backend over memfs, two VFS instances on one arbiter
 * (two nodes).  The arbiter, the backend and the harness come from
 * vfs_claim_record_test.c.
 *
 * Design note: the record acquire of a delegation carries the claim session
 * of its client, nfs_claim_session_id(owner, owner_len, verifier).  A reclaim
 * record acquire for a returning client must use the same function with the
 * CURRENT verifier, not the verifier the old record was written with, so the
 * new record belongs to the session the client now holds. */

#ifdef __GNUC__
#pragma GCC diagnostic ignored "-Wunused-function"
#endif /* ifdef __GNUC__ */
#include "common/thread.h"

#define main vfs_record_test_main
#include "vfs/tests/vfs_claim_record_test.c"
#undef main

#include "nfs4_state.h"
#include "nfs4_stateid.h"
#include "nfs4_status.h"
#include "nfs4_callback.h"
#include "nfs4_lease.h"
#include "nfs_common.h"
#include "nfs4_procs.h"
#include "nfs4_session.h"
#include "server/server.h"

struct confirm_result {
    struct evpl *evpl; /* the loop of the thread that asked */
    _Atomic int  done;
    uint8_t      outcome;
};

static struct nfs_client                fake_client;
static struct chimera_server_nfs_shared test_shared; /* 90 s lease, set in main */

/* The delegations that go through nfs_delegation_create live in a real state
 * table, on the shared struct the callback timer reads it from.  The client
 * is the static one, with a reference count that never reaches 0. */
static void
real_open(void)
{
    memset(&fake_client, 0, sizeof(fake_client));
    atomic_store(&fake_client.refcount, 1U << 20);
    evpl_mutex_init(&fake_client.lock, NULL);
    nfs_state_table_init(&test_shared.nfs4_state_table, 1);
} /* real_open */

static void
real_close(struct env *env)
{
    nfs_state_table_free(&test_shared.nfs4_state_table, env->thread);
    evpl_mutex_destroy(&fake_client.lock);
} /* real_close */

/* Poll, with a generous bound, until the arbiter holds no token of `klass`
 * for `node`. */
static void
wait_no_token_held(
    int     node,
    uint8_t klass)
{
    int tries = 0;

    while (arb_tokens_held(node, klass) != 0) {
        chimera_thread_sleep_us(1000);
        if (++tries > 30000) {
            CHECK(0, "timed out waiting for the record to be released");
        }
    }
} /* wait_no_token_held */

static void
confirm_cb(
    uint8_t outcome,
    void   *private_data)
{
    struct confirm_result *r = private_data;

    r->outcome = outcome;
    atomic_store(&r->done, 1);
} /* confirm_cb */

/* The answer is handed back to the asking thread, so the wait runs its event
 * loop.  The bound is generous: it only turns a hang into a failure. */
static void
confirm_wait(struct confirm_result *r)
{
    time_t start = time(NULL);

    while (!atomic_load(&r->done)) {
        evpl_continue(r->evpl);
        if (time(NULL) - start > 30) {
            CHECK(0, "timed out waiting for the confirmation");
        }
    }
} /* confirm_wait */

static enum chimera_nfs4_confirm
confirm_ask(
    struct env            *env,
    struct nfs_delegation *deleg,
    struct confirm_result *r)
{
    memset(r, 0, sizeof(*r));
    r->evpl = env->evpl;
    return chimera_nfs4_deleg_confirm(env->thread, env->vfs->vfs_state, env->file,
                                      deleg, confirm_cb, r);
} /* confirm_ask */

/* The claim of a delegation as the OPEN path builds it: initialised for the
 * client, wired by the one function the grant path uses, and linked with
 * try_acquire. */
static void
link_deleg_claim(
    struct env            *env,
    struct nfs_delegation *deleg,
    uint64_t               client,
    bool                   write)
{
    struct chimera_claim_owner        owner;
    struct chimera_vfs_claim_conflict conflict;

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = client;
    owner.owner_lo   = 1;
    chimera_vfs_claim_init_delegation(&deleg->claim, write, &owner);
    deleg->type   = write ? OPEN_DELEGATE_WRITE : OPEN_DELEGATE_READ;
    deleg->client = &fake_client;
    if (atomic_load(&fake_client.refcount) == 0) {
        /* A delegation's cleanup drops its reference on the client. */
        atomic_store(&fake_client.refcount, 1U << 20);
    }
    chimera_nfs4_deleg_claim_wire(deleg, &test_shared, &fake_client);
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file,
                                        &deleg->claim, &conflict) == CHIMERA_CLAIM_GRANTED,
          "the delegation claim links");
    deleg->lease_held = true;
} /* link_deleg_claim */

/* A delegation on the stack, with its lifetime reference. */
static void
make_deleg(
    struct env            *env,
    struct nfs_delegation *deleg,
    uint64_t               client,
    bool                   write)
{
    memset(deleg, 0, sizeof(*deleg));
    deleg->file_state = env->file;
    atomic_store(&deleg->refcount, 1);
    link_deleg_claim(env, deleg, client, write);
} /* make_deleg */

static void
test_confirm_by_cache_mode(void)
{
    struct env                env;
    struct nfs_delegation     d;
    struct confirm_result     r;
    enum chimera_nfs4_confirm c;

    fprintf(stderr, "\ntest_confirm_by_cache_mode\n");

    /* A backend without the record capability: nothing to wait for. */
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    make_deleg(&env, &d, 1, true);
    memset(&r, 0, sizeof(r));
    c = confirm_ask(&env, &d, &r);
    CHECK(c == CHIMERA_NFS4_CONFIRM_DONE, "a local file needs no confirmation");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "and no record is asked for");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);

    /* A record backend: pending, then granted. */
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    memset(&r, 0, sizeof(r));
    c = confirm_ask(&env, &d, &r);
    CHECK(c == CHIMERA_NFS4_CONFIRM_PENDING, "a record file waits for the backend");
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "and is granted");
    CHECK(d.claim.backend_token != 0, "with a record token");
    CHECK(chimera_nfs4_deleg_settle(&d, r.outcome) == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED,
          "an undisturbed delegation stays granted");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);

    /* A shared store that does not recall: refused without asking. */
    arb_reset();
    env_open(&env, CAPS_SHARED_ONLY);
    make_deleg(&env, &d, 1, true);
    memset(&r, 0, sizeof(r));
    c = confirm_ask(&env, &d, &r);
    CHECK(c == CHIMERA_NFS4_CONFIRM_REFUSED, "a shared store without a token gets no delegation");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "and the backend is not asked");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
} /* test_confirm_by_cache_mode */

/* Two nodes, one arbiter: the second delegation waits for the first. */
static void
test_second_node_is_told_to_wait(void)
{
    struct env            a, b;
    struct nfs_delegation da, db;
    struct confirm_result ra, rb;

    fprintf(stderr, "\ntest_second_node_is_told_to_wait\n");
    arb_reset();
    env_open(&a, CAPS_RECORD);
    make_deleg(&a, &da, 1, true);
    memset(&ra, 0, sizeof(ra));
    (void) confirm_ask(&a, &da, &ra);
    confirm_wait(&ra);
    CHECK(ra.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the first node holds the record");

    env_open(&b, CAPS_RECORD);
    make_deleg(&b, &db, 2, false);
    memset(&rb, 0, sizeof(rb));
    (void) confirm_ask(&b, &db, &rb);
    confirm_wait(&rb);
    CHECK(rb.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING, "the second node waits");
    CHECK(chimera_nfs4_deleg_settle(&db, rb.outcome) == CHIMERA_VFS_CLAIM_OUTCOME_WAITING,
          "and the OPEN is told to answer waiting");
    CHECK(db.claim.backend_token == 0, "and holds no record");

    chimera_vfs_claim_release(b.vfs->vfs_state, b.file, &db.claim);
    env_close(&b);
    chimera_vfs_claim_release(a.vfs->vfs_state, a.file, &da.claim);
    env_close(&a);
} /* test_second_node_is_told_to_wait */

/* A conflicting open that arrives while the backend is still deciding. */
struct conflict_ctx {
    struct env              *env;
    struct chimera_vfs_claim claim;
    enum chimera_vfs_claim_result result;
};

static void
conflict_hook(void *arg)
{
    struct conflict_ctx       *c = arg;
    struct chimera_claim_owner owner;

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = 99;
    owner.owner_lo   = 2;
    chimera_vfs_claim_init_delegation(&c->claim, true, &owner);
    c->result = chimera_vfs_claim_try_acquire(c->env->vfs->vfs_state, c->env->file,
                                              &c->claim, NULL);
} /* conflict_hook */

/* The delegation is pending (the OPEN has not replied, the client has no
 * stateid) when a conflicting open breaks it: no recall goes out, the OPEN is
 * told to decline, and the backend ends with no record held. */
static void
test_break_while_the_record_is_pending(void)
{
    struct env                env;
    struct nfs_delegation     d;
    struct confirm_result     r;
    struct conflict_ctx       cc;
    enum chimera_nfs4_confirm c;

    fprintf(stderr, "\ntest_break_while_the_record_is_pending\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    atomic_store(&d.open_phase, NFS4_DELEG_OPEN_PENDING);

    memset(&cc, 0, sizeof(cc));
    cc.env            = &env;
    arb_on_record     = conflict_hook;
    arb_on_record_arg = &cc;

    memset(&r, 0, sizeof(r));
    c = confirm_ask(&env, &d, &r);
    CHECK(c == CHIMERA_NFS4_CONFIRM_PENDING, "the record is asked for");
    confirm_wait(&r);

    CHECK(cc.result == CHIMERA_CLAIM_BREAKING,
          "the conflicting open started a break of the pending delegation");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_ACTIVE,
          "no recall was sent for a stateid the client never received");
    CHECK(atomic_load(&d.open_phase) == NFS4_DELEG_OPEN_BROKEN,
          "the break saw the record pending");
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "the record is refused for a claim that started to break");
    CHECK(chimera_nfs4_deleg_settle(&d, r.outcome) == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "the first OPEN completes without a delegation");

    /* What the last reference does when the delegation is destroyed. */
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    d.lease_held = false;
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    wait_no_token_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the backend ends with no record held");
    CHECK(arb.node[0].releases[CHIMERA_VFS_CLAIM_KLASS_RECORD] == 1,
          "and the record was given back exactly once");

    arb_on_record = NULL;
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &cc.claim, NULL) ==
          CHIMERA_CLAIM_GRANTED, "the conflicting open then proceeds");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &cc.claim);
    env_close(&env);
} /* test_break_while_the_record_is_pending */

/* The record is granted, then a break arrives before the OPEN replies: the
 * delegation is dropped without a recall and the record is released. */
static void
test_break_after_the_grant_before_the_reply(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;
    struct conflict_ctx   cc;

    fprintf(stderr, "\ntest_break_after_the_grant_before_the_reply\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    atomic_store(&d.open_phase, NFS4_DELEG_OPEN_PENDING);
    memset(&r, 0, sizeof(r));
    (void) confirm_ask(&env, &d, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    memset(&cc, 0, sizeof(cc));
    cc.env = &env;
    conflict_hook(&cc);
    CHECK(cc.result == CHIMERA_CLAIM_BREAKING, "a conflicting open breaks it");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_ACTIVE,
          "without a recall, the reply is still to be sent");
    CHECK(chimera_nfs4_deleg_settle(&d, r.outcome) == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "the OPEN declines the delegation");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    d.lease_held = false;
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "releasing the dropped delegation releases the record");
    env_close(&env);
} /* test_break_after_the_grant_before_the_reply */

/* The OPEN has settled the record's answer but not queued its reply (it may
 * still be truncating the file).  A break in that window is still a break of
 * a delegation the client has not seen: no recall, and the reply declines. */
static void
test_break_between_settle_and_the_reply(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;
    struct conflict_ctx   cc;

    fprintf(stderr, "\ntest_break_between_settle_and_the_reply\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    atomic_store(&d.open_phase, NFS4_DELEG_OPEN_PENDING);
    memset(&r, 0, sizeof(r));
    (void) confirm_ask(&env, &d, &r);
    confirm_wait(&r);
    CHECK(chimera_nfs4_deleg_settle(&d, r.outcome) == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED,
          "the OPEN settles on a grant");
    CHECK(chimera_nfs4_deleg_open_unsent(&d),
          "the delegation is still unsent after the settle");

    memset(&cc, 0, sizeof(cc));
    cc.env = &env;
    conflict_hook(&cc);
    CHECK(cc.result == CHIMERA_CLAIM_BREAKING, "a conflicting open breaks it");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_ACTIVE,
          "no recall goes out before the reply is queued");

    CHECK(chimera_nfs4_deleg_open_end(&d), "queueing the reply sees the break");
    CHECK(!chimera_nfs4_deleg_open_unsent(&d), "and the delegation is no longer pending");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    d.lease_held = false;
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    wait_no_token_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the declined delegation gives its record back");
    env_close(&env);
} /* test_break_between_settle_and_the_reply */

/* The recall resend after a session rebind skips a delegation the client has
 * not seen, by the same predicate the break callback uses.  A second break of
 * a delegation that is already broken must not recall it either. */
static void
test_an_unsent_delegation_is_not_recalled(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct conflict_ctx   cc;

    fprintf(stderr, "\ntest_an_unsent_delegation_is_not_recalled\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);

    CHECK(!chimera_nfs4_deleg_open_unsent(&d), "a delegation with no record is never pending");
    atomic_store(&d.open_phase, NFS4_DELEG_OPEN_PENDING);
    CHECK(chimera_nfs4_deleg_open_unsent(&d), "a pending delegation is unsent");

    memset(&cc, 0, sizeof(cc));
    cc.env = &env;
    conflict_hook(&cc);
    CHECK(cc.result == CHIMERA_CLAIM_BREAKING, "a conflicting open breaks it");
    CHECK(atomic_load(&d.open_phase) == NFS4_DELEG_OPEN_BROKEN, "the break is recorded");
    CHECK(chimera_nfs4_deleg_open_unsent(&d),
          "a broken delegation is still unsent, so the rebind resend skips it");

    nfs4_delegation_break_cb(&d.claim, 0, &d);
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_ACTIVE,
          "a second break does not recall it either");

    CHECK(chimera_nfs4_deleg_open_end(&d), "the OPEN then declines it");
    CHECK(!chimera_nfs4_deleg_open_unsent(&d), "and it is settled");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    d.lease_held = false;
    env_close(&env);
} /* test_an_unsent_delegation_is_not_recalled */

/* The backend recalls the record while the OPEN has not replied: the claim
 * breaks, but no recall goes out for a stateid the client never received.
 * When the OPEN completes it declines the delegation, and the record is given
 * back exactly once. */
static void
test_a_backend_recall_before_the_reply_sends_no_recall(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;

    fprintf(stderr, "\ntest_a_backend_recall_before_the_reply_sends_no_recall\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    atomic_store(&d.open_phase, NFS4_DELEG_OPEN_PENDING);
    memset(&r, 0, sizeof(r));
    (void) confirm_ask(&env, &d, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, atomic_load(&d.open_phase) == NFS4_DELEG_OPEN_BROKEN,
             "the backend recall to break the pending delegation");
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING,
          "the claim is breaking");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_ACTIVE,
          "no recall was sent for a stateid the client never received");

    CHECK(chimera_nfs4_deleg_settle(&d, r.outcome) == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "the OPEN declines the delegation");
    CHECK(chimera_nfs4_deleg_open_end(&d), "queueing the reply sees the break");
    CHECK(!chimera_nfs4_deleg_open_unsent(&d), "and the delegation is settled");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    d.lease_held = false;
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    wait_no_token_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD);
    quiesce(&env);
    CHECK(arb.node[0].releases[CHIMERA_VFS_CLAIM_KLASS_RECORD] == 1,
          "the record was given back exactly once");
    env_close(&env);
} /* test_a_backend_recall_before_the_reply_sends_no_recall */

/* A heap delegation, as the OPEN path allocates one: it owns a reference on
 * the file state and is freed by its last reference.  Its claim is wired by
 * chimera_nfs4_deleg_claim_wire and nothing else. */
static void
make_deleg_heap(
    struct env            *env,
    struct nfs_delegation *deleg,
    uint64_t               client,
    bool                   write)
{
    make_deleg(env, deleg, client, write);
    evpl_mutex_init(&deleg->combine_lock, NULL);
    deleg->file_state = chimera_vfs_state_get(env->vfs->vfs_state, env->fh,
                                              env->fh_len,
                                              chimera_vfs_hash(env->fh, env->fh_len),
                                              true);
    CHECK(deleg->file_state == env->file, "the delegation holds its own reference on the file");
} /* make_deleg_heap */

static struct env *hook_env;
static _Atomic int hook_ran;
static _Atomic int hook_linked;
static _Atomic int hook_breaks;

/* Whether `claim` is on the file's cache list.  Compares pointers only: the
 * claim itself may already be freed. */
static bool
claim_is_linked(
    struct env                     *env,
    const struct chimera_vfs_claim *claim)
{
    const struct chimera_vfs_claim *cur;
    bool                            found = false;

    evpl_mutex_lock(&env->file->lock);
    for (cur = env->file->claims[CHIMERA_CLAIM_CLASS_CACHE]; cur; cur = cur->next) {
        if (cur == claim) {
            found = true;
            break;
        }
    }
    evpl_mutex_unlock(&env->file->lock);
    return found;
} /* claim_is_linked */

/* Runs where nfs4_delegation_break_cb would: after file->lock is dropped and
 * before the delegation is used.  It does what a DELEGRETURN on another thread
 * does in that window: mark the delegation destroyed and drop the lifetime
 * reference.  Without the hold that is the last reference, and the cleanup
 * releases the claim and frees the delegation.  With the hold it must not.
 * After the drop it reads neither the claim nor the delegation until it has
 * seen that the claim is still linked. */
static void
window_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   step,
    void                     *private_data)
{
    struct nfs_delegation          *d    = private_data;
    const struct chimera_vfs_claim *want = claim;

    atomic_store(&d->destroyed, 1);
    nfs_state_table_release(NULL, d, NFS4_SLOT_TYPE_DELEG, hook_env->thread);

    atomic_store(&hook_linked, claim_is_linked(hook_env, want) ? 1 : 0);
    atomic_store(&hook_ran, 1);
    if (atomic_load(&hook_linked)) {
        nfs4_delegation_break_cb((struct chimera_vfs_claim *) want, step, private_data);
    }
} /* window_break_cb */

static void
counting_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   step,
    void                     *private_data)
{
    (void) claim;
    (void) step;
    (void) private_data;
    atomic_fetch_add(&hook_breaks, 1);
} /* counting_break_cb */

static void
run_the_window_case(void)
{
    struct env             env;
    struct nfs_delegation *d;
    struct confirm_result  r;

    arb_reset();
    env_open(&env, CAPS_RECORD);
    atomic_store(&hook_ran, 0);
    atomic_store(&hook_linked, 0);
    d = calloc(1, sizeof(*d));
    make_deleg_heap(&env, d, 1, true);
    d->claim.break_cb = window_break_cb;
    hook_env          = &env;
    (void) confirm_ask(&env, d, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, atomic_load(&hook_ran) == 1, "the break callback to run");
    CHECK(atomic_load(&hook_linked) == 1,
          "the claim was still linked after the last lifetime reference was dropped");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once");
    env_close(&env);
} /* run_the_window_case */

/* The recall holds the delegation across the break callback: a DELEGRETURN
 * that drops the last lifetime reference in that window does not free it. */
static void
test_the_recall_holds_the_delegation_across_the_unlocked_break(void)
{
    fprintf(stderr, "\ntest_the_recall_holds_the_delegation_across_the_unlocked_break\n");
    run_the_window_case();
} /* test_the_recall_holds_the_delegation_across_the_unlocked_break */

/* A delegation whose last reference is gone (its cleanup is waiting for the
 * file lock to release the claim) is not pinned, and the recall leaves it to
 * that release. */
static void
test_a_delegation_with_no_references_is_not_pinned(void)
{
    struct env             env;
    struct nfs_delegation *d;
    struct confirm_result  r;

    fprintf(stderr, "\ntest_a_delegation_with_no_references_is_not_pinned\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    atomic_store(&hook_breaks, 0);
    d = calloc(1, sizeof(*d));
    make_deleg_heap(&env, d, 1, true);
    d->claim.break_cb = counting_break_cb;
    (void) confirm_ask(&env, d, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    atomic_store(&d->destroyed, 1);
    atomic_store(&d->refcount, 0);
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, !rec_recalls_parked(&env) && !step_queued(&env),
             "the recall to be consumed");
    quiesce(&env);
    CHECK(atomic_load(&hook_breaks) == 0, "no break for a delegation that is going away");
    CHECK(atomic_load(&d->refcount) == 0, "and no reference was taken");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "the record is still held");

    /* What the cleanup that was waiting does. */
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d->claim);
    chimera_vfs_state_put(env.vfs->vfs_state, d->file_state);
    evpl_mutex_destroy(&d->combine_lock);
    free(d);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once, by the release");
    env_close(&env);
} /* test_a_delegation_with_no_references_is_not_pinned */

/* The hold is a try-get. */
static void
test_hold_is_a_try_get(void)
{
    struct nfs_delegation d;

    fprintf(stderr, "\ntest_hold_is_a_try_get\n");
    memset(&d, 0, sizeof(d));
    atomic_store(&d.refcount, 0);
    CHECK(!nfs_delegation_hold(&d.claim, &d), "no hold on a delegation with no references");
    CHECK(atomic_load(&d.refcount) == 0, "and the count stays 0");
    atomic_store(&d.refcount, 1);
    CHECK(nfs_delegation_hold(&d.claim, &d), "a hold on a live delegation");
    CHECK(atomic_load(&d.refcount) == 2, "adds one reference");
} /* test_hold_is_a_try_get */

/* A delegation made by nfs_delegation_create, as the OPEN path makes one: a
 * slot in the real state table, on the client's list, with the client
 * referenced.  The claim is wired and linked as for any delegation. */
static struct stateid4 real_sid;

static struct nfs_delegation *
make_real_deleg(
    struct env *env,
    bool        write)
{
    struct nfs_delegation *d;

    d = nfs_delegation_create(&fake_client, NULL,
                              write ? OPEN_DELEGATE_WRITE : OPEN_DELEGATE_READ,
                              env->fh, env->fh_len,
                              chimera_vfs_hash(env->fh, env->fh_len), 0,
                              &test_shared.nfs4_state_table, &real_sid);
    d->file_state = chimera_vfs_state_get(env->vfs->vfs_state, env->fh,
                                          env->fh_len,
                                          chimera_vfs_hash(env->fh, env->fh_len),
                                          true);
    CHECK(d->file_state == env->file, "the delegation holds its own reference on the file");
    link_deleg_claim(env, d, 1, write);
    return d;
} /* make_real_deleg */

/* Runs chimera_nfs4_deleg_return_claim on another thread. */
struct return_run {
    struct env            *env;
    struct nfs_delegation *d;
};

static void *
return_run_fn(void *arg)
{
    struct return_run *r = arg;

    chimera_nfs4_deleg_return_claim(r->env->vfs->vfs_state, r->d);
    return NULL;
} /* return_run_fn */

/* DELEGRETURN stores RETURNED before it releases the claim.  The release
 * waits for file->lock, so holding that lock stops the return between its
 * two steps: the claim is still linked, and a break callback that arrives
 * there must already find the delegation returned.  With the steps the other
 * way round the state is still ACTIVE in that window and the wait for
 * RETURNED times out. */
static void
test_delegreturn_marks_returned_before_it_releases_the_claim(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;
    struct return_run     run;
    evpl_native_thread_t  th;

    fprintf(stderr, "\ntest_delegreturn_marks_returned_before_it_releases_the_claim\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    (void) confirm_ask(&env, &d, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    run.env = &env;
    run.d   = &d;
    evpl_mutex_lock(&env.file->lock);
    CHECK(evpl_native_thread_create(&th, NULL, return_run_fn, &run) == 0, "thread");
    WAIT_FOR(NULL, atomic_load(&d.cb_recall_state) == NFS4_DELEG_RETURNED,
             "the return to mark the delegation RETURNED");
    CHECK(d.claim.file == env.file, "the claim is still linked in that window");

    /* The break the backend starts in the window. */
    nfs4_delegation_break_cb(&d.claim, 0, &d);
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_RETURNED,
          "a break in the window sends no recall");
    evpl_mutex_unlock(&env.file->lock);
    evpl_native_thread_join(th, NULL);

    CHECK(d.claim.file == NULL && !d.lease_held, "the claim is released after");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_RETURNED, "and the state stays RETURNED");
    nfs4_delegation_break_cb(&d.claim, 0, &d);
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_RETURNED,
          "a break after the release sends no recall either");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once");
    env_close(&env);
} /* test_delegreturn_marks_returned_before_it_releases_the_claim */

static void
set_the_break(
    struct env            *env,
    struct nfs_delegation *d,
    bool                   from_backend)
{
    evpl_mutex_lock(&env->file->lock);
    d->claim.break_state         = CHIMERA_CLAIM_BREAK_BREAKING;
    d->claim.recall_from_backend = from_backend;
    d->claim.break_deadline      = 1;
    evpl_mutex_unlock(&env->file->lock);
} /* set_the_break */

/* A delegation the backend recalled (the client has been told), in the real
 * table and on the client's list, with the deadline the grant wires. */
static struct nfs_delegation *
take_a_recalled_nfs_delegation(struct env *env)
{
    struct nfs_delegation *d;
    struct confirm_result  r;

    arb_reset();
    env_open(env, CAPS_RECORD);
    real_open();
    atomic_store(&hook_breaks, 0);
    d                 = make_real_deleg(env, true);
    d->claim.break_cb = counting_break_cb;
    (void) confirm_ask(env, d, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env->evpl, atomic_load(&hook_breaks) == 1, "the delegation to be told to break");
    return d;
} /* take_a_recalled_nfs_delegation */

static void
finish_real(
    struct env            *env,
    struct nfs_delegation *d)
{
    nfs_delegation_destroy(d, &test_shared.nfs4_state_table, env->thread);
    quiesce(env);
    real_close(env);
    env_close(env);
} /* finish_real */

/* What a SEQUENCE reply tells the client about its revoked delegations. */
static uint32_t
sequence_status_flags(struct nfs_client *c)
{
    static struct nfs4_session  sess;
    static struct SEQUENCE4args args;
    struct SEQUENCE4res         res;

    memset(&sess, 0, sizeof(sess));
    memset(&args, 0, sizeof(args));
    memset(&res, 0, sizeof(res));
    sess.client_unified = c;
    nfs4_sequence_fill_resok(&res, &sess, &args);
    return res.sr_resok4.sr_status_flags;
} /* sequence_status_flags */

/* A recall the backend started and the client left past its deadline is
 * collected, with a reference, and revoked by the second half.  The client
 * then sees it as revoked in all three places: the delegation, the stateid
 * and the SEQUENCE flag.  A second revoke changes nothing. */
static void
test_the_sweep_revokes_a_recall_left_past_its_deadline(void)
{
    struct env               env;
    struct nfs_delegation   *d;
    struct nfs_deleg_expired out   = { 0 };
    struct nfs_deleg_expired again = { 0 };
    void                    *st;
    uint8_t                  type;

    fprintf(stderr, "\ntest_the_sweep_revokes_a_recall_left_past_its_deadline\n");
    d = take_a_recalled_nfs_delegation(&env);
    CHECK(!(sequence_status_flags(&fake_client) & SEQ4_STATUS_RECALLABLE_STATE_REVOKED),
          "nothing is revoked yet");

    nfs_deleg_recall_timeout_check(&fake_client, env.vfs->vfs_state, &out);
    CHECK(out.n == 0, "a recall inside its deadline is not collected");

    set_the_break(&env, d, true);
    nfs_deleg_recall_timeout_check(&fake_client, env.vfs->vfs_state, &out);
    CHECK(out.n == 1 && out.v[0] == d, "a recall past its deadline is collected");
    CHECK(atomic_load(&d->refcount) == 2, "with a reference of its own");

    nfs_deleg_revoke_expired(&out, &test_shared.nfs4_state_table, env.thread);
    CHECK(out.n == 0 && out.v == NULL, "the list is freed");
    CHECK(atomic_load(&d->refcount) == 1, "the reference is dropped");
    CHECK(d->claim.break_state == CHIMERA_CLAIM_BREAK_REVOKED, "the claim is revoked");
    CHECK(atomic_load(&d->revoked) == 1, "the delegation is marked revoked");
    CHECK(atomic_load(&fake_client.revoked_deleg_count) == 1, "the client counts it");
    CHECK(nfs_state_table_acquire(&test_shared.nfs4_state_table, &real_sid,
                                  NFS4_SLOT_TYPE_DELEG, &st, &type) == NFS4ERR_DELEG_REVOKED,
          "its stateid answers NFS4ERR_DELEG_REVOKED");
    CHECK(sequence_status_flags(&fake_client) & SEQ4_STATUS_RECALLABLE_STATE_REVOKED,
          "SEQUENCE reports the revoked state");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once");

    /* The same delegation on a second list: the revoke is idempotent. */
    CHECK(nfs_delegation_try_get(d), "a second reference");
    again.v    = malloc(sizeof(*again.v));
    again.v[0] = d;
    again.n    = again.cap = 1;
    nfs_deleg_revoke_expired(&again, &test_shared.nfs4_state_table, env.thread);
    CHECK(atomic_load(&d->refcount) == 1, "its reference is dropped");
    CHECK(atomic_load(&d->revoked) == 1, "still revoked");
    CHECK(atomic_load(&fake_client.revoked_deleg_count) == 1, "the count did not move");
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "nothing more went back");

    /* A late return frees the slot and clears the count. */
    nfs_delegation_destroy(d, &test_shared.nfs4_state_table, env.thread);
    quiesce(&env);
    CHECK(atomic_load(&fake_client.revoked_deleg_count) == 0, "the return clears the count");
    CHECK(!(sequence_status_flags(&fake_client) & SEQ4_STATUS_RECALLABLE_STATE_REVOKED),
          "and the SEQUENCE flag");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "a late return releases nothing more");
    real_close(&env);
    env_close(&env);
} /* test_the_sweep_revokes_a_recall_left_past_its_deadline */

/* A break another client's open started is not the sweep's to revoke.  The
 * client's callback path still goes down, as it always did. */
static void
test_the_sweep_leaves_a_break_the_backend_did_not_start(void)
{
    struct env               env;
    struct nfs_delegation   *d;
    struct nfs_deleg_expired out = { 0 };

    fprintf(stderr, "\ntest_the_sweep_leaves_a_break_the_backend_did_not_start\n");
    d = take_a_recalled_nfs_delegation(&env);
    set_the_break(&env, d, false);
    atomic_store(&fake_client.cb_path.cb_state, NFS4_CB_UP);

    nfs_deleg_recall_timeout_check(&fake_client, env.vfs->vfs_state, &out);
    CHECK(out.n == 0, "nothing collected");
    CHECK(atomic_load(&d->refcount) == 1, "no reference taken");
    CHECK(atomic_load(&fake_client.cb_path.cb_state) == NFS4_CB_DOWN,
          "the callback path is marked down");

    nfs_deleg_revoke_expired(&out, &test_shared.nfs4_state_table, env.thread);
    CHECK(d->claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "the claim is untouched");
    CHECK(atomic_load(&d->revoked) == 0, "and the delegation is not revoked");

    finish_real(&env, d);
} /* test_the_sweep_leaves_a_break_the_backend_did_not_start */

/* DELEGRETURN drops the lifetime reference and releases the claim between the
 * collect and the revoke.  The collect's reference keeps the delegation alive;
 * the revoke finds the claim unlinked and does nothing; the last reference
 * frees it. */
static void
test_a_delegation_returned_between_the_collect_and_the_revoke(void)
{
    struct env               env;
    struct nfs_delegation   *d;
    struct nfs_deleg_expired out = { 0 };

    fprintf(stderr, "\ntest_a_delegation_returned_between_the_collect_and_the_revoke\n");
    d = take_a_recalled_nfs_delegation(&env);
    set_the_break(&env, d, true);

    nfs_deleg_recall_timeout_check(&fake_client, env.vfs->vfs_state, &out);
    CHECK(out.n == 1 && atomic_load(&d->refcount) == 2,
          "the collect holds a reference");

    /* DELEGRETURN. */
    chimera_nfs4_deleg_return_claim(env.vfs->vfs_state, d);
    nfs_delegation_destroy(d, &test_shared.nfs4_state_table, env.thread);
    CHECK(atomic_load(&d->refcount) == 1, "the delegation is still alive");

    nfs_deleg_revoke_expired(&out, &test_shared.nfs4_state_table, env.thread); /* frees d */
    CHECK(atomic_load(&fake_client.revoked_deleg_count) == 0, "nothing was revoked");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once, by the return");
    real_close(&env);
    env_close(&env);
} /* test_a_delegation_returned_between_the_collect_and_the_revoke */

/* Put the break window of a recalled delegation at the given ticks, under the
 * file's lock.  Forcing both ends keeps the test off the clock: nothing is
 * subtracted from a tick value and no wall time has to pass. */
static void
set_the_break_window(
    struct env            *env,
    struct nfs_delegation *d,
    uint64_t               start,
    uint64_t               deadline)
{
    evpl_mutex_lock(&env->file->lock);
    d->claim.break_start_ticks = start;
    d->claim.break_deadline    = deadline;
    evpl_mutex_unlock(&env->file->lock);
} /* set_the_break_window */

/* The two halves of the lease sweep that deal with a recall left unanswered:
 * collect what is past its deadline, then revoke it.  Returns how many were
 * collected. */
static size_t
sweep_the_recalls(
    struct env *env,
    size_t     *collected)
{
    struct nfs_deleg_expired out = { 0 };

    nfs_deleg_recall_timeout_check(&fake_client, env->vfs->vfs_state, &out);
    *collected = out.n;
    nfs_deleg_revoke_expired(&out, &test_shared.nfs4_state_table, env->thread);
    return *collected;
} /* sweep_the_recalls */

/* While the protocol layer says its window is open, a recall past its deadline
 * is neither collected nor revoked, and the record stays where it is. */
static void
test_sweep_holds_while_grace_is_open(void)
{
    struct env             env;
    struct nfs_delegation *d;
    size_t                 collected;

    fprintf(stderr, "\ntest_sweep_holds_while_grace_is_open\n");
    d = take_a_recalled_nfs_delegation(&env);
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    set_the_break_window(&env, d, 1, 1);

    sweep_the_recalls(&env, &collected);
    CHECK(collected == 0, "an open window holds the recall back");
    CHECK(d->claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "the claim is still breaking");
    CHECK(atomic_load(&d->revoked) == 0, "the delegation is not revoked");
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "no record went back");

    finish_real(&env, d);
} /* test_sweep_holds_while_grace_is_open */

/* A window that has closed counts for nothing once the span since the break
 * began has run out.  The forced start is 1, so the close is after the start,
 * not before it; the claim is revoked all the same because the forced span is
 * 0, so the deadline moves to the close itself, which has been reached.  The
 * close that falls before the start is pinned by the rows of the numeric
 * test in the claim record test. */
static void
test_sweep_revokes_after_the_window_closed(void)
{
    struct env             env;
    struct nfs_delegation *d;
    size_t                 collected;

    fprintf(stderr, "\ntest_sweep_revokes_after_the_window_closed\n");
    d = take_a_recalled_nfs_delegation(&env);
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);
    set_the_break_window(&env, d, 1, 1);

    sweep_the_recalls(&env, &collected);
    CHECK(collected == 1, "a closed window no longer holds the recall");
    CHECK(d->claim.break_state == CHIMERA_CLAIM_BREAK_REVOKED, "the claim is revoked");
    CHECK(atomic_load(&d->revoked) == 1, "the delegation is marked revoked");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1, "the record went back once");

    finish_real(&env, d);
} /* test_sweep_revokes_after_the_window_closed */

/* A recall that began before a window and was still pending when it closed is
 * given its whole span again from the close.  The break starts at tick 1 with
 * a span of a minute, so the clock cannot reach it; the window opens (held),
 * closes (the deadline is a minute after the close, in the future), and the
 * recall is left alone both times. */
static void
test_sweep_does_not_revoke_just_after_a_close_in_grace(void)
{
    struct env             env;
    struct nfs_delegation *d;
    size_t                 collected;
    uint64_t               span = chimera_vfs_ns_to_ticks(60ULL * 1000000000ULL);

    fprintf(stderr, "\ntest_sweep_does_not_revoke_just_after_a_close_in_grace\n");
    d = take_a_recalled_nfs_delegation(&env);
    set_the_break_window(&env, d, 1, 1 + span);

    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    sweep_the_recalls(&env, &collected);
    CHECK(collected == 0, "held while the window is open");

    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);
    sweep_the_recalls(&env, &collected);
    CHECK(collected == 0, "not collected just after the close");
    CHECK(d->claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "the claim is still breaking");
    CHECK(atomic_load(&d->revoked) == 0, "the delegation is not revoked");
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "no record went back");

    finish_real(&env, d);
} /* test_sweep_does_not_revoke_just_after_a_close_in_grace */

/* A backend recall that begins while the server is in grace is held: not
 * revoked while the window is open, and the holder gets one full deadline
 * counted from the close. */
static void
test_a_recall_that_begins_in_grace_counts_from_the_close(void)
{
    struct env            env;
    struct nfs_delegation d;

    fprintf(stderr, "\ntest_a_recall_that_begins_in_grace_counts_from_the_close\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    d.claim.recall_deadline_ms = 100;
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    chimera_vfs_claim_recall_arm(env.file, &d.claim);
    chimera_thread_sleep_us(150000);
    CHECK(!chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d.claim),
          "not revoked while the window is open");
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);
    CHECK(!chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d.claim),
          "not revoked at the close");
    chimera_thread_sleep_us(150000);
    CHECK(chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d.claim),
          "revoked one deadline after the close");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
} /* test_a_recall_that_begins_in_grace_counts_from_the_close */

/* A delegation handed back with the recall flag blocks a conflicting open
 * until the holder returns it, and returning it releases the claim. */
static void
test_a_recall_flag_delegation_is_returned_like_any_other(void)
{
    struct env                        env;
    struct nfs_delegation             d;
    struct chimera_vfs_claim          other;
    struct chimera_claim_owner        o2;
    struct chimera_vfs_claim_conflict conflict;

    fprintf(stderr, "\ntest_a_recall_flag_delegation_is_returned_like_any_other\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    d.claim.recall_deadline_ms = 30000;
    chimera_vfs_claim_recall_arm(env.file, &d.claim);

    memset(&o2, 0, sizeof(o2));
    o2.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    o2.client_key = 2;
    o2.owner_lo   = 2;
    memset(&other, 0, sizeof(other));
    chimera_vfs_claim_init_delegation(&other, true, &o2);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &other,
                                        &conflict) != CHIMERA_CLAIM_GRANTED,
          "a conflicting claim waits while the recalled delegation is out");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &other,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "after the return the conflicting claim is granted");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &other);
    env_close(&env);
} /* test_a_recall_flag_delegation_is_returned_like_any_other */

/* A grant gives the claim one lease period to answer a recall. */
/* An OPEN of the file by `client`, as the acquire path sees it: the file
 * handle and the claim owner, with the share access it granted. */
static void
fire_the_open(
    struct env *env,
    uint64_t    client,
    uint8_t     granted)
{
    struct chimera_vfs_open_handle handle;
    struct chimera_claim_owner     owner;

    memset(&handle, 0, sizeof(handle));
    memcpy(handle.fh, env->fh, env->fh_len);
    handle.fh_len  = env->fh_len;
    handle.fh_hash = chimera_vfs_hash(env->fh, env->fh_len);

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = client;
    owner.owner_lo   = 2;
    chimera_nfs4_open_fire_write_trigger(env->vfs->vfs_state, &handle, &owner, granted);
} /* fire_the_open */

/* One delegation of `client` on a plain local file, counting its recalls. */
static void
open_trigger_setup(
    struct env            *env,
    struct nfs_delegation *d,
    uint64_t               client,
    bool                   write,
    bool                   records)
{
    arb_reset();
    env_open(env, records ? CAPS_RECORD : CAPS_TOKEN);
    (void) chimera_vfs_claim_cache_mode(env->thread, env->file);
    atomic_store(&hook_breaks, 0);
    make_deleg(env, d, client, write);
    d->claim.break_cb = counting_break_cb;
} /* open_trigger_setup */

static void
open_trigger_teardown(
    struct env            *env,
    struct nfs_delegation *d)
{
    chimera_vfs_claim_release(env->vfs->vfs_state, env->file, &d->claim);
    env_close(env);
} /* open_trigger_teardown */

static void
test_write_open_recalls_a_foreign_read_delegation(void)
{
    struct env            env;
    struct nfs_delegation d;

    fprintf(stderr, "\ntest_write_open_recalls_a_foreign_read_delegation\n");
    open_trigger_setup(&env, &d, 1, false, false);
    fire_the_open(&env, 2, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    WAIT_FOR(env.evpl, atomic_load(&hook_breaks) >= 1, "the read delegation to be recalled");
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "and it is breaking");
    open_trigger_teardown(&env, &d);
} /* test_write_open_recalls_a_foreign_read_delegation */

static void
test_write_open_recalls_the_openers_own_read_delegation(void)
{
    struct env            env;
    struct nfs_delegation d;

    fprintf(stderr, "\ntest_write_open_recalls_the_openers_own_read_delegation\n");
    open_trigger_setup(&env, &d, 1, false, true);
    fire_the_open(&env, 1, CHIMERA_CLAIM_W);
    WAIT_FOR(env.evpl, atomic_load(&hook_breaks) >= 1, "the opener's own read delegation to be recalled");
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "and it is breaking");
    open_trigger_teardown(&env, &d);
} /* test_write_open_recalls_the_openers_own_read_delegation */

/* Without a record at the backend the opener keeps its read delegation; the
 * write open of another client is the positive signal. */
static void
test_write_open_leaves_the_openers_own_read_delegation_without_records(void)
{
    struct env            env;
    struct nfs_delegation d;

    fprintf(stderr, "\ntest_write_open_leaves_the_openers_own_read_delegation_without_records\n");
    open_trigger_setup(&env, &d, 1, false, false);
    fire_the_open(&env, 1, CHIMERA_CLAIM_W);
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_IDLE, "the opener's own write open leaves it");
    fire_the_open(&env, 2, CHIMERA_CLAIM_W);
    WAIT_FOR(env.evpl, atomic_load(&hook_breaks) >= 1, "a write open of another client to recall it");
    CHECK(atomic_load(&hook_breaks) == 1, "and only that open did");
    open_trigger_teardown(&env, &d);
} /* test_write_open_leaves_the_openers_own_read_delegation_without_records */

/* The read open comes first; the write open after it is the positive signal
 * that the trigger works on this file, so the count is read after it and must
 * be the one recall the write open caused. */
static void
test_read_open_does_not_fire(void)
{
    struct env            env;
    struct nfs_delegation d;

    fprintf(stderr, "\ntest_read_open_does_not_fire\n");
    open_trigger_setup(&env, &d, 1, false, false);
    fire_the_open(&env, 2, CHIMERA_CLAIM_R);
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_IDLE, "a read open leaves the delegation alone");
    fire_the_open(&env, 2, CHIMERA_CLAIM_W);
    WAIT_FOR(env.evpl, atomic_load(&hook_breaks) >= 1, "the write open to recall the delegation");
    CHECK(atomic_load(&hook_breaks) == 1, "and only the write open did");
    open_trigger_teardown(&env, &d);
} /* test_read_open_does_not_fire */

/* A write delegation of the opener's client is coherent with its own write.
 * A write open of another client after it is the positive signal that the
 * trigger works on this file, so the count is read after it and must be the
 * one recall that open caused. */
static void
test_write_open_leaves_a_write_delegation_of_the_same_client(void)
{
    struct env            env;
    struct nfs_delegation d;

    fprintf(stderr, "\ntest_write_open_leaves_a_write_delegation_of_the_same_client\n");
    open_trigger_setup(&env, &d, 1, true, true);
    fire_the_open(&env, 1, CHIMERA_CLAIM_W);
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_IDLE, "the write open of the same client leaves it");
    fire_the_open(&env, 2, CHIMERA_CLAIM_W);
    WAIT_FOR(env.evpl, atomic_load(&hook_breaks) >= 1, "a write open of another client to recall it");
    CHECK(atomic_load(&hook_breaks) == 1, "and only that open did");
    open_trigger_teardown(&env, &d);
} /* test_write_open_leaves_a_write_delegation_of_the_same_client */

/* The session id of the record acquire for a delegation of a client with
 * this owner and verifier. */
static uint64_t
record_session_of_a_grant(
    const char *owner,
    uint64_t    verifier)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;
    struct nfs_client    *c = nfs_client_alloc(1, owner, (uint16_t) strlen(owner), verifier, 1);
    uint64_t              id;

    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_deleg(&env, &d, 1, true);
    d.client = c;
    chimera_nfs4_deleg_claim_wire(&d, &test_shared, c);
    (void) confirm_ask(&env, &d, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    id = arb.node[0].rec_session_id;
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
    return id;
} /* record_session_of_a_grant */

static void
test_record_acquire_carries_the_clients_session(void)
{
    uint64_t v5 = record_session_of_a_grant("o", 5);

    fprintf(stderr, "\ntest_record_acquire_carries_the_clients_session\n");
    CHECK(v5 != 0, "the record acquire carries a session");
    CHECK(v5 == nfs_claim_session_id("o", 1, 5), "it is the claim session of the client");
    CHECK(record_session_of_a_grant("o", 6) != v5, "a new verifier is a new session");
    CHECK(record_session_of_a_grant("o", 5) == v5, "the same owner and verifier is the same session");
} /* test_record_acquire_carries_the_clients_session */

/* A delegation destroyed for a shutdown leaves its record at the backend when
 * the backend keeps claims; a plain destroy gives it back. */
static void
test_shutdown_destroy_keeps_the_record(void)
{
    struct env             env;
    struct nfs_delegation *d;
    struct confirm_result  r;
    struct nfs_client     *c = nfs_client_alloc(1, "o", 1, 5, 1);

    fprintf(stderr, "\ntest_shutdown_destroy_keeps_the_record\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    real_open();
    d = make_real_deleg(&env, true);
    chimera_nfs4_deleg_claim_wire(d, &test_shared, c);  /* the client's claim session */
    (void) confirm_ask(&env, d, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    nfs_delegation_destroy_keep(d, &test_shared.nfs4_state_table, env.thread);
    chimera_thread_sleep_us(10000);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "a shutdown destroy does not release the record");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the backend still holds the record");
    quiesce(&env);
    real_close(&env);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_shutdown_destroy_keeps_the_record */

/* A delegation the way the reclaim path builds it: wired, held out of the
 * token, linked, with the client's claim session. */
static void
make_reclaim_deleg(
    struct env            *env,
    struct nfs_delegation *deleg,
    struct nfs_client     *c,
    bool                   write)
{
    struct chimera_claim_owner owner;

    memset(deleg, 0, sizeof(*deleg));
    deleg->file_state = env->file;
    atomic_store(&deleg->refcount, 1);
    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = 1;
    owner.owner_lo   = 1;
    chimera_vfs_claim_init_delegation(&deleg->claim, write, &owner);
    deleg->type   = write ? OPEN_DELEGATE_WRITE : OPEN_DELEGATE_READ;
    deleg->client = c;
    chimera_nfs4_deleg_claim_wire(deleg, &test_shared, c);
    deleg->claim.reclaim_first = 1;
    atomic_store_explicit(&deleg->open_phase, NFS4_DELEG_OPEN_PENDING,
                          memory_order_release);
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file,
                                        &deleg->claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "the reclaimed delegation links");
    deleg->lease_held = true;
} /* make_reclaim_deleg */

/* The same, made by nfs_delegation_create as the OPEN path makes it, so the
 * state table owns it and its last reference frees it. */
static struct nfs_delegation *
make_real_reclaim_deleg(
    struct env        *env,
    struct nfs_client *c,
    bool               write)
{
    struct nfs_delegation     *d;
    struct chimera_claim_owner owner;

    d = nfs_delegation_create(&fake_client, NULL,
                              write ? OPEN_DELEGATE_WRITE : OPEN_DELEGATE_READ,
                              env->fh, env->fh_len,
                              chimera_vfs_hash(env->fh, env->fh_len), 0,
                              &test_shared.nfs4_state_table, &real_sid);
    d->file_state = chimera_vfs_state_get(env->vfs->vfs_state, env->fh,
                                          env->fh_len,
                                          chimera_vfs_hash(env->fh, env->fh_len),
                                          true);
    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = 1;
    owner.owner_lo   = 1;
    chimera_vfs_claim_init_delegation(&d->claim, write, &owner);
    chimera_nfs4_deleg_claim_wire(d, &test_shared, c);
    d->claim.reclaim_first = 1;
    atomic_store_explicit(&d->open_phase, NFS4_DELEG_OPEN_PENDING,
                          memory_order_release);
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file,
                                        &d->claim, NULL) == CHIMERA_CLAIM_GRANTED,
          "the reclaimed delegation links");
    d->lease_held = true;
    return d;
} /* make_real_reclaim_deleg */

static void
test_reclaim_granted_is_live_once_the_token_covers(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;
    struct nfs_client    *c = nfs_client_alloc(1, "o", 1, 5, 1);

    fprintf(stderr, "\ntest_reclaim_granted_is_live_once_the_token_covers\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_reclaim_deleg(&env, &d, c, true);
    memset(&r, 0, sizeof(r));
    r.evpl = env.evpl;
    chimera_nfs4_deleg_reclaim(env.thread, env.vfs->vfs_state, env.file, &d,
                               confirm_cb, &r);
    confirm_wait(&r);
    CHECK(arb.node[0].rec_flags & CHIMERA_VFS_CLAIM_RECLAIM,
          "the record is a reclaim");
    CHECK(arb.node[0].rec_session_id == nfs_claim_session_id("o", 1, 5),
          "it names the client's claim session");
    CHECK(chimera_nfs4_deleg_reclaim_settle(&d, r.outcome) ==
          CHIMERA_NFS4_RECLAIM_LIVE, "a grant is live");
    CHECK(chimera_nfs4_deleg_reclaim_covered(env.thread, &d, CHIMERA_VFS_OK) ==
          CHIMERA_NFS4_RECLAIM_LIVE, "and stays live once the token covers");
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_IDLE, "no break is armed");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_reclaim_granted_is_live_once_the_token_covers */

static void
test_reclaim_refused_hands_back_a_recall(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;
    struct nfs_client    *c = nfs_client_alloc(1, "o", 1, 5, 1);

    fprintf(stderr, "\ntest_reclaim_refused_hands_back_a_recall\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_RECORD;
    make_reclaim_deleg(&env, &d, c, true);
    memset(&r, 0, sizeof(r));
    r.evpl = env.evpl;
    chimera_nfs4_deleg_reclaim(env.thread, env.vfs->vfs_state, env.file, &d,
                               confirm_cb, &r);
    confirm_wait(&r);
    CHECK(chimera_nfs4_deleg_reclaim_settle(&d, r.outcome) ==
          CHIMERA_NFS4_RECLAIM_RECALL, "a refusal hands the delegation back with the recall flag");
    CHECK(d.claim.recall_from_backend == 1 &&
          d.claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING,
          "and the revoke clock is armed");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "nothing is held at the backend");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_reclaim_refused_hands_back_a_recall */

static void
test_reclaim_waiting_answers_delay(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;
    struct nfs_client    *c = nfs_client_alloc(1, "o", 1, 5, 1);

    fprintf(stderr, "\ntest_reclaim_waiting_answers_delay\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_RECORD;
    make_reclaim_deleg(&env, &d, c, false);
    memset(&r, 0, sizeof(r));
    r.evpl = env.evpl;
    chimera_nfs4_deleg_reclaim(env.thread, env.vfs->vfs_state, env.file, &d,
                               confirm_cb, &r);
    confirm_wait(&r);
    CHECK(chimera_nfs4_deleg_reclaim_settle(&d, r.outcome) ==
          CHIMERA_NFS4_RECLAIM_DELAY, "waiting answers delay");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the claim holds no record");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_reclaim_waiting_answers_delay */

/* A granted record whose token is not covered in the bound, for any reason, is
 * released with the ordinary release call and the delegation is handed back
 * with the recall flag.  The claim stays linked: nothing is dropped from the
 * process while a record is live, and here none is. */
static void
test_reclaim_uncovered_releases_the_record_and_recalls(void)
{
    struct env             env;
    struct nfs_delegation  d;
    struct confirm_result  r;
    struct nfs_client     *c        = nfs_client_alloc(1, "o", 1, 5, 1);
    enum chimera_vfs_error causes[] = { CHIMERA_VFS_ERETRY, CHIMERA_VFS_EACCES };
    int                    i;

    fprintf(stderr, "\ntest_reclaim_uncovered_releases_the_record_and_recalls\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);

    for (i = 0; i < 2; i++) {
        make_reclaim_deleg(&env, &d, c, false);
        memset(&r, 0, sizeof(r));
        r.evpl = env.evpl;
        chimera_nfs4_deleg_reclaim(env.thread, env.vfs->vfs_state, env.file, &d,
                                   confirm_cb, &r);
        confirm_wait(&r);
        CHECK(chimera_nfs4_deleg_reclaim_settle(&d, r.outcome) ==
              CHIMERA_NFS4_RECLAIM_LIVE, "the grant is live so far");
        CHECK(chimera_nfs4_deleg_reclaim_covered(env.thread, &d, causes[i]) ==
              CHIMERA_NFS4_RECLAIM_RECALL, "an uncovered token hands back a recall");
        WAIT_FOR(NULL, arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == i + 1,
                 "the record to be released");
        CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
              "nothing is held at the backend");
        CHECK(d.claim.file == env.file, "the claim stays linked");
        CHECK(d.claim.recall_from_backend == 1 &&
              d.claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING,
              "and the revoke clock is armed");

        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
        chimera_thread_sleep_us(20000);
        CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == i + 1,
              "releasing the claim does not release the record again");
    }
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_reclaim_uncovered_releases_the_record_and_recalls */

/* The open of the file fails after the record was granted: the delegation is
 * destroyed, and the record is released once with the claim. */
static void
test_reclaim_failed_open_releases_the_record_once(void)
{
    struct env             env;
    struct nfs_delegation *d;
    struct confirm_result  r;
    struct nfs_client     *c = nfs_client_alloc(1, "o", 1, 5, 1);

    fprintf(stderr, "\ntest_reclaim_failed_open_releases_the_record_once\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    real_open();
    d = make_real_reclaim_deleg(&env, c, true);
    memset(&r, 0, sizeof(r));
    r.evpl = env.evpl;
    /* The reference the OPEN takes before it asks. */
    atomic_fetch_add_explicit(&d->refcount, 1, memory_order_acq_rel);
    chimera_nfs4_deleg_reclaim(env.thread, env.vfs->vfs_state, env.file, d,
                               confirm_cb, &r);
    confirm_wait(&r);
    CHECK(chimera_nfs4_deleg_reclaim_settle(d, r.outcome) ==
          CHIMERA_NFS4_RECLAIM_LIVE, "the grant is live so far");
    CHECK(chimera_nfs4_deleg_reclaim_covered(env.thread, d, CHIMERA_VFS_OK) ==
          CHIMERA_NFS4_RECLAIM_LIVE, "and covered");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record is held");

    /* What chimera_nfs4_open_finish does for a status that is not OK. */
    nfs_delegation_destroy(d, &test_shared.nfs4_state_table, env.thread);
    nfs_state_table_release(&test_shared.nfs4_state_table, d,
                            NFS4_SLOT_TYPE_DELEG, env.thread);
    WAIT_FOR(NULL, arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
             "the record to be released");
    chimera_thread_sleep_us(20000);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "exactly once");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "nothing is held at the backend");
    quiesce(&env);
    real_close(&env);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_reclaim_failed_open_releases_the_record_once */

/* The record was granted, then a conflicting claim broke the delegation before
 * the OPEN looked at the answer.  The delegation is still handed back, with the
 * recall flag; the record stays held until the client returns it. */
static void
test_reclaim_granted_then_broken_before_the_answer_is_read_is_a_recall(void)
{
    struct env                        env;
    struct nfs_delegation             d;
    struct confirm_result             r;
    struct nfs_client                *c = nfs_client_alloc(1, "o", 1, 5, 1);
    struct chimera_claim_owner        o2;
    struct chimera_vfs_claim          other;
    struct chimera_vfs_claim_conflict conflict;

    fprintf(stderr, "\ntest_reclaim_granted_then_broken_before_the_answer_is_read_is_a_recall\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_reclaim_deleg(&env, &d, c, true);
    memset(&r, 0, sizeof(r));
    r.evpl = env.evpl;
    chimera_nfs4_deleg_reclaim(env.thread, env.vfs->vfs_state, env.file, &d,
                               confirm_cb, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    memset(&o2, 0, sizeof(o2));
    o2.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    o2.client_key = 2;
    o2.owner_lo   = 2;
    memset(&other, 0, sizeof(other));
    chimera_vfs_claim_init_delegation(&other, true, &o2);
    (void) chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &other, &conflict);
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "the delegation is broken");

    CHECK(chimera_nfs4_deleg_reclaim_settle(&d, r.outcome) ==
          CHIMERA_NFS4_RECLAIM_RECALL, "a broken grant is handed back with the recall flag");
    CHECK(d.claim.recall_from_backend == 1, "marked as a backend recall");
    CHECK(d.claim.file == env.file, "the claim stays linked");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record is held while the client has the delegation");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &other);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_reclaim_granted_then_broken_before_the_answer_is_read_is_a_recall */

/* A grant for a delegation that was destroyed meanwhile cannot be handed back:
 * the answer is delay, and the destroy releases the claim and the record. */
static void
test_reclaim_granted_for_a_destroyed_delegation_answers_delay(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;
    struct nfs_client    *c = nfs_client_alloc(1, "o", 1, 5, 1);

    fprintf(stderr, "\ntest_reclaim_granted_for_a_destroyed_delegation_answers_delay\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_reclaim_deleg(&env, &d, c, true);
    memset(&r, 0, sizeof(r));
    r.evpl = env.evpl;
    chimera_nfs4_deleg_reclaim(env.thread, env.vfs->vfs_state, env.file, &d,
                               confirm_cb, &r);
    confirm_wait(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    atomic_store(&d.destroyed, 1);
    CHECK(chimera_nfs4_deleg_reclaim_settle(&d, r.outcome) ==
          CHIMERA_NFS4_RECLAIM_DELAY, "a destroyed delegation answers delay");
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_IDLE, "no break is armed on it");
    atomic_store(&d.destroyed, 0);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_reclaim_granted_for_a_destroyed_delegation_answers_delay */

/* The reclaimed delegation is broken while its OPEN is still pending: the reply
 * is not declined.  The delegation is filled with the recall flag, the claim
 * stays in its broken state, and the record is held until the client returns it
 * or the revoke clock fires, counted from the close of grace. */
static void
test_reclaim_broken_while_pending_is_handed_back_with_the_recall_flag(void)
{
    struct env                        env;
    struct nfs_delegation             d;
    struct confirm_result             r;
    struct nfs_client                *c = nfs_client_alloc(1, "o", 1, 5, 1);
    struct chimera_claim_owner        o2;
    struct chimera_vfs_claim          other;
    struct chimera_vfs_claim_conflict conflict;

    fprintf(stderr, "\ntest_reclaim_broken_while_pending_is_handed_back_with_the_recall_flag\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    make_reclaim_deleg(&env, &d, c, true);
    memset(&r, 0, sizeof(r));
    r.evpl = env.evpl;
    chimera_nfs4_deleg_reclaim(env.thread, env.vfs->vfs_state, env.file, &d,
                               confirm_cb, &r);
    confirm_wait(&r);
    CHECK(chimera_nfs4_deleg_reclaim_settle(&d, r.outcome) ==
          CHIMERA_NFS4_RECLAIM_LIVE, "the grant is live so far");

    /* A conflicting claim breaks it while the OPEN is pending. */
    memset(&o2, 0, sizeof(o2));
    o2.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    o2.client_key = 2;
    o2.owner_lo   = 2;
    memset(&other, 0, sizeof(other));
    chimera_vfs_claim_init_delegation(&other, true, &o2);
    (void) chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &other, &conflict);
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "the delegation is broken");

    /* What chimera_nfs4_open_finish does for a broken reclaimed delegation. */
    chimera_nfs4_deleg_reclaim_broken(&d);
    CHECK(d.claim.file == env.file && d.claim.recall_from_backend == 1,
          "the claim stays linked in its broken state, marked as a backend recall");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record is held while the client has the delegation");

    /* The grace-aware clock applies to it from now on: while the window is
     * open the break is not expired. */
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    CHECK(!chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d.claim),
          "not revoked while the window is open");
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &other);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d.claim);
    env_close(&env);
    evpl_mutex_destroy(&c->lock);
    free(c);
} /* test_reclaim_broken_while_pending_is_handed_back_with_the_recall_flag */

/* An OPEN that finds an open state holding `held` and asks for `asked`, as
 * the coalesced path decides it: the trigger fires only when write is added. */
static void
fire_the_coalesced_open(
    struct env *env,
    uint64_t    client,
    uint32_t    held,
    uint32_t    asked)
{
    struct chimera_vfs_open_handle handle;
    struct chimera_claim_owner     owner;

    if (!chimera_nfs4_open_adds_write(held, asked)) {
        return;
    }
    memset(&handle, 0, sizeof(handle));
    memcpy(handle.fh, env->fh, env->fh_len);
    handle.fh_len  = env->fh_len;
    handle.fh_hash = chimera_vfs_hash(env->fh, env->fh_len);
    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = client;
    owner.owner_lo   = 2;
    chimera_nfs4_open_fire_write_trigger(env->vfs->vfs_state, &handle, &owner, CHIMERA_CLAIM_W);
} /* fire_the_coalesced_open */

/* Upgrading read to write recalls the opener's own read delegation, once.
 * The no-add cases come first; the upgrade is the positive signal, and the
 * count after it is the one recall it caused. */
static void
test_a_coalesced_open_fires_only_when_it_adds_write(void)
{
    struct env            env;
    struct nfs_delegation d;
    const uint32_t        R = OPEN4_SHARE_ACCESS_READ;
    const uint32_t        W = OPEN4_SHARE_ACCESS_WRITE;

    fprintf(stderr, "\ntest_a_coalesced_open_fires_only_when_it_adds_write\n");
    CHECK(!chimera_nfs4_open_adds_write(R, R), "read to read adds no write");
    CHECK(!chimera_nfs4_open_adds_write(W, W), "write to write adds no write");
    CHECK(!chimera_nfs4_open_adds_write(R | W, W), "read-write to write adds no write");
    CHECK(chimera_nfs4_open_adds_write(R, W), "read to write adds write");
    CHECK(chimera_nfs4_open_adds_write(R, R | W), "read to read-write adds write");

    open_trigger_setup(&env, &d, 1, false, true);
    fire_the_coalesced_open(&env, 1, R, R);
    fire_the_coalesced_open(&env, 1, W, W);
    CHECK(d.claim.break_state == CHIMERA_CLAIM_BREAK_IDLE, "no added write leaves the delegation alone");
    fire_the_coalesced_open(&env, 1, R, W);
    WAIT_FOR(env.evpl, atomic_load(&hook_breaks) >= 1, "the upgrade to recall the read delegation");
    CHECK(atomic_load(&hook_breaks) == 1, "once");
    open_trigger_teardown(&env, &d);
} /* test_a_coalesced_open_fires_only_when_it_adds_write */

static void
test_the_recall_deadline_is_one_lease_period(void)
{
    fprintf(stderr, "\ntest_the_recall_deadline_is_one_lease_period\n");
    CHECK(nfs_deleg_recall_deadline_ms(&test_shared) == 90000, "90 s lease, 90000 ms");
} /* test_the_recall_deadline_is_one_lease_period */

/* The grant path and the tests wire a delegation's claim with one function.
 * Each field is asserted by itself, so a line dropped from it shows by name. */
static void
test_the_grant_wires_every_claim_field(void)
{
    struct chimera_server_nfs_shared shared;
    struct nfs_client                client;
    struct nfs_delegation            d;

    fprintf(stderr, "\ntest_the_grant_wires_every_claim_field\n");
    memset(&shared, 0, sizeof(shared));
    memset(&client, 0, sizeof(client));
    memset(&d, 0, sizeof(d));
    shared.nfs_lease_time_s = 45;
    client.claim_session_id = 0x5eed1234abcdULL;
    chimera_nfs4_deleg_claim_wire(&d, &shared, &client);

    CHECK(d.claim.recall_deadline_ms == 45000, "wire: recall_deadline_ms is one lease period");
#ifdef _WIN32
    /* The program and the DLL see different addresses for an exported
     * function, so only check that each callback is wired. */
    CHECK(d.claim.break_cb != NULL, "wire: break_cb");
    CHECK(d.claim.is_alive_cb != NULL, "wire: is_alive_cb");
    CHECK(d.claim.revoked_cb != NULL, "wire: revoked_cb");
    CHECK(d.claim.hold_cb != NULL, "wire: hold_cb");
    CHECK(d.claim.unhold_cb != NULL, "wire: unhold_cb");
#else  /* ifdef _WIN32 */
    CHECK(d.claim.break_cb == nfs4_delegation_break_cb, "wire: break_cb");
    CHECK(d.claim.is_alive_cb == nfs_delegation_lease_alive, "wire: is_alive_cb");
    CHECK(d.claim.revoked_cb == nfs_delegation_revoked_cb, "wire: revoked_cb");
    CHECK(d.claim.hold_cb == nfs_delegation_hold, "wire: hold_cb");
    CHECK(d.claim.unhold_cb == nfs_delegation_unhold, "wire: unhold_cb");
#endif /* ifdef _WIN32 */
    CHECK(d.claim.cb_private == &d, "wire: cb_private is the delegation");
    CHECK(d.claim.record_session_id == client.claim_session_id,
          "wire: record_session_id is the client's claim session");
} /* test_the_grant_wires_every_claim_field */

/* The delegation holds a reference on its client: a recall, the revoke and
 * the lease test can run after the client's teardown dropped the table's
 * reference, and read the client through it.  Without the reference the
 * teardown frees the client under the delegation (ASan). */
static void
test_a_delegation_keeps_its_client_alive(void)
{
    struct nfs_client     *c = calloc(1, sizeof(*c));
    struct nfs_delegation *d;
    struct stateid4        sid;
    uint8_t                fh[8] = { 1, 2, 3, 4, 5, 6, 7, 8 };

    fprintf(stderr, "\ntest_a_delegation_keeps_its_client_alive\n");
    atomic_store(&c->refcount, 1); /* the table's */
    evpl_mutex_init(&c->lock, NULL);
    nfs_state_table_init(&test_shared.nfs4_state_table, 1);

    d = nfs_delegation_create(c, NULL, OPEN_DELEGATE_READ, fh, sizeof(fh), 7, 0,
                              &test_shared.nfs4_state_table, &sid);
    CHECK(atomic_load(&c->refcount) == 2, "the delegation took a reference");

    nfs_client_put(c); /* the client's teardown drops the table's reference */
    CHECK(atomic_load(&c->refcount) == 1, "the delegation's reference remains");

    CHECK(nfs_delegation_lease_alive(NULL, d), "the lease test reads the client");
    nfs_delegation_revoked_cb(NULL, d);
    CHECK(atomic_load(&c->revoked_deleg_count) == 1, "the revoke callback reaches the client");

    nfs_delegation_destroy(d, &test_shared.nfs4_state_table, NULL); /* frees d, then c */
    nfs_state_table_free(&test_shared.nfs4_state_table, NULL);
} /* test_a_delegation_keeps_its_client_alive */

/* The BADSESSION retry timer re-arms a recall only for a delegation whose
 * claim is held and breaking and whose state is ACTIVE.  A returned or a
 * revoked delegation is left alone: RETURNED is never overwritten and no
 * recall goes out again. */
static void
test_the_recall_retry_leaves_a_returned_or_revoked_delegation_alone(void)
{
    struct env            env;
    struct nfs_delegation d;
    struct confirm_result r;

    fprintf(stderr, "\ntest_the_recall_retry_leaves_a_returned_or_revoked_delegation_alone\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);

    make_deleg(&env, &d, 1, true);
    (void) confirm_ask(&env, &d, &r);
    confirm_wait(&r);

    /* Held but not breaking. */
    CHECK(!nfs4_cb_recall_rearm(&d), "a claim that is not breaking is not re-armed");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_ACTIVE, "and stays ACTIVE");

    /* Revoked: the claim is held but no longer breaking. */
    evpl_mutex_lock(&env.file->lock);
    d.claim.break_state = CHIMERA_CLAIM_BREAK_REVOKED;
    evpl_mutex_unlock(&env.file->lock);
    CHECK(!nfs4_cb_recall_rearm(&d), "a revoked delegation is not recalled again");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_ACTIVE, "and stays ACTIVE");

    /* Returned, while the delegation still reads as held and breaking (the
     * window before the claim is released): RETURNED stands. */
    chimera_nfs4_deleg_return_claim(env.vfs->vfs_state, &d);
    d.lease_held = true;
    evpl_mutex_lock(&env.file->lock);
    d.claim.break_state = CHIMERA_CLAIM_BREAK_BREAKING;
    evpl_mutex_unlock(&env.file->lock);
    CHECK(!nfs4_cb_recall_rearm(&d), "a returned delegation is not re-armed");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_RETURNED,
          "RETURNED is not overwritten");

    /* Breaking and ACTIVE: the retry goes ahead. */
    atomic_store(&d.cb_recall_state, NFS4_DELEG_ACTIVE);
    CHECK(nfs4_cb_recall_rearm(&d), "a breaking ACTIVE delegation is re-armed");
    CHECK(atomic_load(&d.cb_recall_state) == NFS4_DELEG_RECALLING, "as RECALLING");
    CHECK(!nfs4_cb_recall_rearm(&d), "and only once");
    d.lease_held = false;

    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    env_close(&env);
} /* test_the_recall_retry_leaves_a_returned_or_revoked_delegation_alone */

/* What an OPEN asks the token for, and what it answers when the wait ends. */
static void
test_open_cover_need_maps_share_access(void)
{
    const uint32_t R = OPEN4_SHARE_ACCESS_READ;
    const uint32_t W = OPEN4_SHARE_ACCESS_WRITE;

    fprintf(stderr, "\ntest_open_cover_need_maps_share_access\n");
    CHECK(chimera_nfs4_open_cover_need(R) == CHIMERA_CLAIM_R, "read asks for R");
    CHECK(chimera_nfs4_open_cover_need(W) == CHIMERA_CLAIM_W, "write asks for W");
    CHECK(chimera_nfs4_open_cover_need(R | W) == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W), "both asks for both");
    CHECK(chimera_nfs4_open_cover_need(R | OPEN4_SHARE_ACCESS_WANT_NO_DELEG) == CHIMERA_CLAIM_R,
          "a want-delegation flag adds nothing");
    CHECK(chimera_nfs4_open_cover_need(W | OPEN4_SHARE_ACCESS_WANT_ANY_DELEG) == CHIMERA_CLAIM_W,
          "nor does the any-delegation value");
} /* test_open_cover_need_maps_share_access */

static void
test_open_cover_bound_is_unbounded_only_for_a_created_file(void)
{
    fprintf(stderr, "\ntest_open_cover_bound_is_unbounded_only_for_a_created_file\n");
    CHECK(chimera_nfs4_open_cover_bound(true) == CHIMERA_VFS_COVER_UNBOUNDED, "a created file never gives up");
    CHECK(chimera_nfs4_open_cover_bound(false) == CHIMERA_VFS_COVER_BOUND_MS, "any other open has the bound");
} /* test_open_cover_bound_is_unbounded_only_for_a_created_file */

static void
test_cover_status_maps_ok_eretry_eaccess(void)
{
    fprintf(stderr, "\ntest_cover_status_maps_ok_eretry_eaccess\n");
    CHECK(chimera_nfs4_cover_status(CHIMERA_VFS_OK) == NFS4_OK, "OK is OK");
    CHECK(chimera_nfs4_cover_status(CHIMERA_VFS_ERETRY) == NFS4ERR_DELAY, "ERETRY is DELAY");
    CHECK(chimera_nfs4_cover_status(CHIMERA_VFS_EACCES) == NFS4ERR_ACCESS, "EACCES is ACCESS");
    CHECK(chimera_nfs4_cover_status(CHIMERA_VFS_ESTALE) == chimera_nfs4_errno_to_nfsstat4(CHIMERA_VFS_ESTALE),
          "another code goes through the generic mapping");
    CHECK(chimera_nfs4_cover_status(CHIMERA_VFS_ESTALE) == NFS4ERR_STALE, "a stale handle is STALE");
} /* test_cover_status_maps_ok_eretry_eaccess */

static void
test_open_cover_outcome_table(void)
{
    fprintf(stderr, "\ntest_open_cover_outcome_table\n");
    CHECK(chimera_nfs4_open_cover_outcome(false, CHIMERA_VFS_OK) == CHIMERA_NFS4_OPEN_COVER_PROCEED,
          "a covered open goes on");
    CHECK(chimera_nfs4_open_cover_outcome(true, CHIMERA_VFS_OK) == CHIMERA_NFS4_OPEN_COVER_PROCEED,
          "a covered create goes on");
    CHECK(chimera_nfs4_open_cover_outcome(false, CHIMERA_VFS_ERETRY) == CHIMERA_NFS4_OPEN_COVER_ANSWER,
          "an uncovered open answers");
    CHECK(chimera_nfs4_open_cover_outcome(false, CHIMERA_VFS_EACCES) == CHIMERA_NFS4_OPEN_COVER_ANSWER,
          "a refused open answers");
    CHECK(chimera_nfs4_open_cover_outcome(false, CHIMERA_VFS_ESTALE) == CHIMERA_NFS4_OPEN_COVER_ANSWER,
          "an open with another error answers");
    CHECK(chimera_nfs4_open_cover_outcome(true, CHIMERA_VFS_ERETRY) == CHIMERA_NFS4_OPEN_COVER_PROCEED_NO_DELEG,
          "a create that cannot be covered goes on without a delegation");
    CHECK(chimera_nfs4_open_cover_outcome(true, CHIMERA_VFS_EACCES) == CHIMERA_NFS4_OPEN_COVER_PROCEED_NO_DELEG,
          "also when refused");
    CHECK(chimera_nfs4_open_cover_outcome(true, CHIMERA_VFS_ESTALE) == CHIMERA_NFS4_OPEN_COVER_PROCEED_NO_DELEG,
          "and on any other error");
} /* test_open_cover_outcome_table */

/* The cover wait first, then the delegation and its record, the order the
 * OPEN's grant keeps: the answer of the wait starts the rest. */
struct chain {
    struct env           *env;
    struct nfs_delegation d;
    struct confirm_result r;
    _Atomic int           fired;
    enum chimera_vfs_error result;
    int                   record_asks_at_cb;
    int                   token_asks_at_cb;
};

static void
chain_cb(
    enum chimera_vfs_error result,
    void                  *private_data)
{
    struct chain *c = private_data;

    c->result            = result;
    c->token_asks_at_cb  = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);
    c->record_asks_at_cb = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD);
    atomic_store(&c->fired, 1);
} /* chain_cb */

static void
test_open_cover_runs_before_the_record_request(void)
{
    struct env   env;
    struct chain c;

    fprintf(stderr, "\ntest_open_cover_runs_before_the_record_request\n");
    memset(&c, 0, sizeof(c));
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb_defer_token_next();

    chimera_vfs_cover_wait(env.thread, &env.cred, env.fh, env.fh_len,
                           chimera_vfs_hash(env.fh, env.fh_len), CHIMERA_CLAIM_R,
                           CHIMERA_VFS_COVER_BOUND_MS, chain_cb, &c);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    CHECK(!atomic_load(&c.fired), "the wait is parked");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "no record request while the cover is parked");

    arb_complete_deferred();
    WAIT_FOR(env.evpl, atomic_load(&c.fired), "the cover to answer");
    CHECK(c.result == CHIMERA_VFS_OK, "the wait is covered");
    CHECK(c.token_asks_at_cb == 1 && c.record_asks_at_cb == 0,
          "the token was asked for, and no record yet, when the wait answered");

    c.env = &env;
    make_deleg(&env, &c.d, 1, false);
    CHECK(confirm_ask(&env, &c.d, &c.r) == CHIMERA_NFS4_CONFIRM_PENDING, "then the record is asked for");
    confirm_wait(&c.r);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "one token acquire in all");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1, "and one record request after it");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c.d.claim);
    env_close(&env);
} /* test_open_cover_runs_before_the_record_request */

static void
test_open_cover_late_then_retry_finds_it(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_open_cover_late_then_retry_finds_it\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb_defer_token_next();

    cw_start(&env, &cw, chimera_nfs4_open_cover_need(OPEN4_SHARE_ACCESS_READ), 50);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the bound to end the wait");
    CHECK(cw.result == CHIMERA_VFS_ERETRY, "the first wait gives up");
    CHECK(chimera_nfs4_cover_status(cw.result) == NFS4ERR_DELAY, "which the OPEN answers as DELAY");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "after one token acquire");

    arb_complete_deferred();
    WAIT_FOR(env.evpl, env_file_holds_used(&env, CHIMERA_CLAIM_R),
             "the grant to arrive");
    cw_start(&env, &cw, CHIMERA_CLAIM_R, 50);
    CHECK(atomic_load(&cw.fired) && cw.result == CHIMERA_VFS_OK, "the retry is covered at once");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "with no second acquire");
    env_close(&env);
} /* test_open_cover_late_then_retry_finds_it */

static void
test_open_on_a_backend_without_a_token_is_unchanged(void)
{
    struct env env;
    uint64_t   caps[2] = { CAPS_SHARED_ONLY, CAPS_TOKEN };
    int        i;

    fprintf(stderr, "\ntest_open_on_a_backend_without_a_token_is_unchanged\n");
    for (i = 0; i < 2; i++) {
        arb_reset();
        env_open(&env, caps[i]);
        CHECK(!chimera_vfs_backend_has_token(env.thread, env.dir_fh, env.dir_fh_len),
              "the gate is false without a token");
        CHECK(chimera_vfs_state_get(env.vfs->vfs_state, env.dir_fh, env.dir_fh_len,
                                    chimera_vfs_hash(env.dir_fh, env.dir_fh_len), false) == NULL,
              "the gate made no file state");
        CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "and asked for nothing");
        env_close(&env);
    }
    arb_reset();
    env_open(&env, CAPS_RECORD);
    CHECK(chimera_vfs_backend_has_token(env.thread, env.fh, env.fh_len), "a record backend has one");
    env_close(&env);
} /* test_open_on_a_backend_without_a_token_is_unchanged */

/* The back half of an OPEN on a backend with a token, driven through the real
 * cover wait and the real install path.  The request, the session and the
 * client are the ones an OPEN reads; the compound is run inline, so the end of
 * the OPEN shows as the thread's "again" flag. */
struct open_rig {
    struct env                      *env;
    struct chimera_server_nfs_thread thread;
    struct nfs4_session              session;
    struct nfs_client               *client;
    struct COMPOUND4args             args;
    struct nfs_argop4                argop;
    struct nfs_resop4                resop;
    struct nfs_request               req;
    uint8_t                          owner[8];
    struct evpl_rpc2_encoding        encoding;
    xdr_dbuf                        *dbuf;
};

struct ref_result {
    int                             done;
    struct chimera_vfs_open_handle *handle;
};

static void
ref_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct ref_result *r = private_data;

    CHECK(error_code == CHIMERA_VFS_OK, "the extra reference opens");
    r->handle = oh;
    r->done   = 1;
} /* ref_cb */

/* One more reference on the file's open handle, as the VFS open of an OPEN
 * would hand over. */
static struct chimera_vfs_open_handle *
open_ref(struct env *env)
{
    struct ref_result r = { 0 };

    chimera_vfs_open_fh(env->thread, &env->cred, env->fh, env->fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, ref_cb, &r);
    WAIT_FOR(env->evpl, r.done, "the extra reference");
    return r.handle;
} /* open_ref */

static struct chimera_server_config *rig_config;

static void
rig_open(
    struct open_rig *rig,
    struct env      *env,
    bool             delegations)
{
    memset(rig, 0, sizeof(*rig));
    rig->env = env;
    real_open();
    if (!rig_config) {
        rig_config = chimera_server_config_init();
    }
    chimera_server_config_set_nfs4_delegations(rig_config, delegations);
    test_shared.config = rig_config;

    rig->thread.shared     = &test_shared;
    rig->thread.vfs        = env->vfs;
    rig->thread.vfs_thread = env->thread;
    rig->thread.evpl       = env->evpl;
    rig->thread.active     = 1;

    rig->client                 = nfs_client_alloc(1, "rig", 3, 5, 1);
    rig->session.client_unified = rig->client;

    /* A real dbuf: chimera_nfs4_open_deleg_fill allocates the delegation
     * permissions ACE's "who" string out of req->encoding->dbuf. */
    rig->dbuf          = xdr_dbuf_alloc(65536);
    rig->encoding.dbuf = rig->dbuf;
} /* rig_open */

static void
rig_close(struct open_rig *rig)
{
    nfs_client_destroy(rig->client, &test_shared.nfs4_state_table, rig->env->thread, true);
    xdr_dbuf_free(rig->dbuf);
    real_close(rig->env);
} /* rig_close */

/* Fill the request for an OPEN by `owner` for `share_access`, as one more
 * entry of a pooled request. */
static struct nfs_request *
rig_request(
    struct open_rig                *rig,
    const char                     *owner,
    uint32_t                        share_access,
    struct chimera_vfs_open_handle *parent)
{
    struct nfs_request *req = &rig->req;
    struct OPEN4args   *a   = &rig->argop.opopen;

    memset(req, 0, sizeof(*req));
    memset(&rig->resop, 0, sizeof(rig->resop));
    memset(&rig->argop, 0, sizeof(rig->argop));
    memset(rig->owner, 0, sizeof(rig->owner));
    memcpy(rig->owner, owner, strlen(owner));

    rig->argop.argop                   = OP_OPEN;
    a->share_access                    = share_access;
    a->share_deny                      = OPEN4_SHARE_DENY_NONE;
    a->owner.owner.data                = rig->owner;
    a->owner.owner.len                 = (uint32_t) strlen(owner);
    a->claim.claim                     = CLAIM_NULL;
    rig->args.argarray                 = &rig->argop;
    rig->args.num_argarray             = 1;
    rig->req.res_compound.resarray     = &rig->resop;
    rig->req.res_compound.num_resarray = 1;

    req->thread        = &rig->thread;
    req->session       = &rig->session;
    req->args_compound = &rig->args;
    req->minorversion  = 1;
    req->cred          = rig->env->cred;
    req->handle        = parent;
    req->encoding      = &rig->encoding;
    xdr_dbuf_reset(rig->dbuf);
    rig->thread.again = 0;
    return req;
} /* rig_request */

static struct OPEN4res *
rig_res(struct open_rig *rig)
{
    return &rig->resop.opopen;
} /* rig_res */

static bool
rig_replied(struct open_rig *rig)
{
    return rig->thread.again != 0;
} /* rig_replied */

static uint32_t
claims_held_on(struct env *env)
{
    uint32_t n = 0;
    int      i;

    evpl_mutex_lock(&env->file->lock);
    for (i = 0; i < CHIMERA_CLAIM_CLASS_COUNT; i++) {
        struct chimera_vfs_claim *c;

        for (c = env->file->claims[i]; c; c = c->next) {
            n++;
        }
    }
    evpl_mutex_unlock(&env->file->lock);
    return n;
} /* claims_held_on */

/* A non-created OPEN whose cover gives up answers DELAY, drops both handles
 * once each, and leaves no state, no share claim and no delegation. */
static void
test_open_cover_retry_answers_delay_and_leaves_nothing(void)
{
    struct env                      env;
    struct open_rig                 rig;
    struct nfs_request             *req;
    struct chimera_vfs_open_handle *witness, *h_open, *h_parent;
    struct otel_span                span;
    uint32_t                        witness_before, expect;

    fprintf(stderr, "\ntest_open_cover_retry_answers_delay_and_leaves_nothing\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    rig_open(&rig, &env, true);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    witness                              = open_ref(&env);
    h_open                               = open_ref(&env);
    h_parent                             = open_ref(&env);
    witness_before                       = witness->opencnt;
    expect                               = witness_before - (h_open == witness) - (h_parent == witness);

    req = rig_request(&rig, "o", OPEN4_SHARE_ACCESS_READ, h_parent);
    memset(&span, 0, sizeof(span));
    env.thread->otel_parent = &span;
    arb_defer_token_next();
    chimera_nfs4_open_cover_start(req, h_open, NULL, false);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    CHECK(!rig_replied(&rig), "the OPEN is parked");
    CHECK(witness->opencnt == witness_before, "nothing is released while parked");

    backdate_parked_covers(&env, 1500);
    WAIT_FOR(env.evpl, rig_replied(&rig), "the bound to end the wait");
    CHECK(rig_res(&rig)->status == NFS4ERR_DELAY, "the OPEN answers DELAY");
    CHECK(rig.req.res_compound.status == NFS4ERR_DELAY, "and the compound carries it");
    CHECK(witness->opencnt == expect, "each handle was released exactly once");
    CHECK(env.thread->otel_parent == &span, "the trace parent is back");
    CHECK(!nfs_client_has_open_state_for_fh(rig.client, env.fh, env.fh_len), "no open state");
    CHECK(claims_held_on(&env) == 0, "no share claim");
    CHECK(rig.req.open_deleg == NULL &&
          rig_res(&rig)->resok4.delegation.delegation_type == OPEN_DELEGATE_NONE, "no delegation");

    arb_complete_deferred();
    chimera_vfs_release(env.thread, witness);
    rig_close(&rig);
    env_close(&env);
} /* test_open_cover_retry_answers_delay_and_leaves_nothing */

/* A creating OPEN whose cover fails still succeeds: the state is installed
 * and the reply offers no delegation, though delegations are on. */
static void
test_open_cover_failure_on_a_create_installs_state_without_delegation(void)
{
    struct env                      env;
    struct open_rig                 rig;
    struct nfs_request             *req;
    struct chimera_vfs_open_handle *witness, *h_open, *h_parent;
    uint32_t                        witness_before, expect;

    fprintf(stderr, "\ntest_open_cover_failure_on_a_create_installs_state_without_delegation\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    rig_open(&rig, &env, true);
    witness        = open_ref(&env);
    h_open         = open_ref(&env);
    h_parent       = open_ref(&env);
    witness_before = witness->opencnt;
    /* The state takes the open handle; the parent is released. */
    expect = witness_before - (h_parent == witness);

    req = rig_request(&rig, "o", OPEN4_SHARE_ACCESS_READ, h_parent);
    evpl_mutex_lock(&arb.lock);
    arb.fail        = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    arb.fail_status = CHIMERA_VFS_EIO;
    evpl_mutex_unlock(&arb.lock);
    chimera_nfs4_open_cover_start(req, h_open, NULL, true);
    WAIT_FOR(env.evpl, rig_replied(&rig), "the OPEN to answer");

    CHECK(rig_res(&rig)->status == NFS4_OK, "the create answers OK");
    CHECK(rig.req.res_compound.status == NFS4_OK, "and so does the compound");
    CHECK(rig.req.open_cover_no_deleg, "no delegation was decided");
    CHECK(rig_res(&rig)->resok4.delegation.delegation_type == OPEN_DELEGATE_NONE, "the reply offers none");
    CHECK(rig.req.open_deleg == NULL, "none is pending");
    CHECK(nfs_client_has_open_state_for_fh(rig.client, env.fh, env.fh_len), "the state is installed");
    CHECK(witness->opencnt == expect, "the parent was released and the open handle went to the state");

    chimera_vfs_release(env.thread, witness);
    rig_close(&rig);
    env_close(&env);
} /* test_open_cover_failure_on_a_create_installs_state_without_delegation */

/* The upgrade of an existing open widens the share claim by the access it
 * adds, on a backend with a token, and does not when the OPEN did not wait. */
static void
test_open_upgrade_widens_the_share_claim_only_with_a_token(void)
{
    struct env             env;
    struct open_rig        rig;
    struct nfs_request    *req;
    struct nfs_open_owner *oo;
    struct nfs_open_state *st;
    bool                   created;
    const uint32_t         R  = OPEN4_SHARE_ACCESS_READ;
    const uint32_t         RW = OPEN4_SHARE_ACCESS_BOTH;

    fprintf(stderr, "\ntest_open_upgrade_widens_the_share_claim_only_with_a_token\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    rig_open(&rig, &env, false);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    /* With a token: the first OPEN waits for read, the upgrade for both. */
    req = rig_request(&rig, "o", R, open_ref(&env));
    arb_defer_token_next();
    chimera_nfs4_open_cover_start(req, open_ref(&env), NULL, false);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    arb_complete_deferred();
    WAIT_FOR(env.evpl, rig_replied(&rig), "the first OPEN to answer");
    CHECK(rig_res(&rig)->status == NFS4_OK, "the first OPEN is OK");

    oo = nfs_open_owner_find_or_create(rig.client, "o", 1, &created);
    st = nfs_open_owner_find_state(oo, env.fh, (uint16_t) env.fh_len);
    CHECK(st != NULL && st->share_claim_held, "the first OPEN holds a share claim");
    CHECK(claim_token_extra(&env, &st->share_claim) == 0, "nothing is widened yet");

    req = rig_request(&rig, "o", RW, open_ref(&env));
    chimera_nfs4_open_cover_start(req, open_ref(&env), NULL, false);
    WAIT_FOR(env.evpl, rig_replied(&rig), "the upgrade to answer");
    CHECK(rig_res(&rig)->status == NFS4_OK, "the upgrade is OK");
    CHECK(claim_token_extra(&env, &st->share_claim) == CHIMERA_CLAIM_W,
          "the share claim was widened by the write the upgrade adds");
    nfs_state_table_release(&test_shared.nfs4_state_table, st, NFS4_SLOT_TYPE_OPEN, env.thread);
    nfs_open_owner_put(oo);

    /* Without the wait the same upgrade leaves the claim alone. */
    req                    = rig_request(&rig, "q", R, open_ref(&env));
    req->open_cover_handle = open_ref(&env);
    chimera_nfs4_open_install_and_finish(req);
    CHECK(rig_replied(&rig) && rig_res(&rig)->status == NFS4_OK, "the OPEN without a wait is OK");

    oo = nfs_open_owner_find_or_create(rig.client, "q", 1, &created);
    st = nfs_open_owner_find_state(oo, env.fh, (uint16_t) env.fh_len);
    CHECK(st != NULL && st->share_claim_held, "it holds a share claim");
    req                    = rig_request(&rig, "q", RW, open_ref(&env));
    req->open_cover_handle = open_ref(&env);
    chimera_nfs4_open_install_and_finish(req);
    CHECK(rig_replied(&rig) && rig_res(&rig)->status == NFS4_OK, "the upgrade without a wait is OK");
    CHECK(claim_token_extra(&env, &st->share_claim) == 0, "the claim is not widened");
    nfs_state_table_release(&test_shared.nfs4_state_table, st, NFS4_SLOT_TYPE_OPEN, env.thread);
    nfs_open_owner_put(oo);

    rig_close(&rig);
    env_close(&env);
} /* test_open_upgrade_widens_the_share_claim_only_with_a_token */

/* A write OPEN of UNCHECKED4 size=0 on an existing file grants itself a write
 * delegation and then truncates through chimera_nfs4_open_complete's deferred
 * fsetattr -- the real production chain.  The truncate must carry the
 * opener's own client as the claim actor, so the size-change recall it
 * triggers leaves the delegation this very OPEN just handed itself alone.
 * Without that, the recall targets the OPEN's own fresh delegation and the
 * OPEN -- parked on the truncate it is waiting to answer -- cannot satisfy
 * its own recall, so it stalls until the recall deadline gives up on it. */
static void
test_truncating_open_does_not_recall_its_own_delegation(void)
{
    struct env          env;
    struct open_rig     rig;
    struct nfs_request *req;
    uint64_t            t0, t1;

    fprintf(stderr, "\ntest_truncating_open_does_not_recall_its_own_delegation\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    rig_open(&rig, &env, true);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    atomic_store(&rig.client->cb_path.cb_state, NFS4_CB_UP);

    req                     = rig_request(&rig, "o", OPEN4_SHARE_ACCESS_WRITE, open_ref(&env));
    req->open_cover_handle  = open_ref(&env);
    req->open_cover_created = false;
    req->open_trunc_pending = true;  /* the UNCHECKED4 size=0 case */
    req->reply_room         = -1;    /* unbounded: a grant is never declined for room */
    /* grant_delegation hashes req->fh to find the file state the delegation
     * attaches to: it must be the file's, the same the truncate below targets,
     * as chimera_nfs4_open_at_complete sets it before granting for real. */
    req->fhlen = env.fh_len;
    memcpy(req->fh, env.fh, env.fh_len);

    t0 = mono_ms();
    chimera_nfs4_open_install_and_finish(req);
    WAIT_FOR(env.evpl, rig_replied(&rig), "the truncating OPEN to answer");
    t1 = mono_ms();

    CHECK(rig_res(&rig)->status == NFS4_OK, "the OPEN succeeds");
    CHECK(rig_res(&rig)->resok4.delegation.delegation_type == OPEN_DELEGATE_WRITE,
          "the write delegation it just granted itself survives its own truncate");
    CHECK(t1 - t0 < 2000,
          "the truncate did not wait out a recall of its own delegation");

    rig_close(&rig);
    env_close(&env);
} /* test_truncating_open_does_not_recall_its_own_delegation */

/* After a reclaim's record comes back uncovered, chimera_nfs4_deleg_
 * reclaim_covered releases it, arms a fresh recall, and hands the OPEN back
 * with the recall flag -- whose comment reads "Never a delay here".
 * chimera_nfs4_open_reclaim_proceed then reopens the file by filehandle and
 * waits again for the token through chimera_nfs4_open_cover_start.  That
 * second wait must not answer NFS4ERR_DELAY on the ordinary 1-second OPEN
 * bound: the client is already inside a reclaim the server itself asked
 * for, and answering DELAY there is exactly the case the first comment
 * promises never happens. */
static void
test_reclaim_open_cover_does_not_delay_within_the_bound(void)
{
    struct env                      env;
    struct open_rig                 rig;
    struct nfs_request             *req;
    struct chimera_vfs_open_handle *h_open, *h_parent;

    fprintf(stderr, "\ntest_reclaim_open_cover_does_not_delay_within_the_bound\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    rig_open(&rig, &env, true);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    h_open                               = open_ref(&env);
    h_parent                             = open_ref(&env);

    req               = rig_request(&rig, "o", OPEN4_SHARE_ACCESS_READ, h_parent);
    req->open_reclaim = true;

    arb_defer_token_next();
    chimera_nfs4_open_cover_start(req, h_open, NULL, false);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    CHECK(!rig_replied(&rig), "the OPEN is parked");

    backdate_parked_covers(&env, CHIMERA_VFS_COVER_BOUND_MS + 100);
    {
        uint64_t t0 = mono_ms();

        /* Pump for as long as the buggy path takes to answer DELAY on the
         * ordinary bound (test_open_cover_retry_answers_delay_and_leaves_
         * nothing sees that happen well within this budget after the same
         * backdate) so this is a fair race, not just "nothing happened yet". */
        while (mono_ms() - t0 < 1500 && !rig_replied(&rig)) {
            evpl_continue(env.evpl);
        }
    }
    CHECK(!rig_replied(&rig),
          "a reclaim's cover wait outlives the ordinary OPEN bound");

    arb_complete_deferred();
    WAIT_FOR(env.evpl, rig_replied(&rig), "the OPEN to answer once the token grants");
    CHECK(rig_res(&rig)->status == NFS4_OK, "and it answers NFS4_OK, not DELAY");

    rig_close(&rig);
    env_close(&env);
} /* test_reclaim_open_cover_does_not_delay_within_the_bound */

/* Reclaiming a delegation sets the client's callback path up.  A 4.0 client has
 * no channel after a restart until an OPEN asks for a delegation, and a recall
 * that finds no channel revokes the delegation instead of asking for it.  The
 * address here is the one a client without a callback service gives, so the
 * path ends DOWN: what matters is that it was looked at. */
static void
test_reclaiming_a_delegation_sets_up_the_callback_path(void)
{
    struct env          env;
    struct open_rig     rig;
    struct nfs_request *req;

    fprintf(stderr, "\ntest_reclaiming_a_delegation_sets_up_the_callback_path\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    rig_open(&rig, &env, true);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    rig.client->cb_path.cb_program       = 0x40000000;
    rig.client->cb_path.cb_minorversion  = 0;
    strcpy(rig.client->cb_path.cb_addr, "0.0.0.0.0.0");
    CHECK(atomic_load(&rig.client->cb_path.cb_state) == NFS4_CB_UNINIT,
          "the path has not been set up");

    req        = rig_request(&rig, "o", OPEN4_SHARE_ACCESS_BOTH, open_ref(&env));
    req->fhlen = env.fh_len;
    memcpy(req->fh, env.fh, env.fh_len);
    rig.argop.opopen.claim.claim         = CLAIM_PREVIOUS;
    rig.argop.opopen.claim.delegate_type = OPEN_DELEGATE_WRITE;

    CHECK(chimera_nfs4_open_reclaim_begin(req, 0), "the reclaim starts");
    CHECK(atomic_load(&rig.client->cb_path.cb_state) == NFS4_CB_DOWN,
          "and the callback path was tried");
    WAIT_FOR(env.evpl, rig_replied(&rig), "the reclaiming OPEN to answer");
    CHECK(rig_res(&rig)->status == NFS4_OK, "a path that is down does not fail the reclaim");
    CHECK(rig_res(&rig)->resok4.delegation.delegation_type == OPEN_DELEGATE_WRITE,
          "the client has its delegation back");

    rig_close(&rig);
    env_close(&env);
} /* test_reclaiming_a_delegation_sets_up_the_callback_path */

/* argv[1], when given, runs only the tests whose name contains it. */
static const char *run_filter;

#define RUN(t) \
        do { if (!run_filter || strstr(#t, run_filter)) { t(); } } while (0)

/* The GETATTR handler against a token backend.  The stub thread is "active",
 * so a completed compound shows as thread.again. */
struct getattr_drive {
    struct chimera_server_nfs_thread thread;
    struct nfs_request              *req;
    struct COMPOUND4args             args_compound;
    struct nfs_argop4                argop;
    uint32_t                         attrs[1];
};

static void
getattr_drive_start(
    struct env           *env,
    struct getattr_drive *d,
    const uint8_t        *fh,
    int                   fh_len)
{
    memset(d, 0, sizeof(*d));
    d->thread.vfs_thread = env->thread;
    d->thread.vfs        = env->vfs;
    d->thread.evpl       = env->evpl;
    d->thread.active     = 1;

    d->req = calloc(1, sizeof(*d->req));
    CHECK(d->req != NULL, "request allocated");
    d->args_compound.num_argarray     = 1;
    d->args_compound.argarray         = &d->argop;
    d->req->res_compound.resarray     = calloc(1, sizeof(struct nfs_resop4));
    d->req->res_compound.num_resarray = 1;
    CHECK(d->req->res_compound.resarray != NULL, "result array allocated");

    d->req->thread        = &d->thread;
    d->req->args_compound = &d->args_compound;
    d->req->minorversion  = 1;
    d->req->index         = 0;
    d->req->fhlen         = fh_len;
    memcpy(d->req->fh, fh, fh_len);

    d->attrs[0]                         = 1U << FATTR4_TYPE;
    d->argop.argop                      = OP_GETATTR;
    d->argop.opgetattr.num_attr_request = 1;
    d->argop.opgetattr.attr_request     = d->attrs;

    chimera_nfs4_getattr(&d->thread, d->req, &d->argop, &d->req->res_compound.resarray[0]);
} /* getattr_drive_start */

static void
getattr_drive_free(
    struct env           *env,
    struct getattr_drive *d)
{
    /* The compound's own cleanup drops the request's handle; the stub has none. */
    if (d->req->handle) {
        chimera_vfs_release(env->thread, d->req->handle);
        d->req->handle = NULL;
        quiesce(env);
    }
    free(d->req->res_compound.resarray);
    free(d->req);
} /* getattr_drive_free */

static void
test_getattr_answers_access_when_the_backend_refuses_read_cover(void)
{
    struct env           env;
    struct getattr_drive d;

    fprintf(stderr, "\ntest_getattr_answers_access_when_the_backend_refuses_read_cover\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    getattr_drive_start(&env, &d, env.fh, env.fh_len);
    WAIT_FOR(env.evpl, d.thread.again != 0, "the attribute read to be answered");
    CHECK(d.thread.again == 1, "the compound completed exactly once");
    CHECK(d.req->res_compound.resarray[0].opgetattr.status == chimera_nfs4_cover_status(CHIMERA_VFS_EACCES),
          "the attribute read answers the cover status for a refusal");
    CHECK(d.req->res_compound.status == chimera_nfs4_cover_status(CHIMERA_VFS_EACCES),
          "and so does the compound");
    getattr_drive_free(&env, &d);
    env_close(&env);
} /* test_getattr_answers_access_when_the_backend_refuses_read_cover */

static void
test_getattr_answers_delay_when_the_cover_wait_runs_out(void)
{
    struct env           env;
    struct getattr_drive d;

    fprintf(stderr, "\ntest_getattr_answers_delay_when_the_cover_wait_runs_out\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    getattr_drive_start(&env, &d, env.fh, env.fh_len);
    WAIT_FOR(env.evpl, cover_parked(&env), "the attribute read to park");
    CHECK(d.thread.again == 0, "nothing is answered while it waits");
    backdate_parked_covers(&env, CHIMERA_VFS_COVER_BOUND_MS + 100);
    WAIT_FOR(env.evpl, d.thread.again != 0, "the bound to end the wait");
    CHECK(d.thread.again == 1, "the compound completed exactly once");
    CHECK(d.req->res_compound.resarray[0].opgetattr.status == chimera_nfs4_cover_status(CHIMERA_VFS_ERETRY),
          "the attribute read answers the cover status for a retry");
    CHECK(d.req->res_compound.status == chimera_nfs4_cover_status(CHIMERA_VFS_ERETRY),
          "and so does the compound");
    getattr_drive_free(&env, &d);
    env_close(&env);
} /* test_getattr_answers_delay_when_the_cover_wait_runs_out */

/* A granted cover is not an answer: the handler goes on to open the handle.
 * The handle names no file, so the open fails and that failure, not the cover,
 * answers the request. */
static void
test_getattr_goes_on_to_the_open_when_the_cover_is_granted(void)
{
    struct env           env;
    struct getattr_drive d;
    uint8_t              fh[CHIMERA_VFS_FH_SIZE];

    fprintf(stderr, "\ntest_getattr_goes_on_to_the_open_when_the_cover_is_granted\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    memcpy(fh, env.fh, env.fh_len);
    fh[env.fh_len - 1] ^= 0x5a;

    getattr_drive_start(&env, &d, fh, env.fh_len);
    WAIT_FOR(env.evpl, d.thread.again != 0, "the attribute read to be answered");
    CHECK(d.thread.again == 1, "the compound completed exactly once");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "the read cover was asked for");
    CHECK(d.req->res_compound.status != chimera_nfs4_cover_status(CHIMERA_VFS_EACCES) &&
          d.req->res_compound.status != chimera_nfs4_cover_status(CHIMERA_VFS_ERETRY),
          "the answer is not a cover status");
    fprintf(stderr, "  open status %d\n", (int) d.req->res_compound.status);
    getattr_drive_free(&env, &d);
    env_close(&env);
} /* test_getattr_goes_on_to_the_open_when_the_cover_is_granted */

/* The LOCKT handler against a token backend, on the open rig. */
struct lockt_drive {
    struct open_rig rig;
};

static void
lockt_drive_start(
    struct env         *env,
    struct lockt_drive *d,
    uint32_t            locktype)
{
    struct open_rig   *rig = &d->rig;
    struct LOCKT4args *a;

    rig_open(rig, env, false);
    /* No recovery records to load, so no grace window gates the probe. */
    test_shared.nfs4_recovery.persistence_disabled = true;
    memset(&rig->argop, 0, sizeof(rig->argop));
    memset(&rig->resop, 0, sizeof(rig->resop));
    memset(&rig->req, 0, sizeof(rig->req));
    memcpy(rig->owner, "lockt-o", 8);
    a                                  = &rig->argop.oplockt;
    rig->argop.argop                   = OP_LOCKT;
    a->locktype                        = locktype;
    a->offset                          = 0;
    a->length                          = 100;
    a->owner.owner.data                = rig->owner;
    a->owner.owner.len                 = 7;
    rig->args.argarray                 = &rig->argop;
    rig->args.num_argarray             = 1;
    rig->req.res_compound.resarray     = &rig->resop;
    rig->req.res_compound.num_resarray = 1;
    rig->req.thread                    = &rig->thread;
    rig->req.session                   = &rig->session;
    rig->req.args_compound             = &rig->args;
    rig->req.minorversion              = 1;
    rig->req.cred                      = env->cred;
    rig->req.fhlen                     = env->fh_len;
    memcpy(rig->req.fh, env->fh, env->fh_len);
    rig->thread.again = 0;

    chimera_nfs4_lockt(&rig->thread, &rig->req, &rig->argop, &rig->resop);
} /* lockt_drive_start */

static void
test_lockt_answers_access_when_the_backend_refuses_the_cover(void)
{
    struct env         env;
    struct lockt_drive d;

    fprintf(stderr, "\ntest_lockt_answers_access_when_the_backend_refuses_the_cover\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    lockt_drive_start(&env, &d, READ_LT);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the probe to be answered");
    CHECK(d.rig.thread.again == 1, "the compound completed exactly once");
    CHECK(d.rig.resop.oplockt.status == NFS4ERR_ACCESS, "the probe answers access");
    CHECK(d.rig.req.res_compound.status == NFS4ERR_ACCESS, "and so does the compound");
    rig_close(&d.rig);
    env_close(&env);
} /* test_lockt_answers_access_when_the_backend_refuses_the_cover */

static void
test_lockt_answers_delay_when_the_cover_wait_runs_out(void)
{
    struct env         env;
    struct lockt_drive d;

    fprintf(stderr, "\ntest_lockt_answers_delay_when_the_cover_wait_runs_out\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    lockt_drive_start(&env, &d, WRITE_LT);
    WAIT_FOR(env.evpl, cover_parked(&env), "the probe to park");
    CHECK(d.rig.thread.again == 0, "nothing is answered while it waits");
    backdate_parked_covers(&env, CHIMERA_VFS_COVER_BOUND_MS + 100);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the bound to end the wait");
    CHECK(d.rig.thread.again == 1, "the compound completed exactly once");
    CHECK(d.rig.resop.oplockt.status == NFS4ERR_DELAY, "the probe answers delay");
    CHECK(d.rig.req.res_compound.status == NFS4ERR_DELAY, "and so does the compound");
    rig_close(&d.rig);
    env_close(&env);
} /* test_lockt_answers_delay_when_the_cover_wait_runs_out */

static void
test_lockt_with_a_stale_cover_answers_the_mapped_error(void)
{
    struct env         env;
    struct lockt_drive d;

    fprintf(stderr, "\ntest_lockt_with_a_stale_cover_answers_the_mapped_error\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.fail        = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    arb.fail_status = CHIMERA_VFS_ESTALE;

    lockt_drive_start(&env, &d, READ_LT);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the probe to be answered");
    CHECK(d.rig.thread.again == 1, "the compound completed exactly once");
    CHECK(d.rig.resop.oplockt.status == chimera_nfs4_cover_status(CHIMERA_VFS_ESTALE),
          "the probe answers the mapped status");
    CHECK(d.rig.resop.oplockt.status != NFS4_OK, "and it is an error");
    rig_close(&d.rig);
    env_close(&env);
} /* test_lockt_with_a_stale_cover_answers_the_mapped_error */

/* A granted cover goes on to the probe: a free range answers OK.  The probe
 * keeps no claim; the token holds the bits it asked for. */
static void
test_lockt_takes_cover_and_runs_the_probe_and_leaves_no_claim(void)
{
    struct env         env;
    struct lockt_drive d;

    fprintf(stderr, "\ntest_lockt_takes_cover_and_runs_the_probe_and_leaves_no_claim\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    lockt_drive_start(&env, &d, READ_LT);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the shared probe to be answered");
    CHECK(d.rig.resop.oplockt.status == NFS4_OK, "a free range answers OK");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "the read cover was asked for");
    CHECK(claims_held_on(&env) == 0, "no claim is left");
    CHECK(arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == CHIMERA_CLAIM_R, "the token holds the read bit");
    rig_close(&d.rig);

    lockt_drive_start(&env, &d, WRITE_LT);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the exclusive probe to be answered");
    CHECK(d.rig.resop.oplockt.status == NFS4_OK, "a free range answers OK for a write probe");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 2, "the write cover was asked for");
    CHECK(claims_held_on(&env) == 0, "no claim is left");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0, "the token holds the write bit")
    ;

    rig_close(&d.rig);
    env_close(&env);
} /* test_lockt_takes_cover_and_runs_the_probe_and_leaves_no_claim */

/* The LOCK reply hops back to the request's thread through its callback
 * doorbell; the stub thread gets one that runs the drain. */
static void
lock_drive_doorbell(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
    (void) evpl;
    nfs4_cb_drain_resume_queue(
        (struct chimera_server_nfs_thread *) ((char *) doorbell -
                                              offsetof(struct chimera_server_nfs_thread, cb_doorbell)));
} /* lock_drive_doorbell */

/* The LOCK handler under an existing lock stateid on the same rig: the lock
 * state holds a handle on the test file, so the handler reaches the claim
 * acquire and its cover wait. */
static void
lock_drive_start(
    struct env         *env,
    struct lockt_drive *d)
{
    struct open_rig       *rig = &d->rig;
    struct LOCK4args      *a;
    struct nfs_open_owner *oo;
    struct nfs_open_state *os;
    struct nfs_lock_owner *lo;
    struct nfs_lock_state *ls;
    struct stateid4        osid, lsid;
    bool                   created;

    rig_open(rig, env, false);
    test_shared.nfs4_recovery.persistence_disabled = true;
    evpl_mutex_init(&rig->thread.cb_recall_lock, NULL);
    evpl_add_doorbell(env->evpl, &rig->thread.cb_doorbell, lock_drive_doorbell);

    oo = nfs_open_owner_find_or_create(rig->client, "lock-oo", 7, &created);
    os = nfs_open_state_create(oo, 0, NULL, 0, NULL, env->fh, (uint16_t) env->fh_len,
                               OPEN4_SHARE_ACCESS_BOTH, OPEN4_SHARE_DENY_NONE,
                               NULL, &test_shared.nfs4_state_table, &osid);
    CHECK(os != NULL, "open state created");
    lo = nfs_lock_owner_find_or_create(rig->client, "lock-lo", 7, &created);
    ls = nfs_lock_state_create(lo, os, open_ref(env), &test_shared.nfs4_state_table, &lsid);
    CHECK(ls != NULL, "lock state created");
    nfs_lock_owner_put(lo);
    nfs_open_owner_put(oo);

    memset(&rig->argop, 0, sizeof(rig->argop));
    memset(&rig->resop, 0, sizeof(rig->resop));
    memset(&rig->req, 0, sizeof(rig->req));
    a                                  = &rig->argop.oplock;
    rig->argop.argop                   = OP_LOCK;
    a->locktype                        = WRITE_LT;
    a->offset                          = 0;
    a->length                          = 100;
    a->locker.new_lock_owner           = 0;
    a->locker.lock_owner.lock_stateid  = lsid;
    rig->args.argarray                 = &rig->argop;
    rig->args.num_argarray             = 1;
    rig->req.res_compound.resarray     = &rig->resop;
    rig->req.res_compound.num_resarray = 1;
    rig->req.thread                    = &rig->thread;
    rig->req.session                   = &rig->session;
    rig->req.args_compound             = &rig->args;
    rig->req.minorversion              = 1;
    rig->req.cred                      = env->cred;
    rig->req.fhlen                     = env->fh_len;
    memcpy(rig->req.fh, env->fh, env->fh_len);
    rig->thread.again = 0;

    chimera_nfs4_lock(&rig->thread, &rig->req, &rig->argop, &rig->resop);
} /* lock_drive_start */

static void
test_lock_answers_access_when_the_backend_refuses_the_cover(void)
{
    struct env         env;
    struct lockt_drive d;

    fprintf(stderr, "\ntest_lock_answers_access_when_the_backend_refuses_the_cover\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    lock_drive_start(&env, &d);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the lock to be answered");
    CHECK(d.rig.thread.again == 1, "the compound completed exactly once");
    CHECK(d.rig.resop.oplock.status == NFS4ERR_ACCESS, "the lock answers access");
    CHECK(d.rig.req.res_compound.status == NFS4ERR_ACCESS, "and so does the compound");
    evpl_remove_doorbell(env.evpl, &d.rig.thread.cb_doorbell);
    rig_close(&d.rig);
    env_close(&env);
} /* test_lock_answers_access_when_the_backend_refuses_the_cover */

static void
test_lock_answers_delay_when_the_cover_wait_runs_out(void)
{
    struct env         env;
    struct lockt_drive d;

    fprintf(stderr, "\ntest_lock_answers_delay_when_the_cover_wait_runs_out\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    lock_drive_start(&env, &d);
    WAIT_FOR(env.evpl, cover_parked(&env), "the lock to park");
    CHECK(d.rig.thread.again == 0, "nothing is answered while it waits");
    backdate_parked_covers(&env, CHIMERA_VFS_COVER_BOUND_MS + 100);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the bound to end the wait");
    CHECK(d.rig.thread.again == 1, "the compound completed exactly once");
    CHECK(d.rig.resop.oplock.status == NFS4ERR_DELAY, "the lock answers delay");
    CHECK(d.rig.req.res_compound.status == NFS4ERR_DELAY, "and so does the compound");
    evpl_remove_doorbell(env.evpl, &d.rig.thread.cb_doorbell);
    rig_close(&d.rig);
    env_close(&env);
} /* test_lock_answers_delay_when_the_cover_wait_runs_out */

/* A granted LOCK is released by LOCKU without any token request: the release
 * takes no cover wait.  Driven on the rig, the same lock state serves both. */
static void
test_locku_after_a_granted_lock_asks_the_backend_for_no_token(void)
{
    struct env         env;
    struct lockt_drive d;
    struct nfs_argop4 *argop;
    struct LOCKU4args *u;
    struct stateid4    sid;
    uint64_t           before;

    fprintf(stderr, "\ntest_locku_after_a_granted_lock_asks_the_backend_for_no_token\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    lock_drive_start(&env, &d);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the lock to be answered");
    CHECK(d.rig.resop.oplock.status == NFS4_OK, "the lock is granted");
    sid    = d.rig.resop.oplock.resok4.lock_stateid;
    before = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);
    CHECK(before == 1, "the lock asked for the write cover once");

    argop = &d.rig.argop;
    memset(argop, 0, sizeof(*argop));
    memset(&d.rig.resop, 0, sizeof(d.rig.resop));
    memset(&d.rig.req, 0, sizeof(d.rig.req));
    u                                   = &argop->oplocku;
    argop->argop                        = OP_LOCKU;
    u->locktype                         = WRITE_LT;
    u->lock_stateid                     = sid;
    u->offset                           = 0;
    u->length                           = 100;
    d.rig.req.res_compound.resarray     = &d.rig.resop;
    d.rig.req.res_compound.num_resarray = 1;
    d.rig.req.thread                    = &d.rig.thread;
    d.rig.req.session                   = &d.rig.session;
    d.rig.req.args_compound             = &d.rig.args;
    d.rig.req.minorversion              = 1;
    d.rig.req.cred                      = env.cred;
    d.rig.req.fhlen                     = env.fh_len;
    memcpy(d.rig.req.fh, env.fh, env.fh_len);
    d.rig.thread.again = 0;

    chimera_nfs4_locku(&d.rig.thread, &d.rig.req, argop, &d.rig.resop);
    WAIT_FOR(env.evpl, d.rig.thread.again != 0, "the unlock to be answered");
    CHECK(d.rig.thread.again == 1, "the compound completed exactly once");
    CHECK(d.rig.resop.oplocku.status == NFS4_OK, "the unlock answers OK");
    /* Give any request the unlock sent to the backend time to show up. */
    for (int i = 0; i < 50; i++) {
        evpl_continue(env.evpl);
        chimera_thread_sleep_us(1000);
    }
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == before,
          "the unlock asked the backend for no token");
    CHECK(claims_held_on(&env) == 0, "no claim is left");
    evpl_remove_doorbell(env.evpl, &d.rig.thread.cb_doorbell);
    rig_close(&d.rig);
    env_close(&env);
} /* test_locku_after_a_granted_lock_asks_the_backend_for_no_token */

static void
test_claim_denied_status_maps_retry_refused_and_plain(void)
{
    struct chimera_vfs_claim_conflict c;

    fprintf(stderr, "\ntest_claim_denied_status_maps_retry_refused_and_plain\n");
    memset(&c, 0, sizeof(c));
    CHECK(chimera_nfs4_claim_denied_status(&c) == NFS4ERR_DENIED, "neither gives denied");
    c.retry = 1;
    CHECK(chimera_nfs4_claim_denied_status(&c) == NFS4ERR_DELAY, "retry gives delay");
    c.retry   = 0;
    c.refused = 1;
    CHECK(chimera_nfs4_claim_denied_status(&c) == NFS4ERR_ACCESS, "refused gives access");
    CHECK(chimera_nfs4_claim_denied_status(NULL) == NFS4ERR_DENIED, "no conflict gives denied");
} /* test_claim_denied_status_maps_retry_refused_and_plain */

int
main(
    int    argc,
    char **argv)
{
    chimera_log_init();
    run_filter                   = argc > 1 ? argv[1] : NULL;
    test_shared.nfs_lease_time_s = 90;
    /* No recovery records to load, so no grace window withholds delegations. */
    test_shared.nfs4_recovery.persistence_disabled = true;

    RUN(test_confirm_by_cache_mode);
    RUN(test_second_node_is_told_to_wait);
    RUN(test_break_while_the_record_is_pending);
    RUN(test_break_after_the_grant_before_the_reply);
    RUN(test_break_between_settle_and_the_reply);
    RUN(test_an_unsent_delegation_is_not_recalled);
    RUN(test_a_backend_recall_before_the_reply_sends_no_recall);
    RUN(test_the_grant_wires_every_claim_field);
    RUN(test_the_recall_holds_the_delegation_across_the_unlocked_break);
    RUN(test_a_delegation_with_no_references_is_not_pinned);
    RUN(test_hold_is_a_try_get);
    RUN(test_delegreturn_marks_returned_before_it_releases_the_claim);
    RUN(test_the_sweep_revokes_a_recall_left_past_its_deadline);
    RUN(test_the_sweep_leaves_a_break_the_backend_did_not_start);
    RUN(test_a_delegation_returned_between_the_collect_and_the_revoke);
    RUN(test_sweep_holds_while_grace_is_open);
    RUN(test_sweep_revokes_after_the_window_closed);
    RUN(test_sweep_does_not_revoke_just_after_a_close_in_grace);
    RUN(test_a_recall_that_begins_in_grace_counts_from_the_close);
    RUN(test_a_recall_flag_delegation_is_returned_like_any_other);
    RUN(test_write_open_recalls_a_foreign_read_delegation);
    RUN(test_write_open_recalls_the_openers_own_read_delegation);
    RUN(test_write_open_leaves_the_openers_own_read_delegation_without_records);
    RUN(test_read_open_does_not_fire);
    RUN(test_write_open_leaves_a_write_delegation_of_the_same_client);
    RUN(test_record_acquire_carries_the_clients_session);
    RUN(test_shutdown_destroy_keeps_the_record);
    RUN(test_reclaim_granted_is_live_once_the_token_covers);
    RUN(test_reclaim_refused_hands_back_a_recall);
    RUN(test_reclaim_waiting_answers_delay);
    RUN(test_reclaim_uncovered_releases_the_record_and_recalls);
    RUN(test_reclaim_failed_open_releases_the_record_once);
    RUN(test_reclaim_granted_then_broken_before_the_answer_is_read_is_a_recall);
    RUN(test_reclaim_granted_for_a_destroyed_delegation_answers_delay);
    RUN(test_reclaim_broken_while_pending_is_handed_back_with_the_recall_flag);
    RUN(test_a_coalesced_open_fires_only_when_it_adds_write);
    RUN(test_the_recall_deadline_is_one_lease_period);
    RUN(test_a_delegation_keeps_its_client_alive);
    RUN(test_the_recall_retry_leaves_a_returned_or_revoked_delegation_alone);

    RUN(test_open_cover_need_maps_share_access);
    RUN(test_open_cover_bound_is_unbounded_only_for_a_created_file);
    RUN(test_cover_status_maps_ok_eretry_eaccess);
    RUN(test_open_cover_outcome_table);
    RUN(test_open_cover_runs_before_the_record_request);
    RUN(test_open_cover_late_then_retry_finds_it);
    RUN(test_open_on_a_backend_without_a_token_is_unchanged);
    RUN(test_open_cover_retry_answers_delay_and_leaves_nothing);
    RUN(test_open_cover_failure_on_a_create_installs_state_without_delegation);
    RUN(test_open_upgrade_widens_the_share_claim_only_with_a_token);
    RUN(test_truncating_open_does_not_recall_its_own_delegation);
    RUN(test_reclaim_open_cover_does_not_delay_within_the_bound);
    RUN(test_reclaiming_a_delegation_sets_up_the_callback_path);
    RUN(test_getattr_answers_access_when_the_backend_refuses_read_cover);
    RUN(test_getattr_answers_delay_when_the_cover_wait_runs_out);
    RUN(test_getattr_goes_on_to_the_open_when_the_cover_is_granted);
    RUN(test_claim_denied_status_maps_retry_refused_and_plain);
    RUN(test_lockt_answers_access_when_the_backend_refuses_the_cover);
    RUN(test_lockt_answers_delay_when_the_cover_wait_runs_out);
    RUN(test_lockt_with_a_stale_cover_answers_the_mapped_error);
    RUN(test_lockt_takes_cover_and_runs_the_probe_and_leaves_no_claim);
    RUN(test_lock_answers_access_when_the_backend_refuses_the_cover);
    RUN(test_lock_answers_delay_when_the_cover_wait_runs_out);
    RUN(test_locku_after_a_granted_lock_asks_the_backend_for_no_token);

    fprintf(stderr, "All delegation confirmation tests passed!\n");
    return 0;
} /* main */
