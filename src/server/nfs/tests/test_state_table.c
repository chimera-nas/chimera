// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Unit test for the unified NFSv4 state model:
 *   - slot allocate / install / lookup / free
 *   - stateid encode/decode roundtrip
 *   - generation advance invalidates stale stateids
 *   - client / open_owner / open_state lifecycle
 *
 * Exercises the public API in nfs4_state.h without any VFS, RPC, or
 * compound dispatch in the picture.  Handles are passed as NULL since
 * destroy skips release when both handle and vfs_thread are NULL.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "nfs4_state.h"
#include "nfs4_stateid.h"
#include "nfs4_layout_table.h"
#include "nfs4_status.h"

/* assert(3) compiles to a no-op under NDEBUG (Release builds), which
 * triggers -Werror=unused-but-set-variable for inputs only consumed by
 * asserts.  CHECK() always evaluates and dies on failure. */
#define CHECK(cond)                                                    \
        do {                                                               \
            if (!(cond)) {                                                 \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n",               \
                        __FILE__, __LINE__, #cond);                        \
                abort();                                                   \
            }                                                              \
        } while (0)

static void
test_stateid_codec(void)
{
    struct stateid4          sid;
    struct nfs4_stateid_view view;

    nfs4_stateid_encode(&sid,
                        /*seqid*/ 1,
                        /*type*/ NFS4_STATEID_TYPE_OPEN,
                        /*shard*/ 7,
                        /*slot_idx*/ 0xABCDEF,
                        /*generation*/ 0x123456,
                        /*epoch*/ 0xDEADBEEF);

    nfs4_stateid_decode(&view, &sid);

    CHECK(sid.seqid == 1);
    CHECK(view.epoch == 0xDEADBEEF);
    CHECK(view.version == NFS4_STATEID_VERSION);
    CHECK(view.type == NFS4_STATEID_TYPE_OPEN);
    CHECK(view.shard == 7);
    CHECK(view.slot_idx == 0xABCDEF);
    CHECK(view.generation == 0x123456);

    /* Special-stateid detection */
    struct stateid4 zero = { 0 };
    CHECK(nfs4_stateid_is_special(&zero));

    struct stateid4 ones;
    ones.seqid = 0xffffffff;
    memset(ones.other, 0xff, sizeof(ones.other));
    CHECK(nfs4_stateid_is_special(&ones));

    CHECK(!nfs4_stateid_is_special(&sid));
    printf("ok: stateid_codec\n");
} /* test_stateid_codec */

static void
test_slot_lifecycle(void)
{
    struct nfs_state_table table;
    uint8_t                first_shard;
    uint32_t               first_slot, first_gen;
    int                    rc;

    nfs_state_table_init(&table, 1);

    /* Allocate a slot.  Generation must start at 1 (every (re)use bumps). */
    rc = nfs_state_table_alloc(&table, NFS4_SLOT_TYPE_OPEN, 0,
                               &first_shard, &first_slot, &first_gen);
    CHECK(rc == 0);
    CHECK(first_gen == 1);

    /* Validate an encoded stateid resolves: build one and confirm
     * nfs_state_table_validate accepts it (we haven't installed a state
     * pointer yet, so acquire would fault; validate just checks the slot). */
    struct stateid4 sid;
    nfs4_stateid_encode(&sid, 1, NFS4_STATEID_TYPE_OPEN,
                        first_shard, first_slot, first_gen, table.epoch);
    nfsstat4        v = nfs_state_table_validate(&table, &sid);
    CHECK(v == NFS4_OK);

    /* Free the slot.  free advances the generation again so the prior
     * stateid is now stale. */
    nfs_state_table_free_slot(&table, first_shard, first_slot);

    /* The previously-encoded stateid now references a freed slot.  Validate
    * must reject -- either as BAD_STATEID (slot is TYPE_FREE) or
    * STALE_STATEID (generation advanced).  Either way it MUST NOT be OK. */
    v = nfs_state_table_validate(&table, &sid);
    CHECK(v != NFS4_OK);

    /* A stateid with a wrong generation also rejects as stale. */
    struct stateid4 stale;
    nfs4_stateid_encode(&stale, 1, NFS4_STATEID_TYPE_OPEN,
                        first_shard, first_slot, /*gen*/ 999, table.epoch);
    v = nfs_state_table_validate(&table, &stale);
    CHECK(v != NFS4_OK);

    /* A stateid carrying a different server-instance epoch (i.e. minted
     * before a reboot) must be reported as stale, not merely bad. */
    rc = nfs_state_table_alloc(&table, NFS4_SLOT_TYPE_OPEN, 0,
                               &first_shard, &first_slot, &first_gen);
    CHECK(rc == 0);
    struct stateid4 wrong_epoch;
    nfs4_stateid_encode(&wrong_epoch, 1, NFS4_STATEID_TYPE_OPEN,
                        first_shard, first_slot, first_gen, table.epoch ^ 0x1u);
    v = nfs_state_table_validate(&table, &wrong_epoch);
    CHECK(v == NFS4ERR_STALE_STATEID);

    nfs_state_table_free(&table, NULL);
    printf("ok: slot_lifecycle\n");
} /* test_slot_lifecycle */

static void
test_owner_state_lifecycle(void)
{
    struct nfs_state_table table;
    struct nfs_client     *client;
    struct nfs_open_owner *owner;
    struct nfs_open_state *state;
    struct stateid4        sid;
    nfsstat4               status;
    void                  *acquired;
    uint8_t                acquired_type;
    bool                   created;
    uint8_t                fh[4]          = { 0xCA, 0xFE, 0xBA, 0xBE };
    uint8_t                owner_bytes[8] = "owner-A";

    nfs_state_table_init(&table, 1);
    client = nfs_client_alloc(42, "client-A", 8, 0xABCD, /*minor*/ 0);

    owner = nfs_open_owner_find_or_create(client, owner_bytes,
                                          sizeof(owner_bytes), &created);
    CHECK(created);
    CHECK(!owner->confirmed);
    CHECK(owner->seqid == 0);

    /* find_or_create is idempotent. */
    bool                   created_again;
    struct nfs_open_owner *owner_again = nfs_open_owner_find_or_create(
        client, owner_bytes, sizeof(owner_bytes), &created_again);
    CHECK(!created_again);
    CHECK(owner_again == owner);

    /* Create an open_state with NULL handle (no VFS). */
    state = nfs_open_state_create(owner, 0, NULL, 0, NULL, fh, sizeof(fh),
                                  OPEN4_SHARE_ACCESS_READ,
                                  OPEN4_SHARE_DENY_NONE,
                                  /*handle_dup*/ NULL,
                                  &table,
                                  &sid);
    CHECK(state != NULL);
    CHECK(state->seqid == 1);
    CHECK(sid.seqid == 1);

    /* Lookup by stateid: should bump refcount and return the state. */
    status = nfs_state_table_acquire(&table, &sid, NFS4_SLOT_TYPE_OPEN,
                                     &acquired, &acquired_type);
    CHECK(status == NFS4_OK);
    CHECK(acquired == state);
    CHECK(acquired_type == NFS4_SLOT_TYPE_OPEN);

    nfs_state_table_release(&table, acquired, NFS4_SLOT_TYPE_OPEN, NULL);

    /* Coalesce: same owner + same fh; share bits widen, seqid bumps. */
    struct stateid4 sid2;
    nfs_open_state_coalesce(state,
                            OPEN4_SHARE_ACCESS_WRITE,
                            OPEN4_SHARE_DENY_NONE,
                            &table, &sid2);
    CHECK((state->share_access &
           (OPEN4_SHARE_ACCESS_READ | OPEN4_SHARE_ACCESS_WRITE)) ==
          (OPEN4_SHARE_ACCESS_READ | OPEN4_SHARE_ACCESS_WRITE));
    CHECK(state->seqid == 2);
    CHECK(sid2.seqid == 2);
    /* Stateid 'other' identifies the same slot; only seqid changes. */
    CHECK(memcmp(sid.other, sid2.other, sizeof(sid.other)) == 0);

    /* Destroy + re-acquire should fail. */
    nfs_open_state_destroy(state, &table, NULL);
    status = nfs_state_table_acquire(&table, &sid2, NFS4_SLOT_TYPE_OPEN,
                                     &acquired, &acquired_type);
    CHECK(status != NFS4_OK);

    /* find_or_create returns a caller ref; release both (owner_again is the
     * same object).  The hash-table slot ref keeps the owner alive until
     * nfs_client_destroy. */
    nfs_open_owner_put(owner_again);
    nfs_open_owner_put(owner);

    nfs_client_destroy(client, &table, NULL, true);
    nfs_state_table_free(&table, NULL);
    printf("ok: owner_state_lifecycle\n");
} /* test_owner_state_lifecycle */

static void
test_replay_helpers(void)
{
    struct nfs4_replay_cache replay = { 0 };
    int                      cls;
    uint32_t                 owner_seqid = 0;

    /* First op: incoming = owner_seqid + 1 = 1, treat as NEW. */
    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 1);
    CHECK(cls == NFS4_SEQID_NEW);

    /* RFC 7530 §9.1.7: the very first op against a fresh owner may carry
     * any seqid the client chose -- the Linux kernel client picks 0.
     * Replay cache is still empty here, so this must classify NEW. */
    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 0);
    CHECK(cls == NFS4_SEQID_NEW);
    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 0xDEADBEEF);
    CHECK(cls == NFS4_SEQID_NEW);

    /* RFC 7530 §9.1.7: NFS4ERR_DELAY is not in the no-advance list, so the
     * client advances to the next seqid after a DELAY reply. */
    CHECK(nfs4_seqid_should_advance(NFS4ERR_DELAY));
    CHECK(!nfs4_seqid_should_advance(NFS4ERR_BAD_SEQID));

    /* Pretend we executed and recorded the reply. */
    struct stateid4 sid;
    nfs4_stateid_encode(&sid, 1, NFS4_STATEID_TYPE_OPEN,
                        0, 0, 1, 0xDEADBEEF);
    nfs4_replay_record(&replay, 1, OP_OPEN, NFS4_OK, &sid);
    owner_seqid = 1;

    /* Retransmit of seqid=1 is REPLAY. */
    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 1);
    CHECK(cls == NFS4_SEQID_REPLAY);

    /* Next valid seqid is 2 (NEW). */
    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 2);
    CHECK(cls == NFS4_SEQID_NEW);

    /* Out-of-window seqids -> BAD. */
    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 5);
    CHECK(cls == NFS4_SEQID_BAD);

    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 0);
    CHECK(cls == NFS4_SEQID_BAD);

    /* A recorded DELAY does not consume the seqid: a repeat re-executes, and
     * the next seqid is still NEW. */
    nfs4_replay_record(&replay, 2, OP_OPEN, NFS4ERR_DELAY, NULL);
    owner_seqid = 2;
    cls         = nfs4_owner_seqid_classify(owner_seqid, &replay, 2);
    CHECK(cls == NFS4_SEQID_NEW);
    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 3);
    CHECK(cls == NFS4_SEQID_NEW);
    cls = nfs4_owner_seqid_classify(owner_seqid, &replay, 1);
    CHECK(cls == NFS4_SEQID_BAD);

    printf("ok: replay_helpers\n");
} /* test_replay_helpers */

/* RFC 7530 §9.10: cross-owner SHARE_DENY conflicts. */
static void
test_share_mode_conflict(void)
{
    struct nfs_state_table table;
    struct nfs_client     *client;
    struct nfs_open_owner *owner_a, *owner_b;
    struct nfs_open_state *state_a;
    struct stateid4        sid_a;
    bool                   created;
    uint8_t                fh[4] = { 0xDE, 0xAD, 0xBE, 0xEF };
    nfsstat4               status;

    nfs_state_table_init(&table, 1);
    client = nfs_client_alloc(99, "share-cli", 9, 0xFFFF, 1);

    owner_a = nfs_open_owner_find_or_create(client, "owner-A", 7, &created);
    owner_b = nfs_open_owner_find_or_create(client, "owner-B", 7, &created);
    CHECK(owner_a != owner_b);

    /* Owner A opens with SHARE_DENY_WRITE. */
    state_a = nfs_open_state_create(owner_a, 0, NULL, 0, NULL, fh, sizeof(fh),
                                    OPEN4_SHARE_ACCESS_READ,
                                    OPEN4_SHARE_DENY_WRITE,
                                    NULL, &table, &sid_a);
    CHECK(state_a != NULL);

    /* Owner B asking for WRITE should be denied. */
    status = nfs_client_check_share_conflict(client, owner_b,
                                             fh, sizeof(fh),
                                             OPEN4_SHARE_ACCESS_WRITE,
                                             OPEN4_SHARE_DENY_NONE);
    CHECK(status == NFS4ERR_SHARE_DENIED);

    /* Owner B asking only for READ should be fine (no access overlap with
     * owner A's deny-write). */
    status = nfs_client_check_share_conflict(client, owner_b,
                                             fh, sizeof(fh),
                                             OPEN4_SHARE_ACCESS_READ,
                                             OPEN4_SHARE_DENY_NONE);
    CHECK(status == NFS4_OK);

    /* Owner B denying READ would clash with A's existing READ access. */
    status = nfs_client_check_share_conflict(client, owner_b,
                                             fh, sizeof(fh),
                                             OPEN4_SHARE_ACCESS_READ,
                                             OPEN4_SHARE_DENY_READ);
    CHECK(status == NFS4ERR_SHARE_DENIED);

    /* Same-owner check skips the requesting owner -- coalesce path. */
    status = nfs_client_check_share_conflict(client, owner_a,
                                             fh, sizeof(fh),
                                             OPEN4_SHARE_ACCESS_WRITE,
                                             OPEN4_SHARE_DENY_NONE);
    CHECK(status == NFS4_OK);

    /* Different FH on same client -- no conflict regardless of bits. */
    uint8_t fh2[4] = { 0x11, 0x22, 0x33, 0x44 };
    status = nfs_client_check_share_conflict(client, owner_b,
                                             fh2, sizeof(fh2),
                                             OPEN4_SHARE_ACCESS_WRITE,
                                             OPEN4_SHARE_DENY_BOTH);
    CHECK(status == NFS4_OK);

    nfs_open_state_destroy(state_a, &table, NULL);
    /* Release the find_or_create caller refs. */
    nfs_open_owner_put(owner_a);
    nfs_open_owner_put(owner_b);
    nfs_client_destroy(client, &table, NULL, true);
    nfs_state_table_free(&table, NULL);
    printf("ok: share_mode_conflict\n");
} /* test_share_mode_conflict */

static void
test_acquire_status_translation(void)
{
    /* NFS4ERR_STALE_STATEID is 4.0-only; on 4.1+ the table's verdict is
     * reported as NFS4ERR_BAD_STATEID.  Every other status, and every 4.0
     * status, passes through untouched. */
    CHECK(nfs4_stateid_acquire_status(NFS4ERR_STALE_STATEID, 0) ==
          NFS4ERR_STALE_STATEID);
    CHECK(nfs4_stateid_acquire_status(NFS4ERR_STALE_STATEID, 1) ==
          NFS4ERR_BAD_STATEID);
    CHECK(nfs4_stateid_acquire_status(NFS4ERR_STALE_STATEID, 2) ==
          NFS4ERR_BAD_STATEID);
    CHECK(nfs4_stateid_acquire_status(NFS4_OK, 1) == NFS4_OK);
    CHECK(nfs4_stateid_acquire_status(NFS4ERR_BAD_STATEID, 1) ==
          NFS4ERR_BAD_STATEID);
    CHECK(nfs4_stateid_acquire_status(NFS4ERR_EXPIRED, 1) ==
          NFS4ERR_EXPIRED);
    printf("ok: acquire_status_translation\n");
} /* test_acquire_status_translation */

static void
test_stateid_seqid_wrap(void)
{
    /* RFC 8881 8.2.2: the seqid advances past 0xFFFFFFFF to 1 (0 is the
     * current-seqid wildcard), and the comparison is serial so a client
     * still holding the pre-wrap seqid is OLD, not BAD. */
    CHECK(nfs4_stateid_seqid_next(1) == 2);
    CHECK(nfs4_stateid_seqid_next(0xFFFFFFFFu) == 1);
    CHECK(nfs4_stateid_check_seqid(5, 0) == NFS4_OK);
    CHECK(nfs4_stateid_check_seqid(5, 5) == NFS4_OK);
    CHECK(nfs4_stateid_check_seqid(5, 4) == NFS4ERR_OLD_STATEID);
    CHECK(nfs4_stateid_check_seqid(5, 6) == NFS4ERR_BAD_STATEID);
    CHECK(nfs4_stateid_check_seqid(0xFFFFFFFFu, 0xFFFFFFFEu) ==
          NFS4ERR_OLD_STATEID);
    /* The server wrapped to 1; the client still presents 0xFFFFFFFF. */
    CHECK(nfs4_stateid_check_seqid(1, 0xFFFFFFFFu) == NFS4ERR_OLD_STATEID);
    /* Not issued yet: the server is at 0xFFFFFFFF, 1 lies ahead of it. */
    CHECK(nfs4_stateid_check_seqid(0xFFFFFFFFu, 1) == NFS4ERR_BAD_STATEID);
    printf("ok: stateid_seqid_wrap\n");
} /* test_stateid_seqid_wrap */

/* FREE_STATEID vs LOCK on one lock stateid.  LOCK/LOCKU effects on
 * range_leases and seqid are simulated directly: there is no VFS here. */
static void
test_lock_state_free_interlock(void)
{
    struct nfs_state_table  table;
    struct nfs_client      *client;
    struct nfs_open_owner  *oo;
    struct nfs_open_state  *os;
    struct nfs_lock_owner  *lo;
    struct nfs_lock_state  *ls;
    struct nfs4_range_lease held;
    struct stateid4         sid, lock_sid;
    void                   *acquired;
    uint8_t                 acquired_type;
    bool                    created;
    uint8_t                 fh[4] = { 0x0F, 0x5E, 0xED, 0x01 };

    nfs_state_table_init(&table, 1);
    client = nfs_client_alloc(7, "client-free", 11, 0x7922, /*minor*/ 1);
    oo     = nfs_open_owner_find_or_create(client, "owner-F", 7, &created);
    os     = nfs_open_state_create(oo, 0, NULL, 0, NULL, fh, sizeof(fh),
                                   OPEN4_SHARE_ACCESS_BOTH,
                                   OPEN4_SHARE_DENY_NONE,
                                   /*handle_dup*/ NULL, &table, &sid);
    lo = nfs_lock_owner_find_or_create(client, "lockowner-F", 11, &created);
    ls = nfs_lock_state_create(lo, os, NULL, &table, &lock_sid);
    CHECK(ls != NULL && ls->seqid == 1);

    /* A LOCK is dispatched on the state: FREE_STATEID must wait for it. */
    CHECK(nfs_lock_state_lock_begin(ls));
    CHECK(nfs_lock_state_free(ls, 1, &table, NULL) == NFS4ERR_DELAY);

    /* ...and granted: range linked, seqid advanced, pin dropped. */
    memset(&held, 0, sizeof(held));
    ls->range_leases = &held;
    ls->seqid        = 2;
    nfs_lock_state_lock_end(ls);

    /* Seqid is judged before locks (RFC 8881 8.2.2, knfsd order). */
    CHECK(nfs_lock_state_free(ls, 1, &table, NULL) == NFS4ERR_OLD_STATEID);
    CHECK(nfs_lock_state_free(ls, 3, &table, NULL) == NFS4ERR_BAD_STATEID);
    CHECK(nfs_lock_state_free(ls, 2, &table, NULL) == NFS4ERR_LOCKS_HELD);

    /* LOCKU of the last range. */
    ls->range_leases = NULL;
    ls->seqid        = 3;
    CHECK(nfs_lock_state_free(ls, 2, &table, NULL) == NFS4ERR_OLD_STATEID);

    /* The FREE_STATEID handler holds an acquire ref across the free. */
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) == NFS4_OK);
    CHECK(acquired == ls);
    CHECK(nfs_lock_state_free(ls, 3, &table, NULL) == NFS4_OK);

    /* Torn down: a racing LOCK cannot pin it; a second FREE is BAD_STATEID. */
    CHECK(!nfs_lock_state_lock_begin(ls));
    CHECK(nfs_lock_state_free(ls, 3, &table, NULL) == NFS4ERR_BAD_STATEID);
    nfs_state_table_release(&table, ls, NFS4_SLOT_TYPE_LOCK, NULL);
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) != NFS4_OK);

    nfs_open_state_destroy(os, &table, NULL);
    nfs_lock_owner_put(lo);
    nfs_open_owner_put(oo);
    nfs_client_destroy(client, &table, NULL, true);
    nfs_state_table_free(&table, NULL);
    printf("ok: lock_state_free_interlock\n");
} /* test_lock_state_free_interlock */

/* A LOCK that created a lock state loses the pin to a CLOSE: the cascade
 * destroys the state and leaves the LOCK's acquire ref as the last one, so
 * abandoning the state must not touch it after that ref is dropped. */
static void
test_lock_pin_refused_after_close(void)
{
    struct nfs_state_table table;
    struct nfs_client     *client;
    struct nfs_open_owner *oo;
    struct nfs_open_state *os;
    struct nfs_lock_owner *lo;
    struct nfs_lock_state *ls;
    struct stateid4        sid, lock_sid;
    void                  *acquired;
    uint8_t                acquired_type;
    bool                   created;
    uint8_t                fh[4] = { 0x0F, 0x5E, 0xED, 0x02 };

    nfs_state_table_init(&table, 1);
    client = nfs_client_alloc(8, "client-pin", 10, 0x7923, /*minor*/ 1);
    oo     = nfs_open_owner_find_or_create(client, "owner-P", 7, &created);
    os     = nfs_open_state_create(oo, 0, NULL, 0, NULL, fh, sizeof(fh),
                                   OPEN4_SHARE_ACCESS_BOTH,
                                   OPEN4_SHARE_DENY_NONE,
                                   /*handle_dup*/ NULL, &table, &sid);
    lo = nfs_lock_owner_find_or_create(client, "lockowner-P", 11, &created);
    ls = nfs_lock_state_create(lo, os, NULL, &table, &lock_sid);
    CHECK(ls != NULL);

    /* The LOCK's own acquire ref, held across the range claim. */
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) == NFS4_OK);

    /* CLOSE lands before the LOCK pins the state. */
    nfs_open_state_destroy(os, &table, NULL);
    CHECK(!nfs_lock_state_lock_begin(ls));

    nfs_lock_state_lock_abandon(ls, /*created*/ true, &table, NULL);
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) != NFS4_OK);

    nfs_lock_owner_put(lo);
    nfs_open_owner_put(oo);
    nfs_client_destroy(client, &table, NULL, true);
    nfs_state_table_free(&table, NULL);
    printf("ok: lock_pin_refused_after_close\n");
} /* test_lock_pin_refused_after_close */

/* Two new_lock_owner LOCKs by one lock-owner on one file: the first creates
 * the lock state, the second reuses and pins it, and the first then fails
 * (DENIED, INVAL, RESOURCE).  Abandoning its state must leave it to the
 * second LOCK; with no other LOCK on it, abandoning still destroys it. */
static void
test_lock_abandon_keeps_reused_state(void)
{
    struct nfs_state_table  table;
    struct nfs_client      *client;
    struct nfs_open_owner  *oo;
    struct nfs_open_state  *os;
    struct nfs_lock_owner  *lo;
    struct nfs_lock_state  *ls;
    struct nfs4_range_lease held;
    struct stateid4         sid, lock_sid;
    void                   *acquired;
    uint8_t                 acquired_type;
    bool                    created;
    uint8_t                 fh[4] = { 0x0F, 0x5E, 0xED, 0x03 };

    nfs_state_table_init(&table, 1);
    client = nfs_client_alloc(9, "client-reuse", 12, 0x7924, /*minor*/ 1);
    oo     = nfs_open_owner_find_or_create(client, "owner-R", 7, &created);
    os     = nfs_open_state_create(oo, 0, NULL, 0, NULL, fh, sizeof(fh),
                                   OPEN4_SHARE_ACCESS_BOTH,
                                   OPEN4_SHARE_DENY_NONE,
                                   /*handle_dup*/ NULL, &table, &sid);
    lo = nfs_lock_owner_find_or_create(client, "lockowner-R", 11, &created);
    ls = nfs_lock_state_create(lo, os, NULL, &table, &lock_sid);
    CHECK(ls != NULL);

    /* The creating LOCK's acquire ref, then the reusing LOCK's ref and pin. */
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) == NFS4_OK);
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) == NFS4_OK);
    CHECK(nfs_lock_state_lock_begin(ls));

    /* The creating LOCK fails: its state stays, pinned by the other. */
    nfs_lock_state_lock_abandon(ls, /*created*/ true, &table, NULL);
    CHECK(ls->on_owner_list && atomic_load(&ls->destroyed) == 0);

    /* The reusing LOCK is granted and completes. */
    memset(&held, 0, sizeof(held));
    ls->range_leases = &held;
    ls->seqid        = 2;
    nfs_lock_state_lock_end(ls);
    nfs_state_table_release(&table, ls, NFS4_SLOT_TYPE_LOCK, NULL);
    CHECK(nfs_lock_state_free(ls, 2, &table, NULL) == NFS4ERR_LOCKS_HELD);

    /* LOCKU of that range, then FREE_STATEID of the stateid it returned. */
    ls->range_leases = NULL;
    ls->seqid        = 3;
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) == NFS4_OK);
    CHECK(nfs_lock_state_free(ls, 3, &table, NULL) == NFS4_OK);
    nfs_state_table_release(&table, ls, NFS4_SLOT_TYPE_LOCK, NULL);

    /* No other LOCK on it: abandoning a created state destroys it. */
    ls = nfs_lock_state_create(lo, os, NULL, &table, &lock_sid);
    CHECK(ls != NULL);
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) == NFS4_OK);
    nfs_lock_state_lock_abandon(ls, /*created*/ true, &table, NULL);
    CHECK(nfs_state_table_acquire(&table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) != NFS4_OK);

    nfs_open_state_destroy(os, &table, NULL);
    nfs_lock_owner_put(lo);
    nfs_open_owner_put(oo);
    nfs_client_destroy(client, &table, NULL, true);
    nfs_state_table_free(&table, NULL);
    printf("ok: lock_abandon_keeps_reused_state\n");
} /* test_lock_abandon_keeps_reused_state */

/* Layout stateids carry the state table's epoch, not bits of the client ID:
 * generic validation (TEST_STATEID) recognises them, two clients with
 * different IDs get the same epoch, a seqid bump keeps the identity, and an
 * acquire takes a reference that release gives back -- so FREE_STATEID and
 * teardown racing it neither underflow nor free early. */
static void
test_layout_stateid_epoch_and_refcount(void)
{
    struct nfs_state_table   table;
    struct nfs_layout_table  ltable;
    struct nfs_client       *c1, *c2;
    struct nfs_layout_state *l1, *l2;
    struct stateid4          sid1, sid2, sid1b;
    struct nfs4_stateid_view v1, v2, v1b;
    static const uint8_t     fh1[]   = "layout-fh-1";
    static const uint8_t     fh2[]   = "layout-fh-2";
    void                    *state   = NULL;
    uint8_t                  type    = 0;
    nfsstat4                 lstatus = NFS4_OK;

    nfs_state_table_init(&table, 3);
    nfs_layout_table_init(&ltable);
    /* Client IDs whose low 32 bits differ from each other and from the epoch. */
    c1 = nfs_client_alloc(0x102a000069000001ULL, "layout-c1", 9, 0x1111, 1);
    c2 = nfs_client_alloc(0x1007000003000005ULL, "layout-c2", 9, 0x2222, 1);

    l1 = nfs_layout_state_create(c1, fh1, sizeof(fh1) - 1, 1, LAYOUTIOMODE4_RW,
                                 &table, &ltable, &sid1, NULL, NULL, &lstatus);
    CHECK(l1);
    l2 = nfs_layout_state_create(c2, fh2, sizeof(fh2) - 1, 1, LAYOUTIOMODE4_READ,
                                 &table, &ltable, &sid2, NULL, NULL, &lstatus);
    CHECK(l2);

    nfs4_stateid_decode(&v1, &sid1);
    nfs4_stateid_decode(&v2, &sid2);
    CHECK(v1.epoch == table.epoch && v2.epoch == table.epoch);
    CHECK(l1->stateid_epoch == table.epoch);
    CHECK(v1.type == NFS4_STATEID_TYPE_LAYOUT);

    /* LAYOUTGET -> TEST_STATEID: a live layout stateid is recognised. */
    CHECK(nfs_state_table_validate(&table, &sid1) == NFS4_OK);
    CHECK(nfs_state_table_validate(&table, &sid2) == NFS4_OK);

    /* A later LAYOUTGET bumps the seqid but keeps the same stateid.other
    * identity (what CB_LAYOUTRECALL re-encodes from the same fields). */
    CHECK(nfs_layout_state_bump(l1, &sid1b) == NFS4_OK);
    nfs4_stateid_decode(&v1b, &sid1b);
    CHECK(sid1b.seqid == sid1.seqid + 1);
    CHECK(memcmp(sid1b.other, sid1.other, sizeof(sid1.other)) == 0);
    CHECK(v1b.epoch == table.epoch);

    /* Acquire (as FREE_STATEID and the generic I/O ops do) takes a reference;
     * release gives it back. */
    CHECK(atomic_load(&l1->refcount) == 1);
    CHECK(nfs_state_table_acquire(&table, &sid1b, 0, &state, &type) == NFS4_OK);
    CHECK(state == l1 && type == NFS4_SLOT_TYPE_LAYOUT);
    CHECK(atomic_load(&l1->refcount) == 2);
    nfs_state_table_release(&table, state, type, NULL);
    CHECK(atomic_load(&l1->refcount) == 1);

    /* Held across teardown: LAYOUTRETURN destroys the layout while a
     * FREE_STATEID still holds its acquire reference.  The layout survives
     * until that release, which then frees it (AddressSanitizer catches a
     * use-after-free or double free here). */
    CHECK(nfs_state_table_acquire(&table, &sid2, 0, &state, &type) == NFS4_OK);
    CHECK(atomic_load(&l2->refcount) == 2);
    nfs_layout_state_destroy(l2, &table, NULL);
    CHECK(atomic_load(&l2->refcount) == 1);
    CHECK(nfs_state_table_validate(&table, &sid2) != NFS4_OK);
    nfs_state_table_release(&table, state, type, NULL);

    nfs_layout_state_destroy(l1, &table, NULL);
    nfs_client_destroy(c1, &table, NULL, true);
    nfs_client_destroy(c2, &table, NULL, true);
    nfs_layout_table_destroy(&ltable);
    nfs_state_table_free(&table, NULL);

    printf("ok: layout_stateid_epoch_and_refcount\n");
} /* test_layout_stateid_epoch_and_refcount */

/* A LOCK pin and a LOCKU walk exclude each other in both orders, and pins
 * nest.  Deterministic: each interleaving is driven in sequence on one state,
 * with no threads. */
static void
test_locku_gate_vs_lock_pin(void)
{
    struct nfs_state_table table;
    struct nfs_client     *client;
    struct nfs_open_owner *oo;
    struct nfs_open_state *os;
    struct nfs_lock_owner *lo;
    struct nfs_lock_state *ls;
    struct stateid4        sid, lock_sid;
    bool                   created;
    uint8_t                fh[4] = { 0x0F, 0x5E, 0xED, 0x04 };

    nfs_state_table_init(&table, 1);
    client = nfs_client_alloc(10, "client-gate", 11, 0x7925, /*minor*/ 1);
    oo     = nfs_open_owner_find_or_create(client, "owner-G", 7, &created);
    os     = nfs_open_state_create(oo, 0, NULL, 0, NULL, fh, sizeof(fh),
                                   OPEN4_SHARE_ACCESS_BOTH,
                                   OPEN4_SHARE_DENY_NONE,
                                   /*handle_dup*/ NULL, &table, &sid);
    lo = nfs_lock_owner_find_or_create(client, "lockowner-G", 11, &created);
    ls = nfs_lock_state_create(lo, os, NULL, &table, &lock_sid);
    CHECK(ls != NULL);

    /* LOCKU walks: a LOCK arriving now must not pin. */
    CHECK(nfs_lock_state_locku_begin(ls));
    CHECK(!nfs_lock_state_lock_begin(ls));
    nfs_lock_state_locku_end(ls);

    /* A LOCK pins: a LOCKU arriving now must not walk. */
    CHECK(nfs_lock_state_lock_begin(ls));
    CHECK(!nfs_lock_state_locku_begin(ls));
    nfs_lock_state_lock_end(ls);

    /* One LOCK pins at a time: a second LOCK is refused until the first
     * ends, and a LOCKU is refused meanwhile. */
    CHECK(nfs_lock_state_lock_begin(ls));
    CHECK(!nfs_lock_state_lock_begin(ls));
    CHECK(!nfs_lock_state_locku_begin(ls));
    nfs_lock_state_lock_end(ls);
    CHECK(nfs_lock_state_lock_begin(ls));
    nfs_lock_state_lock_end(ls);

    /* Gate open again, then a second LOCKU is refused until the first ends. */
    CHECK(nfs_lock_state_locku_begin(ls));
    CHECK(!nfs_lock_state_locku_begin(ls));
    nfs_lock_state_locku_end(ls);
    CHECK(nfs_lock_state_locku_begin(ls));
    nfs_lock_state_locku_end(ls);

    nfs_open_state_destroy(os, &table, NULL);
    nfs_lock_owner_put(lo);
    nfs_open_owner_put(oo);
    nfs_client_destroy(client, &table, NULL, true);
    nfs_state_table_free(&table, NULL);
    printf("ok: locku_gate_vs_lock_pin\n");
} /* test_locku_gate_vs_lock_pin */

static void
test_claim_retry_maps_to_delay(void)
{
    struct chimera_vfs_claim_conflict c;

    memset(&c, 0, sizeof(c));
    CHECK(chimera_nfs4_claim_denied_status(&c) == NFS4ERR_DENIED);
    CHECK(chimera_nfs4_claim_denied_status(NULL) == NFS4ERR_DENIED);

    c.retry = 1;
    CHECK(chimera_nfs4_claim_denied_status(&c) == NFS4ERR_DELAY);

    /* LOCKT, and every other op, maps the VFS error the same way. */
    CHECK(chimera_nfs4_errno_to_nfsstat4(CHIMERA_VFS_ERETRY) == NFS4ERR_DELAY);
    printf("ok: claim_retry_maps_to_delay\n");
} /* test_claim_retry_maps_to_delay */

static void
test_claim_session_id(void)
{
    struct nfs_client *a = nfs_client_alloc(1, "client-a", 8, 0x1111, 1);
    struct nfs_client *b = nfs_client_alloc(2, "client-a", 8, 0x1111, 1);
    struct nfs_client *c = nfs_client_alloc(3, "client-a", 8, 0x2222, 1);
    struct nfs_client *d = nfs_client_alloc(4, "client-b", 8, 0x1111, 1);

    CHECK(a->claim_session_id != 0);
    /* Same owner and verifier: the same id, whatever the client id. */
    CHECK(a->claim_session_id == b->claim_session_id);
    /* A rebooted client (new verifier) and another client differ. */
    CHECK(a->claim_session_id != c->claim_session_id);
    CHECK(a->claim_session_id != d->claim_session_id);

    nfs_client_put(a);
    nfs_client_put(b);
    nfs_client_put(c);
    nfs_client_put(d);
    printf("ok: claim_session_id\n");
} /* test_claim_session_id */

static void
test_claim_owner_set_session(void)
{
    struct chimera_claim_owner owner;

    memset(&owner, 0, sizeof(owner));

    nfs_claim_owner_set_session(&owner, 42, true);
    CHECK(owner.session_id == 42);
    CHECK((owner.flags & CHIMERA_CLAIM_OWNER_RECLAIM) != 0);

    nfs_claim_owner_set_session(&owner, 42, false);
    CHECK(owner.session_id == 42);
    CHECK((owner.flags & CHIMERA_CLAIM_OWNER_RECLAIM) == 0);
    printf("ok: claim_owner_set_session\n");
} /* test_claim_owner_set_session */

static int      end_calls;
static uint64_t end_last_id;
static void    *end_last_ctx;

static void
count_session_end(
    void                      *ctx,
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_client         *client)
{
    (void) vfs_thread;
    end_calls++;
    end_last_id  = client->claim_session_id;
    end_last_ctx = ctx;
} /* count_session_end */

static void
test_claim_session_end_hook(void)
{
    struct nfs_state_table table;
    struct nfs_client     *c;
    uint64_t               id;
    int                    token = 0;

    nfs_state_table_init(&table, 1);
    table.claim_session_end = count_session_end;
    table.claim_session_ctx = &token;
    end_calls               = 0;

    /* Lease expiry sends the end once, and the later retire sends nothing. */
    c  = nfs_client_alloc(1, "owner-a", 7, 0x10, 1);
    id = c->claim_session_id;
    nfs_client_expire_state(c, &table, NULL);
    CHECK(end_calls == 1);
    CHECK(end_last_id == id);
    CHECK(end_last_ctx == &token);
    nfs_client_destroy(c, &table, NULL, false);
    CHECK(end_calls == 1);

    /* A destroy with no earlier expiry (DESTROY_CLIENTID) sends it once. */
    c = nfs_client_alloc(2, "owner-b", 7, 0x10, 1);
    nfs_client_destroy(c, &table, NULL, false);
    CHECK(end_calls == 2);

    /* A synchronous destroy is the shutdown path and never sends it. */
    c = nfs_client_alloc(3, "owner-c", 7, 0x10, 1);
    nfs_client_destroy(c, &table, NULL, true);
    CHECK(end_calls == 2);

    /* A client with no session id has nothing to end. */
    c                   = nfs_client_alloc(4, "owner-d", 7, 0x10, 1);
    c->claim_session_id = 0;
    nfs_client_destroy(c, &table, NULL, false);
    CHECK(end_calls == 2);

    /* No hook installed: a plain destroy must not crash. */
    table.claim_session_end = NULL;
    c                       = nfs_client_alloc(5, "owner-e", 7, 0x10, 1);
    nfs_client_destroy(c, &table, NULL, false);
    CHECK(end_calls == 2);

    nfs_state_table_free(&table, NULL);
    printf("ok: claim_session_end_hook\n");
} /* test_claim_session_end_hook */

/* One lock state under a fresh open, with an extra acquire reference held so
 * the lock state outlives the client teardown and its flag can be read. */
static struct nfs_lock_state *
make_held_lock_state(
    struct nfs_state_table *table,
    struct nfs_client      *client)
{
    struct nfs_open_owner *oo;
    struct nfs_open_state *os;
    struct nfs_lock_owner *lo;
    struct nfs_lock_state *ls;
    struct stateid4        sid, lock_sid;
    void                  *acquired;
    uint8_t                acquired_type;
    bool                   created;
    uint8_t                fh[4] = { 0x0F, 0x5E, 0xED, 0x03 };

    oo = nfs_open_owner_find_or_create(client, "owner-K", 7, &created);
    os = nfs_open_state_create(oo, 0, NULL, 0, NULL, fh, sizeof(fh),
                               OPEN4_SHARE_ACCESS_BOTH, OPEN4_SHARE_DENY_NONE,
                               /*handle_dup*/ NULL, table, &sid);
    lo = nfs_lock_owner_find_or_create(client, "lockowner-K", 11, &created);
    ls = nfs_lock_state_create(lo, os, NULL, table, &lock_sid);
    CHECK(ls != NULL);
    CHECK(nfs_state_table_acquire(table, &lock_sid, NFS4_SLOT_TYPE_LOCK,
                                  &acquired, &acquired_type) == NFS4_OK);
    CHECK(acquired == ls);

    /* The client's hash tables keep their own references to both owners. */
    nfs_lock_owner_put(lo);
    nfs_open_owner_put(oo);
    return ls;
} /* make_held_lock_state */

static void
test_keep_claims_on_shutdown(void)
{
    struct nfs_state_table table;
    struct nfs_client     *kept, *plain, *expired;
    struct nfs_lock_state *ls_kept, *ls_plain, *ls_expired;

    nfs_state_table_init(&table, 1);
    table.claim_session_end = count_session_end;
    end_calls               = 0;

    kept       = nfs_client_alloc(21, "client-keep", 11, 0x7931, 1);
    plain      = nfs_client_alloc(22, "client-plain", 12, 0x7932, 1);
    expired    = nfs_client_alloc(23, "client-expired", 14, 0x7933, 1);
    ls_kept    = make_held_lock_state(&table, kept);
    ls_plain   = make_held_lock_state(&table, plain);
    ls_expired = make_held_lock_state(&table, expired);

    /* Shutdown: the lock state is marked, and no session end is sent. */
    nfs_client_destroy_keep_claims(kept, &table, NULL);
    CHECK(ls_kept->keep_claims == 1);
    CHECK(end_calls == 0);

    /* A synchronous destroy that is not the shutdown keeps nothing. */
    nfs_client_destroy(plain, &table, NULL, true);
    CHECK(ls_plain->keep_claims == 0);

    /* Lease expiry keeps nothing and ends the session once. */
    nfs_client_expire_state(expired, &table, NULL);
    CHECK(ls_expired->keep_claims == 0);
    CHECK(end_calls == 1);

    /* The lease sweep retires the expired record afterwards: no second end. */
    nfs_client_destroy(expired, &table, NULL, false);
    CHECK(end_calls == 1);

    nfs_state_table_release(&table, ls_kept, NFS4_SLOT_TYPE_LOCK, NULL);
    nfs_state_table_release(&table, ls_plain, NFS4_SLOT_TYPE_LOCK, NULL);
    nfs_state_table_release(&table, ls_expired, NFS4_SLOT_TYPE_LOCK, NULL);
    nfs_state_table_free(&table, NULL);
    printf("ok: keep_claims_on_shutdown\n");
} /* test_keep_claims_on_shutdown */

int
main(
    int   argc,
    char *argv[])
{
    (void) argc;
    (void) argv;
    test_stateid_codec();
    test_slot_lifecycle();
    test_owner_state_lifecycle();
    test_replay_helpers();
    test_share_mode_conflict();
    test_acquire_status_translation();
    test_stateid_seqid_wrap();
    test_lock_state_free_interlock();
    test_lock_pin_refused_after_close();
    test_lock_abandon_keeps_reused_state();
    test_layout_stateid_epoch_and_refcount();

    test_locku_gate_vs_lock_pin();
    test_claim_retry_maps_to_delay();
    test_claim_session_id();
    test_claim_owner_set_session();
    test_claim_session_end_hook();
    test_keep_claims_on_shutdown();

    printf("PASS: all state table tests\n");
    return 0;
} /* main */
