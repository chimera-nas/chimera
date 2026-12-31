// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Unit tests for the NFS4.1 SEQUENCE replay slot state machine.
 * Drives nfs4_replay_slot_acquire / nfs4_replay_slot_finalize directly
 * against a real session built via the production factory functions.
 */

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/logging.h"
#include "nfs_common.h"
#include "nfs4_session.h"
#include "nfs4_session_internal.h"
#include "nfs4_callback.h"
#include "nfs4_lease.h"
#include <errno.h>
#include "clientid_format.h"

/* Client IDs come from the allocator in the server; tests supply their own
 * Type 1 / Version 0 values (node, generation, sequence; instance 0). */
#define TEST_T1(node, gen, seq) \
        ((1ULL << 60) | ((uint64_t) (node) << 48) | ((uint64_t) (gen) << 24) | \
         (uint64_t) (seq))
static uint32_t test_next_clientid_seq = 100000;
#define TEST_CLIENTID() TEST_T1(1, 1, test_next_clientid_seq++)

/* Active in both debug (NDEBUG unset) and release (NDEBUG set) -- CHECK(3)
 * compiles to a no-op under NDEBUG, which causes -Wunused-but-set-variable
 * for inputs only consumed by asserts.  CHECK() always evaluates and dies
 * on failure. */
#define CHECK(cond)     do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

/* Minimum number of slots we'll request from the server cap.  Several
 * tests use slot 0 + slot 1 + an out-of-range slot, so we need at
 * least 2 valid slots. */
#define TEST_SLOTS   4
#define TEST_MAXRESP 4096

/* nfs4_callback.c references this from nfs4_cb_null_complete, which this
 * unit test never exercises -- stub it to satisfy the link. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

/*
 * Build a session attached to a fresh client table.  Caller frees with
 * destroy_session_table().  No NFS conn / encoding is created here --
 * acquire/finalize are exercised directly with a stub nfs_request that
 * carries NULL encoding (the capture arm is a no-op when encoding is
 * NULL).
 */
static struct nfs4_session *
make_session(
    struct nfs4_client_table *table,
    uint32_t                  replay_max_slots,
    uint32_t                  replay_maxresp_cached)
{
    static const uint8_t owner[] = "owner-x";
    uint64_t             clientid;
    struct nfs4_session *session;

    nfs4_client_table_init(table);

    clientid = nfs4_client_register(table, TEST_CLIENTID(), owner, (int) sizeof(owner) - 1,
                                    0xdeadbeefULL, 40, NULL, NULL);
    CHECK(clientid != 0);

    session = nfs4_create_session(table, clientid, 0,
                                  replay_max_slots, replay_maxresp_cached,
                                  NULL, NULL, NULL, false);
    CHECK(session != NULL);

    return session;
} /* make_session */

static void
destroy_session_table(
    struct nfs4_client_table *table,
    struct nfs4_session      *session)
{
    /* Drop the +1 ref returned by nfs4_create_session.  The table still
     * holds its ref, which nfs4_client_table_free releases. */
    nfs4_session_put_for(session, NFS4_REF_CALLER);

    /* nfs4_client_register also allocated a unified state hierarchy on the
     * client; tear that down before freeing the table.  No state objects
     * were created in this test, so NULL state_table / vfs_thread are safe
     * arguments. */
    nfs4_client_table_destroy_unified(table, NULL, NULL);
    nfs4_client_table_free(table);
} /* destroy_session_table */

static void
reset_request(struct nfs_request *req)
{
    memset(req, 0, sizeof(*req));
} /* reset_request */

/* Case 1: first SEQUENCE on an UNUSED slot with seqid=1 succeeds. */
static void
test_unused_slot_first_seq_ok(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay = true;
    nfsstat4                 status;

    reset_request(&req);
    nfs4_request_set_session(&req, session);

    status = nfs4_replay_slot_acquire(session, 0, 1, false, &req, &is_replay);

    CHECK(status == NFS4_OK);
    CHECK(!is_replay);
    CHECK(req.replay_slot == &session->replay_slots[0]);
    CHECK(req.replay_slot_id == 0);
    CHECK(req.replay_action == NFS4_REPLAY_ACTION_NEW);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_IN_PROGRESS);
    CHECK(nfs4_slot_seqid(&session->replay_slots[0]) == 1);

    /* Finalize transitions to COMPLETED (no cachethis, no cached_buf). */
    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[0]) == 1);
    CHECK(session->replay_slots[0].cached_buf == NULL);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_unused_slot_first_seq_ok */

/* Case 2: first SEQUENCE on an UNUSED slot with seqid != 1 -> MISORDERED. */
static void
test_unused_slot_wrong_seq_misordered(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay = true;
    nfsstat4                 status;

    reset_request(&req);
    nfs4_request_set_session(&req, session);

    status = nfs4_replay_slot_acquire(session, 0, 2, false, &req, &is_replay);

    CHECK(status == NFS4ERR_SEQ_MISORDERED);
    CHECK(!is_replay);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_UNUSED);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_unused_slot_wrong_seq_misordered */

/* Case 3: out-of-range slot -> BADSLOT. */
static void
test_out_of_range_slot(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay = true;
    nfsstat4                 status;

    reset_request(&req);
    nfs4_request_set_session(&req, session);

    status = nfs4_replay_slot_acquire(session, TEST_SLOTS, 1, false, &req,
                                      &is_replay);
    CHECK(status == NFS4ERR_BADSLOT);
    CHECK(!is_replay);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_out_of_range_slot */

/*
 * Case 4: a retry that arrives while the original is still running.
 *
 * RFC 8881 Section 2.10.6.2: "The replier SHOULD deal with the issue by
 * returning NFS4ERR_DELAY as the reply to SEQUENCE or CB_SEQUENCE operation,
 * but implementations MAY return NFS4ERR_MISORDERED."  This used to answer
 * NFS4ERR_RETRY_UNCACHED_REP, which is neither -- and which a client retries
 * silently forever rather than backing off.
 */
static void
test_in_progress_retry(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req1, req2;
    bool                     is_replay;
    nfsstat4                 status;

    reset_request(&req1);
    reset_request(&req2);
    nfs4_request_set_session(&req1, session);
    nfs4_request_set_session(&req2, session);

    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req1, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_IN_PROGRESS);

    /* Without calling finalize, a second SEQUENCE on the same slot with
     * the same seqid arrives -- libevpl has no DRC, so this hits us. */
    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req2, &is_replay);
    CHECK(status == NFS4ERR_DELAY);
    CHECK(!is_replay);

    /* And a jump-ahead seqid -> MISORDERED. */
    status = nfs4_replay_slot_acquire(session, 0, 5, true, &req2, &is_replay);
    CHECK(status == NFS4ERR_SEQ_MISORDERED);

    /* Clean up the first request. */
    nfs4_replay_slot_finalize(&req1);
    nfs4_request_release_sessions(&req1);
    nfs4_request_release_sessions(&req2);
    destroy_session_table(&table, session);
} /* test_in_progress_retry */

/*
 * Case 5: a retry of a request whose reply was not cached.
 *
 * The slot machinery reports NFS4ERR_RETRY_UNCACHED_REP; where that error ends
 * up on the wire is the SEQUENCE handler's business, and RFC 8881 Section
 * 2.10.6.1.3 puts it on the operation AFTER Sequence rather than on Sequence
 * itself (chimera_nfs4_sequence).
 */
static void
test_completed_retry_uncached(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;

    reset_request(&req);
    nfs4_request_set_session(&req, session);

    /* Run a request with cachethis=false. */
    status = nfs4_replay_slot_acquire(session, 0, 1, false, &req, &is_replay);
    CHECK(status == NFS4_OK);
    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_COMPLETED);

    /* Retry (same seqid) -> no cached bytes -> RETRY_UNCACHED_REP. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 0, 1, false, &req, &is_replay);
    CHECK(status == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(!is_replay);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_completed_retry_uncached */

/* Case 6: CACHED retry -> REPLAY hit.  Simulate capture by manually
 * installing a cached_buf on the slot post-finalize. */
static void
test_cached_retry_replay(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;
    char                    *fake_reply;

    reset_request(&req);
    nfs4_request_set_session(&req, session);

    /* Run with cachethis=true.  Encoding is NULL so arm_capture is a
     * no-op; we simulate the capture callback effect manually. */
    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4_OK);

    /* Pretend the capture callback fired and stored bytes on the slot. */
    fake_reply = malloc(64);
    memset(fake_reply, 'x', 64);
    session->replay_slots[0].cached_buf = fake_reply;
    session->replay_slots[0].cached_len = 64;
    session->replay_bytes_in_use       += 64;

    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_CACHED);
    CHECK(session->replay_slots[0].cached_buf == fake_reply);

    /* Retry same seqid -> REPLAY. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(is_replay);
    CHECK(req.replay_action == NFS4_REPLAY_ACTION_FROM_CACHE);
    CHECK(req.replay_slot == &session->replay_slots[0]);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
    /* fake_reply was freed by session_put -> slot teardown. */
} /* test_cached_retry_replay */

/* Case 7: advancing seqid frees the prior cached reply. */
static void
test_advance_frees_cache(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;
    char                    *fake_reply;

    reset_request(&req);
    nfs4_request_set_session(&req, session);

    /* Get into CACHED with simulated bytes. */
    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4_OK);
    fake_reply                          = malloc(128);
    session->replay_slots[0].cached_buf = fake_reply;
    session->replay_slots[0].cached_len = 128;
    session->replay_bytes_in_use       += 128;
    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_CACHED);
    CHECK(session->replay_bytes_in_use == 128);

    /* Advance: seqid + 1.  Old buf must be freed and bytes accounted. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 0, 2, false, &req, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(!is_replay);
    CHECK(req.replay_action == NFS4_REPLAY_ACTION_NEW);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_IN_PROGRESS);
    CHECK(session->replay_slots[0].cached_buf == NULL);
    CHECK(session->replay_bytes_in_use == 0);

    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_COMPLETED);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_advance_frees_cache */

/* Case 7b (regression): while a retransmit is replaying a CACHED slot, a
 * concurrent advance (seqid+1) on another connection must not free the cached
 * buffer out from under the replay read.  The retransmit path now claims the
 * slot CACHED -> IN_PROGRESS; an advance that lands in that window is deferred
 * instead of freeing, and the buffer survives until nfs4_replay_slot_replay_done
 * restores the slot to CACHED. */
static void
test_retransmit_pins_cache_against_advance(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req_replay, req_adv;
    bool                     is_replay;
    nfsstat4                 status;
    char                    *fake_reply;

    /* Get slot 0 into CACHED with simulated captured bytes. */
    reset_request(&req_replay);
    nfs4_request_set_session(&req_replay, session);
    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req_replay, &is_replay);
    CHECK(status == NFS4_OK);
    fake_reply = malloc(96);
    memset(fake_reply, 'z', 96);
    session->replay_slots[0].cached_buf = fake_reply;
    session->replay_slots[0].cached_len = 96;
    session->replay_bytes_in_use       += 96;
    nfs4_replay_slot_finalize(&req_replay);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_CACHED);

    /* Retransmit (same seqid) claims the slot for replay: IN_PROGRESS, with the
     * buffer still present and pinned. */
    nfs4_request_release_sessions(&req_replay);
    reset_request(&req_replay);
    nfs4_request_set_session(&req_replay, session);
    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req_replay, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(is_replay);
    CHECK(req_replay.replay_action == NFS4_REPLAY_ACTION_FROM_CACHE);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_IN_PROGRESS);
    CHECK(session->replay_slots[0].cached_buf == fake_reply);

    /* An advance arriving during the replay window must NOT free the buffer. */
    reset_request(&req_adv);
    nfs4_request_set_session(&req_adv, session);
    status = nfs4_replay_slot_acquire(session, 0, 2, false, &req_adv, &is_replay);
    CHECK(status == NFS4ERR_SEQ_MISORDERED);
    CHECK(session->replay_slots[0].cached_buf == fake_reply);   /* still alive */
    CHECK(session->replay_bytes_in_use == 96);

    /* Replay done: slot restored to CACHED with buffer and seqid intact. */
    nfs4_replay_slot_replay_done(&req_replay);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_CACHED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[0]) == 1);
    CHECK(session->replay_slots[0].cached_buf == fake_reply);

    /* Now the advance succeeds and frees the buffer as usual. */
    nfs4_request_release_sessions(&req_adv);
    reset_request(&req_adv);
    nfs4_request_set_session(&req_adv, session);
    status = nfs4_replay_slot_acquire(session, 0, 2, false, &req_adv, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(!is_replay);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_IN_PROGRESS);
    CHECK(session->replay_slots[0].cached_buf == NULL);
    CHECK(session->replay_bytes_in_use == 0);
    nfs4_replay_slot_finalize(&req_adv);

    nfs4_request_release_sessions(&req_replay);
    nfs4_request_release_sessions(&req_adv);
    destroy_session_table(&table, session);
} /* test_retransmit_pins_cache_against_advance */

/* Case 8: misordered seqid on a completed slot. */
static void
test_misordered_after_completed(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;

    reset_request(&req);
    nfs4_request_set_session(&req, session);

    status = nfs4_replay_slot_acquire(session, 0, 1, false, &req, &is_replay);
    CHECK(status == NFS4_OK);
    nfs4_replay_slot_finalize(&req);

    /* seqid = last+2 -> MISORDERED. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 0, 3, false, &req, &is_replay);
    CHECK(status == NFS4ERR_SEQ_MISORDERED);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_misordered_after_completed */

/* Case 9: independent slots advance independently. */
static void
test_slots_independent(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;

    reset_request(&req);
    nfs4_request_set_session(&req, session);

    status = nfs4_replay_slot_acquire(session, 0, 1, false, &req, &is_replay);
    CHECK(status == NFS4_OK);
    nfs4_replay_slot_finalize(&req);

    /* Slot 1 is still UNUSED.  Its first seqid must be 1, not slot 0's
     * last+1 value. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 1, 2, false, &req, &is_replay);
    CHECK(status == NFS4ERR_SEQ_MISORDERED);

    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 1, 1, false, &req, &is_replay);
    CHECK(status == NFS4_OK);
    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[1]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_COMPLETED);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_slots_independent */

/* Case 10: implicit (NFS4.0) sessions have no slot table -> every
 * SEQUENCE attempt is BADSLOT. */
static void
test_implicit_session_no_slots(void)
{
    static const uint8_t     owner[] = "v40-client";
    struct nfs4_client_table table;
    uint64_t                 clientid;
    struct nfs4_session     *session;
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;

    nfs4_client_table_init(&table);
    clientid = nfs4_client_register(&table, TEST_CLIENTID(), owner, (int) sizeof(owner) - 1,
                                    0xfeedfaceULL, 40, NULL, NULL);

    /* implicit=1 -> replay_slots stays NULL, replay_max_slots = 0. */
    session = nfs4_create_session(&table, clientid, 1, 0, 0, NULL, NULL, NULL,
                                  false);
    CHECK(session != NULL);
    CHECK(session->replay_slots == NULL);
    CHECK(session->replay_max_slots == 0);

    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 0, 1, false, &req, &is_replay);
    CHECK(status == NFS4ERR_BADSLOT);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_implicit_session_no_slots */

/*
 * Case 11: a retry under a different principal is a false retry.
 *
 * RFC 8881 Section 2.10.6.1.3.1: a retry "that uses a different principal in
 * the RPC request's credential field that translates to a different user" is a
 * false retry, and "if the replier determines the users are different between
 * the original request and a retry, then the replier MUST return
 * NFS4ERR_SEQ_FALSE_RETRY".  Answering it from the cache hands one user
 * another user's reply and silently drops the operation the second one asked
 * for -- the same failure a reply cache exists to prevent, aimed at a
 * different victim.
 */
static void
test_false_retry_other_principal(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS,
                                                    TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;
    char                     buf[8] = "cached";

    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_flavor          = 1;    /* AUTH_SYS */
    req.principal_uid             = 1000;
    req.principal_gid             = 1000;
    req.principal_machinename     = "host";
    req.principal_machinename_len = 4;

    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4_OK);
    nfs4_replay_slot_finalize(&req);

    /* Give the slot a cached reply, so that a same-user retry would replay and
     * the difference is attributable to the principal alone. */
    session->replay_slots[0].cached_buf = malloc(sizeof(buf));
    memcpy(session->replay_slots[0].cached_buf, buf, sizeof(buf));
    session->replay_slots[0].cached_len = sizeof(buf);
    atomic_store(&session->replay_slots[0].state_word,
                 nfs4_slot_word(1, NFS4_SLOT_CACHED));

    /* The same user retries: replayed. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_flavor          = 1;
    req.principal_uid             = 1000;
    req.principal_gid             = 1000;
    req.principal_machinename     = "host";
    req.principal_machinename_len = 4;
    status                        = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(is_replay);
    nfs4_replay_slot_replay_done(&req);

    /* A different uid on the same host: a false retry. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_flavor          = 1;
    req.principal_uid             = 1001;
    req.principal_gid             = 1001;
    req.principal_machinename     = "host";
    req.principal_machinename_len = 4;
    status                        = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4ERR_SEQ_FALSE_RETRY);
    CHECK(!is_replay);

    /* The same uid from a different machine is also a different user. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_flavor          = 1;
    req.principal_uid             = 1000;
    req.principal_gid             = 1000;
    req.principal_machinename     = "other";
    req.principal_machinename_len = 5;
    status                        = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4ERR_SEQ_FALSE_RETRY);
    CHECK(!is_replay);

    /* An error from SEQUENCE must leave the slot alone (RFC 8881
     * Section 2.10.6.1.2), so the rightful owner can still replay. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_flavor          = 1;
    req.principal_uid             = 1000;
    req.principal_gid             = 1000;
    req.principal_machinename     = "host";
    req.principal_machinename_len = 4;
    status                        = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(is_replay);
    nfs4_replay_slot_replay_done(&req);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_false_retry_other_principal */

/* Case 12: a slot restored from the KV store with no reply record does not
 * know its seqid.  It takes the client's, answers that request as an
 * uncached retry, and carries on from there as a normal slot. */
static void
test_resync_slot_accepts_client_seqid(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay = true;
    nfsstat4                 status;

    atomic_store(&session->replay_slots[0].state_word,
                 nfs4_slot_word(0, NFS4_SLOT_RESYNC));

    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_uid = 1000;
    status            = nfs4_replay_slot_acquire(session, 0, 31, false, &req, &is_replay);
    CHECK(status == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(!is_replay);
    CHECK(req.replay_slot == NULL);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[0]) == 31);
    CHECK(session->replay_slots[0].principal == nfs4_replay_principal_digest(&req));

    /* The same user retransmits the request that resynced the slot. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_uid = 1000;
    status            = nfs4_replay_slot_acquire(session, 0, 31, false, &req, &is_replay);
    CHECK(status == NFS4ERR_RETRY_UNCACHED_REP);

    /* Another user at that seqid is a false retry, as on a live slot. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_uid = 1001;
    status            = nfs4_replay_slot_acquire(session, 0, 31, false, &req, &is_replay);
    CHECK(status == NFS4ERR_SEQ_FALSE_RETRY);

    /* The client moves on: an ordinary advance. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_uid = 1000;
    status            = nfs4_replay_slot_acquire(session, 0, 32, false, &req, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(!is_replay);
    CHECK(req.replay_action == NFS4_REPLAY_ACTION_NEW);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_IN_PROGRESS);
    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[0]) == 32);

    /* Jumping ahead after the resync is misordered as usual. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.principal_uid = 1000;
    status            = nfs4_replay_slot_acquire(session, 0, 34, false, &req, &is_replay);
    CHECK(status == NFS4ERR_SEQ_MISORDERED);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_resync_slot_accepts_client_seqid */

/* Case 13: no seqid is special on a resync slot -- not 1 (the slot may never
 * have been used before the restart, or may be retrying its first request)
 * and not the top of the 32-bit range (the state field grew by a bit). */
static void
test_resync_slot_no_special_seqids(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;

    atomic_store(&session->replay_slots[1].state_word,
                 nfs4_slot_word(0, NFS4_SLOT_RESYNC));
    atomic_store(&session->replay_slots[2].state_word,
                 nfs4_slot_word(0, NFS4_SLOT_RESYNC));

    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 1, 1, false, &req, &is_replay);
    CHECK(status == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(nfs4_slot_state(&session->replay_slots[1]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[1]) == 1);

    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 1, 2, false, &req, &is_replay);
    CHECK(status == NFS4_OK);
    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[1]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[1]) == 2);

    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 2, 0xFFFFFFFFu, false, &req,
                                      &is_replay);
    CHECK(status == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(nfs4_slot_state(&session->replay_slots[2]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[2]) == 0xFFFFFFFFu);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_resync_slot_no_special_seqids */

/* Case 14: a session rebuilt under its original sessionid starts every slot in
 * RESYNC, held off until its reply scan is marked done; a freshly minted one
 * starts them UNUSED (case 1 pins that side). */
static void
test_restored_session_starts_resync(void)
{
    static const uint8_t     owner[] = "owner-restored";
    struct nfs4_client_table table;
    uint64_t                 clientid;
    struct nfs4_session     *session;
    uint8_t                  sid[NFS4_SESSIONID_SIZE];
    uint32_t                 i;

    memset(sid, 0xab, sizeof(sid));
    nfs4_client_table_init(&table);
    clientid = nfs4_client_register(&table, TEST_CLIENTID(), owner, (int) sizeof(owner) - 1,
                                    0xabcdULL, 40, NULL, NULL);
    session = nfs4_create_session(&table, clientid, 0, TEST_SLOTS, TEST_MAXRESP,
                                  NULL, NULL, sid, true);
    CHECK(session != NULL);
    CHECK(nfs4_session_is_hydrating(session));
    for (i = 0; i < TEST_SLOTS; i++) {
        CHECK(nfs4_slot_state(&session->replay_slots[i]) == NFS4_SLOT_RESYNC);
        CHECK(nfs4_slot_seqid(&session->replay_slots[i]) == 0);
        CHECK(session->replay_slots[i].cached_buf == NULL);
    }

    nfs4_session_hydrate_done(session);
    CHECK(!nfs4_session_is_hydrating(session));

    destroy_session_table(&table, session);
} /* test_restored_session_starts_resync */

/* The session state word moves only along the legal edges; a second retire or
 * a hydrate_done on a retired session is a no-op. */
static void
test_session_state_transitions(void)
{
    struct nfs4_session s;
    uint32_t            from, to;

    for (from = NFS4_SESSION_HYDRATING; from <= NFS4_SESSION_RECLAIMABLE; from++) {
        for (to = NFS4_SESSION_HYDRATING; to <= NFS4_SESSION_RECLAIMABLE; to++) {
            bool legal = (from == 0 && to == 1) || (from == 0 && to == 2) ||
                (from == 1 && to == 2) || (from == 2 && to == 3);

            CHECK(nfs4_session_edge_legal(from, to) == legal);
        }
    }

    memset(&s, 0, sizeof(s));
    s.magic = NFS4_SESSION_MAGIC;
    atomic_init(&s.state, NFS4_SESSION_HYDRATING);
    CHECK(nfs4_session_is_live(&s));
    nfs4_session_set_active(&s);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_ACTIVE);
    nfs4_session_set_active(&s);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_ACTIVE);
    CHECK(nfs4_session_retire(&s));
    CHECK(!nfs4_session_retire(&s));
    CHECK(!nfs4_session_is_live(&s));
    nfs4_session_set_active(&s);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_RETIRING);
    CHECK(nfs4_session_set_reclaimable(&s));
    CHECK(!nfs4_session_set_reclaimable(&s));
    CHECK(!nfs4_session_retire(&s));
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_RECLAIMABLE);

    atomic_init(&s.state, NFS4_SESSION_HYDRATING);
    CHECK(nfs4_session_retire(&s));
    nfs4_session_set_active(&s);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_RETIRING);
} /* test_session_state_transitions */

/* Admission: only ACTIVE admits; a refusal holds nothing; the last unadmit of
 * a RETIRING session performs RETIRING->RECLAIMABLE, and so does a refused
 * admit whose back-out brings the count to zero. */
/* A session built by hand has refcount 2 and no per-class counts; give it the
 * two classes a created session starts with (table, and one holder standing for
 * the creator) so the exactness check in the cleanup sees refcount == sum. */
static void
hand_built_refs(struct nfs4_session *s)
{
    atomic_init(&s->refcount, 2);
#ifndef NDEBUG
    memset(s->refs_by_kind, 0, sizeof(s->refs_by_kind));
    s->refs_by_kind[NFS4_REF_TABLE]  = 1;
    s->refs_by_kind[NFS4_REF_CALLER] = 1;
#endif /* ifndef NDEBUG */
} /* hand_built_refs */

static void
test_session_admission(void)
{
    struct nfs4_session s;

    memset(&s, 0, sizeof(s));
    s.magic = NFS4_SESSION_MAGIC;
    atomic_init(&s.state, NFS4_SESSION_HYDRATING);
    atomic_init(&s.admitted, 0);
    /* The table's reference, which the cleanup drops exactly once; the stack
     * session is never freed. */
    hand_built_refs(&s);

    CHECK(nfs4_session_admit(NULL, &s) == NFS4ERR_DELAY);
    CHECK(atomic_load(&s.admitted) == 0);
    CHECK(!nfs4_session_may_cache(&s));

    nfs4_session_set_active(&s);
    CHECK(nfs4_session_may_cache(&s));
    CHECK(nfs4_session_admit(NULL, &s) == NFS4_OK);
    CHECK(nfs4_session_admit(NULL, &s) == NFS4_OK);
    CHECK(atomic_load(&s.admitted) == 2);

    CHECK(nfs4_session_retire(&s));
    CHECK(!nfs4_session_may_cache(&s));
    CHECK(nfs4_session_admit(NULL, &s) == NFS4ERR_BADSESSION);
    CHECK(atomic_load(&s.admitted) == 2);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_RETIRING);

    nfs4_session_unadmit(NULL, &s);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_RETIRING);
    CHECK(atomic_load(&s.refcount) == 2);
    nfs4_session_unadmit(NULL, &s);
    CHECK(atomic_load(&s.admitted) == 0);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_RECLAIMABLE);
    /* The last unadmit ran the cleanup: the table's reference is gone. */
    CHECK(atomic_load(&s.refcount) == 1);

    /* Retired with nothing admitted: a late admit backs out and finishes the
     * move itself. */
    atomic_init(&s.state, NFS4_SESSION_RETIRING);
    hand_built_refs(&s);
    CHECK(nfs4_session_admit(NULL, &s) == NFS4ERR_BADSESSION);
    CHECK(atomic_load(&s.admitted) == 0);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_RECLAIMABLE);
    CHECK(atomic_load(&s.refcount) == 1);
    /* Already RECLAIMABLE: a further refusal does not clean up again. */
    CHECK(nfs4_session_admit(NULL, &s) == NFS4ERR_BADSESSION);
    CHECK(nfs4_session_state(&s) == NFS4_SESSION_RECLAIMABLE);
    CHECK(atomic_load(&s.refcount) == 1);
} /* test_session_admission */

/* The lease sweep's report of a session stuck RETIRING: once, and only after
 * the limit. */
static void
test_retiring_stuck_check(void)
{
    struct nfs4_client_table table;
    struct nfs4_session      s;

    memset(&table, 0, sizeof(table));
    memset(&s, 0, sizeof(s));
    s.magic = NFS4_SESSION_MAGIC;
    atomic_init(&s.state, NFS4_SESSION_RETIRING);
    atomic_init(&s.admitted, 1);
    s.nfs4_session_retiring_listed   = true;
    s.nfs4_session_retiring_since_ns = 1000;
    table.nfs4_ct_retiring           = &s;

    CHECK(nfs4_session_retiring_stuck_check_locked(&table, 1500, 1000) == 0);
    CHECK(nfs4_session_retiring_stuck_check_locked(&table, 2000, 1000) == 0);
    CHECK(nfs4_session_retiring_stuck_check_locked(&table, 2001, 1000) == 1);
    /* Reported once. */
    CHECK(nfs4_session_retiring_stuck_check_locked(&table, 9000, 1000) == 0);
} /* test_retiring_stuck_check */

/* A thread that stops with callback work still queued for it (a channel whose
 * free was handed to it) and whose doorbell never ran: nfs4_cb_thread_destroy
 * frees the channel and drops the session reference it held. */
static void
test_cb_thread_destroy_drains(void)
{
    struct nfs4_client_table          table;
    struct nfs4_session              *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct chimera_server_nfs_shared *shared  = calloc(1, sizeof(*shared));
    struct chimera_server_nfs_thread *thread  = calloc(1, sizeof(*thread));
    struct nfs4_cb_client            *chan    = calloc(1, sizeof(*chan));
    struct nfs4_cb_path               path;
    uint32_t                          base;

    CHECK(shared && thread && chan);
    evpl_mutex_init(&shared->cb_threads_lock, NULL);
    thread->shared = shared;
    thread->evpl   = evpl_create(NULL);
    nfs4_cb_thread_init(thread);

    base = atomic_load(&session->refcount);

    /* A 4.1 channel riding the session, owned by the thread; tearing its path
     * down off the owner hands the free to the owner. */
    chan->magic        = NFS4_CB_CLIENT_MAGIC;
    chan->owner_thread = thread;
    chan->session      = session;
    nfs4_session_get_for(session, NFS4_REF_CB_CHAN);
    atomic_init(&chan->refcount, 1);
    memset(&path, 0, sizeof(path));
    path.cb_client = chan;
    chan->cb_path  = &path;
    nfs4_cb_path_teardown(&path, false);
    CHECK(thread->cb_teardown_queue == chan);
    CHECK(atomic_load(&session->refcount) == base + 1);

    /* No evpl_continue: the doorbell never runs, only the destroy drains. */
    nfs4_cb_thread_destroy(thread);
    CHECK(shared->cb_threads == NULL);
    CHECK(atomic_load(&session->refcount) == base);

    evpl_destroy(thread->evpl);
    evpl_mutex_destroy(&shared->cb_threads_lock);
    free(thread);
    free(shared);
    destroy_session_table(&table, session);
} /* test_cb_thread_destroy_drains */

/* A request releases its admission exactly once, on release, whatever
 * req->session points at by then. */
static void
test_request_unadmit_at_release(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;

    memset(&req, 0, sizeof(req));
    nfs4_session_get_for(session, NFS4_REF_REQ_SESSION);
    req.session = session;
    CHECK(nfs4_request_admit(&req, session) == NFS4_OK);
    CHECK(req.admitted_session == session);
    CHECK(atomic_load(&session->admitted) == 1);

    nfs4_request_set_session(&req, NULL);
    CHECK(atomic_load(&session->admitted) == 1);

    nfs4_request_release_sessions(&req);
    CHECK(req.admitted_session == NULL);
    CHECK(atomic_load(&session->admitted) == 0);
    nfs4_request_release_sessions(&req);
    CHECK(atomic_load(&session->admitted) == 0);

    destroy_session_table(&table, session);
} /* test_request_unadmit_at_release */

/* Retire while idle (nothing admitted): the session goes straight to
 * RECLAIMABLE, is unhashed, refuses new work, and is parked for its cleanup,
 * which drops the table's reference exactly once.  A second destroy of the
 * same id finds nothing. */
static void
test_retire_while_idle(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    uint8_t                  id[NFS4_SESSIONID_SIZE];

    memcpy(id, session->nfs4_session_id, sizeof(id));
    CHECK(atomic_load(&session->refcount) == 2); /* test + table */

    nfs4_destroy_session(&table, id);
    CHECK(nfs4_session_state(session) == NFS4_SESSION_RECLAIMABLE);
    CHECK(nfs4_session_lookup(&table, id) == NULL);
    CHECK(nfs4_session_admit(NULL, session) == NFS4ERR_BADSESSION);
    CHECK(atomic_load(&session->admitted) == 0);

    /* The table's reference now rides the reclaim list. */
    CHECK(atomic_load(&session->refcount) == 2);
    nfs4_destroy_session(&table, id);   /* idempotent: not found */
    CHECK(atomic_load(&session->refcount) == 2);
    nfs4_session_reclaim_run(NULL, nfs4_client_take_reclaimable_locked(&table));
    CHECK(atomic_load(&session->refcount) == 1);
    nfs4_session_reclaim_run(NULL, nfs4_client_take_reclaimable_locked(&table));
    CHECK(atomic_load(&session->refcount) == 1);

    destroy_session_table(&table, session);
    printf("ok: retire_while_idle\n");
} /* test_retire_while_idle */

/* Retire with a compound admitted: the state is RETIRING, nothing waits, the
 * request still finishes on its own references; its reply is neither cached
 * nor persisted; new work is refused; the last unadmit (the request's release)
 * moves the session to RECLAIMABLE and runs the cleanup once. */
static void
test_retire_with_admitted_work(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay = true;
    uint8_t                  id[NFS4_SESSIONID_SIZE];
    nfsstat4                 status;

    memcpy(id, session->nfs4_session_id, sizeof(id));
    /* A persistent session whose reply must not reach the store; req.thread is
     * NULL so a stray persist would be skipped, hence also check the slot. */
    session->nfs4_session_persist = true;

    reset_request(&req);
    nfs4_session_get_for(session, NFS4_REF_REQ_SESSION);
    req.session = session;
    CHECK(nfs4_request_admit(&req, session) == NFS4_OK);
    status = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(atomic_load(&session->refcount) == 5); /* test, table, req x3 */

    nfs4_destroy_session(&table, id);
    CHECK(nfs4_session_state(session) == NFS4_SESSION_RETIRING);
    CHECK(atomic_load(&session->admitted) == 1);
    CHECK(nfs4_session_lookup(&table, id) == NULL);
    CHECK(nfs4_client_take_reclaimable_locked(&table) == NULL);
    CHECK(!nfs4_session_may_cache(session));
    CHECK(nfs4_session_admit(NULL, session) == NFS4ERR_BADSESSION);
    CHECK(atomic_load(&session->admitted) == 1);

    /* The admitted compound completes: a reply captured for it is dropped,
     * the slot is not published as CACHED and nothing is persisted. */
    session->replay_slots[0].cached_buf = malloc(8);
    session->replay_slots[0].cached_len = 8;
    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) != NFS4_SLOT_CACHED);
    CHECK(!session->replay_slots[0].persisted);
    CHECK(nfs4_session_state(session) == NFS4_SESSION_RETIRING);

    /* The last unadmit completes the cleanup: once. */
    CHECK(atomic_load(&session->refcount) == 5);
    nfs4_request_release_sessions(&req);
    CHECK(atomic_load(&session->admitted) == 0);
    CHECK(nfs4_session_state(session) == NFS4_SESSION_RECLAIMABLE);
    CHECK(atomic_load(&session->refcount) == 1); /* table ref gone too */
    CHECK(nfs4_client_take_reclaimable_locked(&table) == NULL);

    destroy_session_table(&table, session);
    printf("ok: retire_with_admitted_work\n");
} /* test_retire_with_admitted_work */

/* Case 15: a resync in flight is in progress to every other reader: the same
 * seqid is NFS4ERR_DELAY, any other is NFS4ERR_SEQ_MISORDERED, and the word is
 * left alone. */
static void
test_resyncing_slot_is_in_progress(void)
{
    struct nfs4_client_table table;
    struct nfs4_session     *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct nfs_request       req;
    bool                     is_replay = true;
    nfsstat4                 status;

    atomic_store(&session->replay_slots[0].state_word,
                 nfs4_slot_word(17, NFS4_SLOT_RESYNCING));

    reset_request(&req);
    nfs4_request_set_session(&req, session);
    status = nfs4_replay_slot_acquire(session, 0, 17, false, &req, &is_replay);
    CHECK(status == NFS4ERR_DELAY);
    CHECK(!is_replay);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_RESYNCING);
    CHECK(nfs4_slot_seqid(&session->replay_slots[0]) == 17);

    status = nfs4_replay_slot_acquire(session, 0, 18, false, &req, &is_replay);
    CHECK(status == NFS4ERR_SEQ_MISORDERED);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_RESYNCING);
    CHECK(nfs4_slot_seqid(&session->replay_slots[0]) == 17);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_resyncing_slot_is_in_progress */

/* Case 16: a cachethis=true request that resyncs a slot is answered as an
 * uncached retry like any other.  The resync path never owns the slot -- it
 * leaves it COMPLETED -- so it must not arm a reply capture whose bytes would
 * land on a slot another request may already hold. */
static void
test_resync_slot_cachethis_not_captured(void)
{
    struct nfs4_client_table  table;
    struct nfs4_session      *session = make_session(&table, TEST_SLOTS, TEST_MAXRESP);
    struct evpl_rpc2_encoding encoding;
    struct nfs_request        req;
    bool                      is_replay = true;
    nfsstat4                  status;

    atomic_store(&session->replay_slots[3].state_word,
                 nfs4_slot_word(0, NFS4_SLOT_RESYNC));

    memset(&encoding, 0, sizeof(encoding));
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.encoding = &encoding;
    status       = nfs4_replay_slot_acquire(session, 3, 9, true, &req, &is_replay);
    CHECK(status == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(!is_replay);
    CHECK(req.replay_slot == NULL);
    CHECK(encoding.reply_capture_cb == NULL);
    CHECK(nfs4_slot_state(&session->replay_slots[3]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[3]) == 9);
    CHECK(session->replay_slots[3].cached_buf == NULL);

    /* The same encoding on an ordinary first request does arm the capture,
     * so the check above is not vacuous. */
    nfs4_request_release_sessions(&req);
    reset_request(&req);
    nfs4_request_set_session(&req, session);
    req.encoding = &encoding;
    status       = nfs4_replay_slot_acquire(session, 0, 1, true, &req, &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(encoding.reply_capture_cb != NULL);
    nfs4_replay_slot_finalize(&req);

    nfs4_request_release_sessions(&req);
    destroy_session_table(&table, session);
} /* test_resync_slot_cachethis_not_captured */

static bool
session_live(
    struct nfs4_client_table *t,
    struct nfs_client        *asking)
{
    return nfs4_client_table_claim_session_live(t, asking->claim_session_id,
                                                asking);
} /* session_live */

static void
test_claim_session_live_guard(void)
{
    struct nfs4_client_table *t = calloc(1, sizeof(*t));
    struct nfs4_client       *r1, *r2;
    uint64_t                  id1, id2;

    nfs4_client_table_init(t);
    id1 = nfs4_client_register(t, TEST_CLIENTID(), "guard-a", 7, 0x1111ULL,
                               40, NULL, NULL);
    id2 = nfs4_client_register(t, TEST_CLIENTID(), "guard-b", 7, 0x1111ULL,
                               40, NULL, NULL);
    HASH_FIND(nfs4_client_hh_by_id, t->nfs4_ct_clients_by_id, &id1,
              sizeof(id1), r1);
    HASH_FIND(nfs4_client_hh_by_id, t->nfs4_ct_clients_by_id, &id2,
              sizeof(id2), r2);
    CHECK(r1 && r2 && r1->unified && r2->unified);

    /* Different owners, different sessions: nobody else uses r1's. */
    CHECK(r1->unified->claim_session_id != r2->unified->claim_session_id);
    CHECK(!session_live(t, r1->unified));

    /* r2 reconnects as the same session (same owner and verifier). */
    r2->unified->claim_session_id = r1->unified->claim_session_id;
    CHECK(session_live(t, r1->unified));
    CHECK(session_live(t, r2->unified));

    /* r2 expires: r1 is the only record left on the session. */
    evpl_mutex_lock(&r2->unified->lock);
    r2->unified->expired = 1;
    evpl_mutex_unlock(&r2->unified->lock);
    CHECK(!session_live(t, r1->unified));
    CHECK(session_live(t, r2->unified));

    /* An id nobody holds. */
    CHECK(!nfs4_client_table_claim_session_live(t, 0x1234, NULL));

    nfs4_client_table_destroy_unified(t, NULL, NULL);
    nfs4_client_table_free(t);
    free(t);
    printf("ok: claim_session_live_guard\n");
} /* test_claim_session_live_guard */

/* The lease sweep sets the replay-cache gauge to what the live sessions hold,
* whatever the gauge said before, and a destroyed session's bytes leave it. */
static void
test_sweep_sets_bytes_gauge(void)
{
    struct chimera_server_nfs_shared *shared = calloc(1, sizeof(*shared));
    struct chimera_server_nfs_thread  thread = { 0 };
    struct prometheus_gauge_instance  gauge  = { 0 };
    struct nfs4_session              *session;
    uint8_t                           id[NFS4_SESSIONID_SIZE];

    CHECK(shared != NULL);
    session = make_session(&shared->nfs4_shared_clients, TEST_SLOTS, TEST_MAXRESP);
    memcpy(id, session->nfs4_session_id, sizeof(id));
    shared->nfs_lease_time_s                   = 3600;
    shared->nfs4_recovery.persistence_disabled = true;
    shared->replay_metrics.bytes_in_use        = &gauge;
    thread.shared                              = shared;

    session->replay_bytes_in_use += 192;
    prometheus_gauge_set(&gauge, -7648);
    nfs_lease_sweep_once(&thread);
    CHECK(gauge.value == 192);

    /* The buffers are still held here, but nothing can replay from them. */
    nfs4_destroy_session(&shared->nfs4_shared_clients, id);
    nfs_lease_sweep_once(&thread);
    CHECK(gauge.value == 0);

    destroy_session_table(&shared->nfs4_shared_clients, session);
    free(shared);
    printf("ok: sweep_sets_bytes_gauge\n");
} /* test_sweep_sets_bytes_gauge */

int
main(
    int   argc,
    char *argv[])
{
    (void) argc;
    (void) argv;

    /* chimera_nfs_info() and friends call into the logging library,
     * which requires init or it crashes inside its formatter. */
    chimera_log_init();

    test_unused_slot_first_seq_ok();
    test_unused_slot_wrong_seq_misordered();
    test_out_of_range_slot();
    test_in_progress_retry();
    test_completed_retry_uncached();
    test_cached_retry_replay();
    test_advance_frees_cache();
    test_retransmit_pins_cache_against_advance();
    test_misordered_after_completed();
    test_slots_independent();
    test_implicit_session_no_slots();
    test_false_retry_other_principal();
    test_resync_slot_accepts_client_seqid();
    test_resync_slot_no_special_seqids();
    test_restored_session_starts_resync();
    test_session_state_transitions();
    test_session_admission();
    test_retiring_stuck_check();
    test_cb_thread_destroy_drains();
    test_request_unadmit_at_release();
    test_retire_while_idle();
    test_retire_with_admitted_work();
    test_resyncing_slot_is_in_progress();
    test_resync_slot_cachethis_not_captured();
    test_claim_session_live_guard();
    test_sweep_sets_bytes_gauge();

    printf("nfs4_replay_slot: all tests passed\n");
    return 0;
} /* main */
