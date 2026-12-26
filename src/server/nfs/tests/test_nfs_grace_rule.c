// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The grace rule as each request sees it (nfs_recovery_op_check) and how a
 * conflict found during grace is answered (nfs_recovery_conflict_is_grace).
 *
 * A backend that declares CHIMERA_VFS_CAP_CLAIM_SESSION holds byte-range
 * conflicts across nodes, so grace refuses only what it cannot check: every
 * non-reclaim OPEN, since share reservations conflict both ways.  Non-reclaim
 * LOCK, LOCKT and I/O are served, and a conflict the backend reports is
 * answered NFS4ERR_GRACE.
 * Any other backend keeps the RFC rule: every non-reclaim request is
 * NFS4ERR_GRACE during grace.  The reclaim checks are the same for both.
 * A backend's retry to a reclaim is answered NFS4ERR_RECLAIM_CONFLICT once the
 * backend's reclaim retry window has passed since the client entered the
 * recovery set (nfs_recovery_reclaim_window_passed).
 * When a backend reports that kept claims may have been lost
 * (nfs_recovery_claims_lost), every non-reclaim LOCK and LOCKT gets
 * NFS4ERR_GRACE for one grace time, whatever the backend, in grace or not.
 */

#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/logging.h"
#include "evpl/evpl.h"
#include "nfs_common.h"
#include "nfs4_session.h"
#include "nfs4_lease.h"
#include "nfs4_recovery.h"
#include "nfs4_procs.h"

#define CHECK(cond) do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

static const enum nfs_recovery_op all_ops[] = {
    NFS_RECOVERY_OP_OPEN,
    NFS_RECOVERY_OP_LOCK,
    NFS_RECOVERY_OP_LOCKT,
    NFS_RECOVERY_OP_IO,
};

#define NUM_OPS (sizeof(all_ops) / sizeof(all_ops[0]))

/* Referenced from nfs4_callback.c (linked in); unused here. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

static const char *
op_name(enum nfs_recovery_op op)
{
    switch (op) {
        case NFS_RECOVERY_OP_OPEN:
            return "OPEN";
        case NFS_RECOVERY_OP_LOCK:
            return "LOCK";
        case NFS_RECOVERY_OP_LOCKT:
            return "LOCKT";
        case NFS_RECOVERY_OP_IO:
            return "IO";
    } /* switch */
    return "?";
} /* op_name */

static void
client_init(
    struct nfs_client *c,
    const char        *owner)
{
    memset(c, 0, sizeof(*c));
    c->owner_len = (uint16_t) strlen(owner);
    memcpy(c->owner_string, owner, c->owner_len);
} /* client_init */

/* A client this node owes a reclaim to. */
static void
add_reclaim_record(
    struct nfs_recovery *rec,
    const char          *owner,
    bool                 reclaimed)
{
    struct nfs_recovery_record *r = calloc(1, sizeof(*r));

    CHECK(r);
    r->owner_len = (uint16_t) strlen(owner);
    memcpy(r->owner_string, owner, r->owner_len);
    r->reclaimed  = reclaimed;
    r->entered_ns = nfs_lease_now_ns();

    evpl_mutex_lock(&rec->lock);
    HASH_ADD_KEYPTR(hh, rec->to_reclaim, r->owner_string, r->owner_len, r);
    if (!reclaimed) {
        rec->pending_reclaim++;
    }
    evpl_mutex_unlock(&rec->lock);
} /* add_reclaim_record */

/* A client whose failover from another node is still being decided. */
static void
add_pending_owner(
    struct nfs_recovery *rec,
    const char          *owner)
{
    struct nfs_recovery_pending *d = calloc(1, sizeof(*d));

    CHECK(d);
    d->owner_len = (uint16_t) strlen(owner);
    memcpy(d->owner, owner, d->owner_len);

    evpl_mutex_lock(&rec->lock);
    HASH_ADD(hh, rec->pending, owner, d->owner_len, d);
    evpl_mutex_unlock(&rec->lock);
} /* add_pending_owner */

/* A recovery instance with the load settled, the window open or closed as
 * asked, and three clients known to it: "owed" (reclaim outstanding), "done"
 * (already sent RECLAIM_COMPLETE) and "deciding" (failover undecided). */
static void
rec_init(
    struct nfs_recovery *rec,
    bool                 in_grace)
{
    CHECK(nfs_recovery_load(rec, NULL, 1, 90, 180, false) == 0);
    CHECK(!rec->persistence_disabled);
    atomic_store(&rec->load_state, NFS_REC_LOAD_READY);

    add_reclaim_record(rec, "owed", false);
    add_reclaim_record(rec, "done", true);
    add_reclaim_record(rec, "deciding", false);
    add_pending_owner(rec, "deciding");

    evpl_mutex_lock(&rec->lock);
    rec->in_grace     = in_grace;
    rec->grace_end_ns = in_grace ? nfs_lease_now_ns() + 180ULL * 1000000000ULL : 0;
    evpl_mutex_unlock(&rec->lock);
} /* rec_init */

/* What the spec's table says a client in the recovery set, with its reclaim
 * still owed, gets. */
static nfsstat4
expected(
    enum nfs_recovery_op op,
    bool                 in_grace,
    bool                 session_backend,
    bool                 is_reclaim)
{
    if (is_reclaim) {
        return in_grace ? NFS4_OK : NFS4ERR_NO_GRACE;
    }
    if (!in_grace) {
        return NFS4_OK;
    }
    if (session_backend && op != NFS_RECOVERY_OP_OPEN) {
        return NFS4_OK;
    }
    return NFS4ERR_GRACE;
} /* expected */

/* op x in_grace x session_backend x is_reclaim, for a client whose reclaim is
 * owed. */
static void
test_table(void)
{
    struct nfs_client c;
    int               g, s, r;
    size_t            i;

    client_init(&c, "owed");

    for (g = 0; g < 2; g++) {
        struct nfs_recovery rec;

        rec_init(&rec, g);

        for (i = 0; i < NUM_OPS; i++) {
            for (s = 0; s < 2; s++) {
                for (r = 0; r < 2; r++) {
                    nfsstat4 got  = nfs_recovery_op_check(&rec, &c, all_ops[i], r, s);
                    nfsstat4 want = expected(all_ops[i], g, s, r);

                    if (got != want) {
                        fprintf(stderr,
                                "op=%s in_grace=%d session_backend=%d "
                                "is_reclaim=%d: got %d want %d\n",
                                op_name(all_ops[i]), g, s, r, got, want);
                    }
                    CHECK(got == want);
                }
            }
        }

        nfs_recovery_free(&rec);
    }
    printf("ok: table\n");
} /* test_table */

/* The reclaim checks do not depend on the backend: a stranger's reclaim is
 * RECLAIM_BAD, a reclaim after the client's RECLAIM_COMPLETE is NO_GRACE, and
 * a reclaim while the client's failover is undecided is DELAY. */
static void
test_reclaim_checks_unchanged(void)
{
    struct nfs_recovery rec;
    struct nfs_client   stranger, done, deciding;
    size_t              i;
    int                 s;

    client_init(&stranger, "stranger");
    client_init(&done, "done");
    client_init(&deciding, "deciding");

    rec_init(&rec, true);
    for (i = 0; i < NUM_OPS; i++) {
        for (s = 0; s < 2; s++) {
            CHECK(nfs_recovery_op_check(&rec, &stranger, all_ops[i], true, s) ==
                  NFS4ERR_RECLAIM_BAD);
            CHECK(nfs_recovery_op_check(&rec, &done, all_ops[i], true, s) ==
                  NFS4ERR_NO_GRACE);
            CHECK(nfs_recovery_op_check(&rec, &deciding, all_ops[i], true, s) ==
                  NFS4ERR_DELAY);
        }
    }
    nfs_recovery_free(&rec);

    /* Undecided outside grace too: the reclaim could still be owed. */
    rec_init(&rec, false);
    for (s = 0; s < 2; s++) {
        CHECK(nfs_recovery_op_check(&rec, &deciding, NFS_RECOVERY_OP_LOCK, true, s) ==
              NFS4ERR_DELAY);
        CHECK(nfs_recovery_op_check(&rec, &deciding, NFS_RECOVERY_OP_LOCK, false, s) ==
              NFS4_OK);
    }
    nfs_recovery_free(&rec);
    printf("ok: reclaim_checks_unchanged\n");
} /* test_reclaim_checks_unchanged */

/* While the cold-start load is still in flight the node acts as in grace, for
 * both kinds of backend. */
static void
test_loading_acts_as_grace(void)
{
    struct nfs_recovery rec;
    struct nfs_client   c;
    size_t              i;

    client_init(&c, "not_loaded_yet");

    CHECK(nfs_recovery_load(&rec, NULL, 1, 90, 180, false) == 0);
    atomic_store(&rec.load_state, NFS_REC_LOAD_RUNNING);
    CHECK(!rec.in_grace);

    for (i = 0; i < NUM_OPS; i++) {
        CHECK(nfs_recovery_op_check(&rec, &c, all_ops[i], false, false) ==
              NFS4ERR_GRACE);
        CHECK(nfs_recovery_op_check(&rec, &c, all_ops[i], false, true) ==
              (all_ops[i] == NFS_RECOVERY_OP_OPEN ? NFS4ERR_GRACE : NFS4_OK));
        /* A reclaim racing its own record load is admitted. */
        CHECK(nfs_recovery_op_check(&rec, &c, all_ops[i], true, true) == NFS4_OK);
    }
    CHECK(nfs_recovery_conflict_is_grace(&rec, true));
    CHECK(!nfs_recovery_conflict_is_grace(&rec, false));
    CHECK(nfs_recovery_in_grace(&rec));

    nfs_recovery_free(&rec);
    printf("ok: loading_acts_as_grace\n");
} /* test_loading_acts_as_grace */

/* A conflict is answered NFS4ERR_GRACE only in grace, and only from a session
 * backend: elsewhere it stays NFS4ERR_DENIED. */
static void
test_conflict_is_grace(void)
{
    struct nfs_recovery rec;

    rec_init(&rec, true);
    CHECK(nfs_recovery_conflict_is_grace(&rec, true));
    CHECK(!nfs_recovery_conflict_is_grace(&rec, false));
    CHECK(nfs_recovery_in_grace(&rec));
    nfs_recovery_free(&rec);

    rec_init(&rec, false);
    CHECK(!nfs_recovery_conflict_is_grace(&rec, true));
    CHECK(!nfs_recovery_conflict_is_grace(&rec, false));
    CHECK(!nfs_recovery_in_grace(&rec));
    nfs_recovery_free(&rec);
    printf("ok: conflict_is_grace\n");
} /* test_conflict_is_grace */

/* Move this node's clock `s` seconds on for `owner`'s entry into the
 * recovery set. */
static void
age_entry(
    struct nfs_recovery *rec,
    const char          *owner,
    uint64_t             s)
{
    struct nfs_recovery_record *r;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, owner, strlen(owner), r);
    CHECK(r && r->entered_ns > s * 1000000000ULL);
    r->entered_ns -= s * 1000000000ULL;
    evpl_mutex_unlock(&rec->lock);
} /* age_entry */

/* A backend's retry to a reclaim stops being worth waiting for once its
 * reclaim retry window has passed since the client entered the recovery
 * set.  A backend with no window, or a client not in the set, never gets
 * there. */
static void
test_reclaim_window(void)
{
    struct nfs_recovery rec;
    struct nfs_client   owed, stranger;

    client_init(&owed, "owed");
    client_init(&stranger, "stranger");

    rec_init(&rec, true);
    CHECK(!nfs_recovery_reclaim_window_passed(&rec, &owed, 2));
    CHECK(!nfs_recovery_reclaim_window_passed(&rec, &owed, 0));

    age_entry(&rec, "owed", 1);
    CHECK(!nfs_recovery_reclaim_window_passed(&rec, &owed, 2));

    age_entry(&rec, "owed", 2);
    CHECK(nfs_recovery_reclaim_window_passed(&rec, &owed, 2));
    CHECK(!nfs_recovery_reclaim_window_passed(&rec, &owed, 0));
    CHECK(!nfs_recovery_reclaim_window_passed(&rec, &owed, 95));

    CHECK(!nfs_recovery_reclaim_window_passed(&rec, &stranger, 2));
    CHECK(!nfs_recovery_reclaim_window_passed(&rec, NULL, 2));
    nfs_recovery_free(&rec);
    printf("ok: reclaim_window\n");
} /* test_reclaim_window */

/* What a reclaim LOCK that was not granted is answered.  A recall in
 * progress and a backend error are transient whatever the window; a retry
 * turns final once the window has passed; a refusal is final at once. */
static void
test_reclaim_denied_status(void)
{
    struct nfs_recovery               rec;
    struct nfs_client                 owed;
    struct chimera_vfs_claim_conflict retry, error, breaking, refused, holder;

    client_init(&owed, "owed");
    memset(&retry, 0, sizeof(retry));
    retry.retry = 1;
    memset(&error, 0, sizeof(error));
    error.error = 1;
    memset(&breaking, 0, sizeof(breaking));
    breaking.breaking = 1;
    memset(&refused, 0, sizeof(refused));
    refused.length = UINT64_MAX;
    memset(&holder, 0, sizeof(holder));
    holder.used   = CHIMERA_CLAIM_LR | CHIMERA_CLAIM_LW;
    holder.length = 100;

    rec_init(&rec, true);
    for (int late = 0; late < 2; late++) {
        if (late) {
            age_entry(&rec, "owed", 3);
        }
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 2, CHIMERA_CLAIM_DENIED,
                                                 &retry) ==
              (late ? NFS4ERR_RECLAIM_CONFLICT : NFS4ERR_DELAY));
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 0, CHIMERA_CLAIM_DENIED,
                                                 &retry) == NFS4ERR_DELAY);
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 2, CHIMERA_CLAIM_DENIED,
                                                 &error) == NFS4ERR_DELAY);
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 2, CHIMERA_CLAIM_BREAKING,
                                                 &breaking) == NFS4ERR_DELAY);
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 2, CHIMERA_CLAIM_BREAKING,
                                                 NULL) == NFS4ERR_DELAY);
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 2, CHIMERA_CLAIM_DENIED,
                                                 &refused) == NFS4ERR_RECLAIM_CONFLICT);
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 2, CHIMERA_CLAIM_DENIED,
                                                 &holder) == NFS4ERR_RECLAIM_CONFLICT);
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 2, CHIMERA_CLAIM_DENIED,
                                                 NULL) == NFS4ERR_RECLAIM_CONFLICT);
    }
    /* The window is judged by the entry of the client passed in (the LOCK
     * passes the lock-owner's client, 4.0 and 4.1 alike): "deciding" entered
     * just now, "owed" over the window ago. */
    {
        struct nfs_client deciding;

        client_init(&deciding, "deciding");
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &deciding, 2, CHIMERA_CLAIM_DENIED,
                                                 &retry) == NFS4ERR_DELAY);
        CHECK(chimera_nfs4_reclaim_denied_status(&rec, &owed, 2, CHIMERA_CLAIM_DENIED,
                                                 &retry) == NFS4ERR_RECLAIM_CONFLICT);
    }
    /* A client the set does not know keeps DELAY on a retry. */
    CHECK(chimera_nfs4_reclaim_denied_status(&rec, NULL, 2, CHIMERA_CLAIM_DENIED,
                                             &retry) == NFS4ERR_DELAY);
    nfs_recovery_free(&rec);
    printf("ok: reclaim_denied_status\n");
} /* test_reclaim_denied_status */

/* Move the claims-lost window's end `s` seconds earlier (negative: later). */
static void
shift_claims_lost(
    struct nfs_recovery *rec,
    int64_t              s)
{
    evpl_mutex_lock(&rec->lock);
    CHECK(rec->claims_lost_until_ns > 0);
    rec->claims_lost_until_ns -= (uint64_t) (s * 1000000000LL);
    evpl_mutex_unlock(&rec->lock);
} /* shift_claims_lost */

static uint64_t
claims_lost_until(struct nfs_recovery *rec)
{
    uint64_t until;

    evpl_mutex_lock(&rec->lock);
    until = rec->claims_lost_until_ns;
    evpl_mutex_unlock(&rec->lock);
    return until;
} /* claims_lost_until */

/* A backend reported that kept claims may be lost.  For one grace time every
 * non-reclaim LOCK and LOCKT gets NFS4ERR_GRACE, and so does a conflict they
 * meet, whatever the backend and whether or not the node is in grace; every other
 * answer is the one the grace rule gives.  Grace itself is left alone, and a
 * later report extends the window but never shortens it. */
static void
test_claims_lost(void)
{
    struct nfs_recovery rec;
    struct nfs_client   owed;
    uint64_t            before, until;
    size_t              i;
    int                 g, s, r;

    client_init(&owed, "owed");

    for (g = 0; g < 2; g++) {
        rec_init(&rec, g);
        CHECK(claims_lost_until(&rec) == 0);

        before = nfs_lease_now_ns();
        nfs_recovery_claims_lost(&rec, nfs_lease_now_ns());
        until = claims_lost_until(&rec);
        CHECK(until >= before + 180ULL * 1000000000ULL);
        CHECK(until <= nfs_lease_now_ns() + 180ULL * 1000000000ULL);

        /* Grace is untouched. */
        CHECK(rec.in_grace == (bool) g);
        CHECK(nfs_recovery_in_grace(&rec) == (bool) g);

        for (i = 0; i < NUM_OPS; i++) {
            for (s = 0; s < 2; s++) {
                for (r = 0; r < 2; r++) {
                    bool     refused = !r &&
                        (all_ops[i] == NFS_RECOVERY_OP_LOCK ||
                         all_ops[i] == NFS_RECOVERY_OP_LOCKT);
                    nfsstat4 got  = nfs_recovery_op_check(&rec, &owed, all_ops[i], r, s);
                    nfsstat4 want = refused ? NFS4ERR_GRACE :
                        expected(all_ops[i], g, s, r);

                    if (got != want) {
                        fprintf(stderr,
                                "claims lost: op=%s in_grace=%d session_backend=%d "
                                "is_reclaim=%d: got %d want %d\n",
                                op_name(all_ops[i]), g, s, r, got, want);
                    }
                    CHECK(got == want);
                }
            }
        }
        CHECK(nfs_recovery_conflict_is_grace(&rec, true));
        CHECK(nfs_recovery_conflict_is_grace(&rec, false));

        /* A second report extends the window... */
        shift_claims_lost(&rec, 100);
        nfs_recovery_claims_lost(&rec, nfs_lease_now_ns());
        CHECK(claims_lost_until(&rec) >= until);

        /* ...and never shortens it. */
        shift_claims_lost(&rec, -1000);
        until = claims_lost_until(&rec);
        nfs_recovery_claims_lost(&rec, nfs_lease_now_ns());
        CHECK(claims_lost_until(&rec) == until);

        /* One grace time on, the window is over. */
        shift_claims_lost(&rec, 1000 + 181);
        CHECK(claims_lost_until(&rec) < nfs_lease_now_ns());
        for (i = 0; i < NUM_OPS; i++) {
            for (s = 0; s < 2; s++) {
                for (r = 0; r < 2; r++) {
                    CHECK(nfs_recovery_op_check(&rec, &owed, all_ops[i], r, s) ==
                          expected(all_ops[i], g, s, r));
                }
            }
        }
        CHECK(nfs_recovery_conflict_is_grace(&rec, true) == (bool) g);
        CHECK(!nfs_recovery_conflict_is_grace(&rec, false));
        CHECK(rec.in_grace == (bool) g);

        nfs_recovery_free(&rec);
    }
    printf("ok: claims_lost\n");
} /* test_claims_lost */

/* The window runs from when the report was made, not from when the server
 * learnt of it: a report one grace time old opens nothing, and one made
 * within the last grace time opens the rest of its window. */
static void
test_claims_lost_report_time(void)
{
    struct nfs_recovery rec;
    struct nfs_client   owed;
    uint64_t            now, reported;

    client_init(&owed, "owed");
    rec_init(&rec, false);

    now = nfs_lease_now_ns();
    nfs_recovery_claims_lost(&rec, now - 181ULL * 1000000000ULL);
    CHECK(nfs_lease_now_ns() >= claims_lost_until(&rec));
    CHECK(nfs_recovery_op_check(&rec, &owed, NFS_RECOVERY_OP_LOCK, false, false) ==
          NFS4_OK);
    CHECK(!nfs_recovery_conflict_is_grace(&rec, false));

    reported = now - 100ULL * 1000000000ULL;
    nfs_recovery_claims_lost(&rec, reported);
    CHECK(claims_lost_until(&rec) == reported + 180ULL * 1000000000ULL);
    CHECK(nfs_recovery_op_check(&rec, &owed, NFS_RECOVERY_OP_LOCK, false, false) ==
          NFS4ERR_GRACE);
    CHECK(nfs_recovery_conflict_is_grace(&rec, false));

    /* An older report does not pull the end back. */
    nfs_recovery_claims_lost(&rec, now - 150ULL * 1000000000ULL);
    CHECK(claims_lost_until(&rec) == reported + 180ULL * 1000000000ULL);

    nfs_recovery_free(&rec);
    printf("ok: claims_lost_report_time\n");
} /* test_claims_lost_report_time */

/* With persistence disabled there is never a window: everything is served and
 * a reclaim has nothing to reclaim. */
static void
test_persistence_disabled(void)
{
    struct nfs_recovery rec;
    struct nfs_client   c;
    size_t              i;
    int                 s;

    client_init(&c, "anyone");

    CHECK(nfs_recovery_load(&rec, NULL, 1, 90, 180, false) == 0);
    rec.persistence_disabled = true;

    for (i = 0; i < NUM_OPS; i++) {
        for (s = 0; s < 2; s++) {
            CHECK(nfs_recovery_op_check(&rec, &c, all_ops[i], false, s) == NFS4_OK);
            CHECK(nfs_recovery_op_check(&rec, &c, all_ops[i], true, s) ==
                  NFS4ERR_NO_GRACE);
            CHECK(!nfs_recovery_conflict_is_grace(&rec, s));
        }
    }
    CHECK(!nfs_recovery_in_grace(&rec));

    nfs_recovery_free(&rec);
    printf("ok: persistence_disabled\n");
} /* test_persistence_disabled */

int
main(
    int   argc,
    char *argv[])
{
    (void) argc;
    (void) argv;

    chimera_log_init();

    test_table();
    test_reclaim_checks_unchanged();
    test_loading_acts_as_grace();
    test_conflict_is_grace();
    test_reclaim_window();
    test_reclaim_denied_status();
    test_persistence_disabled();
    test_claims_lost();
    test_claims_lost_report_time();

    return 0;
} /* main */
