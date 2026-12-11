// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Unit tests for the NFSv4 client ID allocator: the Type 1 layout and decoder,
 * the locked configuration schema, the closed status set, and the wrapper's
 * completion contract (deferred, exactly once, on the home loop, capped by
 * max_pending, cross-thread hand-back with its retry and abort paths, more
 * than one home loop, shutdown draining admitted requests), the per-status
 * counters, and what reusing a Type 1 grant does.
 */

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/wait.h>

#include "evpl/evpl.h"
#include "clientid_allocator_internal.h"
#include "clientid_format.h"

#define CHECK(cond) do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

static json_t *
cfg_parse(const char *text)
{
    json_error_t err;
    json_t      *j = json_loads(text, 0, &err);

    if (!j) {
        fprintf(stderr, "bad test JSON: %s\n", err.text);
        abort();
    }
    return j;
} /* cfg_parse */

static int
supported(const char *text)
{
    json_t                          *j   = cfg_parse(text);
    struct clientid_allocator_config cfg = { .json = j };
    int                              rc  = clientid_allocator_supported(&cfg);

    json_decref(j);
    return rc;
} /* supported */

static struct clientid_allocator *
create(const char *text)
{
    json_t                          *j   = cfg_parse(text);
    struct clientid_allocator_config cfg = { .json = j };
    struct clientid_allocator       *a   = NULL;

    CHECK(clientid_allocator_create(&cfg, &a) == 0);
    json_decref(j);
    return a;
} /* create */

/* A controllable Type 2 epoch source for tests: *epoch_out is EAGAIN while 0,
 * else whatever the test last set. */
struct test_epoch_state {
    uint64_t next_epoch;
};

static int
test_epoch_source(
    void     *private_data,
    uint64_t *epoch)
{
    struct test_epoch_state *st = private_data;

    if (st->next_epoch == 0) {
        return EAGAIN;
    }
    *epoch = st->next_epoch;
    return 0;
} /* test_epoch_source */

static int
supported_ex(
    const char              *text,
    clientid_epoch_source_fn epoch_source,
    void                    *epoch_source_private)
{
    json_t                          *j   = cfg_parse(text);
    struct clientid_allocator_config cfg = {
        .json                 = j,
        .epoch_source         = epoch_source,
        .epoch_source_private = epoch_source_private,
    };
    int                              rc = clientid_allocator_supported(&cfg);

    json_decref(j);
    return rc;
} /* supported_ex */

static struct clientid_allocator *
create_ex(
    const char              *text,
    clientid_epoch_source_fn epoch_source,
    void                    *epoch_source_private)
{
    json_t                          *j   = cfg_parse(text);
    struct clientid_allocator_config cfg = {
        .json                 = j,
        .epoch_source         = epoch_source,
        .epoch_source_private = epoch_source_private,
    };
    struct clientid_allocator       *a = NULL;

    CHECK(clientid_allocator_create(&cfg, &a) == 0);
    json_decref(j);
    return a;
} /* create_ex */

/* ------------------------------------------------------------------ */

static void
test_layout(void)
{
    struct clientid_decoded d;
    char                    buf[192];

    /* Golden vectors (allocator-private encoder, shared decoder). */
    CHECK(clientid_type1_encode(42, 3, 105, 100) == 0x102a300069000064ULL);
    CHECK(clientid_type1_encode(42, 0, 105, 1) == 0x102a000069000001ULL);
    /* Out-of-range inputs are masked to their field: a Sequence above
     * 0xFFFFFF must not spill into Generation, nor a Node ID into Type. */
    CHECK(clientid_type1_encode(42, 0, 105, 0x1000001u) == 0x102a000069000001ULL);
    CHECK(clientid_type1_encode(42 | 0x400u, 0, 105, 1) == 0x102a000069000001ULL);

    CHECK(clientid_decode(0x102a300069000064ULL, &d) == 0);
    CHECK(d.type == 1 && d.version == 0);
    CHECK(d.payload.type1_v0.node_id == 42 && d.payload.type1_v0.instance == 3 &&
          d.payload.type1_v0.generation == 105 && d.payload.type1_v0.sequence == 100);

    /* Extremes round-trip. */
    CHECK(clientid_decode(clientid_type1_encode(1023, 15, 0xFFFFF, 0xFFFFFF), &d) == 0);
    CHECK(d.payload.type1_v0.node_id == 1023 && d.payload.type1_v0.instance == 15 &&
          d.payload.type1_v0.generation == 0xFFFFF && d.payload.type1_v0.sequence == 0xFFFFFF);

    /* An ID minted by a different Type 1 allocator instance decodes to its
     * own minting fields; nothing depends on the active allocator. */
    CHECK(clientid_decode(clientid_type1_encode(7, 2, 9, 5), &d) == 0);
    CHECK(d.payload.type1_v0.node_id == 7 && d.payload.type1_v0.instance == 2 &&
          d.payload.type1_v0.generation == 9 && d.payload.type1_v0.sequence == 5);

    /* Reserved Type 0, unknown Types, and Type 1 Versions 1..3: ENOTSUP,
     * never a fallback to Type 1 / V0.  Type 2 is implemented (test_layout
     * below), so it is no longer in this ENOTSUP group. */
    CHECK(clientid_decode(0x0000000000000001ULL, &d) == ENOTSUP && d.type == 0);
    CHECK(clientid_decode(0xF000000000000001ULL, &d) == ENOTSUP);
    CHECK(clientid_decode(0x1400000001000001ULL, &d) == ENOTSUP);   /* Ver 1 */
    CHECK(clientid_decode(0x1800000001000001ULL, &d) == ENOTSUP);   /* Ver 2 */
    CHECK(clientid_decode(0x1C00000001000001ULL, &d) == ENOTSUP);   /* Ver 3 */

    /* Type 1 / V0 with Node ID 0, Sequence 0 or Generation 0: EINVAL. */
    CHECK(clientid_decode(clientid_type1_encode(0, 0, 1, 1), &d) == EINVAL);
    CHECK(clientid_decode(clientid_type1_encode(1, 0, 1, 0), &d) == EINVAL);
    CHECK(clientid_decode(clientid_type1_encode(1, 0, 0, 1), &d) == EINVAL);
    /* A pre-allocator ID (node 0x102a, counter 5) decodes as Generation 0,
     * which Type 1 never issues. */
    CHECK(clientid_decode(0x102a000000000005ULL, &d) == EINVAL);

    /* Invalid out. */
    CHECK(clientid_decode(0x102a300069000064ULL, NULL) == EINVAL);

    clientid_format(0x102a000069000001ULL, buf, sizeof(buf));
    CHECK(strstr(buf, "generation 105") != NULL);
} /* test_layout */

static void
test_layout_type2(void)
{
    struct clientid_decoded d;
    char                    buf[192];

    /* Golden vector: node 1, epoch 1, sequence 1. */
    CHECK(clientid_type2_encode(1, 1, 1) == 0x2001000000000101ULL);
    CHECK(clientid_decode(0x2001000000000101ULL, &d) == 0);
    CHECK(d.type == CLIENTID_TYPE_NODE_EPOCH);
    CHECK(d.payload.type2.node == 1 && d.payload.type2.epoch == 1 &&
          d.payload.type2.sequence == 1);

    /* Extremes round-trip. */
    CHECK(clientid_decode(clientid_type2_encode(4095, 0xFFFFFFFFFFull, 255), &d) == 0);
    CHECK(d.payload.type2.node == 4095 && d.payload.type2.epoch == 0xFFFFFFFFFFull &&
          d.payload.type2.sequence == 255);

    /* Out-of-range inputs are masked to their field, like Type 1. */
    CHECK(clientid_type2_encode(4095 | 0x1000u, 1, 1) == clientid_type2_encode(4095, 1, 1));
    CHECK(clientid_type2_encode(1, 1, 255 | 0x100u) == clientid_type2_encode(1, 1, 255));

    /* A value minted by a different Type 2 allocator instance decodes to its
     * own minting fields. */
    CHECK(clientid_decode(clientid_type2_encode(7, 90, 5), &d) == 0);
    CHECK(d.payload.type2.node == 7 && d.payload.type2.epoch == 90 &&
          d.payload.type2.sequence == 5);

    /* Node 0, Epoch 0 or Sequence 0: EINVAL (the design never mints any of
     * these; see clientid_format.h). */
    CHECK(clientid_decode(clientid_type2_encode(0, 1, 1), &d) == EINVAL);
    CHECK(clientid_decode(clientid_type2_encode(1, 0, 1), &d) == EINVAL);
    CHECK(clientid_decode(clientid_type2_encode(1, 1, 0), &d) == EINVAL);
    /* All three zero at once is still just EINVAL, not some other status. */
    CHECK(clientid_decode(clientid_type2_encode(0, 0, 0), &d) == EINVAL);

    clientid_format(clientid_type2_encode(7, 90, 5), buf, sizeof(buf));
    CHECK(strstr(buf, "node 7") != NULL && strstr(buf, "epoch 90") != NULL &&
          strstr(buf, "sequence 5") != NULL);
} /* test_layout_type2 */


static void
test_config(void)
{
    /* Valid. */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":42,\"instance\":0,\"generation\":105}}") == 0);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":42,\"instance\":0,\"generation\":7},"
                    "\"common\":{\"max_pending\":8,"
                    "\"defer_retry_limit\":0,\"defer_retry_backoff_ms\":0}}") == 0);
    /* Type 2 ("node + epoch"), with no epoch_source set (the normal path
     * goes through supported_ex()/create_ex() below, which can supply
     * one): valid with a fixed kwargs "epoch" (test-only), rejected
     * without either. */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                    "{\"node_id\":1,\"epoch\":1}}") == 0);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                    "{\"node_id\":1}}") == EINVAL);
    /* Node 0 and > 4095, Epoch 0 and > 2^40-1: EINVAL. */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                    "{\"node_id\":0,\"epoch\":1}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                    "{\"node_id\":4096,\"epoch\":1}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                    "{\"node_id\":1,\"epoch\":0}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                    "{\"node_id\":1,\"epoch\":1099511627776}}") == EINVAL);  /* 2^40 */
    /* Unknown kwargs key rejected. */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                    "{\"node_id\":1,\"epoch\":1,\"version\":0}}") == EINVAL);

    /* Generation 0 is reserved. */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":42,\"instance\":0,\"generation\":0}}") == EINVAL);
    /* Node ID 0 and > 1023, Instance > 15, Generation > 0xFFFFF. */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":0,\"instance\":0,\"generation\":1}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":1024,\"instance\":0,\"generation\":1}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":1,\"instance\":16,\"generation\":1}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":1,\"instance\":0,\"generation\":1048576}}") == EINVAL);
    /* Missing Generation: no silent default. */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":1,\"instance\":0}}") == EINVAL);

    /* Unknown keys are rejected at every level (a typo must not be ignored). */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":1,\"instance\":0,\"generaton\":5,"
                    "\"generation\":5}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":1,\"instance\":0,\"generation\":1},\"extra\":true}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":1,\"instance\":0,\"generation\":1},\"common\":{\"max_pendng\":3}}") ==
          EINVAL);

    /* Reserved Type 0 is EINVAL; an unimplemented Type, backend, schema or
     * Version is ENOTSUP. */
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":0,\"kwargs\":{}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":15,\"kwargs\":{}}") == ENOTSUP);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":3,\"kwargs\":{}}") == ENOTSUP);
    CHECK(supported("{\"schema\":1,\"backend\":\"etcd\",\"type\":1,\"kwargs\":{}}") == ENOTSUP);
    CHECK(supported("{\"schema\":2,\"backend\":\"local\",\"type\":1,\"kwargs\":{}}") == ENOTSUP);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":1,\"node_id\":1,\"instance\":0,\"generation\":1}}") == ENOTSUP);

    /* Malformed. */
    CHECK(supported("[]") == EINVAL);
    CHECK(supported("{\"backend\":\"local\",\"type\":1,\"kwargs\":{}}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1}") == EINVAL);
    CHECK(supported("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                    "{\"version\":0,\"node_id\":1,\"instance\":0,\"generation\":1},\"common\":{\"max_pending\":0}}") ==
          EINVAL);

    CHECK(clientid_allocator_status_is_transient(EAGAIN));
    CHECK(clientid_allocator_status_is_transient(ENOMEM));
    CHECK(clientid_allocator_status_is_transient(ESHUTDOWN));
    CHECK(!clientid_allocator_status_is_transient(0));
    CHECK(!clientid_allocator_status_is_transient(ENOSPC));
    CHECK(!clientid_allocator_status_is_transient(EIO));
    CHECK(!clientid_allocator_status_is_transient(EINVAL));
} /* test_config */

static void
test_config_type2_epoch_source(void)
{
    struct test_epoch_state st = { .next_epoch = 1 };

    /* epoch_source is only meaningful for Type 2: rejected for Type 1 even
     * though the kwargs are otherwise valid. */
    CHECK(supported_ex("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
                       "{\"version\":0,\"node_id\":1,\"instance\":0,\"generation\":1}}",
                       test_epoch_source, &st) == EINVAL);

    /* Type 2 with an epoch_source and no kwargs "epoch": valid. */
    CHECK(supported_ex("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                       "{\"node_id\":1}}", test_epoch_source, &st) == 0);

    /* Both an epoch_source and a fixed kwargs "epoch": rejected, not a
     * silent precedence rule. */
    CHECK(supported_ex("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
                       "{\"node_id\":1,\"epoch\":1}}", test_epoch_source, &st) == EINVAL);
} /* test_config_type2_epoch_source */

/* ------------------------------------------------------------------ */

struct result {
    int       calls;
    int       status;
    uint64_t  id;
    pthread_t thread;
};

static void
record(
    void    *arg,
    int      status,
    uint64_t id)
{
    struct result *r = arg;

    r->calls++;
    r->status = status;
    r->id     = id;
    r->thread = pthread_self();
} /* record */

/* Run the loop until results r[0..n) have each been called.  (Extra passes
 * with nothing pending would block in epoll, so never spin blindly.) */
static void
spin_until(
    struct evpl   *evpl,
    struct result *r,
    int            n)
{
    for (;;) {
        int done = 1;

        for (int i = 0; i < n; i++) {
            if (!r[i].calls) {
                done = 0;
            }
        }
        if (done) {
            return;
        }
        evpl_continue(evpl);
    }
} /* spin_until */

/* Type 2 ("node + epoch") allocator behaviour through the public async API,
 * the same way test_type1_deferred_and_exhaustion exercises Type 1: EAGAIN
 * while the epoch source is not ready, Sequence advancing without
 * re-reading it, a roll re-reading it, EAGAIN on a non-increasing epoch,
 * recovery once the epoch source advances, exhaustion with a fixed
 * (no-epoch_source) epoch, and uniqueness across many allocations. */
static void
test_type2(struct evpl *evpl)
{
    struct clientid_allocator *a;
    struct test_epoch_state    st   = { .next_epoch = 0 }; /* not ready yet */
    struct result              r[8] = { 0 };
    struct clientid_decoded    d;
    int                        n = 0;

    a = create_ex("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":{\"node_id\":5}}",
                  test_epoch_source, &st);

    /* Epoch source not ready (0): EAGAIN, never an ID with epoch 0. */
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[n]) == 0);
    spin_until(evpl, &r[n], 1);
    CHECK(r[n].status == EAGAIN && r[n].id == 0);
    CHECK(clientid_allocator_status_is_transient(r[n].status));
    n++;

    /* Becomes ready: next mint reads it, Sequence starts at 1. */
    st.next_epoch = 100;
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[n]) == 0);
    spin_until(evpl, &r[n], 1);
    CHECK(r[n].status == 0);
    CHECK(clientid_decode(r[n].id, &d) == 0);
    CHECK(d.payload.type2.node == 5 && d.payload.type2.epoch == 100 &&
          d.payload.type2.sequence == 1);
    n++;

    /* Sequence advances without touching the epoch source again: changing
     * it now (to a value the allocator never reads) must not affect the
     * next ID. */
    st.next_epoch = 999;
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[n]) == 0);
    spin_until(evpl, &r[n], 1);
    CHECK(r[n].status == 0);
    CHECK(clientid_decode(r[n].id, &d) == 0);
    CHECK(d.payload.type2.epoch == 100 && d.payload.type2.sequence == 2);
    n++;
    st.next_epoch = 100;   /* restore before the roll below reads it */

    /* The hook only takes what the Type's encoder can hold: 256 would encode
     * as sequence 0 and 257 as a repeat of 1. */
    CHECK(clientid_allocator_local_set_next_sequence(a, 0) == EINVAL);
    CHECK(clientid_allocator_local_set_next_sequence(a, CLIENTID_T2_SEQUENCE_MAX + 1) == EINVAL);
    CHECK(clientid_allocator_local_set_next_sequence(a, CLIENTID_T2_SEQUENCE_MAX + 2) == EINVAL);

    /* Drive Sequence to its last value (CLIENTID_T2_SEQUENCE_MAX), then roll:
     * the roll reads the epoch source again, and a non-increasing epoch
     * there is EAGAIN, never a fallback to the stale epoch. */
    CHECK(clientid_allocator_local_set_next_sequence(a, CLIENTID_T2_SEQUENCE_MAX) == 0);
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[n]) == 0);
    spin_until(evpl, &r[n], 1);
    CHECK(r[n].status == 0);
    CHECK(clientid_decode(r[n].id, &d) == 0);
    CHECK(d.payload.type2.epoch == 100 && d.payload.type2.sequence == CLIENTID_T2_SEQUENCE_MAX);
    n++;

    /* st.next_epoch is 100, equal to the epoch the allocator already used:
     * not strictly greater, so the roll must get EAGAIN, not reuse it. */
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[n]) == 0);
    spin_until(evpl, &r[n], 1);
    CHECK(r[n].status == EAGAIN && r[n].id == 0);
    n++;
    /* Retrying still gets EAGAIN: it is not a one-shot failure. */
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[n]) == 0);
    spin_until(evpl, &r[n], 1);
    CHECK(r[n].status == EAGAIN && r[n].id == 0);
    n++;

    /* Roll succeeds once the epoch source actually advances; Sequence
     * restarts at 1. */
    st.next_epoch = 1000;
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[n]) == 0);
    spin_until(evpl, &r[n], 1);
    CHECK(r[n].status == 0);
    CHECK(clientid_decode(r[n].id, &d) == 0);
    CHECK(d.payload.type2.epoch == 1000 && d.payload.type2.sequence == 1);
    n++;

    CHECK(n <= (int) (sizeof(r) / sizeof(r[0])));
    clientid_allocator_destroy(a);

    /* Fixed test epoch (no epoch_source): usable once; Sequence exhaustion
     * is then permanent, like Type 1's never-advanced Generation. */
    a = create("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":"
               "{\"node_id\":1,\"epoch\":42}}");
    {
        struct result r2[3] = { 0 };

        /* First mint establishes the fixed epoch (42); only now does
         * jumping Sequence to its last value make sense. */
        CHECK(clientid_allocator_allocate_async(a, evpl, record, &r2[0]) == 0);
        spin_until(evpl, &r2[0], 1);
        CHECK(r2[0].status == 0);
        CHECK(clientid_decode(r2[0].id, &d) == 0 && d.payload.type2.epoch == 42 &&
              d.payload.type2.sequence == 1);

        CHECK(clientid_allocator_local_set_next_sequence(a, CLIENTID_T2_SEQUENCE_MAX) == 0);
        CHECK(clientid_allocator_allocate_async(a, evpl, record, &r2[1]) == 0);
        spin_until(evpl, &r2[1], 1);
        CHECK(r2[1].status == 0);
        CHECK(clientid_decode(r2[1].id, &d) == 0 && d.payload.type2.epoch == 42 &&
              d.payload.type2.sequence == CLIENTID_T2_SEQUENCE_MAX);

        CHECK(clientid_allocator_allocate_async(a, evpl, record, &r2[2]) == 0);
        spin_until(evpl, &r2[2], 1);
        CHECK(r2[2].status == ENOSPC && r2[2].id == 0);   /* nothing to roll to */
        CHECK(!clientid_allocator_status_is_transient(r2[2].status));
    }
    clientid_allocator_destroy(a);

    /* Many allocations within and across epochs are all unique. */
    st.next_epoch = 1;
    a             = create_ex("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":{\"node_id\":9}}",
                              test_epoch_source, &st);
    {
        enum { N = 4096 };   /* several full Sequence windows */
        uint64_t      ids[N];
        struct result rr = { 0 };

        for (int i = 0; i < N; i++) {
            rr.calls = 0;
            CHECK(clientid_allocator_allocate_async(a, evpl, record, &rr) == 0);
            spin_until(evpl, &rr, 1);
            if (rr.status == EAGAIN) {
                /* Roll needed: this test's epoch source always advances. */
                st.next_epoch++;
                rr.calls = 0;
                CHECK(clientid_allocator_allocate_async(a, evpl, record, &rr) == 0);
                spin_until(evpl, &rr, 1);
            }
            CHECK(rr.status == 0);
            ids[i] = rr.id;
        }
        for (int i = 0; i < N; i++) {
            for (int j = i + 1; j < N; j++) {
                CHECK(ids[i] != ids[j]);
            }
        }
    }
    clientid_allocator_destroy(a);
} /* test_type2 */


/* A Type 2 epoch source that can fail with any status or hand back any
 * value, for the cases the well-behaved test_epoch_source cannot produce. */
struct faulty_epoch_state {
    int      rc;
    uint64_t epoch;
};

static int
faulty_epoch_source(
    void     *private_data,
    uint64_t *epoch)
{
    struct faulty_epoch_state *st = private_data;

    *epoch = st->epoch;
    return st->rc;
} /* faulty_epoch_source */

static void
mint_one(
    struct clientid_allocator *a,
    struct evpl               *evpl,
    struct result             *r)
{
    r->calls  = 0;
    r->status = -1;
    r->id     = 0;
    CHECK(clientid_allocator_allocate_async(a, evpl, record, r) == 0);
    spin_until(evpl, r, 1);
} /* mint_one */

/* Type 2 with an epoch source that misbehaves: it fails with something other
 * than EAGAIN, it goes backwards, it reports a value that does not fit the
 * 40-bit field.  In every case no ID is minted from a bad epoch, and the
 * allocator recovers on its own once the source is sane again. */
static void
test_type2_source_faults(struct evpl *evpl)
{
    struct faulty_epoch_state  st = { .rc = EIO, .epoch = 0 };
    struct clientid_allocator *a;
    struct clientid_decoded    d;
    struct result              r = { 0 };

    a = create_ex("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":{\"node_id\":3}}",
                  faulty_epoch_source, &st);

    /* A source that fails with anything but EAGAIN is broken: permanent, so
     * the mount fails instead of retrying for ever. */
    mint_one(a, evpl, &r);
    CHECK(r.status == EIO && r.id == 0);
    CHECK(!clientid_allocator_status_is_transient(r.status));
    st.rc = ENOMEM;
    mint_one(a, evpl, &r);
    CHECK(r.status == EIO && r.id == 0);

    /* EAGAIN is "not ready yet": transient. */
    st.rc = EAGAIN;
    mint_one(a, evpl, &r);
    CHECK(r.status == EAGAIN && r.id == 0);
    CHECK(clientid_allocator_status_is_transient(r.status));

    /* Success with epoch 0 breaks the contract: permanent too. */
    st.rc    = 0;
    st.epoch = 0;
    mint_one(a, evpl, &r);
    CHECK(r.status == EIO && r.id == 0);

    /* An epoch that does not fit 40 bits is never truncated into an ID
    * (the encoder would alias it onto an unrelated, smaller epoch). */
    st.epoch = CLIENTID_T2_EPOCH_MAX + 1;
    mint_one(a, evpl, &r);
    CHECK(r.status == ENOSPC && r.id == 0);
    st.epoch = ~0ULL;
    mint_one(a, evpl, &r);
    CHECK(r.status == ENOSPC && r.id == 0);

    /* The largest valid epoch is accepted. */
    st.epoch = CLIENTID_T2_EPOCH_MAX;
    mint_one(a, evpl, &r);
    CHECK(r.status == 0);
    CHECK(clientid_decode(r.id, &d) == 0 && d.payload.type2.epoch == CLIENTID_T2_EPOCH_MAX &&
          d.payload.type2.sequence == 1);

    /* Sequence 255 of the largest epoch is the last ID there will ever be: no
     * newer epoch fits, so what follows is ENOSPC, not an EAGAIN loop,
     * whether the source repeats the epoch, is not ready or has failed. */
    CHECK(clientid_allocator_local_set_next_sequence(a, CLIENTID_T2_SEQUENCE_MAX) == 0);
    mint_one(a, evpl, &r);
    CHECK(r.status == 0);
    CHECK(clientid_decode(r.id, &d) == 0 && d.payload.type2.epoch == CLIENTID_T2_EPOCH_MAX &&
          d.payload.type2.sequence == CLIENTID_T2_SEQUENCE_MAX);
    mint_one(a, evpl, &r);
    CHECK(r.status == ENOSPC && r.id == 0);
    CHECK(!clientid_allocator_status_is_transient(r.status));
    st.rc = EAGAIN;
    mint_one(a, evpl, &r);
    CHECK(r.status == ENOSPC && r.id == 0);
    st.rc = EIO;
    mint_one(a, evpl, &r);
    CHECK(r.status == ENOSPC && r.id == 0);
    st.rc = 0;
    clientid_allocator_destroy(a);

    /* Going backwards across a roll: EAGAIN each time, never an ID from the
    * older epoch, and a normal mint resumes when it passes the last one. */
    st.epoch = 500;
    a        = create_ex("{\"schema\":1,\"backend\":\"local\",\"type\":2,\"kwargs\":{\"node_id\":3}}",
                         faulty_epoch_source, &st);
    mint_one(a, evpl, &r);
    CHECK(r.status == 0);
    CHECK(clientid_decode(r.id, &d) == 0 && d.payload.type2.epoch == 500);

    CHECK(clientid_allocator_local_set_next_sequence(a, CLIENTID_T2_SEQUENCE_MAX) == 0);
    mint_one(a, evpl, &r);                      /* last Sequence of epoch 500 */
    CHECK(r.status == 0);
    CHECK(clientid_decode(r.id, &d) == 0 && d.payload.type2.epoch == 500 &&
          d.payload.type2.sequence == CLIENTID_T2_SEQUENCE_MAX);

    st.epoch = 400;                             /* strictly backwards */
    mint_one(a, evpl, &r);
    CHECK(r.status == EAGAIN && r.id == 0);
    mint_one(a, evpl, &r);
    CHECK(r.status == EAGAIN && r.id == 0);
    st.epoch = 500;                             /* level with the last: still no */
    mint_one(a, evpl, &r);
    CHECK(r.status == EAGAIN && r.id == 0);
    st.epoch = 501;                             /* ahead of it: recovered */
    mint_one(a, evpl, &r);
    CHECK(r.status == 0);
    CHECK(clientid_decode(r.id, &d) == 0 && d.payload.type2.epoch == 501 &&
          d.payload.type2.sequence == 1);
    clientid_allocator_destroy(a);
} /* test_type2_source_faults */

static void
test_type1_deferred_and_exhaustion(struct evpl *evpl)
{
    struct clientid_allocator      *a;
    struct clientid_allocator_stats st;
    struct result                   r[3] = { 0 };
    struct clientid_decoded         d;

    a = create("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":42,\"instance\":0,\"generation\":105}}");

    /* Never inline: nothing has run when allocate_async returns. */
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[0]) == 0);
    CHECK(r[0].calls == 0);
    spin_until(evpl, &r[0], 1);
    CHECK(r[0].calls == 1 && r[0].status == 0);
    CHECK(r[0].id == 0x102a000069000001ULL);   /* first ID of the incarnation */

    /* Exhaustion: the last Sequence is issued once, then ENOSPC; Generation
     * never changes. */
    /* The hook refuses values the encoder could not hold. */
    CHECK(clientid_allocator_local_set_next_sequence(a, 0) == EINVAL);
    CHECK(clientid_allocator_local_set_next_sequence(a, CLIENTID_T1_SEQUENCE_MAX + 1) == EINVAL);
    CHECK(clientid_allocator_local_set_next_sequence(a, CLIENTID_T1_SEQUENCE_MAX) == 0);
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[1]) == 0);
    spin_until(evpl, &r[1], 1);
    /* Exactly once: further passes did not call the first one again. */
    CHECK(r[0].calls == 1);
    CHECK(r[1].calls == 1 && r[1].status == 0);
    CHECK(clientid_decode(r[1].id, &d) == 0);
    CHECK(d.payload.type1_v0.generation == 105 &&
          d.payload.type1_v0.sequence == CLIENTID_T1_SEQUENCE_MAX);

    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[2]) == 0);
    spin_until(evpl, &r[2], 1);
    CHECK(r[2].calls == 1 && r[2].status == ENOSPC && r[2].id == 0);
    CHECK(!clientid_allocator_status_is_transient(r[2].status));

    clientid_allocator_get_stats(a, &st);
    CHECK(st.issued == 2 && st.failed == 1 && st.pending == 0 && st.remaining == 0);
    CHECK(st.failed_by_status[CLIENTID_STATUS_ENOSPC] == 1);
    CHECK(st.failed_by_status[CLIENTID_STATUS_EIO] == 0);

    clientid_allocator_destroy(a);
} /* test_type1_deferred_and_exhaustion */

static void
test_max_pending(struct evpl *evpl)
{
    struct clientid_allocator *a;
    struct result              r[4] = { 0 };

    a = create("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":42,\"instance\":0,\"generation\":7},"
               "\"common\":{\"max_pending\":2}}");

    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[0]) == 0);
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[1]) == 0);
    /* Third while two are pending: back-pressure, no callback. */
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[2]) == EAGAIN);
    CHECK(clientid_allocator_status_is_transient(EAGAIN));
    spin_until(evpl, r, 2);
    CHECK(r[0].calls == 1 && r[1].calls == 1 && r[2].calls == 0);
    CHECK(r[0].id == clientid_type1_encode(42, 0, 7, 1));
    CHECK(r[1].id == clientid_type1_encode(42, 0, 7, 2));

    /* Room again. */
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[3]) == 0);
    spin_until(evpl, &r[3], 1);
    CHECK(r[3].calls == 1 && r[3].status == 0);

    CHECK(clientid_allocator_allocate_async(a, NULL, record, &r[3]) == EINVAL);

    {
        struct clientid_allocator_stats st;

        clientid_allocator_get_stats(a, &st);
        CHECK(st.rejected[CLIENTID_STATUS_EAGAIN] == 1);
        CHECK(st.rejected[CLIENTID_STATUS_EINVAL] == 1);
        CHECK(st.issued == 3 && st.failed == 0 && st.pending == 0);
    }

    /* After shutdown nothing new is admitted, and it is counted. */
    clientid_allocator_shutdown(a);
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[3]) == ESHUTDOWN);
    {
        struct clientid_allocator_stats st;

        clientid_allocator_get_stats(a, &st);
        CHECK(st.rejected[CLIENTID_STATUS_ESHUTDOWN] == 1);
    }
    clientid_allocator_destroy(a);
} /* test_max_pending */

/* Reusing a Type 1 grant reproduces IDs: the allocator cannot verify that a
 * grant is fresh, so a supervisor that restarts a server with the same
 * (Node ID, Instance, Generation) gets the same IDs again.  A fresh
 * Generation does not. */
static void
test_reused_grant_repeats_ids(struct evpl *evpl)
{
    struct clientid_allocator *a;
    struct result              r[3] = { 0 };

    a = create("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":5,\"instance\":1,\"generation\":77}}");
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[0]) == 0);
    spin_until(evpl, &r[0], 1);
    clientid_allocator_destroy(a);

    /* "Restart" with the same grant: the first ID repeats. */
    a = create("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":5,\"instance\":1,\"generation\":77}}");
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[1]) == 0);
    spin_until(evpl, &r[1], 1);
    clientid_allocator_destroy(a);
    CHECK(r[0].status == 0 && r[1].status == 0 && r[0].id == r[1].id);

    /* With a fresh Generation, as the supervisor contract requires: distinct. */
    a = create("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":5,\"instance\":1,\"generation\":78}}");
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[2]) == 0);
    spin_until(evpl, &r[2], 1);
    clientid_allocator_destroy(a);
    CHECK(r[2].status == 0 && r[2].id != r[0].id);
} /* test_reused_grant_repeats_ids */

/* Two home loops on two threads share one allocator: every ID is unique and
 * each callback runs on the thread that owns its home loop.  A call naming
 * the other thread's loop is a caller bug (EINVAL, no callback). */
#define MULTI_PER_LOOP 300

/* A minimal barrier (POSIX barriers are optional, and macOS lacks them). */
struct test_barrier {
    pthread_mutex_t lock;
    pthread_cond_t  cond;
    int             parties;
    int             arrived;
    unsigned        round;
};

static void
test_barrier_init(
    struct test_barrier *b,
    int                  parties)
{
    pthread_mutex_init(&b->lock, NULL);
    pthread_cond_init(&b->cond, NULL);
    b->parties = parties;
    b->arrived = 0;
    b->round   = 0;
} /* test_barrier_init */

static void
test_barrier_wait(struct test_barrier *b)
{
    unsigned round;

    pthread_mutex_lock(&b->lock);
    round = b->round;
    if (++b->arrived == b->parties) {
        b->arrived = 0;
        b->round++;
        pthread_cond_broadcast(&b->cond);
    } else {
        while (round == b->round) {
            pthread_cond_wait(&b->cond, &b->lock);
        }
    }
    pthread_mutex_unlock(&b->lock);
} /* test_barrier_wait */

static void
test_barrier_destroy(struct test_barrier *b)
{
    pthread_cond_destroy(&b->cond);
    pthread_mutex_destroy(&b->lock);
} /* test_barrier_destroy */

struct multi_loop {
    struct clientid_allocator *a;
    struct evpl               *evpl;
    struct result              r[MULTI_PER_LOOP];
    pthread_t                  self;
    struct test_barrier       *ready;
    struct test_barrier       *done;
};

static void *
multi_loop_thread(void *arg)
{
    struct multi_loop *m = arg;

    m->self = pthread_self();
    m->evpl = evpl_create(NULL);
    test_barrier_wait(m->ready);
    for (int i = 0; i < MULTI_PER_LOOP; i++) {
        CHECK(clientid_allocator_allocate_async(m->a, m->evpl, record, &m->r[i]) == 0);
    }
    spin_until(m->evpl, m->r, MULTI_PER_LOOP);
    /* Wait until the other thread has finished too (and has tried this
     * loop from its own thread), then retire this loop on its own thread. */
    test_barrier_wait(m->done);
    clientid_allocator_detach(m->a, m->evpl);
    evpl_destroy(m->evpl);
    return NULL;
} /* multi_loop_thread */

static void
test_multi_loop(const char *backend)
{
    char                       cfg[512];
    struct multi_loop          m[2];
    struct test_barrier        ready, done;
    struct clientid_allocator *a;
    uint64_t                  *ids;
    int                        n = 0;

    snprintf(cfg, sizeof(cfg),
             "{\"schema\":1,\"backend\":\"%s\",\"type\":1,\"kwargs\":"
             "{\"version\":0,\"node_id\":11,\"instance\":2,\"generation\":33%s},"
             "\"common\":{\"max_pending\":4096}}",
             backend, strcmp(backend, "test") == 0 ? ",\"delay_us\":0" : "");
    a = create(cfg);

    test_barrier_init(&ready, 3);
    test_barrier_init(&done, 3);
    memset(m, 0, sizeof(m));
    for (int t = 0; t < 2; t++) {
        pthread_t th;

        m[t].a     = a;
        m[t].ready = &ready;
        m[t].done  = &done;
        CHECK(pthread_create(&th, NULL, multi_loop_thread, &m[t]) == 0);
        m[t].self = th;
    }
    test_barrier_wait(&ready);
    test_barrier_wait(&done);

    ids = calloc(2 * MULTI_PER_LOOP, sizeof(*ids));
    for (int t = 0; t < 2; t++) {
        for (int i = 0; i < MULTI_PER_LOOP; i++) {
            CHECK(m[t].r[i].calls == 1 && m[t].r[i].status == 0);
            CHECK(pthread_equal(m[t].r[i].thread, m[t].self));
            ids[n++] = m[t].r[i].id;
        }
    }
    for (int i = 0; i < n; i++) {
        for (int j = i + 1; j < n; j++) {
            CHECK(ids[i] != ids[j]);
        }
    }
    free(ids);

    for (int t = 0; t < 2; t++) {
        pthread_join(m[t].self, NULL);
    }
    test_barrier_destroy(&ready);
    test_barrier_destroy(&done);

    {
        struct clientid_allocator_stats st;

        clientid_allocator_get_stats(a, &st);
        CHECK(st.issued == 2 * MULTI_PER_LOOP && st.pending == 0);
    }
    clientid_allocator_destroy(a);
} /* test_multi_loop */

/* allocate_async for a known home loop from a thread that does not own it is
 * a caller bug: EINVAL, counted, no callback. */
struct wrong_loop {
    struct clientid_allocator *a;
    struct evpl               *evpl;
    struct result              r;
    int                        rc;
};

static void *
wrong_loop_thread(void *arg)
{
    struct wrong_loop *w = arg;

    w->rc = clientid_allocator_allocate_async(w->a, w->evpl, record, &w->r);
    return NULL;
} /* wrong_loop_thread */

static void
test_wrong_loop(struct evpl *evpl)
{
    struct clientid_allocator      *a;
    struct result                   r = { 0 };
    struct wrong_loop               w;
    struct clientid_allocator_stats st;
    pthread_t                       th;

    a = create("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":12,\"instance\":0,\"generation\":1}}");
    /* Make `evpl` a known home loop of this thread. */
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r) == 0);
    spin_until(evpl, &r, 1);

    memset(&w, 0, sizeof(w));
    w.a    = a;
    w.evpl = evpl;
    CHECK(pthread_create(&th, NULL, wrong_loop_thread, &w) == 0);
    pthread_join(th, NULL);
    CHECK(w.rc == EINVAL && w.r.calls == 0);

    clientid_allocator_get_stats(a, &st);
    CHECK(st.rejected[CLIENTID_STATUS_EINVAL] == 1 && st.pending == 0);
    clientid_allocator_destroy(a);
} /* test_wrong_loop */

static void
test_many_one_deferral(struct evpl *evpl)
{
    /* 2000 completions on one loop in one pass: far more than libevpl's 256
     * deferral slots, which per-request deferrals would overflow. */
    enum { N = 2000 };
    struct clientid_allocator *a;
    struct result             *r    = calloc(N, sizeof(*r));
    uint64_t                   prev = 0;

    a = create("{\"schema\":1,\"backend\":\"local\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":7,\"instance\":0,\"generation\":9},"
               "\"common\":{\"max_pending\":4096}}");
    for (int i = 0; i < N; i++) {
        CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[i]) == 0);
    }
    spin_until(evpl, r, N);
    for (int i = 0; i < N; i++) {
        CHECK(r[i].calls == 1 && r[i].status == 0);
        CHECK(r[i].id > prev);   /* unique and increasing */
        prev = r[i].id;
    }
    clientid_allocator_destroy(a);
    free(r);
} /* test_many_one_deferral */

#ifdef CHIMERA_CLIENTID_TEST_BACKEND
static void
test_cross_thread(struct evpl *evpl)
{
    struct clientid_allocator *a;
    struct result              r[2] = { 0 };
    struct timespec            start, now;

    a = create("{\"schema\":1,\"backend\":\"test\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":3,\"instance\":0,\"generation\":5,"
               "\"delay_us\":20000}}");

    clock_gettime(CLOCK_MONOTONIC, &start);
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[0]) == 0);
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[1]) == 0);
    CHECK(r[0].calls == 0 && r[1].calls == 0);

    for (;;) {
        evpl_continue(evpl);
        if (r[0].calls && r[1].calls) {
            break;
        }
        clock_gettime(CLOCK_MONOTONIC, &now);
        CHECK(now.tv_sec - start.tv_sec < 10);
    }
    CHECK(r[0].status == 0 && r[0].id == clientid_type1_encode(3, 0, 5, 1));
    CHECK(r[1].status == 0 && r[1].id == clientid_type1_encode(3, 0, 5, 2));

    clientid_allocator_destroy(a);
} /* test_cross_thread */

/* A backend that reports success without a valid ID (here 0, the registry's
 * "no candidate") is reported to the caller as EIO and counted as a failed
 * EIO, never handed on as an ID. */
static void
test_zero_id_is_eio(struct evpl *evpl)
{
    struct clientid_allocator      *a;
    struct clientid_allocator_stats st;
    struct result                   r = { 0 };

    a = create("{\"schema\":1,\"backend\":\"test\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":3,\"instance\":0,\"generation\":6,"
               "\"delay_us\":0,\"zero_id\":true}}");
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r) == 0);
    spin_until(evpl, &r, 1);
    CHECK(r.calls == 1 && r.status == EIO && r.id == 0);
    clientid_allocator_get_stats(a, &st);
    CHECK(st.issued == 0 && st.failed == 1 &&
          st.failed_by_status[CLIENTID_STATUS_EIO] == 1);
    clientid_allocator_destroy(a);
} /* test_zero_id_is_eio */

/* Fault injection after acceptance: the first hand-back signals fail.  Within
 * the retry limit the result is still delivered, exactly once. */
static void
test_cross_thread_retry(struct evpl *evpl)
{
    struct clientid_allocator *a;
    struct result              r[2] = { 0 };

    a = create("{\"schema\":1,\"backend\":\"test\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":3,\"instance\":1,\"generation\":5,"
               "\"delay_us\":1000},"
               "\"common\":{\"defer_retry_limit\":5,\"defer_retry_backoff_ms\":1}}");
    clientid_allocator_test_fail_signals(a, 4, EAGAIN);

    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[0]) == 0);
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[1]) == 0);
    spin_until(evpl, r, 2);
    CHECK(r[0].calls == 1 && r[0].status == 0);
    CHECK(r[1].calls == 1 && r[1].status == 0);
    CHECK(r[0].id != r[1].id);
    /* Every injected failure was hit (and retried). */
    CHECK(clientid_allocator_test_fail_signals(a, 0, 0) == 0);

    clientid_allocator_destroy(a);
} /* test_cross_thread_retry */

/* Fault injection after acceptance, past the retry limit: the callback is
 * owed and cannot be dropped or run inline, so the process aborts (checked in
 * a child process). */
static void
test_cross_thread_abort(void)
{
    char    logpath[] = "/tmp/test_clientid_abort_XXXXXX";
    int     logfd     = mkstemp(logpath);
    pid_t   pid;
    int     wstatus;
    char    buf[8192];
    ssize_t len;

    CHECK(logfd >= 0);
    fflush(stdout);
    fflush(stderr);
    pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        struct evpl               *evpl;

        dup2(logfd, STDOUT_FILENO);
        dup2(logfd, STDERR_FILENO);
        evpl = evpl_create(NULL);
        struct clientid_allocator *a;
        struct result              r = { 0 };

        a = create("{\"schema\":1,\"backend\":\"test\",\"type\":1,\"kwargs\":"
                   "{\"version\":0,\"node_id\":3,\"instance\":2,\"generation\":5,"
                   "\"delay_us\":0},"
                   "\"common\":{\"defer_retry_limit\":2,\"defer_retry_backoff_ms\":0}}");
        clientid_allocator_test_fail_signals(a, 1000, EAGAIN);
        CHECK(clientid_allocator_allocate_async(a, evpl, record, &r) == 0);
        /* The worker aborts the process; never return normally. */
        sleep(20);
        _exit(0);
    }

    CHECK(waitpid(pid, &wstatus, 0) == pid);
    CHECK(WIFSIGNALED(wstatus) && WTERMSIG(wstatus) == SIGABRT);

    /* It was the wrapper's abort, not a failed CHECK or a sanitizer report
     * (both of which write to stderr unbuffered; the wrapper's own message
     * goes through the buffered log, which an abort in a forked child does
     * not flush). */
    len = pread(logfd, buf, sizeof(buf) - 1, 0);
    CHECK(len >= 0);
    buf[len] = '\0';
    if (strstr(buf, "CHECK failed") || strstr(buf, "AddressSanitizer")) {
        fprintf(stderr, "unexpected child output:\n%s\n", buf);
        CHECK(0);
    }
    close(logfd);
    unlink(logpath);
} /* test_cross_thread_abort */

/* Shutdown: stop admissions, then detach drains every request admitted on the
 * loop before it returns, so a slow cross-thread backend never finds its
 * doorbell retired; destroy then tears down cleanly. */
static void
test_shutdown_drains(void)
{
    struct evpl                    *evpl = evpl_create(NULL);
    struct clientid_allocator      *a;
    struct result                   r[4] = { 0 };
    struct clientid_allocator_stats st;

    a = create("{\"schema\":1,\"backend\":\"test\",\"type\":1,\"kwargs\":"
               "{\"version\":0,\"node_id\":3,\"instance\":3,\"generation\":5,"
               "\"delay_us\":50000}}");
    for (int i = 0; i < 3; i++) {
        CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[i]) == 0);
    }

    clientid_allocator_shutdown(a);
    CHECK(clientid_allocator_allocate_async(a, evpl, record, &r[3]) == ESHUTDOWN);
    CHECK(r[0].calls == 0 && r[1].calls == 0 && r[2].calls == 0);

    clientid_allocator_detach(a, evpl);
    for (int i = 0; i < 3; i++) {
        CHECK(r[i].calls == 1 && r[i].status == 0);
    }
    CHECK(r[3].calls == 0);

    clientid_allocator_get_stats(a, &st);
    CHECK(st.pending == 0 && st.issued == 3);

    /* The loop can now go before the allocator (as an NFS thread does). */
    evpl_destroy(evpl);
    clientid_allocator_destroy(a);
} /* test_shutdown_drains */
#endif /* ifdef CHIMERA_CLIENTID_TEST_BACKEND */

int
main(void)
{
    struct evpl *evpl;

    test_layout();
    test_layout_type2();
    test_config();
    test_config_type2_epoch_source();

    evpl = evpl_create(NULL);
    test_type1_deferred_and_exhaustion(evpl);
    test_type2(evpl);
    test_type2_source_faults(evpl);
    test_max_pending(evpl);
    test_many_one_deferral(evpl);
    test_reused_grant_repeats_ids(evpl);
    test_wrong_loop(evpl);
#ifdef CHIMERA_CLIENTID_TEST_BACKEND
    test_cross_thread(evpl);
    test_cross_thread_retry(evpl);
    test_zero_id_is_eio(evpl);
#endif /* ifdef CHIMERA_CLIENTID_TEST_BACKEND */
    evpl_destroy(evpl);

    test_multi_loop("local");
#ifdef CHIMERA_CLIENTID_TEST_BACKEND
    test_multi_loop("test");
    test_shutdown_drains();
    test_cross_thread_abort();
#endif /* ifdef CHIMERA_CLIENTID_TEST_BACKEND */

    printf("test_clientid_allocator: all checks passed\n");
    return 0;
} /* main */
