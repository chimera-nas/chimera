// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * A backend's report that kept claims may have been lost
 * (chimera_vfs_claims_maybe_lost) reaches every listener registered with
 * chimera_vfs_claims_lost_listen, once per report, and none that has
 * unregistered.  A report made before a listener registers is replayed to it,
 * once, at registration.
 */

#include <stdint.h>
#include <stdio.h>
#include <time.h>
#undef NDEBUG
#include <assert.h>

#include "common/platform.h"
#include "vfs/vfs_claim.h"
#include "vfs/sdk/vfs_utils.h"

struct seen {
    int      count;
    uint64_t reported_ns; /* the last report time passed */
};

static void
count_report(
    void    *arg,
    uint64_t reported_ns)
{
    struct seen *s = arg;

    s->count++;
    s->reported_ns = reported_ns;
} /* count_report */

static uint64_t
now_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
    return (uint64_t) ts.tv_sec * 1000000000ULL + (uint64_t) ts.tv_nsec;
} /* now_ns */

int
main(
    int   argc,
    char *argv[])
{
    struct chimera_vfs_claims_lost_cb a, b;
    struct seen                       sa = { 0 }, sb = { 0 };
    uint64_t                          before, first;

    (void) argc;
    (void) argv;

    /* No report yet: a listener is not called at registration. */
    chimera_vfs_claims_lost_listen(&a, count_report, &sa);
    assert(sa.count == 0);
    chimera_vfs_claims_lost_unlisten(&a);

    /* A report with nobody listening reaches the first listener when it
     * registers, once, with the time the report was made. */
    before = now_ns();
    chimera_vfs_claims_maybe_lost();
    first = now_ns();
    assert(first >= before);
    while (now_ns() == first) {
        /* let the coarse clock move, so a replay at "now" would show */
    }
    chimera_vfs_claims_lost_listen(&a, count_report, &sa);
    assert(sa.count == 1);
    assert(sa.reported_ns >= before && sa.reported_ns <= first);
    first = sa.reported_ns;

    chimera_vfs_claims_maybe_lost();
    assert(sa.count == 2 && sa.reported_ns >= first);

    /* A later listener is told at registration too, with the last report's
     * time, and the others are not told again. */
    chimera_vfs_claims_lost_listen(&b, count_report, &sb);
    assert(sa.count == 2 && sb.count == 1);
    assert(sb.reported_ns == sa.reported_ns);

    chimera_vfs_claims_maybe_lost();
    chimera_vfs_claims_maybe_lost();
    assert(sa.count == 4 && sb.count == 3);

    chimera_vfs_claims_lost_unlisten(&a);
    chimera_vfs_claims_maybe_lost();
    assert(sa.count == 4 && sb.count == 4);

    chimera_vfs_claims_lost_unlisten(&b);
    chimera_vfs_claims_maybe_lost();
    assert(sa.count == 4 && sb.count == 4);

    printf("ok: claims_lost listeners\n");
    return 0;
} /* main */
