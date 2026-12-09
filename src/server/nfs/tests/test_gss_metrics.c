// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/* The Kerberos context table series: the gauge follows the live count, and
 * each counter adds only the change since the previous snapshot. */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "nfs_gss_metrics.h"

#define CHECK(cond) \
        do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
        } while (0)

int
main(void)
{
    struct prometheus_metrics *metrics = prometheus_metrics_create(NULL, NULL, 0);
    struct nfs_gss_metrics     gm;
    struct evpl_rpc2_gss_stats s;

    memset(&gm, 0, sizeof(gm));
    nfs_gss_metrics_init(metrics, &gm);

    CHECK(gm.contexts->value == 0);
    for (int i = 0; i < NFS_GSS_EVENT_COUNT; i++) {
        CHECK(gm.events[i]->value == 0);
    }

    s = (struct evpl_rpc2_gss_stats) {
        .live            = 5, .reaped_expired = 2, .reaped_idle = 3, .evicted = 1, .refused = 4,
        .replies_dropped = 6
    };
    nfs_gss_metrics_apply(&gm, &s);
    CHECK(gm.contexts->value == 5);
    CHECK(gm.events[0]->value == 2);
    CHECK(gm.events[1]->value == 3);
    CHECK(gm.events[2]->value == 1);
    CHECK(gm.events[3]->value == 4);
    CHECK(gm.events[4]->value == 6);

    /* The live count may fall; the counters add only the difference. */
    s = (struct evpl_rpc2_gss_stats) {
        .live            = 1, .reaped_expired = 2, .reaped_idle = 9, .evicted = 1, .refused = 4,
        .replies_dropped = 8
    };
    nfs_gss_metrics_apply(&gm, &s);
    CHECK(gm.contexts->value == 1);
    CHECK(gm.events[0]->value == 2);
    CHECK(gm.events[1]->value == 9);
    CHECK(gm.events[2]->value == 1);
    CHECK(gm.events[3]->value == 4);
    CHECK(gm.events[4]->value == 8);

    /* The real source, with nothing established. */
    nfs_gss_metrics_refresh(&gm);
    CHECK(gm.contexts->value == 0);

    nfs_gss_metrics_destroy(metrics, &gm);
    prometheus_metrics_destroy(metrics);
    return 0;
} /* main */
