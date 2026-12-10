// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/* LD_PRELOAD shim for a real daemon under test: sets the persistent reply
 * cache test hooks (nfs4_drc_test_hooks.h) from the environment, so that
 * production code reads no environment variable for them.
 *
 *   CHIMERA_TEST_DRC_PUT_DELAY_MS   delay before each reply-record KV put
 *   CHIMERA_TEST_DRC_PUT_FAIL       nonzero: do not issue the put
 *
 * Linux only. */

#include <stdatomic.h>
#include <stdlib.h>

#include "server/nfs/nfs4_drc_test_hooks.h"

__attribute__((constructor)) static void
nfs4_drc_hooks_preload_init(void)
{
    const char *v;

    v = getenv("CHIMERA_TEST_DRC_PUT_DELAY_MS");
    if (v && *v) {
        atomic_store(&chimera_nfs4_drc_test_hooks.put_delay_ms,
                     (unsigned int) strtoul(v, NULL, 10));
    }

    v = getenv("CHIMERA_TEST_DRC_PUT_FAIL");
    if (v && *v) {
        atomic_store(&chimera_nfs4_drc_test_hooks.put_fail, atoi(v));
    }
} /* nfs4_drc_hooks_preload_init */
