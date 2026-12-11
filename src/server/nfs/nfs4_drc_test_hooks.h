// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/* nfs4_drc_test_hooks.h -- test-only seam into the persistent NFSv4.1 reply
 * cache write; all zero, and never set, in production.
 *
 * It widens the window between a cachethis reply being built and its KV record
 * being durable, so that a test can reach it deterministically.  Both fields
 * are read once, relaxed, in nfs4_drc_persist_reply:
 *
 *   put_delay_ms  nonzero: the KV put is not issued until that many
 *                 milliseconds later, from a timer on the calling thread's
 *                 event loop.  Server shutdown drops a pending put unissued.
 *   put_fail      nonzero: the put is not issued at all and the record is
 *                 discarded, as if the store had refused it.
 *
 * (hold_deadline_ms and hold_decline are read in nfs4_session.c, not there.)
 *
 * An in-process test sets the fields directly.  A real daemon gets them from
 * the LD_PRELOAD shim in tests/nfs4_drc_hooks_preload.c; production code reads
 * no environment variable and no configuration key for them. */

#include <stdatomic.h>
#include "nfs.h"

struct chimera_nfs4_drc_test_hooks {
    atomic_uint put_delay_ms; /* delay before the reply-record put is issued */
    atomic_int  put_fail;     /* 1: do not issue the put, report a failure   */
    /* Nonzero: the persistent-session reply hold waits this many milliseconds
     * for the put instead of NFS4_DRC_PERSIST_DEADLINE_MS.  Read where the hold
     * arms its deadline timer (nfs4_session.c). */
    atomic_uint hold_deadline_ms;
    /* Nonzero: nfs4_replay_hold_reply declines the hold after the dispatcher has
     * encoded the reply, so the dispatcher's own send runs.  1: as if the
     * session had stopped caching since the dispatcher looked (the stored bytes
     * are taken back out); 2: as if the reply could not be stored (a cap
     * crossed by another thread, an allocation failure). */
    atomic_uint hold_decline;
};

/* CHIMERA_NFS_DATA, not SYMBOL_EXPORT: MSVC users must dllimport data. */
extern CHIMERA_NFS_DATA struct chimera_nfs4_drc_test_hooks chimera_nfs4_drc_test_hooks;
