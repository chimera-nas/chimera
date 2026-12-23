// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/* nfs4_assoc_test_gate.h -- test-only seams into the connection-session
 * association registry and the callback send path.
 *
 * Compiled in only where the tests are (CHIMERA_NFS4_ASSOC_TEST_SEAMS, set by
 * the build unless DISABLE_TESTS), so a production build has neither the
 * symbol nor the checks; there NFS4_ASSOC_TEST_HOLD() is 0 and the hooks are
 * not called.
 *
 * hold    While nonzero, the threads leave the queued removals of retired
 *         sessions' associations (nfs4_session_assoc_detach_all) unrun, so an
 *         in-process test can close the connections first and check that each
 *         connection's disconnect walk takes its own removal off the queue.
 *         Clearing it lets the next doorbell on each thread run what is left.
 *
 * window  Called in nfs4_assoc_conn_remove between the unlink of a session's
 *         last back channel and the re-check before the `lost` call.
 *
 * route   Called around the two halves of a 4.1 recall's routing:
 *         NFS4_ASSOC_TEST_ENQUEUED once the recall has picked the thread to
 *         send from (the owner of the selected connection, `conn`) and before
 *         it is queued there, and NFS4_ASSOC_TEST_SELECTED in nfs4_cb_route
 *         right after a selection, before it is checked and used;
 *         `cross_thread` says whether the selected connection belongs to
 *         another thread than the caller.  `selected` tells whether `conn` is
 *         still the session's selected back channel, so a hook can wait for its
 *         connection to go.  Runs on a server thread with no lock held.
 *
 * lost    Called in nfs4_cb_backchannel_lost, which found the session without
 *         a back channel and the callback path riding it:
 *         NFS4_ASSOC_TEST_LOST_CHECKED after that first check and before the
 *         path state is changed, and NFS4_ASSOC_TEST_LOST_MARKED once the
 *         state was marked down, before the re-check that restores it when a
 *         back channel was bound meanwhile.  A hook can bind a back channel
 *         and rebuild the path at either point, as a rebind on another thread
 *         would.  No lock is held. */

#ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS

#include <stdatomic.h>
#include <stdbool.h>
#include "nfs.h"

struct nfs4_session;
struct evpl_rpc2_conn;

enum {
    NFS4_ASSOC_TEST_ENQUEUED = 0,
    NFS4_ASSOC_TEST_SELECTED = 1,
};

enum {
    NFS4_ASSOC_TEST_LOST_CHECKED = 0,
    NFS4_ASSOC_TEST_LOST_MARKED  = 1,
};

typedef void (*chimera_nfs4_assoc_test_window_fn)(
    struct nfs4_session *session);

typedef void (*chimera_nfs4_assoc_test_route_fn)(
    int                    point,
    struct nfs4_session   *session,
    struct evpl_rpc2_conn *conn,
    bool                   cross_thread,
    bool (                *selected )(
        struct nfs4_session   *session,
        struct evpl_rpc2_conn *conn));

typedef void (*chimera_nfs4_assoc_test_lost_fn)(
    int                  point,
    struct nfs4_session *session);

struct chimera_nfs4_assoc_test_gate {
    atomic_int                                hold;
    _Atomic chimera_nfs4_assoc_test_window_fn window;
    _Atomic chimera_nfs4_assoc_test_route_fn  route;
    _Atomic chimera_nfs4_assoc_test_lost_fn   lost;
};

/* CHIMERA_NFS_DATA, not SYMBOL_EXPORT: MSVC users must dllimport data. */
extern CHIMERA_NFS_DATA struct chimera_nfs4_assoc_test_gate chimera_nfs4_assoc_test_gate;

#define NFS4_ASSOC_TEST_HOLD() \
        atomic_load_explicit(&chimera_nfs4_assoc_test_gate.hold, \
                             memory_order_relaxed)

#else  /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */

#define NFS4_ASSOC_TEST_HOLD() 0

#endif /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */
