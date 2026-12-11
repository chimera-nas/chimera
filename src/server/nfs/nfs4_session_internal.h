// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Session state transitions, for nfs4_session.c and the tests that drive a
 * session through its states directly.  Server code outside nfs4_session.c
 * retires a session through nfs4_destroy_session and the client table, which
 * also unhash it, park it for its cleanup and drop the table's reference; a
 * bare transition here does none of that.  The read-side checks are in
 * nfs4_session.h.
 */

#pragma once

#include "nfs4_session.h"

/* True if from -> to is one of the legal edges. */
bool nfs4_session_edge_legal(
    uint32_t from,
    uint32_t to);

/* Move the session to 'to'.  Returns true if this call made the move, false if
 * the session was already at or past 'to' (a racing retire, a repeated
 * hydrate_done).  Any other attempted edge aborts. */
bool nfs4_session_transition(
    struct nfs4_session *session,
    uint32_t             to);

/* HYDRATING -> ACTIVE.  A session retired meanwhile stays retired. */
void nfs4_session_set_active(
    struct nfs4_session *session);

/* HYDRATING/ACTIVE -> RETIRING.  Idempotent; true for the caller that
 * performed the move. */
bool nfs4_session_retire(
    struct nfs4_session *session);

/* RETIRING -> RECLAIMABLE.  True for the caller that performed the move. */
bool nfs4_session_set_reclaimable(
    struct nfs4_session *session);
