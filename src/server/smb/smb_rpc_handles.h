// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/*
 * The DCE/RPC context (policy) handles a session holds open on its named
 * pipes: session->rpc_handles, shared by the LSARPC and SAMR services.
 *
 * A handle is a 16-byte random id kept in one of the set's slots; an all-zero
 * slot is free.  The set belongs to the session, so a handle is good on every
 * channel of the session and through any pipe the session has open, and
 * faults with nca_s_fault_context_mismatch from any other session.  Every
 * helper takes session->rpc_handles_lock: two channels of one session run on
 * different threads.
 */

#include <stdint.h>
#include <string.h>

#include "common/misc.h"
#include "smb_session.h"

/* A 16-byte handle id occupies a slot when any byte is non-zero. */
static inline int
chimera_smb_rpc_handle_id_set(const uint8_t uuid[16])
{
    for (int i = 0; i < 16; i++) {
        if (uuid[i]) {
            return 1;
        }
    }
    return 0;
} /* chimera_smb_rpc_handle_id_set */

/* Slot index of a handle the session holds, or -1.  Called with the lock
 * held. */
static inline int
chimera_smb_rpc_handle_slot(
    struct chimera_smb_session *session,
    const uint8_t               uuid[16])
{
    if (!chimera_smb_rpc_handle_id_set(uuid)) {
        return -1;
    }
    for (int i = 0; i < CHIMERA_SMB_RPC_MAX_HANDLES; i++) {
        if (memcmp(session->rpc_handles[i], uuid, 16) == 0) {
            return i;
        }
    }
    return -1;
} /* chimera_smb_rpc_handle_slot */

/* Issue a handle into a free slot of the session's set.  Returns 0 with its
 * id in uuid, or -1, uuid untouched, when the set is full. */
static inline int
chimera_smb_rpc_handle_open(
    struct chimera_smb_session *session,
    uint8_t                     uuid[16])
{
    uint64_t a  = chimera_rand64();
    uint64_t b  = chimera_rand64();
    int      rc = -1;

    evpl_mutex_lock(&session->rpc_handles_lock);

    for (int i = 0; i < CHIMERA_SMB_RPC_MAX_HANDLES; i++) {
        if (chimera_smb_rpc_handle_id_set(session->rpc_handles[i])) {
            continue;
        }
        memcpy(session->rpc_handles[i], &a, 8);
        memcpy(session->rpc_handles[i] + 8, &b, 8);
        session->rpc_handles[i][0] |= 1;    /* never all-zero, so the slot reads busy */
        memcpy(uuid, session->rpc_handles[i], 16);
        rc = 0;
        break;
    }

    evpl_mutex_unlock(&session->rpc_handles_lock);

    return rc;
} /* chimera_smb_rpc_handle_open */

/* 1 when the session holds this handle; 0 for one issued to another session,
 * already closed, never issued or all-zero -- the cases that must fault with
 * nca_s_fault_context_mismatch. */
static inline int
chimera_smb_rpc_handle_valid(
    struct chimera_smb_session *session,
    const uint8_t               uuid[16])
{
    int slot;

    evpl_mutex_lock(&session->rpc_handles_lock);
    slot = chimera_smb_rpc_handle_slot(session, uuid);
    evpl_mutex_unlock(&session->rpc_handles_lock);

    return slot >= 0;
} /* chimera_smb_rpc_handle_valid */

/* Close a handle, freeing its slot.  Returns 1 if the session held it, 0
 * otherwise. */
static inline int
chimera_smb_rpc_handle_close(
    struct chimera_smb_session *session,
    const uint8_t               uuid[16])
{
    int slot;

    evpl_mutex_lock(&session->rpc_handles_lock);
    slot = chimera_smb_rpc_handle_slot(session, uuid);
    if (slot >= 0) {
        memset(session->rpc_handles[slot], 0, 16);
    }
    evpl_mutex_unlock(&session->rpc_handles_lock);

    return slot >= 0;
} /* chimera_smb_rpc_handle_close */

/* Drop every handle: a session structure is recycled from one logon to the
 * next, and the next must not inherit what the last one left open. */
static inline void
chimera_smb_rpc_handles_reset(struct chimera_smb_session *session)
{
    evpl_mutex_lock(&session->rpc_handles_lock);
    memset(session->rpc_handles, 0, sizeof(session->rpc_handles));
    evpl_mutex_unlock(&session->rpc_handles_lock);
} /* chimera_smb_rpc_handles_reset */
