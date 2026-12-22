// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "smb_internal.h"

/*
 * The SMB server's half of the LSARPC lookups (smb_lsarpc_resolve.c): asking
 * the identity resolver what the caches cannot answer.  The stubs are in
 * smb_lsarpc.c.
 */

struct chimera_smb_lsarpc_pending;

/* Resolve what the lookup `request` wrote to its pipe left pending
 * (chimera_smb_rpc_pipe_write).  Returns 0 once the reply is on the pipe, or
 * CHIMERA_SMB_PIPE_ASYNC when the call is parked and finishes later through
 * chimera_smb_pipe_call_finish. */
int
chimera_smb_lsarpc_resolve(
    struct chimera_smb_request        *request,
    struct chimera_smb_lsarpc_pending *pending);

/* Free the record of a lookup that will not be answered, and the lookup with
 * it.  Called with the pipe's lock held. */
void
chimera_smb_lsarpc_pending_drop(
    struct chimera_smb_lsarpc_pending *pending);

/* A session has been taken off a live connection
 * (chimera_smb_conn_remove_session_handle): fail its calls still waiting on
 * the identity resolver, while it can still sign the replies. */
void
chimera_smb_lsarpc_session_closing(
    struct chimera_smb_conn           *conn,
    struct chimera_smb_session_handle *session_handle);
