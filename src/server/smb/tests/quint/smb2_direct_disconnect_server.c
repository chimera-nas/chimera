/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * Server-side view for the SMB Direct disconnect probe.  The probe's client
 * harness and the server's internal headers define the same constants, so the
 * two cannot share a translation unit; this file holds the few reads of server
 * state the probe needs.
 */

#include "server/smb/smb_internal.h"
#include "smb2_direct_disconnect_server.h"

void
probe_server_conn_of(
    void     *smb_request,
    void    **conn,
    uint64_t *generation)
{
    struct chimera_smb_request *request = smb_request;

    *conn       = request->compound->conn;
    *generation = request->compound->conn_generation;
} /* probe_server_conn_of */

/* Has the server thread begun its disconnect callback for this connection?
 * chimera_smb_conn_free, which the callback calls straight away, bumps the
 * generation; a later chimera_smb_conn_alloc that reuses the conn clears
 * disconnecting again, so either moving means the drop was seen.  The server
 * writes both fields with plain stores, so the atomic loads only stop the
 * compiler from caching them across the caller's poll loop; they do not make
 * the read race-free. */
int
probe_server_saw_disconnect(
    void    *conn_ptr,
    uint64_t generation)
{
    struct chimera_smb_conn *conn = conn_ptr;

    return chimera_atomic_load_n(&conn->disconnecting, CHIMERA_MEMORY_ACQUIRE) ||
           chimera_atomic_load_n(&conn->generation, CHIMERA_MEMORY_ACQUIRE) != generation;
} /* probe_server_saw_disconnect */

/* Flag the held request's connection disconnecting while its client is still
 * connected, so the request's opens still resolve but the connection counts as
 * gone.  Runs on the server thread, the one that owns the conn. */
void
probe_server_mark_disconnecting(void *smb_request)
{
    struct chimera_smb_request *request = smb_request;

    request->compound->conn->disconnecting = 1;
} /* probe_server_mark_disconnecting */
