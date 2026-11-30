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

/* The server's disconnect callback sets conn->disconnecting, and the
 * connection's generation moves on when it is recycled.  Either means the
 * server thread has seen the drop.  The server owns the fields, so read them
 * atomically. */
int
probe_server_saw_disconnect(
    void    *conn_ptr,
    uint64_t generation)
{
    struct chimera_smb_conn *conn = conn_ptr;

    return __atomic_load_n(&conn->disconnecting, __ATOMIC_ACQUIRE) ||
           __atomic_load_n(&conn->generation, __ATOMIC_ACQUIRE) != generation;
} /* probe_server_saw_disconnect */
