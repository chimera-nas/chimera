/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 */

#pragma once

#include <stdint.h>

void
probe_server_conn_of(
    void     *smb_request,
    void    **conn,
    uint64_t *generation);

int
probe_server_saw_disconnect(
    void    *conn,
    uint64_t generation);

void
probe_server_mark_disconnecting(
    void *smb_request);
