// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "smb_internal.h"
#include "smb_dcerpc.h"

/* DSSETUP (MS-DSSP) is not a pipe of its own: clients bind it on the lsarpc
 * pipe, whose transceive serves it next to LSA. */
extern const dce_if_uuid_t CHIMERA_SMB_DSSETUP_INTERFACE;

/* dce_rpc handler for DSSETUP; private_data is the chimera_smb_request. */
int
chimera_smb_dssetup_handler(
    int                       opnum,
    struct evpl_iovec_cursor *cursor,
    void                     *output,
    void                     *private_data);
