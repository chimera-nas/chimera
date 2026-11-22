// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "smb_internal.h"

/*
 * What a client wrote to a named pipe, run through the pipe's DCE/RPC server
 * (smb_rpc.h); shared by the two SMB2 transports: FSCTL_PIPE_TRANSCEIVE
 * (smb_proc_ioctl.c) and the WRITE half of WRITE/READ (smb_proc_write.c).
 * Most calls are answered inline; one that must wait (an LSARPC lookup
 * resolving names) parks the request and finishes it later, on the same
 * thread, through chimera_smb_pipe_call_finish.
 */

/* The call parked, and is finished later. */
#define CHIMERA_SMB_PIPE_ASYNC 1

/* Hand the input to open_file's pipe.  Takes the open_file reference and the
 * input iovecs; `done` runs exactly once, inline or later on this thread, with
 * an SMB2 status.  On success the replies, if any, are on the pipe
 * (chimera_smb_rpc_pipe_read).  `done` must release request->pipe.open_file
 * and complete the request. */
void
chimera_smb_pipe_call(
    struct chimera_smb_request   *request,
    struct chimera_smb_open_file *open_file,
    struct evpl_iovec            *input_iov,
    int                           input_niov,
    chimera_smb_pipe_done_t       done);

/* Finish a call that parked: release the input iovecs, then run `done`. */
void
chimera_smb_pipe_call_finish(
    struct chimera_smb_request *request,
    uint32_t                    status);
