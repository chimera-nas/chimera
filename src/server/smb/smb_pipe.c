// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "smb_pipe.h"
#include "smb_lsarpc.h"
#include "smb_rpc.h"

void
chimera_smb_pipe_call(
    struct chimera_smb_request   *request,
    struct chimera_smb_open_file *open_file,
    struct evpl_iovec            *input_iov,
    int                           input_niov,
    chimera_smb_pipe_done_t       done)
{
    struct chimera_smb_lsarpc_pending *pending = NULL;

    /* Everything finishing the call needs, set before the pipe runs: a call
     * that parks finishes it from here once the handler has returned. */
    request->pipe.open_file  = open_file;
    request->pipe.input_iov  = input_iov;
    request->pipe.input_niov = input_niov;
    request->pipe.done       = done;

    if (chimera_smb_rpc_pipe_write(open_file->rpc_pipe,
                                   request->session_handle->session,
                                   input_iov, input_niov, &pending) != 0) {
        /* Not DCE/RPC: libdcerpc dropped what it had buffered. */
        chimera_smb_pipe_call_finish(request, SMB2_STATUS_INVALID_PARAMETER);
        return;
    }

    if (pending &&
        chimera_smb_lsarpc_resolve(request, pending) == CHIMERA_SMB_PIPE_ASYNC) {
        return;
    }

    chimera_smb_pipe_call_finish(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_pipe_call */

void
chimera_smb_pipe_call_finish(
    struct chimera_smb_request *request,
    uint32_t                    status)
{
    evpl_iovecs_release(request->compound->thread->evpl,
                        request->pipe.input_iov, request->pipe.input_niov);

    request->pipe.done(request, status);
} /* chimera_smb_pipe_call_finish */
