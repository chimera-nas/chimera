// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "vfs/vfs_procs.h"
#include "vfs_internal.h"
#include "common/macros.h"

/* Tell a module that a claim session has finished reclaiming.  The module is chosen by the
 * caller (there is no file handle: a session spans files), and must declare
 * CHIMERA_VFS_CAP_CLAIM_SESSION; the alloc's capability gate answers ENOTSUP
 * otherwise. */

static void
chimera_vfs_claim_reclaim_done_backend_complete(struct chimera_vfs_request *request)
{
    chimera_vfs_claim_reclaim_done_backend_cb_t callback = request->proto_callback;

    chimera_vfs_complete(request);

    if (callback) {
        callback(request->status, request->proto_private_data);
    }

    chimera_vfs_request_free(request->thread, request);
} /* chimera_vfs_claim_reclaim_done_backend_complete */

SYMBOL_EXPORT void
chimera_vfs_claim_reclaim_done_backend(
    struct chimera_vfs_thread                  *thread,
    struct chimera_vfs_module                  *module,
    uint64_t                                    session_id,
    chimera_vfs_claim_reclaim_done_backend_cb_t callback,
    void                                       *private_data)
{
    struct chimera_vfs_request *request;

    request = chimera_vfs_request_alloc_common(thread, NULL, module,
                                               NULL, NULL, 0, 0,
                                               CHIMERA_VFS_CAP_CLAIM_SESSION);

    if (CHIMERA_VFS_IS_ERR(request)) {
        if (callback) {
            callback(CHIMERA_VFS_PTR_ERR(request), private_data);
        }
        return;
    }

    request->opcode                        = CHIMERA_VFS_OP_CLAIM_RECLAIM_DONE;
    request->complete                      = chimera_vfs_claim_reclaim_done_backend_complete;
    request->claim_reclaim_done.session_id = session_id;
    request->proto_callback                = callback;
    request->proto_private_data            = private_data;

    chimera_vfs_dispatch(request);
} /* chimera_vfs_claim_reclaim_done_backend */
