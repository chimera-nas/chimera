// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/*
 * What an open named pipe holds on the SMB server's side of the seam
 * (smb_rpc_host.h), shared by smb_rpc_host.c and smb_lsarpc_resolve.c.
 */

#include "smb_internal.h"
#include "smb_rpc_host.h"

struct chimera_smb_lsarpc_pending;

/* One run of an LSARPC lookup stub: the first one, which notes what the
 * caches cannot answer, or the final one, which has the answers. */
struct chimera_smb_lsarpc_pass {
    int                                may_resolve; /* a miss may go to the resolver    */
    int final;                                      /* the run after a resolve round    */
    int                                over;        /* misses not asked: another call of
                                                     * this write is already waiting    */
    struct chimera_smb_lsarpc_pending *pending;     /* the round's misses, or NULL      */
};

struct chimera_smb_rpc_host {
    struct chimera_server_smb_shared  *shared;
    struct chimera_vfs_cred            cred;
    /* The session whose bytes are being processed; set for each call into the
     * pipe's state and only meaningful during one. */
    struct chimera_smb_session        *session;
    /* The lookups of this write may wait for the resolver. */
    int                                may_resolve;
    struct chimera_smb_lsarpc_pass     pass;
    /* The lookup this write left pending; one at most, as the write is what
     * waits for it.  Lookups of other writes may be pending too. */
    struct chimera_smb_lsarpc_pending *created;
    /* The lookup being run again. */
    struct chimera_smb_lsarpc_pending *rerun;
};

struct chimera_smb_rpc_pipe {
    /* libdcerpc is not thread-safe.  A pipe open is used from whichever
     * thread runs the SMB2 request (more than one with multichannel), so
     * every call into its state holds this. */
    evpl_mutex_t                  lock;
    struct chimera_smb_rpc_host   host;
    struct chimera_smb_rpc_state *state;
};
