// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "vfs_sdk_export.h"

#include <stdint.h>
#include <time.h>

/*
 * Compiled helpers exported by the VFS core for use by backend modules.
 * These are deliberately functions rather than header inlines so that a
 * module object incorporates no VFS code at build time; it merely calls
 * into the chimera_vfs shared library it already links against.
 */

/*
 * Canonical VFS hash for file handles, names, and readdir cookies.
 *
 * The result is masked to be non-negative when interpreted as a signed
 * 64-bit value: NFS readdir cookies are derived from this hash and the
 * Linux kernel rejects negative loff_t values in nfs_llseek_dir(), which
 * breaks seekdir()/telldir() for cookies with bit 63 set.  A backend that
 * produces its own readdir cookies must honor the same constraint.
 */
CHIMERA_VFS_SDK_EXPORT uint64_t
chimera_vfs_hash(
    const void *data,
    int         len);

/* Fill ts with wall-clock time. Stopwatch slews corrections on the TSC
 * path to avoid backwards steps, and reads CLOCK_REALTIME directly otherwise. */
CHIMERA_VFS_SDK_EXPORT void
chimera_vfs_realtime(
    struct timespec *ts);

struct chimera_vfs_request;

/* Evict cached opens after a path-based backend changes the object denoted by
 * fh. Existing referenced handles remain valid until their holders release
 * them; subsequent opens must resolve the new object. */
CHIMERA_VFS_SDK_EXPORT void
chimera_vfs_request_evict_cached_fh(
    struct chimera_vfs_request *request,
    const void                 *fh,
    int                         fh_len);

/* Invalidate attributes after a backend-internal mutation, such as NFS
 * hidden-link cleanup, that did not pass through a VFS mutation operation. */
CHIMERA_VFS_SDK_EXPORT void
chimera_vfs_request_invalidate_attrs(
    struct chimera_vfs_request *request,
    const void                 *fh,
    int                         fh_len);


/* TCP transport flavor configured for outbound (client) connections
 * (chimera_vfs_set_tcp_flavor).  Backends that open their own TCP
 * connections (the nfs and smb client modules, or any out-of-tree
 * equivalent) honor it; the vocabulary is in vfs_tcp_flavor.h. */
CHIMERA_VFS_SDK_EXPORT enum chimera_tcp_flavor
chimera_vfs_request_tcp_flavor(
    const struct chimera_vfs_request *request);

/*
 * Report that claims the module kept for a claim session
 * (CHIMERA_VFS_CAP_CLAIM_SESSION) may have been lost, for example dropped by
 * the module's own arbiter, so a reclaim may no longer find its range held.
 * The NFSv4 server then answers non-reclaim LOCK and LOCKT on every export,
 * not only this module's, NFS4ERR_GRACE for one grace period from this call,
 * whether or not it is in grace, so a lost range is not granted to another
 * client before its holder reclaims it.  Only NFSv4 LOCK and LOCKT are held
 * back; NLM locks are not.  Callable from any thread, any number of times; cheap
 * and non-blocking.  A repeat extends the window, never shortens it.  A report
 * made before the NFSv4 server has set up its state is kept: when the server
 * starts it opens what is left of that report's window.
 */
CHIMERA_VFS_SDK_EXPORT void
chimera_vfs_claims_maybe_lost(
    void);
