// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "vfs_sdk_export.h"

#include <stdint.h>
#include <string.h>
#include "vfs_attrs.h"

/*
 * Maximum number of supplementary groups in VFS credentials.
 * This matches the NFS AUTH_SYS limit per RFC 1831.
 */
#define CHIMERA_VFS_CRED_MAX_GIDS 16

/*
 * Default anonymous UID/GID values.
 * These match the Linux kernel NFS server defaults (nfsnobody).
 */
#define CHIMERA_VFS_ANON_UID      65534
#define CHIMERA_VFS_ANON_GID      65534

/*
 * VFS credential flavor enumeration.
 * Currently only UNIX credentials are supported, but this allows
 * for future extension to other authentication mechanisms.
 */
enum chimera_vfs_cred_flavor {
    CHIMERA_VFS_AUTH_NONE = 0,
    CHIMERA_VFS_AUTH_UNIX = 1,
    CHIMERA_VFS_AUTH_ATTR = 2
};

/*
 * VFS credential structure.
 *
 * This is the generic credential representation used throughout
 * the VFS layer, independent of the protocol that provided it.
 * It contains the essential identity information needed for
 * access control decisions.
 */
struct chimera_vfs_cred {
    enum chimera_vfs_cred_flavor flavor;
    uint32_t                     uid;
    uint32_t                     gid;
    uint32_t                     ngids;
    uint32_t                     gids[CHIMERA_VFS_CRED_MAX_GIDS];
    /* Opaque identity of the protocol endpoint the operation arrived through
     * (the FUSE server stamps its mount here).  The synchronous notify gate
     * uses it to exempt the originator's own sync watches from a completion
     * gate: that kernel is natively coherent with its own operation, and
     * blocking its reply on its own invalidation ack would deadlock inside
     * the kernel (the syscall holds the very lock the invalidation needs).
     * NULL everywhere else; not part of the credential identity hash. */
    const void                  *origin;

    /* Flags the protocol server stamps on the credential.  The behavioral
     * one (OWNER_OVERRIDE) is, like origin, NOT part of the credential
     * identity hash; the identity one (ANONYMOUS) is.  Every constructor
     * starts them clear: an absent ANONYMOUS flag is the more privileged
     * state, so a stray bit must never ride in on reused memory. */
    uint32_t                     flags;
};

/* The caller is a stateless remote-filesystem client (the NFS server stamps
 * this): the engine's per-operation data gates apply the owner override
 * Linux nfsd calls NFSD_MAY_OWNER_OVERRIDE -- the file's owner keeps
 * READ/WRITE and size-setattr through descriptors whose rights were bound at
 * an open(2) this server never saw, regardless of the current mode bits.
 * Local callers (the posix client, the FUSE server) do NOT set it: their
 * opens are visible, so strict POSIX evaluation stands. */
#define CHIMERA_VFS_CRED_FLAG_OWNER_OVERRIDE (1U << 0)

/* The caller established no identity.  The protocol server stamps this;
 * today only the SMB server does, on a null session (anonymous NTLM logon).
 * The credential is otherwise an ordinary identity (uid/gid 65534), so
 * creates are owned as usual; the flag is what the ACL engine reads.
 * ANONYMOUS@ (S-1-5-7) matches such a caller and AUTHENTICATED@ (S-1-5-11)
 * never does (MS-DTYP 2.4.2.4, RFC 8881 6.2.1.5); EVERYONE@ and the mode
 * "other" class still apply to it.  Not AUTH_NONE: that flavor is a full
 * grant. */
#define CHIMERA_VFS_CRED_FLAG_ANONYMOUS      (1U << 1)

/*
 * Compact identity hash for a credential, used to key the open-handle cache so
 * each distinct caller gets its own handle (and its own authorization result).
 * Mixes flavor, uid, gid, the supplementary gids and the identity flag
 * (CHIMERA_VFS_CRED_FLAG_ANONYMOUS) (FNV-1a).  Two requests
 * from the same caller hash equal; an accidental 64-bit collision between
 * distinct callers would share a handle, which the mix makes negligible.
 */
CHIMERA_VFS_SDK_EXPORT uint64_t
chimera_vfs_cred_hash(
    const struct chimera_vfs_cred *cred);

/*
 * Return a pointer to the cached server process credentials.
 *
 * Captures the UID and GID of the running server process on first call so
 * they can be restored after impersonating a client credential. Safe to call
 * multiple times; the static is initialized exactly once per translation unit.
 */
CHIMERA_VFS_SDK_EXPORT struct chimera_vfs_cred *
chimera_vfs_get_server_cred(
    void);

/* Does the credential carry CHIMERA_VFS_CRED_FLAG_ANONYMOUS? */
static inline int
chimera_vfs_cred_is_anonymous(const struct chimera_vfs_cred *cred)
{
    return (cred->flags & CHIMERA_VFS_CRED_FLAG_ANONYMOUS) != 0;
} // chimera_vfs_cred_is_anonymous

/*
 * Initialize a VFS credential as the anonymous (squash) identity: an ordinary
 * AUTH_UNIX caller with the anonymous uid/gid.  It does NOT set
 * CHIMERA_VFS_CRED_FLAG_ANONYMOUS; the ACL engine treats it as any other
 * caller.
 *
 * @param cred     The credential to initialize
 * @param anonuid  Anonymous UID value
 * @param anongid  Anonymous GID value
 */
static inline void
chimera_vfs_cred_init_anonymous(
    struct chimera_vfs_cred *cred,
    uint32_t                 anonuid,
    uint32_t                 anongid)
{
    cred->flavor = CHIMERA_VFS_AUTH_UNIX;
    cred->uid    = anonuid;
    cred->gid    = anongid;
    cred->ngids  = 0;
    cred->origin = NULL;
    cred->flags  = 0;
} // chimera_vfs_cred_init_anonymous

/*
 * Initialize a VFS credential with UNIX identity.
 *
 * @param cred   The credential to initialize
 * @param uid    User ID
 * @param gid    Primary group ID
 * @param ngids  Number of supplementary group IDs
 * @param gids   Array of supplementary group IDs (may be NULL if ngids == 0)
 */
CHIMERA_VFS_SDK_EXPORT void
chimera_vfs_cred_init_unix(
    struct chimera_vfs_cred *cred,
    uint32_t                 uid,
    uint32_t                 gid,
    uint32_t                 ngids,
    const uint32_t          *gids);

/*
 * Initialize a VFS credential for attribute-based access control.
 *
 * With ATTR flavor, the UID and GID are applied to newly created file
 * attributes rather than changing the process identity.
 *
 * @param cred   The credential to initialize
 * @param uid    User ID to assign to created files
 * @param gid    Group ID to assign to created files
 * @param ngids  Number of supplementary group IDs (capped at
 *               CHIMERA_VFS_CRED_MAX_GIDS)
 * @param gids   Array of supplementary group IDs (may be NULL if ngids == 0)
 */
CHIMERA_VFS_SDK_EXPORT void
chimera_vfs_cred_init_attr(
    struct chimera_vfs_cred *cred,
    uint32_t                 uid,
    uint32_t                 gid,
    uint32_t                 ngids,
    const uint32_t          *gids);

/*
 * Apply a client credential to the *calling thread* for filesystem access.
 *
 * For UNIX credentials this impersonates the client with setfsuid/setfsgid and
 * a raw setgroups syscall.  These are deliberately per-thread: glibc's
 * seteuid/setegid/setgroups broadcast the change to every thread in the process
 * (POSIX setxid semantics), which would let concurrent delegation threads
 * impersonating different users clobber each other's identity mid-syscall.
 * setfsuid/setfsgid set only the filesystem ids the kernel checks for file
 * access (which is all a passthrough backend needs) and the raw setgroups
 * syscall touches only the calling task's credentials.
 *
 * If the client identity matches the server identity, the call is a no-op.
 * For ATTR credentials, injects UID/GID into set_attrs if not already set.
 *
 * @param cred       The client credential to apply
 * @param set_attrs  Attribute set to inject UID/GID into (ATTR flavor only,
 *                   may be NULL)
 * @return 0 on success, errno value on failure
 */
CHIMERA_VFS_SDK_EXPORT int
chimera_setup_credential(
    const struct chimera_vfs_cred *cred,
    struct chimera_vfs_attrs      *set_attrs);

/*
 * Restore the calling thread's filesystem credentials after impersonation.
 *
 * Reverses chimera_setup_credential() by restoring the server's fsuid/fsgid and
 * clearing the supplementary groups for this thread.  If the client credential
 * matched the server identity, the call is a no-op.
 *
 * @param cred  The client credential that was previously applied
 * @return 0 on success, errno value on failure
 */
CHIMERA_VFS_SDK_EXPORT int
chimera_restore_privilege(
    const struct chimera_vfs_cred *cred);

/*
 * POSIX/Linux "kill-priv" on write: when a process *without appropriate
 * privilege* modifies the contents of a regular file (write or truncate), the
 * set-user-ID bit is cleared, and the set-group-ID bit is cleared if the file
 * is group-executable.  (A set-group-ID file with no group-execute bit denotes
 * mandatory locking, not a privileged execution, so that bit is preserved --
 * this mirrors the kernel's should_remove_suid()/setattr_should_drop_suidgid()
 * logic.)
 *
 * `cred` is the writer's credential (NULL or AUTH_NONE means an internal/server
 * write, which is privileged and exempt); `mode` is the file's current mode.
 * Returns the (possibly unchanged) mode with the offending bits removed.  Only
 * a non-privileged (non-root) UNIX writer triggers the clear, and only for a
 * regular file that actually carries S_ISUID/S_ISGID.
 */
CHIMERA_VFS_SDK_EXPORT uint32_t
chimera_vfs_killpriv_mode(
    const struct chimera_vfs_cred *cred,
    uint32_t                       mode);
