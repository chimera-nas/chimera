// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "vfs_sdk_export.h"
#include <stdint.h>
#include <time.h>
#include <sys/stat.h>
#include "vfs_sid.h"
#include "vfs_mode.h"

struct chimera_acl;

/*
 * Maximum chimera VFS file-handle length.  Backends produce much smaller
 * handles (mount_id + a short fragment, typically ~28-36 bytes), but the NFS
 * client/proxy (vfs_nfs) nests a remote server's handle inside its own handle,
 * and the NFS server wraps handles with an export id + signing MAC, so the cap
 * is set above the worst-case nested+wrapped size rather than the bare backend
 * size.  Kept at/below NFS3_FHSIZE (64) so a backend handle still fits an
 * NFSv3 wire handle once wrapped.
 */
#define CHIMERA_VFS_FH_SIZE                 64

#define CHIMERA_VFS_ATTR_DEV                (1ULL << 0)
#define CHIMERA_VFS_ATTR_INUM               (1ULL << 1)
#define CHIMERA_VFS_ATTR_MODE               (1ULL << 2)
#define CHIMERA_VFS_ATTR_NLINK              (1ULL << 3)
#define CHIMERA_VFS_ATTR_UID                (1ULL << 4)
#define CHIMERA_VFS_ATTR_GID                (1ULL << 5)
#define CHIMERA_VFS_ATTR_RDEV               (1ULL << 6)
#define CHIMERA_VFS_ATTR_SIZE               (1ULL << 7)
#define CHIMERA_VFS_ATTR_ATIME              (1ULL << 8)
#define CHIMERA_VFS_ATTR_MTIME              (1ULL << 9)
#define CHIMERA_VFS_ATTR_CTIME              (1ULL << 10)
#define CHIMERA_VFS_ATTR_SPACE_USED         (1ULL << 11)

#define CHIMERA_VFS_ATTR_SPACE_AVAIL        (1ULL << 12)
#define CHIMERA_VFS_ATTR_SPACE_FREE         (1ULL << 13)
#define CHIMERA_VFS_ATTR_SPACE_TOTAL        (1ULL << 14)
#define CHIMERA_VFS_ATTR_FILES_TOTAL        (1ULL << 15)
#define CHIMERA_VFS_ATTR_FILES_FREE         (1ULL << 16)
#define CHIMERA_VFS_ATTR_FILES_AVAIL        (1ULL << 17)

#define CHIMERA_VFS_ATTR_FH                 (1ULL << 18)
#define CHIMERA_VFS_ATTR_ATOMIC             (1ULL << 19)
#define CHIMERA_VFS_ATTR_FSID               (1ULL << 20)

/* Windows/SMB DOS attribute bits (FILE_ATTRIBUTE_*).  Optional: a backend
 * sets this bit in va_set_mask only if it actually persists the value. */
#define CHIMERA_VFS_ATTR_DOS_ATTRIBUTES     (1ULL << 21)

/* Birth/creation time (SMB create time, statx btime).  POSIX has no such
 * concept, so this is optional: a backend sets this bit in va_set_mask only
 * if it actually tracks the value. */
#define CHIMERA_VFS_ATTR_BTIME              (1ULL << 22)

/* Opaque per-file pNFS layout state (va_pnfs/va_pnfs_len).  The contents are
 * defined and interpreted solely by the NFS server (it packs the data-server
 * deviceid + backing file handle); a backend just persists and returns the
 * blob verbatim, which is all it takes to become a pNFS metadata-server
 * backend.  A backend advertises CHIMERA_VFS_CAP_LAYOUT iff it persists it. */
#define CHIMERA_VFS_ATTR_PNFS_LAYOUT        (1ULL << 23)
#define CHIMERA_VFS_PNFS_LAYOUT_MAX         96

/* Canonical (NFSv4/Windows) ACL, carried via va_acl.  Deliberately excluded
 * from the cacheable mask: the attr cache stays fixed-size and ACLs are fetched
 * fresh, mask-gated, only when a protocol asks for them. */
#define CHIMERA_VFS_ATTR_ACL                (1ULL << 24)

/* Native change attribute (va_change).  Optional and cacheable, modeled on
 * BTIME: a backend sets this bit in va_set_mask only if it tracks a real
 * monotonic change counter (CHIMERA_VFS_CAP_CHANGE).  Deliberately NOT part of
 * MASK_STAT (which every backend must supply); backends without a native
 * counter simply leave it unset and the NFS server derives change from ctime. */
#define CHIMERA_VFS_ATTR_CHANGE             (1ULL << 25)

/* SMB AllocationSize reservation (va_alloc_size): the minimum allocated size a
 * file reserves independent of its EOF, set via a CREATE AllocationSize context
 * or FileAllocationInformation.  Optional: a backend sets this bit in
 * va_set_mask only if it persists the reservation, and folds it into the
 * reported va_space_used (max of real usage and the reservation). */
#define CHIMERA_VFS_ATTR_ALLOC_SIZE         (1ULL << 26)

/* SMB/OS-2 EaSize: the combined byte length of the object's user-namespace
 * extended attributes, in the OS/2 FEALIST encoding (see
 * chimera_vfs_xattr_ea_entry_size in vfs_xattr_name.h).  Optional and computed
 * by enumeration only when requested, so it is deliberately NOT in MASK_STAT or
 * MASK_CACHEABLE -- only the SMB server asks for it, and only for the info
 * levels that carry EaSize.  A backend sets the bit in va_set_mask iff it
 * supports xattrs (CHIMERA_VFS_CAP_XATTR). */
#define CHIMERA_VFS_ATTR_EA_SIZE            (1ULL << 27)

/* Boolean (va_named_attr): does this object currently have >=1 named stream
 * (SMB ADS / NFSv4 named attribute)?  Backend-reported, never synthesized by a
 * protocol server: an in-tree backend that owns its metadata answers accurately
 * and cheaply from its own state (memfs: inode->streams != NULL); a backend
 * where establishing the truth would cost an extra syscall may report a
 * constant.  A backend sets this bit in va_set_mask only when it has populated
 * va_named_attr (backends without named-stream support leave it unset, which the
 * NFS marshaller treats as false). */
#define CHIMERA_VFS_ATTR_NAMED_ATTR         (1ULL << 28)

/* Native Windows SIDs of the owner and owning group (va_owner_sid /
 * va_group_sid), the SID companions to va_uid / va_gid.  Optional: a backend
 * sets the bit in va_set_mask only when it has a stored native SID for that
 * identity; the SMB marshaller then emits it verbatim instead of re-deriving
 * one from the identity cache or the algorithmic S-1-5-88 scheme.  On
 * setattr, a UID (GID) set that is not accompanied by OWNER_SID (GROUP_SID)
 * clears any stored owner (group) SID, since it would no longer describe the
 * new numeric owner; OWNER_SID with a NULL/absent pointer clears it
 * explicitly.  Like ACL these are pointer-valued and deliberately excluded
 * from MASK_STAT and MASK_CACHEABLE. */
#define CHIMERA_VFS_ATTR_OWNER_SID          (1ULL << 29)
#define CHIMERA_VFS_ATTR_GROUP_SID          (1ULL << 30)

/* Not an attribute: marks a readdir entry whose attributes and handle were
 * withheld because the caller may read the directory but not search it.  Set
 * by the VFS core, and by the NFS proxy for an entry its server answered with
 * rdattr_error NFS4ERR_ACCESS.  Such an entry carries what getdents(2) would:
 * its name, va_ino when known, and its file type in va_mode's S_IFMT bits
 * (zero when unknown) with CHIMERA_VFS_ATTR_MODE left unset.  NFSv4 answers
 * it with rdattr_error. */
#define CHIMERA_VFS_ATTR_WITHHELD           (1ULL << 31)

/* Not an attribute: marks a readdir entry whose ACL was requested but withheld
 * by the VFS core on a windows-identity mount because an SID in it could not
 * be resolved from cache without blocking (the resolver is asked in the
 * background, so a later READDIR carries it).  CHIMERA_VFS_ATTR_ACL is clear
 * and va_acl NULL; the rest of the entry is intact.  A protocol must not
 * synthesise an ACL for such an entry from its mode: NFSv4 answers it with
 * rdattr_error NFS4ERR_DELAY.  The bit lives only on the attrs handed to a
 * readdir entry callback; it is never stored or carried into a set_attr, so
 * nothing has to clear it. */
#define CHIMERA_VFS_ATTR_ACL_WITHHELD       (1ULL << 32)

#define CHIMERA_VFS_ATTR_MASK_STAT          ( \
            CHIMERA_VFS_ATTR_DEV | \
            CHIMERA_VFS_ATTR_INUM | \
            CHIMERA_VFS_ATTR_MODE | \
            CHIMERA_VFS_ATTR_NLINK | \
            CHIMERA_VFS_ATTR_UID | \
            CHIMERA_VFS_ATTR_GID | \
            CHIMERA_VFS_ATTR_RDEV | \
            CHIMERA_VFS_ATTR_SIZE | \
            CHIMERA_VFS_ATTR_SPACE_USED | \
            CHIMERA_VFS_ATTR_ATIME | \
            CHIMERA_VFS_ATTR_MTIME | \
            CHIMERA_VFS_ATTR_CTIME)

#define CHIMERA_VFS_ATTR_MASK_STATFS        ( \
            CHIMERA_VFS_ATTR_SPACE_AVAIL | \
            CHIMERA_VFS_ATTR_SPACE_FREE | \
            CHIMERA_VFS_ATTR_SPACE_TOTAL | \
            CHIMERA_VFS_ATTR_FILES_TOTAL | \
            CHIMERA_VFS_ATTR_FILES_FREE | \
            CHIMERA_VFS_ATTR_FILES_AVAIL | \
            CHIMERA_VFS_ATTR_FSID)

/* The statfs *value* fields only -- the free/available/total space and file
 * counts -- with FSID deliberately excluded.  FSID is dual-purpose: it is part
 * of the statfs response set, but it is also an ordinary per-file attribute
 * that ordinary stat-style requests carry (e.g. NFSv3 post-op attrs include
 * FSID).  A backend that uses "do I need to do full statfs work?" as a gate
 * must test against this mask, NOT against MASK_STATFS: testing MASK_STATFS
 * makes the gate fire for every FSID-carrying request, turning a cold statfs
 * path (which may iterate allocation groups / take per-group locks) into a hot
 * path on every LOOKUP/CREATE/WRITE reply.  FSID alone is satisfied cheaply by
 * each backend's dedicated FSID handler. */
#define CHIMERA_VFS_ATTR_MASK_STATFS_VALUES ( \
            CHIMERA_VFS_ATTR_MASK_STATFS & ~CHIMERA_VFS_ATTR_FSID)

/* Birth time is cacheable and is requested alongside the stat set, but it is
 * deliberately NOT part of MASK_STAT: MASK_STAT is the set every backend is
 * required to supply, and the attr cache's "complete entry" gate and the
 * remove_at hardlink-invalidation both rely on that.  Backends that don't
 * track btime (the nfs proxy, for one) must still satisfy MASK_STAT. */
#define CHIMERA_VFS_ATTR_MASK_CACHEABLE     ( \
            CHIMERA_VFS_ATTR_MASK_STAT | \
            CHIMERA_VFS_ATTR_BTIME | \
            CHIMERA_VFS_ATTR_CHANGE)

#define CHIMERA_VFS_TIME_NOW                ((1l << 30) - 3l)

/* Sentinel: "preserve the existing value, don't bump implicitly".  Used by
 * SMB SetInfo(FileBasicInformation) to convey MS-FSCC 2.4.7's "a zero
 * timestamp means don't change" semantics: the time-attr bit is carried in
 * set_mask with a value of TIME_OMIT, and the backend leaves that timestamp
 * alone.  For ctime this is how a caller suppresses the implicit bump a
 * metadata change would otherwise bring; a caller that wants the bump leaves
 * the ctime bit out. */
#define CHIMERA_VFS_TIME_OMIT               ((1l << 30) - 4l)

/*
 * Resolve a settable timestamp against the TIME_NOW / TIME_OMIT sentinels that
 * the SMB and NFS layers carry in a settable atime/mtime/btime/ctime field.
 * Writes the resolved value to *out and returns 1 when the field should be
 * stored (TIME_NOW -> the pre-sampled `now`, any concrete value -> itself), or
 * returns 0 without touching *out when the caller asked to preserve the
 * existing value (TIME_OMIT).  Leaving *out untouched on the 0 return lets a
 * caller pass a pointer to the stored field directly and have TIME_OMIT be a
 * no-op.  This is the single source of truth for that three-way decision; the
 * native-storage backends (memfs/cairn/diskfs) all route through it.
 */
CHIMERA_VFS_SDK_EXPORT int
chimera_vfs_resolve_set_time(
    const struct timespec *in,
    const struct timespec *now,
    struct timespec       *out);

struct chimera_vfs_attrs {
    uint64_t            va_req_mask;
    uint64_t            va_set_mask;

    uint64_t            va_dev;
    uint64_t            va_ino;
    uint64_t            va_mode;
    uint64_t            va_nlink;
    uint64_t            va_uid;
    uint64_t            va_gid;
    uint64_t            va_rdev;
    uint64_t            va_size;
    uint64_t            va_space_used;
    uint64_t            va_alloc_size;
    struct timespec     va_atime;
    struct timespec     va_mtime;
    struct timespec     va_ctime;
    struct timespec     va_btime;

    /* Native change attribute (CHIMERA_VFS_ATTR_CHANGE): a monotonically
     * increasing per-object version counter.  Optional: a backend sets this bit
     * in va_set_mask only if it supplies a real counter (CHIMERA_VFS_CAP_CHANGE),
     * letting the NFS server report change_attr_type MONOTONIC_INCR instead of
     * falling back to a ctime-derived change value. */
    uint64_t            va_change;

    /* SMB/OS-2 EaSize (CHIMERA_VFS_ATTR_EA_SIZE): combined OS/2-FEALIST byte
     * length of this object's user-namespace xattrs.  Optional; filled only when
     * the bit is requested. */
    uint64_t            va_ea_size;

    uint64_t            va_fs_space_avail;
    uint64_t            va_fs_space_free;
    uint64_t            va_fs_space_total;
    uint64_t            va_fs_space_used;
    uint64_t            va_fs_files_total;
    uint64_t            va_fs_files_free;
    uint64_t            va_fs_files_avail;
    uint64_t            va_fsid;

    uint32_t            va_dos_attributes;

    /* CHIMERA_VFS_ATTR_NAMED_ATTR: 1 if the object has >=1 named stream. */
    uint8_t             va_named_attr;

    /* Canonical ACL (CHIMERA_VFS_ATTR_ACL).  On getattr, the backend points
     * this at storage valid only for the duration of the completion callback
     * (same contract as va_fh).  On setattr, the caller owns the buffer. */
    struct chimera_acl *va_acl;

    /* Native owner / group SIDs (CHIMERA_VFS_ATTR_OWNER_SID / GROUP_SID).
     * Same lifetime contract as va_acl: on getattr the backend points these
     * at storage valid only for the duration of the completion callback; on
     * setattr the caller owns the buffers. */
    struct chimera_sid *va_owner_sid;
    struct chimera_sid *va_group_sid;

    /* Opaque pNFS layout state, owned by the NFS server (see
     * CHIMERA_VFS_ATTR_PNFS_LAYOUT). */
    uint32_t            va_pnfs_len;
    uint8_t             va_pnfs[CHIMERA_VFS_PNFS_LAYOUT_MAX];

    uint32_t            va_fh_len;
    uint64_t            va_fh_hash;

    /* XXH3 uses SIMD memory loads that may read beyond the end
     * of the actual data, so we need to provide enough padding
     * to prevent this from causing compiler complaints?
     */
    uint8_t             va_fh[CHIMERA_VFS_FH_SIZE + 16];
};

/*
 * A create's group SID companion (CHIMERA_VFS_ATTR_GROUP_SID on the create's
 * set_attr) names the credential's primary group: the group the new object
 * gets unless its parent is set-group-ID, in which case the object takes the
 * parent's group instead.  Whoever forces the parent's gid -- the engine's
 * gid pre-step for a CHIMERA_VFS_CAP_CREATE_GID_ENGINE backend, the backend
 * itself otherwise -- calls this first, so the companion is never stored
 * beside a gid it does not describe.  The algorithmic form the backend then
 * falls back to follows the inherited gid.
 */
static inline void
chimera_vfs_attrs_drop_group_sid(struct chimera_vfs_attrs *attr)
{
    if (!attr) {
        return;
    }
    attr->va_group_sid = NULL;
    attr->va_set_mask &= ~(uint64_t) CHIMERA_VFS_ATTR_GROUP_SID;
    attr->va_req_mask &= ~(uint64_t) CHIMERA_VFS_ATTR_GROUP_SID;
} /* chimera_vfs_attrs_drop_group_sid */

/*
 * The owner SID companion, likewise: it names the creator, and belongs only
 * on the object a call brings into existence -- never on one that already
 * had an owner when the call found it.
 */
static inline void
chimera_vfs_attrs_drop_owner_sid(struct chimera_vfs_attrs *attr)
{
    if (!attr) {
        return;
    }
    attr->va_owner_sid = NULL;
    attr->va_set_mask &= ~(uint64_t) CHIMERA_VFS_ATTR_OWNER_SID;
    attr->va_req_mask &= ~(uint64_t) CHIMERA_VFS_ATTR_OWNER_SID;
} /* chimera_vfs_attrs_drop_owner_sid */

/*
 * Whether a create under a parent of `parent_mode` hands the new object the
 * parent's group rather than the one its attrs describe: the parent is
 * set-group-ID AND the caller named no group of its own.  A caller that did
 * name one keeps it, together with any group SID companion it named beside
 * it.  This is the test chimera_vfs_create_inherit_gid applies in the engine;
 * a backend that applies set-group-ID itself conditions its drop of the
 * companion on the same thing, not on the parent's bit alone.
 */
static inline int
chimera_vfs_create_inherits_gid(
    const struct chimera_vfs_attrs *set_attr,
    uint32_t                        parent_mode)
{
    return (parent_mode & S_ISGID) &&
           !(set_attr->va_set_mask & CHIMERA_VFS_ATTR_GID);
} /* chimera_vfs_create_inherits_gid */

/* relatime: update atime on a read at most once per this period when the file
 * is otherwise idle (matches the Linux default). */
#define CHIMERA_VFS_RELATIME_PERIOD_SEC (24 * 60 * 60)

static inline int
chimera_vfs_timespec_ge(
    const struct timespec *a,
    const struct timespec *b)
{
    if (a->tv_sec != b->tv_sec) {
        return a->tv_sec > b->tv_sec;
    }
    return a->tv_nsec >= b->tv_nsec;
} /* chimera_vfs_timespec_ge */

/*
 * relatime policy: should a read bump atime?  Update only if the file was
 * modified or its metadata changed since the last access (mtime/ctime >= atime),
 * or the recorded atime is more than a day stale.  Mirrors the Linux kernel's
 * relatime_need_update.  The resulting bump must touch atime ONLY -- never ctime
 * -- so that after a bump conditions 1 and 2 are false until the next write.
 */
CHIMERA_VFS_SDK_EXPORT int
chimera_vfs_relatime_needs_update(
    const struct timespec *atime,
    const struct timespec *mtime,
    const struct timespec *ctime,
    const struct timespec *now);
