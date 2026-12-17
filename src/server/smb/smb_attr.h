// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/misc.h"
#include "vfs/vfs.h"
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif // ifdef _WIN32
#include "vfs/vfs_internal.h"
#include "common/evpl_iovec_cursor.h"

#include "smb_session.h"
#include "smb_string.h"

/* Bitmask for tracking which attributes are populated */
#define SMB_ATTR_SIZE               (1ULL << 0)
#define SMB_ATTR_ALLOC_SIZE         (1ULL << 1)
#define SMB_ATTR_ATIME              (1ULL << 2)
#define SMB_ATTR_MTIME              (1ULL << 3)
#define SMB_ATTR_CTIME              (1ULL << 4)
#define SMB_ATTR_CRTTIME            (1ULL << 5)
#define SMB_ATTR_ATTRIBUTES         (1ULL << 6)
#define SMB_ATTR_INODE              (1ULL << 7)
#define SMB_ATTR_EA_SIZE            (1ULL << 8)
#define SMB_ATTR_LINK_COUNT         (1ULL << 9)
#define SMB_ATTR_COMPRESSION        (1ULL << 10)
#define SMB_ATTR_ACCESS_FLAGS       (1ULL << 11)
#define SMB_ATTR_REPARSE_TAG        (1ULL << 12)
#define SMB_ATTR_DISPOSITION        (1ULL << 13)
#define SMB_ATTR_POSITION           (1ULL << 14)

/* DOS attribute bits a CREATE's FileAttributes may give the file it creates
 * or replaces, and that the VFS persists.  DIRECTORY is derived from the
 * inode type, not stored, and SPARSE_FILE and REPARSE_POINT are stored but
 * managed through their FSCTLs (see SMB_DOS_ATTR_REPORTABLE), so they are
 * excluded here.
 * NOT_CONTENT_INDEXED is excluded as well: a new file does not take it from
 * the request but from its parent directory (MS-FSA 2.1.5.1.1), which this
 * server does not inherit, and an overwrite or supersede clears it (MS-FSA
 * 2.1.5.1.2). */
#define SMB_DOS_ATTR_CREATABLE      (SMB2_FILE_ATTRIBUTE_READONLY | \
                                     SMB2_FILE_ATTRIBUTE_HIDDEN |   \
                                     SMB2_FILE_ATTRIBUTE_SYSTEM |   \
                                     SMB2_FILE_ATTRIBUTE_ARCHIVE)

/* DOS attribute bits a client may set/clear via SET_INFO FileBasicInformation
 * and that the VFS persists.  A set replaces these as a whole.  They are the
 * part of MS-FSA 2.1.5.15.2 ValidSetAttributes this server stores: TEMPORARY
 * and OFFLINE are in that set too and are not kept. */
#define SMB_DOS_ATTR_SETTABLE       (SMB_DOS_ATTR_CREATABLE | \
                                     SMB2_FILE_ATTRIBUTE_NOT_CONTENT_INDEXED)

/* Persisted DOS bits reported back to clients.  SPARSE and REPARSE_POINT are
* reportable but excluded from SMB_DOS_ATTR_SETTABLE: they are managed through
* FSCTL_SET_SPARSE and the reparse-point FSCTLs, not FileBasicInformation. */
#define SMB_DOS_ATTR_REPORTABLE     (SMB_DOS_ATTR_SETTABLE | \
                                     SMB2_FILE_ATTRIBUTE_SPARSE_FILE | \
                                     SMB2_FILE_ATTRIBUTE_REPARSE_POINT)

/* Masks for each information class */
#define SMB_ATTR_MASK_BASIC         ( \
            SMB_ATTR_CRTTIME | SMB_ATTR_ATIME | SMB_ATTR_MTIME | \
            SMB_ATTR_CTIME | SMB_ATTR_ATTRIBUTES)

#define SMB_ATTR_MASK_STANDARD      ( \
            SMB_ATTR_ALLOC_SIZE | SMB_ATTR_SIZE | SMB_ATTR_LINK_COUNT)

#define SMB_ATTR_MASK_INTERNAL      (SMB_ATTR_INODE)

#define SMB_ATTR_MASK_EA            (SMB_ATTR_EA_SIZE)

#define SMB_ATTR_MASK_COMPRESSION   (SMB_ATTR_ALLOC_SIZE | SMB_ATTR_COMPRESSION)

#define SMB_ATTR_MASK_ATTRIBUTE_TAG (SMB_ATTR_ATTRIBUTES | SMB_ATTR_REPARSE_TAG)

#define SMB_ATTR_MASK_ACCESS        (SMB_ATTR_ACCESS_FLAGS)

#define SMB_ATTR_MASK_NETWORK_OPEN  (SMB_ATTR_MASK_BASIC | SMB_ATTR_ALLOC_SIZE | SMB_ATTR_SIZE)

struct chimera_smb_attrs {
    /* FileBasicInformation fields */
    uint64_t smb_crttime;      /* Creation time */
    uint64_t smb_atime;        /* Last access time */
    uint64_t smb_mtime;        /* Last write time */
    uint64_t smb_ctime;        /* Last change time */
    uint32_t smb_attributes;   /* File attributes */
    uint32_t smb_reparse_tag;  /* Reparse point tag */

    /* FileStandardInformation fields */
    uint64_t smb_alloc_size;   /* Allocation size */
    uint64_t smb_size;         /* End of file */
    uint32_t smb_link_count;   /* Number of links */

    /* FileInternalInformation fields */
    uint64_t smb_ino;      /* Inode ID */

    /* FileEaInformation fields */
    uint32_t smb_ea_size;      /* Extended attributes size */

    /* FileAccessInformation fields */
    uint32_t smb_access_flags; /* Access rights */

    /* FileCompressionInformation fields */
    uint16_t smb_compression_format; /* Compression format */
    uint32_t smb_compression_unit_size; /* Compression unit size */

    uint8_t  smb_disposition; /* Disposition */
    uint8_t  smb_disposition_posix; /* ...with FILE_DISPOSITION_POSIX_SEMANTICS */

    /* FilePositionInformation fields */
    uint64_t smb_position;     /* Current byte offset */

    /* Bitmap of populated attributes */
    uint64_t smb_attr_mask;
};

struct chimera_smb_fs_attrs {
    uint64_t smb_total_allocation_units;
    uint64_t smb_caller_available_allocation_units;
    uint64_t smb_actual_available_allocation_units;
    uint32_t smb_sectors_per_allocation_unit;
    uint32_t smb_bytes_per_sector;
    uint32_t smb_fs_attributes;   /* FileFsAttributeInformation.FileSystemAttributes */
};

/*
 * Does this share serve named streams?  Both halves are required: the
 * server.named_streams knob (the operator's choice) and the serving module's
 * CHIMERA_VFS_CAP_NAMED_STREAMS (the backend's ability).  FileStreamInformation
 * and FileFsAttributeInformation test the conjunction here; the stream CREATE
 * path tests the two halves separately, on purpose -- the knob before the base
 * file is opened (no module yet) and the capability once it is, so its debug
 * log can say which half refused a stream name.
 */
static inline int
chimera_smb_named_streams_enabled(
    uint64_t capabilities,
    int      named_streams)
{
    return named_streams && (capabilities & CHIMERA_VFS_CAP_NAMED_STREAMS);
} /* chimera_smb_named_streams_enabled */

/*
 * FileFsAttributeInformation.FileSystemAttributes (MS-FSCC 2.5.1) for a share
 * served by a module with the given capabilities.  Clients consult this word
 * BEFORE attempting a feature -- macOS falls back to AppleDouble sidecars
 * without FILE_NAMED_STREAMS, Explorer hides the Security tab without
 * FILE_PERSISTENT_ACLS -- so it must describe what the backend actually does,
 * not what the server implements in general.
 *
 * Unconditional: names are case-sensitive and case-preserving Unicode, and
 * reparse points (symlinks and device nodes under the NFS reparse tag) ride
 * on symlink_at / mknod_at, which every FS module implements.
 *
 * FILE_NAMED_STREAMS follows chimera_smb_named_streams_enabled, the gate
 * FileStreamInformation applies, so the client is never told about streams
 * the server would then refuse.  FILE_SUPPORTS_OBJECT_IDS follows
 * CHIMERA_VFS_CAP_XATTR, where object IDs are kept.
 *
 * FILE_PERSISTENT_ACLS gates on CHIMERA_VFS_CAP_ACL_NATIVE, which means
 * lossless ACL storage, so a mode-only backend such as the linux passthrough
 * does not get the bit even though it round-trips a DACL through mode bits.
 * That is deliberate: the collapse to owner/group/other loses the per-user
 * ACEs a Security-tab edit exists to set, and hiding the tab is a better
 * answer than silently discarding half the policy.  See
 * CHIMERA_VFS_CAP_ACL_NATIVE in vfs/sdk/vfs_module.h.  Note that SET_INFO
 * SECURITY is NOT gated on the capability (smb_proc_security.c) -- a client
 * that sets an ACL anyway still gets the best-effort mode mapping.
 */
static inline uint32_t
chimera_smb_fs_attributes(
    uint64_t capabilities,
    int      named_streams)
{
    uint32_t attrs = SMB2_FS_ATTR_CASE_SENSITIVE_SEARCH |
        SMB2_FS_ATTR_CASE_PRESERVED_NAMES |
        SMB2_FS_ATTR_UNICODE_ON_DISK |
        SMB2_FS_ATTR_SUPPORTS_REPARSE_POINTS;

    if (capabilities & CHIMERA_VFS_CAP_SPARSE) {
        attrs |= SMB2_FS_ATTR_SUPPORTS_SPARSE_FILES;
    }

    if (capabilities & CHIMERA_VFS_CAP_CLONE_RANGE) {
        attrs |= SMB2_FS_ATTR_SUPPORTS_BLOCK_REFCOUNTING;
    }

    if (capabilities & CHIMERA_VFS_CAP_ACL_NATIVE) {
        attrs |= SMB2_FS_ATTR_PERSISTENT_ACLS;
    }

    if (chimera_smb_named_streams_enabled(capabilities, named_streams)) {
        attrs |= SMB2_FS_ATTR_NAMED_STREAMS;
    }

    /* Object IDs are kept as xattrs (smb_proc_object_id.c). */
    if (capabilities & CHIMERA_VFS_CAP_XATTR) {
        attrs |= SMB2_FS_ATTR_SUPPORTS_OBJECT_IDS;
    }

    return attrs;
} /* chimera_smb_fs_attributes */

/* Helper functions for common attribute marshaling operations */
static inline void
chimera_smb_marshal_basic_attrs(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Time attributes.  Creation/birth time is optional in the VFS (no POSIX
     * equivalent); use it when the backend tracked it, else report 0. */
    smb_attr->smb_crttime = (attr->va_set_mask & CHIMERA_VFS_ATTR_BTIME)
                               ? chimera_nt_time(&attr->va_btime) : 0;
    smb_attr->smb_attr_mask |= SMB_ATTR_CRTTIME;

    smb_attr->smb_atime      = chimera_nt_time(&attr->va_atime);
    smb_attr->smb_attr_mask |= SMB_ATTR_ATIME;

    smb_attr->smb_mtime      = chimera_nt_time(&attr->va_mtime);
    smb_attr->smb_attr_mask |= SMB_ATTR_MTIME;

    smb_attr->smb_ctime      = chimera_nt_time(&attr->va_ctime);
    smb_attr->smb_attr_mask |= SMB_ATTR_CTIME;

    /* File attributes */
    smb_attr->smb_attributes = 0;

    /* DOS attribute bits persisted by the VFS (READONLY, HIDDEN, SYSTEM,
     * ARCHIVE, NOT_CONTENT_INDEXED, SPARSE, REPARSE_POINT).  Only honored
     * when the backend reports it actually stores them; otherwise we fall
     * back to synthesizing from the mode. */
    if (attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) {
        smb_attr->smb_attributes |= attr->va_dos_attributes & SMB_DOS_ATTR_REPORTABLE;
    }

    if ((attr->va_mode & S_IFMT) == S_IFDIR) {
        smb_attr->smb_attributes |= 0x10; /* FILE_ATTRIBUTE_DIRECTORY */
    }

    switch (attr->va_mode & S_IFMT) {
        case S_IFLNK:
        case S_IFCHR:
        case S_IFBLK:
        case S_IFIFO:
        case S_IFSOCK:
            smb_attr->smb_attributes |= SMB2_FILE_ATTRIBUTE_REPARSE_POINT;
            smb_attr->smb_reparse_tag = SMB2_IO_REPARSE_TAG_NFS;
            smb_attr->smb_attr_mask  |= SMB_ATTR_REPARSE_TAG;
            break;
    } // switch

    /* SMB never reports an all-zero attribute word for a regular file.  How the
     * empty set is filled depends on whether the backend persists DOS bits:
     *
     *  - Backend persists them (DOS_ATTRIBUTES in set_mask): report exactly what
     *    is stored.  An empty set is FILE_ATTRIBUTE_NORMAL (0x80) -- a file
     *    explicitly cleared to NORMAL must read back NORMAL, not a synthesized
     *    ARCHIVE (smb2.winattr).  ARCHIVE is stamped and persisted at
     *    create/modify time instead (see chimera_smb_create_issue_open).
     *
     *  - Backend does not persist them (passthrough linux/io_uring): synthesize
     *    ARCHIVE for a plain file, matching Windows' default for a new file,
     *    since there is no stored value to honor. */
    if ((attr->va_mode & S_IFMT) == S_IFREG) {
        if (attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) {
            if (smb_attr->smb_attributes == 0) {
                smb_attr->smb_attributes |= SMB2_FILE_ATTRIBUTE_NORMAL;
            }
        } else if ((smb_attr->smb_attributes & SMB_DOS_ATTR_SETTABLE) == 0) {
            smb_attr->smb_attributes |= SMB2_FILE_ATTRIBUTE_ARCHIVE;
        }
    }
    smb_attr->smb_attr_mask |= SMB_ATTR_ATTRIBUTES;
} /* chimera_smb_marshal_basic_attrs */

/* Bytes in one allocation unit, as FileFsSizeInformation and
 * FileFsFullSizeInformation report it (8 sectors of 512 bytes). */
#define CHIMERA_SMB_CLUSTER_SIZE 4096ULL

static inline uint64_t
chimera_smb_round_cluster(uint64_t bytes)
{
    return (bytes + CHIMERA_SMB_CLUSTER_SIZE - 1) & ~(CHIMERA_SMB_CLUSTER_SIZE - 1);
} /* chimera_smb_round_cluster */

/* AllocationSize as a Windows file system reports it (MS-FSA 2.1.5.15.1
 * FileAllocationInformation / 2.1.5.15.5 FileEndOfFileInformation): a whole
 * number of the clusters the volume advertises, covering the end of file and
 * any AllocationSize reservation past it.  A non-sparse file is allocated
 * through EOF whether or not it was written, so its backend usage -- memfs
 * counts 64 KiB chunks, diskfs keeps blocks a truncation left behind -- does
 * not enter into it.  A sparse file reports what the backend actually holds,
 * capped at what the non-sparse rule would give. */
static inline uint64_t
chimera_smb_alloc_size(const struct chimera_vfs_attrs *attr)
{
    uint64_t want = attr->va_size;
    uint64_t used;

    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_ALLOC_SIZE) &&
        attr->va_alloc_size > want) {
        want = attr->va_alloc_size;
    }
    want = chimera_smb_round_cluster(want);

    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_DOS_ATTRIBUTES) &&
        (attr->va_dos_attributes & SMB2_FILE_ATTRIBUTE_SPARSE_FILE)) {
        used = chimera_smb_round_cluster(attr->va_space_used);
        return used < want ? used : want;
    }
    return want;
} /* chimera_smb_alloc_size */

static inline void
chimera_smb_marshal_standard_attrs(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* File size.  A directory carries no data stream, so Windows reports both
     * EndOfFile and AllocationSize as 0 for it -- in the CREATE response, the
     * FileAllInformation/FileStandardInformation query, and directory listings
     * alike (smb2.create.open expects out.size == 0 for a freshly-created dir).
     * Backends store a non-zero internal directory size (e.g. memfs 4096), so
     * normalize it here at the SMB boundary. */
    if ((attr->va_mode & S_IFMT) == S_IFDIR) {
        smb_attr->smb_alloc_size = 0;
        smb_attr->smb_size       = 0;
    } else {
        smb_attr->smb_alloc_size = chimera_smb_alloc_size(attr);
        smb_attr->smb_size       = attr->va_size;
    }
    smb_attr->smb_attr_mask |= SMB_ATTR_ALLOC_SIZE;
    smb_attr->smb_attr_mask |= SMB_ATTR_SIZE;

    /* Number of links */
    smb_attr->smb_link_count = attr->va_nlink;
    smb_attr->smb_attr_mask |= SMB_ATTR_LINK_COUNT;

} /* chimera_smb_marshal_standard_attrs */

static inline void
chimera_smb_marshal_internal_attrs(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* File ID */
    smb_attr->smb_ino        = attr->va_ino;
    smb_attr->smb_attr_mask |= SMB_ATTR_INODE;
} /* chimera_smb_marshal_internal_attrs */

static inline void
chimera_smb_marshal_ea_attrs(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* OS/2 EaSize from the VFS (CHIMERA_VFS_ATTR_EA_SIZE), or 0 when the backend
     * does not supply it (e.g. no xattr support). */
    smb_attr->smb_ea_size = (attr->va_set_mask & CHIMERA_VFS_ATTR_EA_SIZE) ?
        attr->va_ea_size : 0;
    smb_attr->smb_attr_mask |= SMB_ATTR_EA_SIZE;
} /* chimera_smb_marshal_ea_attrs */

static inline void
chimera_smb_marshal_compression_attrs(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* CompressedFileSize is the space the stream holds on disk, no more than
     * its AllocationSize (MS-FSA 2.1.5.12.8).  Nothing is compressed, so it is
     * the AllocationSize itself: 0 for a directory, as above, and below
     * EndOfFile for a sparse file with holes. */
    smb_attr->smb_alloc_size = ((attr->va_mode & S_IFMT) == S_IFDIR) ?
        0 : chimera_smb_alloc_size(attr);
    smb_attr->smb_attr_mask |= SMB_ATTR_ALLOC_SIZE;

    /* Compression (not tracked in VFS) */
    smb_attr->smb_compression_format    = 0; /* COMPRESSION_FORMAT_NONE */
    smb_attr->smb_compression_unit_size = 0;
    smb_attr->smb_attr_mask            |= SMB_ATTR_COMPRESSION;
} /* chimera_smb_marshal_compression_attrs */

static inline void
chimera_smb_marshal_access_attrs(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Access flags (not tracked in VFS) */
    smb_attr->smb_access_flags = 0;
    smb_attr->smb_attr_mask   |= SMB_ATTR_ACCESS_FLAGS;
} /* chimera_smb_marshal_access_attrs */

/* Main marshal functions for each information class */

/* Marshal for FileAllInformation (0x12) - the complete set */
static inline void
chimera_smb_marshal_attrs(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Reset the attribute mask */
    smb_attr->smb_attr_mask = 0;

    /* Marshal all attributes by calling each helper function */
    chimera_smb_marshal_basic_attrs(attr, smb_attr);
    chimera_smb_marshal_standard_attrs(attr, smb_attr);
    chimera_smb_marshal_internal_attrs(attr, smb_attr);
    chimera_smb_marshal_ea_attrs(attr, smb_attr);
    chimera_smb_marshal_compression_attrs(attr, smb_attr);
    chimera_smb_marshal_access_attrs(attr, smb_attr);
} /* chimera_smb_marshal_attrs */

/* Marshal for FileBasicInformation (0x04) */
static inline void
chimera_smb_marshal_basic_info(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Reset the attribute mask */
    smb_attr->smb_attr_mask = 0;

    /* Only include basic attributes */
    chimera_smb_marshal_basic_attrs(attr, smb_attr);
} /* chimera_smb_marshal_basic_info */

/* Marshal for FileStandardInformation (0x05) */
static inline void
chimera_smb_marshal_standard_info(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Reset the attribute mask */
    smb_attr->smb_attr_mask = 0;

    /* Only include standard attributes */
    chimera_smb_marshal_standard_attrs(attr, smb_attr);

    /* FileStandardInformation's Directory byte (MS-FSCC 2.4.41) is derived
     * from smb_attributes, which marshal_standard_attrs does not set and
     * SMB_ATTR_MASK_STANDARD does not require -- so the append-time assert
     * could not catch it and a STANDALONE FileStandardInformation query
     * reported whatever the reused request memory happened to hold in that
     * field (FileAllInformation was correct, because it marshals every
     * attribute).  Fill the attribute word the same way FileBasicInformation
     * does and then drop the timestamp mask bits this class does not carry,
     * exactly as marshal_attribute_tag_info does. */
    chimera_smb_marshal_basic_attrs(attr, smb_attr);
    smb_attr->smb_attr_mask &= ~(SMB_ATTR_CRTTIME | SMB_ATTR_ATIME |
                                 SMB_ATTR_MTIME | SMB_ATTR_CTIME);
} /* chimera_smb_marshal_standard_info */

/* Marshal for FileInternalInformation (0x06) */
static inline void
chimera_smb_marshal_internal_info(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Reset the attribute mask */
    smb_attr->smb_attr_mask = 0;

    /* Only include internal attributes */
    chimera_smb_marshal_internal_attrs(attr, smb_attr);
} /* chimera_smb_marshal_internal_info */

/* Marshal for FileEaInformation (0x07) */
static inline void
chimera_smb_marshal_ea_info(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Reset the attribute mask */
    smb_attr->smb_attr_mask = 0;

    /* Only include EA attributes */
    chimera_smb_marshal_ea_attrs(attr, smb_attr);
} /* chimera_smb_marshal_ea_info */

/* Marshal for FileCompressionInformation (0x0C) */
static inline void
chimera_smb_marshal_compression_info(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Reset the attribute mask */
    smb_attr->smb_attr_mask = 0;

    /* Only include compression attributes */
    chimera_smb_marshal_compression_attrs(attr, smb_attr);
} /* chimera_smb_marshal_compression_info */

/* Marshal for FileAttributeTagInformation (0x23) */
static inline void
chimera_smb_marshal_attribute_tag_info(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Reset the attribute mask */
    smb_attr->smb_attr_mask = 0;

    chimera_smb_marshal_basic_attrs(attr, smb_attr);

    /* marshal_basic_attrs only sets a reparse tag for special files; a
     * regular file or directory is simply not a reparse point, so report
     * ReparseTag 0 (MS-FSCC 2.4.6) rather than leaving the attribute unset
     * and tripping the required-attribute assert at append time. */
    if (!(smb_attr->smb_attr_mask & SMB_ATTR_REPARSE_TAG)) {
        smb_attr->smb_reparse_tag = 0;
        smb_attr->smb_attr_mask  |= SMB_ATTR_REPARSE_TAG;
    }

    /* Clear the timestamp masks since we're not including them */
    smb_attr->smb_attr_mask &= ~(SMB_ATTR_CRTTIME | SMB_ATTR_ATIME |
                                 SMB_ATTR_MTIME | SMB_ATTR_CTIME);
} /* chimera_smb_marshal_attribute_tag_info */

/* Marshal for FileNetworkOpenInformation (0x22) */
static inline void
chimera_smb_marshal_network_open_info(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_attrs       *smb_attr)
{
    /* Reset the attribute mask */
    smb_attr->smb_attr_mask = 0;

    chimera_smb_marshal_basic_attrs(attr, smb_attr);

    /* A directory's data stream has no size; report 0/0 like FileStandardInformation
     * (MS-FSCC 2.4.40), not the backend's internal directory size. */
    smb_attr->smb_alloc_size = ((attr->va_mode & S_IFMT) == S_IFDIR) ?
        0 : chimera_smb_alloc_size(attr);
    smb_attr->smb_attr_mask |= SMB_ATTR_ALLOC_SIZE;

    smb_attr->smb_size = ((attr->va_mode & S_IFMT) == S_IFDIR) ?
        0 : attr->va_size;
    smb_attr->smb_attr_mask |= SMB_ATTR_SIZE;
} /* chimera_smb_marshal_network_open_info */

static inline void
chimera_smb_marshal_fs_full_size_info(
    const struct chimera_vfs_attrs *attr,
    struct chimera_smb_fs_attrs    *smb_attr)
{

    smb_attr->smb_total_allocation_units            = attr->va_fs_space_total >> 12;
    smb_attr->smb_caller_available_allocation_units = attr->va_fs_space_avail >> 12;
    smb_attr->smb_actual_available_allocation_units = attr->va_fs_space_free >> 12;
    smb_attr->smb_sectors_per_allocation_unit       = 8;
    smb_attr->smb_bytes_per_sector                  = 512;

} /* chimera_smb_marshal_fs_full_size_info */

/* A timestamp field in a SET FileBasicInformation request carries one of
 * three sentinel values that all mean "do not change this field":
 *   0                 (NTTIME_OMIT)   - leave unchanged
 *   0xFFFFFFFFFFFFFFFF (NTTIME_FREEZE) - leave unchanged, stop auto-updates
 *   0xFFFFFFFFFFFFFFFE (NTTIME_THAW)   - leave unchanged, resume auto-updates
 * Any other value is a real timestamp to store.  (MS-FSCC 2.4.7; the
 * freeze/thaw values are exercised by smbtorture's smb2.timestamps.) */
static inline int
chimera_smb_time_is_omit(uint64_t nttime)
{
    return nttime == 0 ||
           nttime == UINT64_MAX ||
           nttime == UINT64_MAX - 1;
} /* chimera_smb_time_is_omit */

static inline void
chimera_smb_unmarshal_basic_info(
    const struct chimera_smb_attrs *smb_attrs,
    struct chimera_vfs_attrs       *attr)
{
    attr->va_req_mask = 0;
    attr->va_set_mask = 0;

    /* MS-FSCC 2.4.7 FileBasicInformation: a non-zero timestamp replaces the
     * stored value; a zero (or freeze/thaw sentinel) means "don't change".
     * Carry every time field through to the backend even when it is omitted,
     * using the TIME_OMIT sentinel, which a backend treats as "preserve": a
     * time field that is absent altogether leaves the backend free to stamp
     * the ChangeTime, as it does for any other metadata write.  That is right
     * only when the set is a change the handle has not taken the ChangeTime
     * away from, which the caller knows and this function does not (see
     * chimera_smb_set_info_basic_change_time). */
    if (!chimera_smb_time_is_omit(smb_attrs->smb_atime)) {
        chimera_nt_to_epoch(smb_attrs->smb_atime, &attr->va_atime);
    } else {
        attr->va_atime.tv_sec  = 0;
        attr->va_atime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
    }
    attr->va_req_mask |= CHIMERA_VFS_ATTR_ATIME;
    attr->va_set_mask |= CHIMERA_VFS_ATTR_ATIME;

    if (!chimera_smb_time_is_omit(smb_attrs->smb_mtime)) {
        chimera_nt_to_epoch(smb_attrs->smb_mtime, &attr->va_mtime);
    } else {
        attr->va_mtime.tv_sec  = 0;
        attr->va_mtime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
    }
    attr->va_req_mask |= CHIMERA_VFS_ATTR_MTIME;
    attr->va_set_mask |= CHIMERA_VFS_ATTR_MTIME;

    if (!chimera_smb_time_is_omit(smb_attrs->smb_ctime)) {
        chimera_nt_to_epoch(smb_attrs->smb_ctime, &attr->va_ctime);
    } else {
        attr->va_ctime.tv_sec  = 0;
        attr->va_ctime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
    }
    attr->va_req_mask |= CHIMERA_VFS_ATTR_CTIME;
    attr->va_set_mask |= CHIMERA_VFS_ATTR_CTIME;

    if (!chimera_smb_time_is_omit(smb_attrs->smb_crttime)) {
        chimera_nt_to_epoch(smb_attrs->smb_crttime, &attr->va_btime);
    } else {
        attr->va_btime.tv_sec  = 0;
        attr->va_btime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
    }
    attr->va_req_mask |= CHIMERA_VFS_ATTR_BTIME;
    attr->va_set_mask |= CHIMERA_VFS_ATTR_BTIME;

    /* A FileAttributes value of 0 means "no change" (MS-FSCC 2.4.7); any
     * non-zero value replaces the persisted DOS attribute set. */
    if (smb_attrs->smb_attributes != 0) {
        attr->va_dos_attributes = smb_attrs->smb_attributes & SMB_DOS_ATTR_SETTABLE;
        attr->va_req_mask      |= CHIMERA_VFS_ATTR_DOS_ATTRIBUTES;
        attr->va_set_mask      |= CHIMERA_VFS_ATTR_DOS_ATTRIBUTES;
    }
} // chimera_smb_unmarshal_basic_info

static inline void
chimera_smb_unmarshal_end_of_file_info(
    const struct chimera_smb_attrs *smb_attrs,
    struct chimera_vfs_attrs       *attr)
{
    attr->va_req_mask = 0;
    attr->va_set_mask = 0;

    attr->va_size      = smb_attrs->smb_size;
    attr->va_req_mask |= CHIMERA_VFS_ATTR_SIZE;
    attr->va_set_mask |= CHIMERA_VFS_ATTR_SIZE;
} // chimera_smb_unmarshal_end_of_file_info

/* The parse_*_info helpers below read a client-supplied SET_INFO buffer.  They
 * use the bounds-checked cursor readers and return -1 (without aborting) when
 * the buffer is shorter than the information class requires, so the caller can
 * answer STATUS_INFO_LENGTH_MISMATCH instead of crashing the server. */
static inline int
chimera_smb_parse_basic_info(
    struct evpl_iovec_cursor *cursor,
    struct chimera_smb_attrs *attrs)
{
    int rc = 0;

    rc |= evpl_iovec_cursor_try_get_uint64(cursor, &attrs->smb_crttime);
    rc |= evpl_iovec_cursor_try_get_uint64(cursor, &attrs->smb_atime);
    rc |= evpl_iovec_cursor_try_get_uint64(cursor, &attrs->smb_mtime);
    rc |= evpl_iovec_cursor_try_get_uint64(cursor, &attrs->smb_ctime);
    rc |= evpl_iovec_cursor_try_get_uint32(cursor, &attrs->smb_attributes);

    if (rc) {
        return -1;
    }

    attrs->smb_attr_mask |= SMB_ATTR_CRTTIME | SMB_ATTR_ATIME | SMB_ATTR_MTIME | SMB_ATTR_CTIME | SMB_ATTR_ATTRIBUTES;
    return 0;
} /* chimera_smb_parse_basic_info */

static inline int
chimera_smb_parse_disposition_info(
    struct evpl_iovec_cursor *cursor,
    struct chimera_smb_attrs *attrs)
{
    if (evpl_iovec_cursor_try_get_uint8(cursor, &attrs->smb_disposition)) {
        return -1;
    }
    attrs->smb_disposition_posix = 0;
    attrs->smb_attr_mask        |= SMB_ATTR_DISPOSITION;
    return 0;
} /* chimera_smb_parse_disposition_info */

static inline int
chimera_smb_parse_disposition_info_ex(
    struct evpl_iovec_cursor *cursor,
    struct chimera_smb_attrs *attrs)
{
    uint32_t flags;

    if (evpl_iovec_cursor_try_get_uint32(cursor, &flags)) {
        return -1;
    }
    /* FILE_DISPOSITION_DELETE and FILE_DISPOSITION_POSIX_SEMANTICS
     * (MS-FSCC 2.4.12). */
    attrs->smb_disposition       = (flags & 0x01) ? 1 : 0;
    attrs->smb_disposition_posix = (flags & 0x02) ? 1 : 0;
    attrs->smb_attr_mask        |= SMB_ATTR_DISPOSITION;
    return 0;
} /* chimera_smb_parse_disposition_info_ex */

static inline int
chimera_smb_parse_position_info(
    struct evpl_iovec_cursor *cursor,
    struct chimera_smb_attrs *attrs)
{
    if (evpl_iovec_cursor_try_get_uint64(cursor, &attrs->smb_position)) {
        return -1;
    }
    attrs->smb_attr_mask |= SMB_ATTR_POSITION;
    return 0;
} /* chimera_smb_parse_position_info */

static inline int
chimera_smb_parse_end_of_file_info(
    struct evpl_iovec_cursor *cursor,
    struct chimera_smb_attrs *attrs)
{
    if (evpl_iovec_cursor_try_get_uint64(cursor, &attrs->smb_size)) {
        return -1;
    }
    attrs->smb_attr_mask |= SMB_ATTR_SIZE;
    return 0;
} /* chimera_smb_parse_end_of_file_info */


/* Append functions for serializing attributes - these enforce required fields */

/* Helper functions to append specific information classes */
static inline void
chimera_smb_append_basic_info(
    struct evpl_iovec_cursor       *cursor,
    const struct chimera_smb_attrs *attrs)
{
    chimera_vfs_abort_if((attrs->smb_attr_mask & SMB_ATTR_MASK_BASIC) != SMB_ATTR_MASK_BASIC,
                         "Missing required basic attributes: mask=%llx, required=%llx",
                         (unsigned long long) attrs->smb_attr_mask,
                         (unsigned long long) SMB_ATTR_MASK_BASIC);

    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_crttime);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_atime);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_mtime);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_ctime);
    evpl_iovec_cursor_append_uint32(cursor, attrs->smb_attributes);
    evpl_iovec_cursor_append_uint32(cursor, 0); /* Reserved */
} /* chimera_smb_append_basic_info */

static inline void
chimera_smb_append_standard_info(
    struct evpl_iovec_cursor       *cursor,
    struct chimera_smb_open_file   *open_file,
    const struct chimera_smb_attrs *attrs)
{
    chimera_vfs_abort_if((attrs->smb_attr_mask & SMB_ATTR_MASK_STANDARD) != SMB_ATTR_MASK_STANDARD,
                         "Missing required standard attributes: mask=%llx, required=%llx",
                         (unsigned long long) attrs->smb_attr_mask,
                         (unsigned long long) SMB_ATTR_MASK_STANDARD);

    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_alloc_size);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_size);
    evpl_iovec_cursor_append_uint32(cursor, attrs->smb_link_count);
    /* DeletePending belongs to the file, not the handle (MS-FSA
     * Open.Link.IsDeleted): a disposition set through one open is seen through
     * every other open of the file (IFSTest DispositionInformationTest).  A
     * named-stream open's pending delete removes only that stream, so it is
     * reported on that handle alone. */
    evpl_iovec_cursor_append_uint8(cursor,
                                   (open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_DELETE_ON_CLOSE) ||
                                   (!(open_file->flags & CHIMERA_SMB_OPEN_FILE_FLAG_STREAM) &&
                                    chimera_vfs_state_is_delete_pending(open_file->share_file_state)));
    evpl_iovec_cursor_append_uint8(cursor, !!(attrs->smb_attributes & SMB2_FILE_ATTRIBUTE_DIRECTORY));
    evpl_iovec_cursor_append_uint16(cursor, 0); /* Reserved */
} /* chimera_smb_append_standard_info */

static inline void
chimera_smb_append_internal_info(
    struct evpl_iovec_cursor       *cursor,
    const struct chimera_smb_attrs *attrs)
{
    chimera_vfs_abort_if((attrs->smb_attr_mask & SMB_ATTR_MASK_INTERNAL) != SMB_ATTR_MASK_INTERNAL,
                         "Missing required internal attributes: mask=%llx, required=%llx",
                         (unsigned long long) attrs->smb_attr_mask,
                         (unsigned long long) SMB_ATTR_MASK_INTERNAL);

    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_ino);
} /* chimera_smb_append_internal_info */

static inline void
chimera_smb_append_ea_info(
    struct evpl_iovec_cursor       *cursor,
    const struct chimera_smb_attrs *attrs)
{
    chimera_vfs_abort_if((attrs->smb_attr_mask & SMB_ATTR_MASK_EA) != SMB_ATTR_MASK_EA,
                         "Missing required EA attributes: mask=%llx, required=%llx",
                         (unsigned long long) attrs->smb_attr_mask,
                         (unsigned long long) SMB_ATTR_MASK_EA);

    evpl_iovec_cursor_append_uint32(cursor, attrs->smb_ea_size);
} /* chimera_smb_append_ea_info */

static inline void
chimera_smb_append_compression_info(
    struct evpl_iovec_cursor       *cursor,
    const struct chimera_smb_attrs *attrs)
{
    chimera_vfs_abort_if((attrs->smb_attr_mask & SMB_ATTR_MASK_COMPRESSION) != SMB_ATTR_MASK_COMPRESSION,
                         "Missing required compression attributes: mask=%llx, required=%llx",
                         (unsigned long long) attrs->smb_attr_mask,
                         (unsigned long long) SMB_ATTR_MASK_COMPRESSION);

    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_alloc_size); /* CompressedFileSize */
    evpl_iovec_cursor_append_uint16(cursor, attrs->smb_compression_format);
    evpl_iovec_cursor_append_uint8(cursor, 0); /* CompressionUnitShift */
    evpl_iovec_cursor_append_uint8(cursor, 0); /* ChunkShift */
    evpl_iovec_cursor_append_uint8(cursor, 0); /* ClusterShift */
    evpl_iovec_cursor_append_uint8(cursor, 0); /* Reserved1 */
    evpl_iovec_cursor_append_uint16(cursor, 0); /* Reserved2 */
} /* chimera_smb_append_compression_info */

static inline void
chimera_smb_append_attribute_tag_info(
    struct evpl_iovec_cursor       *cursor,
    const struct chimera_smb_attrs *attrs)
{
    chimera_vfs_abort_if((attrs->smb_attr_mask & SMB_ATTR_MASK_ATTRIBUTE_TAG) != SMB_ATTR_MASK_ATTRIBUTE_TAG,
                         "Missing required attribute tag attributes: mask=%llx, required=%llx",
                         (unsigned long long) attrs->smb_attr_mask,
                         (unsigned long long) SMB_ATTR_MASK_ATTRIBUTE_TAG);

    evpl_iovec_cursor_append_uint32(cursor, attrs->smb_attributes);
    evpl_iovec_cursor_append_uint32(cursor, attrs->smb_reparse_tag);
} /* chimera_smb_append_attribute_tag_info */

static inline void
chimera_smb_append_network_open_info(
    struct evpl_iovec_cursor       *cursor,
    const struct chimera_smb_attrs *attrs)
{
    chimera_vfs_abort_if((attrs->smb_attr_mask & SMB_ATTR_MASK_NETWORK_OPEN) != SMB_ATTR_MASK_NETWORK_OPEN,
                         "Missing required network open attributes: mask=%llx, required=%llx",
                         (unsigned long long) attrs->smb_attr_mask,
                         (unsigned long long) SMB_ATTR_MASK_NETWORK_OPEN);

    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_crttime);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_atime);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_mtime);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_ctime);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_alloc_size);
    evpl_iovec_cursor_append_uint64(cursor, attrs->smb_size);
    evpl_iovec_cursor_append_uint32(cursor, attrs->smb_attributes);
    evpl_iovec_cursor_append_uint32(cursor, 0); /* Reserved */
} /* chimera_smb_append_network_open_info */

static inline void
chimera_smb_append_null_network_open_info_null(struct evpl_iovec_cursor *cursor)
{
    evpl_iovec_cursor_append_uint64(cursor, 0);
    evpl_iovec_cursor_append_uint64(cursor, 0);
    evpl_iovec_cursor_append_uint64(cursor, 0);
    evpl_iovec_cursor_append_uint64(cursor, 0);
    evpl_iovec_cursor_append_uint64(cursor, 0);
    evpl_iovec_cursor_append_uint64(cursor, 0);
    evpl_iovec_cursor_append_uint32(cursor, 0);
    evpl_iovec_cursor_append_uint32(cursor, 0);     /* Reserved */
} // chimera_smb_append_null_network_open_info_null

/* Append a FILE_NAME_INFORMATION: FileNameLength and the UTF-8 name converted
 * to UTF-16LE.  The conversion is bounded by the bytes left in the current
 * iovec (less one, so the cursor never lands exactly on its end), and the
 * length is the number of bytes written. */
static inline void
chimera_smb_append_name(
    struct evpl_iovec_cursor     *cursor,
    struct chimera_smb_iconv_ctx *iconv_ctx,
    const char                   *name,
    uint32_t                      name_len)
{
    uint32_t len = chimera_smb_utf16le_len(name, name_len);
    uint32_t room;
    int      rc;

    evpl_iovec_cursor_zero(cursor, (4 - (cursor->consumed & 3)) & 3);
    room = cursor->iov->length - cursor->offset - 4;
    rc   = chimera_smb_utf8_to_utf16le(iconv_ctx, name, name_len,
                                       (uint16_t *) ((char *) evpl_iovec_cursor_data(cursor) + 4),
                                       len < room ? len : (room ? room - 1 : 0));
    len = rc > 0 ? (uint32_t) rc : 0;
    evpl_iovec_cursor_append_uint32(cursor, len);
    evpl_iovec_cursor_skip(cursor, len);
} /* chimera_smb_append_name */

/* Append for FileAllInformation using the other append functions */
static inline void
chimera_smb_append_all_info(
    struct chimera_smb_iconv_ctx   *iconv_ctx,
    struct evpl_iovec_cursor       *cursor,
    struct chimera_smb_open_file   *open_file,
    const struct chimera_smb_attrs *attrs)
{
    chimera_smb_append_basic_info(cursor, attrs);
    chimera_smb_append_standard_info(cursor, open_file, attrs);
    chimera_smb_append_internal_info(cursor, attrs);
    chimera_smb_append_ea_info(cursor, attrs);

    /* FileAccessInformation: the access mask actually granted on this handle
     * (smb2.getinfo.granted reads this from FileAllInformation). */
    evpl_iovec_cursor_append_uint32(cursor, open_file->granted_access);
    evpl_iovec_cursor_append_uint64(cursor, open_file->position);

    /* FileModeInformation: no special open-mode flags tracked. */
    evpl_iovec_cursor_append_uint32(cursor, 0);

    /* FileAlignmentInformation: FILE_BYTE_ALIGNMENT (0) -- no alignment
     * requirement for buffered I/O (matches the standalone
     * FileAlignmentInformation path; 4095/0xFFF is not a valid
     * AlignmentRequirement value and trips strict clients). */
    evpl_iovec_cursor_append_uint32(cursor, 0);

    /* Name Info: FileNameInformation (MS-FSCC 2.1.7).  FileNameLength is the
     * length in bytes of the UTF-16LE name, followed by the name itself —
     * the path relative to the share root (backslash separated, no leading
     * separator), converted to UTF-16LE. */
    {
        uint16_t *nb;

        if (open_file->full_path_len == 0) {
            /* Share root: Windows reports the FileAllInformation name as "\"
             * (a single backslash).  An empty name yields a 100-byte reply,
             * one byte below the Linux cifs client's 101-byte FILE_ALL_INFO
             * struct minimum, so the mount fails ("buffer length 100 smaller
             * than minimum size 101").  Note FileNormalizedNameInformation
             * keeps the empty root name (smb2.getinfo.normalized requires it). */
            evpl_iovec_cursor_append_uint32(cursor, 2);
            nb    = evpl_iovec_cursor_data(cursor);
            nb[0] = (uint16_t) '\\';
            evpl_iovec_cursor_skip(cursor, 2);
        } else {
            chimera_smb_append_name(cursor, iconv_ctx,
                                    open_file->full_path, open_file->full_path_len);
        }
    }

} /* chimera_smb_append_all_info */