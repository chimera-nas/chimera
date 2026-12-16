// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#ifdef _WIN32
#include "common/platform.h"
#else // ifdef _WIN32
#include <sys/sysmacros.h>
#endif // ifdef _WIN32
#include <sys/xattr.h>
#include <fcntl.h>

#include "common/logging.h"
#include "vfs/sdk/vfs_varint.h"
#include "vfs/sdk/vfs_fh.h"
#include "vfs/sdk/vfs_xattr_name.h"
#include "vfs/vfs_fsid.h"

#define chimera_linux_debug(...) chimera_debug("linux", \
                                               __FILE__, \
                                               __LINE__, \
                                               __VA_ARGS__)
#define chimera_linux_info(...)  chimera_info("linux", \
                                              __FILE__, \
                                              __LINE__, \
                                              __VA_ARGS__)
#define chimera_linux_error(...) chimera_error("linux", \
                                               __FILE__, \
                                               __LINE__, \
                                               __VA_ARGS__)
#define chimera_linux_fatal(...) chimera_fatal("linux", \
                                               __FILE__, \
                                               __LINE__, \
                                               __VA_ARGS__)
#define chimera_linux_abort(...) chimera_abort("linux", \
                                               __FILE__, \
                                               __LINE__, \
                                               __VA_ARGS__)

#define chimera_linux_fatal_if(cond, ...) \
        chimera_fatal_if(cond, "linux", __FILE__, __LINE__, __VA_ARGS__)

#define chimera_linux_abort_if(cond, ...) \
        chimera_abort_if(cond, "linux", __FILE__, __LINE__, __VA_ARGS__)

/* The statx(2) request mask both passthrough backends use for attributes.
 * STATX_BTIME rides along with the basic set: ext4/xfs/btrfs track a birth
 * time and the mapper needs it to fill va_btime (SMB CreationTime, NFSv4
 * time_create).  Asking for it costs nothing on filesystems that do not have
 * one -- the kernel simply leaves the bit clear in stx_mask. */
#define CHIMERA_LINUX_STATX_MASK (STATX_BASIC_STATS | STATX_BTIME)

#define TERM_STR(name, str, len, scratch) \
        char *(name) = scratch; \
        scratch     += (len) + 1; \
        memcpy((name), (str), (len)); \
        (name)[(len)] = '\0';

struct chimera_linux_mount {
    int                   mount_id;
    int                   mount_fd;
    struct UT_hash_handle hh;
};

struct chimera_linux_mount_table {
    struct chimera_linux_mount *mounts;
};

static inline enum chimera_vfs_error
chimera_linux_errno_to_status(int err)
{
    switch (err) {
        case 0:
            return CHIMERA_VFS_OK;
        case EPERM:
            return CHIMERA_VFS_EPERM;
        case ENOENT:
            return CHIMERA_VFS_ENOENT;
        case EIO:
            return CHIMERA_VFS_EIO;
        case ENXIO:
            return CHIMERA_VFS_ENXIO;
        case EAGAIN:
            return CHIMERA_VFS_EAGAIN;
        case ETXTBSY:
            /* An open for write, or a truncate, of a file being executed
             * on the host: the caller may not write it, and may still open it
             * to read. */
            return CHIMERA_VFS_EACCES;
        case EACCES:
            return CHIMERA_VFS_EACCES;
        case EFAULT:
            return CHIMERA_VFS_EFAULT;
        case EEXIST:
            return CHIMERA_VFS_EEXIST;
        case EXDEV:
            return CHIMERA_VFS_EXDEV;
        case EMFILE:
            return CHIMERA_VFS_EMFILE;
        case ENOTDIR:
            return CHIMERA_VFS_ENOTDIR;
        case EISDIR:
            return CHIMERA_VFS_EISDIR;
        case EINVAL:
            return CHIMERA_VFS_EINVAL;
        case EFBIG:
            return CHIMERA_VFS_EFBIG;
        case ENOSPC:
            return CHIMERA_VFS_ENOSPC;
        case EROFS:
            return CHIMERA_VFS_EROFS;
        case EMLINK:
            return CHIMERA_VFS_EMLINK;
        case ENAMETOOLONG:
            return CHIMERA_VFS_ENAMETOOLONG;
        case ENOTEMPTY:
            return CHIMERA_VFS_ENOTEMPTY;
        case EOVERFLOW:
            return CHIMERA_VFS_EOVERFLOW;
        case EBADF:
            return CHIMERA_VFS_EBADF;
        case ENOTSUP:
            return CHIMERA_VFS_ENOTSUP;
        case EDQUOT:
            return CHIMERA_VFS_EDQUOT;
        case ESTALE:
            return CHIMERA_VFS_ESTALE;
        case ELOOP:
            return CHIMERA_VFS_ELOOP;
        case ENODATA:
            return CHIMERA_VFS_ENODATA;
        case ERANGE:
            return CHIMERA_VFS_ERANGE;
        default:
            chimera_linux_error("Unknown errno value: %d", err);
            return CHIMERA_VFS_UNSET;
    } /* switch */
} /* chimera_linux_errno_to_status */

/*
 * Status for a FAILED open-by-handle.  A file handle names an object, not a
 * path: when the kernel refuses to re-open one, the handle is STALE unless
 * the errno names a specific, still-meaningful condition.  Kernels vary in
 * their choice for a deleted object -- ESTALE, ENOENT, or newer inventions
 * the errno table does not carry -- and neither a name-flavored NOENT nor
 * the unmapped-errno fallback (which surfaces as SERVERFAULT on the wire)
 * is a correct answer for a handle.
 */
static inline enum chimera_vfs_error
chimera_linux_handle_open_status(int err)
{
    enum chimera_vfs_error status = chimera_linux_errno_to_status(err);

    switch (status) {
        case CHIMERA_VFS_ENOENT:
        case CHIMERA_VFS_UNSET:
            return CHIMERA_VFS_ESTALE;
        default:
            return status;
    } /* switch */
} /* chimera_linux_handle_open_status */

static inline void
chimera_linux_stat_to_attr(
    struct chimera_vfs_attrs *attr,
    struct stat              *st)
{

    attr->va_set_mask |= CHIMERA_VFS_ATTR_MASK_STAT;

    /* Compose the device id as major<<32|minor (the same convention as
     * va_rdev and the statx mapper below) rather than exposing the glibc
     * dev_t bit layout: the two mappers back the same handles, and object
     * identity checks compare va_dev across operations. */
    attr->va_dev   = ((uint64_t) major(st->st_dev) << 32) | minor(st->st_dev);
    attr->va_ino   = st->st_ino;
    attr->va_mode  = st->st_mode;
    attr->va_nlink = st->st_nlink;
    attr->va_uid   = st->st_uid;
    attr->va_gid   = st->st_gid;
    /* Canonical VFS rdev encoding (major << 32 | minor), matching the statx
     * path and the NFS server; the stat fallback must agree. */
    attr->va_rdev       = ((uint64_t) major(st->st_rdev) << 32) | minor(st->st_rdev);
    attr->va_size       = st->st_size;
    attr->va_space_used = st->st_blocks * 512;
    attr->va_atime      = st->st_atim;
    attr->va_mtime      = st->st_mtim;
    attr->va_ctime      = st->st_ctim;

    /* FSID is part of the statfs set but is also an ordinary per-file
     * attribute (NFSv3 post-op attrs carry it, and the attr cache needs it).
     * Map the device id to a stable per-filesystem fsid (see vfs_fsid.h) so it
     * is distinct per submount and survives server restarts; the map is a cheap
     * in-memory lookup, no fstatvfs() on the hot path. */
    if (attr->va_req_mask & CHIMERA_VFS_ATTR_FSID) {
        attr->va_set_mask |= CHIMERA_VFS_ATTR_FSID;
        attr->va_fsid      = chimera_vfs_fsid_for_dev(major(st->st_dev), minor(st->st_dev));
    }
} /* linux_stat_to_chimera_attr */

static inline void
chimera_linux_statx_to_attr(
    struct chimera_vfs_attrs *attr,
    struct statx             *stx)
{

    attr->va_set_mask |= CHIMERA_VFS_ATTR_MASK_STAT;

    attr->va_dev           = ((uint64_t) stx->stx_dev_major << 32) | stx->stx_dev_minor;
    attr->va_ino           = stx->stx_ino;
    attr->va_mode          = stx->stx_mode;
    attr->va_nlink         = stx->stx_nlink;
    attr->va_uid           = stx->stx_uid;
    attr->va_gid           = stx->stx_gid;
    attr->va_rdev          = ((uint64_t) stx->stx_rdev_major << 32) | stx->stx_rdev_minor;
    attr->va_size          = stx->stx_size;
    attr->va_space_used    = stx->stx_blocks * 512;
    attr->va_atime.tv_sec  = stx->stx_atime.tv_sec;
    attr->va_atime.tv_nsec = stx->stx_atime.tv_nsec;
    attr->va_mtime.tv_sec  = stx->stx_mtime.tv_sec;
    attr->va_mtime.tv_nsec = stx->stx_mtime.tv_nsec;
    attr->va_ctime.tv_sec  = stx->stx_ctime.tv_sec;
    attr->va_ctime.tv_nsec = stx->stx_ctime.tv_nsec;

    /* Birth time is optional in the VFS and optional in statx: only claim the
     * bit when the kernel actually returned one (ext4/xfs/btrfs do, tmpfs and
     * older kernels do not), so consumers keep their "not tracked" fallback
     * rather than reporting a zero creation time. */
    if ((attr->va_req_mask & CHIMERA_VFS_ATTR_BTIME) &&
        (stx->stx_mask & STATX_BTIME)) {
        attr->va_set_mask     |= CHIMERA_VFS_ATTR_BTIME;
        attr->va_btime.tv_sec  = stx->stx_btime.tv_sec;
        attr->va_btime.tv_nsec = stx->stx_btime.tv_nsec;
    }

    /* See chimera_linux_stat_to_attr: map the device id to a stable
     * per-filesystem fsid (vfs_fsid.h) rather than exposing the raw device
     * number, so it is distinct per submount and survives server restarts. */
    if (attr->va_req_mask & CHIMERA_VFS_ATTR_FSID) {
        attr->va_set_mask |= CHIMERA_VFS_ATTR_FSID;
        attr->va_fsid      = chimera_vfs_fsid_for_dev(stx->stx_dev_major, stx->stx_dev_minor);
    }
} /* io_uring_stat_to_chimera_attr */

static inline void
chimera_linux_statvfs_to_attr(
    struct chimera_vfs_attrs *attr,
    struct statvfs           *stvfs)
{

    /* FSID is intentionally NOT taken from statvfs f_fsid here: it is sourced
     * consistently from the device id in the stat path (see
     * chimera_linux_stat_to_attr), so that the FSID reported on the hot,
     * stat-only path matches the FSID reported alongside a full statfs.  This
     * helper claims only the statfs *value* bits. */
    attr->va_set_mask      |= CHIMERA_VFS_ATTR_MASK_STATFS_VALUES;
    attr->va_fs_space_total = stvfs->f_blocks * stvfs->f_bsize;
    attr->va_fs_space_free  = stvfs->f_bavail * stvfs->f_bsize;
    attr->va_fs_space_avail = attr->va_fs_space_free;
    attr->va_fs_space_used  = attr->va_fs_space_total - attr->va_fs_space_free;

    attr->va_fs_files_avail = stvfs->f_ffree;
    attr->va_fs_files_free  = stvfs->f_ffree;
    attr->va_fs_files_total = stvfs->f_files;
} /* linux_statvfs_to_chimera_attr */

static int
open_mount_path_by_id(int mount_id)
{
    int     mi_mount_id, found;
    char    mount_path[PATH_MAX];
    char   *linep;
    FILE   *fp;
    size_t  lsize;
    ssize_t nread;

    fp = fopen("/proc/self/mountinfo", "r");

    if (fp == NULL) {
        return EIO;
    }

    found = 0;

    linep = NULL;

    while (!found) {

        nread = getline(&linep, &lsize, fp);

        if (nread == -1) {
            break;
        }

        nread = sscanf(linep, "%d %*d %*s %*s %s", &mi_mount_id, mount_path);

        if (nread != 2) {
            exit(EXIT_FAILURE);
        }

        if (mi_mount_id == mount_id) {
            found = 1;
        }
    }

    free(linep);

    fclose(fp);

    if (!found) {
        errno = ENOENT;
        return -1;
    }

    return open(mount_path, O_RDONLY);
} /* open_mount_path_by_id */

/*
 * Get file handle for a linux filesystem object.
 *
 * If parent_fh is provided (non-NULL), copy mount_id from parent.
 * If parent_fh is NULL, this is a mount operation - use fsid from statvfs.
 */
static inline int
linux_get_fh(
    const void *parent_fh,
    int         fd,
    const char *path,
    void       *fh,
    uint32_t   *fh_len)
{
    uint8_t             buf[sizeof(struct file_handle) + MAX_HANDLE_SZ];
    struct file_handle *handle = (struct file_handle *) buf;
    uint8_t             fragment[32];   /* varint(mount_id) + varint(type) + handle */
    uint8_t            *frag_ptr = fragment;
    int                 rc;
    int                 mount_id;

    handle->handle_bytes = MAX_HANDLE_SZ;

    rc = name_to_handle_at(
        fd,
        path,
        handle,
        &mount_id,
        *path ? 0 : AT_EMPTY_PATH);

    if (rc < 0) {
        return -1;
    }

    /* Build fh_fragment: varint(mount_id) + varint(handle_type) + f_handle */
    frag_ptr += chimera_encode_uint32(mount_id, frag_ptr);
    frag_ptr += chimera_encode_uint32(handle->handle_type, frag_ptr);
    memcpy(frag_ptr, &handle->f_handle, handle->handle_bytes);
    frag_ptr += handle->handle_bytes;

    chimera_linux_abort_if(CHIMERA_VFS_MOUNT_ID_SIZE + (frag_ptr - fragment) > CHIMERA_VFS_FH_SIZE,
                           "Returned handle exceeds CHIMERA_VFS_FH_SIZE");

    if (parent_fh) {
        /* Copy mount_id from parent */
        *fh_len = chimera_vfs_encode_fh_parent(parent_fh, fragment, frag_ptr - fragment, fh);
    } else {
        /* Mount context: compute mount_id from fsid */
        struct statvfs stvfs;
        uint8_t        fsid_buf[CHIMERA_VFS_FSID_SIZE] = { 0 };

        rc = fstatvfs(fd, &stvfs);
        if (rc < 0) {
            return -1;
        }

        memcpy(fsid_buf, &stvfs.f_fsid, sizeof(stvfs.f_fsid));
        *fh_len = chimera_vfs_encode_fh_mount(fsid_buf, fragment, frag_ptr - fragment, fh);
    }

    return 0;
} /* linux_get_fh */

/*
 * Confirm this process can open_by_handle_at on dirfd.  name_to_handle_at
 * works unprivileged on ext4/xfs/btrfs; open_by_handle_at needs
 * CAP_DAC_READ_SEARCH.  A mount that can mint handles it cannot open is
 * useless, so the caller fails the mount with the probe errno (EPERM when
 * unprivileged; ENOTSUP when the filesystem cannot mint handles).
 *
 * Returns 0 on success.  On failure returns -1 with errno set.
 */
static inline int
linux_probe_open_by_handle(int dirfd)
{
    uint8_t             buf[sizeof(struct file_handle) + MAX_HANDLE_SZ];
    struct file_handle *handle = (struct file_handle *) buf;
    int                 mount_id;
    int                 fd;

    handle->handle_bytes = MAX_HANDLE_SZ;
    if (name_to_handle_at(dirfd, "", handle, &mount_id, AT_EMPTY_PATH) < 0) {
        return -1;
    }

    fd = open_by_handle_at(dirfd, handle, O_RDONLY);
    if (fd < 0) {
        return -1;
    }

    close(fd);
    return 0;
} /* linux_probe_open_by_handle */

static void
linux_mount_table_destroy(struct chimera_linux_mount_table *mount_table)
{
    struct chimera_linux_mount *mount;

#ifndef __clang_analyzer__

    /* HASH_DEL blows clangs mind so we disable this block under analyzer */

    while (mount_table->mounts) {
        mount = mount_table->mounts;
        close(mount->mount_fd);
        HASH_DEL(mount_table->mounts, mount);
        free(mount);
    }

#endif /* ifndef __clang_analyzer__ */


} /* linux_mount_table_destroy */

/*
 * Does `name` under `parent_fd` denote a symbolic link that an open carrying
 * `open_flags` would follow?
 *
 * The passthrough backends must answer this BEFORE handing such an open to
 * the host kernel.  A link body stored in the export is a path in the
 * EXPORT's namespace; an absolute one resolves from the HOST's root instead,
 * so the kernel answers for a file outside the export -- or ENOENT where
 * resolution inside it would have found the target or looped.  Both backends
 * hand the link itself back (O_PATH | O_NOFOLLOW) and let the engine resolve
 * it, which is what the in-engine backends do and what the POSIX model
 * predicts.
 */
static inline int
chimera_linux_leaf_is_symlink(
    int          parent_fd,
    const char  *name,
    unsigned int open_flags)
{
    struct stat lst;

    if (open_flags & (CHIMERA_VFS_OPEN_NOFOLLOW | CHIMERA_VFS_OPEN_PATH)) {
        return 0;
    }

    return fstatat(parent_fd, name, &lst, AT_SYMLINK_NOFOLLOW) == 0 &&
           S_ISLNK(lst.st_mode);
} /* chimera_linux_leaf_is_symlink */

/* Identity of a chimera mount's backing (root) directory, allocated at MOUNT
 * and handed back as mount_private, so per-op code can recognize the mount
 * root without holding an fd.
 *
 * UMOUNT frees it, but a process that exits with the mount still up never
 * issues one: chimera_vfs_destroy tears the delegation threads down before the
 * mount table, so no request can be dispatched by then, and
 * chimera_vfs_mount_table_destroy frees the mount without touching the
 * module-owned mount_private (it cannot -- the shape is the module's).  So
 * every mount left standing at teardown leaked this.  The other backends do
 * not: their mount_private points at a filesystem object owned by the module's
 * own registry, not at an allocation the mount alone owns.
 *
 * `next` threads them onto the module's shared list so module destroy can
 * sweep whatever UMOUNT did not, the same way it already sweeps ranges and
 * range_files. */
struct chimera_linux_mount_root {
    dev_t                            dev;
    ino_t                            ino;
    struct chimera_linux_mount_root *next;
};

/* True when `name` is ".." and `parent_fd` is the mount's root directory:
 * resolution must not escape the mount.  POSIX resolves the root's ".." to
 * the root itself; without the clamp a passthrough walks into the backing
 * store's parent (the scratch directory and its siblings). */
static inline int
linux_lookup_escapes_root(
    const void *mount_private,
    int         parent_fd,
    const char *name)
{
    const struct chimera_linux_mount_root *root = mount_private;
    struct stat                            pst;

    if (!root || strcmp(name, "..") != 0) {
        return 0;
    }

    return fstat(parent_fd, &pst) == 0 &&
           pst.st_dev == root->dev && pst.st_ino == root->ino;
} /* linux_lookup_escapes_root */

static inline int
linux_open_by_handle(
    struct chimera_linux_mount_table *mount_table,
    const void                       *fh,
    uint32_t                          fh_len,
    unsigned int                      flags)
{
    struct chimera_linux_mount *mount;
    uint32_t                    mount_id;
    uint32_t                    handle_type;
    uint8_t                     buf[sizeof(struct file_handle) + MAX_HANDLE_SZ];
    struct file_handle         *handle = (struct file_handle *) buf;
    const uint8_t              *fhp    = (const uint8_t *) fh + CHIMERA_VFS_MOUNT_ID_SIZE;

    fhp                 += chimera_decode_uint32(fhp, &mount_id);
    fhp                 += chimera_decode_uint32(fhp, &handle_type);
    handle->handle_type  = handle_type;
    handle->handle_bytes = fh_len - (fhp - (const uint8_t *) fh);
    memcpy(&handle->f_handle, fhp, handle->handle_bytes);

    HASH_FIND_INT(mount_table->mounts, &mount_id, mount);

    if (!mount) {
        mount           = calloc(1, sizeof(*mount));
        mount->mount_id = mount_id;
        mount->mount_fd = open_mount_path_by_id(mount_id);

        if (mount->mount_fd < 0) {
            free(mount);
            return -1;
        }

        HASH_ADD_INT(mount_table->mounts, mount_id, mount);
    }

    return open_by_handle_at(mount->mount_fd, handle, flags);
} /* linux_open_by_handle */

/*
 * SMB/OS-2 EaSize for a passthrough object: sum the FEALIST contribution of
 * every user.* xattr on the host filesystem (flistxattr + per-name length via
 * fgetxattr).  Only computed when CHIMERA_VFS_ATTR_EA_SIZE is requested (SMB EA
 * info classes), so NFS getattr/readdir never pay for it.
 */
static inline uint64_t
chimera_linux_ea_size_fd(int fd)
{
    char     names[4096];
    ssize_t  nlen     = flistxattr(fd, names, sizeof(names));
    ssize_t  off      = 0;
    uint64_t ea_size  = 0;
    uint32_t ea_count = 0;

    if (nlen <= 0) {
        return 0;
    }

    while (off < nlen) {
        const char *nm    = names + off;
        uint32_t    nmlen = strlen(nm);

        if (chimera_vfs_xattr_is_user(nm, nmlen)) {
            ssize_t vlen = fgetxattr(fd, nm, NULL, 0);

            if (vlen >= 0) {
                ea_size += chimera_vfs_xattr_ea_entry_size(
                    nmlen - CHIMERA_VFS_XATTR_USER_PREFIX_LEN, (uint32_t) vlen);
                ea_count++;
            }
        }
        off += nmlen + 1;
    }

    if (ea_count) {
        ea_size += CHIMERA_VFS_XATTR_EA_LIST_OVERHEAD;
    }
    return ea_size;
} /* chimera_linux_ea_size_fd */

/* Same, for a directory-relative child (readdir): open it (regular/dir only --
 * callers gate on the type to avoid opening devices), compute, close. */
static inline uint64_t
chimera_linux_ea_size_at(
    int         dirfd,
    const char *name)
{
    int      fd = openat(dirfd, name, O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC);
    uint64_t sz;

    if (fd < 0) {
        return 0;
    }
    sz = chimera_linux_ea_size_fd(fd);
    close(fd);
    return sz;
} /* chimera_linux_ea_size_at */

static inline void
chimera_linux_map_attrs(
    uint8_t                   fh_magic,
    struct chimera_vfs_attrs *attr,
    int                       fd)
{
    int            rc;
    struct statx   stx;
    struct statvfs stvfs;

    /* statx() rather than fstat(): same stats, one syscall, plus a birth time. */
    if (attr->va_req_mask & (CHIMERA_VFS_ATTR_MASK_STAT | CHIMERA_VFS_ATTR_FSID)) {

        rc = statx(fd, "", AT_EMPTY_PATH | AT_STATX_SYNC_AS_STAT,
                   CHIMERA_LINUX_STATX_MASK, &stx);

        if (rc) {
            return;
        }

        chimera_linux_statx_to_attr(attr, &stx);
    }

    if (attr->va_req_mask & CHIMERA_VFS_ATTR_MASK_STATFS_VALUES) {
        rc = fstatvfs(fd, &stvfs);

        if (rc == 0) {
            chimera_linux_statvfs_to_attr(attr, &stvfs);
        }
    }

    if (attr->va_req_mask & CHIMERA_VFS_ATTR_EA_SIZE) {
        attr->va_ea_size   = chimera_linux_ea_size_fd(fd);
        attr->va_set_mask |= CHIMERA_VFS_ATTR_EA_SIZE;
    }

} /* chimera_linux_map_attrs */

static inline void
chimera_linux_map_attrs_statx(
    uint8_t                   fh_magic,
    struct chimera_vfs_attrs *attr,
    int                       fd,
    struct statx             *stx)
{
    int            rc;
    struct statvfs stvfs;

    attr->va_set_mask = 0;

    if (attr->va_req_mask & (CHIMERA_VFS_ATTR_MASK_STAT | CHIMERA_VFS_ATTR_FSID)) {
        chimera_linux_statx_to_attr(attr, stx);
    }

    if (attr->va_req_mask & CHIMERA_VFS_ATTR_MASK_STATFS_VALUES) {
        rc = fstatvfs(fd, &stvfs);

        if (rc == 0) {
            chimera_linux_statvfs_to_attr(attr, &stvfs);
        }
    }

    if (attr->va_req_mask & CHIMERA_VFS_ATTR_EA_SIZE) {
        attr->va_ea_size   = chimera_linux_ea_size_fd(fd);
        attr->va_set_mask |= CHIMERA_VFS_ATTR_EA_SIZE;
    }

} /* chimera_linux_map_attrs */

static inline int
chimera_linux_map_child_attrs(
    uint8_t                     fh_magic,
    struct chimera_vfs_request *request,
    struct chimera_vfs_attrs   *attr,
    int                         dirfd,
    const char                 *name)
{
    int            rc;
    struct statx   stx;
    struct statvfs stvfs;
    int            stat_valid = 0;

    (void) fh_magic; /* No longer used, kept for API compatibility */

    attr->va_set_mask = 0;

    if (attr->va_req_mask & (CHIMERA_VFS_ATTR_MASK_STAT | CHIMERA_VFS_ATTR_FSID)) {

        /* statx() rather than fstatat(): same basic stats in one syscall, plus
         * the birth time that fstatat(2) cannot report. */
        rc = statx(dirfd, name, AT_SYMLINK_NOFOLLOW | AT_STATX_SYNC_AS_STAT,
                   CHIMERA_LINUX_STATX_MASK, &stx);

        if (rc) {
            return chimera_linux_errno_to_status(errno);
        }

        chimera_linux_statx_to_attr(attr, &stx);
        stat_valid = 1;
    }

    if (attr->va_req_mask & CHIMERA_VFS_ATTR_FH) {
        rc = linux_get_fh(request->fh, dirfd, name,
                          attr->va_fh,
                          &attr->va_fh_len);

        if (rc) {
            return chimera_linux_errno_to_status(errno);
        }

        attr->va_set_mask |= CHIMERA_VFS_ATTR_FH;
    }

    if (attr->va_req_mask & CHIMERA_VFS_ATTR_MASK_STATFS_VALUES) {
        rc = fstatvfs(dirfd, &stvfs);

        if (rc == 0) {
            chimera_linux_statvfs_to_attr(attr, &stvfs);
        }
    }

    if ((attr->va_req_mask & CHIMERA_VFS_ATTR_EA_SIZE) && stat_valid &&
        (S_ISREG(stx.stx_mode) || S_ISDIR(stx.stx_mode))) {
        attr->va_ea_size   = chimera_linux_ea_size_at(dirfd, name);
        attr->va_set_mask |= CHIMERA_VFS_ATTR_EA_SIZE;
    }

    return CHIMERA_VFS_OK;
} /* chimera_linux_map_child_attrs */

/* An inode-scoped remove (remove_at.match_child_fh) unlinks the name only
 * while it names the caller's file.  child_rc and r_removed_attr are what
 * chimera_linux_map_child_attrs read for the name just before the unlink: on
 * the host, not from the VFS caches, since a local process may have replaced
 * the name behind them.  Returns 1 when the request has been completed --
 * the name is gone (its lookup error), or names another file (left alone,
 * r_unmatched).  The check and the unlink that follows are two system calls:
 * Linux cannot unlink a name only if it names a given inode, so a replacement
 * made between them is not seen. */
static inline int
chimera_linux_remove_at_unmatched(
    struct chimera_vfs_request *request,
    int                         child_rc)
{
    const struct chimera_vfs_attrs *ra = &request->remove_at.r_removed_attr;

    if (!request->remove_at.match_child_fh || !request->remove_at.child_fh ||
        request->remove_at.child_fh_len <= 0) {
        return 0;
    }

    if (child_rc != CHIMERA_VFS_OK || !(ra->va_set_mask & CHIMERA_VFS_ATTR_FH)) {
        request->status = child_rc != CHIMERA_VFS_OK ? child_rc : CHIMERA_VFS_ENOENT;
        request->complete(request);
        return 1;
    }

    if (ra->va_fh_len != (uint32_t) request->remove_at.child_fh_len ||
        memcmp(ra->va_fh, request->remove_at.child_fh, ra->va_fh_len) != 0) {
        request->remove_at.r_unmatched = 1;
        request->status                = CHIMERA_VFS_OK;
        request->complete(request);
        return 1;
    }

    return 0;
} /* chimera_linux_remove_at_unmatched */

static inline int
chimera_linux_map_child_attrs_statx(
    uint8_t                     fh_magic,
    struct chimera_vfs_request *request,
    struct chimera_vfs_attrs   *attr,
    int                         dirfd,
    const char                 *name,
    struct statx               *stx)
{
    int            rc;
    struct statvfs stvfs;

    (void) fh_magic; /* No longer used, kept for API compatibility */

    if (attr->va_req_mask & (CHIMERA_VFS_ATTR_MASK_STAT | CHIMERA_VFS_ATTR_FSID)) {

        chimera_linux_statx_to_attr(attr, stx);
    }

    if (attr->va_req_mask & CHIMERA_VFS_ATTR_FH) {
        rc = linux_get_fh(request->fh, dirfd, name,
                          attr->va_fh,
                          &attr->va_fh_len);

        if (rc) {
            return chimera_linux_errno_to_status(errno);
        }

        attr->va_set_mask |= CHIMERA_VFS_ATTR_FH;
    }

    if (attr->va_req_mask & CHIMERA_VFS_ATTR_MASK_STATFS_VALUES) {
        rc = fstatvfs(dirfd, &stvfs);

        if (rc == 0) {
            chimera_linux_statvfs_to_attr(attr, &stvfs);
        }
    }

    if ((attr->va_req_mask & CHIMERA_VFS_ATTR_EA_SIZE) &&
        (S_ISREG(stx->stx_mode) || S_ISDIR(stx->stx_mode))) {
        attr->va_ea_size   = chimera_linux_ea_size_at(dirfd, name);
        attr->va_set_mask |= CHIMERA_VFS_ATTR_EA_SIZE;
    }

    return CHIMERA_VFS_OK;
} /* chimera_linux_map_child_attrs */

static inline uint64_t
chimera_linux_mtime_to_verifier(const struct stat *st)
{
    return ((uint64_t) st->st_mtim.tv_sec << 32) |
           ((uint64_t) st->st_mtim.tv_nsec & 0xFFFFFFFF);
} /* chimera_linux_mtime_to_verifier */

/* True when a setattr is exactly the utimensat(2) pattern Linux handles
 * differently from POSIX: one timestamp set to "now", the other omitted, and
 * nothing else in the request.  POSIX 2008 grants that change to any process
 * with write access (it is equivalent to a NULL times after an I/O), but
 * Linux treats it as an explicit set and insists on ownership, failing a
 * mere writer with EPERM (see utimensat(2) BUGS). */
static inline int
chimera_linux_times_now_omit(const struct chimera_vfs_attrs *attr)
{
    uint64_t tmask = attr->va_set_mask &
        (CHIMERA_VFS_ATTR_ATIME | CHIMERA_VFS_ATTR_MTIME);

    if (attr->va_set_mask != tmask || tmask == 0) {
        return 0;
    }

    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_ATIME) &&
        (attr->va_set_mask & CHIMERA_VFS_ATTR_MTIME)) {
        return (attr->va_atime.tv_nsec == CHIMERA_VFS_TIME_NOW &&
                attr->va_mtime.tv_nsec == CHIMERA_VFS_TIME_OMIT) ||
               (attr->va_atime.tv_nsec == CHIMERA_VFS_TIME_OMIT &&
                attr->va_mtime.tv_nsec == CHIMERA_VFS_TIME_NOW);
    }

    if (attr->va_set_mask & CHIMERA_VFS_ATTR_ATIME) {
        return attr->va_atime.tv_nsec == CHIMERA_VFS_TIME_NOW;
    }

    return attr->va_mtime.tv_nsec == CHIMERA_VFS_TIME_NOW;
} /* chimera_linux_times_now_omit */

/* POSIX-mode write-access check for the credential against the object behind
* fd.  faccessat(2) checks the real (or effective) uid, never the fsuid the
* modules impersonate with, so the class check is done here from the stat. */
static inline int
chimera_linux_cred_write_ok(
    int                            fd,
    const struct chimera_vfs_cred *cred)
{
    struct stat st;
    unsigned    shift;
    uint32_t    i;
    int         in_group;

    if (fstat(fd, &st) != 0) {
        return 0;
    }

    if (cred->uid == 0) {
        return 1;
    }

    if (st.st_uid == cred->uid) {
        shift = 6;
    } else {
        in_group = (st.st_gid == cred->gid);
        for (i = 0; !in_group && i < cred->ngids; i++) {
            in_group = (cred->gids[i] == st.st_gid);
        }
        shift = in_group ? 3 : 0;
    }

    return ((st.st_mode >> shift) & S_IWOTH) ? 1 : 0;
} /* chimera_linux_cred_write_ok */
