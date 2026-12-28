/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * SMB2 open-access probe: which access mode an SMB CREATE hands the backend,
 * and what the open is granted.
 *
 * CREATE opens the backend read-write only when DesiredAccess can write data
 * (FILE_WRITE_DATA, FILE_APPEND_DATA, GENERIC_WRITE, GENERIC_ALL,
 * MAXIMUM_ALLOWED); every other open is read-only.  A MAXIMUM_ALLOWED open the
 * backend refuses read-write is re-issued read-only, which is what keeps a
 * directory opened MAXIMUM_ALLOWED without FILE_DIRECTORY_FILE working on the
 * passthrough backends (their read-write open of a directory is O_RDWR, which
 * the kernel refuses with EISDIR).  That is why this probe runs on linux and
 * io_uring as well as memfs.
 *
 * Usage: smb2_open_access_probe [-b memfs|linux|io_uring]
 *
 * The passthrough backends mount a host directory, which must live on a
 * filesystem that supports name_to_handle_at: the probe roots it at
 * $CHIMERA_MBT_SCRATCH (default: the working directory) and exits 77 (skip)
 * when that filesystem cannot produce file handles.
 */

#include <errno.h>

#include "smb2_mbt_common.h"
#include "common/getopt.h"
#include "vfs/sdk/vfs_error.h"

#ifdef __linux__
#include <sys/xattr.h>
#endif /* ifdef __linux__ */
#ifndef _WIN32
/* The running-file case (fork, exec, ETXTBSY) is POSIX-only. */
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#endif /* ifndef _WIN32 */

static int failures = 0;

/* Cases cut short because the host changed under them (oa_still_txtbsy), as
 * opposed to a backend or host that cannot run them at all.  When nothing
 * failed, main exits 77 for these: ctest then reports the run as skipped, and
 * its JUnit record keeps the output, where a passing run's is cut to the first
 * 1 KiB. */
static int host_skips = 0;

#define CHECK(cond, ...)                             \
        do {                                         \
            if (cond) {                              \
                printf("ok   - " __VA_ARGS__);       \
                printf("\n");                        \
            } else {                                 \
                printf("FAIL - " __VA_ARGS__);       \
                printf("\n");                        \
                failures++;                          \
            }                                        \
        } while (0)

#define OA_GENERIC_WRITE          0x40000000u
#define OA_GENERIC_ALL            0x10000000u
#define OA_FILE_WRITE_DATA        0x00000002u
#define OA_FILE_APPEND_DATA       0x00000004u
#define OA_FILE_DELETE_CHILD      0x00000040u
#define OA_FILE_WRITE_ATTRIBUTES  0x00000100u
#define OA_FILE_ATTRIBUTE_DIR     0x00000010u
#define OA_ST_FILE_IS_A_DIRECTORY 0xC00000BAu

/* memfs keeps DOS attributes; the passthrough backends keep none, so the
 * READONLY cases run on memfs only. */
static int keeps_dos_attrs = 1;

/* CREATE with explicit options and file attributes.  With `mxac` non-NULL the
 * request carries an MxAc context and *mxac receives the reply's
 * MaximalAccess (MS-SMB2 2.2.14.2.5: QueryStatus, then MaximalAccess). */
static uint32_t
oa_open(
    struct smb2_conn       *c,
    const char             *name,
    uint32_t                disp,
    uint32_t                access,
    uint32_t                create_options,
    uint32_t                file_attributes,
    uint32_t               *mxac,
    struct smb2_create_out *out)
{
    static const uint8_t       mxac_tag[4] = { 'M', 'x', 'A', 'c' };
    struct smb2_cctx           ctx         = {
        .name     = mxac_tag,
        .name_len = 4,
        .data     = NULL,
        .data_len = 0,
    };
    const struct smb2_rsp_ctx *rsp;

    smb2c_send(c, smb2c_build_create_full(c, name, disp, access,
                                          MBT_FILE_SHARE_RWD, create_options,
                                          file_attributes, NULL,
                                          mxac ? &ctx : NULL, mxac ? 1 : 0));
    smb2c_wait(c);
    smb2c_parse_create(c, out);

    if (mxac && out->status == ST_SUCCESS) {
        rsp = smb2c_create_ctx_find(out, "MxAc");
        if (rsp && rsp->data_len >= 8 && g32(rsp->data, 0) == ST_SUCCESS) {
            *mxac = g32(rsp->data, 4);
        } else {
            *mxac = 0;
            CHECK(0, "%s: CREATE reply carries an MxAc context", name);
        }
    }
    return out->status;
} /* oa_open */

/* FileAccessInformation (MS-FSCC 2.4.1): the handle's granted access. */
static uint32_t
oa_access_info(
    struct smb2_conn *c,
    const uint8_t     fid[16])
{
    uint8_t  buf[16];
    uint32_t len = 0;
    uint32_t st  = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_ACCESS_INFO_T,
                                   fid, 0, buf, sizeof(buf), &len);

    CHECK(st == ST_SUCCESS && len == 4,
          "  QUERY FileAccessInformation -> 0x%08x (%u bytes)", st, len);
    return (st == ST_SUCCESS && len == 4) ? g32(buf, 0) : 0;
} /* oa_access_info */

/* SET_INFO FileBasicInformation with only FileAttributes set. */
static uint32_t
oa_set_attributes(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          attributes)
{
    uint8_t basic[40];

    memset(basic, 0, sizeof(basic));
    p32(basic, 32, attributes);
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, fid,
                         basic, sizeof(basic));
} /* oa_set_attributes */

/* ---- a file being executed on the server host ---------------------------
 *
 * The kernel refuses a write open of a running executable with ETXTBSY.  A
 * MAXIMUM_ALLOWED open of one is re-issued read-only and granted no data-write
 * right; an explicit data-write open is refused ACCESS_DENIED.  A server answer
 * that lets the file be written is excused only when the host has let go of
 * the running file by itself (oa_still_txtbsy).  Passthrough backends only:
 * `dir` is the shared host directory. */

#ifndef _WIN32

/* Copy /bin/sleep to `path` (named "sleep") as an executable every class may
 * write, so the session's MaximalAccess holds FILE_WRITE_DATA whoever owns the
 * copy.  *st receives the copy's identity. */
static int
oa_copy_sleep(
    const char  *path,
    struct stat *st)
{
    char    buf[65536];
    ssize_t n;
    int     in, out, ok = 1;

    in = open("/bin/sleep", O_RDONLY);
    if (in < 0) {
        return 0;
    }
    out = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (out < 0) {
        close(in);
        return 0;
    }
    while ((n = read(in, buf, sizeof(buf))) > 0) {
        if (write(out, buf, n) != n) {
            ok = 0;
            break;
        }
    }
    if (n < 0 || fchmod(out, 0777) < 0 || fstat(out, st) < 0) {
        ok = 0;
    }
    close(in);
    close(out);
    return ok;
} /* oa_copy_sleep */

/* Wait until a write open of `path` fails ETXTBSY (the child has exec'd it).
 * Returns 0 if it never does: the exec failed, or this kernel lets a running
 * executable be opened for write. */
static int
oa_wait_txtbsy(const char *path)
{
    struct timespec ts = { 0, 20 * 1000 * 1000 };
    int             fd, i;

    for (i = 0; i < 100; i++) {
        fd = open(path, O_WRONLY);
        if (fd < 0 && errno == ETXTBSY) {
            return 1;
        }
        if (fd >= 0) {
            close(fd);
        }
        nanosleep(&ts, NULL);
    }
    return 0;
} /* oa_wait_txtbsy */

/* If the child has ended, reap it, set *pid to -1, report how it ended as
 * found after `after`, and return 1; return 0 while it runs.  An exit status
 * of 127 is its exec failing: oa_wait_txtbsy then saw the host refuse only
 * while that exec was under way, and the case fails, as it does when the
 * exec fails before the opens.  Any other end (a signal, or sleep returning)
 * skips. */
static int
oa_child_ended(
    const char *path,
    pid_t      *pid,
    const char *after)
{
    int status = 0;

    if (waitpid(*pid, &status, WNOHANG) != *pid) {
        return 0;
    }
    *pid = -1;

    if (WIFEXITED(status) && WEXITSTATUS(status) == 127) {
        CHECK(0, "after %s the child had failed to exec %s (exit status 127)",
              after, path);
    } else if (WIFSIGNALED(status)) {
        printf("# skip running_file: after %s the child had been killed by "
               "signal %d\n", after, WTERMSIG(status));
        host_skips++;
    } else {
        printf("# skip running_file: after %s the child had exited (wait "
               "status 0x%x)\n", after, status);
        host_skips++;
    }
    return 1;
} /* oa_child_ended */

/* Whether the host still refuses a write open of `path` ETXTBSY, checked
 * after a server answer that let the file be written.  The checks below
 * expect a refusal only because the host refuses, so while it still does, the
 * answer is the server's fault: this returns 1 and the caller's check fails.
 *
 * Otherwise this returns 0 and the caller ends the case, which skips only when
 * the host has let go of the running file by itself: the child has ended
 * (other than by failing its exec), or a host write open of the very file the
 * child was started on (`copy`) now succeeds.  The server may then have been
 * right, and the case can no longer tell.  The file gone, replaced, or refused
 * for another reason is not that, and fails.
 *
 * A child found ended is reaped and *pid set to -1, so the caller does not
 * signal a pid that may have been reused. */
static int
oa_still_txtbsy(
    const char        *path,
    const struct stat *copy,
    pid_t             *pid,
    const char        *after)
{
    struct stat st;
    char        proc[64], exe[600];
    int         fd, err, same = 0;
    ssize_t     len;

    if (oa_child_ended(path, pid, after)) {
        return 0;
    }

    fd  = open(path, O_WRONLY);
    err = errno;
    if (fd < 0 && err == ETXTBSY) {
        return 1;
    }
    if (fd >= 0) {
        same = fstat(fd, &st) == 0 && st.st_dev == copy->st_dev &&
            st.st_ino == copy->st_ino;
        close(fd);
    }

    /* The child ending since the check above is what lets the open through. */
    if (oa_child_ended(path, pid, after)) {
        return 0;
    }

    if (fd < 0) {
        CHECK(0, "after %s a host write open of %s fails %s, not ETXTBSY",
              after, path, strerror(err));
        return 0;
    }
    if (!same) {
        CHECK(0, "after %s %s is no longer the file the child was started on",
              after, path);
        return 0;
    }

    snprintf(proc, sizeof(proc), "/proc/%d/exe", (int) *pid);
    len                    = readlink(proc, exe, sizeof(exe) - 1);
    err                    = errno;
    exe[len > 0 ? len : 0] = '\0';
    printf("# skip running_file: after %s a host write open of the file "
           "succeeds while the child runs %s%s\n", after,
           len > 0 ? exe : "a program /proc cannot name: ",
           len > 0 ? "" : strerror(err));
    host_skips++;
    return 0;
} /* oa_still_txtbsy */

static void
probe_running_file(
    struct smb2_conn *c,
    const char       *dir)
{
    struct smb2_create_out o;
    struct stat            copy;
    char                   path[600];
    uint8_t                out[4];
    uint32_t               st, ga, mx = 0, n = 0;
    pid_t                  pid;

    printf("# running_file\n");
    if (!dir || !dir[0]) {
        printf("# skip running_file: memfs has no host file to execute\n");
        return;
    }
    snprintf(path, sizeof(path), "%s/sleep", dir);
    if (!oa_copy_sleep(path, &copy)) {
        printf("# skip running_file: cannot copy /bin/sleep (%s)\n",
               strerror(errno));
        return;
    }

    pid = fork();
    if (pid < 0) {
        printf("# skip running_file: fork: %s\n", strerror(errno));
        return;
    }
    if (pid == 0) {
        /* Named "sleep": /bin/sleep may be a multi-call binary that picks the
         * program from its own file name. */
        char *const     argv[] = { (char *) "sleep", (char *) "30", NULL };
        struct timespec ts     = { 0, 5 * 1000 * 1000 };
        int             i;

        /* The parent's own write open of the file (oa_wait_txtbsy) makes an
         * exec that lands while it is held fail ETXTBSY: try again. */
        for (i = 0; i < 400; i++) {
            execv(path, argv);
            if (errno != ETXTBSY) {
                break;
            }
            nanosleep(&ts, NULL);
        }
        _exit(127);
    }

    if (!oa_wait_txtbsy(path)) {
        int status = 0;

        /* A child that is gone could not exec the copy (a noexec scratch
         * file system, say): that is not the kernel allowing the write. */
        if (waitpid(pid, &status, WNOHANG) == pid) {
            CHECK(0, "the child could not exec %s (wait status 0x%x)", path,
                  status);
            return;
        }
        printf("# skip running_file: a write open of the running file is not "
               "refused ETXTBSY here\n");
        goto out;
    }

    st = oa_open(c, "sleep", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, &mx, &o);
    CHECK(st == ST_SUCCESS, "OPEN running sleep MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        CHECK((mx & (OA_FILE_WRITE_DATA | OA_FILE_APPEND_DATA)) ==
              (OA_FILE_WRITE_DATA | OA_FILE_APPEND_DATA),
              "  MxAc includes WRITE_DATA and APPEND_DATA (0x%08x)", mx);
        ga = oa_access_info(c, o.file_id);
        if ((ga & (OA_FILE_WRITE_DATA | OA_FILE_APPEND_DATA)) &&
            !oa_still_txtbsy(path, &copy, &pid, "the MAXIMUM_ALLOWED open")) {
            smb2_close(c, o.file_id);
            goto out;
        }
        CHECK(ga == (mx & ~(OA_FILE_WRITE_DATA | OA_FILE_APPEND_DATA)),
              "  granted access 0x%08x == MxAc without WRITE_DATA, APPEND_DATA "
              "(0x%08x)", ga, mx & ~(OA_FILE_WRITE_DATA | OA_FILE_APPEND_DATA));
        st = smb2_read(c, o.file_id, 0, 4, out, &n);
        CHECK(st == ST_SUCCESS && n == 4, "  READ -> 0x%08x (%u bytes)", st, n);
        st = smb2_write(c, o.file_id, 0, "x", 1, NULL);
        CHECK(st == ST_ACCESS_DENIED, "  WRITE -> ACCESS_DENIED (0x%08x)", st);
        smb2_close(c, o.file_id);
    }

    st = oa_open(c, "sleep", MBT_FILE_OPEN, OA_FILE_WRITE_DATA,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
        if (!oa_still_txtbsy(path, &copy, &pid, "the FILE_WRITE_DATA open")) {
            goto out;
        }
    }
    CHECK(st == ST_ACCESS_DENIED, "OPEN running sleep FILE_WRITE_DATA -> "
          "ACCESS_DENIED (0x%08x)", st);

 out:
    if (pid > 0) {
        kill(pid, SIGKILL);
        waitpid(pid, NULL, 0);
    }
} /* probe_running_file */

#else /* ifndef _WIN32 */

static void
probe_running_file(
    struct smb2_conn *c,
    const char       *dir)
{
    (void) c;
    (void) dir;
    printf("# running_file\n");
    printf("# skip running_file: needs fork and exec\n");
} /* probe_running_file */

#endif /* ifndef _WIN32 */

/* A directory opened MAXIMUM_ALLOWED without FILE_DIRECTORY_FILE opens, and is
 * granted what MxAc reports. */
static void
probe_dir_max_allowed(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint32_t               st, mx = 0;

    printf("# dir_max_allowed\n");
    st = oa_open(c, "d1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE directory d1 -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    st = oa_open(c, "d1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED, 0, 0, &mx, &o);
    CHECK(st == ST_SUCCESS, "OPEN d1 MAXIMUM_ALLOWED, no FILE_DIRECTORY_FILE -> "
          "0x%08x (0x%08x is FILE_IS_A_DIRECTORY)", st,
          OA_ST_FILE_IS_A_DIRECTORY);
    if (st != ST_SUCCESS) {
        return;
    }
    CHECK(mx & OA_FILE_WRITE_DATA, "  MxAc includes ADD_FILE (0x%08x)", mx);
    {
        uint32_t ga = oa_access_info(c, o.file_id);

        CHECK(ga == mx, "  granted access 0x%08x == MxAc 0x%08x", ga, mx);
    }
    smb2_close(c, o.file_id);
} /* probe_dir_max_allowed */

/* A file opened MAXIMUM_ALLOWED can be written and read back. */
static void
probe_file_max_allowed_writes(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint8_t                out[8];
    uint32_t               st, count = 0, n = 0;

    printf("# file_max_allowed_writes\n");
    st = oa_open(c, "f1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE f1 -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    st = oa_open(c, "f1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN f1 MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_write(c, o.file_id, 0, "abc", 3, &count);
    CHECK(st == ST_SUCCESS && count == 3,
          "  WRITE 3 bytes -> 0x%08x (count %u)", st, count);
    st = smb2_read(c, o.file_id, 0, 3, out, &n);
    CHECK(st == ST_SUCCESS && n == 3 && memcmp(out, "abc", 3) == 0,
          "  READ them back -> 0x%08x (%u bytes)", st, n);
    smb2_close(c, o.file_id);
} /* probe_file_max_allowed_writes */

/* ---- metadata writes through a read-only backend handle ----------------
 *
 * An open that writes attributes, EAs or the security descriptor but no data
 * is opened read-only on the backend.  These opens ask for FILE_READ_DATA too,
 * so the backend open is a real O_RDONLY descriptor on linux and io_uring
 * (not O_PATH), and each SET_INFO must still take effect through it. */

#define OA_FILE_READ_DATA 0x00000001u
#define OA_FILE_READ_EA   0x00000008u
#define OA_FILE_WRITE_EA  0x00000010u
#define OA_WRITE_DAC      0x00040000u
#define OA_SEC_INFO_ALL   0x00000007u  /* owner | group | DACL */
#define OA_SEC_INFO_DACL  0x00000004u
#define OA_WRITE_TIME     132223104000000000ull  /* 2020-01-01T00:00:00Z */

/* Whether m1 holds the EA PROBE.EA = "v1".  On a passthrough backend, read
 * the host file's xattr (`dir` is the shared host directory): the SMB EA query
 * opens the file O_PATH there, so it cannot read an EA back.  On memfs, query
 * it over SMB. */
static int
oa_ea_present(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    const char       *dir)
{
    uint8_t  buf[512];
    uint32_t st, len = 0;

    if (dir && dir[0]) {
#ifdef __linux__
        char    path[600];
        char    value[8];
        ssize_t n;

        snprintf(path, sizeof(path), "%s/m1", dir);
        n = getxattr(path, "user.PROBE.EA", value, sizeof(value));
        return n == 2 && memcmp(value, "v1", 2) == 0;
#else  /* ifdef __linux__ */
        return 0;
#endif /* ifdef __linux__ */
    }

    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                         fid, 0, buf, sizeof(buf), &len);
    for (uint32_t i = 0; st == ST_SUCCESS && i + 8 <= len; i++) {
        if (memcmp(buf + i, "PROBE.EA", 8) == 0) {
            return 1;
        }
    }
    return 0;
} /* oa_ea_present */

static void
probe_metadata_write_ro_handle(
    struct smb2_conn *c,
    const char       *dir)
{
    struct smb2_create_out o;
    uint8_t                buf[512];
    uint8_t                ea[32];
    uint32_t               st, len = 0, count = 0;

    printf("# metadata_write_ro_handle\n");
    st = oa_open(c, "m1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE m1 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_write(c, o.file_id, 0, "abcd", 4, &count);
    CHECK(st == ST_SUCCESS && count == 4, "setup: WRITE m1 -> 0x%08x", st);
    smb2_close(c, o.file_id);

    /* FileBasicInformation: a new LastWriteTime. */
    st = oa_open(c, "m1", MBT_FILE_OPEN,
                 OA_FILE_READ_DATA | MBT_FILE_READ_ATTRIBUTES |
                 OA_FILE_WRITE_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN m1 READ_DATA|READ_ATTRIBUTES|"
          "WRITE_ATTRIBUTES -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        uint8_t basic[40];

        memset(basic, 0, sizeof(basic));
        p64(basic, 16, OA_WRITE_TIME);
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T,
                           o.file_id, basic, sizeof(basic));
        CHECK(st == ST_SUCCESS, "  SET LastWriteTime -> 0x%08x", st);
        st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T,
                             o.file_id, 0, buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS && len >= 40 && g64(buf, 16) == OA_WRITE_TIME,
              "  LastWriteTime reads back (0x%08x, %" PRIu64 ")", st,
              len >= 40 ? g64(buf, 16) : 0);
        smb2_close(c, o.file_id);
    }

    /* FileFullEaInformation: one EA, { Next 0, Flags 0, NameLen, ValueLen,
     * name, NUL, value } (MS-FSCC 2.4.15). */
    st = oa_open(c, "m1", MBT_FILE_OPEN,
                 OA_FILE_READ_DATA | OA_FILE_READ_EA | OA_FILE_WRITE_EA,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN m1 READ_DATA|READ_EA|WRITE_EA -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        memset(ea, 0, sizeof(ea));
        ea[5] = 8;                                 /* EaNameLength */
        p16(ea, 6, 2);                             /* EaValueLength */
        memcpy(ea + 8, "PROBE.EA", 8);
        memcpy(ea + 17, "v1", 2);
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                           o.file_id, ea, 19);
        CHECK(st == ST_SUCCESS, "  SET EA PROBE.EA -> 0x%08x", st);
        CHECK(oa_ea_present(c, o.file_id, dir), "  the EA is stored");
        smb2_close(c, o.file_id);
    }

    /* Security: write back the DACL just read. */
    st = oa_open(c, "m1", MBT_FILE_OPEN,
                 OA_FILE_READ_DATA | MBT_READ_CONTROL | OA_WRITE_DAC,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN m1 READ_DATA|READ_CONTROL|WRITE_DAC -> 0x%08x",
          st);
    if (st == ST_SUCCESS) {
        st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, o.file_id,
                             OA_SEC_INFO_ALL, buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS && len > 0, "  QUERY SECURITY -> 0x%08x", st);
        if (st == ST_SUCCESS && len > 0) {
            st = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, o.file_id,
                                    OA_SEC_INFO_DACL, buf, len);
            CHECK(st == ST_SUCCESS, "  SET SECURITY(dacl) -> 0x%08x", st);
        }
        smb2_close(c, o.file_id);
    }
} /* probe_metadata_write_ro_handle */

/* An overwriting disposition with only metadata-write rights still replaces
 * the file's content, so it opens the backend read-write (the replacement is
 * a truncate through the handle). */
static void
probe_overwrite_metadata_open(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint8_t                out[4];
    uint32_t               st, count = 0, n = 0;

    printf("# overwrite_metadata_open\n");
    st = oa_open(c, "ow1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE ow1 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_write(c, o.file_id, 0, "abc", 3, &count);
    CHECK(st == ST_SUCCESS && count == 3, "setup: WRITE 3 bytes -> 0x%08x", st);
    smb2_close(c, o.file_id);

    st = oa_open(c, "ow1", MBT_FILE_OVERWRITE_IF,
                 MBT_DELETE | OA_FILE_WRITE_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OVERWRITE_IF ow1 DELETE|WRITE_ATTRIBUTES -> 0x%08x",
          st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    st = oa_open(c, "ow1", MBT_FILE_OPEN, OA_FILE_READ_DATA,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "  reopen ow1 FILE_READ_DATA -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = smb2_read(c, o.file_id, 0, 3, out, &n);
        CHECK(st == ST_END_OF_FILE, "  READ -> END_OF_FILE, content replaced "
              "(0x%08x, %u bytes)", st, n);
        smb2_close(c, o.file_id);
    }
} /* probe_overwrite_metadata_open */

/* A directory opened for a metadata write, without FILE_DIRECTORY_FILE, is
 * opened read-only on the backend.  Opened read-write it is O_RDWR on linux
 * and io_uring, which the kernel refuses with EISDIR, and without
 * MAXIMUM_ALLOWED nothing re-issues the open: CREATE answered
 * FILE_IS_A_DIRECTORY. */
static void
probe_dir_metadata_write(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint32_t               st;

    printf("# dir_metadata_write\n");
    st = oa_open(c, "d2", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE directory d2 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o.file_id);

    st = oa_open(c, "d2", MBT_FILE_OPEN, OA_FILE_READ_DATA | MBT_DELETE, 0, 0,
                 NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN d2 LIST_DIRECTORY|DELETE, no "
          "FILE_DIRECTORY_FILE -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    st = oa_open(c, "d2", MBT_FILE_OPEN,
                 OA_FILE_READ_DATA | OA_FILE_WRITE_ATTRIBUTES, 0, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN d2 LIST_DIRECTORY|WRITE_ATTRIBUTES, no "
          "FILE_DIRECTORY_FILE -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
} /* probe_dir_metadata_write */

/* An existing directory cannot be overwritten or superseded: with neither
 * FILE_DIRECTORY_FILE nor FILE_NON_DIRECTORY_FILE, an overwriting disposition
 * that reaches a directory fails STATUS_OBJECT_NAME_COLLISION (MS-FSA 2.1.5.1.2
 * "Open of an Existing File") once it passes CREATE's access and attribute
 * checks, and the directory is left as it was.  Here it passes them: the
 * caller may write the directory, which has no READONLY, HIDDEN or SYSTEM
 * attribute (otherwise those checks answer ACCESS_DENIED first).  A
 * data-write right makes linux and io_uring open the directory read-write,
 * which the kernel refuses EISDIR; CREATE answers that
 * OBJECT_NAME_COLLISION too.  With FILE_NON_DIRECTORY_FILE the answer stays
 * FILE_IS_A_DIRECTORY. */
static void
probe_overwrite_existing_dir(struct smb2_conn *c)
{
    static const struct {
        uint32_t    disp;
        uint32_t    access;
        const char *what;
    } cases[] = {
        { MBT_FILE_OVERWRITE_IF, MBT_DELETE | OA_FILE_WRITE_ATTRIBUTES,
          "OVERWRITE_IF DELETE|WRITE_ATTRIBUTES" },
        { MBT_FILE_OVERWRITE,    MBT_DELETE | OA_FILE_WRITE_ATTRIBUTES,
          "OVERWRITE DELETE|WRITE_ATTRIBUTES" },
        { MBT_FILE_SUPERSEDE,    MBT_DELETE | OA_FILE_WRITE_ATTRIBUTES,
          "SUPERSEDE DELETE|WRITE_ATTRIBUTES" },
        { MBT_FILE_OVERWRITE_IF, MBT_MAXIMUM_ALLOWED,
          "OVERWRITE_IF MAXIMUM_ALLOWED" },
        { MBT_FILE_OVERWRITE_IF, OA_GENERIC_WRITE,
          "OVERWRITE_IF GENERIC_WRITE" },
        { MBT_FILE_OVERWRITE_IF, OA_FILE_WRITE_DATA,
          "OVERWRITE_IF FILE_WRITE_DATA" },
        { MBT_FILE_SUPERSEDE,    OA_GENERIC_ALL,
          "SUPERSEDE GENERIC_ALL" },
    };
    struct smb2_create_out o;
    uint32_t               st;
    size_t                 i;

    printf("# overwrite_existing_dir\n");
    st = oa_open(c, "od1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE directory od1 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o.file_id);

    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        st = oa_open(c, "od1", cases[i].disp, cases[i].access, 0, 0, NULL, &o);
        CHECK(st == ST_OBJECT_NAME_COLLISION,
              "%s of directory od1 -> OBJECT_NAME_COLLISION (0x%08x)",
              cases[i].what, st);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
    }

    st = oa_open(c, "od1", MBT_FILE_OVERWRITE_IF, OA_GENERIC_WRITE,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == OA_ST_FILE_IS_A_DIRECTORY,
          "OVERWRITE_IF GENERIC_WRITE FILE_NON_DIRECTORY_FILE of directory od1 "
          "-> FILE_IS_A_DIRECTORY (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    st = oa_open(c, "od1", MBT_FILE_OPEN, OA_FILE_READ_DATA,
                 MBT_FILE_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "  od1 is still a directory -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
} /* probe_overwrite_existing_dir */

/* An attribute-only open (the shape that clears READONLY) works. */
static void
probe_attr_only_clears_readonly(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint8_t                buf[64];
    uint32_t               st, len = 0;

    printf("# attr_only_clears_readonly\n");
    if (!keeps_dos_attrs) {
        printf("# skip attr_only_clears_readonly: backend keeps no DOS "
               "attributes\n");
        return;
    }

    st = oa_open(c, "f2", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE f2 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = oa_set_attributes(c, o.file_id, MBT_FILE_ATTRIBUTE_READONLY);
    CHECK(st == ST_SUCCESS, "setup: SET READONLY on f2 -> 0x%08x", st);
    smb2_close(c, o.file_id);

    st = oa_open(c, "f2", MBT_FILE_OPEN,
                 MBT_FILE_READ_ATTRIBUTES | OA_FILE_WRITE_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN f2 READ_ATTRIBUTES|WRITE_ATTRIBUTES -> 0x%08x",
          st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = oa_set_attributes(c, o.file_id, MBT_FILE_ATTRIBUTE_NORMAL);
    CHECK(st == ST_SUCCESS, "  SET NORMAL (clears READONLY) -> 0x%08x", st);
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T,
                         o.file_id, 0, buf, sizeof(buf), &len);
    CHECK(st == ST_SUCCESS && len >= 40 &&
          !(g32(buf, 32) & MBT_FILE_ATTRIBUTE_READONLY),
          "  READONLY is clear (0x%08x, attributes 0x%08x)", st,
          len >= 40 ? g32(buf, 32) : 0);
    smb2_close(c, o.file_id);
} /* probe_attr_only_clears_readonly */

/* ---- FILE_ATTRIBUTE_READONLY ---------------------------------------------
 *
 * MS-FSA 2.1.5.1.2.1 "Algorithm to Check Access to an Existing File": a data
 * file marked READONLY refuses an open that asks to write data, and a
 * MAXIMUM_ALLOWED open of it is granted everything but FILE_WRITE_DATA,
 * FILE_APPEND_DATA, FILE_ADD_SUBDIRECTORY and FILE_DELETE_CHILD.  As on
 * Windows, the MxAc response ignores READONLY and a directory's grant is not
 * trimmed (smbtorture smb2.maximum_allowed.read_only_file / read_only_dir, in
 * Samba 4.23.9, 4.24.2 and later; these cases carry their checks). */

#define OA_READONLY_TRIM (OA_FILE_WRITE_DATA | OA_FILE_APPEND_DATA | \
                          OA_FILE_DELETE_CHILD)

/* Create `name` holding "abc" and mark it READONLY. */
static int
oa_make_readonly_file(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out o;
    uint32_t               st, count = 0;

    st = oa_open(c, name, MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE %s -> 0x%08x", name, st);
    if (st != ST_SUCCESS) {
        return 0;
    }
    st = smb2_write(c, o.file_id, 0, "abc", 3, &count);
    CHECK(st == ST_SUCCESS && count == 3, "setup: WRITE %s -> 0x%08x", name, st);
    st = oa_set_attributes(c, o.file_id, MBT_FILE_ATTRIBUTE_READONLY);
    CHECK(st == ST_SUCCESS, "setup: SET READONLY on %s -> 0x%08x", name, st);
    smb2_close(c, o.file_id);
    return st == ST_SUCCESS;
} /* oa_make_readonly_file */

/* MAXIMUM_ALLOWED on a READONLY file: opens, MxAc unchanged, the grant loses
 * the three bits (FILE_ADD_SUBDIRECTORY is the same bit as FILE_APPEND_DATA),
 * WRITE is refused, READ works. */
static void
probe_ro_file_max_allowed(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint8_t                out[8];
    uint32_t               st, mx = 0, ga, n = 0;

    printf("# ro_file_max_allowed\n");
    if (!keeps_dos_attrs) {
        printf("# skip ro_file_max_allowed: backend keeps no DOS attributes\n");
        return;
    }
    if (!oa_make_readonly_file(c, "r1")) {
        return;
    }

    st = oa_open(c, "r1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED, 0, 0, &mx, &o);
    CHECK(st == ST_SUCCESS, "OPEN READONLY r1 MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    CHECK(mx & OA_FILE_WRITE_DATA, "  MxAc ignores READONLY (0x%08x)", mx);
    ga = oa_access_info(c, o.file_id);
    CHECK(ga == (mx & ~OA_READONLY_TRIM),
          "  granted access 0x%08x == MxAc without WRITE_DATA, APPEND_DATA, "
          "DELETE_CHILD (0x%08x)", ga, mx & ~OA_READONLY_TRIM);
    st = smb2_write(c, o.file_id, 0, "x", 1, NULL);
    CHECK(st == ST_ACCESS_DENIED, "  WRITE -> ACCESS_DENIED (0x%08x)", st);
    st = smb2_read(c, o.file_id, 0, 3, out, &n);
    CHECK(st == ST_SUCCESS && n == 3 && memcmp(out, "abc", 3) == 0,
          "  READ -> 0x%08x (%u bytes)", st, n);
    smb2_close(c, o.file_id);
} /* probe_ro_file_max_allowed */

/* GENERIC_WRITE and GENERIC_ALL include FILE_WRITE_DATA, so the READONLY
 * check refuses both; GENERIC_READ is not refused. */
static void
probe_ro_file_generic(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint32_t               st;

    printf("# ro_file_generic\n");
    if (!keeps_dos_attrs) {
        printf("# skip ro_file_generic: backend keeps no DOS attributes\n");
        return;
    }
    if (!oa_make_readonly_file(c, "r3")) {
        return;
    }

    st = oa_open(c, "r3", MBT_FILE_OPEN, OA_GENERIC_WRITE,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_ACCESS_DENIED, "OPEN READONLY r3 GENERIC_WRITE -> "
          "ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "r3", MBT_FILE_OPEN, OA_GENERIC_ALL,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_ACCESS_DENIED, "OPEN READONLY r3 GENERIC_ALL -> "
          "ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "r3", MBT_FILE_OPEN, MBT_GENERIC_READ,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN READONLY r3 GENERIC_READ -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
} /* probe_ro_file_generic */

/* CREATE `name` (a file, or a directory with FILE_DIRECTORY_FILE), delete it,
 * and check it is gone. */
static void
oa_create_and_remove(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          create_options)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = oa_open(c, name, MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS, create_options,
                 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "  CREATE %s -> 0x%08x", name, st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_set_disposition(c, o.file_id, 1);
    CHECK(st == ST_SUCCESS, "  SET delete-pending on %s -> 0x%08x", name, st);
    smb2_close(c, o.file_id);

    st = oa_open(c, name, MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES, 0, 0, NULL,
                 &o);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  %s is gone after CLOSE (0x%08x)",
          name, st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
} /* oa_create_and_remove */

/* A READONLY directory opened MAXIMUM_ALLOWED keeps its whole grant, and a
 * file and a directory can still be created and removed inside it
 * (smbtorture smb2.maximum_allowed.read_only_dir, Samba 4.23.9, 4.24.2 and
 * later). */
static void
probe_ro_dir_max_allowed(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint32_t               st, mx = 0, ga;

    printf("# ro_dir_max_allowed\n");
    if (!keeps_dos_attrs) {
        printf("# skip ro_dir_max_allowed: backend keeps no DOS attributes\n");
        return;
    }

    st = oa_open(c, "rd1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_DIRECTORY_FILE,
                 MBT_FILE_ATTRIBUTE_READONLY | OA_FILE_ATTRIBUTE_DIR, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE READONLY directory rd1 -> 0x%08x",
          st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o.file_id);

    st = oa_open(c, "rd1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED, 0, 0, &mx, &o);
    CHECK(st == ST_SUCCESS, "OPEN READONLY rd1 MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    CHECK(mx & OA_FILE_WRITE_DATA, "  MxAc includes ADD_FILE (0x%08x)", mx);
    ga = oa_access_info(c, o.file_id);
    CHECK(ga == mx, "  granted access 0x%08x == MxAc 0x%08x (READONLY does "
          "not trim a directory)", ga, mx);
    smb2_close(c, o.file_id);

    /* A child file and a child directory can be created in it and removed. */
    oa_create_and_remove(c, "rd1\\x", MBT_FILE_NON_DIRECTORY_FILE);
    oa_create_and_remove(c, "rd1\\sd", MBT_FILE_DIRECTORY_FILE);
} /* probe_ro_dir_max_allowed */

/* The open that creates a READONLY file is not fenced by it. */
static void
probe_ro_create_handle_writes(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint32_t               st, count = 0;

    printf("# ro_create_handle_writes\n");
    if (!keeps_dos_attrs) {
        printf("# skip ro_create_handle_writes: backend keeps no DOS "
               "attributes\n");
        return;
    }

    st = oa_open(c, "r2", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_NON_DIRECTORY_FILE, MBT_FILE_ATTRIBUTE_READONLY,
                 NULL, &o);
    CHECK(st == ST_SUCCESS, "CREATE r2 READONLY MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_write(c, o.file_id, 0, "abc", 3, &count);
    CHECK(st == ST_SUCCESS && count == 3,
          "  WRITE through the creating handle -> 0x%08x", st);
    smb2_close(c, o.file_id);
} /* probe_ro_create_handle_writes */

/* MAXIMUM_ALLOWED beside an explicit FILE_WRITE_DATA grants FILE_WRITE_DATA
 * whenever the open succeeds.  The owner of a file whose mode gives it no
 * write bit is the case where the two differ: CREATE grants the owner of a
 * mode-only object the rights it asks for, while the mode evaluation behind
 * MAXIMUM_ALLOWED does not list FILE_WRITE_DATA.  Passthrough backends only:
 * the mode is changed on the host (`dir` is the shared host directory). */
static void
probe_max_allowed_explicit_write(
    struct smb2_conn *c,
    const char       *dir)
{
#ifndef _WIN32
    struct smb2_create_out o;
    char                   path[600];
    uint32_t               st, ga, mx = 0, count = 0;

    printf("# max_allowed_explicit_write\n");
    if (!dir || !dir[0]) {
        printf("# skip max_allowed_explicit_write: memfs has no host file\n");
        return;
    }

    st = oa_open(c, "w1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE w1 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o.file_id);

    snprintf(path, sizeof(path), "%s/w1", dir);
    if (chmod(path, 0444) != 0) {
        CHECK(0, "setup: chmod 0444 %s: %s", path, strerror(errno));
        return;
    }

    st = oa_open(c, "w1", MBT_FILE_OPEN,
                 MBT_MAXIMUM_ALLOWED | OA_FILE_WRITE_DATA,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, &mx, &o);
    CHECK(st == ST_SUCCESS, "OPEN w1 (mode 0444) MAXIMUM_ALLOWED|FILE_WRITE_DATA "
          "-> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    CHECK(!(mx & OA_FILE_WRITE_DATA), "  MxAc has no WRITE_DATA (0x%08x)", mx);
    ga = oa_access_info(c, o.file_id);
    CHECK(ga == (mx | OA_FILE_WRITE_DATA),
          "  granted access 0x%08x == MxAc plus WRITE_DATA (0x%08x)", ga,
          mx | OA_FILE_WRITE_DATA);
    st = smb2_write(c, o.file_id, 0, "abc", 3, &count);
    CHECK(st == ST_SUCCESS && count == 3,
          "  WRITE 3 bytes -> 0x%08x (count %u)", st, count);
    smb2_close(c, o.file_id);
#else  /* ifndef _WIN32 */
    (void) c;
    (void) dir;
    printf("# max_allowed_explicit_write\n");
    printf("# skip max_allowed_explicit_write: needs a host file mode\n");
#endif /* ifndef _WIN32 */
} /* probe_max_allowed_explicit_write */

#define OA_OTHER_USER     "oaother"
#define OA_OTHER_PASSWORD "Chimera!OA1"
#define OA_OTHER_UID      2001u

/* CREATE `name` asking for `access`, with a SecD context carrying one
 * Everyone ACE of `mask`. */
static uint32_t
oa_create_with_dacl_as(
    struct smb2_conn       *c,
    const char             *name,
    uint32_t                create_options,
    uint32_t                access,
    uint32_t                mask,
    struct smb2_create_out *o)
{
    static const uint8_t secd_tag[4] = { 'S', 'e', 'c', 'D' };
    struct smb2_sd_ace   ace[1];
    struct smb2_cctx     ctx;
    uint8_t              sd[256];
    int                  len;

    memset(ace, 0, sizeof(ace));
    ace[0].type        = 0;             /* ACCESS_ALLOWED */
    ace[0].access_mask = mask;
    snprintf(ace[0].sid, sizeof(ace[0].sid), "S-1-1-0");
    len = smb2_sd_build(sd, sizeof(sd), NULL, NULL, ace, 1);
    if (len <= 0) {
        o->status = ST_ACCESS_DENIED;
        return o->status;
    }
    ctx.name     = secd_tag;
    ctx.name_len = 4;
    ctx.data     = sd;
    ctx.data_len = len;
    smb2c_send(c, smb2c_build_create_full(c, name, MBT_FILE_CREATE, access,
                                          MBT_FILE_SHARE_RWD, create_options, 0,
                                          NULL, &ctx, 1));
    smb2c_wait(c);
    smb2c_parse_create(c, o);
    return o->status;
} /* oa_create_with_dacl_as */

/* The same, asking for MAXIMUM_ALLOWED. */
static uint32_t
oa_create_with_dacl(
    struct smb2_conn       *c,
    const char             *name,
    uint32_t                create_options,
    uint32_t                mask,
    struct smb2_create_out *o)
{
    return oa_create_with_dacl_as(c, name, create_options, MBT_MAXIMUM_ALLOWED,
                                  mask, o);
} /* oa_create_with_dacl */

/* A connection as a second user, registered once, so a case can make a file
 * this connection's anonymous user does not own. */
static struct smb2_conn *
oa_other_conn(struct smb2_env *env)
{
    static const struct smb2_wire_profile w = {
        .name = "oaother", .max_dialect = 0x0300, .ntlmv2 = 1
    };
    static struct smb2_conn              *other;
    const uint32_t                        gids[1] = { OA_OTHER_UID };

    if (other) {
        return other;
    }
    if (chimera_server_add_user(env->server, OA_OTHER_USER, OA_OTHER_PASSWORD,
                                OA_OTHER_PASSWORD, NULL, OA_OTHER_UID,
                                OA_OTHER_UID, 1, gids, 1) != 0) {
        CHECK(0, "setup: register user %s", OA_OTHER_USER);
        return NULL;
    }
    other       = smb2_conn_open(env);
    other->wire = &w;
    smb2_handshake_as(other, OA_OTHER_USER, OA_OTHER_PASSWORD);
    return other;
} /* oa_other_conn */

#define OA_DACL_SECURITY_INFO 0x00000004u
/* FILE_GENERIC_READ | FILE_GENERIC_WRITE: no WRITE_DAC, no WRITE_OWNER. */
#define OA_READ_WRITE         0x0012019fu

/* Full access is the creator's only when the CREATE makes the file (MS-FSA
 * 2.1.5.1.1).  A MAXIMUM_ALLOWED CREATE of a new named stream on an existing
 * file is granted what the file's descriptor allows -- MxAc -- not
 * FILE_ALL_ACCESS, so a caller who does not own the file cannot change its
 * descriptor through the stream handle.  A second user owns the file, which
 * Everyone may read and write (adding a stream takes FILE_WRITE_DATA) but
 * only its owner may change the descriptor of; this connection's anonymous
 * user creates the stream.  memfs only: the descriptor is set by the
 * CREATE's SecD context. */
static void
probe_max_allowed_new_stream(
    struct smb2_env  *env,
    struct smb2_conn *c,
    const char       *dir)
{
    struct smb2_conn      *other;
    struct smb2_create_out o;
    struct smb2_sd_ace     ace[1];
    uint8_t                sd[256];
    uint32_t               st, ga, mxac = 0, before;
    int                    len;

    printf("# max_allowed_new_stream\n");
    if (dir && dir[0]) {
        printf("# skip max_allowed_new_stream: memfs only\n");
        return;
    }
    other = oa_other_conn(env);
    if (!other) {
        return;
    }
    st = oa_create_with_dacl(other, "ns1", MBT_FILE_NON_DIRECTORY_FILE,
                             OA_READ_WRITE, &o);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs ns1, Everyone read and write "
          "-> 0x%08x", OA_OTHER_USER, st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(other, o.file_id);

    st = oa_open(c, "ns1:s1", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED, 0, 0, &mxac,
                 &o);
    CHECK(st == ST_SUCCESS, "CREATE new stream ns1:s1 MAXIMUM_ALLOWED as a "
          "non-owner -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    ga = oa_access_info(c, o.file_id);
    /* DELETE may also come from the parent's FILE_DELETE_CHILD. */
    CHECK(ga != MBT_FILE_ALL_ACCESS &&
          (ga & ~MBT_DELETE) == (mxac & ~MBT_DELETE),
          "  granted access 0x%08x is MxAc 0x%08x (DELETE aside), not "
          "FILE_ALL_ACCESS", ga, mxac);
    CHECK(!(ga & OA_WRITE_DAC), "  granted access 0x%08x has no WRITE_DAC", ga);

    memset(ace, 0, sizeof(ace));
    ace[0].type        = 0;             /* ACCESS_ALLOWED */
    ace[0].access_mask = MBT_FILE_ALL_ACCESS;
    snprintf(ace[0].sid, sizeof(ace[0].sid), "S-1-1-0");
    len = smb2_sd_build(sd, sizeof(sd), NULL, NULL, ace, 1);
    st  = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, o.file_id,
                             OA_DACL_SECURITY_INFO, sd, (uint32_t) len);
    CHECK(st == ST_ACCESS_DENIED, "  SET security (DACL) through the stream "
          "handle -> ACCESS_DENIED (0x%08x)", st);
    smb2_close(c, o.file_id);

    /* Nor through the CREATE that makes a stream.  A CREATE's security
     * descriptor describes the file being created (MS-SMB2 2.2.13.2.2), and
     * ns3 exists: a server that stores it on the file hands the file's DACL
     * to whoever can add a stream to it.  ns3 lets Everyone read and write
     * it, which is what adding a stream takes, and the CREATE asks for no
     * more than that. */
    st = oa_create_with_dacl(other, "ns3", MBT_FILE_NON_DIRECTORY_FILE,
                             OA_READ_WRITE, &o);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs ns3, Everyone read and write "
          "-> 0x%08x", OA_OTHER_USER, st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(other, o.file_id);
    before = 0;
    st     = oa_open(c, "ns3", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED, 0, 0, &before,
                     &o);
    CHECK(st == ST_SUCCESS && (before & OA_FILE_WRITE_DATA) &&
          !(before & OA_WRITE_DAC), "  a non-owner's MxAc on ns3 0x%08x has "
          "WRITE_DATA and no WRITE_DAC -> 0x%08x", before, st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_create_with_dacl_as(c, "ns3:s1", MBT_FILE_NON_DIRECTORY_FILE,
                                MBT_FILE_READ_DATA | MBT_FILE_WRITE_DATA,
                                MBT_FILE_ALL_ACCESS, &o);
    CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_CREATED,
          "CREATE new stream ns3:s1 as a non-owner, with a descriptor "
          "granting Everyone full access -> 0x%08x, action %u", st, o.action);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    mxac = 0;
    st   = oa_open(c, "ns3", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED, 0, 0, &mxac, &o);
    CHECK(st == ST_SUCCESS && mxac == before, "  ns3 keeps its own descriptor: "
          "MxAc 0x%08x, was 0x%08x -> 0x%08x", mxac, before, st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    /* A stream CREATE that also makes the base file makes a new file. */
    st = oa_open(c, "ns2:s1", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS, "CREATE ns2:s1 MAXIMUM_ALLOWED, ns2 new -> 0x%08x",
          st);
    if (st == ST_SUCCESS) {
        ga = oa_access_info(c, o.file_id);
        CHECK(ga == MBT_FILE_ALL_ACCESS,
              "  granted access 0x%08x == FILE_ALL_ACCESS", ga);
        smb2_close(c, o.file_id);
    }
} /* probe_max_allowed_new_stream */

/* A MAXIMUM_ALLOWED open that creates the file is granted full access
 * (MS-FSA 2.1.5.1.1 "Creation of a New File"), whatever the new file's
 * security descriptor gives the caller.  On the passthrough backends (`dir`
 * set) a WRITE goes through the descriptor the open made, so the grant alone
 * decides it, and the creating handle writes. */
static void
probe_max_allowed_creator(
    struct smb2_conn *c,
    const char       *dir)
{
    static const uint8_t   secd_tag[4] = { 'S', 'e', 'c', 'D' };
    struct smb2_create_out o;
    struct smb2_sd_ace     ace[1];
    struct smb2_cctx       ctx;
    uint8_t                sd[256];
    uint32_t               st, ga, count = 0;
    int                    len;

    printf("# max_allowed_creator\n");
    memset(ace, 0, sizeof(ace));
    ace[0].type        = 0;             /* ACCESS_ALLOWED */
    ace[0].access_mask = 0x00120089u;   /* read only */
    snprintf(ace[0].sid, sizeof(ace[0].sid), "S-1-1-0");
    len = smb2_sd_build(sd, sizeof(sd), NULL, NULL, ace, 1);
    CHECK(len > 0, "setup: build a read-only DACL (%d bytes)", len);
    if (len <= 0) {
        return;
    }
    ctx.name     = secd_tag;
    ctx.name_len = 4;
    ctx.data     = sd;
    ctx.data_len = len;

    smb2c_send(c, smb2c_build_create_full(c, "mc1", MBT_FILE_CREATE,
                                          MBT_MAXIMUM_ALLOWED, MBT_FILE_SHARE_RWD,
                                          MBT_FILE_NON_DIRECTORY_FILE, 0, NULL,
                                          &ctx, 1));
    smb2c_wait(c);
    smb2c_parse_create(c, &o);
    st = o.status;
    CHECK(st == ST_SUCCESS, "CREATE mc1 MAXIMUM_ALLOWED with a read-only DACL "
          "-> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    ga = oa_access_info(c, o.file_id);
    CHECK(ga == MBT_FILE_ALL_ACCESS, "  granted access 0x%08x == FILE_ALL_ACCESS",
          ga);
    if (dir && dir[0]) {
        st = smb2_write(c, o.file_id, 0, "abc", 3, &count);
        CHECK(st == ST_SUCCESS && count == 3,
              "  WRITE through the creating handle -> 0x%08x", st);
    }
    smb2_close(c, o.file_id);
} /* probe_max_allowed_creator */

#define OA_FILE_DISPOSITION_EX_T 0x40u

/* ---- SET_INFO access checks ----------------------------------------------
 *
 * MS-SMB2 3.3.5.21.1: a SET_INFO of FileBasicInformation needs
 * FILE_WRITE_ATTRIBUTES in the handle's granted access; FileEndOfFile- and
 * FileAllocationInformation need FILE_WRITE_DATA; FileDispositionInformation
 * (and its Ex form) needs DELETE; FileFullEaInformation needs FILE_WRITE_EA.
 * Otherwise STATUS_ACCESS_DENIED, and nothing changes. */

/* SET_INFO of one class through `fid` with a small valid buffer. */
static uint32_t
oa_set_class(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint8_t           info_class)
{
    uint8_t buf[40];
    size_t  len;

    memset(buf, 0, sizeof(buf));
    switch (info_class) {
        case SMB2_FILE_BASIC_INFO_T:
            /* LastWriteTime only; the other fields 0 leave them unchanged. */
            p64(buf, 16, 132223104000000000ull);
            len = 40;
            break;
        case SMB2_FILE_ENDOFFILE_INFO_T:
        case SMB2_FILE_ALLOCATION_INFO_T:
            len = 8;                    /* size 0 */
            break;
        case SMB2_FILE_DISPOSITION_T:
            buf[0] = 1;                 /* DeletePending */
            len    = 1;
            break;
        case OA_FILE_DISPOSITION_EX_T:
            p32(buf, 0, 1);             /* FILE_DISPOSITION_DELETE */
            len = 4;
            break;
        case SMB2_FILE_FULL_EA_INFO_T:
            /* { Next 0, Flags 0, NameLen 8, ValueLen 2, "PROBE.EA\0", "v1" } */
            buf[5] = 8;
            buf[6] = 2;
            memcpy(buf + 8, "PROBE.EA", 8);
            memcpy(buf + 17, "v1", 2);
            len = 20;
            break;
        default:
            return 0xFFFFFFFFu;
    } /* switch */
    return smb2_set_info(c, SMB2_INFO_FILE_T, info_class, fid, buf, len);
} /* oa_set_class */

static void
probe_set_info_access(struct smb2_conn *c)
{
    /* *INDENT-OFF* */
    static const struct {
        uint8_t     info_class;
        const char *name;
    } classes[] = {
        { SMB2_FILE_BASIC_INFO_T,      "FileBasicInformation"         },
        { SMB2_FILE_ENDOFFILE_INFO_T,  "FileEndOfFileInformation"     },
        { SMB2_FILE_ALLOCATION_INFO_T, "FileAllocationInformation"    },
        { SMB2_FILE_DISPOSITION_T,     "FileDispositionInformation"   },
        { OA_FILE_DISPOSITION_EX_T,    "FileDispositionInformationEx" },
        { SMB2_FILE_FULL_EA_INFO_T,    "FileFullEaInformation"        },
    };
    /* *INDENT-ON* */
    struct smb2_create_out o;
    uint8_t                out[4];
    uint32_t               st, count = 0, n = 0;
    size_t                 i;

    printf("# set_info_access\n");
    st = oa_open(c, "si1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE si1 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_write(c, o.file_id, 0, "abc", 3, &count);
    CHECK(st == ST_SUCCESS && count == 3, "setup: WRITE si1 -> 0x%08x", st);
    smb2_close(c, o.file_id);

    /* FILE_READ_DATA holds none of the rights the classes need. */
    st = oa_open(c, "si1", MBT_FILE_OPEN, OA_FILE_READ_DATA,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN si1 FILE_READ_DATA -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    for (i = 0; i < sizeof(classes) / sizeof(classes[0]); i++) {
        st = oa_set_class(c, o.file_id, classes[i].info_class);
        CHECK(st == ST_ACCESS_DENIED, "  SET %s -> ACCESS_DENIED (0x%08x)",
              classes[i].name, st);
    }
    smb2_close(c, o.file_id);

    /* Nothing changed: the file is still there with its content. */
    st = oa_open(c, "si1", MBT_FILE_OPEN, OA_FILE_READ_DATA,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "  reopen si1 -> 0x%08x (not deleted)", st);
    if (st == ST_SUCCESS) {
        st = smb2_read(c, o.file_id, 0, 3, out, &n);
        CHECK(st == ST_SUCCESS && n == 3 && memcmp(out, "abc", 3) == 0,
              "  READ -> 0x%08x (%u bytes), content unchanged", st, n);
        smb2_close(c, o.file_id);
    }

    /* With the rights, each class is accepted. */
    st = oa_open(c, "si1", MBT_FILE_OPEN,
                 OA_FILE_READ_DATA | OA_FILE_WRITE_DATA |
                 OA_FILE_WRITE_ATTRIBUTES | OA_FILE_WRITE_EA | MBT_DELETE,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN si1 with the rights -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    for (i = 0; i < sizeof(classes) / sizeof(classes[0]); i++) {
        st = oa_set_class(c, o.file_id, classes[i].info_class);
        CHECK(st == ST_SUCCESS, "  SET %s -> 0x%08x", classes[i].name, st);
    }
    smb2_close(c, o.file_id);
} /* probe_set_info_access */

/* The owner of a file re-opens it MAXIMUM_ALLOWED: the handle can set the
 * file's times and attributes, as the same caller's FILE_WRITE_ATTRIBUTES
 * handle can.  On the passthrough backends the file carries a mode and no ACL,
 * and the mode evaluation behind MAXIMUM_ALLOWED has no FILE_WRITE_ATTRIBUTES
 * of its own.  With the owner write bit clear it has no FILE_WRITE_EA either,
 * and the handle can still set the file's EAs, as the same caller's
 * FILE_WRITE_EA handle can. */
static void
probe_max_allowed_owner_set_basic(
    struct smb2_conn *c,
    const char       *dir)
{
    struct smb2_create_out o;
    uint32_t               st, ga, mx = 0;

    printf("# max_allowed_owner_set_basic\n");
    st = oa_open(c, "mo1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE mo1 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o.file_id);

    st = oa_open(c, "mo1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, &mx, &o);
    CHECK(st == ST_SUCCESS, "OPEN mo1 MAXIMUM_ALLOWED as its owner -> 0x%08x",
          st);
    if (st != ST_SUCCESS) {
        return;
    }
    CHECK(mx & OA_FILE_WRITE_ATTRIBUTES,
          "  MxAc includes WRITE_ATTRIBUTES (0x%08x)", mx);
    ga = oa_access_info(c, o.file_id);
    CHECK(ga & OA_FILE_WRITE_ATTRIBUTES,
          "  granted access 0x%08x includes WRITE_ATTRIBUTES", ga);
    st = oa_set_class(c, o.file_id, SMB2_FILE_BASIC_INFO_T);
    CHECK(st == ST_SUCCESS, "  SET FileBasicInformation -> 0x%08x", st);
    smb2_close(c, o.file_id);

#ifndef _WIN32
    /* The same with the owner write bit clear on the host: the mode gives the
     * owner no FILE_WRITE_EA either, which its FILE_WRITE_EA handle is granted
     * when it asks for the right by name. */
    {
        char path[600];

        if (!dir || !dir[0]) {
            return;
        }
        snprintf(path, sizeof(path), "%s/mo1", dir);
        if (chmod(path, 0444) != 0) {
            CHECK(0, "setup: chmod 0444 %s: %s", path, strerror(errno));
            return;
        }
        st = oa_open(c, "mo1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                     MBT_FILE_NON_DIRECTORY_FILE, 0, &mx, &o);
        CHECK(st == ST_SUCCESS, "OPEN mo1 (mode 0444) MAXIMUM_ALLOWED as its "
              "owner -> 0x%08x", st);
        if (st != ST_SUCCESS) {
            return;
        }
        ga = oa_access_info(c, o.file_id);
        CHECK(ga & OA_FILE_WRITE_EA,
              "  granted access 0x%08x includes WRITE_EA", ga);
        st = oa_set_class(c, o.file_id, SMB2_FILE_FULL_EA_INFO_T);
        CHECK(st == ST_SUCCESS, "  SET FileFullEaInformation -> 0x%08x", st);
        smb2_close(c, o.file_id);
    }
#endif /* ifndef _WIN32 */
} /* probe_max_allowed_owner_set_basic */

/* A refused SET_INFO on a request the command before it left dirty.  Requests
 * are pooled and the commands' fields share storage: the path of the CREATE
 * sent first lies where SET_INFO keeps its EA buffer pointer, which the
 * refusal must not free unless this SET_INFO allocated it. */
static void
probe_set_info_refused_after_long_path(struct smb2_conn *c)
{
    struct smb2_create_out o, o2;
    char                   path[3301];
    uint32_t               st;
    size_t                 i;

    printf("# set_info_refused_after_long_path\n");
    st = oa_open(c, "si2", MBT_FILE_CREATE, OA_FILE_READ_DATA,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE si2 FILE_READ_DATA -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }

    /* "aaaaaaa\" repeated: 3300 bytes of a path that does not exist. */
    for (i = 0; i < sizeof(path) - 1; i++) {
        path[i] = (i % 8 == 7) ? '\\' : 'a';
    }
    path[sizeof(path) - 2] = 'a';
    path[sizeof(path) - 1] = 0;
    st                     = oa_open(c, path, MBT_FILE_OPEN, OA_FILE_READ_DATA, 0, 0, NULL, &o2);
    CHECK(st != ST_SUCCESS, "OPEN of a 3300-byte path that does not exist "
          "-> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o2.file_id);
    }

    st = oa_set_class(c, o.file_id, SMB2_FILE_BASIC_INFO_T);
    CHECK(st == ST_ACCESS_DENIED, "SET FileBasicInformation through the "
          "FILE_READ_DATA handle -> ACCESS_DENIED (0x%08x)", st);
    smb2_close(c, o.file_id);
} /* probe_set_info_refused_after_long_path */

/* A MAXIMUM_ALLOWED grant includes DELETE when the parent directory grants
 * FILE_DELETE_CHILD, though the file's own descriptor does not grant DELETE
 * (MS-FSA 2.1.5.1.2.1).  So a caller who does not own the file can delete it
 * through a MAXIMUM_ALLOWED handle, as through an explicit DELETE open: SET
 * FileDispositionInformation succeeds and the file is gone on close.  A second
 * user owns the file; this connection's anonymous user opens it.  memfs only:
 * the descriptors are set by the CREATE's SecD context. */
static void
probe_max_allowed_delete_via_parent(
    struct smb2_env  *env,
    struct smb2_conn *c,
    const char       *dir)
{
    struct smb2_conn      *other;
    struct smb2_create_out o;
    uint32_t               st, ga;

    printf("# max_allowed_delete_via_parent\n");
    if (dir && dir[0]) {
        printf("# skip max_allowed_delete_via_parent: memfs only\n");
        return;
    }
    other = oa_other_conn(env);
    if (!other) {
        return;
    }

    st = oa_create_with_dacl(c, "pd", MBT_FILE_DIRECTORY_FILE,
                             MBT_FILE_ALL_ACCESS, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE directory pd, Everyone full access "
          "-> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o.file_id);

    st = oa_create_with_dacl(other, "pd\\dp1", MBT_FILE_NON_DIRECTORY_FILE,
                             0x00120089u, &o);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs pd\\dp1, Everyone read only "
          "-> 0x%08x", OA_OTHER_USER, st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(other, o.file_id);

    st = oa_open(c, "pd\\dp1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN pd\\dp1 MAXIMUM_ALLOWED as a non-owner "
          "-> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    ga = oa_access_info(c, o.file_id);
    CHECK(ga & MBT_DELETE, "  granted access 0x%08x includes DELETE", ga);
    st = smb2_set_disposition(c, o.file_id, 1);
    CHECK(st == ST_SUCCESS, "  SET Disposition -> 0x%08x", st);
    smb2_close(c, o.file_id);

    st = oa_open(c, "pd\\dp1", MBT_FILE_OPEN, OA_FILE_READ_DATA, 0, 0, NULL,
                 &o);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  pd\\dp1 is gone -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    /* The same for a directory a FILE_OPEN_IF directory create finds already
     * there: that open goes through the directory create's path. */
    st = oa_create_with_dacl(other, "pd\\dd1", MBT_FILE_DIRECTORY_FILE,
                             0x00120089u, &o);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs directory pd\\dd1, Everyone read "
          "only -> 0x%08x", OA_OTHER_USER, st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(other, o.file_id);

    st = oa_open(c, "pd\\dd1", MBT_FILE_OPEN_IF, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN_IF directory pd\\dd1 MAXIMUM_ALLOWED as a "
          "non-owner -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    ga = oa_access_info(c, o.file_id);
    CHECK(ga & MBT_DELETE, "  granted access 0x%08x includes DELETE", ga);
    st = smb2_set_disposition(c, o.file_id, 1);
    CHECK(st == ST_SUCCESS, "  SET Disposition -> 0x%08x", st);
    smb2_close(c, o.file_id);

    st = oa_open(c, "pd\\dd1", MBT_FILE_OPEN, OA_FILE_READ_DATA,
                 MBT_FILE_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  pd\\dd1 is gone -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    /* A parent that does not grant FILE_DELETE_CHILD adds no DELETE: the
     * grant has none, and SET Disposition is refused. */
    st = oa_create_with_dacl(c, "pn", MBT_FILE_DIRECTORY_FILE,
                             0x0012008bu, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE directory pn, Everyone read and add "
          "file, no FILE_DELETE_CHILD -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o.file_id);

    st = oa_create_with_dacl(other, "pn\\np1", MBT_FILE_NON_DIRECTORY_FILE,
                             0x00120089u, &o);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs pn\\np1, Everyone read only "
          "-> 0x%08x", OA_OTHER_USER, st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(other, o.file_id);

    st = oa_open(c, "pn\\np1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN pn\\np1 MAXIMUM_ALLOWED as a non-owner "
          "-> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    ga = oa_access_info(c, o.file_id);
    CHECK(!(ga & MBT_DELETE), "  granted access 0x%08x has no DELETE", ga);
    st = smb2_set_disposition(c, o.file_id, 1);
    CHECK(st == ST_ACCESS_DENIED, "  SET Disposition -> 0x%08x", st);
    smb2_close(c, o.file_id);

    st = oa_open(c, "pn\\np1", MBT_FILE_OPEN, OA_FILE_READ_DATA, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS, "  pn\\np1 is still there -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
} /* probe_max_allowed_delete_via_parent */

/* A READONLY file opened MAXIMUM_ALLOWED: the trimmed grant has no
 * FILE_WRITE_DATA, so a size change through the handle is refused like a
 * WRITE, and the file keeps its content. */
static void
probe_ro_file_set_eof(struct smb2_conn *c)
{
    struct smb2_create_out o;
    uint8_t                out[4];
    uint32_t               st, n = 0;

    printf("# ro_file_set_eof\n");
    if (!keeps_dos_attrs) {
        printf("# skip ro_file_set_eof: backend keeps no DOS attributes\n");
        return;
    }
    if (!oa_make_readonly_file(c, "r5")) {
        return;
    }
    st = oa_open(c, "r5", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN READONLY r5 MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_set_eof(c, o.file_id, 0);
    CHECK(st == ST_ACCESS_DENIED, "  SET EndOfFile 0 -> ACCESS_DENIED (0x%08x)",
          st);
    st = smb2_read(c, o.file_id, 0, 3, out, &n);
    CHECK(st == ST_SUCCESS && n == 3, "  READ -> 0x%08x (%u bytes), not truncated",
          st, n);
    smb2_close(c, o.file_id);
} /* probe_ro_file_set_eof */

/* READ needs FILE_READ_DATA (or FILE_EXECUTE) in the handle's granted access
 * (MS-SMB2 3.3.5.12).  A MAXIMUM_ALLOWED open of a file whose mode gives the
 * caller no read right opens -- MAXIMUM_ALLOWED asks for no right in
 * particular -- with a grant that excludes reading, so READ through it is
 * refused.  Passthrough backends only: the mode is changed on the host (`dir`
 * is the shared host directory). */
static void
probe_max_allowed_no_read(
    struct smb2_conn *c,
    const char       *dir)
{
#ifndef _WIN32
    struct smb2_create_out o;
    char                   path[600];
    uint8_t                out[4];
    uint32_t               st, ga, count = 0, n = 0;

    printf("# max_allowed_no_read\n");
    if (!dir || !dir[0]) {
        printf("# skip max_allowed_no_read: memfs has no host file\n");
        return;
    }

    st = oa_open(c, "nr1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE nr1 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_write(c, o.file_id, 0, "abc", 3, &count);
    CHECK(st == ST_SUCCESS && count == 3, "setup: WRITE nr1 -> 0x%08x", st);
    smb2_close(c, o.file_id);

    snprintf(path, sizeof(path), "%s/nr1", dir);
    if (chmod(path, 0000) != 0) {
        CHECK(0, "setup: chmod 0000 %s: %s", path, strerror(errno));
        return;
    }

    st = oa_open(c, "nr1", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN nr1 (mode 0000) MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    ga = oa_access_info(c, o.file_id);
    CHECK(!(ga & OA_FILE_READ_DATA), "  granted access 0x%08x has no READ_DATA",
          ga);
    st = smb2_read(c, o.file_id, 0, 3, out, &n);
    CHECK(st == ST_ACCESS_DENIED, "  READ -> ACCESS_DENIED (0x%08x, %u bytes)",
          st, n);
    smb2_close(c, o.file_id);
#else  /* ifndef _WIN32 */
    (void) c;
    (void) dir;
    printf("# max_allowed_no_read\n");
    printf("# skip max_allowed_no_read: needs a host file mode\n");
#endif /* ifndef _WIN32 */
} /* probe_max_allowed_no_read */

/* CREATE with an explicit ShareAccess (oa_open shares everything). */
static uint32_t
oa_open_share(
    struct smb2_conn       *c,
    const char             *name,
    uint32_t                access,
    uint32_t                share,
    struct smb2_create_out *out)
{
    smb2c_send(c, smb2c_build_create_full(c, name, MBT_FILE_OPEN, access, share,
                                          MBT_FILE_NON_DIRECTORY_FILE, 0, NULL,
                                          NULL, 0));
    smb2c_wait(c);
    smb2c_parse_create(c, out);
    return out->status;
} /* oa_open_share */

/* The sharing check compares the opens' granted access (MS-FSA 2.1.5.1.2.2
 * "Algorithm to Check Sharing Access to an Existing Stream or Directory").  A
 * MAXIMUM_ALLOWED open of a READONLY file is granted no FILE_WRITE_DATA or
 * FILE_APPEND_DATA, so it does not conflict with a later open that shares
 * read and delete but not write; on a writable file it is granted them, and
 * does. */
static void
probe_share_mode_on_grant(struct smb2_conn *c)
{
    struct smb2_create_out o1, o2;
    uint32_t               st;

    printf("# share_mode_on_grant\n");
    if (!keeps_dos_attrs) {
        printf("# skip share_mode_on_grant: backend keeps no DOS attributes\n");
        return;
    }
    if (!oa_make_readonly_file(c, "r6")) {
        return;
    }
    st = oa_open_share(c, "r6", MBT_MAXIMUM_ALLOWED, MBT_FILE_SHARE_RWD, &o1);
    CHECK(st == ST_SUCCESS, "OPEN READONLY r6 MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = oa_open_share(c, "r6", OA_FILE_READ_DATA,
                       MBT_FILE_SHARE_READ | MBT_FILE_SHARE_DELETE, &o2);
    CHECK(st == ST_SUCCESS, "  then OPEN r6 FILE_READ_DATA not sharing write "
          "-> 0x%08x (the first open holds no write access)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o2.file_id);
    }
    smb2_close(c, o1.file_id);

    st = oa_open(c, "s6", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o1);
    CHECK(st == ST_SUCCESS, "setup: CREATE s6 -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o1.file_id);
    st = oa_open_share(c, "s6", MBT_MAXIMUM_ALLOWED, MBT_FILE_SHARE_RWD, &o1);
    CHECK(st == ST_SUCCESS, "OPEN s6 MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = oa_open_share(c, "s6", OA_FILE_READ_DATA,
                       MBT_FILE_SHARE_READ | MBT_FILE_SHARE_DELETE, &o2);
    CHECK(st == ST_SHARING_VIOLATION, "  then OPEN s6 FILE_READ_DATA not "
          "sharing write -> SHARING_VIOLATION (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o2.file_id);
    }
    smb2_close(c, o1.file_id);
} /* probe_share_mode_on_grant */

/* Mount the share on a passthrough backend: a fresh host directory under
 * $CHIMERA_MBT_SCRATCH (default cwd).  Exits 77 when that filesystem cannot
 * produce file handles. */
static void
oa_passthrough_setup(
    struct smb2_env *env,
    const char      *module,
    char            *dir,
    size_t           dir_len)
{
    const char *scratch = getenv("CHIMERA_MBT_SCRATCH");
    char       *abs_scratch;
    int         rc;

    if (!scratch || !scratch[0]) {
        scratch = ".";
    }
    abs_scratch = chimera_test_absolute_path(scratch);
    if (!abs_scratch) {
        fprintf(stderr, "realpath(%s) failed: %s\n", scratch, strerror(errno));
        exit(1);
    }
    snprintf(dir, dir_len, "%s/smb2_oa_XXXXXX", abs_scratch);
    free(abs_scratch);
    if (!mkdtemp(dir)) {
        fprintf(stderr, "mkdtemp(%s) failed: %s\n", dir, strerror(errno));
        exit(1);
    }

    rc = chimera_server_mount(env->server, "share", module, dir, NULL);
    if (rc == CHIMERA_VFS_ENOTSUP) {
        fprintf(stderr, "SKIP: %s backend needs a name_to_handle_at-capable "
                "scratch fs; %s is not one (set CHIMERA_MBT_SCRATCH)\n",
                module, dir);
        chimera_test_remove_tree(dir);
        _exit(77);
    }
    if (rc != 0) {
        fprintf(stderr, "mount %s at %s failed: status=%d\n", module, dir, rc);
        _exit(1);
    }
    chimera_server_create_share(env->server, "share", "share", 0);
    /* The probe logs on as a null session, which a share refuses by default;
     * open this one as the harness opens its own. */
    chimera_server_share_set_anonymous_access(env->server, "share");
} /* oa_passthrough_setup */

/* ---- a CREATE's EA buffer on an open of an existing file -----------------
 *
 * An SMB2_CREATE_EA_BUFFER ("ExtA") context carries EAs for the file the
 * CREATE makes; on an open of a file that already exists the server ignores
 * it (MS-SMB2 3.3.5.9.1).  An overwrite or supersede of the file's unnamed
 * stream replaces the file and must hold FILE_WRITE_EA (MS-FSA 2.1.5.1.2), so
 * it stores them.  A server that stores them on every open lets a user who
 * may only read a file add EAs to it and delete the ones it has. */

#define OA_ST_NO_EAS_ON_FILE 0xC0000052u

/* CREATE `name` with an ExtA context holding one FILE_FULL_EA_INFORMATION
 * entry (MS-FSCC 2.4.15): { NextEntryOffset 0, Flags 0, EaNameLength,
 * EaValueLength, name, NUL, value }.  An empty `ea_value` deletes the EA. */
static uint32_t
oa_open_exta(
    struct smb2_conn       *c,
    const char             *name,
    uint32_t                disp,
    uint32_t                access,
    uint32_t                create_options,
    const char             *ea_name,
    const char             *ea_value,
    struct smb2_create_out *o)
{
    static const uint8_t exta_tag[4] = { 'E', 'x', 't', 'A' };
    struct smb2_cctx     ctx;
    uint8_t              ea[64];
    size_t               name_len  = strlen(ea_name);
    size_t               value_len = strlen(ea_value);

    if (8 + name_len + 1 + value_len > sizeof(ea)) {
        CHECK(0, "%s: EA %s fits the probe's ExtA buffer", name, ea_name);
        o->status = ST_ACCESS_DENIED;
        return o->status;
    }
    memset(ea, 0, sizeof(ea));
    ea[5] = (uint8_t) name_len;                /* EaNameLength */
    p16(ea, 6, (uint16_t) value_len);          /* EaValueLength */
    memcpy(ea + 8, ea_name, name_len);
    memcpy(ea + 8 + name_len + 1, ea_value, value_len);

    ctx.name     = exta_tag;
    ctx.name_len = 4;
    ctx.data     = ea;
    ctx.data_len = (int) (8 + name_len + 1 + value_len);
    smb2c_send(c, smb2c_build_create_full(c, name, disp, access,
                                          MBT_FILE_SHARE_RWD, create_options, 0,
                                          NULL, &ctx, 1));
    smb2c_wait(c);
    smb2c_parse_create(c, o);
    return o->status;
} /* oa_open_exta */

/* Whether `file` holds the EA `ea_name`: 1 yes, 0 no, -1 cannot tell.  On a
 * passthrough backend read the host file's xattr (`dir` is the shared host
 * directory, see oa_ea_present); on memfs query FileFullEaInformation over
 * SMB.  The names this probe uses are upper case, so they compare exactly. */
static int
oa_has_ea(
    struct smb2_conn *c,
    const char       *file,
    const char       *dir,
    const char       *ea_name)
{
    struct smb2_create_out o;
    uint8_t                buf[1024];
    uint32_t               st, len = 0, off = 0;
    size_t                 name_len = strlen(ea_name);

    if (dir && dir[0]) {
#ifdef __linux__
        char path[600];
        char xname[64];

        snprintf(path, sizeof(path), "%s/%s", dir, file);
        snprintf(xname, sizeof(xname), "user.%s", ea_name);
        if (getxattr(path, xname, NULL, 0) >= 0) {
            return 1;
        }
        return errno == ENODATA ? 0 : -1;
#else  /* ifdef __linux__ */
        return -1;
#endif /* ifdef __linux__ */
    }

    st = oa_open(c, file, MBT_FILE_OPEN, OA_FILE_READ_EA, 0, 0, NULL, &o);
    if (st != ST_SUCCESS) {
        return -1;
    }
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                         o.file_id, 0, buf, sizeof(buf), &len);
    smb2_close(c, o.file_id);
    if (st == OA_ST_NO_EAS_ON_FILE) {
        return 0;
    }
    if (st != ST_SUCCESS) {
        return -1;
    }
    for (;;) {
        uint32_t next;
        uint32_t nlen;

        if (off + 8 > len) {
            return -1;
        }
        next = g32(buf, off);
        nlen = buf[off + 5];
        if (off + 8 + nlen > len) {
            return -1;
        }
        if (nlen == name_len && memcmp(buf + off + 8, ea_name, name_len) == 0) {
            return 1;
        }
        if (next == 0) {
            return 0;
        }
        off += next;
    }
} /* oa_has_ea */

static void
probe_exta_existing_open(
    struct smb2_env  *env,
    struct smb2_conn *c,
    const char       *dir)
{
    struct smb2_conn      *other;
    struct smb2_create_out o, oe;
    struct smb2_sd_ace     ace[1];
    uint8_t                sd[256];
    uint32_t               st;
    int                    len;

    printf("# exta_existing_open\n");

    /* This connection's own file, on every backend. */
    st = oa_open_exta(c, "xa1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                      MBT_FILE_NON_DIRECTORY_FILE, "NEWF", "1", &o);
    CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_CREATED,
          "CREATE xa1 with EA NEWF -> 0x%08x, action %u", st, o.action);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, o.file_id);
    CHECK(oa_has_ea(c, "xa1", dir, "NEWF") == 1,
          "  the CREATE that makes xa1 stores NEWF");

    st = oa_open_exta(c, "xa1", MBT_FILE_OPEN, MBT_FILE_READ_DATA,
                      MBT_FILE_NON_DIRECTORY_FILE, "OPENED", "1", &o);
    CHECK(st == ST_SUCCESS, "OPEN xa1 with EA OPENED -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_has_ea(c, "xa1", dir, "OPENED") == 0,
          "  FILE_OPEN ignores the EA buffer (no OPENED)");

    st = oa_open_exta(c, "xa1", MBT_FILE_OPEN_IF, MBT_FILE_READ_DATA,
                      MBT_FILE_NON_DIRECTORY_FILE, "OPENIF", "1", &o);
    CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_OPENED,
          "OPEN_IF existing xa1 with EA OPENIF -> 0x%08x, action %u", st,
          o.action);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_has_ea(c, "xa1", dir, "OPENIF") == 0,
          "  FILE_OPEN_IF of an existing file ignores it (no OPENIF)");

    st = oa_open_exta(c, "xa1", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                      MBT_FILE_NON_DIRECTORY_FILE, "OVERW", "1", &o);
    CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_OVERWRITTEN,
          "OVERWRITE_IF xa1 with EA OVERW -> 0x%08x, action %u", st, o.action);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_has_ea(c, "xa1", dir, "OVERW") == 1,
          "  an overwrite stores OVERW");

    /* Directories, streams and a second user's file: memfs (named streams,
     * descriptors set over SMB). */
    if (dir && dir[0]) {
        printf("# skip exta_existing_open part B: memfs only\n");
        return;
    }

    st = oa_open_exta(c, "xd1", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                      MBT_FILE_DIRECTORY_FILE, "NEWD", "1", &o);
    CHECK(st == ST_SUCCESS, "CREATE directory xd1 with EA NEWD -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_has_ea(c, "xd1", NULL, "NEWD") == 1,
          "  the CREATE that makes xd1 stores NEWD");
    st = oa_open_exta(c, "xd1", MBT_FILE_OPEN_IF, MBT_FILE_READ_DATA,
                      MBT_FILE_DIRECTORY_FILE, "OPEND", "1", &o);
    CHECK(st == ST_SUCCESS, "OPEN_IF existing directory xd1 with EA OPEND "
          "-> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_has_ea(c, "xd1", NULL, "OPEND") == 0,
          "  an OPEN_IF of an existing directory ignores it (no OPEND)");

    /* A stream CREATE that also makes the base file makes a new file. */
    st = oa_open_exta(c, "xs1:s", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED, 0,
                      "NEWB", "1", &o);
    CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_CREATED,
          "CREATE xs1:s, xs1 new, with EA NEWB -> 0x%08x, action %u", st,
          o.action);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_has_ea(c, "xs1", NULL, "NEWB") == 1,
          "  the stream CREATE that makes xs1 stores NEWB on xs1");

    /* A second user's file e1, which Everyone may only read, holding KEEP and
     * a stream e1:s.  Built while its owner can still write it: the stream
     * first, then the descriptor through the creating handle. */
    other = oa_other_conn(env);
    if (!other) {
        return;
    }
    st = oa_open_exta(other, "e1", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED,
                      MBT_FILE_NON_DIRECTORY_FILE, "KEEP", "1", &oe);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs e1 with EA KEEP -> 0x%08x",
          OA_OTHER_USER, st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = oa_open(other, "e1:s", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED, 0, 0,
                 NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs stream e1:s -> 0x%08x",
          OA_OTHER_USER, st);
    if (st == ST_SUCCESS) {
        smb2_close(other, o.file_id);
    }
    memset(ace, 0, sizeof(ace));
    ace[0].type        = 0;             /* ACCESS_ALLOWED */
    ace[0].access_mask = 0x00120089u;   /* FILE_GENERIC_READ */
    snprintf(ace[0].sid, sizeof(ace[0].sid), "S-1-1-0");
    len = smb2_sd_build(sd, sizeof(sd), NULL, NULL, ace, 1);
    st  = smb2_set_info_addl(other, SMB2_INFO_SECURITY_T, 0, oe.file_id,
                             OA_DACL_SECURITY_INFO, sd, (uint32_t) len);
    CHECK(st == ST_SUCCESS, "setup: SET e1's DACL to Everyone read only "
          "-> 0x%08x", st);
    smb2_close(other, oe.file_id);
    CHECK(oa_has_ea(c, "e1", NULL, "KEEP") == 1, "setup: e1 holds KEEP");

    /* This connection's user does not own e1. */
    st = oa_open_exta(c, "e1:s", MBT_FILE_OPEN, MBT_FILE_READ_DATA, 0,
                      "EVIL", "x", &o);
    CHECK(st == ST_SUCCESS, "OPEN e1:s READ_DATA with EA EVIL -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open_exta(c, "e1:s", MBT_FILE_OPEN, MBT_FILE_READ_DATA, 0,
                      "KEEP", "", &o);
    CHECK(st == ST_SUCCESS, "OPEN e1:s READ_DATA with EA KEEP deleted "
          "-> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open_exta(c, "e1", MBT_FILE_OPEN, MBT_FILE_READ_DATA,
                      MBT_FILE_NON_DIRECTORY_FILE, "PLAIN", "y", &o);
    CHECK(st == ST_SUCCESS, "OPEN e1 READ_DATA with EA PLAIN -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    /* A reader may not add a stream (it needs FILE_WRITE_DATA on e1), and
     * the file's EAs stay as they are. */
    st = oa_open_exta(c, "e1:t", MBT_FILE_CREATE, MBT_FILE_READ_DATA, 0,
                      "NEWS", "z", &o);
    CHECK(st == ST_ACCESS_DENIED, "CREATE new stream e1:t READ_DATA as a "
          "reader -> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open_exta(c, "e1", MBT_FILE_OVERWRITE_IF, MBT_FILE_READ_DATA,
                      MBT_FILE_NON_DIRECTORY_FILE, "OVER", "w", &o);
    CHECK(st == ST_ACCESS_DENIED, "OVERWRITE_IF e1 with EA OVER -> "
          "ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    CHECK(oa_has_ea(c, "e1", NULL, "KEEP") == 1,
          "  e1 still holds KEEP (a reader cannot delete it)");
    CHECK(oa_has_ea(c, "e1", NULL, "EVIL") == 0,
          "  no EVIL (a reader cannot add one through a stream open)");
    CHECK(oa_has_ea(c, "e1", NULL, "PLAIN") == 0,
          "  no PLAIN (a reader cannot add one through a plain open)");
    CHECK(oa_has_ea(c, "e1", NULL, "NEWS") == 0,
          "  no NEWS (a new stream is not a new file)");
    CHECK(oa_has_ea(c, "e1", NULL, "OVER") == 0,
          "  no OVER (the overwrite was refused)");
} /* probe_exta_existing_open */

#define OA_ST_CANNOT_DELETE 0xC0000121u

/* Whether the stream `name` does not exist: a FILE_OPEN of it answers
 * OBJECT_NAME_NOT_FOUND. */
static int
oa_stream_absent(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = oa_open(c, name, MBT_FILE_OPEN, MBT_FILE_READ_DATA, 0, 0, NULL, &o);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    return st == ST_OBJECT_NAME_NOT_FOUND;
} /* oa_stream_absent */

/* Adding a named stream to a file that already exists opens that file
 * (MS-FSA 2.1.5.1.2): the rights the CREATE asks for are checked against
 * the file's descriptor, whatever the disposition, so the new stream's
 * handle never holds a right the file refuses the caller.  A FILE_CREATE
 * of a stream on an existing file is no exception.  memfs only: named
 * streams, descriptors set over SMB. */
static void
probe_stream_create_access(
    struct smb2_env  *env,
    struct smb2_conn *c,
    const char       *dir)
{
    struct smb2_conn      *other;
    struct smb2_create_out o, oe;
    struct smb2_sd_ace     ace[1];
    uint8_t                sd[256];
    uint32_t               st, st_open_if;
    int                    len;

    printf("# stream_create_access\n");
    if (dir && dir[0]) {
        printf("# skip stream_create_access: memfs only\n");
        return;
    }
    other = oa_other_conn(env);
    if (!other) {
        return;
    }

    /* sa1: a second user's file, which Everyone may only read, holding KEEP
     * and a stream sa1:s.  Built while its owner can still write it. */
    st = oa_open_exta(other, "sa1", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED,
                      MBT_FILE_NON_DIRECTORY_FILE, "KEEP", "1", &oe);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs sa1 with EA KEEP -> 0x%08x",
          OA_OTHER_USER, st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = oa_open(other, "sa1:s", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED, 0, 0,
                 NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs stream sa1:s -> 0x%08x",
          OA_OTHER_USER, st);
    if (st == ST_SUCCESS) {
        smb2_close(other, o.file_id);
    }
    memset(ace, 0, sizeof(ace));
    ace[0].type        = 0;             /* ACCESS_ALLOWED */
    ace[0].access_mask = 0x00120089u;   /* FILE_GENERIC_READ */
    snprintf(ace[0].sid, sizeof(ace[0].sid), "S-1-1-0");
    len = smb2_sd_build(sd, sizeof(sd), NULL, NULL, ace, 1);
    st  = smb2_set_info_addl(other, SMB2_INFO_SECURITY_T, 0, oe.file_id,
                             OA_DACL_SECURITY_INFO, sd, (uint32_t) len);
    CHECK(st == ST_SUCCESS, "setup: SET sa1's DACL to Everyone read only "
          "-> 0x%08x", st);
    smb2_close(other, oe.file_id);

    /* sw1: a second user's file, which Everyone may read and write, but
     * whose descriptor only its owner may change. */
    st = oa_create_with_dacl(other, "sw1", MBT_FILE_NON_DIRECTORY_FILE,
                             OA_READ_WRITE, &o);
    CHECK(st == ST_SUCCESS, "setup: %s CREATEs sw1, Everyone read and write "
          "-> 0x%08x", OA_OTHER_USER, st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(other, o.file_id);

    /* A reader asking, through a new stream, for rights sa1 refuses it. */
    st = oa_open(c, "sa1:a", MBT_FILE_CREATE, MBT_GENERIC_WRITE, 0, 0, NULL,
                 &o);
    CHECK(st == ST_ACCESS_DENIED, "CREATE new stream sa1:a GENERIC_WRITE as "
          "a reader -> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "sa1:u", MBT_FILE_CREATE,
                 OA_FILE_WRITE_EA | MBT_SYNCHRONIZE, 0, 0, NULL, &o);
    CHECK(st == ST_ACCESS_DENIED, "CREATE new stream sa1:u FILE_WRITE_EA as "
          "a reader -> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        st = oa_set_class(c, o.file_id, SMB2_FILE_FULL_EA_INFO_T);
        printf("#   SET FileFullEaInformation through sa1:u -> 0x%08x\n", st);
        smb2_close(c, o.file_id);
    }
    /* A stream that exists is a name collision whatever the FILE_CREATE asks
     * for: it fails before the rights are checked (MS-FSA 2.1.5.1.2). */
    st = oa_open(c, "sa1:s", MBT_FILE_CREATE,
                 OA_FILE_WRITE_EA | MBT_SYNCHRONIZE, 0, 0, NULL, &o);
    CHECK(st == ST_OBJECT_NAME_COLLISION, "CREATE existing stream sa1:s "
          "FILE_WRITE_EA as a reader -> OBJECT_NAME_COLLISION (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_has_ea(c, "sa1", NULL, "PROBE.EA") == 0,
          "  sa1 has no PROBE.EA (a reader cannot add one through a stream)");
    CHECK(oa_has_ea(c, "sa1", NULL, "KEEP") == 1, "  sa1 still holds KEEP");
    CHECK(oa_stream_absent(c, "sa1:a"), "  no stream sa1:a");
    CHECK(oa_stream_absent(c, "sa1:u"), "  no stream sa1:u");

    /* A writer asking, through a new stream, for a right sw1 refuses it. */
    st = oa_open(c, "sw1:d", MBT_FILE_CREATE, OA_WRITE_DAC | MBT_SYNCHRONIZE,
                 0, 0, NULL, &o);
    CHECK(st == ST_ACCESS_DENIED, "CREATE new stream sw1:d WRITE_DAC as a "
          "non-owner -> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_stream_absent(c, "sw1:d"), "  no stream sw1:d");

    /* FILE_ATTRIBUTE_READONLY fences what the CREATE asks for (MS-FSA
     * 2.1.5.1.2.1), on this connection's own file. */
    if (oa_make_readonly_file(c, "sro1")) {
        st = oa_open(c, "sro1:w", MBT_FILE_CREATE, MBT_FILE_WRITE_DATA, 0, 0,
                     NULL, &o);
        CHECK(st == ST_ACCESS_DENIED, "CREATE new stream sro1:w WRITE_DATA on "
              "a READONLY file -> ACCESS_DENIED (0x%08x)", st);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        st = oa_open(c, "sro1:x", MBT_FILE_CREATE,
                     MBT_FILE_READ_DATA | MBT_DELETE, MBT_FILE_DELETE_ON_CLOSE,
                     0, NULL, &o);
        CHECK(st == OA_ST_CANNOT_DELETE, "CREATE new stream sro1:x "
              "DELETE_ON_CLOSE on a READONLY file -> CANNOT_DELETE (0x%08x)",
              st);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        /* Two refusals at once: a FILE_CREATE, which answers only after the
         * stream lookup, gives the one a FILE_OPEN_IF gives. */
        st_open_if = oa_open(c, "sro1:y", MBT_FILE_OPEN_IF,
                             MBT_GENERIC_WRITE | MBT_DELETE,
                             MBT_FILE_DELETE_ON_CLOSE, 0, NULL, &o);
        if (st_open_if == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        st = oa_open(c, "sro1:y", MBT_FILE_CREATE,
                     MBT_GENERIC_WRITE | MBT_DELETE, MBT_FILE_DELETE_ON_CLOSE,
                     0, NULL, &o);
        CHECK(st != ST_SUCCESS && st == st_open_if, "CREATE new stream sro1:y "
              "GENERIC_WRITE DELETE_ON_CLOSE on a READONLY file -> refused as "
              "OPEN_IF is (0x%08x, OPEN_IF 0x%08x)", st, st_open_if);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        st = oa_open(c, "sro1:r", MBT_FILE_CREATE, MBT_FILE_READ_DATA, 0, 0,
                     NULL, &o);
        CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_CREATED,
              "CREATE new stream sro1:r READ_DATA on a READONLY file "
              "-> 0x%08x, action %u", st, o.action);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        /* sro1:r exists now: a collision, READONLY or not, and a
         * delete-on-close that is refused deletes nothing. */
        st = oa_open(c, "sro1:r", MBT_FILE_CREATE, MBT_GENERIC_WRITE, 0, 0,
                     NULL, &o);
        CHECK(st == ST_OBJECT_NAME_COLLISION, "CREATE existing stream sro1:r "
              "GENERIC_WRITE on a READONLY file -> OBJECT_NAME_COLLISION "
              "(0x%08x)", st);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        st = oa_open(c, "sro1:r", MBT_FILE_CREATE,
                     MBT_FILE_READ_DATA | MBT_DELETE, MBT_FILE_DELETE_ON_CLOSE,
                     0, NULL, &o);
        CHECK(st == ST_OBJECT_NAME_COLLISION, "CREATE existing stream sro1:r "
              "DELETE_ON_CLOSE on a READONLY file -> OBJECT_NAME_COLLISION "
              "(0x%08x)", st);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        /* READONLY takes FILE_WRITE_DATA out of a MAXIMUM_ALLOWED grant, and
         * adding a stream needs it (MS-FSA 2.1.5.1.2.1).  Opening the stream
         * that exists does not. */
        st = oa_open(c, "sro1:m", MBT_FILE_OPEN_IF, MBT_MAXIMUM_ALLOWED, 0, 0,
                     NULL, &o);
        CHECK(st == ST_ACCESS_DENIED, "OPEN_IF new stream sro1:m "
              "MAXIMUM_ALLOWED on a READONLY file -> ACCESS_DENIED (0x%08x)",
              st);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        st = oa_open(c, "sro1:n", MBT_FILE_CREATE, MBT_MAXIMUM_ALLOWED, 0, 0,
                     NULL, &o);
        CHECK(st == ST_ACCESS_DENIED, "CREATE new stream sro1:n "
              "MAXIMUM_ALLOWED on a READONLY file -> ACCESS_DENIED (0x%08x)",
              st);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        st = oa_open(c, "sro1:r", MBT_FILE_OPEN_IF, MBT_MAXIMUM_ALLOWED, 0, 0,
                     NULL, &o);
        CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_OPENED,
              "OPEN_IF existing stream sro1:r MAXIMUM_ALLOWED on a READONLY "
              "file -> 0x%08x, action %u", st, o.action);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
        CHECK(oa_stream_absent(c, "sro1:w"), "  no stream sro1:w");
        CHECK(oa_stream_absent(c, "sro1:x"), "  no stream sro1:x");
        CHECK(oa_stream_absent(c, "sro1:m"), "  no stream sro1:m");
        CHECK(oa_stream_absent(c, "sro1:n"), "  no stream sro1:n");
    }

    /* Creating a stream on a file that exists needs FILE_WRITE_DATA on the
     * file, whatever the CREATE asks for (MS-FSA 2.1.5.1.2, stream not
     * found).  A reader of sa1 may not add one, and nothing is created. */
    st = oa_open(c, "sa1", MBT_FILE_OPEN, MBT_FILE_WRITE_DATA, 0, 0, NULL, &o);
    CHECK(st == ST_ACCESS_DENIED, "OPEN sa1 WRITE_DATA as a reader "
          "-> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "sa1:b", MBT_FILE_OPEN_IF, MBT_MAXIMUM_ALLOWED, 0, 0, NULL,
                 &o);
    CHECK(st == ST_ACCESS_DENIED, "OPEN_IF new stream sa1:b MAXIMUM_ALLOWED "
          "as a reader -> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "sa1:c", MBT_FILE_OPEN_IF, MBT_FILE_READ_DATA, 0, 0, NULL,
                 &o);
    CHECK(st == ST_ACCESS_DENIED, "OPEN_IF new stream sa1:c READ_DATA as a "
          "reader -> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "sa1:e", MBT_FILE_CREATE, MBT_FILE_READ_DATA, 0, 0, NULL,
                 &o);
    CHECK(st == ST_ACCESS_DENIED, "CREATE new stream sa1:e READ_DATA as a "
          "reader -> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "sa1:o", MBT_FILE_OVERWRITE_IF, MBT_FILE_READ_DATA, 0, 0,
                 NULL, &o);
    CHECK(st == ST_ACCESS_DENIED, "OVERWRITE_IF new stream sa1:o READ_DATA "
          "as a reader -> ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    CHECK(oa_stream_absent(c, "sa1:b"), "  no stream sa1:b");
    CHECK(oa_stream_absent(c, "sa1:c"), "  no stream sa1:c");
    CHECK(oa_stream_absent(c, "sa1:e"), "  no stream sa1:e");
    CHECK(oa_stream_absent(c, "sa1:o"), "  no stream sa1:o");

    /* The stream that exists is the reader's to open, as before; a
     * FILE_CREATE of it is a name collision. */
    st = oa_open(c, "sa1:s", MBT_FILE_OPEN, MBT_FILE_READ_DATA, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS, "OPEN existing stream sa1:s READ_DATA as a "
          "reader -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "sa1:s", MBT_FILE_OPEN_IF, MBT_FILE_READ_DATA, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_OPENED,
          "OPEN_IF existing stream sa1:s READ_DATA as a reader -> 0x%08x, "
          "action %u", st, o.action);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "sa1:s", MBT_FILE_CREATE, MBT_FILE_READ_DATA, 0, 0, NULL,
                 &o);
    CHECK(st == ST_OBJECT_NAME_COLLISION, "CREATE existing stream sa1:s "
          "READ_DATA as a reader -> OBJECT_NAME_COLLISION (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }

    /* A caller who may write sw1 adds streams to it, asking for no more
     * than it needs.  The grant is what was asked for. */
    st = oa_open(c, "sw1:a", MBT_FILE_CREATE, MBT_FILE_READ_DATA, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_CREATED,
          "CREATE new stream sw1:a READ_DATA as a writer -> 0x%08x, "
          "action %u", st, o.action);
    if (st == ST_SUCCESS) {
        uint32_t ga = oa_access_info(c, o.file_id);

        CHECK(!(ga & OA_FILE_WRITE_DATA), "  granted access 0x%08x has no "
              "FILE_WRITE_DATA", ga);
        smb2_close(c, o.file_id);
    }
    st = oa_open(c, "sw1:b", MBT_FILE_OPEN_IF, MBT_MAXIMUM_ALLOWED, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS && o.action == MBT_FILE_ACT_CREATED,
          "OPEN_IF new stream sw1:b MAXIMUM_ALLOWED as a writer -> 0x%08x, "
          "action %u", st, o.action);
    if (st == ST_SUCCESS) {
        uint32_t ga = oa_access_info(c, o.file_id);

        CHECK(!(ga & OA_WRITE_DAC), "  granted access 0x%08x has no WRITE_DAC",
              ga);
        smb2_close(c, o.file_id);
    }
} /* probe_stream_create_access */

/* CREATE `name` and, if that succeeds, close the handle; returns the
 * CREATE's status. */
static uint32_t
oa_open_status(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          disp,
    uint32_t          access,
    uint32_t          create_options)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = oa_open(c, name, disp, access, create_options, 0, NULL, &o);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    return st;
} /* oa_open_status */

/* Make `name` as `c`, its descriptor one Everyone entry of `mask`. */
static int
oa_make_with_dacl(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          create_options,
    uint32_t          mask)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = oa_create_with_dacl(c, name, create_options, mask, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE %s, Everyone 0x%08x -> 0x%08x",
          name, mask, st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    return st == ST_SUCCESS;
} /* oa_make_with_dacl */

/* Directories anyone may read and add to, without FILE_DELETE_CHILD.  The
 * engine takes FILE_ADD_FILE and FILE_TRAVERSE together, a directory's POSIX w
 * and x, as FILE_DELETE_CHILD, and a mkdir needs FILE_TRAVERSE: so one mask to
 * add files and one to add directories. */
#define OA_ADD_FILE   0x0012008bu  /* FILE_GENERIC_READ | FILE_ADD_FILE */
#define OA_ADD_SUBDIR 0x001200adu  /* FILE_GENERIC_READ | FILE_ADD_SUBDIRECTORY |
                                    * FILE_TRAVERSE */

/* A directory (Everyone OA_ADD_FILE) whose files inherit an entry that denies
 * Everyone DELETE. */
static int
oa_make_dir_inherit_deny_delete(
    struct smb2_conn *c,
    const char       *name)
{
    static const uint8_t   secd_tag[4] = { 'S', 'e', 'c', 'D' };
    struct smb2_sd_ace     ace[3];
    struct smb2_cctx       ctx;
    struct smb2_create_out o;
    uint8_t                sd[256];
    uint32_t               st;
    int                    len;

    memset(ace, 0, sizeof(ace));
    ace[0].type        = 1;             /* ACCESS_DENIED */
    ace[0].flags       = 0x01 | 0x08;   /* OBJECT_INHERIT | INHERIT_ONLY */
    ace[0].access_mask = MBT_DELETE;
    ace[1].type        = 0;             /* ACCESS_ALLOWED */
    ace[1].access_mask = OA_ADD_FILE;
    ace[2].type        = 0;
    ace[2].flags       = 0x01 | 0x08;
    ace[2].access_mask = OA_READ_WRITE;
    for (int i = 0; i < 3; i++) {
        snprintf(ace[i].sid, sizeof(ace[i].sid), "S-1-1-0");
    }
    len = smb2_sd_build(sd, sizeof(sd), NULL, NULL, ace, 3);

    ctx.name     = secd_tag;
    ctx.name_len = 4;
    ctx.data     = sd;
    ctx.data_len = len > 0 ? len : 0;
    smb2c_send(c, smb2c_build_create_full(c, name, MBT_FILE_CREATE,
                                          MBT_MAXIMUM_ALLOWED, MBT_FILE_SHARE_RWD,
                                          MBT_FILE_DIRECTORY_FILE, 0, NULL,
                                          &ctx, 1));
    smb2c_wait(c);
    smb2c_parse_create(c, &o);
    st = o.status;
    CHECK(len > 0 && st == ST_SUCCESS, "setup: CREATE directory %s, its files "
          "inherit a deny of DELETE -> 0x%08x", name, st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    return len > 0 && st == ST_SUCCESS;
} /* oa_make_dir_inherit_deny_delete */

/* An open of the share root that is refused leaves nothing behind: `other` can
 * still open the root without sharing DELETE. */
static void
oa_check_root_refused(
    struct smb2_conn *c,
    struct smb2_conn *other,
    uint32_t          access,
    uint32_t          create_options,
    const char       *what)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = oa_open_status(c, "", MBT_FILE_OPEN, access, create_options);
    CHECK(st == ST_ACCESS_DENIED, "OPEN share root %s -> ACCESS_DENIED (0x%08x)",
          what, st);

    smb2c_send(other, smb2c_build_create_full(other, "", MBT_FILE_OPEN,
                                              MBT_FILE_READ_DATA,
                                              MBT_FILE_SHARE_READ |
                                              MBT_FILE_SHARE_WRITE,
                                              0, 0, NULL, NULL, 0));
    smb2c_wait(other);
    smb2c_parse_create(other, &o);
    CHECK(o.status == ST_SUCCESS, "  then OPEN share root not sharing DELETE -> "
          "0x%08x (the refused open holds no DELETE)", o.status);
    if (o.status == ST_SUCCESS) {
        smb2_close(other, o.file_id);
    }
} /* oa_check_root_refused */

/* An open that asks for DELETE is granted it by the object's own descriptor,
 * or by FILE_DELETE_CHILD on the parent directory, and is refused when neither
 * grants it (MS-FSA 2.1.5.1.2.1).  A second user owns the objects; this
 * connection's anonymous user opens them.  memfs only: the descriptors are set
 * by the CREATE's SecD context. */
static void
probe_delete_access(
    struct smb2_env  *env,
    struct smb2_conn *c,
    const char       *dir)
{
    const uint32_t         rd  = MBT_FILE_READ_ACCESS;
    const uint32_t         del = MBT_FILE_READ_DATA | MBT_DELETE;
    struct smb2_conn      *other;
    struct smb2_create_out o;
    uint32_t               st, ga;

    printf("# delete_access\n");
    if (dir && dir[0]) {
        printf("# skip delete_access: memfs only\n");
        return;
    }
    other = oa_other_conn(env);
    if (!other) {
        return;
    }

    /* dn and ds grant Everyone no FILE_DELETE_CHILD; dp grants everything. */
    if (!oa_make_with_dacl(c, "dn", MBT_FILE_DIRECTORY_FILE, OA_ADD_FILE) ||
        !oa_make_with_dacl(c, "ds", MBT_FILE_DIRECTORY_FILE, OA_ADD_SUBDIR) ||
        !oa_make_with_dacl(c, "dp", MBT_FILE_DIRECTORY_FILE, MBT_FILE_ALL_ACCESS) ||
        !oa_make_dir_inherit_deny_delete(c, "di") ||
        !oa_make_with_dacl(other, "dn\\r", MBT_FILE_NON_DIRECTORY_FILE, rd) ||
        !oa_make_with_dacl(other, "dn\\none", MBT_FILE_NON_DIRECTORY_FILE,
                           MBT_FILE_READ_ATTRIBUTES) ||
        !oa_make_with_dacl(other, "dn\\d", MBT_FILE_NON_DIRECTORY_FILE,
                           rd | MBT_DELETE) ||
        !oa_make_with_dacl(other, "dn\\w", MBT_FILE_NON_DIRECTORY_FILE,
                           OA_READ_WRITE) ||
        !oa_make_with_dacl(other, "dn\\g", MBT_FILE_NON_DIRECTORY_FILE,
                           MBT_FILE_ALL_ACCESS & ~MBT_DELETE) ||
        !oa_make_with_dacl(other, "ds\\sub", MBT_FILE_DIRECTORY_FILE, rd) ||
        !oa_make_with_dacl(other, "dp\\r", MBT_FILE_NON_DIRECTORY_FILE, rd) ||
        !oa_make_with_dacl(other, "dp\\w", MBT_FILE_NON_DIRECTORY_FILE,
                           OA_READ_WRITE) ||
        !oa_make_with_dacl(other, "dp\\g", MBT_FILE_NON_DIRECTORY_FILE,
                           MBT_FILE_ALL_ACCESS & ~MBT_DELETE) ||
        !oa_make_with_dacl(other, "dp\\sub", MBT_FILE_DIRECTORY_FILE, rd)) {
        return;
    }
    st = oa_open_status(other, "dn\\w:s", MBT_FILE_CREATE, OA_FILE_WRITE_DATA, 0);
    CHECK(st == ST_SUCCESS, "setup: CREATE stream dn\\w:s -> 0x%08x", st);
    st = oa_open_status(other, "dp\\w:s", MBT_FILE_CREATE, OA_FILE_WRITE_DATA, 0);
    CHECK(st == ST_SUCCESS, "setup: CREATE stream dp\\w:s -> 0x%08x", st);

    /* Neither the file nor its parent grants DELETE. */
    st = oa_open_status(c, "dn\\r", MBT_FILE_OPEN, MBT_FILE_READ_DATA, 0);
    CHECK(st == ST_SUCCESS, "OPEN dn\\r READ_DATA as a reader -> 0x%08x", st);
    st = oa_open_status(c, "dn\\r", MBT_FILE_OPEN, del, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dn\\r READ_DATA|DELETE, granted by "
          "neither file nor parent -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "dn\\r", MBT_FILE_OPEN, MBT_DELETE, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dn\\r DELETE alone -> ACCESS_DENIED "
          "(0x%08x)", st);
    st = oa_open_status(c, "dn\\r", MBT_FILE_OPEN, MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dn\\r DELETE with "
          "FILE_DELETE_ON_CLOSE -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "dn\\r", MBT_FILE_OPEN,
                        MBT_MAXIMUM_ALLOWED | MBT_DELETE, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dn\\r MAXIMUM_ALLOWED|DELETE -> "
          "ACCESS_DENIED (0x%08x)", st);
    /* FILE_DELETE_ON_CLOSE needs DELETE in the access MAXIMUM_ALLOWED resolves
     * to, not only in what the CREATE could have asked for. */
    st = oa_open_status(c, "dn\\r", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED, 0);
    CHECK(st == ST_SUCCESS, "OPEN dn\\r MAXIMUM_ALLOWED -> 0x%08x", st);
    st = oa_open_status(c, "dn\\r", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dn\\r MAXIMUM_ALLOWED with "
          "FILE_DELETE_ON_CLOSE -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "dn\\none", MBT_FILE_OPEN, MBT_DELETE, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dn\\none DELETE, with no access to the "
          "file -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "dn\\g", MBT_FILE_OPEN, OA_GENERIC_ALL, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dn\\g GENERIC_ALL, the file granting "
          "all but DELETE -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "ds\\sub", MBT_FILE_OPEN, del, MBT_FILE_DIRECTORY_FILE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN directory ds\\sub with DELETE -> "
          "ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "ds\\sub", MBT_FILE_OPEN_IF, del,
                        MBT_FILE_DIRECTORY_FILE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN_IF directory ds\\sub with DELETE -> "
          "ACCESS_DENIED (0x%08x)", st);

    /* FILE_ATTRIBUTE_READONLY refuses FILE_DELETE_ON_CLOSE before the
     * descriptors are read (MS-FSA 2.1.5.1.2.1). */
    st = oa_create_with_dacl(other, "dn\\ro", MBT_FILE_NON_DIRECTORY_FILE,
                             rd | OA_FILE_WRITE_ATTRIBUTES, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE dn\\ro -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = oa_set_attributes(other, o.file_id, MBT_FILE_ATTRIBUTE_READONLY);
        CHECK(st == ST_SUCCESS, "setup: SET READONLY on dn\\ro -> 0x%08x", st);
        smb2_close(other, o.file_id);
    }
    st = oa_open_status(c, "dn\\ro", MBT_FILE_OPEN, MBT_DELETE, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN READONLY dn\\ro DELETE -> ACCESS_DENIED "
          "(0x%08x)", st);
    st = oa_open_status(c, "dn\\ro", MBT_FILE_OPEN, MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == OA_ST_CANNOT_DELETE, "OPEN READONLY dn\\ro DELETE with "
          "FILE_DELETE_ON_CLOSE -> CANNOT_DELETE (0x%08x)", st);
    st = oa_open_status(c, "dn\\ro", MBT_FILE_OPEN, MBT_DELETE | OA_WRITE_DAC,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == OA_ST_CANNOT_DELETE, "OPEN READONLY dn\\ro DELETE|WRITE_DAC "
          "with FILE_DELETE_ON_CLOSE -> CANNOT_DELETE (0x%08x)", st);

    st = oa_open_status(c, "dn\\ro:n", MBT_FILE_CREATE, MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == OA_ST_CANNOT_DELETE, "FILE_CREATE of a new stream dn\\ro:n "
          "DELETE with FILE_DELETE_ON_CLOSE -> CANNOT_DELETE (0x%08x)", st);
    /* Write access to a READONLY file is refused first. */
    st = oa_open_status(c, "dn\\ro", MBT_FILE_OPEN,
                        OA_FILE_WRITE_DATA | MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN READONLY dn\\ro WRITE_DATA|DELETE with "
          "FILE_DELETE_ON_CLOSE -> ACCESS_DENIED (0x%08x)", st);

    oa_check_root_refused(c, other, MBT_DELETE, 0, "DELETE");
    oa_check_root_refused(c, other, MBT_MAXIMUM_ALLOWED,
                          MBT_FILE_DELETE_ON_CLOSE,
                          "MAXIMUM_ALLOWED with FILE_DELETE_ON_CLOSE");

    /* A named stream takes its access from its file. */
    st = oa_open_status(c, "dn\\w:s", MBT_FILE_OPEN, del, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN stream dn\\w:s with DELETE -> "
          "ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "dn\\w:s", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN stream dn\\w:s MAXIMUM_ALLOWED with "
          "FILE_DELETE_ON_CLOSE -> ACCESS_DENIED (0x%08x)", st);
    CHECK(!oa_stream_absent(c, "dn\\w:s"), "  dn\\w:s is still there");
    st = oa_open_status(c, "dn\\w:s", MBT_FILE_CREATE, del, 0);
    CHECK(st == ST_OBJECT_NAME_COLLISION, "FILE_CREATE of the existing stream "
          "dn\\w:s with DELETE -> OBJECT_NAME_COLLISION (0x%08x)", st);
    st = oa_open_status(c, "dn\\w:n", MBT_FILE_CREATE, del, 0);
    CHECK(st == ST_ACCESS_DENIED, "FILE_CREATE of a new stream dn\\w:n with "
          "DELETE -> ACCESS_DENIED (0x%08x)", st);
    CHECK(oa_stream_absent(c, "dn\\w:n"), "  dn\\w:n was not created");

    /* The file's own descriptor grants it. */
    st = oa_open(c, "dn\\d", MBT_FILE_OPEN, del, 0, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN dn\\d with DELETE, granted by the file -> "
          "0x%08x", st);
    if (st == ST_SUCCESS) {
        st = smb2_set_disposition(c, o.file_id, 1);
        CHECK(st == ST_SUCCESS, "  SET Disposition -> 0x%08x", st);
        smb2_close(c, o.file_id);
        st = oa_open_status(c, "dn\\d", MBT_FILE_OPEN, MBT_FILE_READ_DATA, 0);
        CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  dn\\d is gone -> 0x%08x", st);
    }

    /* The parent grants it. */
    st = oa_open_status(c, "dp\\w:s", MBT_FILE_OPEN, MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_SUCCESS, "OPEN stream dp\\w:s DELETE with "
          "FILE_DELETE_ON_CLOSE, granted by the parent -> 0x%08x", st);
    CHECK(oa_stream_absent(c, "dp\\w:s"), "  dp\\w:s is gone");
    st = oa_open_status(c, "dp\\w:n", MBT_FILE_CREATE, del, 0);
    CHECK(st == ST_SUCCESS, "FILE_CREATE of a new stream dp\\w:n with DELETE "
          "-> 0x%08x", st);
    st = oa_open_status(c, "dp\\w:n", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_SUCCESS, "OPEN stream dp\\w:n MAXIMUM_ALLOWED with "
          "FILE_DELETE_ON_CLOSE, granted by the parent -> 0x%08x", st);
    CHECK(oa_stream_absent(c, "dp\\w:n"), "  dp\\w:n is gone");
    st = oa_open_status(c, "dp\\sub", MBT_FILE_OPEN, del, MBT_FILE_DIRECTORY_FILE);
    CHECK(st == ST_SUCCESS, "OPEN directory dp\\sub with DELETE -> 0x%08x", st);
    st = oa_open_status(c, "dp\\sub", MBT_FILE_OPEN_IF, del,
                        MBT_FILE_DIRECTORY_FILE);
    CHECK(st == ST_SUCCESS, "OPEN_IF directory dp\\sub with DELETE -> 0x%08x",
          st);
    st = oa_open_status(c, "dp\\g", MBT_FILE_OPEN, OA_GENERIC_ALL, 0);
    CHECK(st == ST_SUCCESS, "OPEN dp\\g GENERIC_ALL, the file granting all but "
          "DELETE -> 0x%08x", st);
    st = oa_open(c, "dp\\r", MBT_FILE_OPEN, del, 0, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN dp\\r READ_DATA|DELETE -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        ga = oa_access_info(c, o.file_id);
        CHECK(ga == del, "  granted access is what was asked for (0x%08x)", ga);
        st = smb2_set_disposition(c, o.file_id, 1);
        CHECK(st == ST_SUCCESS, "  SET Disposition -> 0x%08x", st);
        smb2_close(c, o.file_id);
        st = oa_open_status(c, "dp\\r", MBT_FILE_OPEN, MBT_FILE_READ_DATA, 0);
        CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  dp\\r is gone -> 0x%08x", st);
    }

    /* The parent's grant covers DELETE alone. */
    st = oa_open_status(c, "dp\\sub", MBT_FILE_OPEN, MBT_DELETE | OA_WRITE_DAC,
                        MBT_FILE_DIRECTORY_FILE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dp\\sub DELETE|WRITE_DAC, which the "
          "parent does not grant -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "dp\\sub", MBT_FILE_OPEN,
                        MBT_MAXIMUM_ALLOWED | MBT_DELETE | OA_WRITE_DAC,
                        MBT_FILE_DIRECTORY_FILE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN dp\\sub MAXIMUM_ALLOWED|DELETE|"
          "WRITE_DAC -> ACCESS_DENIED (0x%08x)", st);

    /* The open that makes a file is not refused DELETE by what the file
     * inherits (MS-FSA 2.1.5.1.1); a later one is. */
    st = oa_open_status(c, "di\\n", MBT_FILE_OPEN_IF, del, 0);
    CHECK(st == ST_SUCCESS, "OPEN_IF that makes di\\n, which inherits a deny of "
          "DELETE, with DELETE -> 0x%08x", st);
    st = oa_open_status(c, "di\\n", MBT_FILE_OPEN_IF, del, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN_IF of di\\n again -> ACCESS_DENIED "
          "(0x%08x)", st);
} /* probe_delete_access */

/* FileLinkInformation through an open handle (FILE_LINK_INFORMATION_TYPE_2,
 * MS-FSCC 2.4.28.2). */
static uint32_t
oa_link_opt(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    const char       *new_name,
    int               replace_if_exists)
{
    uint8_t buf[20 + 512];
    int     nlen = utf16le(new_name, buf + 20);

    memset(buf, 0, 20);
    buf[0] = (uint8_t) (replace_if_exists ? 1 : 0);
    p32(buf, 16, (uint32_t) nlen);
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_LINK_INFO_T, fid,
                         buf, (uint32_t) (20 + nlen));
} /* oa_link_opt */

static uint32_t
oa_link(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    const char       *new_name)
{
    return oa_link_opt(c, fid, new_name, 0);
} /* oa_link */

/* Open `name` for `access` and link it as `new_name`. */
static uint32_t
oa_open_link(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          access,
    const char       *new_name)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = oa_open(c, name, MBT_FILE_OPEN, access, 0, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "  OPEN %s 0x%08x -> 0x%08x", name, access, st);
    if (st != ST_SUCCESS) {
        return st;
    }
    st = oa_link(c, o.file_id, new_name);
    smb2_close(c, o.file_id);
    return st;
} /* oa_open_link */

/* Replace the DACL of `name` with one Everyone entry of `mask`. */
static void
oa_set_dacl(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          mask)
{
    struct smb2_sd_ace     ace[1];
    struct smb2_create_out o;
    uint8_t                sd[256];
    uint32_t               st;
    int                    len;

    memset(ace, 0, sizeof(ace));
    ace[0].access_mask = mask;
    snprintf(ace[0].sid, sizeof(ace[0].sid), "S-1-1-0");
    len = smb2_sd_build(sd, sizeof(sd), NULL, NULL, ace, 1);

    st = oa_open(c, name, MBT_FILE_OPEN, OA_WRITE_DAC, 0, 0, NULL, &o);
    if (len > 0 && st == ST_SUCCESS) {
        st = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, o.file_id,
                                OA_DACL_SECURITY_INFO, sd, (uint32_t) len);
        smb2_close(c, o.file_id);
    }
    CHECK(len > 0 && st == ST_SUCCESS,
          "setup: SET DACL of %s, Everyone 0x%08x -> 0x%08x", name, mask, st);
} /* oa_set_dacl */

/* A directory that grants Everyone everything but FILE_DELETE_CHILD, which it
 * denies.  Leaving the right out is not enough: the engine takes FILE_ADD_FILE
 * and FILE_TRAVERSE together as FILE_DELETE_CHILD. */
static int
oa_make_dir_deny_delete_child(
    struct smb2_conn *c,
    const char       *name)
{
    static const uint8_t   secd_tag[4] = { 'S', 'e', 'c', 'D' };
    struct smb2_sd_ace     ace[2];
    struct smb2_cctx       ctx;
    struct smb2_create_out o;
    uint8_t                sd[256];
    uint32_t               st = ST_INVALID_PARAMETER;
    int                    len;

    memset(ace, 0, sizeof(ace));
    ace[0].type        = 1;             /* ACCESS_DENIED */
    ace[0].access_mask = OA_FILE_DELETE_CHILD;
    ace[1].type        = 0;             /* ACCESS_ALLOWED */
    ace[1].access_mask = MBT_FILE_ALL_ACCESS & ~OA_FILE_DELETE_CHILD;
    for (int i = 0; i < 2; i++) {
        snprintf(ace[i].sid, sizeof(ace[i].sid), "S-1-1-0");
    }
    len = smb2_sd_build(sd, sizeof(sd), NULL, NULL, ace, 2);
    if (len > 0) {
        ctx.name     = secd_tag;
        ctx.name_len = 4;
        ctx.data     = sd;
        ctx.data_len = len;
        smb2c_send(c, smb2c_build_create_full(c, name, MBT_FILE_CREATE,
                                              MBT_MAXIMUM_ALLOWED,
                                              MBT_FILE_SHARE_RWD,
                                              MBT_FILE_DIRECTORY_FILE, 0, NULL,
                                              &ctx, 1));
        smb2c_wait(c);
        smb2c_parse_create(c, &o);
        st = o.status;
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
        }
    }
    CHECK(st == ST_SUCCESS, "setup: CREATE %s, Everyone denied "
          "FILE_DELETE_CHILD -> 0x%08x", name, st);
    return st == ST_SUCCESS;
} /* oa_make_dir_deny_delete_child */

/* Create file `name` with `size` bytes, then have its descriptor grant Everyone
 * `mask` alone. */
static int
oa_make_sized(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          mask,
    uint64_t          size)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = oa_create_with_dacl_as(c, name, MBT_FILE_NON_DIRECTORY_FILE,
                                MBT_FILE_ALL_ACCESS, MBT_FILE_ALL_ACCESS, &o);
    if (st == ST_SUCCESS) {
        st = smb2_set_eof(c, o.file_id, size);
        smb2_close(c, o.file_id);
    }
    CHECK(st == ST_SUCCESS, "setup: CREATE %s, %u bytes -> 0x%08x", name,
          (unsigned int) size, st);
    if (st == ST_SUCCESS) {
        oa_set_dacl(c, name, mask);
    }
    return st == ST_SUCCESS;
} /* oa_make_sized */

/* The size of file `name`, or -1 when it does not open. */
static int64_t
oa_size_of(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out o;

    if (oa_open(c, name, MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES, 0, 0, NULL,
                &o) != ST_SUCCESS) {
        return -1;
    }
    smb2_close(c, o.file_id);
    return (int64_t) o.end_of_file;
} /* oa_size_of */

/* A hard link made with ReplaceIfExists over a name that is taken removes that
 * name, and takes the right a rename over it takes: DELETE on the file that
 * has it, or FILE_DELETE_CHILD on its directory.  MS-FSA 2.1.5.15.12 says so
 * for the rename and 2.1.5.15.7 leaves it out for the link; NTFS (Windows
 * Server 2025) gives both the same answers.  A second user owns the files that
 * are replaced; this connection's anonymous user links and renames its own
 * over them. */
static void
probe_link_replace(
    struct smb2_env  *env,
    struct smb2_conn *c,
    const char       *dir)
{
    enum { OLD_SIZE = 100, NEW_SIZE = 7 };
    static const struct {
        const char *dir, *what;
        uint32_t    mask, want;
    } cases[] = {
        { "qn", "grants the caller nothing, in a directory that denies "
          "FILE_DELETE_CHILD",
          MBT_FILE_READ_ATTRIBUTES, ST_ACCESS_DENIED },
        { "qn", "grants all but DELETE, in a directory that denies "
          "FILE_DELETE_CHILD",
          MBT_FILE_ALL_ACCESS & ~MBT_DELETE, ST_ACCESS_DENIED },
        { "qn", "grants DELETE, in a directory that denies FILE_DELETE_CHILD",
          MBT_FILE_READ_ATTRIBUTES | MBT_DELETE, ST_SUCCESS },
        { "qy", "grants the caller nothing, in a directory that grants "
          "FILE_DELETE_CHILD",
          MBT_FILE_READ_ATTRIBUTES, ST_SUCCESS },
    };
    struct smb2_conn      *other;
    struct smb2_create_out o;
    char                   from[32], to[32];
    uint32_t               st;
    int64_t                size;

    printf("# link_replace\n");
    if (dir && dir[0]) {
        printf("# skip link_replace: no descriptors\n");
        return;
    }
    other = oa_other_conn(env);
    if (!other ||
        !oa_make_with_dacl(c, "qs", MBT_FILE_DIRECTORY_FILE, MBT_FILE_ALL_ACCESS) ||
        !oa_make_with_dacl(other, "qy", MBT_FILE_DIRECTORY_FILE,
                           MBT_FILE_ALL_ACCESS) ||
        !oa_make_dir_deny_delete_child(other, "qn")) {
        return;
    }

    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        for (int rename = 0; rename < 2; rename++) {
            const char *op = rename ? "RENAME" : "LINK";

            snprintf(from, sizeof(from), "qs\\%c%zu", rename ? 'r' : 'l', i);
            snprintf(to, sizeof(to), "%s\\%c%zu", cases[i].dir,
                     rename ? 'r' : 'l', i);
            if (!oa_make_sized(c, from, MBT_FILE_ALL_ACCESS, NEW_SIZE) ||
                !oa_make_sized(other, to, cases[i].mask, OLD_SIZE)) {
                continue;
            }
            st = oa_open(c, from, MBT_FILE_OPEN,
                         MBT_DELETE | OA_FILE_WRITE_ATTRIBUTES, 0, 0, NULL, &o);
            CHECK(st == ST_SUCCESS, "  OPEN %s -> 0x%08x", from, st);
            if (st != ST_SUCCESS) {
                continue;
            }
            st = rename ? smb2_rename(c, o.file_id, to, 1) :
                oa_link_opt(c, o.file_id, to, 1);
            smb2_close(c, o.file_id);
            CHECK(st == cases[i].want, "%s over a file that %s -> 0x%08x, want "
                  "0x%08x", op, cases[i].what, st, cases[i].want);
            size = oa_size_of(c, to);
            CHECK(size == (cases[i].want == ST_SUCCESS ? NEW_SIZE : OLD_SIZE),
                  "  %s now has %lld bytes", to, (long long) size);
        }
    }

    /* Without the right: a name that is free, one that is another link of the
     * same file, and one that is not to be replaced.  The file is the second
     * user's: its owner would hold DELETE whatever it grants. */
    if (!oa_make_sized(other, "qs\\m", MBT_FILE_ALL_ACCESS & ~MBT_DELETE,
                       NEW_SIZE) ||
        !oa_make_sized(other, "qn\\v", MBT_FILE_READ_ATTRIBUTES, OLD_SIZE)) {
        return;
    }
    st = oa_open(c, "qs\\m", MBT_FILE_OPEN, OA_FILE_WRITE_ATTRIBUTES, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS, "  OPEN qs\\m -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = oa_link_opt(c, o.file_id, "qn\\m", 1);
    CHECK(st == ST_SUCCESS, "LINK with ReplaceIfExists to a free name -> 0x%08x",
          st);
    st = oa_link_opt(c, o.file_id, "qn\\m", 1);
    CHECK(st == ST_SUCCESS, "LINK over a name the file already has -> 0x%08x",
          st);
    size = oa_size_of(c, "qn\\m");
    CHECK(size == NEW_SIZE, "  qn\\m has %lld bytes", (long long) size);
    st = oa_link_opt(c, o.file_id, "qn\\v", 0);
    CHECK(st == ST_OBJECT_NAME_COLLISION, "LINK without ReplaceIfExists to a "
          "name that is taken -> OBJECT_NAME_COLLISION (0x%08x)", st);
    smb2_close(c, o.file_id);
} /* probe_link_replace */

/* A hard link to a file is made by a caller that holds FILE_WRITE_ATTRIBUTES
 * on it: the handle was granted the right, or the file's descriptor grants it
 * when the link is made.  MS-FSA 2.1.5.15.7 asks for no right on the file;
 * this is what NTFS does (Windows Server 2025).  The order of the answers is
 * NTFS's too: a missing destination directory and a source that is a directory
 * or a stream come before the right, a name that is taken after it.  A second
 * user owns the files; this connection's anonymous user links them into a
 * directory that grants everything. */
static void
probe_link_access(
    struct smb2_env  *env,
    struct smb2_conn *c,
    const char       *dir)
{
    static const struct {
        const char *name, *link, *what;
        uint32_t    mask, access, want;
    } cases[] = {
        { "lo\\a",  "ln\\a",  "nothing else",
          MBT_FILE_READ_ATTRIBUTES,
          MBT_FILE_READ_ATTRIBUTES, ST_ACCESS_DENIED },
        { "lo\\r",  "ln\\r",  "read",
          MBT_FILE_READ_ACCESS,
          MBT_FILE_READ_ATTRIBUTES, ST_ACCESS_DENIED },
        { "lo\\m",  "ln\\m",  "read, asking MAXIMUM_ALLOWED",
          MBT_FILE_READ_ACCESS,
          MBT_MAXIMUM_ALLOWED, ST_ACCESS_DENIED },
        { "lo\\w",  "ln\\w",  "read and FILE_WRITE_DATA",
          MBT_FILE_READ_ACCESS | OA_FILE_WRITE_DATA,
          MBT_FILE_READ_ATTRIBUTES, ST_ACCESS_DENIED },
        { "lo\\wa", "ln\\wa", "FILE_WRITE_ATTRIBUTES",
          MBT_FILE_READ_ATTRIBUTES | OA_FILE_WRITE_ATTRIBUTES,
          MBT_FILE_READ_ATTRIBUTES, ST_SUCCESS },
        { "lo\\rw", "ln\\rw", "read and write",
          OA_READ_WRITE,
          MBT_FILE_READ_DATA, ST_SUCCESS },
    };
    struct smb2_conn      *other;
    struct smb2_create_out o;
    uint32_t               st, found;

    printf("# link_access\n");
    if (dir && dir[0]) {
#ifndef _WIN32
        char path[1024];

        /* The owner of an object that has only a mode may change its
         * attributes whatever the mode, and so may link it. */
        st = oa_open_status(c, "lm", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS, 0);
        CHECK(st == ST_SUCCESS, "setup: CREATE lm -> 0x%08x", st);
        snprintf(path, sizeof(path), "%s/lm", dir);
        CHECK(chmod(path, 0444) == 0, "setup: chmod 0444 lm");
        st = oa_open_link(c, "lm", MBT_FILE_READ_ATTRIBUTES, "ll");
        CHECK(st == ST_SUCCESS, "LINK of the caller's own 0444 file -> 0x%08x",
              st);
#endif /* ifndef _WIN32 */
        return;
    }
    other = oa_other_conn(env);
    if (!other ||
        !oa_make_with_dacl(c, "lo", MBT_FILE_DIRECTORY_FILE, MBT_FILE_ALL_ACCESS) ||
        !oa_make_with_dacl(c, "ln", MBT_FILE_DIRECTORY_FILE, MBT_FILE_ALL_ACCESS)) {
        return;
    }

    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        if (!oa_make_with_dacl(other, cases[i].name, MBT_FILE_NON_DIRECTORY_FILE,
                               cases[i].mask)) {
            continue;
        }
        st = oa_open_link(c, cases[i].name, cases[i].access, cases[i].link);
        CHECK(st == cases[i].want, "LINK of a file that grants the caller %s "
              "-> 0x%08x, want 0x%08x", cases[i].what, st, cases[i].want);
        found = oa_open_status(c, cases[i].link, MBT_FILE_OPEN,
                               MBT_FILE_READ_ATTRIBUTES, 0);
        CHECK(found == (cases[i].want == ST_SUCCESS ? ST_SUCCESS :
                        ST_OBJECT_NAME_NOT_FOUND),
              "  OPEN %s -> 0x%08x", cases[i].link, found);
    }

    /* The owner holds no FILE_WRITE_ATTRIBUTES that its descriptor leaves
     * out. */
    st = oa_open_link(other, "lo\\a", MBT_FILE_READ_ATTRIBUTES, "ln\\own");
    CHECK(st == ST_ACCESS_DENIED, "LINK by the owner of a file that grants "
          "FILE_READ_ATTRIBUTES alone -> ACCESS_DENIED (0x%08x)", st);

    /* The right is judged when the link is made, unless the handle holds it. */
    if (oa_make_with_dacl(other, "lo\\t", MBT_FILE_NON_DIRECTORY_FILE,
                          MBT_FILE_READ_ATTRIBUTES | OA_FILE_WRITE_ATTRIBUTES)) {
        struct smb2_create_out h;

        st = oa_open(c, "lo\\t", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES, 0, 0,
                     NULL, &o);
        CHECK(st == ST_SUCCESS, "OPEN lo\\t READ_ATTRIBUTES -> 0x%08x", st);
        st = oa_open(c, "lo\\t", MBT_FILE_OPEN,
                     MBT_FILE_READ_ATTRIBUTES | OA_FILE_WRITE_ATTRIBUTES, 0, 0,
                     NULL, &h);
        CHECK(st == ST_SUCCESS, "OPEN lo\\t WRITE_ATTRIBUTES -> 0x%08x", st);
        oa_set_dacl(other, "lo\\t", MBT_FILE_READ_ATTRIBUTES);
        st = oa_link(c, o.file_id, "ln\\t1");
        CHECK(st == ST_ACCESS_DENIED, "  LINK once the descriptor no longer "
              "grants the right -> ACCESS_DENIED (0x%08x)", st);
        st = oa_link(c, h.file_id, "ln\\t2");
        CHECK(st == ST_SUCCESS, "  LINK by the handle that was granted it -> "
              "0x%08x", st);
        oa_set_dacl(other, "lo\\t", MBT_FILE_READ_ATTRIBUTES |
                    OA_FILE_WRITE_ATTRIBUTES);
        st = oa_link(c, o.file_id, "ln\\t3");
        CHECK(st == ST_SUCCESS, "  LINK once the descriptor grants it again -> "
              "0x%08x", st);
        smb2_close(c, h.file_id);
        smb2_close(c, o.file_id);
    }

    /* What is answered first. */
    st = oa_open_link(c, "lo\\a", MBT_FILE_READ_ATTRIBUTES, "ln\\wa");
    CHECK(st == ST_ACCESS_DENIED, "LINK without the right to a name that is "
          "taken -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open_link(c, "lo\\wa", MBT_FILE_READ_ATTRIBUTES, "ln\\rw");
    CHECK(st == ST_OBJECT_NAME_COLLISION, "LINK with the right to a name that "
          "is taken -> OBJECT_NAME_COLLISION (0x%08x)", st);
    st = oa_open_link(c, "lo\\a", MBT_FILE_READ_ATTRIBUTES, "none\\a");
    CHECK(st == ST_OBJECT_PATH_NOT_FOUND, "LINK without the right into a "
          "missing directory -> OBJECT_PATH_NOT_FOUND (0x%08x)", st);
    if (oa_make_with_dacl(other, "lo\\d", MBT_FILE_DIRECTORY_FILE,
                          MBT_FILE_READ_ACCESS)) {
        st = oa_open_link(c, "lo\\d", MBT_FILE_READ_ATTRIBUTES, "ln\\d");
        CHECK(st == OA_ST_FILE_IS_A_DIRECTORY, "LINK of a directory, without "
              "the right -> FILE_IS_A_DIRECTORY (0x%08x)", st);
    }

    /* A named stream has no name of its own to add (MS-FSA 2.1.5.15.7),
     * whatever its file grants. */
    st = oa_open_status(c, "lo\\rw:s", MBT_FILE_CREATE, OA_FILE_WRITE_DATA, 0);
    CHECK(st == ST_SUCCESS, "setup: CREATE stream lo\\rw:s -> 0x%08x", st);
    st = oa_open_link(c, "lo\\rw:s", OA_READ_WRITE, "ln\\s");
    CHECK(st == ST_INVALID_PARAMETER, "LINK of a named stream -> "
          "INVALID_PARAMETER (0x%08x)", st);
    found = oa_open_status(c, "ln\\s", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES, 0);
    CHECK(found == ST_OBJECT_NAME_NOT_FOUND, "  OPEN ln\\s -> 0x%08x", found);
} /* probe_link_access */

/* Open `name` for `access` and rename it as `new_name`. */
static uint32_t
oa_open_rename(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          access,
    const char       *new_name)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = oa_open(c, name, MBT_FILE_OPEN, access, 0, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "  OPEN %s 0x%08x -> 0x%08x", name, access, st);
    if (st != ST_SUCCESS) {
        return st;
    }
    st = smb2_rename(c, o.file_id, new_name, 0);
    smb2_close(c, o.file_id);
    return st;
} /* oa_open_rename */

/* Make `name` as `c`, with six bytes of data, a stream "s" and a DACL of one
 * Everyone entry of `mask`.  With `link` not NULL the file gets that name
 * too. */
static int
oa_make_two_names(
    struct smb2_conn *c,
    const char       *name,
    const char       *link,
    uint32_t          mask)
{
    struct smb2_create_out o;
    char                   stream[64];
    uint32_t               st, n = 0;

    st = oa_open(c, name, MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS, 0, 0, NULL, &o);
    if (st == ST_SUCCESS) {
        st = smb2_write(c, o.file_id, 0, "sixsix", 6, &n);
        if (st == ST_SUCCESS && link) {
            st = oa_link(c, o.file_id, link);
        }
        smb2_close(c, o.file_id);
    }
    if (st == ST_SUCCESS) {
        snprintf(stream, sizeof(stream), "%s:s", name);
        st = oa_open_status(c, stream, MBT_FILE_CREATE, OA_FILE_WRITE_DATA, 0);
    }
    CHECK(st == ST_SUCCESS && n == 6, "setup: CREATE %s%s%s with a stream -> "
          "0x%08x", name, link ? ", also named " : "", link ? link : "", st);
    if (st != ST_SUCCESS) {
        return 0;
    }
    oa_set_dacl(c, name, mask);
    return 1;
} /* oa_make_two_names */

/* The size of `name`'s data, or -1 when it cannot be opened. */
static int64_t
oa_size(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out o;
    uint8_t                buf[64];
    uint32_t               st, len = 0;

    if (oa_open(c, name, MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES, 0, 0, NULL,
                &o) != ST_SUCCESS) {
        return -1;
    }
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T,
                         o.file_id, 0, buf, sizeof(buf), &len);
    smb2_close(c, o.file_id);
    return st == ST_SUCCESS && len >= 16 ? (int64_t) g64(buf, 8) : -1;
} /* oa_size */

/* DELETE that comes from the parent directory's FILE_DELETE_CHILD is for the
 * name that directory holds.  A file's streams belong to all its names, so on
 * a file that has more than one, deleting or renaming a stream takes DELETE
 * from the file's own descriptor.  On a file with one name the parent's grant
 * covers the streams too, as it covers the whole file.
 *
 * Stricter than MS-FSA 2.1.5.1.2.1 and 2.1.5.15.12, and than NTFS.  A second
 * user owns the files; this connection's anonymous user has DELETE from the
 * directory "tn" alone. */
static void
probe_stream_delete_names(
    struct smb2_env  *env,
    struct smb2_conn *c,
    const char       *dir)
{
    const uint32_t         all = MBT_FILE_ALL_ACCESS;
    struct smb2_conn      *other;
    struct smb2_create_out o;
    uint32_t               st, ga;
    int64_t                size;

    printf("# stream_delete_names\n");
    if (dir && dir[0]) {
        printf("# skip stream_delete_names: no named streams\n");
        return;
    }
    other = oa_other_conn(env);
    if (!other ||
        !oa_make_with_dacl(other, "to", MBT_FILE_DIRECTORY_FILE, OA_ADD_FILE) ||
        !oa_make_with_dacl(other, "tn", MBT_FILE_DIRECTORY_FILE, all) ||
        !oa_make_two_names(other, "to\\two", "tn\\two", OA_READ_WRITE) ||
        !oa_make_two_names(other, "tn\\one", NULL, OA_READ_WRITE) ||
        !oa_make_two_names(other, "to\\own", "tn\\own",
                           OA_READ_WRITE | MBT_DELETE) ||
        !oa_make_two_names(other, "to\\name", "tn\\name", OA_READ_WRITE)) {
        return;
    }

    /* Two names, DELETE from the parent alone: the streams are refused. */
    st = oa_open_rename(c, "tn\\two", MBT_DELETE, ":r");
    CHECK(st == ST_ACCESS_DENIED, "RENAME tn\\two to :r -> ACCESS_DENIED "
          "(0x%08x)", st);
    size = oa_size(other, "to\\two");
    CHECK(size == 6, "  to\\two still has its 6 bytes (%lld)", (long long) size);
    st = oa_open(c, "tn\\two", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS, "OPEN tn\\two MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        ga = oa_access_info(c, o.file_id);
        CHECK(ga & MBT_DELETE, "  it is granted DELETE, for its name (0x%08x)",
              ga);
        st = smb2_rename(c, o.file_id, ":r", 0);
        CHECK(st == ST_ACCESS_DENIED, "  RENAME it to :r -> ACCESS_DENIED "
              "(0x%08x)", st);
        smb2_close(c, o.file_id);
    }
    st = oa_open_status(c, "tn\\two:s", MBT_FILE_OPEN, MBT_DELETE, 0);
    CHECK(st == ST_ACCESS_DENIED, "OPEN tn\\two:s DELETE -> ACCESS_DENIED "
          "(0x%08x)", st);
    st = oa_open_status(c, "tn\\two:s", MBT_FILE_OPEN, MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN tn\\two:s DELETE with "
          "FILE_DELETE_ON_CLOSE -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "tn\\two:s", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_ACCESS_DENIED, "OPEN tn\\two:s MAXIMUM_ALLOWED with "
          "FILE_DELETE_ON_CLOSE -> ACCESS_DENIED (0x%08x)", st);
    st = oa_open(c, "tn\\two:s", MBT_FILE_OPEN, MBT_MAXIMUM_ALLOWED, 0, 0, NULL,
                 &o);
    CHECK(st == ST_SUCCESS, "OPEN tn\\two:s MAXIMUM_ALLOWED -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        ga = oa_access_info(c, o.file_id);
        CHECK(!(ga & MBT_DELETE) && (ga & OA_FILE_WRITE_DATA),
              "  it is granted write and no DELETE (0x%08x)", ga);
        smb2_close(c, o.file_id);
    }
    st = oa_open_status(c, "tn\\two:n", MBT_FILE_CREATE,
                        OA_FILE_WRITE_DATA | MBT_DELETE, 0);
    CHECK(st == ST_ACCESS_DENIED, "CREATE tn\\two:n WRITE_DATA|DELETE -> "
          "ACCESS_DENIED (0x%08x)", st);
    st = oa_open_status(c, "tn\\two:n", MBT_FILE_CREATE, OA_FILE_WRITE_DATA, 0);
    CHECK(st == ST_SUCCESS, "CREATE tn\\two:n WRITE_DATA -> 0x%08x", st);
    st = oa_open_status(other, "to\\two:s", MBT_FILE_OPEN,
                        MBT_FILE_READ_ATTRIBUTES, 0);
    CHECK(st == ST_SUCCESS, "  to\\two:s is still there (0x%08x)", st);

    /* The name itself can be renamed and deleted. */
    st = oa_open_rename(c, "tn\\name", MBT_DELETE, "tn\\moved");
    CHECK(st == ST_SUCCESS, "RENAME tn\\name to tn\\moved -> 0x%08x", st);
    st = oa_open_status(c, "tn\\moved", MBT_FILE_OPEN, MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_SUCCESS, "OPEN tn\\moved DELETE with FILE_DELETE_ON_CLOSE "
          "-> 0x%08x", st);
    st = oa_open_status(other, "tn\\moved", MBT_FILE_OPEN,
                        MBT_FILE_READ_ATTRIBUTES, 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  tn\\moved is gone (0x%08x)", st);
    size = oa_size(other, "to\\name");
    CHECK(size == 6, "  to\\name still has its 6 bytes (%lld)", (long long) size);
    st = oa_open_status(other, "to\\name:s", MBT_FILE_OPEN,
                        MBT_FILE_READ_ATTRIBUTES, 0);
    CHECK(st == ST_SUCCESS, "  to\\name:s is still there (0x%08x)", st);

    /* One name: the parent's grant covers the streams. */
    st = oa_open_rename(c, "tn\\one:s", MBT_DELETE, ":t");
    CHECK(st == ST_SUCCESS, "RENAME tn\\one:s to :t, the file having one name "
          "-> 0x%08x", st);
    st = oa_open_status(c, "tn\\one:t", MBT_FILE_OPEN, MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_SUCCESS, "OPEN tn\\one:t DELETE with FILE_DELETE_ON_CLOSE "
          "-> 0x%08x", st);
    st = oa_open_rename(c, "tn\\one", MBT_DELETE, ":r");
    CHECK(st == ST_SUCCESS, "RENAME tn\\one to :r -> 0x%08x", st);

    /* Two names, DELETE from the file itself. */
    st = oa_open_rename(c, "tn\\own:s", MBT_DELETE, ":t");
    CHECK(st == ST_SUCCESS, "RENAME tn\\own:s to :t, the file granting DELETE "
          "-> 0x%08x", st);
    st = oa_open_status(c, "tn\\own:t", MBT_FILE_OPEN, MBT_DELETE,
                        MBT_FILE_DELETE_ON_CLOSE);
    CHECK(st == ST_SUCCESS, "OPEN tn\\own:t DELETE with FILE_DELETE_ON_CLOSE "
          "-> 0x%08x", st);
    st = oa_open_rename(c, "tn\\own", MBT_DELETE, ":r");
    CHECK(st == ST_SUCCESS, "RENAME tn\\own to :r -> 0x%08x", st);

    /* A directory has one name; its link count counts subdirectories. */
    if (oa_make_with_dacl(other, "tn\\d", MBT_FILE_DIRECTORY_FILE, all) &&
        oa_make_with_dacl(other, "tn\\d\\sub", MBT_FILE_DIRECTORY_FILE, all)) {
        st = oa_open_status(other, "tn\\d:s", MBT_FILE_CREATE,
                            OA_FILE_WRITE_DATA, 0);
        CHECK(st == ST_SUCCESS, "setup: CREATE stream tn\\d:s -> 0x%08x", st);
        oa_set_dacl(other, "tn\\d", OA_READ_WRITE);
        st = oa_open_status(c, "tn\\d:s", MBT_FILE_OPEN, MBT_DELETE,
                            MBT_FILE_DELETE_ON_CLOSE);
        CHECK(st == ST_SUCCESS, "OPEN tn\\d:s, on a directory, DELETE with "
              "FILE_DELETE_ON_CLOSE -> 0x%08x", st);
    }
} /* probe_stream_delete_names */

/* FileDispositionInformationEx flags (MS-FSCC 2.4.12). */
#define OA_DISP_DELETE          0x00000001u
#define OA_DISP_IGNORE_READONLY 0x00000010u

static uint32_t
oa_set_disposition_ex(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          flags)
{
    uint8_t buf[4];

    p32(buf, 0, flags);
    return smb2_set_info(c, SMB2_INFO_FILE_T, OA_FILE_DISPOSITION_EX_T, fid,
                         buf, sizeof(buf));
} /* oa_set_disposition_ex */

/* Open the READONLY `name` with `access`, ask for its deletion (`ex_flags`
 * through FileDispositionInformationEx, or 0 for FileDispositionInformation),
 * and close it.  `want` is the status the SET_INFO is to have.  A refused one
 * leaves nothing delete-pending: `name` opens while the handle is still open,
 * and after it closes.  An accepted one deletes the object. */
static void
oa_check_ro_disposition(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          access,
    uint32_t          ex_flags,
    uint32_t          want,
    const char       *what)
{
    struct smb2_create_out o, again;
    uint32_t               st;

    st = oa_open(c, name, MBT_FILE_OPEN, access, 0, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN READONLY %s 0x%08x -> 0x%08x", name, access,
          st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = ex_flags ? oa_set_disposition_ex(c, o.file_id, ex_flags) :
        smb2_set_disposition(c, o.file_id, 1);
    CHECK(st == want, "  %s -> 0x%08x, want 0x%08x", what, st, want);

    if (want != ST_SUCCESS) {
        st = oa_open(c, name, MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES, 0, 0,
                     NULL, &again);
        CHECK(st == ST_SUCCESS, "  %s is not delete-pending -> 0x%08x", name,
              st);
        if (st == ST_SUCCESS) {
            smb2_close(c, again.file_id);
        }
    }
    smb2_close(c, o.file_id);

    st = oa_open(c, name, MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES, 0, 0, NULL,
                 &again);
    CHECK(st == (want == ST_SUCCESS ? ST_OBJECT_NAME_NOT_FOUND : ST_SUCCESS),
          "  after CLOSE, OPEN %s -> 0x%08x", name, st);
    if (st == ST_SUCCESS) {
        smb2_close(c, again.file_id);
    }
} /* oa_check_ro_disposition */

/* A READONLY file cannot be marked for deletion: MS-FSA 2.1.5.15.3
 * FileDispositionInformation fails with STATUS_CANNOT_DELETE before it changes
 * anything, whether the open is of the file, of a directory or of a named
 * stream (the attribute is the file's).  FileDispositionInformationEx
 * (2.1.5.15.4) lets FILE_DISPOSITION_IGNORE_READONLY_ATTRIBUTE override it, on
 * a handle that was granted FILE_WRITE_ATTRIBUTES.  Taking a mark off is never
 * refused. */
static void
probe_ro_disposition(struct smb2_conn *c)
{
    const uint32_t         del    = MBT_DELETE | MBT_FILE_READ_ATTRIBUTES;
    const uint32_t         del_wa = del | OA_FILE_WRITE_ATTRIBUTES;
    struct smb2_create_out o;
    uint32_t               st;

    printf("# ro_disposition\n");
    if (!keeps_dos_attrs) {
        printf("# skip ro_disposition: backend keeps no DOS attributes\n");
        return;
    }

    if (oa_make_readonly_file(c, "rx1")) {
        oa_check_ro_disposition(c, "rx1", del, 0, OA_ST_CANNOT_DELETE,
                                "SET Disposition");
        oa_check_ro_disposition(c, "rx1", del_wa, OA_DISP_DELETE,
                                OA_ST_CANNOT_DELETE,
                                "SET DispositionEx DELETE");
        oa_check_ro_disposition(c, "rx1", del,
                                OA_DISP_DELETE | OA_DISP_IGNORE_READONLY,
                                OA_ST_CANNOT_DELETE,
                                "SET DispositionEx DELETE|IGNORE_READONLY "
                                "without FILE_WRITE_ATTRIBUTES");
        oa_check_ro_disposition(c, "rx1", del_wa,
                                OA_DISP_DELETE | OA_DISP_IGNORE_READONLY,
                                ST_SUCCESS,
                                "SET DispositionEx DELETE|IGNORE_READONLY "
                                "with FILE_WRITE_ATTRIBUTES");
    }

    /* A file marked for deletion, then READONLY: a refused second mark leaves
     * the first one in place, and the mark can still be taken off. */
    st = oa_open(c, "rx2", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE rx2 -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = smb2_set_disposition(c, o.file_id, 1);
        CHECK(st == ST_SUCCESS, "  SET Disposition -> 0x%08x", st);
        st = oa_set_attributes(c, o.file_id, MBT_FILE_ATTRIBUTE_READONLY);
        CHECK(st == ST_SUCCESS, "  SET READONLY -> 0x%08x", st);
        st = smb2_set_disposition(c, o.file_id, 1);
        CHECK(st == OA_ST_CANNOT_DELETE, "  SET Disposition again -> "
              "CANNOT_DELETE (0x%08x)", st);
        st = oa_open_status(c, "rx2", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES,
                            0);
        CHECK(st == ST_DELETE_PENDING, "  rx2 is still delete-pending -> "
              "0x%08x", st);
        st = smb2_set_disposition(c, o.file_id, 0);
        CHECK(st == ST_SUCCESS, "  clear Disposition -> 0x%08x", st);
        smb2_close(c, o.file_id);
        st = oa_open_status(c, "rx2", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES,
                            0);
        CHECK(st == ST_SUCCESS, "  rx2 is still there -> 0x%08x", st);
    }

    st = oa_open(c, "rxd", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_DIRECTORY_FILE,
                 MBT_FILE_ATTRIBUTE_READONLY | OA_FILE_ATTRIBUTE_DIR, NULL, &o);
    CHECK(st == ST_SUCCESS, "setup: CREATE READONLY directory rxd -> 0x%08x",
          st);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
        oa_check_ro_disposition(c, "rxd", del, 0, OA_ST_CANNOT_DELETE,
                                "SET Disposition on a directory");
        oa_check_ro_disposition(c, "rxd", del_wa,
                                OA_DISP_DELETE | OA_DISP_IGNORE_READONLY,
                                ST_SUCCESS,
                                "SET DispositionEx DELETE|IGNORE_READONLY on "
                                "a directory");
    }

    if (oa_make_readonly_file(c, "rx3")) {
        st = oa_open(c, "rx3:s", MBT_FILE_CREATE, MBT_FILE_READ_DATA, 0, 0,
                     NULL, &o);
        CHECK(st == ST_SUCCESS, "setup: CREATE stream rx3:s -> 0x%08x", st);
        if (st == ST_SUCCESS) {
            smb2_close(c, o.file_id);
            oa_check_ro_disposition(c, "rx3:s", del, 0, OA_ST_CANNOT_DELETE,
                                    "SET Disposition on a stream");
            oa_check_ro_disposition(c, "rx3:s", del_wa,
                                    OA_DISP_DELETE | OA_DISP_IGNORE_READONLY,
                                    ST_SUCCESS,
                                    "SET DispositionEx DELETE|IGNORE_READONLY "
                                    "on a stream");
            st = oa_open_status(c, "rx3", MBT_FILE_OPEN,
                                MBT_FILE_READ_ATTRIBUTES, 0);
            CHECK(st == ST_SUCCESS, "  the stream's file is still there -> "
                  "0x%08x", st);
        }
    }
} /* probe_ro_disposition */

/* What the emptiness check of a directory marked for deletion (MS-FSA
 * 2.1.5.15.3 FileDispositionInformation) does not touch: a READONLY directory
 * is CANNOT_DELETE whether or not it is empty, and a named stream of a
 * directory is deleted without regard to the directory's entries. */
static void
probe_nonempty_dir_disposition(struct smb2_conn *c)
{
    const uint32_t         del    = MBT_DELETE | MBT_FILE_READ_ATTRIBUTES;
    const uint32_t         del_wa = del | OA_FILE_WRITE_ATTRIBUTES;
    struct smb2_create_out o;
    uint32_t               st;

    printf("# nonempty_dir_disposition\n");
    if (!keeps_dos_attrs) {
        printf("# skip nonempty_dir_disposition: backend keeps no DOS "
               "attributes\n");
        return;
    }
    st = oa_open_status(c, "ne", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                        MBT_FILE_DIRECTORY_FILE);
    CHECK(st == ST_SUCCESS, "setup: CREATE directory ne -> 0x%08x", st);
    st = oa_open_status(c, "ne\\x", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                        MBT_FILE_NON_DIRECTORY_FILE);
    CHECK(st == ST_SUCCESS, "setup: CREATE ne\\x -> 0x%08x", st);
    st = oa_open_status(c, "ne:s", MBT_FILE_CREATE, MBT_FILE_READ_DATA, 0);
    CHECK(st == ST_SUCCESS, "setup: CREATE stream ne:s -> 0x%08x", st);

    st = oa_open(c, "ne:s", MBT_FILE_OPEN, del, 0, 0, NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN stream ne:s -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = smb2_set_disposition(c, o.file_id, 1);
        CHECK(st == ST_SUCCESS, "  SET Disposition on a stream of a non-empty "
              "directory -> 0x%08x", st);
        smb2_close(c, o.file_id);
        CHECK(oa_stream_absent(c, "ne:s"), "  the stream is gone");
    }

    st = oa_open(c, "ne", MBT_FILE_OPEN, del_wa, MBT_FILE_DIRECTORY_FILE, 0,
                 NULL, &o);
    CHECK(st == ST_SUCCESS, "OPEN directory ne -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = oa_set_attributes(c, o.file_id, MBT_FILE_ATTRIBUTE_READONLY |
                               OA_FILE_ATTRIBUTE_DIR);
        CHECK(st == ST_SUCCESS, "  SET READONLY -> 0x%08x", st);
        st = smb2_set_disposition(c, o.file_id, 1);
        CHECK(st == OA_ST_CANNOT_DELETE, "  SET Disposition, READONLY and not "
              "empty -> CANNOT_DELETE (0x%08x)", st);
        st = oa_set_disposition_ex(c, o.file_id,
                                   OA_DISP_DELETE | OA_DISP_IGNORE_READONLY);
        CHECK(st == ST_DIRECTORY_NOT_EMPTY, "  SET DispositionEx "
              "DELETE|IGNORE_READONLY -> DIRECTORY_NOT_EMPTY (0x%08x)", st);
        smb2_close(c, o.file_id);
    }
    st = oa_open_status(c, "ne", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES,
                        MBT_FILE_DIRECTORY_FILE);
    CHECK(st == ST_SUCCESS, "  ne is still there -> 0x%08x", st);
} /* probe_nonempty_dir_disposition */

int
main(
    int   argc,
    char *argv[])
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { 0 };
    struct smb2_conn    *c;
    const char          *module      = "memfs";
    char                 pt_dir[512] = { 0 };
    int                  opt;

    setvbuf(stdout, NULL, _IONBF, 0);

    while ((opt = getopt(argc, argv, "b:")) != -1) {
        switch (opt) {
            case 'b':
                module = optarg;
                break;
            default:
                fprintf(stderr, "usage: %s [-b memfs|linux|io_uring]\n",
                        argv[0]);
                return 2;
        } /* switch */
    }

    if (strcmp(module, "memfs") == 0) {
        /* Named streams are off by default; max_allowed_new_stream needs them. */
        opts.named_streams = 1;
        smb2_env_start_opts(&env, &opts);
    } else if (strcmp(module, "linux") == 0 || strcmp(module, "io_uring") == 0) {
        keeps_dos_attrs = 0;
        smb2_env_open_opts(&env, &opts);
        oa_passthrough_setup(&env, module, pt_dir, sizeof(pt_dir));
    } else {
        fprintf(stderr, "unknown backend %s\n", module);
        return 2;
    }

    printf("# backend=%s\n", module);

    c = smb2_conn_open(&env);
    smb2_handshake(c);

    probe_dir_max_allowed(c);
    probe_file_max_allowed_writes(c);
    probe_metadata_write_ro_handle(c, pt_dir);
    probe_overwrite_metadata_open(c);
    probe_dir_metadata_write(c);
    probe_overwrite_existing_dir(c);
    probe_running_file(c, pt_dir);
    probe_attr_only_clears_readonly(c);
    probe_ro_file_max_allowed(c);
    probe_ro_file_generic(c);
    probe_ro_dir_max_allowed(c);
    probe_ro_create_handle_writes(c);
    probe_max_allowed_explicit_write(c, pt_dir);
    probe_max_allowed_new_stream(&env, c, pt_dir);
    probe_max_allowed_creator(c, pt_dir);
    probe_set_info_access(c);
    probe_max_allowed_owner_set_basic(c, pt_dir);
    probe_set_info_refused_after_long_path(c);
    probe_max_allowed_delete_via_parent(&env, c, pt_dir);
    probe_ro_file_set_eof(c);
    probe_max_allowed_no_read(c, pt_dir);
    probe_share_mode_on_grant(c);
    probe_exta_existing_open(&env, c, pt_dir);
    probe_stream_create_access(&env, c, pt_dir);
    probe_delete_access(&env, c, pt_dir);
    probe_link_replace(&env, c, pt_dir);
    probe_link_access(&env, c, pt_dir);
    probe_stream_delete_names(&env, c, pt_dir);
    probe_ro_disposition(c);
    probe_nonempty_dir_disposition(c);

    smb2_env_stop(&env);

    if (pt_dir[0] && chimera_test_remove_tree(pt_dir) != 0) {
        fprintf(stderr, "warning: failed to remove %s\n", pt_dir);
    }

    if (failures) {
        printf("# %d check(s) FAILED\n", failures);
        return 1;
    }
    if (host_skips) {
        printf("# all checks passed; %d case(s) skipped because the host "
               "changed under them\n", host_skips);
        return 77;
    }
    printf("# all checks passed\n");
    return 0;
} /* main */
