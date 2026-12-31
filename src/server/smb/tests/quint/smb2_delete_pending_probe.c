/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * A file marked for deletion stays until its last open closes (MS-FSA,
 * "Server Requests Closing an Open").  When the open that armed
 * delete-on-close is closed while another open still holds the file, the name
 * stays in the directory listing, an open by name is answered
 * STATUS_DELETE_PENDING, and the file goes away when the last open does.
 *
 * Both ways of arming are covered: the CREATE option FILE_DELETE_ON_CLOSE
 * and SET_INFO FileDispositionInformation.
 *
 *   smb2_delete_pending_probe [-b memfs|linux|cairn]
 */

#include <errno.h>
#include <stdatomic.h>

#include "smb2_mbt_common.h"
#include "common/getopt.h"
#include "vfs/sdk/vfs_error.h"
#include "vfs/vfs.h"

extern struct chimera_vfs_module vfs_memfs;

static int                       failures;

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

#define DP_DIR "dp"

enum dp_how {
    DP_ARM_CREATE,      /* CREATE option FILE_DELETE_ON_CLOSE */
    DP_ARM_SETINFO,     /* SET_INFO FileDispositionInformation */
};

static const char *
dp_how_str(enum dp_how how)
{
    return how == DP_ARM_CREATE ? "CREATE option" : "SET_INFO";
} /* dp_how_str */

static uint32_t
dp_open(
    struct smb2_conn       *c,
    const char             *path,
    uint32_t                disp,
    uint32_t                access,
    uint32_t                options,
    struct smb2_create_out *out)
{
    return smb2_create_opts(c, path, disp, access, MBT_FILE_SHARE_RWD,
                            options, NULL, out);
} /* dp_open */

/* Is `name` in the listing of DP_DIR? */
static int
dp_listed(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out d;
    static uint8_t         buf[65536];
    uint32_t               st, len, off, next, nlen, i;
    uint8_t                flags = SMB2_RESTART_SCANS;
    int                    found = 0;

    st = dp_open(c, DP_DIR, MBT_FILE_OPEN,
                 MBT_FILE_LIST_DIRECTORY | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_DIRECTORY_FILE, &d);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "open %s for listing: 0x%08x\n", DP_DIR, st);
        smb2c_exit(1);
    }

    for (;;) {
        st = smb2_query_directory(c, SMB2_FILE_NAMES_INFO_T, flags,
                                  d.file_id, "*", sizeof(buf), buf,
                                  sizeof(buf), &len);
        flags = 0;
        if (st == ST_NO_MORE_FILES) {
            break;
        }
        if (st != ST_SUCCESS) {
            fprintf(stderr, "QUERY_DIRECTORY: 0x%08x\n", st);
            smb2c_exit(1);
        }
        off = 0;
        while (off + 12 <= len) {
            char entry[64];

            next = g32(buf, (int) off);
            nlen = g32(buf, (int) off + 8) / 2;
            if (nlen >= sizeof(entry)) {
                nlen = sizeof(entry) - 1;
            }
            for (i = 0; i < nlen && off + 12 + i * 2 < len; i++) {
                entry[i] = (char) buf[off + 12 + i * 2];
            }
            entry[i] = '\0';
            if (strcmp(entry, name) == 0) {
                found = 1;
            }
            if (!next) {
                break;
            }
            off += next;
        }
    }
    smb2_close(c, d.file_id);
    return found;
} /* dp_listed */

/* The status an open by name gets; a successful open is closed again. */
static uint32_t
dp_name_status(
    struct smb2_conn *c,
    const char       *path,
    int               is_dir)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = dp_open(c, path, MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES,
                 is_dir ? MBT_FILE_DIRECTORY_FILE : MBT_FILE_NON_DIRECTORY_FILE,
                 &o);
    if (st == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
    return st;
} /* dp_name_status */

/* Create an empty file (or directory) and close it. */
static void
dp_make(
    struct smb2_conn *c,
    const char       *path,
    int               is_dir)
{
    struct smb2_create_out o;
    uint32_t               st;

    st = dp_open(c, path, MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 is_dir ? MBT_FILE_DIRECTORY_FILE : MBT_FILE_NON_DIRECTORY_FILE,
                 &o);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "create %s: 0x%08x\n", path, st);
        smb2c_exit(1);
    }
    smb2_close(c, o.file_id);
} /* dp_make */

/* Best-effort removal of whatever a case left behind. */
static void
dp_remove(
    struct smb2_conn *c,
    const char       *path,
    int               is_dir)
{
    struct smb2_create_out o;

    if (dp_open(c, path, MBT_FILE_OPEN, MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                (is_dir ? MBT_FILE_DIRECTORY_FILE : MBT_FILE_NON_DIRECTORY_FILE) |
                MBT_FILE_DELETE_ON_CLOSE, &o) == ST_SUCCESS) {
        smb2_close(c, o.file_id);
    }
} /* dp_remove */

/* Open `path` and arm delete-on-close on that open, one way or the other.
 * The open is left open. */
static uint32_t
dp_arm(
    struct smb2_conn       *c,
    const char             *path,
    enum dp_how             how,
    struct smb2_create_out *out)
{
    uint32_t options = MBT_FILE_NON_DIRECTORY_FILE;
    uint32_t st;

    if (how == DP_ARM_CREATE) {
        options |= MBT_FILE_DELETE_ON_CLOSE;
    }
    st = dp_open(c, path, MBT_FILE_OPEN, MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 options, out);
    if (st == ST_SUCCESS && how == DP_ARM_SETINFO) {
        st = smb2_set_disposition(c, out->file_id, 1);
    }
    return st;
} /* dp_arm */

static void
dp_arm_and_close(
    struct smb2_conn *c,
    const char       *path,
    enum dp_how       how)
{
    struct smb2_create_out b;
    uint32_t               st;

    st = dp_arm(c, path, how, &b);
    CHECK(st == ST_SUCCESS, "  arm %s by %s -> 0x%08x", path, dp_how_str(how),
          st);
    st = smb2_close(c, b.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the armed open -> 0x%08x", st);
} /* dp_arm_and_close */

/* The armed open closes while `holder` keeps the file open. */
static void
dp_case_basic(
    struct smb2_conn *c,
    struct smb2_conn *holder,
    enum dp_how       how,
    uint32_t          holder_access,
    const char       *what)
{
    struct smb2_create_out a;
    uint32_t               st;

    printf("# basic: armed by %s, held by %s\n", dp_how_str(how), what);
    dp_make(c, DP_DIR "\\f", 0);

    st = dp_open(holder, DP_DIR "\\f", MBT_FILE_OPEN, holder_access,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        dp_remove(c, DP_DIR "\\f", 0);
        return;
    }

    dp_arm_and_close(c, DP_DIR "\\f", how);

    CHECK(dp_listed(c, "f") == 1, "  the name is still listed");
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_DELETE_PENDING, "  open by name -> 0x%08x, want "
          "DELETE_PENDING", st);

    st = smb2_close(holder, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the last open -> 0x%08x", st);
    CHECK(dp_listed(c, "f") == 0, "  the name is no longer listed");
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  open by name -> 0x%08x, want "
          "OBJECT_NAME_NOT_FOUND", st);
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\f", 0);
    }
} /* dp_case_basic */

/* The armed open is the last to close: nothing is deferred. */
static void
dp_case_armed_last(
    struct smb2_conn *c,
    enum dp_how       how)
{
    struct smb2_create_out a, b;
    uint32_t               st;

    printf("# armed_last: armed by %s\n", dp_how_str(how));
    dp_make(c, DP_DIR "\\f", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  plain open -> 0x%08x", st);
    st = dp_arm(c, DP_DIR "\\f", how, &b);
    CHECK(st == ST_SUCCESS, "  armed open -> 0x%08x", st);

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the plain open -> 0x%08x", st);
    CHECK(dp_listed(c, "f") == 1, "  the name is still listed");
    st = dp_name_status(c, DP_DIR "\\f", 0);
    if (how == DP_ARM_SETINFO) {
        CHECK(st == ST_DELETE_PENDING, "  open by name -> 0x%08x, want "
              "DELETE_PENDING", st);
    } else {
        CHECK(st == ST_SUCCESS, "  open by name -> 0x%08x, want SUCCESS: the "
              "CREATE option marks the file only at close", st);
    }

    st = smb2_close(c, b.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the armed open -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  open by name -> 0x%08x, want "
          "OBJECT_NAME_NOT_FOUND", st);
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\f", 0);
    }
} /* dp_case_armed_last */

/* The surviving open clears the disposition: the delete is cancelled. */
static void
dp_case_disposition_cleared(struct smb2_conn *c)
{
    struct smb2_create_out a;
    uint32_t               st;

    printf("# disposition_cleared\n");
    dp_make(c, DP_DIR "\\f", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ | MBT_DELETE,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);
    dp_arm_and_close(c, DP_DIR "\\f", DP_ARM_SETINFO);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_DELETE_PENDING, "  open by name -> 0x%08x, want "
          "DELETE_PENDING", st);

    st = smb2_set_disposition(c, a.file_id, 0);
    CHECK(st == ST_SUCCESS, "  SET Disposition 0 through the holder -> 0x%08x",
          st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_SUCCESS, "  open by name -> 0x%08x, want SUCCESS", st);

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the holder -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_SUCCESS, "  the file survives the last close -> 0x%08x", st);
    dp_remove(c, DP_DIR "\\f", 0);
} /* dp_case_disposition_cleared */

/* The surviving open arms the disposition itself after the first armed open
 * has gone: the file is removed once, at its close. */
static void
dp_case_rearm(struct smb2_conn *c)
{
    struct smb2_create_out a;
    uint32_t               st;

    printf("# rearm\n");
    dp_make(c, DP_DIR "\\f", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ | MBT_DELETE,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);
    dp_arm_and_close(c, DP_DIR "\\f", DP_ARM_CREATE);

    st = smb2_set_disposition(c, a.file_id, 1);
    CHECK(st == ST_SUCCESS, "  SET Disposition 1 through the holder -> 0x%08x",
          st);
    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the holder -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  open by name -> 0x%08x, want "
          "OBJECT_NAME_NOT_FOUND", st);
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\f", 0);
    }
} /* dp_case_rearm */

/* The file is renamed through the surviving open while its delete is
 * pending: the last close removes it under its new name. */
static void
dp_case_rename(struct smb2_conn *c)
{
    struct smb2_create_out a;
    uint32_t               st;

    printf("# rename\n");
    dp_make(c, DP_DIR "\\f", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ | MBT_DELETE,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);
    dp_arm_and_close(c, DP_DIR "\\f", DP_ARM_CREATE);

    st = smb2_rename(c, a.file_id, DP_DIR "\\g", 0);
    if (st != ST_SUCCESS) {
        printf("# rename of a delete-pending file refused (0x%08x): nothing "
               "to check\n", st);
        smb2_close(c, a.file_id);
        dp_remove(c, DP_DIR "\\f", 0);
        return;
    }

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the holder -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\g", 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  the new name is gone -> 0x%08x",
          st);
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\g", 0);
    }
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  the old name is gone -> 0x%08x",
          st);
} /* dp_case_rename */

/* The removal fails at the last close (the directory is not empty): the
 * directory must not stay delete-pending. */
static void
dp_case_dir_not_empty(struct smb2_conn *c)
{
    struct smb2_create_out a, b;
    uint32_t               st;

    printf("# dir_not_empty\n");
    dp_make(c, DP_DIR "\\d", 1);
    dp_make(c, DP_DIR "\\d\\x", 0);

    st = dp_open(c, DP_DIR "\\d", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the directory -> 0x%08x", st);

    st = dp_open(c, DP_DIR "\\d", MBT_FILE_OPEN,
                 MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_DIRECTORY_FILE | MBT_FILE_DELETE_ON_CLOSE, &b);
    if (st != ST_SUCCESS) {
        printf("# delete-on-close open of a non-empty directory refused "
               "(0x%08x): nothing to check\n", st);
    } else {
        st = smb2_close(c, b.file_id);
        CHECK(st == ST_SUCCESS, "  CLOSE of the armed open -> 0x%08x", st);
        st = dp_name_status(c, DP_DIR "\\d", 1);
        CHECK(st == ST_DELETE_PENDING, "  open by name -> 0x%08x, want "
              "DELETE_PENDING", st);
    }

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the holder -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\d", 1);
    CHECK(st == ST_SUCCESS, "  the directory is still there and opens again "
          "-> 0x%08x", st);

    dp_remove(c, DP_DIR "\\d\\x", 0);
    dp_remove(c, DP_DIR "\\d", 1);
} /* dp_case_dir_not_empty */

/* A disconnect is acted on after the client has seen it delivered, so poll
 * the status an open by name gets until it is `want`, for at most 5 s.
 * Returns the last status seen. */
static uint32_t
dp_wait_status_of(
    struct smb2_conn *c,
    const char       *path,
    int               is_dir,
    uint32_t          want)
{
    uint64_t deadline = smb2c_now_ms() + 5000;
    uint32_t st;

    for (;;) {
        st = dp_name_status(c, path, is_dir);
        if (st == want || smb2c_now_ms() >= deadline) {
            return st;
        }
        smb2_pump(c->env);
    }
} /* dp_wait_status_of */

static uint32_t
dp_wait_status(
    struct smb2_conn *c,
    const char       *path,
    uint32_t          want)
{
    return dp_wait_status_of(c, path, 0, want);
} /* dp_wait_status */

/* The last open of a delete-pending file goes away with its connection, not
 * with a CLOSE: the file is removed all the same. */
static void
dp_case_last_holder_disconnects(
    struct smb2_env  *env,
    struct smb2_conn *c,
    enum dp_how       how)
{
    struct smb2_conn      *x;
    struct smb2_create_out a;
    uint32_t               st;

    printf("# last_holder_disconnects: armed by %s\n", dp_how_str(how));
    dp_make(c, DP_DIR "\\f", 0);

    x = smb2_conn_open(env);
    smb2_handshake(x);
    st = dp_open(x, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);

    dp_arm_and_close(c, DP_DIR "\\f", how);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_DELETE_PENDING, "  open by name -> 0x%08x, want "
          "DELETE_PENDING", st);

    smb2_conn_disconnect(x);
    st = dp_wait_status(c, DP_DIR "\\f", ST_OBJECT_NAME_NOT_FOUND);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  after the holder's connection "
          "drops, open by name -> 0x%08x, want OBJECT_NAME_NOT_FOUND", st);
    CHECK(dp_listed(c, "f") == 0, "  the name is no longer listed");
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\f", 0);
    }
} /* dp_case_last_holder_disconnects */

/* The armed open goes away with its connection while another open holds the
 * file: the file stays, delete-pending, until that one closes.
 *
 * A file armed by SET_INFO is delete-pending before the connection drops, so
 * that status says nothing about whether the server has torn the armed open
 * down yet.  A byte-range lock the armed open holds does: it is released by
 * that open's teardown and by nothing else, so the holder's own lock request
 * is refused until then. */
static void
dp_case_armed_open_disconnects(
    struct smb2_env  *env,
    struct smb2_conn *c,
    enum dp_how       how)
{
    struct smb2_conn      *x;
    struct smb2_create_out a, b;
    uint64_t               deadline;
    uint32_t               st;
    uint32_t               options = MBT_FILE_NON_DIRECTORY_FILE;

    printf("# armed_open_disconnects: armed by %s\n", dp_how_str(how));
    dp_make(c, DP_DIR "\\f", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);

    x = smb2_conn_open(env);
    smb2_handshake(x);
    if (how == DP_ARM_CREATE) {
        options |= MBT_FILE_DELETE_ON_CLOSE;
    }
    st = dp_open(x, DP_DIR "\\f", MBT_FILE_OPEN, MBT_DELETE | MBT_GENERIC_READ,
                 options, &b);
    if (st == ST_SUCCESS && how == DP_ARM_SETINFO) {
        st = smb2_set_disposition(x, b.file_id, 1);
    }
    CHECK(st == ST_SUCCESS, "  armed open on another connection -> 0x%08x",
          st);
    st = smb2_lock(x, b.file_id, 0, 1,
                   SMB2_LOCKFLAG_EXCLUSIVE | SMB2_LOCKFLAG_FAIL_IMMEDIATELY);
    CHECK(st == ST_SUCCESS, "  the armed open locks a byte -> 0x%08x", st);
    st = smb2_lock(c, a.file_id, 0, 1,
                   SMB2_LOCKFLAG_SHARED | SMB2_LOCKFLAG_FAIL_IMMEDIATELY);
    CHECK(st == ST_LOCK_NOT_GRANTED, "  the holder's lock on that byte -> "
          "0x%08x, want LOCK_NOT_GRANTED", st);

    smb2_conn_disconnect(x);
    deadline = smb2c_now_ms() + 5000;
    for (;;) {
        st = smb2_lock(c, a.file_id, 0, 1,
                       SMB2_LOCKFLAG_SHARED | SMB2_LOCKFLAG_FAIL_IMMEDIATELY);
        if (st == ST_SUCCESS || smb2c_now_ms() >= deadline) {
            break;
        }
        smb2_pump(env);
    }
    CHECK(st == ST_SUCCESS, "  the armed open has been torn down: the "
          "holder's lock -> 0x%08x", st);

    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_DELETE_PENDING, "  after the armed open's connection "
          "drops, open by name -> 0x%08x, want DELETE_PENDING", st);
    CHECK(dp_listed(c, "f") == 1, "  the name is still listed");

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the last open -> 0x%08x", st);
    st = dp_wait_status(c, DP_DIR "\\f", ST_OBJECT_NAME_NOT_FOUND);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  open by name -> 0x%08x, want "
          "OBJECT_NAME_NOT_FOUND", st);
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\f", 0);
    }
} /* dp_case_armed_open_disconnects */

/* FILE_LINK_INFORMATION has the layout of a rename (MS-FSCC 2.4.28.2). */
static uint32_t
dp_link(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    const char       *new_name,
    int               replace_if_exists)
{
    uint8_t buf[20 + 512];
    int     nlen = utf16le(new_name, buf + 20);

    memset(buf, 0, 20);
    buf[0] = (uint8_t) (replace_if_exists ? 1 : 0);
    p32(buf, 16, (uint32_t) nlen);
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_LINK_INFO_T,
                         file_id, buf, (uint32_t) (20 + nlen));
} /* dp_link */

/* A rename may not replace a delete-pending file (MS-FSA 2.1.5.15.12: a
 * target link that is deleted fails the rename with STATUS_DELETE_PENDING),
 * and the file that was to replace it is not the one the pending delete
 * removes. */
static void
dp_case_rename_onto_pending(struct smb2_conn *c)
{
    struct smb2_create_out a, g;
    uint32_t               st;

    printf("# rename_onto_pending\n");
    dp_make(c, DP_DIR "\\f", 0);
    dp_make(c, DP_DIR "\\g", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);
    dp_arm_and_close(c, DP_DIR "\\f", DP_ARM_CREATE);

    st = dp_open(c, DP_DIR "\\g", MBT_FILE_OPEN,
                 MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, &g);
    CHECK(st == ST_SUCCESS, "  open of the other file -> 0x%08x", st);
    st = smb2_rename(c, g.file_id, DP_DIR "\\f", 0);
    CHECK(st == ST_OBJECT_NAME_COLLISION, "  rename onto the delete-pending "
          "name -> 0x%08x, want OBJECT_NAME_COLLISION", st);
    st = smb2_rename(c, g.file_id, DP_DIR "\\f", 1);
    CHECK(st == ST_DELETE_PENDING, "  rename replacing the delete-pending "
          "name -> 0x%08x, want DELETE_PENDING", st);
    smb2_close(c, g.file_id);

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the holder -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\g", 0);
    CHECK(st == ST_SUCCESS, "  the other file is still there -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  the delete-pending file is gone "
          "-> 0x%08x", st);

    dp_remove(c, DP_DIR "\\f", 0);
    dp_remove(c, DP_DIR "\\g", 0);
} /* dp_case_rename_onto_pending */

/* The delete-pending name is taken over by another file: a hard link may
 * replace it (MS-FSA 2.1.5.15.7 removes the existing link whatever its
 * state), as may a client of another protocol.  The pending delete must
 * leave the name alone: it no longer names the file the delete was armed
 * on. */
static void
dp_case_name_taken_over(struct smb2_conn *c)
{
    struct smb2_create_out a, g;
    uint32_t               st;

    printf("# name_taken_over\n");
    dp_make(c, DP_DIR "\\f", 0);
    dp_make(c, DP_DIR "\\g", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);
    dp_arm_and_close(c, DP_DIR "\\f", DP_ARM_CREATE);

    st = dp_open(c, DP_DIR "\\g", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, &g);
    CHECK(st == ST_SUCCESS, "  open of the other file -> 0x%08x", st);
    st = dp_link(c, g.file_id, DP_DIR "\\f", 1);
    CHECK(st == ST_SUCCESS, "  hard link replacing the delete-pending name "
          "-> 0x%08x", st);
    smb2_close(c, g.file_id);

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the holder -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_SUCCESS, "  the name now belongs to the other file and "
          "is still there -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\g", 0);
    CHECK(st == ST_SUCCESS, "  the other file's own name is still there -> "
          "0x%08x", st);

    dp_remove(c, DP_DIR "\\f", 0);
    dp_remove(c, DP_DIR "\\g", 0);
} /* dp_case_name_taken_over */

/* The name is taken over while an open armed by the CREATE option still holds
 * the file, and that armed open is the last to close: its removal must leave
 * the name alone too.  With `pending`, a first armed open closes before the
 * takeover, so the file is delete-pending when the name is replaced. */
static void
dp_case_name_taken_over_armed(
    struct smb2_conn *c,
    int               pending)
{
    struct smb2_create_out a, b, g;
    uint32_t               st;

    printf("# name_taken_over_armed (%s)\n",
           pending ? "delete-pending when replaced" : "one armed open");
    dp_make(c, DP_DIR "\\f", 0);
    dp_make(c, DP_DIR "\\g", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN,
                 MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE | MBT_FILE_DELETE_ON_CLOSE, &a);
    CHECK(st == ST_SUCCESS, "  armed open -> 0x%08x", st);
    b = a;
    if (pending) {
        st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN,
                     MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                     MBT_FILE_NON_DIRECTORY_FILE | MBT_FILE_DELETE_ON_CLOSE,
                     &b);
        CHECK(st == ST_SUCCESS, "  second armed open -> 0x%08x", st);
        st = smb2_close(c, a.file_id);
        CHECK(st == ST_SUCCESS, "  CLOSE of the first armed open -> 0x%08x",
              st);
        st = dp_name_status(c, DP_DIR "\\f", 0);
        CHECK(st == ST_DELETE_PENDING, "  open by name -> 0x%08x, want "
              "DELETE_PENDING", st);
    }

    st = dp_open(c, DP_DIR "\\g", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, &g);
    CHECK(st == ST_SUCCESS, "  open of the other file -> 0x%08x", st);
    st = dp_link(c, g.file_id, DP_DIR "\\f", 1);
    CHECK(st == ST_SUCCESS, "  hard link replacing the armed file's name "
          "-> 0x%08x", st);
    smb2_close(c, g.file_id);

    st = smb2_close(c, b.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the last armed open -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_SUCCESS, "  the name now belongs to the other file and "
          "is still there -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\g", 0);
    CHECK(st == ST_SUCCESS, "  the other file's own name is still there -> "
          "0x%08x", st);

    dp_remove(c, DP_DIR "\\f", 0);
    dp_remove(c, DP_DIR "\\g", 0);
} /* dp_case_name_taken_over_armed */

/* A delete is armed through one hard link of a file (f) while an open made
 * through another (h) renames its link to k.  The delete belongs to the link
 * it was armed through (MS-FSA Open.Link): f goes, k stays.  With
 * `armed_last` the armed open is still open when the rename happens and
 * closes last; otherwise it closes first and the delete is pending. */
static void
dp_case_hardlink_rename(
    struct smb2_conn *c,
    int               armed_last)
{
    struct smb2_create_out o, a, b;
    uint32_t               st;

    printf("# hardlink_rename (%s)\n",
           armed_last ? "armed open closes last" : "delete pending");
    dp_make(c, DP_DIR "\\f", 0);
    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, &o);
    CHECK(st == ST_SUCCESS, "  open f -> 0x%08x", st);
    st = dp_link(c, o.file_id, DP_DIR "\\h", 0);
    CHECK(st == ST_SUCCESS, "  hard link f as h -> 0x%08x", st);
    smb2_close(c, o.file_id);

    if (armed_last) {
        st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN,
                     MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                     MBT_FILE_NON_DIRECTORY_FILE | MBT_FILE_DELETE_ON_CLOSE,
                     &a);
        CHECK(st == ST_SUCCESS, "  armed open of f -> 0x%08x", st);
    }
    st = dp_open(c, DP_DIR "\\h", MBT_FILE_OPEN, MBT_DELETE | MBT_GENERIC_READ,
                 MBT_FILE_NON_DIRECTORY_FILE, &b);
    CHECK(st == ST_SUCCESS, "  holder opens h -> 0x%08x", st);
    if (!armed_last) {
        dp_arm_and_close(c, DP_DIR "\\f", DP_ARM_CREATE);
    }

    st = smb2_rename(c, b.file_id, DP_DIR "\\k", 0);
    CHECK(st == ST_SUCCESS, "  holder renames h to k -> 0x%08x", st);
    st = smb2_close(c, b.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the holder -> 0x%08x", st);
    if (armed_last) {
        st = smb2_close(c, a.file_id);
        CHECK(st == ST_SUCCESS, "  CLOSE of the armed open -> 0x%08x", st);
    }

    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  f, the link the delete was "
          "armed through, is gone -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\k", 0);
    CHECK(st == ST_SUCCESS, "  k, the renamed link, is still there -> 0x%08x",
          st);

    dp_remove(c, DP_DIR "\\f", 0);
    dp_remove(c, DP_DIR "\\h", 0);
    dp_remove(c, DP_DIR "\\k", 0);
} /* dp_case_hardlink_rename */

/* A CHANGE_NOTIFY parked on a directory completes with STATUS_DELETE_PENDING
 * when the directory becomes delete-pending -- here because an open armed by
 * the CREATE option closes while the watching open still holds it. */
static void
dp_case_notify_dir(
    struct smb2_env  *env,
    struct smb2_conn *c,
    struct smb2_conn *peer)
{
    struct smb2_create_out a, b;
    struct smb2_notify_msg got;
    uint64_t               mid, deadline;
    int                    interim0, have;
    uint32_t               st;

    printf("# notify_dir\n");
    dp_make(c, DP_DIR "\\d", 1);

    st = dp_open(c, DP_DIR "\\d", MBT_FILE_OPEN,
                 MBT_FILE_LIST_DIRECTORY | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  watcher opens the directory -> 0x%08x", st);

    interim0 = c->ninterim;
    smb2c_post_change_notify(c, a.file_id, 0, 4096, 0x00000003u);
    mid      = c->last_msg_id;
    deadline = smb2c_now_ms() + 5000;
    while (c->ninterim == interim0 && smb2c_now_ms() < deadline) {
        smb2_pump(env);
    }
    CHECK(c->ninterim > interim0, "  the CHANGE_NOTIFY parks");

    st = dp_open(peer, DP_DIR "\\d", MBT_FILE_OPEN,
                 MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_DIRECTORY_FILE | MBT_FILE_DELETE_ON_CLOSE, &b);
    CHECK(st == ST_SUCCESS, "  delete-on-close open of the directory -> "
          "0x%08x", st);
    st = smb2_close(peer, b.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the armed open -> 0x%08x", st);

    smb2_quiesce(env);
    have = smb2_conn_take_notify(c, mid, &got);
    CHECK(have && got.status == ST_DELETE_PENDING, "  the parked "
          "CHANGE_NOTIFY completes with 0x%08x, want DELETE_PENDING",
          have ? got.status : 0xffffffffu);

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the watcher -> 0x%08x", st);
    smb2_quiesce(env);
    smb2_conn_take_notify(c, mid, &got);
    st = dp_name_status(c, DP_DIR "\\d", 1);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  the directory is gone -> "
          "0x%08x", st);
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\d", 1);
    }
} /* dp_case_notify_dir */

/* Two opens arm the delete; the first closes while the second holds the
 * file, and the second goes away with its connection: the file is removed
 * all the same. */
static void
dp_case_both_armed_last_disconnects(
    struct smb2_env  *env,
    struct smb2_conn *c,
    enum dp_how       how)
{
    struct smb2_conn      *x;
    struct smb2_create_out a, b;
    uint32_t               st;

    printf("# both_armed_last_disconnects: armed by %s\n", dp_how_str(how));
    dp_make(c, DP_DIR "\\f", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN,
                 MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, &b);
    CHECK(st == ST_SUCCESS, "  first open -> 0x%08x", st);
    x = smb2_conn_open(env);
    smb2_handshake(x);
    st = dp_arm(x, DP_DIR "\\f", how, &a);
    CHECK(st == ST_SUCCESS, "  armed open on another connection -> 0x%08x",
          st);
    st = smb2_set_disposition(c, b.file_id, 1);
    CHECK(st == ST_SUCCESS, "  the first open arms the delete too -> 0x%08x",
          st);
    st = smb2_close(c, b.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the first open -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_DELETE_PENDING, "  open by name -> 0x%08x, want "
          "DELETE_PENDING", st);

    smb2_conn_disconnect(x);
    st = dp_wait_status(c, DP_DIR "\\f", ST_OBJECT_NAME_NOT_FOUND);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  after the last open's "
          "connection drops, open by name -> 0x%08x, want "
          "OBJECT_NAME_NOT_FOUND", st);
    CHECK(dp_listed(c, "f") == 0, "  the name is no longer listed");
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\f", 0);
    }
} /* dp_case_both_armed_last_disconnects */

/* A POSIX-semantics delete (FileDispositionInformationEx with
 * FILE_DISPOSITION_POSIX_SEMANTICS, MS-FSCC 2.4.12) is the exception: the
 * name goes away when the handle it was set on closes, whoever else holds
 * the file.  The other open goes on working, and the name is free for a new
 * file at once. */
static void
dp_case_posix_delete(struct smb2_conn *c)
{
    struct smb2_create_out a, b, n;
    uint8_t                flags[4];
    uint8_t                buf[64];
    uint32_t               st, len;

    printf("# posix_delete\n");
    dp_make(c, DP_DIR "\\f", 0);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ,
                 MBT_FILE_NON_DIRECTORY_FILE, &a);
    CHECK(st == ST_SUCCESS, "  holder opens the file -> 0x%08x", st);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN,
                 MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_NON_DIRECTORY_FILE, &b);
    CHECK(st == ST_SUCCESS, "  second open -> 0x%08x", st);
    p32(flags, 0, 0x00000001u | 0x00000002u);  /* DELETE | POSIX_SEMANTICS */
    st = smb2_set_info(c, SMB2_INFO_FILE_T, 0x40 /* DispositionInformationEx */,
                       b.file_id, flags, sizeof(flags));
    CHECK(st == ST_SUCCESS, "  POSIX-semantics delete set on it -> 0x%08x",
          st);
    st = smb2_close(c, b.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of that open -> 0x%08x", st);

    CHECK(dp_listed(c, "f") == 0, "  the name is no longer listed");
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  open by name -> 0x%08x, want "
          "OBJECT_NAME_NOT_FOUND", st);
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T,
                         a.file_id, 0, buf, sizeof(buf), &len);
    CHECK(st == ST_SUCCESS, "  the holder's handle still answers -> 0x%08x",
          st);

    st = dp_open(c, DP_DIR "\\f", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                 MBT_FILE_NON_DIRECTORY_FILE, &n);
    CHECK(st == ST_SUCCESS, "  a new file is created under the name -> "
          "0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, n.file_id);
    }

    st = smb2_close(c, a.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE of the holder -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\f", 0);
    CHECK(st == ST_SUCCESS, "  the new file is still there -> 0x%08x", st);

    dp_remove(c, DP_DIR "\\f", 0);
} /* dp_case_posix_delete */

/* How often a case that depends on which request wins is repeated. */
static int dp_rounds = 60;

/* The request sent right behind a SET_INFO that marks the open, before that is
 * answered. */
enum dp_behind {
    DP_BEHIND_CLOSE,
    DP_BEHIND_CLEAR,            /* a SET_INFO that takes the mark off, CLOSE */
    DP_BEHIND_TREE_DISCONNECT,
    DP_BEHIND_LOGOFF,
};

static const char *
dp_behind_str(enum dp_behind behind)
{
    switch (behind) {
        case DP_BEHIND_CLOSE:           return "CLOSE";
        case DP_BEHIND_CLEAR:           return "a clear and CLOSE";
        case DP_BEHIND_TREE_DISCONNECT: return "TREE_DISCONNECT";
        default:                        return "LOGOFF";
    } /* switch */
} /* dp_behind_str */

/* The status of the first SET_INFO reply, and whether another reply came
 * ahead of it. */
struct dp_overtake {
    uint64_t mid;
    uint32_t status;
    int      answered;
    int      overtaken;
};

static void
dp_overtake_reply(struct smb2_conn *c)
{
    struct dp_overtake *o = c->on_reply_arg;

    if (g64(c->rbuf + 4, 24) == o->mid) {
        o->status   = g32(c->rbuf + 4, 8);
        o->answered = 1;
    } else if (!o->answered) {
        o->overtaken = 1;
    }
} /* dp_overtake_reply */

static void
dp_send_disposition(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    int               mark)
{
    int      b    = smb2c_begin(c, SMB2_SET_INFO, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 33);                    /* StructureSize */
    body[2] = SMB2_INFO_FILE_T;
    body[3] = SMB2_FILE_DISPOSITION_T;
    p32(body, 4, 1);                     /* BufferLength */
    p16(body, 8, SMB2_HDR_SIZE + 32);    /* BufferOffset */
    memcpy(body + 16, fid, 16);
    body[32] = mark ? 1 : 0;             /* DeletePending */
    smb2c_send(c, 33);
} /* dp_send_disposition */

/* Mark the open `fid` and send `behind` without waiting for the answer.
 * Returns once everything is answered, with the session and tree connect
 * there again. */
static struct dp_overtake
dp_overtake(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    enum dp_behind    behind)
{
    struct dp_overtake o = { 0 };
    int                mark, nbehind = 1, b;
    uint8_t           *body;

    mark            = c->nreply_app;
    c->on_reply_arg = &o;
    c->on_reply     = dp_overtake_reply;

    dp_send_disposition(c, fid, 1);
    o.mid = c->last_msg_id;

    switch (behind) {
        case DP_BEHIND_CLEAR:
            dp_send_disposition(c, fid, 0);
            nbehind++;
        /* fallthrough */
        case DP_BEHIND_CLOSE:
            b    = smb2c_begin(c, SMB2_CLOSE, 0);
            body = c->sbuf + b;
            p16(body, 0, 24);            /* StructureSize */
            memcpy(body + 8, fid, 16);
            smb2c_send(c, 24);
            break;
        default:
            b = smb2c_begin(c, behind == DP_BEHIND_LOGOFF ? SMB2_LOGOFF :
                            SMB2_TREE_DISCONNECT, 0);
            p16(c->sbuf + b, 0, 4);      /* StructureSize */
            p16(c->sbuf + b, 2, 0);
            smb2c_send(c, 4);
            break;
    } /* switch */

    if (!smb2c_pump_for_nreply(c, mark + nbehind, "SET_INFO and what is "
                               "behind it")) {
        smb2c_exit(4);
    }
    c->on_reply     = NULL;
    c->on_reply_arg = NULL;

    if (behind == DP_BEHIND_LOGOFF) {
        c->session_id = 0;
        c->tree_id    = 0;
        if (smb2_session_setup(c) != ST_SUCCESS) {
            fprintf(stderr, "SESSION_SETUP after LOGOFF failed\n");
            smb2c_exit(1);
        }
    }
    if (behind == DP_BEHIND_LOGOFF || behind == DP_BEHIND_TREE_DISCONNECT) {
        if (smb2_tree_connect(c, "\\\\server\\share") != ST_SUCCESS) {
            fprintf(stderr, "TREE_CONNECT failed\n");
            smb2c_exit(1);
        }
    }
    return o;
} /* dp_overtake */

/* A request sent right behind the SET_INFO that marks an open can overtake the
 * checks the mark waits for.  Whichever comes first, the answer to the SET_INFO
 * holds: the file goes if that is SUCCESS and stays if it is not, and it is
 * never left delete-pending with no open to remove it.  With `held`, a peer
 * has the file open meanwhile.  A mark that a later request takes off again
 * never deletes. */
static void
dp_case_overtaken(
    struct smb2_conn *c,
    struct smb2_conn *peer,
    enum dp_behind    behind,
    int               is_dir,
    int               held)
{
    struct smb2_create_out a, h;
    struct dp_overtake     o;
    uint32_t               st, want, type;
    int                    i, overtaken = 0, bad = 0;

    type = is_dir ? MBT_FILE_DIRECTORY_FILE : MBT_FILE_NON_DIRECTORY_FILE;

    printf("# overtaken by %s: %s%s\n", dp_behind_str(behind),
           is_dir ? "directory" : "file", held ? ", held by a peer" : "");
    for (i = 0; i < dp_rounds && !bad; i++) {
        dp_make(c, DP_DIR "\\f", is_dir);
        st = dp_open(c, DP_DIR "\\f", MBT_FILE_OPEN,
                     MBT_DELETE | MBT_FILE_READ_ATTRIBUTES, type, &a);
        if (st == ST_SUCCESS && held) {
            st = dp_open(peer, DP_DIR "\\f", MBT_FILE_OPEN,
                         MBT_FILE_READ_ATTRIBUTES, type, &h);
        }
        if (st != ST_SUCCESS) {
            CHECK(0, "  open %d -> 0x%08x", i, st);
            return;
        }

        o          = dp_overtake(c, a.file_id, behind);
        overtaken += o.overtaken;

        want = o.status == ST_SUCCESS && behind != DP_BEHIND_CLEAR ?
            ST_OBJECT_NAME_NOT_FOUND : ST_SUCCESS;
        if (held) {
            uint32_t want_held = want == ST_SUCCESS ? want : ST_DELETE_PENDING;

            st = dp_wait_status_of(peer, DP_DIR "\\f", is_dir, want_held);
            if (st != want_held) {
                printf("# round %d: SET_INFO -> 0x%08x, open by name with the "
                       "peer's open there -> 0x%08x\n", i, o.status, st);
                bad++;
            }
            smb2_close(peer, h.file_id);
        }
        /* A teardown answers without waiting for the removal. */
        st = dp_wait_status_of(c, DP_DIR "\\f", is_dir, want);
        if (st != want) {
            printf("# round %d: SET_INFO -> 0x%08x, then open by name -> "
                   "0x%08x, want 0x%08x\n", i, o.status, st, want);
            bad++;
        }
        if (st != ST_OBJECT_NAME_NOT_FOUND) {
            dp_remove(c, DP_DIR "\\f", is_dir);
        }
    }
    printf("# %d of %d SET_INFOs overtaken\n", overtaken, i);
    CHECK(bad == 0, "  the file goes or stays as the SET_INFO was answered");
} /* dp_case_overtaken */

/* An open that is marked already gets a second mark, and goes while that is
 * being checked: the first mark still counts, by the usual rules.  A peer that
 * holds the file keeps it, delete-pending, until it closes. */
static void
dp_case_marked_overtaken(
    struct smb2_conn *c,
    struct smb2_conn *peer,
    enum dp_behind    behind)
{
    struct smb2_create_out a, h;
    struct dp_overtake     o;
    uint32_t               st;
    int                    i, overtaken = 0, bad = 0;

    printf("# marked already, second mark overtaken by %s\n",
           dp_behind_str(behind));
    for (i = 0; i < dp_rounds && !bad; i++) {
        dp_make(c, DP_DIR "\\f", 0);
        st = dp_open(peer, DP_DIR "\\f", MBT_FILE_OPEN, MBT_GENERIC_READ,
                     MBT_FILE_NON_DIRECTORY_FILE, &h);
        if (st == ST_SUCCESS) {
            st = dp_arm(c, DP_DIR "\\f", DP_ARM_SETINFO, &a);
        }
        if (st != ST_SUCCESS) {
            CHECK(0, "  open and mark %d -> 0x%08x", i, st);
            return;
        }

        o          = dp_overtake(c, a.file_id, behind);
        overtaken += o.overtaken;

        /* Long enough for a removal that must not happen to show. */
        smb2_echo_barrier(c);
        st = dp_name_status(peer, DP_DIR "\\f", 0);
        if (st != ST_DELETE_PENDING) {
            printf("# round %d: open by name with the peer's open there -> "
                   "0x%08x, want DELETE_PENDING\n", i, st);
            bad++;
        }
        smb2_close(peer, h.file_id);
        st = dp_wait_status(peer, DP_DIR "\\f", ST_OBJECT_NAME_NOT_FOUND);
        if (st != ST_OBJECT_NAME_NOT_FOUND) {
            printf("# round %d: open by name once the peer closed -> 0x%08x, "
                   "want OBJECT_NAME_NOT_FOUND\n", i, st);
            bad++;
            dp_remove(c, DP_DIR "\\f", 0);
        }
    }
    printf("# %d of %d SET_INFOs overtaken\n", overtaken, i);
    CHECK(bad == 0, "  the file stays while the peer holds it, then goes");
} /* dp_case_marked_overtaken */

/* A READONLY file is refused whatever overtakes the read of its attributes,
 * and stays an ordinary file.  What ended the open or the session is the answer
 * then, not the attribute; behind a clear, the CLOSE may still come too late. */
static void
dp_case_readonly_overtaken(struct smb2_conn *c)
{
    struct smb2_create_out a;
    struct dp_overtake     o;
    uint8_t                basic[40];
    uint32_t               st, gone;
    int                    i, behind, overtaken, bad;

    for (behind = DP_BEHIND_CLOSE; behind <= DP_BEHIND_LOGOFF; behind++) {
        gone = behind == DP_BEHIND_LOGOFF ? 0xC0000203 /* USER_SESSION_DELETED */
            : ST_FILE_CLOSED;
        printf("# READONLY file, overtaken by %s\n",
               dp_behind_str((enum dp_behind) behind));
        overtaken = 0;
        bad       = 0;
        for (i = 0; i < dp_rounds && !bad; i++) {
            st = smb2_create_attrs(c, DP_DIR "\\r", MBT_FILE_CREATE,
                                   MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                                   MBT_FILE_SHARE_RWD,
                                   0x00000001 /* READONLY */, &a);
            if (st != ST_SUCCESS) {
                CHECK(0, "  create %d -> 0x%08x", i, st);
                return;
            }
            o          = dp_overtake(c, a.file_id, (enum dp_behind) behind);
            overtaken += o.overtaken;
            st         = dp_name_status(c, DP_DIR "\\r", 0);
            if ((o.status != gone &&
                 (o.status != 0xC0000121 /* CANNOT_DELETE */ ||
                  (o.overtaken && behind != DP_BEHIND_CLEAR))) ||
                st != ST_SUCCESS) {
                printf("# round %d: SET_INFO -> 0x%08x, then open by name -> "
                       "0x%08x\n", i, o.status, st);
                bad++;
            }

            /* Make it an ordinary file again to remove it. */
            st = dp_open(c, DP_DIR "\\r", MBT_FILE_OPEN,
                         MBT_FILE_WRITE_ATTRIBUTES,
                         MBT_FILE_NON_DIRECTORY_FILE, &a);
            if (st == ST_SUCCESS) {
                memset(basic, 0, sizeof(basic));
                p32(basic, 32, 0x00000080);      /* NORMAL */
                smb2_set_info(c, SMB2_INFO_FILE_T, 4 /* Basic */, a.file_id,
                              basic, sizeof(basic));
                smb2_close(c, a.file_id);
            }
            dp_remove(c, DP_DIR "\\r", 0);
        }
        printf("# %d of %d SET_INFOs overtaken\n", overtaken, i);
        CHECK(bad == 0, "  the mark is refused and the file stays");
    }
} /* dp_case_readonly_overtaken */

/* The server reads the file's attributes before it marks the file, and lists a
 * directory; what is sent behind the SET_INFO overtakes that only where the
 * backend does it on another thread (the linux and cairn legs). */
static void
dp_case_close_behind_disposition(
    struct smb2_conn *c,
    struct smb2_conn *peer,
    int               keeps_dos_attrs)
{
    int i;

    for (i = DP_BEHIND_CLOSE; i <= DP_BEHIND_LOGOFF; i++) {
        dp_case_overtaken(c, peer, (enum dp_behind) i, 0, 0);
        dp_case_overtaken(c, peer, (enum dp_behind) i, 0, 1);
        dp_case_overtaken(c, peer, (enum dp_behind) i, 1, 0);
        if (i != DP_BEHIND_CLEAR) {
            dp_case_marked_overtaken(c, peer, (enum dp_behind) i);
        }
    }
    if (keeps_dos_attrs) {
        dp_case_readonly_overtaken(c);
    }
} /* dp_case_close_behind_disposition */

/* SET_INFO FileDispositionInformation, or its Ex form with FILE_DISPOSITION_
 * DELETE, on the directory open `fid`. */
static uint32_t
dp_mark(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    int               ex)
{
    uint8_t flags[4];

    if (!ex) {
        return smb2_set_disposition(c, fid, 1);
    }
    p32(flags, 0, 0x00000001u);
    return smb2_set_info(c, SMB2_INFO_FILE_T, 0x40 /* DispositionInformationEx */,
                         fid, flags, sizeof(flags));
} /* dp_mark */

/* A directory that has entries cannot be marked for deletion: the SET_INFO
 * itself fails with DIRECTORY_NOT_EMPTY (MS-FSA 2.1.5.15.3
 * FileDispositionInformation, 2.1.5.15.4 FileDispositionInformationEx), and
 * leaves nothing pending.  A client that is told SUCCESS takes the directory
 * for gone and never deletes what is in it.  Emptied, it can be marked through
 * the same open, which was granted DELETE but not FILE_LIST_DIRECTORY. */
static void
dp_case_mark_dir_not_empty(
    struct smb2_conn *c,
    int               ex)
{
    struct smb2_create_out d;
    uint32_t               st;

    printf("# mark_dir_not_empty: FileDispositionInformation%s\n",
           ex ? "Ex" : "");
    dp_make(c, DP_DIR "\\d", 1);
    dp_make(c, DP_DIR "\\d\\x", 0);

    st = dp_open(c, DP_DIR "\\d", MBT_FILE_OPEN,
                 MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_DIRECTORY_FILE, &d);
    CHECK(st == ST_SUCCESS, "  open the directory -> 0x%08x", st);

    st = dp_mark(c, d.file_id, ex);
    CHECK(st == ST_DIRECTORY_NOT_EMPTY, "  mark it with a file in it -> "
          "0x%08x, want DIRECTORY_NOT_EMPTY", st);
    st = dp_name_status(c, DP_DIR "\\d", 1);
    CHECK(st == ST_SUCCESS, "  it is not delete-pending: open by name -> "
          "0x%08x", st);
    /* Taking a mark off is not subject to the check. */
    st = smb2_set_disposition(c, d.file_id, 0);
    CHECK(st == ST_SUCCESS, "  clear the disposition -> 0x%08x", st);

    dp_remove(c, DP_DIR "\\d\\x", 0);
    dp_make(c, DP_DIR "\\d\\sub", 1);
    st = dp_mark(c, d.file_id, ex);
    CHECK(st == ST_DIRECTORY_NOT_EMPTY, "  mark it with a directory in it -> "
          "0x%08x, want DIRECTORY_NOT_EMPTY", st);

    dp_remove(c, DP_DIR "\\d\\sub", 1);
    st = dp_mark(c, d.file_id, ex);
    CHECK(st == ST_SUCCESS, "  mark it once empty -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\d", 1);
    CHECK(st == ST_DELETE_PENDING, "  open by name -> 0x%08x, want "
          "DELETE_PENDING", st);
    st = smb2_close(c, d.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\d", 1);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  the directory is gone -> 0x%08x",
          st);
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\d", 1);
    }
} /* dp_case_mark_dir_not_empty */

/* The status the next directory listing in memfs fails with, 0 for none. */
static atomic_int dp_fail_readdir;

static void       (*dp_memfs_dispatch)(
    struct chimera_vfs_request *,
    void *);

static void
dp_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    int status;

    if (request->opcode == CHIMERA_VFS_OP_READDIR &&
        (status = atomic_exchange(&dp_fail_readdir, 0)) != 0) {
        request->status = (enum chimera_vfs_error) status;
        request->complete(request);
        return;
    }
    dp_memfs_dispatch(request, private_data);
} /* dp_dispatch */

/* A backend can refuse to list a directory that it lets the client delete, as
 * another SMB server does for a handle opened for DELETE alone.  Whether the
 * directory is empty is then not known when it is marked: the mark is accepted,
 * and the CLOSE reports a directory that has entries.  Any other failure is the
 * answer; a directory that is gone already has no name. */
static void
dp_case_mark_dir_unlistable(struct smb2_conn *c)
{
    static const enum chimera_vfs_error refusals[] = { CHIMERA_VFS_EACCES,
                                                       CHIMERA_VFS_EPERM };
    struct smb2_create_out              d;
    uint32_t                            st;
    unsigned int                        i;

    printf("# mark_dir_unlistable\n");
    dp_make(c, DP_DIR "\\d", 1);
    dp_make(c, DP_DIR "\\d\\x", 0);

    st = dp_open(c, DP_DIR "\\d", MBT_FILE_OPEN,
                 MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                 MBT_FILE_DIRECTORY_FILE, &d);
    CHECK(st == ST_SUCCESS, "  open the directory -> 0x%08x", st);

    atomic_store(&dp_fail_readdir, CHIMERA_VFS_ESTALE);
    st = smb2_set_disposition(c, d.file_id, 1);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  mark it, the listing fails with "
          "ESTALE -> 0x%08x, want OBJECT_NAME_NOT_FOUND", st);
    st = dp_name_status(c, DP_DIR "\\d", 1);
    CHECK(st == ST_SUCCESS, "  it is not delete-pending: open by name -> "
          "0x%08x", st);

    for (i = 0; i < sizeof(refusals) / sizeof(refusals[0]); i++) {
        atomic_store(&dp_fail_readdir, refusals[i]);
        st = smb2_set_disposition(c, d.file_id, 1);
        CHECK(st == ST_SUCCESS, "  mark it with a file in it, the listing "
              "refused with %d -> 0x%08x", refusals[i], st);
        CHECK(atomic_load(&dp_fail_readdir) == 0, "  the listing was tried");
        st = smb2_close(c, d.file_id);
        CHECK(st == ST_DIRECTORY_NOT_EMPTY, "  CLOSE -> 0x%08x, want "
              "DIRECTORY_NOT_EMPTY", st);
        st = dp_open(c, DP_DIR "\\d", MBT_FILE_OPEN,
                     MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                     MBT_FILE_DIRECTORY_FILE, &d);
        CHECK(st == ST_SUCCESS, "  open it again -> 0x%08x", st);
    }

    dp_remove(c, DP_DIR "\\d\\x", 0);
    atomic_store(&dp_fail_readdir, CHIMERA_VFS_EACCES);
    st = smb2_set_disposition(c, d.file_id, 1);
    CHECK(st == ST_SUCCESS, "  mark it once empty, the listing refused -> "
          "0x%08x", st);
    st = smb2_close(c, d.file_id);
    CHECK(st == ST_SUCCESS, "  CLOSE -> 0x%08x", st);
    st = dp_name_status(c, DP_DIR "\\d", 1);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND, "  the directory is gone -> 0x%08x",
          st);
    if (st != ST_OBJECT_NAME_NOT_FOUND) {
        dp_remove(c, DP_DIR "\\d", 1);
    }
} /* dp_case_mark_dir_unlistable */

static void
dp_run(
    struct smb2_env  *env,
    struct smb2_conn *c,
    struct smb2_conn *peer,
    const char       *module)
{
    static const enum dp_how hows[] = { DP_ARM_CREATE, DP_ARM_SETINFO };
    int                      memfs  = strcmp(module, "memfs") == 0;
    unsigned int             i;

    dp_make(c, DP_DIR, 1);

    for (i = 0; i < sizeof(hows) / sizeof(hows[0]); i++) {
        dp_case_basic(c, c, hows[i], MBT_GENERIC_READ,
                      "a data open on the same connection");
        dp_case_basic(c, c, hows[i], MBT_FILE_READ_ATTRIBUTES,
                      "an attribute-only open on the same connection");
        dp_case_basic(c, peer, hows[i], MBT_GENERIC_READ,
                      "a data open on another connection");
        dp_case_basic(c, peer, hows[i], MBT_FILE_READ_ATTRIBUTES,
                      "an attribute-only open on another connection");
        dp_case_armed_last(c, hows[i]);
        dp_case_last_holder_disconnects(env, c, hows[i]);
        dp_case_armed_open_disconnects(env, c, hows[i]);
        dp_case_both_armed_last_disconnects(env, c, hows[i]);
    }
    dp_case_disposition_cleared(c);
    dp_case_rearm(c);
    dp_case_rename(c);
    dp_case_rename_onto_pending(c);
    if (memfs) {
        /* Where a hard link cannot replace an existing name, nothing that
         * goes through the server can take a delete-pending name over. */
        dp_case_name_taken_over(c);
        dp_case_name_taken_over_armed(c, 0);
        dp_case_name_taken_over_armed(c, 1);
    }
    dp_case_hardlink_rename(c, 0);
    dp_case_hardlink_rename(c, 1);
    dp_case_dir_not_empty(c);
    dp_case_mark_dir_not_empty(c, 0);
    dp_case_mark_dir_not_empty(c, 1);
    if (memfs) {
        dp_case_mark_dir_unlistable(c);
    }
    dp_case_posix_delete(c);
    dp_case_close_behind_disposition(c, peer, strcmp(module, "linux") != 0);
    dp_case_notify_dir(env, c, peer);

    dp_remove(c, DP_DIR, 1);
} /* dp_run */

static void
dp_passthrough_setup(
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
    snprintf(dir, dir_len, "%s/smb2_dp_XXXXXX", abs_scratch);
    free(abs_scratch);
    if (!mkdtemp(dir)) {
        fprintf(stderr, "mkdtemp(%s) failed: %s\n", dir, strerror(errno));
        exit(1);
    }

    rc = chimera_server_mount(env->server, "share", module, dir, NULL);
    if (rc == CHIMERA_VFS_ENOTSUP) {
        fprintf(stderr, "SKIP: %s backend needs a name_to_handle_at-capable "
                "scratch fs\n", module);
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
} /* dp_passthrough_setup */

int
main(
    int   argc,
    char *argv[])
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { 0 };
    struct smb2_conn    *c, *peer;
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
                fprintf(stderr, "usage: %s [-b memfs|linux|cairn]\n", argv[0]);
                return 2;
        } /* switch */
    }

    dp_memfs_dispatch  = vfs_memfs.dispatch;
    vfs_memfs.dispatch = dp_dispatch;

    if (strcmp(module, "memfs") == 0) {
        smb2_env_start_opts(&env, &opts);
    } else if (strcmp(module, "linux") == 0) {
        smb2_env_open_opts(&env, &opts);
        dp_passthrough_setup(&env, module, pt_dir, sizeof(pt_dir));
    } else if (strcmp(module, "cairn") == 0) {
#ifdef HAVE_CAIRN
        opts.cairn = 1;
        /* Its writes are slow, and nearly every round is overtaken. */
        dp_rounds = 15;
        smb2_env_open_opts(&env, &opts);
        if (chimera_server_mkfs(env.server, "cairn", "cairnfs", NULL) != 0 ||
            chimera_server_mount(env.server, "share", "cairn", "cairnfs",
                                 NULL) != 0) {
            fprintf(stderr, "cannot make and mount a cairn filesystem\n");
            smb2c_exit(1);
        }
        chimera_server_create_share(env.server, "share", "share", 0);
        chimera_server_share_set_anonymous_access(env.server, "share");
#else  /* ifdef HAVE_CAIRN */
        printf("# skipped: cairn is not built\n");
        return 77;
#endif /* ifdef HAVE_CAIRN */
    } else {
        fprintf(stderr, "unknown backend %s\n", module);
        return 2;
    }

    printf("# backend=%s\n", module);

    c = smb2_conn_open(&env);
    smb2_handshake(c);
    peer = smb2_conn_open(&env);
    smb2_handshake(peer);

    dp_run(&env, c, peer, module);

    smb2_env_stop(&env);

    if (pt_dir[0] && chimera_test_remove_tree(pt_dir) != 0) {
        fprintf(stderr, "warning: failed to remove %s\n", pt_dir);
    }

    if (failures) {
        printf("# %d check(s) FAILED\n", failures);
        return 1;
    }
    printf("# all checks passed\n");
    return 0;
} /* main */
