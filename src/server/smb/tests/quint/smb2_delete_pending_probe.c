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
 *   smb2_delete_pending_probe [-b memfs|linux]
 */

#include <errno.h>

#include "smb2_mbt_common.h"
#include "common/getopt.h"
#include "vfs/sdk/vfs_error.h"

static int failures;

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
dp_wait_status(
    struct smb2_conn *c,
    const char       *path,
    uint32_t          want)
{
    uint64_t deadline = smb2c_now_ms() + 5000;
    uint32_t st;

    for (;;) {
        st = dp_name_status(c, path, 0);
        if (st == want || smb2c_now_ms() >= deadline) {
            return st;
        }
        smb2_pump(c->env);
    }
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

static void
dp_run(
    struct smb2_env  *env,
    struct smb2_conn *c,
    struct smb2_conn *peer,
    int               link_replaces)
{
    static const enum dp_how hows[] = { DP_ARM_CREATE, DP_ARM_SETINFO };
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
    if (link_replaces) {
        /* Where a hard link cannot replace an existing name, nothing that
         * goes through the server can take a delete-pending name over. */
        dp_case_name_taken_over(c);
        dp_case_name_taken_over_armed(c, 0);
        dp_case_name_taken_over_armed(c, 1);
    }
    dp_case_hardlink_rename(c, 0);
    dp_case_hardlink_rename(c, 1);
    dp_case_dir_not_empty(c);
    dp_case_posix_delete(c);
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
                fprintf(stderr, "usage: %s [-b memfs|linux]\n", argv[0]);
                return 2;
        } /* switch */
    }

    if (strcmp(module, "memfs") == 0) {
        smb2_env_start_opts(&env, &opts);
    } else if (strcmp(module, "linux") == 0) {
        smb2_env_open_opts(&env, &opts);
        dp_passthrough_setup(&env, module, pt_dir, sizeof(pt_dir));
    } else {
        fprintf(stderr, "unknown backend %s\n", module);
        return 2;
    }

    printf("# backend=%s\n", module);

    c = smb2_conn_open(&env);
    smb2_handshake(c);
    peer = smb2_conn_open(&env);
    smb2_handshake(peer);

    dp_run(&env, c, peer, strcmp(module, "memfs") == 0);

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
