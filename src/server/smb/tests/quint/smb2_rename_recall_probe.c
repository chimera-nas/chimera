/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * Renaming a directory scans its children for files another open holds and
 * refuses the rename (ACCESS_DENIED) while one stays open.  The scan pages
 * through the directory with VFS readdir; on a blocking backend each page is
 * staged in a fixed-size bounce buffer, so a large directory takes several
 * pages.  This probe holds each child open in turn and checks that the
 * rename is refused for every one of them, so a child that the scan never
 * sees -- one lost between two pages -- shows up as a rename that succeeds.
 *
 *   smb2_rename_recall_probe [-b memfs|linux|cairn] [-n children]
 */

#include <errno.h>

#include "smb2_mbt_common.h"
#include "common/getopt.h"
#include "vfs/sdk/vfs_error.h"

static int failures;

#define CHECK(cond, ...) do { \
            if (!(cond)) { \
                printf("FAIL: "); \
                printf(__VA_ARGS__); \
                printf("\n"); \
                failures++; \
            } \
} while (0)

#define RR_DIR   "rd"
#define RR_MOVED "rd_moved"
#define RR_MAX   4096

/* Names of the children in the order the backend lists the directory
 * (index = 0-based listing position), read back over QUERY_DIRECTORY
 * (FileNamesInformation), dots excluded. */
static char rr_order[RR_MAX][16];
static int  rr_norder;

static void
rr_list_order(struct smb2_conn *c)
{
    struct smb2_create_out d;
    static uint8_t         buf[65536];
    uint32_t               st, len, off, next, nlen, i;
    uint8_t                flags = SMB2_RESTART_SCANS;

    st = smb2_create_opts(c, RR_DIR, MBT_FILE_OPEN, MBT_FILE_LIST_DIRECTORY |
                          MBT_FILE_READ_ATTRIBUTES, MBT_FILE_SHARE_RWD,
                          MBT_FILE_DIRECTORY_FILE, NULL, &d);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "open %s for listing: 0x%08x\n", RR_DIR, st);
        smb2c_exit(1);
    }

    rr_norder = 0;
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
            char name[16];

            next = g32(buf, (int) off);
            nlen = g32(buf, (int) off + 8) / 2;
            if (nlen >= sizeof(name)) {
                nlen = sizeof(name) - 1;
            }
            for (i = 0; i < nlen && off + 12 + i * 2 < len; i++) {
                name[i] = (char) buf[off + 12 + i * 2];
            }
            name[i] = '\0';
            if (strcmp(name, ".") && strcmp(name, "..") && rr_norder < RR_MAX) {
                snprintf(rr_order[rr_norder++], sizeof(rr_order[0]), "%s", name);
            }
            if (!next) {
                break;
            }
            off += next;
        }
    }
    smb2_close(c, d.file_id);
} /* rr_list_order */

static int
rr_order_index(const char *name)
{
    int i;

    for (i = 0; i < rr_norder; i++) {
        if (strcmp(rr_order[i], name) == 0) {
            return i;
        }
    }
    return -1;
} /* rr_order_index */

/* Close and check the status.  A close that failed silently would leave its
 * file open, and every later rename would then be refused because of it,
 * hiding a child the scan missed. */
static void
rr_close(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    const char       *what)
{
    uint32_t st = smb2_close(c, file_id);

    CHECK(st == ST_SUCCESS, "close %s: 0x%08x", what, st);
} /* rr_close */

static void
rr_run(
    struct smb2_conn *c,
    struct smb2_conn *peer,
    int               nchildren)
{
    struct smb2_create_out d, f, child;
    char                   path[64];
    uint32_t               st;
    int                    i, allowed = 0;

    st = smb2_create_opts(c, RR_DIR, MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &d);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "create %s: 0x%08x\n", RR_DIR, st);
        smb2c_exit(1);
    }
    rr_close(c, d.file_id, RR_DIR);

    for (i = 0; i < nchildren; i++) {
        snprintf(path, sizeof(path), RR_DIR "\\f%04d", i);
        st = smb2_create(c, path, MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &f);
        if (st != ST_SUCCESS) {
            fprintf(stderr, "create %s: 0x%08x\n", path, st);
            smb2c_exit(1);
        }
        rr_close(c, f.file_id, path);
    }

    rr_list_order(c);
    printf("# %d children listed (expected %d)\n", rr_norder, nchildren);
    CHECK(rr_norder == nchildren, "listing returned %d of %d children",
          rr_norder, nchildren);

    for (i = 0; i < nchildren; i++) {
        snprintf(path, sizeof(path), RR_DIR "\\f%04d", i);

        /* The peer holds the child open: no lease, so nothing it could
         * give up on a break -- the rename must be refused. */
        st = smb2_create(peer, path, MBT_FILE_OPEN, MBT_FILE_READ_DATA,
                         MBT_FILE_SHARE_RWD, NULL, &child);
        if (st != ST_SUCCESS) {
            fprintf(stderr, "peer open %s: 0x%08x\n", path, st);
            smb2c_exit(1);
        }

        st = smb2_create_opts(c, RR_DIR, MBT_FILE_OPEN,
                              MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                              MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE,
                              NULL, &d);
        if (st != ST_SUCCESS) {
            fprintf(stderr, "open %s for rename: 0x%08x\n", RR_DIR, st);
            smb2c_exit(1);
        }

        st = smb2_rename(c, d.file_id, RR_MOVED, 0);

        if (st == ST_SUCCESS) {
            allowed++;
            printf("# rename allowed with f%04d open (listing index %d)\n",
                   i, rr_order_index(path + strlen(RR_DIR) + 1));
            CHECK(0, "rename of %s succeeded while f%04d was open", RR_DIR, i);
            /* Put the directory back, now that nothing inside is open. */
            rr_close(peer, child.file_id, path);
            st = smb2_rename(c, d.file_id, RR_DIR, 0);
            if (st != ST_SUCCESS) {
                fprintf(stderr, "rename back: 0x%08x\n", st);
                smb2c_exit(1);
            }
            rr_close(c, d.file_id, RR_DIR);
            continue;
        }
        CHECK(st == ST_ACCESS_DENIED,
              "rename of %s with f%04d open: 0x%08x, expected ACCESS_DENIED",
              RR_DIR, i, st);
        rr_close(c, d.file_id, RR_DIR);
        rr_close(peer, child.file_id, path);
    }

    /* With nothing inside open, the same rename must go through.  Without
     * this, a server that refused every rename of a directory this size
     * would pass the loop above. */
    st = smb2_create_opts(c, RR_DIR, MBT_FILE_OPEN,
                          MBT_DELETE | MBT_FILE_READ_ATTRIBUTES,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE,
                          NULL, &d);
    if (st != ST_SUCCESS) {
        fprintf(stderr, "open %s for the last rename: 0x%08x\n", RR_DIR, st);
        smb2c_exit(1);
    }
    st = smb2_rename(c, d.file_id, RR_MOVED, 0);
    CHECK(st == ST_SUCCESS, "rename of %s with nothing open: 0x%08x",
          RR_DIR, st);
    rr_close(c, d.file_id, st == ST_SUCCESS ? RR_MOVED : RR_DIR);

    printf("# %d of %d renames allowed with a child open\n", allowed,
           nchildren);
} /* rr_run */

static void
rr_passthrough_setup(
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
    snprintf(dir, dir_len, "%s/smb2_rr_XXXXXX", abs_scratch);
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
} /* rr_passthrough_setup */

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
    int                  nchildren   = 300;
    int                  opt;

    setvbuf(stdout, NULL, _IONBF, 0);

    while ((opt = getopt(argc, argv, "b:n:")) != -1) {
        switch (opt) {
            case 'b':
                module = optarg;
                break;
            case 'n':
                nchildren = atoi(optarg);
                break;
            default:
                fprintf(stderr, "usage: %s [-b memfs|linux|cairn] [-n N]\n",
                        argv[0]);
                return 2;
        } /* switch */
    }
    if (nchildren < 1 || nchildren > RR_MAX) {
        fprintf(stderr, "-n must be 1..%d\n", RR_MAX);
        return 2;
    }

    if (strcmp(module, "memfs") == 0) {
        smb2_env_start_opts(&env, &opts);
    } else if (strcmp(module, "linux") == 0) {
        smb2_env_open_opts(&env, &opts);
        rr_passthrough_setup(&env, module, pt_dir, sizeof(pt_dir));
    } else if (strcmp(module, "cairn") == 0) {
#ifdef HAVE_CAIRN
        opts.cairn = 1;
        smb2_env_open_opts(&env, &opts);
        if (chimera_server_mkfs(env.server, "cairn", "cairnfs", NULL) != 0 ||
            chimera_server_mount(env.server, "share", "cairn", "cairnfs",
                                 NULL) != 0) {
            fprintf(stderr, "cannot make and mount a cairn filesystem\n");
            smb2c_exit(1);
        }
        chimera_server_create_share(env.server, "share", "share", 0);
        /* The probe logs on as a null session, which a share refuses by default;
         * open this one as the harness opens its own. */
        chimera_server_share_set_anonymous_access(env.server, "share");
#else  /* ifdef HAVE_CAIRN */
        printf("# skipped: cairn is not built\n");
        return 77;
#endif /* ifdef HAVE_CAIRN */
    } else {
        fprintf(stderr, "unknown backend %s\n", module);
        return 2;
    }

    printf("# backend=%s children=%d\n", module, nchildren);

    c = smb2_conn_open(&env);
    smb2_handshake(c);
    peer = smb2_conn_open(&env);
    smb2_handshake(peer);

    rr_run(c, peer, nchildren);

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
