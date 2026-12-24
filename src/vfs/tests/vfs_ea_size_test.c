// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The server's own "user.chimera." xattrs (the SMB object id and reparse data)
 * are not extended attributes a client set, so they must not count towards a
 * file's EA size: SMB refuses to turn a file that has EAs into a reparse point,
 * and reports the size in every EA-bearing info level.  A real user.* xattr
 * must still be counted.
 *
 *     vfs_ea_size_test [memfs|cairn|diskfs_io_uring]
 */

#include "common/test_host.h"
#include <stdio.h>
#include <stdlib.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#include <sys/stat.h>
#endif /* ifdef _WIN32 */
#include <fcntl.h>
#include <string.h>
#undef NDEBUG
#include <assert.h>

#include "evpl/evpl.h"
#include "vfs/vfs.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/sdk/vfs_attrs.h"
#include "vfs/sdk/vfs_cred.h"
#include "vfs/sdk/vfs_error.h"
#include "common/logging.h"
#include "prometheus-c.h"

#define TEST_PASS(name) fprintf(stderr, "  PASS: %s\n", name)

struct test_ctx {
    int                             done;
    enum chimera_vfs_error          status;
    struct chimera_vfs             *vfs;
    struct chimera_vfs_thread      *vfs_thread;
    struct evpl                    *evpl;
    struct chimera_vfs_open_handle *handle;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len;
    int                             ea_size_valid;
    uint64_t                        ea_size;
};

static void
wait_done(struct test_ctx *ctx)
{
    while (!ctx->done) {
        evpl_continue(ctx->evpl);
    }
    ctx->done = 0;
} /* wait_done */

static void
mount_cb(
    struct chimera_vfs_thread *thread,
    enum chimera_vfs_error     status,
    void                      *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = status;
    ctx->done   = 1;
} /* mount_cb */

static void
lookup_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    if (error_code == CHIMERA_VFS_OK) {
        memcpy(ctx->fh, attr->va_fh, attr->va_fh_len);
        ctx->fh_len = attr->va_fh_len;
    }
    ctx->done = 1;
} /* lookup_cb */

static void
openfh_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    ctx->handle = oh;
    ctx->done   = 1;
} /* openfh_cb */

static void
openat_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    struct chimera_vfs_attrs       *set_attr,
    struct chimera_vfs_attrs       *attr,
    struct chimera_vfs_attrs       *dir_pre,
    struct chimera_vfs_attrs       *dir_post,
    void                           *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    ctx->handle = oh;
    if (error_code == CHIMERA_VFS_OK) {
        memcpy(ctx->fh, oh->fh, oh->fh_len);
        ctx->fh_len = oh->fh_len;
    }
    ctx->done = 1;
} /* openat_cb */

/* Create `name` under `dir`; capture the new file's FH in ctx->fh and return
 * (and keep) the open handle. */
static struct chimera_vfs_open_handle *
create_file(
    struct test_ctx                *ctx,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *dir,
    const char                     *name)
{
    struct chimera_vfs_attrs sattr;

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;

    chimera_vfs_open_at(ctx->vfs_thread, cred, dir, name, strlen(name),
                        CHIMERA_VFS_OPEN_CREATE, &sattr, CHIMERA_VFS_ATTR_FH,
                        0, 0, openat_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
    return ctx->handle;
} /* create_file */

static struct chimera_vfs_open_handle *
open_fh(
    struct test_ctx               *ctx,
    const struct chimera_vfs_cred *cred,
    const uint8_t                 *fh,
    uint32_t                       fh_len)
{
    chimera_vfs_open_fh(ctx->vfs_thread, cred, fh, fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, openfh_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
    return ctx->handle;
} /* open_fh */

#define SKIP_RC        77
#define DEV_SIZE_BYTES (1024ULL * 1024ULL * 1024ULL) /* 1 GiB, sparse */

/* Per-backend wiring, as vfs_zerorange_test does it: module configs and the
 * mount module/path.  module_cfgs[] always ends with the memkv KV backend. */
struct backend_spec {
    int         ncfg;
    const char *mount_module;
    char        mount_path[PATH_MAX];
    /* CAP_MKFS backends need a named filesystem created before the mount
     * (and removed after the umount); mount_path is then the fs name. */
    int         needs_mkfs;
    int         passthrough;
};

static void
backend_configure(
    const char                    *backend,
    const char                    *session_dir,
    struct chimera_vfs_module_cfg *cfgs,
    struct backend_spec           *spec)
{
    char dev_path[PATH_MAX + 32];
    int  len;

    memset(spec, 0, sizeof(*spec));

    if (strcmp(backend, "memfs") == 0) {
        strncpy(cfgs[0].module_name, "memfs", sizeof(cfgs[0].module_name) - 1);
        spec->mount_module = "memfs";
        spec->needs_mkfs   = 1;
        snprintf(spec->mount_path, sizeof(spec->mount_path), "fs0");
    } else if (strcmp(backend, "linux") == 0 ||
               strcmp(backend, "io_uring") == 0) {
        strncpy(cfgs[0].module_name, backend, sizeof(cfgs[0].module_name) - 1);
        spec->mount_module = (strcmp(backend, "linux") == 0) ? "linux" : "io_uring";
        spec->passthrough  = 1;
        snprintf(spec->mount_path, sizeof(spec->mount_path), "%s", session_dir);
    } else if (strcmp(backend, "cairn") == 0) {
        strncpy(cfgs[0].module_name, "cairn", sizeof(cfgs[0].module_name) - 1);
        len = snprintf(cfgs[0].config_data, sizeof(cfgs[0].config_data),
                       "{\"initialize\":true,\"path\":\"%s\"}", session_dir);
        if (len < 0 || (size_t) len >= sizeof(cfgs[0].config_data)) {
            fprintf(stderr, "cairn config does not fit: %s\n", session_dir);
            exit(2);
        }
        spec->mount_module = "cairn";
        spec->needs_mkfs   = 1;
        snprintf(spec->mount_path, sizeof(spec->mount_path), "fs0");
    } else if (strcmp(backend, "diskfs_io_uring") == 0) {
        int fd, rc;

        snprintf(dev_path, sizeof(dev_path), "%s/device-0.img", session_dir);
        fd = open(dev_path, O_CREAT | O_TRUNC | O_RDWR, 0644);
        assert(fd >= 0);
        rc = ftruncate(fd, (off_t) DEV_SIZE_BYTES);
        assert(rc == 0);
        close(fd);

        /* A small (64 MiB) intent log: the default does not fit the first
         * allocation group of this 1 GiB scratch device. */
        len = snprintf(cfgs[0].config_data, sizeof(cfgs[0].config_data),
                       "{\"initialize\":true,\"unsafe_async\":true,"
                       "\"intent_log_size\":67108864,"
                       "\"devices\":[{\"type\":\"io_uring\",\"size\":1,\"path\":\"%s\"}]}",
                       dev_path);
        if (len < 0 || (size_t) len >= sizeof(cfgs[0].config_data)) {
            fprintf(stderr, "diskfs config does not fit: %s\n", dev_path);
            exit(2);
        }
        strncpy(cfgs[0].module_name, "diskfs", sizeof(cfgs[0].module_name) - 1);
        spec->mount_module = "diskfs";
        spec->needs_mkfs   = 1;
        snprintf(spec->mount_path, sizeof(spec->mount_path), "fs0");
    } else {
        fprintf(stderr, "unknown backend: %s\n", backend);
        exit(2);
    }

    strncpy(cfgs[1].module_name, "memkv", sizeof(cfgs[1].module_name) - 1);
    spec->ncfg = 2;
} /* backend_configure */
static void
getattr_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    if (error_code == CHIMERA_VFS_OK) {
        ctx->ea_size_valid = !!(attr->va_set_mask & CHIMERA_VFS_ATTR_EA_SIZE);
        ctx->ea_size       = attr->va_ea_size;
    }
    ctx->done = 1;
} /* getattr_cb */

static void
set_xattr_cb(
    enum chimera_vfs_error          error_code,
    const struct chimera_vfs_attrs *pre_attr,
    const struct chimera_vfs_attrs *post_attr,
    void                           *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    ctx->done   = 1;
} /* set_xattr_cb */

/* Set xattr `name` to `value` on the open `handle`. */
static enum chimera_vfs_error
do_set_xattr(
    struct test_ctx                *ctx,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *handle,
    const char                     *name,
    const char                     *value)
{
    chimera_vfs_set_xattr(ctx->vfs_thread, cred, handle,
                          CHIMERA_VFS_XATTR_EITHER, name, strlen(name),
                          value, strlen(value), set_xattr_cb, ctx);
    wait_done(ctx);
    return ctx->status;
} /* do_set_xattr */

/* The EA size the backend reports for the open `handle`. */
static uint64_t
get_ea_size(
    struct test_ctx                *ctx,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *handle)
{
    chimera_vfs_getattr(ctx->vfs_thread, cred, handle,
                        CHIMERA_VFS_ATTR_EA_SIZE, getattr_cb, ctx);
    wait_done(ctx);
    assert(ctx->status == CHIMERA_VFS_OK);
    assert(ctx->ea_size_valid);
    return ctx->ea_size;
} /* get_ea_size */

int
main(
    int    argc,
    char **argv)
{
    struct test_ctx                 ctx = { 0 };
    struct chimera_vfs_module_cfg   module_cfgs[2];
    struct backend_spec             spec;
    struct prometheus_metrics      *metrics;
    struct chimera_vfs_cred         cred;
    const char                     *backend = argc > 1 ? argv[1] : "memfs";
    const char                     *scratch;
    char                           *scratch_path = NULL;
    char                            session_dir[PATH_MAX];
    uint8_t                         root_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        root_fh_len;
    struct chimera_vfs_open_handle *root_handle, *file;

    chimera_log_init();
    chimera_vfs_cred_init_unix(&cred, 0, 0, 0, NULL);

    scratch = getenv("CHIMERA_MBT_SCRATCH");
    if (!scratch || !*scratch) {
        scratch = scratch_path = chimera_test_absolute_path(".");
        assert(scratch != NULL);
    }
    snprintf(session_dir, sizeof(session_dir), "%s/vfs_ea_size_XXXXXX", scratch);
    free(scratch_path);
    assert(mkdtemp(session_dir) != NULL);

    metrics = prometheus_metrics_create(NULL, NULL, 0);
    assert(metrics != NULL);

    memset(module_cfgs, 0, sizeof(module_cfgs));
    backend_configure(backend, session_dir, module_cfgs, &spec);

    ctx.evpl = evpl_create(NULL);
    assert(ctx.evpl != NULL);

    ctx.vfs = chimera_vfs_init(0, 0, module_cfgs, spec.ncfg, "memkv", 60, 1, 1, 0,
                               metrics);
    assert(ctx.vfs != NULL);

    ctx.vfs_thread = chimera_vfs_thread_init(ctx.evpl, ctx.vfs);
    assert(ctx.vfs_thread != NULL);

    chimera_vfs_mkfs(ctx.vfs_thread, NULL, spec.mount_module, "fs0", NULL,
                     mount_cb, &ctx);
    wait_done(&ctx);
    assert(ctx.status == CHIMERA_VFS_OK);

    chimera_vfs_mount(ctx.vfs_thread, NULL, "/test", spec.mount_module,
                      spec.mount_path, NULL, mount_cb, &ctx);
    wait_done(&ctx);
    assert(ctx.status == CHIMERA_VFS_OK);

    chimera_vfs_get_root_fh(ctx.vfs_thread->vfs, root_fh, &root_fh_len);
    chimera_vfs_lookup(ctx.vfs_thread, &cred, root_fh, root_fh_len, "test", 4,
                       CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT, 0,
                       lookup_cb, &ctx);
    wait_done(&ctx);
    assert(ctx.status == CHIMERA_VFS_OK);
    memcpy(root_fh, ctx.fh, ctx.fh_len);
    root_fh_len = ctx.fh_len;

    root_handle = open_fh(&ctx, &cred, root_fh, root_fh_len);
    file        = create_file(&ctx, &cred, root_handle, "f");

    fprintf(stderr, "backend %s\n", backend);

    assert(get_ea_size(&ctx, &cred, file) == 0);
    TEST_PASS("a new file has no EAs");

    assert(do_set_xattr(&ctx, &cred, file, "user.chimera.objectid", "0123456789abcdef") ==
           CHIMERA_VFS_OK);
    assert(do_set_xattr(&ctx, &cred, file, "user.chimera.reparse", "tag-and-data") ==
           CHIMERA_VFS_OK);
    assert(get_ea_size(&ctx, &cred, file) == 0);
    TEST_PASS("the server's own user.chimera. xattrs are not EAs");

    /* One EA "client" = 5 bytes: 4 + 6 (name) + 1 + 5 (value), plus the 4-byte
     * list overhead. */
    assert(do_set_xattr(&ctx, &cred, file, "user.client", "hello") == CHIMERA_VFS_OK);
    assert(get_ea_size(&ctx, &cred, file) == 4 + 6 + 1 + 5 + 4);
    TEST_PASS("a client user.* xattr is counted, the internal ones still are not");

    chimera_vfs_release(ctx.vfs_thread, file);
    chimera_vfs_release(ctx.vfs_thread, root_handle);

    chimera_vfs_umount(ctx.vfs_thread, NULL, "/test", mount_cb, &ctx);
    wait_done(&ctx);
    assert(ctx.status == CHIMERA_VFS_OK);

    /* umount does not return until every handle on the mount has been
     * released, so the removal succeeds at once; the retry is a backstop. */
    for (int i = 0; i < 50; i++) {
        chimera_vfs_rmfs(ctx.vfs_thread, NULL, spec.mount_module, "fs0",
                         mount_cb, &ctx);
        wait_done(&ctx);
        if (ctx.status != CHIMERA_VFS_EBUSY) {
            break;
        }
        usleep(100000);
    }
    assert(ctx.status == CHIMERA_VFS_OK);

    chimera_vfs_thread_destroy(ctx.vfs_thread);
    chimera_vfs_destroy(ctx.vfs);
    evpl_destroy(ctx.evpl);
    prometheus_metrics_destroy(metrics);
    chimera_test_remove_tree(session_dir);

    fprintf(stderr, "vfs_ea_size_test: ALL PASS (%s)\n", backend);
    return 0;
} /* main */
