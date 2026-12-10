// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Inode-scoped remove (chimera_vfs_remove_at_match_fh): the unlink must only
 * take effect while the name STILL resolves to the caller-supplied child FH.
 * This guards an asynchronous delete-on-close against a file that was removed
 * and re-created with the SAME name by another opener in the meantime -- the
 * replacement must NOT be destroyed.
 *
 *     vfs_inode_scoped_remove_test [memfs|linux|io_uring|cairn|diskfs_io_uring]
 *
 * On the passthrough backends (linux, io_uring) the name is also replaced on
 * the host, behind the VFS and its caches, as a local process would: the
 * backend must check the name it is about to unlink, not what the VFS last
 * saw.  Exits 77 (ctest SKIP) when a passthrough backend cannot serve the
 * scratch directory (name_to_handle_at fails on overlayfs).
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

static void
remove_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    ctx->done   = 1;
} /* remove_cb */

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

/* Look up `name` under `dir`; return the status (and the FH in ctx->fh on OK). */
static enum chimera_vfs_error
do_lookup(
    struct test_ctx                *ctx,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *dir,
    const char                     *name)
{
    chimera_vfs_lookup(ctx->vfs_thread, cred, dir->fh, dir->fh_len,
                       name, strlen(name),
                       CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT, 0,
                       lookup_cb, ctx);
    wait_done(ctx);
    return ctx->status;
} /* do_lookup */

static enum chimera_vfs_error
do_remove(
    struct test_ctx                *ctx,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *dir,
    const char                     *name)
{
    chimera_vfs_remove_at(ctx->vfs_thread, cred, dir, name, strlen(name),
                          NULL, 0, 0, 0, 0, NULL, remove_cb, ctx);
    wait_done(ctx);
    return ctx->status;
} /* do_remove */

static enum chimera_vfs_error
do_remove_match(
    struct test_ctx                *ctx,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *dir,
    const char                     *name,
    const uint8_t                  *child_fh,
    uint32_t                        child_fh_len)
{
    chimera_vfs_remove_at_match_fh(ctx->vfs_thread, cred, dir, name, strlen(name),
                                   child_fh, child_fh_len, 0, 0, 0, NULL,
                                   remove_cb, ctx);
    wait_done(ctx);
    return ctx->status;
} /* do_remove_match */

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

#ifndef _WIN32
/* The inode a host path names, or 0 when it names nothing. */
static ino_t
host_ino(
    const char *dir,
    const char *name)
{
    char        path[PATH_MAX + 64];
    struct stat st;

    snprintf(path, sizeof(path), "%s/%s", dir, name);
    return stat(path, &st) == 0 ? st.st_ino : 0;
} /* host_ino */

/* The name is replaced on the host, behind the VFS: a remove scoped to the
 * file it named before must leave the replacement alone, even though the
 * VFS still caches the name as the old file. */
static void
test_host_replace(
    struct test_ctx                *ctx,
    const struct chimera_vfs_cred  *cred,
    struct chimera_vfs_open_handle *root_handle,
    const char                     *session_dir)
{
    struct chimera_vfs_open_handle *hb, *hc;
    uint8_t                         fhb[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fhb_len;
    char                            from[PATH_MAX + 64], to[PATH_MAX + 64];
    ino_t                           repl_ino;

    hb      = create_file(ctx, cred, root_handle, "bar");
    fhb_len = ctx->fh_len;
    memcpy(fhb, ctx->fh, fhb_len);
    hc = create_file(ctx, cred, root_handle, "baz");

    /* Cache "bar" as the file it names now. */
    assert(do_lookup(ctx, cred, root_handle, "bar") == CHIMERA_VFS_OK);
    assert(ctx->fh_len == fhb_len && memcmp(ctx->fh, fhb, fhb_len) == 0);

    repl_ino = host_ino(session_dir, "baz");
    assert(repl_ino != 0);
    snprintf(from, sizeof(from), "%s/baz", session_dir);
    snprintf(to, sizeof(to), "%s/bar", session_dir);
    assert(rename(from, to) == 0);
    assert(host_ino(session_dir, "bar") == repl_ino);

    assert(do_remove_match(ctx, cred, root_handle, "bar", fhb, fhb_len) ==
           CHIMERA_VFS_OK);
    if (host_ino(session_dir, "bar") != repl_ino) {
        fprintf(stderr, "  FAIL: the file that replaced \"bar\" on the host "
                "was removed\n");
        abort();
    }
    TEST_PASS("match_fh leaves a name replaced on the host intact");

    chimera_vfs_release(ctx->vfs_thread, hb);
    chimera_vfs_release(ctx->vfs_thread, hc);
    assert(unlink(to) == 0);
} /* test_host_replace */
#endif /* ifndef _WIN32 */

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
    uint8_t                         fh1[CHIMERA_VFS_FH_SIZE], fh2[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh1_len, fh2_len;
    struct chimera_vfs_open_handle *root_handle, *h1, *h2;

    chimera_log_init();
    chimera_vfs_cred_init_unix(&cred, 0, 0, 0, NULL);

    /* The passthrough backends serve a host directory, which must be on a
     * filesystem name_to_handle_at works on: the build tree, or the scratch
     * directory the test harness names. */
    scratch = getenv("CHIMERA_MBT_SCRATCH");
    if (!scratch || !*scratch) {
        scratch = scratch_path = chimera_test_absolute_path(".");
        assert(scratch != NULL);
    }
    snprintf(session_dir, sizeof(session_dir), "%s/vfs_isr_XXXXXX", scratch);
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

    if (spec.needs_mkfs) {
        chimera_vfs_mkfs(ctx.vfs_thread, NULL, spec.mount_module, "fs0", NULL,
                         mount_cb, &ctx);
        wait_done(&ctx);
        assert(ctx.status == CHIMERA_VFS_OK);
    }

    chimera_vfs_mount(ctx.vfs_thread, NULL, "/test", spec.mount_module,
                      spec.mount_path, NULL, mount_cb, &ctx);
    wait_done(&ctx);
    if (ctx.status == CHIMERA_VFS_ENOTSUP && spec.passthrough) {
        fprintf(stderr, "SKIP: %s cannot serve %s (ENOTSUP)\n", backend,
                session_dir);
        chimera_test_remove_tree(session_dir);
        /* _exit: skip the leak checker, this is a skip not a failure. */
        _exit(SKIP_RC);
    }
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

    fprintf(stderr, "backend %s\n", backend);

    /* Create "foo" -> inode #1, capture its FH, then unlink the name.  The
     * open handle keeps inode #1 alive, so its number is not reused. */
    h1      = create_file(&ctx, &cred, root_handle, "foo");
    fh1_len = ctx.fh_len;
    memcpy(fh1, ctx.fh, fh1_len);
    assert(do_remove(&ctx, &cred, root_handle, "foo") == CHIMERA_VFS_OK);

    /* Re-create "foo" -> inode #2 (same name, different object). */
    h2      = create_file(&ctx, &cred, root_handle, "foo");
    fh2_len = ctx.fh_len;
    memcpy(fh2, ctx.fh, fh2_len);
    assert(!(fh1_len == fh2_len && memcmp(fh1, fh2, fh1_len) == 0));
    TEST_PASS("recreate yields a distinct FH");

    /* Inode-scoped remove targeting the STALE inode #1 must be a no-op: the
     * name now resolves to inode #2, which must survive. */
    assert(do_remove_match(&ctx, &cred, root_handle, "foo", fh1, fh1_len) ==
           CHIMERA_VFS_OK);
    if (do_lookup(&ctx, &cred, root_handle, "foo") != CHIMERA_VFS_OK) {
        fprintf(stderr, "  FAIL: match_fh against a stale FH removed the "
                "recreated file\n");
        abort();
    }
    assert(ctx.fh_len == fh2_len && memcmp(ctx.fh, fh2, fh2_len) == 0);
    TEST_PASS("match_fh against a stale FH leaves the recreated file intact");

    /* Inode-scoped remove targeting the CURRENT inode #2 unlinks it. */
    assert(do_remove_match(&ctx, &cred, root_handle, "foo", fh2, fh2_len) ==
           CHIMERA_VFS_OK);
    assert(do_lookup(&ctx, &cred, root_handle, "foo") == CHIMERA_VFS_ENOENT);
    TEST_PASS("match_fh against the current FH unlinks the file");

#ifndef _WIN32
    if (spec.passthrough) {
        test_host_replace(&ctx, &cred, root_handle, session_dir);
    }
#endif /* ifndef _WIN32 */

    /* Release the open handles (both inodes are now unlinked) and tear the
     * module down so the allocator does not flag leaked references. */
    chimera_vfs_release(ctx.vfs_thread, h1);
    chimera_vfs_release(ctx.vfs_thread, h2);
    chimera_vfs_release(ctx.vfs_thread, root_handle);

    chimera_vfs_umount(ctx.vfs_thread, NULL, "/test", mount_cb, &ctx);
    wait_done(&ctx);
    assert(ctx.status == CHIMERA_VFS_OK);

    if (spec.needs_mkfs) {
        /* umount does not return until every handle on the mount has been
         * closed and released, so the removal below succeeds immediately.
         * The retry is kept as a backstop only. */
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
    }

    chimera_vfs_thread_destroy(ctx.vfs_thread);
    chimera_vfs_destroy(ctx.vfs);
    evpl_destroy(ctx.evpl);
    prometheus_metrics_destroy(metrics);

    chimera_test_remove_tree(session_dir);

    fprintf(stderr, "vfs_inode_scoped_remove_test: ALL PASS (%s)\n", backend);
    return 0;
} /* main */
