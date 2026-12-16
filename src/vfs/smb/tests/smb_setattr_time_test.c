// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * vfs_smb setattr time test.
 *
 * A setattr carries each time it sets as a value, or as one of two sentinels
 * in tv_nsec: CHIMERA_VFS_TIME_NOW, or CHIMERA_VFS_TIME_OMIT for "leave this
 * one alone".  The SMB server sends TIME_OMIT for the times a client left out
 * of a FileBasicInformation set, and for the change time of a setattr that is
 * not a change the client made.
 *
 * vfs_smb turns a setattr's times into one SET_INFO FileBasicInformation,
 * where 0 is the value that leaves a time alone.  This mounts an in-process
 * SMB server's memfs share through vfs_smb, sets one time with the three
 * others as TIME_OMIT, and reads the file's times back from the memfs share
 * itself: the three must not have been written.
 */

#include "common/logging.h"
#include "prometheus-c.h"
#include "server/server.h"
#include "common/test_users.h"
#include "vfs/sdk/chimera_vfs_sdk.h"
#include "vfs/vfs_procs.h"
#include "evpl/evpl.h"
#include "common/tcp_flavor.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */

#include "vfs/vfs.h"
#include "vfs/vfs_release.h"
#include "vfs/sdk/vfs_attrs.h"
#include "vfs/sdk/vfs_cred.h"

#define TIMES   (CHIMERA_VFS_ATTR_ATIME | CHIMERA_VFS_ATTR_MTIME | \
                 CHIMERA_VFS_ATTR_CTIME | CHIMERA_VFS_ATTR_BTIME)

/* 2001-09-09 01:46:40 UTC: the access time the test sets. */
#define SET_SEC 1000000000

struct test_ctx {
    int                             done;
    enum chimera_vfs_error          status;
    struct evpl                    *evpl;
    struct chimera_vfs_thread      *thread;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len;
    struct chimera_vfs_open_handle *handle;
    struct chimera_vfs_attrs        attr;
    int                             failures;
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
status_cb(
    struct chimera_vfs_thread *thread,
    enum chimera_vfs_error     status,
    void                      *private_data)
{
    struct test_ctx *ctx = private_data;

    (void) thread;
    ctx->status = status;
    ctx->done   = 1;
} /* status_cb */

/* Keeps the looked-up object's handle and whichever attributes came back. */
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
        ctx->attr   = *attr;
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
    ctx->done   = 1;
} /* openat_cb */

static void
setattr_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct test_ctx *ctx = private_data;

    ctx->status = error_code;
    ctx->done   = 1;
} /* setattr_cb */

static void
check(
    struct test_ctx *ctx,
    int              ok,
    const char      *what)
{
    if (ok) {
        fprintf(stderr, "  PASS: %s\n", what);
    } else {
        fprintf(stderr, "  FAIL: %s\n", what);
        ctx->failures++;
    }
} /* check */

/* The times of `name` as the memfs share holds them, read past the proxy. */
static int
backing_times(
    struct test_ctx               *ctx,
    const struct chimera_vfs_cred *root,
    const uint8_t                 *share_fh,
    uint32_t                       share_fh_len,
    const char                    *name,
    struct chimera_vfs_attrs      *out)
{
    chimera_vfs_lookup(ctx->thread, root, share_fh, share_fh_len, name,
                       strlen(name), CHIMERA_VFS_ATTR_FH | TIMES, 0,
                       lookup_cb, ctx);
    wait_done(ctx);
    if (ctx->status != CHIMERA_VFS_OK ||
        (ctx->attr.va_set_mask & TIMES) != TIMES) {
        fprintf(stderr, "backing lookup of %s failed: %d (mask 0x%llx)\n",
                name, ctx->status,
                (unsigned long long) ctx->attr.va_set_mask);
        return -1;
    }
    *out = ctx->attr;
    return 0;
} /* backing_times */

static int
same_time(
    const struct timespec *a,
    const struct timespec *b)
{
    return a->tv_sec == b->tv_sec && a->tv_nsec == b->tv_nsec;
} /* same_time */

int
main(
    int    argc,
    char **argv)
{
    struct chimera_server          *server;
    struct chimera_server_config   *config;
    struct prometheus_metrics      *metrics;
    struct chimera_vfs             *vfs;
    struct chimera_vfs_thread      *thread;
    struct evpl                    *evpl;
    struct test_ctx                 ctx;
    struct chimera_vfs_cred         root;
    struct chimera_vfs_open_handle *mnt = NULL, *file = NULL;
    struct chimera_vfs_attrs        sattr, before, after;
    uint8_t                         vroot_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        vroot_fh_len;
    uint8_t                         share_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        share_fh_len;
    int                             mounted = 0;
    int                             rc      = EXIT_FAILURE;

    (void) argc;
    (void) argv;

    ChimeraLogLevel = CHIMERA_LOG_INFO;
    evpl_set_log_fn(chimera_vlog, chimera_log_flush);

    metrics = prometheus_metrics_create(NULL, NULL, 0);

    config = chimera_server_config_init();
    chimera_server_config_set_tcp_flavor(config, CHIMERA_TCP_FLAVOR_INPROC);
    chimera_server_config_set_smb_enabled(config, 1);
    chimera_server_config_add_module(config, "smb", NULL, "");

    server = chimera_server_init(config, metrics);
    if (!server) {
        fprintf(stderr, "Failed to initialize server\n");
        return EXIT_FAILURE;
    }

    if (chimera_server_mkfs(server, "memfs", "fs0", NULL) != 0 ||
        chimera_server_mount(server, "share", "memfs", "fs0", NULL) != 0) {
        fprintf(stderr, "Failed to set up the memfs share\n");
        return EXIT_FAILURE;
    }

    chimera_server_start(server);
    chimera_test_add_server_users(server);
    chimera_server_create_share(server, "share", "share", 0);
    usleep(200000);

    vfs    = chimera_server_get_vfs(server);
    evpl   = evpl_create(NULL);
    thread = chimera_vfs_thread_init(evpl, vfs);

    memset(&ctx, 0, sizeof(ctx));
    ctx.evpl   = evpl;
    ctx.thread = thread;

    chimera_vfs_cred_init_unix(&root, 0, 0, 0, NULL);

    chimera_vfs_mount(thread, NULL, "/smbclient", "smb", "127.0.0.1:share",
                      "user=root,password=secret,domain=WORKGROUP",
                      status_cb, &ctx);
    wait_done(&ctx);
    if (ctx.status != CHIMERA_VFS_OK) {
        fprintf(stderr, "SMB mount failed: vfs error %d\n", ctx.status);
        goto out;
    }
    mounted = 1;

    chimera_vfs_get_root_fh(vfs, vroot_fh, &vroot_fh_len);

    /* The memfs share itself, to read the file's times past the proxy. */
    chimera_vfs_lookup(thread, &root, vroot_fh, vroot_fh_len, "share", 5,
                       CHIMERA_VFS_ATTR_FH, 0, lookup_cb, &ctx);
    wait_done(&ctx);
    if (ctx.status != CHIMERA_VFS_OK) {
        fprintf(stderr, "share root lookup failed: %d\n", ctx.status);
        goto out;
    }
    memcpy(share_fh, ctx.fh, ctx.fh_len);
    share_fh_len = ctx.fh_len;

    chimera_vfs_lookup(thread, &root, vroot_fh, vroot_fh_len, "smbclient", 9,
                       CHIMERA_VFS_ATTR_FH, 0, lookup_cb, &ctx);
    wait_done(&ctx);
    if (ctx.status != CHIMERA_VFS_OK) {
        fprintf(stderr, "mount root lookup failed: %d\n", ctx.status);
        goto out;
    }
    chimera_vfs_open_fh(thread, &root, ctx.fh, ctx.fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, openfh_cb, &ctx);
    wait_done(&ctx);
    if (ctx.status != CHIMERA_VFS_OK) {
        fprintf(stderr, "mount root open failed: %d\n", ctx.status);
        goto out;
    }
    mnt = ctx.handle;

    /* A file made through the proxy, and its times before the set. */
    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;
    chimera_vfs_open_at(thread, &root, mnt, "t", 1,
                        CHIMERA_VFS_OPEN_CREATE, &sattr,
                        CHIMERA_VFS_ATTR_FH, 0, 0, openat_cb, &ctx);
    wait_done(&ctx);
    if (ctx.status != CHIMERA_VFS_OK || !ctx.handle) {
        fprintf(stderr, "create through the proxy failed: %d\n", ctx.status);
        goto out;
    }
    file = ctx.handle;

    if (backing_times(&ctx, &root, share_fh, share_fh_len, "t", &before)) {
        goto out;
    }

    /* Set the access time; leave the three other times alone. */
    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask      = TIMES;
    sattr.va_atime.tv_sec  = SET_SEC;
    sattr.va_mtime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
    sattr.va_ctime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
    sattr.va_btime.tv_nsec = CHIMERA_VFS_TIME_OMIT;
    chimera_vfs_setattr(thread, &root, file, &sattr, 0, 0, setattr_cb, &ctx);
    wait_done(&ctx);
    check(&ctx, ctx.status == CHIMERA_VFS_OK,
          "setattr of one time through the proxy succeeds");

    if (backing_times(&ctx, &root, share_fh, share_fh_len, "t", &after)) {
        goto out;
    }

    check(&ctx, after.va_atime.tv_sec == SET_SEC,
          "the time that was set is stored");
    check(&ctx, same_time(&after.va_mtime, &before.va_mtime),
          "a modification time sent as TIME_OMIT is left alone");
    check(&ctx, same_time(&after.va_btime, &before.va_btime),
          "a creation time sent as TIME_OMIT is left alone");
    /* The far server may move the change time for the access-time set, but
     * it was not handed one to store. */
    check(&ctx, after.va_ctime.tv_sec >= before.va_ctime.tv_sec,
          "a change time sent as TIME_OMIT is not written as a time");

    rc = ctx.failures ? EXIT_FAILURE : EXIT_SUCCESS;
    fprintf(stderr, "SMB setattr time test %s\n", rc ? "FAILED" : "PASSED");

 out:
    if (file) {
        chimera_vfs_release(thread, file);
    }
    if (mnt) {
        chimera_vfs_release(thread, mnt);
    }
    if (mounted) {
        chimera_vfs_umount(thread, NULL, "/smbclient", status_cb, &ctx);
        wait_done(&ctx);
    }

    chimera_vfs_thread_destroy(thread);
    evpl_destroy(evpl);
    chimera_server_destroy(server);
    prometheus_metrics_destroy(metrics);

    return rc;
} /* main */
