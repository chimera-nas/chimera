// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * ALLOCATE walk stack-depth regression (issue #1913).
 *
 * Every step of the ALLOCATE walk (gap lookup, chunk reservation, extent
 * record) completes synchronously when the b+tree and space map are
 * cache-resident.  Chained as tail calls, the walk recursed once per chunk and
 * once per already-backed extent it skipped, so one fallocate of "all free
 * space" on a large pool overflowed the worker stack.  The pool here caps a
 * chunk at one 4 KiB block (allocate_max_extent), so modest sizes produce
 * thousands of chunks -- far deeper than the stack allows if the walk recursed.
 *
 *   1. one long run of chunks in a single gap
 *   2. a file of alternating written blocks and holes: one gap per block, and
 *      one skipped extent per block (the floor_cb "already backed" path)
 *   3. many ALLOCATEs in flight on one thread at once (different files, and
 *      overlapping ranges of one file): none may be lost or cross-wired
 *   4. ENOSPC after thousands of chunks: every extent and charge rolls back.
 *      On its own pool, first filled in pieces until LEFT is free, so the
 *      failing ALLOCATE runs out of space after ~8k chunks -- well inside
 *      test 6's transaction bound, so the failure is a real ENOSPC
 *   5. clean and crash remount keep what 1-3 allocated
 *   6. an ALLOCATE whose transaction would outgrow the intent log fails with
 *      NOSPC and rolls back, instead of building a redo record that can never
 *      be placed (which wedged every later commit); the pool stays usable
 */
#include <inttypes.h>
#include <time.h>
#include "diskfs_test_harness.h"

#define BLOCK     4096ULL
#define MIB       (1024ULL * 1024)
/* Sized past the depth that overflowed the recursive walk (~19k steps on an
 * 8 MiB stack, ASan build), so tests 1, 2 and 4 each crash the old code. */
#define RUN_LEN   (128 * MIB)  /* test 1: 32768 single-block chunks */
#define FRAG_LEN  (160 * MIB)  /* test 2: 20480 written blocks + 20480 gaps */
#define POOL_LOG  (512 * MIB)  /* half of it must hold test 2's ~2 block attaches per gap */
#define NCONC     16           /* test 3: concurrent ALLOCATEs, one per file */
#define CONC_LEN  (2 * MIB)    /* test 3: 512 chunks each */
#define NSAME     4            /* test 3: overlapping ALLOCATEs on one file */
/* Test 4 sizes stay inside test 6's bound: a chunk that does not coalesce
 * costs up to ~4 block attaches once the extent tree is a few levels deep. */
#define LEFT      (32 * MIB)   /* test 4: free space left before the failing ALLOCATE */
#define PIECE     (16 * MIB)   /* test 4: the filler is allocated in pieces this size */
#define SMALL_LOG (4 * MIB)    /* test 6: minimum intent log (SM_INTENT_LOG_SIZE_MIN) */
#define BIG_FRAG  (16 * MIB)   /* test 6: 2048 gaps, ~2048 attaches > half the log */

struct attr_result {
    struct dh               *dh;
    struct chimera_vfs_attrs attr;
};

static void
attrs_cb(
    enum chimera_vfs_error    status,
    struct chimera_vfs_attrs *attr,
    void                     *pd)
{
    struct attr_result *result = pd;

    assert(status == CHIMERA_VFS_OK);
    result->attr     = *attr;
    result->dh->done = 1;
} /* attrs_cb */

static struct chimera_vfs_attrs
attrs(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *h)
{
    struct attr_result result = { .dh = dh };

    /* STATFS forces dispatch, so size is not answered from the attr cache. */
    chimera_vfs_getattr(dh->thread, &dh->cred, h,
                        CHIMERA_VFS_ATTR_SIZE | CHIMERA_VFS_ATTR_MASK_STATFS,
                        attrs_cb, &result);
    dh_wait(dh);
    return result.attr;
} /* attrs */

static void
check_fs(
    struct dh  *dh,
    const char *phase)
{
    char error[256];

    if (diskfs_test_check(dh->vfs, error, sizeof(error))) {
        fprintf(stderr, "%s: %s\n", phase, error);
        abort();
    }
} /* check_fs */

static uint64_t
available(struct dh *dh)
{
    struct diskfs_test_space sp;

    assert(diskfs_test_space(dh->vfs, &sp) == 0);
    return sp.available_bytes;
} /* available */

static void
check_block(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *h,
    uint64_t                        off,
    uint8_t                         value)
{
    uint8_t buf[BLOCK];

    assert(dh_read(dh, h, off, sizeof(buf), buf) == CHIMERA_VFS_OK);
    for (unsigned i = 0; i < sizeof(buf); i++) {
        if (buf[i] != value) {
            fprintf(stderr, "offset %" PRIu64 "+%u: got 0x%02x, want 0x%02x\n",
                    off, i, buf[i], value);
            abort();
        }
    }
} /* check_block */

static double
now_s(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double) ts.tv_sec + ts.tv_nsec / 1e9;
} /* now_s */

/* ---- concurrent ALLOCATE plumbing --------------------------------------- */

struct conc {
    struct dh             *dh;
    int                    outstanding;
    int                    completed;
    enum chimera_vfs_error status[NCONC + NSAME];
};

struct conc_op {
    struct conc *c;
    int          idx;
};

static void
conc_cb(
    enum chimera_vfs_error    status,
    struct chimera_vfs_attrs *pre,
    struct chimera_vfs_attrs *post,
    void                     *pd)
{
    struct conc_op *op = pd;

    (void) pre;
    (void) post;
    op->c->status[op->idx] = status;
    op->c->completed++;
    op->c->outstanding--;
} /* conc_cb */

/* ---- tests ---------------------------------------------------------------- */

static void
test_long_run(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *root)
{
    struct chimera_vfs_open_handle *h;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fhlen;
    uint64_t                        before;
    double                          t0;

    assert(dh_create(dh, root, "run", fh, &fhlen, &h) == CHIMERA_VFS_OK);
    before = available(dh);
    t0     = now_s();
    assert(dh_allocate(dh, h, 0, RUN_LEN, 0) == CHIMERA_VFS_OK);
    printf("long run: %" PRIu64 " chunks in %.2fs\n", (uint64_t) (RUN_LEN / BLOCK), now_s() - t0);

    assert(attrs(dh, h).va_size == RUN_LEN);
    assert(before - available(dh) >= RUN_LEN);
    check_block(dh, h, 0, 0);
    check_block(dh, h, RUN_LEN / 2, 0);
    check_block(dh, h, RUN_LEN - BLOCK, 0);
    /* Unwritten space is writable and reads back. */
    assert(dh_write(dh, h, RUN_LEN / 2, BLOCK, 0x11) == CHIMERA_VFS_OK);
    check_block(dh, h, RUN_LEN / 2, 0x11);
    check_block(dh, h, RUN_LEN / 2 + BLOCK, 0);
    /* Re-allocating an allocated range is a no-op on space. */
    before = available(dh);
    assert(dh_allocate(dh, h, 0, RUN_LEN, 0) == CHIMERA_VFS_OK);
    assert(available(dh) == before);
    check_fs(dh, "long run");
    dh_release(dh, h);
} /* test_long_run */

static void
test_fragmented(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *root)
{
    struct chimera_vfs_open_handle *h;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fhlen;
    uint64_t                        off;
    double                          t0;

    assert(dh_create(dh, root, "frag", fh, &fhlen, &h) == CHIMERA_VFS_OK);
    for (off = 0; off < FRAG_LEN; off += 2 * BLOCK) {
        assert(dh_write(dh, h, off, BLOCK, 0xab) == CHIMERA_VFS_OK);
    }
    assert(attrs(dh, h).va_size == FRAG_LEN - BLOCK);

    t0 = now_s();
    assert(dh_allocate(dh, h, 0, FRAG_LEN, 0) == CHIMERA_VFS_OK);
    printf("fragmented: %" PRIu64 " gaps in %.2fs\n", (uint64_t) (FRAG_LEN / (2 * BLOCK)),
           now_s() - t0);

    assert(attrs(dh, h).va_size == FRAG_LEN);
    for (off = 0; off < FRAG_LEN; off += 509 * BLOCK) {
        /* 509 is odd: samples both written blocks and filled gaps. */
        check_block(dh, h, off, (off / BLOCK) % 2 ? 0 : 0xab);
    }
    check_block(dh, h, FRAG_LEN - BLOCK, 0);
    check_block(dh, h, FRAG_LEN - 2 * BLOCK, 0xab);
    check_fs(dh, "fragmented");
    dh_release(dh, h);
} /* test_fragmented */

static void
test_concurrent(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *root)
{
    struct chimera_vfs_open_handle *h[NCONC], *same;
    struct conc                     c = { .dh = dh };
    struct conc_op                  ops[NCONC + NSAME];
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fhlen;
    char                            name[32];
    int                             i;

    for (i = 0; i < NCONC; i++) {
        snprintf(name, sizeof(name), "conc%d", i);
        assert(dh_create(dh, root, name, fh, &fhlen, &h[i]) == CHIMERA_VFS_OK);
    }
    assert(dh_create(dh, root, "same", fh, &fhlen, &same) == CHIMERA_VFS_OK);

    /* Issue them all before driving the event loop, so every walk is in
     * flight on this one thread together. */
    for (i = 0; i < NCONC; i++) {
        ops[i] = (struct conc_op) { .c = &c, .idx = i };
        c.outstanding++;
        chimera_vfs_allocate(dh->thread, &dh->cred, h[i], 0, CONC_LEN, 0, 0, 0,
                             conc_cb, &ops[i]);
    }
    for (i = 0; i < NSAME; i++) {
        ops[NCONC + i] = (struct conc_op) { .c = &c, .idx = NCONC + i };
        c.outstanding++;
        chimera_vfs_allocate(dh->thread, &dh->cred, same, i * (CONC_LEN / 2),
                             CONC_LEN, 0, 0, 0, conc_cb, &ops[NCONC + i]);
    }
    while (c.outstanding > 0) {
        evpl_continue(dh->evpl);
    }

    assert(c.completed == NCONC + NSAME);
    for (i = 0; i < NCONC + NSAME; i++) {
        assert(c.status[i] == CHIMERA_VFS_OK);
    }
    for (i = 0; i < NCONC; i++) {
        assert(attrs(dh, h[i]).va_size == CONC_LEN);
        check_block(dh, h[i], CONC_LEN - BLOCK, 0);
        dh_release(dh, h[i]);
    }
    assert(attrs(dh, same).va_size == (NSAME - 1) * (CONC_LEN / 2) + CONC_LEN);
    check_fs(dh, "concurrent");
    dh_release(dh, same);
    printf("concurrent: %d allocates OK\n", NCONC + NSAME);
} /* test_concurrent */

/* Free space as statfs reports it: what an ALLOCATE can actually use (the
 * space map's available_bytes also counts the internal reserve). */
static uint64_t
usable(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *h)
{
    return attrs(dh, h).va_fs_space_avail;
} /* usable */

static void
test_enospc_rollback(void)
{
    struct dh                       dh;
    struct chimera_vfs_open_handle *root, *h, *fill;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fhlen;
    uint64_t                        before, ask, off;
    double                          t0;

    dh_init_cfg(&dh, 2, 128 * MIB, 64 * MIB, 16384, "\"allocate_max_extent\":4096");
    root = dh_root_handle(&dh);

    assert(dh_create(&dh, root, "filler", fh, &fhlen, &fill) == CHIMERA_VFS_OK);
    for (off = 0; usable(&dh, fill) > LEFT + PIECE; off += PIECE) {
        assert(dh_allocate(&dh, fill, off, PIECE, 0) == CHIMERA_VFS_OK);
    }
    assert(dh_allocate(&dh, fill, off, (usable(&dh, fill) - LEFT) & ~(BLOCK - 1), 0) ==
           CHIMERA_VFS_OK);
    dh_release(&dh, fill);

    assert(dh_create(&dh, root, "nospc", fh, &fhlen, &h) == CHIMERA_VFS_OK);
    diskfs_test_await_reclaim(dh.vfs, dh.evpl, 30000);
    before = available(&dh);
    ask    = (usable(&dh, h) + 4 * MIB) & ~(BLOCK - 1);
    t0     = now_s();
    assert(dh_allocate(&dh, h, 0, ask, 0) == CHIMERA_VFS_ENOSPC);
    printf("enospc: %" PRIu64 "-chunk ALLOCATE failed in %.2fs\n",
           (uint64_t) (ask / BLOCK), now_s() - t0);
    assert(attrs(&dh, h).va_size == 0);
    assert(available(&dh) == before);
    check_fs(&dh, "enospc");
    /* The space the failed ALLOCATE charged and gave back is usable. */
    assert(dh_allocate(&dh, h, 0, LEFT / 2, 0) == CHIMERA_VFS_OK);
    check_block(&dh, h, LEFT / 2 - BLOCK, 0);
    check_fs(&dh, "enospc, after");
    dh_release(&dh, h);
    dh_release(&dh, root);
    dh_fini(&dh);
} /* test_enospc_rollback */

static void
check_survivors(
    struct dh  *dh,
    const char *phase)
{
    struct chimera_vfs_open_handle *root, *h;

    root = dh_root_handle(dh);
    assert(dh_lookup(dh, root->fh, root->fh_len, "run") == CHIMERA_VFS_OK);
    h = dh_open_handle(dh, dh->fh, dh->fh_len);
    assert(h);
    assert(attrs(dh, h).va_size == RUN_LEN);
    check_block(dh, h, RUN_LEN / 2, 0x11);
    check_block(dh, h, RUN_LEN - BLOCK, 0);
    dh_release(dh, h);

    assert(dh_lookup(dh, root->fh, root->fh_len, "frag") == CHIMERA_VFS_OK);
    h = dh_open_handle(dh, dh->fh, dh->fh_len);
    assert(h);
    assert(attrs(dh, h).va_size == FRAG_LEN);
    check_block(dh, h, 0, 0xab);
    check_block(dh, h, BLOCK, 0);
    dh_release(dh, h);

    assert(dh_lookup(dh, root->fh, root->fh_len, "same") == CHIMERA_VFS_OK);
    h = dh_open_handle(dh, dh->fh, dh->fh_len);
    assert(h);
    assert(attrs(dh, h).va_size == (NSAME - 1) * (CONC_LEN / 2) + CONC_LEN);
    dh_release(dh, h);

    dh_release(dh, root);
    check_fs(dh, phase);
    printf("%s: allocations intact\n", phase);
} /* check_survivors */

static void
test_txn_bound(void)
{
    struct dh                       dh;
    struct chimera_vfs_open_handle *root, *h, *h2;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fhlen;
    uint64_t                        off, before;

    dh_init(&dh, 2, 128 * MIB, SMALL_LOG, 16384);
    root = dh_root_handle(&dh);

    assert(dh_create(&dh, root, "wide", fh, &fhlen, &h) == CHIMERA_VFS_OK);
    for (off = 0; off < BIG_FRAG; off += 2 * BLOCK) {
        assert(dh_write(&dh, h, off, BLOCK, 0xcd) == CHIMERA_VFS_OK);
    }
    diskfs_test_await_reclaim(dh.vfs, dh.evpl, 30000);
    before = available(&dh);

    assert(dh_allocate(&dh, h, 0, BIG_FRAG, 0) == CHIMERA_VFS_ENOSPC);
    assert(attrs(&dh, h).va_size == BIG_FRAG - BLOCK);
    assert(available(&dh) == before);
    check_block(&dh, h, 0, 0xcd);
    check_block(&dh, h, BLOCK, 0);
    check_block(&dh, h, BIG_FRAG - 2 * BLOCK, 0xcd);
    check_fs(&dh, "txn bound");

    /* The pool is not wedged: later commits go through, and the same range
     * allocated in smaller pieces succeeds. */
    for (off = 0; off < BIG_FRAG; off += BIG_FRAG / 8) {
        assert(dh_allocate(&dh, h, off, BIG_FRAG / 8, 0) == CHIMERA_VFS_OK);
    }
    assert(attrs(&dh, h).va_size == BIG_FRAG);
    check_block(&dh, h, 0, 0xcd);
    check_block(&dh, h, BLOCK, 0);
    assert(dh_create(&dh, root, "after", fh, &fhlen, &h2) == CHIMERA_VFS_OK);
    assert(dh_write(&dh, h2, 0, BLOCK, 0x42) == CHIMERA_VFS_OK);
    check_block(&dh, h2, 0, 0x42);
    check_fs(&dh, "txn bound, after");
    dh_release(&dh, h2);
    dh_release(&dh, h);
    dh_release(&dh, root);

    dh_remount_crash(&dh);
    root = dh_root_handle(&dh);
    assert(dh_lookup(&dh, root->fh, root->fh_len, "wide") == CHIMERA_VFS_OK);
    h = dh_open_handle(&dh, dh.fh, dh.fh_len);
    assert(h);
    assert(attrs(&dh, h).va_size == BIG_FRAG);
    check_block(&dh, h, 0, 0xcd);
    dh_release(&dh, h);
    dh_release(&dh, root);
    check_fs(&dh, "txn bound, recovered");
    dh_fini(&dh);
    printf("txn bound: oversized ALLOCATE failed cleanly, pool usable\n");
} /* test_txn_bound */

int
main(
    int    argc,
    char **argv)
{
    struct dh                       dh;
    struct chimera_vfs_open_handle *root;

    (void) argc;
    (void) argv;
    setvbuf(stdout, NULL, _IONBF, 0);

    /* 2 x 1 GiB (sparse), one-block ALLOCATE chunks. */
    dh_init_cfg(&dh, 2, 1024 * MIB, POOL_LOG, 16384,
                "\"allocate_max_extent\":4096");
    root = dh_root_handle(&dh);

    test_long_run(&dh, root);
    test_fragmented(&dh, root);
    test_concurrent(&dh, root);
    dh_release(&dh, root);

    dh_remount_clean(&dh);
    check_survivors(&dh, "clean remount");
    dh_remount_crash(&dh);
    check_survivors(&dh, "crash remount");
    dh_fini(&dh);

    test_enospc_rollback();
    test_txn_bound();
    puts("PASS");
    return 0;
} /* main */
