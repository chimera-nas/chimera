// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * DEALLOCATE (hole punch) walk stack-depth regression.
 *
 * Every step of the punch walk (extent lookup, remove, re-insert of a trimmed
 * edge extent) completes synchronously when the b+tree is cache-resident.
 * Chained as tail calls, the walk recursed once per extent it removed, so
 * punching a heavily fragmented file overflowed the worker stack.  WRITE_SAME
 * borrows the same walk to clear its range before filling it, so it had the
 * same depth.  The files here have one extent per 4 KiB block (every other
 * block written), so a punch walks tens of thousands of extents.
 *
 * One punch is one transaction, and today a transaction carrying more than
 * ~22k extent removals cannot be committed (its redo header outgrows one I/O
 * buffer; see #1944), so a file here is kept below that.  At that size the
 * recursive walk still fits in an 8 MiB stack, so the tests run on a thread
 * with a STACK_BYTES stack.  In a Debug (ASan) build the recursive walk
 * overflows it; an optimized build may turn the chain into sibling calls and
 * survive, so the regression is caught by the Debug run.  The loop driver
 * stays shallow either way.
 *
 *   1. punch the whole of a fragmented file: every extent freed, size kept
 *   2. punch with sub-block edges: the slivers outside the hole survive
 *   3. WRITE_SAME (zero pattern) across a fragmented file: punch only
 *   4. WRITE_SAME (non-zero pattern) across a fragmented file: punch + fill
 *      (smaller: the fill writes every byte, and depth is already covered)
 *   5. many punches in flight on one thread at once (different files)
 *   6. clean and crash remount keep what 1-5 left behind
 */
#include <inttypes.h>
#include <time.h>
#include "diskfs_test_harness.h"
#include "common/thread.h"

#define BLOCK       4096ULL
#define MIB         (1024ULL * 1024)
#define FRAG_LEN    (160 * MIB) /* tests 1 and 3: 20480 one-block extents (depth) */
#define SMALL_LEN   (32 * MIB)  /* tests 2 and 4: 4096 extents (correctness) */
#define CONC_LEN    (16 * MIB)  /* test 5: 2048 extents each */
#define NCONC       8          /* test 5: concurrent punches, one per file */
#define STACK_BYTES (1 * MIB)   /* test thread stack: the Debug recursive walk needed more */
#define POOL_LOG    (512 * MIB) /* holds the punch of one FRAG_LEN file */
#define WS_BS       512U       /* WRITE_SAME application data block size */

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

/* Every byte of [off, off + len) must equal value (len <= BLOCK). */
static void
check_range(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *h,
    uint64_t                        off,
    uint64_t                        len,
    uint8_t                         value)
{
    uint8_t buf[BLOCK];

    assert(len <= sizeof(buf));
    assert(dh_read(dh, h, off, len, buf) == CHIMERA_VFS_OK);
    for (unsigned i = 0; i < len; i++) {
        if (buf[i] != value) {
            fprintf(stderr, "offset %" PRIu64 "+%u: got 0x%02x, want 0x%02x\n",
                    off, i, buf[i], value);
            abort();
        }
    }
} /* check_range */

static void
check_block(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *h,
    uint64_t                        off,
    uint8_t                         value)
{
    check_range(dh, h, off, BLOCK, value);
} /* check_block */

static double
now_s(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double) ts.tv_sec + ts.tv_nsec / 1e9;
} /* now_s */

/* Write every other block of [0, len) with value: one extent per block. */
static void
make_fragmented(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *h,
    uint64_t                        len,
    uint8_t                         value)
{
    uint64_t off;

    for (off = 0; off < len; off += 2 * BLOCK) {
        assert(dh_write(dh, h, off, BLOCK, value) == CHIMERA_VFS_OK);
    }
    assert(attrs(dh, h).va_size == len - BLOCK);
} /* make_fragmented */

static struct chimera_vfs_open_handle *
create_fragmented(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *root,
    const char                     *name,
    uint64_t                        len,
    uint8_t                         value)
{
    struct chimera_vfs_open_handle *h;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fhlen;

    assert(dh_create(dh, root, name, fh, &fhlen, &h) == CHIMERA_VFS_OK);
    make_fragmented(dh, h, len, value);
    return h;
} /* create_fragmented */

/* ---- WRITE_SAME plumbing -------------------------------------------------- */

static void
write_same_cb(
    enum chimera_vfs_error    status,
    uint64_t                  count,
    uint32_t                  sync,
    struct chimera_vfs_attrs *pre,
    struct chimera_vfs_attrs *post,
    void                     *pd)
{
    struct dh *dh = pd;

    (void) sync;
    (void) pre;
    (void) post;
    dh->status   = status;
    dh->seek_off = count;      /* scratch: the byte count WRITE_SAME reports */
    dh->done     = 1;
} /* write_same_cb */

/* WRITE_SAME of block_count WS_BS-byte blocks at off, each holding pattern
 * (one byte, pattern_len bytes long) at reloff and zeros elsewhere. */
static enum chimera_vfs_error
dh_write_same(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *h,
    uint64_t                        off,
    uint64_t                        block_count,
    uint8_t                         pattern,
    uint32_t                        pattern_len,
    uint32_t                        reloff)
{
    uint8_t pat[WS_BS];

    assert(pattern_len + reloff <= WS_BS);
    memset(pat, pattern, sizeof(pat));
    chimera_vfs_write_same(dh->thread, &dh->cred, h, off, WS_BS, block_count,
                           pat, pattern_len, reloff, CHIMERA_VFS_WRITE_FILESYNC,
                           0, 0, write_same_cb, dh);
    dh_wait(dh);
    if (dh->status == CHIMERA_VFS_OK) {
        assert(dh->seek_off == block_count * WS_BS);
    }
    return dh->status;
} /* dh_write_same */

/* ---- concurrent punch plumbing ------------------------------------------- */

struct conc {
    int                    outstanding;
    int                    completed;
    enum chimera_vfs_error status[NCONC];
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
test_punch_whole(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *root)
{
    struct chimera_vfs_open_handle *h;
    uint64_t                        before, off;
    double                          t0;

    h = create_fragmented(dh, root, "whole", FRAG_LEN, 0xab);
    diskfs_test_await_reclaim(dh->vfs, dh->evpl, 30000);
    before = available(dh);

    t0 = now_s();
    assert(dh_allocate(dh, h, 0, FRAG_LEN, CHIMERA_VFS_ALLOCATE_DEALLOCATE) ==
           CHIMERA_VFS_OK);
    printf("punch whole: %" PRIu64 " extents in %.2fs\n",
           (uint64_t) (FRAG_LEN / (2 * BLOCK)), now_s() - t0);

    /* Size is kept; every written block now reads as a hole. */
    assert(attrs(dh, h).va_size == FRAG_LEN - BLOCK);
    for (off = 0; off < FRAG_LEN - BLOCK; off += 509 * BLOCK) {
        check_block(dh, h, off, 0);
    }
    check_block(dh, h, 0, 0);
    check_block(dh, h, FRAG_LEN - 2 * BLOCK, 0);
    diskfs_test_await_reclaim(dh->vfs, dh->evpl, 30000);
    assert(available(dh) >= before + FRAG_LEN / 2);
    check_fs(dh, "punch whole");

    /* The punched file is usable: rewrite part of it. */
    assert(dh_write(dh, h, BLOCK, BLOCK, 0x5a) == CHIMERA_VFS_OK);
    check_block(dh, h, BLOCK, 0x5a);
    check_block(dh, h, 0, 0);
    dh_release(dh, h);
} /* test_punch_whole */

static void
test_punch_edges(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *root)
{
    struct chimera_vfs_open_handle *h;
    uint64_t                        start = 100;
    uint64_t                        end   = SMALL_LEN - 2 * BLOCK + 3000;
    uint64_t                        off;

    /* The hole starts mid-way through the first written block and ends
     * mid-way through the last one: both edges are sub-block slivers of
     * written extents. */
    h = create_fragmented(dh, root, "edges", SMALL_LEN, 0xcd);
    assert(dh_allocate(dh, h, start, end - start, CHIMERA_VFS_ALLOCATE_DEALLOCATE) ==
           CHIMERA_VFS_OK);
    printf("punch edges: OK\n");

    assert(attrs(dh, h).va_size == SMALL_LEN - BLOCK);
    check_range(dh, h, 0, start, 0xcd);
    check_range(dh, h, start, BLOCK - start, 0);
    for (off = BLOCK; off < SMALL_LEN - 2 * BLOCK; off += 509 * BLOCK) {
        check_block(dh, h, off, 0);
    }
    check_range(dh, h, SMALL_LEN - 2 * BLOCK, 3000, 0);
    check_range(dh, h, end, BLOCK - 3000, 0xcd);
    check_fs(dh, "punch edges");
    dh_release(dh, h);
} /* test_punch_edges */

static void
test_write_same(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *root)
{
    struct chimera_vfs_open_handle *h;
    uint64_t                        nblk = FRAG_LEN / WS_BS;
    uint8_t                         buf[WS_BS];
    uint64_t                        off;
    double                          t0;

    /* Zero pattern: the punch alone realizes it. */
    h  = create_fragmented(dh, root, "ws_zero", FRAG_LEN, 0x77);
    t0 = now_s();
    assert(dh_write_same(dh, h, 0, nblk, 0, 0, 0) == CHIMERA_VFS_OK);
    printf("write_same zero: %" PRIu64 " extents in %.2fs\n",
           (uint64_t) (FRAG_LEN / (2 * BLOCK)), now_s() - t0);
    assert(attrs(dh, h).va_size == FRAG_LEN);
    for (off = 0; off < FRAG_LEN; off += 509 * BLOCK) {
        check_block(dh, h, off, 0);
    }
    check_block(dh, h, FRAG_LEN - BLOCK, 0);
    check_fs(dh, "write_same zero");
    dh_release(dh, h);

    /* Non-zero pattern: 16 bytes of 0xe1 at offset 32 of every 512-byte
     * block, over a range whose old extents are punched first. */
    nblk = SMALL_LEN / WS_BS;
    h    = create_fragmented(dh, root, "ws_pat", SMALL_LEN, 0x88);
    t0   = now_s();
    assert(dh_write_same(dh, h, 0, nblk, 0xe1, 16, 32) == CHIMERA_VFS_OK);
    printf("write_same pattern: %" PRIu64 " extents in %.2fs\n",
           (uint64_t) (SMALL_LEN / (2 * BLOCK)), now_s() - t0);
    assert(attrs(dh, h).va_size == SMALL_LEN);
    memset(buf, 0, sizeof(buf));
    memset(buf + 32, 0xe1, 16);
    for (off = 0; off < SMALL_LEN; off += 509 * BLOCK + WS_BS) {
        uint8_t got[WS_BS];

        off &= ~(uint64_t) (WS_BS - 1);
        assert(dh_read(dh, h, off, WS_BS, got) == CHIMERA_VFS_OK);
        if (memcmp(got, buf, WS_BS)) {
            fprintf(stderr, "write_same pattern mismatch at %" PRIu64 "\n", off);
            abort();
        }
    }
    check_fs(dh, "write_same pattern");
    dh_release(dh, h);
} /* test_write_same */

static void
test_concurrent(
    struct dh                      *dh,
    struct chimera_vfs_open_handle *root)
{
    struct chimera_vfs_open_handle *h[NCONC];
    struct conc                     c = { 0 };
    struct conc_op                  ops[NCONC];
    char                            name[32];
    int                             i;

    for (i = 0; i < NCONC; i++) {
        snprintf(name, sizeof(name), "conc%d", i);
        h[i] = create_fragmented(dh, root, name, CONC_LEN, 0x30 + i);
    }

    /* Issue them all before driving the event loop, so every walk is in
     * flight on this one thread together.  Odd files keep their first and
     * last written blocks. */
    for (i = 0; i < NCONC; i++) {
        uint64_t off = (i & 1) ? 2 * BLOCK : 0;
        uint64_t len = (i & 1) ? CONC_LEN - 6 * BLOCK : CONC_LEN;

        ops[i] = (struct conc_op) { .c = &c, .idx = i };
        c.outstanding++;
        chimera_vfs_allocate(dh->thread, &dh->cred, h[i], off, len,
                             CHIMERA_VFS_ALLOCATE_DEALLOCATE, 0, 0, conc_cb, &ops[i]);
    }
    while (c.outstanding > 0) {
        evpl_continue(dh->evpl);
    }

    assert(c.completed == NCONC);
    for (i = 0; i < NCONC; i++) {
        assert(c.status[i] == CHIMERA_VFS_OK);
        assert(attrs(dh, h[i]).va_size == CONC_LEN - BLOCK);
        check_block(dh, h[i], 0, (i & 1) ? 0x30 + i : 0);
        check_block(dh, h[i], 2 * BLOCK, 0);
        check_block(dh, h[i], CONC_LEN / 2, 0);
        check_block(dh, h[i], CONC_LEN - 2 * BLOCK, (i & 1) ? 0x30 + i : 0);
        dh_release(dh, h[i]);
    }
    check_fs(dh, "concurrent");
    printf("concurrent: %d punches OK\n", NCONC);
} /* test_concurrent */

static void
check_survivors(
    struct dh  *dh,
    const char *phase)
{
    struct chimera_vfs_open_handle *root, *h;

    root = dh_root_handle(dh);

    assert(dh_lookup(dh, root->fh, root->fh_len, "whole") == CHIMERA_VFS_OK);
    h = dh_open_handle(dh, dh->fh, dh->fh_len);
    assert(h);
    assert(attrs(dh, h).va_size == FRAG_LEN - BLOCK);
    check_block(dh, h, 0, 0);
    check_block(dh, h, BLOCK, 0x5a);
    check_block(dh, h, FRAG_LEN - 2 * BLOCK, 0);
    dh_release(dh, h);

    assert(dh_lookup(dh, root->fh, root->fh_len, "edges") == CHIMERA_VFS_OK);
    h = dh_open_handle(dh, dh->fh, dh->fh_len);
    assert(h);
    check_range(dh, h, 0, 100, 0xcd);
    check_range(dh, h, 100, BLOCK - 100, 0);
    check_block(dh, h, SMALL_LEN / 2, 0);
    dh_release(dh, h);

    assert(dh_lookup(dh, root->fh, root->fh_len, "ws_pat") == CHIMERA_VFS_OK);
    h = dh_open_handle(dh, dh->fh, dh->fh_len);
    assert(h);
    assert(attrs(dh, h).va_size == SMALL_LEN);
    check_range(dh, h, 0, 32, 0);
    check_range(dh, h, 32, 16, 0xe1);
    check_range(dh, h, SMALL_LEN - WS_BS + 32, 16, 0xe1);
    dh_release(dh, h);

    assert(dh_lookup(dh, root->fh, root->fh_len, "conc1") == CHIMERA_VFS_OK);
    h = dh_open_handle(dh, dh->fh, dh->fh_len);
    assert(h);
    check_block(dh, h, 0, 0x31);
    check_block(dh, h, 2 * BLOCK, 0);
    dh_release(dh, h);

    dh_release(dh, root);
    check_fs(dh, phase);
    printf("%s: punches intact\n", phase);
} /* check_survivors */

static void *
run_tests(void *arg)
{
    struct dh                       dh;
    struct chimera_vfs_open_handle *root;

    (void) arg;

    /* 2 x 1 GiB (sparse). */
    dh_init(&dh, 2, 1024 * MIB, POOL_LOG, 16384);
    root = dh_root_handle(&dh);

    test_punch_whole(&dh, root);
    test_punch_edges(&dh, root);
    test_write_same(&dh, root);
    test_concurrent(&dh, root);
    dh_release(&dh, root);

    dh_remount_clean(&dh);
    check_survivors(&dh, "clean remount");
    dh_remount_crash(&dh);
    check_survivors(&dh, "crash remount");
    dh_fini(&dh);
    return NULL;
} /* run_tests */

int
main(
    int    argc,
    char **argv)
{
    evpl_native_thread_attr_t attr;
    evpl_native_thread_t      tid;

    (void) argc;
    (void) argv;
    setvbuf(stdout, NULL, _IONBF, 0);

    assert(evpl_native_thread_attr_init(&attr) == 0);
    assert(evpl_native_thread_attr_setstacksize(&attr, STACK_BYTES) == 0);
    assert(evpl_native_thread_create(&tid, &attr, run_tests, NULL) == 0);
    assert(evpl_native_thread_join(tid, NULL) == 0);
    evpl_native_thread_attr_destroy(&attr);

    puts("PASS");
    return 0;
} /* main */
