/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * A client that disconnects while an SMB Direct request is in flight must not
 * take the server down.  libevpl aborts on an RDMA call against a disconnected
 * bind, and the server reaches such a call after an asynchronous step.
 *
 * Mode "read" holds an RDMA READ at the backend; its data goes out by RDMA
 * Write once the VFS read completes.  Mode "write" sends a FLUSH and an
 * RDMA WRITE in one compound and holds the FLUSH's commit at the
 * backend; the WRITE starts, and RDMA Reads its data, only once the FLUSH
 * completes.  (A CREATE cannot be the first request: it fails itself on a
 * gone connection, and a related WRITE then never starts.)  The write mode
 * does NOT reach the guards in chimera_smb_write or chimera_smb_read:
 * chimera_smb_compound_advance finishes a request whose connection generation
 * changed without running it, and the disconnect callback has already freed
 * the connection and bumped the generation.  So the WRITE stops at that
 * check and completes with STATUS_CONNECTION_DISCONNECTED, before its FileId
 * is looked up and before any RDMA call.  The mode pins the part that is
 * reachable: a compound whose connection went away mid-flight completes,
 * releases its RDMA buffers and leaves the server serving.
 *
 * The guards are reached by the modes "write_guard" and "read_guard", which
 * do not drop the client.  They hold the FLUSH ahead of an RDMA WRITE (or
 * RDMA READ) as above, with a second FLUSH behind it, and flag the held
 * compound's connection disconnecting on the server thread just before the
 * FLUSH is released.  The opens still resolve, so the request reaches its
 * guard, which must end it before it issues any RDMA call or backend I/O.
 * The second FLUSH reaches the backend only after the guarded request has
 * completed, and the probe then checks that no WRITE (or READ) got there
 * first.  Without the guard the request starts its backend I/O and the probe
 * fails.
 *
 * In the modes "read" and "write" the probe closes the client's connection,
 * waits until the server thread has begun its disconnect callback for that
 * connection, then releases the held request.  The release is a doorbell on
 * that same server thread, so the request resumes only after the callback has
 * returned.  The probe then waits, bounded, for the released request to
 * complete at the backend.  The server must drop the request and keep serving
 * a new connection.  The in-process datagram transport stands in for RDMA, as
 * in the SMB Direct probe.
 */

#include <stdatomic.h>
#include "smb2_mbt_common.h"
#include "smb2_direct_disconnect_server.h"
#include "vfs/vfs.h"

extern struct chimera_vfs_module vfs_memfs;

#define FILE_SIZE       4096
#define CHANNEL_RDMA_V1 1

enum probe_mode {
    MODE_READ,
    MODE_WRITE,
    MODE_WRITE_GUARD,
    MODE_READ_GUARD,
};

static void                        (*memfs_dispatch)(
    struct chimera_vfs_request *,
    void *);
static struct chimera_vfs_request *held_read;
static void                       *held_private;
static struct evpl_doorbell        resume_read;
static atomic_int                  hold_armed;
static uint32_t                    hold_opcode;
static void                       *held_smb;
static atomic_int                  read_held;
static atomic_int                  released_done;
static void                        (*held_complete)(
    struct chimera_vfs_request *);
static atomic_int                  guard_mode;
static atomic_int                  backend_reads;
static atomic_int                  backend_writes;
static atomic_int                  tail_seen;
static atomic_int                  reads_at_tail;
static atomic_int                  writes_at_tail;
static int                         failures;

#define CHECK(cond, ...) do {                         \
            if (!(cond)) {                                   \
                fprintf(stderr, "FAIL: " __VA_ARGS__);        \
                fprintf(stderr, "\n");                       \
                failures++;                                  \
            } else {                                         \
                printf("ok   - " __VA_ARGS__);               \
                printf("\n");                                \
            }                                                \
} while (0)

/* The held request's completion: run the server's own, then say the released
 * request got through.  The probe waits on this, so a regression that strands
 * the released request fails it. */
static void
held_done(struct chimera_vfs_request *request)
{
    held_complete(request);
    atomic_store(&released_done, 1);
} /* held_done */

static void
resume_dispatch(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
    evpl_remove_doorbell(evpl, doorbell);
    if (atomic_load(&guard_mode)) {
        probe_server_mark_disconnecting(held_smb);
    }
    held_complete       = held_read->complete;
    held_read->complete = held_done;
    memfs_dispatch(held_read, held_private);
} /* resume_dispatch */

static void
hold_read_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    if (atomic_load(&hold_armed)) {
        if (request->opcode == CHIMERA_VFS_OP_READ) {
            atomic_fetch_add(&backend_reads, 1);
        } else if (request->opcode == CHIMERA_VFS_OP_WRITE) {
            atomic_fetch_add(&backend_writes, 1);
        } else if (request->opcode == CHIMERA_VFS_OP_COMMIT &&
                   atomic_load(&read_held)) {
            /* The compound's second FLUSH: everything ahead of it is done. */
            atomic_store(&reads_at_tail, atomic_load(&backend_reads));
            atomic_store(&writes_at_tail, atomic_load(&backend_writes));
            atomic_store(&tail_seen, 1);
        }
    }

    if (atomic_load(&hold_armed) &&
        request->opcode == hold_opcode && !atomic_load(&read_held)) {
        held_read    = request;
        held_smb     = request->proto_private_data;
        held_private = private_data;
        evpl_add_doorbell(request->thread->evpl, &resume_read, resume_dispatch);
        atomic_store(&read_held, 1);
        return;
    }
    memfs_dispatch(request, private_data);
} /* hold_read_dispatch */

/* Wait until the server thread has begun its disconnect callback for the
 * connection the held request belongs to: the loop sees conn->disconnecting,
 * which the callback sets first, or the generation once the callback has
 * freed the conn (recycling comes later, if at all).  That is enough, because
 * the release is a doorbell on the same server thread, so it runs only after
 * the callback has returned.  Without this wait the release could outrun the
 * server noticing the drop, and the probe would pass without reaching the
 * guarded path. */
static void
wait_server_saw_disconnect(struct smb2_env *env)
{
    void    *conn;
    uint64_t gen;
    uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;

    probe_server_conn_of(held_smb, &conn, &gen);
    while (!probe_server_saw_disconnect(conn, gen)) {
        smb2_pump(env);
        if (smb2c_now_ms() >= deadline) {
            fprintf(stderr, "the server did not observe the disconnect\n");
            smb2c_exit(1);
        }
    }
} /* wait_server_saw_disconnect */

/* Pump the client side until the released request has completed at the
 * backend.  Bounded: a request that never resumes fails the probe. */
static void
wait_released_done(struct smb2_env *env)
{
    uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;

    while (!atomic_load(&released_done)) {
        smb2_pump(env);
        if (smb2c_now_ms() >= deadline) {
            fprintf(stderr, "the released request did not complete\n");
            smb2c_exit(1);
        }
    }
} /* wait_released_done */

/* Post an RDMA READ of FILE_SIZE bytes through one descriptor; the caller
 * decides when to wait for the reply. */
static void
post_rdma_read(
    struct smb2_conn  *c,
    const uint8_t      fid[16],
    struct evpl_iovec *buf)
{
    int      b    = smb2c_begin(c, SMB2_READ, 0);
    uint8_t *body = c->sbuf + b;
    uint32_t token;
    uint64_t addr;

    if (evpl_iovec_alloc(c->env->evpl, FILE_SIZE, 4096, 1, 0, buf) != 1) {
        fprintf(stderr, "could not allocate the RDMA buffer\n");
        smb2c_exit(1);
    }
    evpl_rdma_get_address(c->env->evpl, c->bind, buf, &token, &addr);

    p16(body, 0, 49);
    p32(body, 4, FILE_SIZE);
    memcpy(body + 16, fid, 16);
    p32(body, 36, CHANNEL_RDMA_V1);
    p32(body, 40, FILE_SIZE);
    p16(body, 44, SMB2_HDR_SIZE + 48);
    p16(body, 46, 16);
    p64(body + 48, 0, addr);
    p32(body + 48, 8, token);
    p32(body + 48, 12, FILE_SIZE);
    smb2c_send(c, 48 + 16);
} /* post_rdma_read */

/* Fill a FLUSH request body for `fid`. */
static void
fill_flush(
    uint8_t      *body,
    const uint8_t fid[16])
{
    p16(body, 0, 24);                 /* StructureSize */
    memcpy(body + 8, fid, 16);        /* FileId */
} /* fill_flush */

/* Fill the header of one request of a compound the connection builds by hand:
 * the first request's header is made by smb2c_begin, the others are copied
 * from it. */
static void
fill_header(
    uint8_t          *h,
    const uint8_t    *first,
    struct smb2_conn *c,
    uint16_t          command,
    uint64_t          msg_id,
    uint32_t          next)
{
    memset(h, 0, SMB2_HDR_SIZE);
    memcpy(h, first, 4);              /* protocol id */
    p16(h, 4, SMB2_HDR_SIZE);
    p16(h, 6, 1);
    p16(h, 12, command);
    p16(h, 14, 256);
    p32(h, 20, next);                 /* NextCommand */
    p64(h, 24, msg_id);
    p32(h, 36, c->tree_id);
    p64(h, 40, c->session_id);
} /* fill_header */

/* Post, in ONE compound, a FLUSH of `fid`, then a request that moves
 * FILE_SIZE bytes by RDMA through `buf`, an RDMA WRITE of `data` (RDMA Read
 * from the client's buffer) or an RDMA READ, and then, when `tail` is set, a
 * second FLUSH.  The requests are unrelated and each names the FileId itself,
 * so none depends on what an earlier one resolved.  The connection must not
 * sign. */
static void
post_flush_rdma(
    struct smb2_conn  *c,
    const uint8_t      fid[16],
    int                write,
    int                tail,
    const uint8_t     *data,
    struct evpl_iovec *buf)
{
    const uint32_t flush_sz = SMB2_HDR_SIZE + 24;      /* a multiple of 8 */
    const uint32_t rdma_sz  = SMB2_HDR_SIZE + 48 + 16;
    uint8_t       *h1, *h2, *h3, *body;
    uint32_t       token;
    uint64_t       addr;
    uint32_t       total = flush_sz + rdma_sz + (tail ? flush_sz : 0);

    if (c->signing_on) {
        fprintf(stderr, "the compound builder does not sign\n");
        smb2c_exit(1);
    }

    smb2c_begin(c, SMB2_FLUSH, 0);
    h1 = c->sbuf + 4;
    fill_flush(h1 + SMB2_HDR_SIZE, fid);
    p32(h1, 20, flush_sz);            /* NextCommand */

    h2 = h1 + flush_sz;
    fill_header(h2, h1, c, write ? SMB2_WRITE : SMB2_READ, c->msg_id + 1,
                tail ? rdma_sz : 0);

    if (evpl_iovec_alloc(c->env->evpl, FILE_SIZE, 4096, 1, 0, buf) != 1) {
        fprintf(stderr, "could not allocate the RDMA buffer\n");
        smb2c_exit(1);
    }
    if (write) {
        memcpy(buf->data, data, FILE_SIZE);
    }
    evpl_rdma_get_address(c->env->evpl, c->bind, buf, &token, &addr);

    body = h2 + SMB2_HDR_SIZE;
    p16(body, 0, 49);
    if (write) {
        p64(body, 8, 0);              /* Offset */
        memcpy(body + 16, fid, 16);   /* FileId */
        p32(body, 32, CHANNEL_RDMA_V1);
        p32(body, 36, FILE_SIZE);     /* RemainingBytes */
        p16(body, 40, SMB2_HDR_SIZE + 48);
        p16(body, 42, 16);
    } else {
        p32(body, 4, FILE_SIZE);      /* Length */
        memcpy(body + 16, fid, 16);   /* FileId */
        p32(body, 36, CHANNEL_RDMA_V1);
        p32(body, 40, FILE_SIZE);     /* RemainingBytes */
        p16(body, 44, SMB2_HDR_SIZE + 48);
        p16(body, 46, 16);
    }
    p64(body + 48, 0, addr);
    p32(body + 48, 8, token);
    p32(body + 48, 12, FILE_SIZE);

    if (tail) {
        h3 = h2 + rdma_sz;
        fill_header(h3, h1, c, SMB2_FLUSH, c->msg_id + 2, 0);
        fill_flush(h3 + SMB2_HDR_SIZE, fid);
    }

    smb2c_send(c, total - SMB2_HDR_SIZE);
    c->msg_id += tail ? 2 : 1;        /* the later requests used the next ids */
} /* post_flush_rdma */

int
main(
    int   argc,
    char *argv[])
{
    const char            *name = argc > 1 ? argv[1] : "read";
    enum probe_mode        mode = MODE_READ;
    int                    guard, write_mode;
    struct smb2_env        env;
    struct smb2_env_opts   opts = { 0 };
    struct smb2_conn      *c, *c2;
    struct smb2_create_out co, co2;
    struct evpl_iovec      buf;
    uint8_t                data[FILE_SIZE], other[FILE_SIZE], out[FILE_SIZE];
    uint32_t               st, count = 0, length = 0;
    uint64_t               deadline;

    if (strcmp(name, "write") == 0) {
        mode = MODE_WRITE;
    } else if (strcmp(name, "write_guard") == 0) {
        mode = MODE_WRITE_GUARD;
    } else if (strcmp(name, "read_guard") == 0) {
        mode = MODE_READ_GUARD;
    } else if (strcmp(name, "read") != 0) {
        fprintf(stderr, "unknown mode %s\n", name);
        smb2c_exit(2);
    }
    guard      = mode == MODE_WRITE_GUARD || mode == MODE_READ_GUARD;
    write_mode = mode == MODE_WRITE || mode == MODE_WRITE_GUARD;
    atomic_store(&guard_mode, guard);

    for (int i = 0; i < FILE_SIZE; i++) {
        data[i]  = (uint8_t) (i * 7 + 3);
        other[i] = (uint8_t) (i * 5 + 11);
    }

    memfs_dispatch     = vfs_memfs.dispatch;
    vfs_memfs.dispatch = hold_read_dispatch;

    opts.smb_direct = 1;
    smb2_env_open_opts(&env, &opts);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open_direct(&env, 8192);
    if (!c->direct_negotiated) {
        fprintf(stderr, "SMB Direct negotiate failed\n");
        smb2c_exit(1);
    }
    smb2_handshake(c);
    st = smb2_create(c, "gone.bin", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "create: 0x%08x", st);
    st = smb2_write(c, co.file_id, 0, data, FILE_SIZE, &count);
    CHECK(st == ST_SUCCESS && count == FILE_SIZE, "write: 0x%08x", st);

    hold_opcode = mode == MODE_READ ? CHIMERA_VFS_OP_READ : CHIMERA_VFS_OP_COMMIT;
    atomic_store(&hold_armed, 1);
    if (mode == MODE_READ) {
        post_rdma_read(c, co.file_id, &buf);
    } else {
        /* The guard modes write different bytes, so a WRITE that gets
         * through shows in the file the new connection reads back. */
        post_flush_rdma(c, co.file_id, write_mode, guard,
                        guard ? other : data, &buf);
    }
    deadline = smb2c_now_ms() + SMB2C_HANG_MS;
    while (!atomic_load(&read_held)) {
        smb2_pump(&env);
        if (c->reply_ready || smb2c_now_ms() >= deadline) {
            fprintf(stderr, "the %s did not reach the backend hold\n",
                    mode == MODE_READ ? "READ" : "FLUSH's commit");
            smb2c_exit(1);
        }
    }

    if (guard) {
        /* The client stays; the server thread flags its connection
         * disconnecting as it resumes the FLUSH.  Wait for the second FLUSH,
         * which follows the guarded request. */
        evpl_ring_doorbell(&resume_read);
        wait_released_done(&env);
        deadline = smb2c_now_ms() + SMB2C_HANG_MS;
        while (!atomic_load(&tail_seen)) {
            smb2_pump(&env);
            if (smb2c_now_ms() >= deadline) {
                fprintf(stderr, "the compound did not reach its second FLUSH\n");
                smb2c_exit(1);
            }
        }
        if (mode == MODE_WRITE_GUARD) {
            CHECK(atomic_load(&writes_at_tail) == 0,
                  "the WRITE did not reach the backend on a gone connection");
        } else {
            CHECK(atomic_load(&reads_at_tail) == 0,
                  "the READ did not reach the backend on a gone connection");
        }
        smb2_conn_disconnect(c);
    } else {
        /* The client leaves with the request still at the backend.  Release
         * it only once the server thread has begun the disconnect callback;
         * the release is a doorbell on that thread, so the request resumes
         * after the callback has returned. */
        smb2_conn_disconnect(c);
        wait_server_saw_disconnect(&env);
        evpl_ring_doorbell(&resume_read);
        wait_released_done(&env);
    }

    /* The server must still be up and serve a new SMB Direct connection. */
    c2 = smb2_conn_open_direct(&env, 8192);
    CHECK(c2->direct_negotiated, "a new connection negotiates after the drop");
    if (c2->direct_negotiated) {
        smb2_handshake(c2);
        st = smb2_create(c2, "gone.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &co2);
        CHECK(st == ST_SUCCESS, "open on the new connection: 0x%08x", st);
        st = smb2_read(c2, co2.file_id, 0, FILE_SIZE, out, &length);
        CHECK(st == ST_SUCCESS && length == FILE_SIZE &&
              memcmp(out, data, FILE_SIZE) == 0,
              "read on the new connection: 0x%08x", st);
        smb2_close(c2, co2.file_id);
    }

    evpl_iovec_release(env.evpl, &buf);
    smb2_env_stop(&env);
    vfs_memfs.dispatch = memfs_dispatch;
    if (!failures) {
        printf("SMB Direct disconnect probe (%s) passed\n", name);
    }
    return failures ? 1 : 0;
} /* main */
