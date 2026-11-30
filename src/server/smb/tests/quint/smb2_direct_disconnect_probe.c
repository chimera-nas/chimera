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
 * does NOT reach the RDMA Read guard in chimera_smb_write: the disconnect
 * callback closes the connection's opens, so the WRITE's FileId no longer
 * resolves and it ends with STATUS_FILE_CLOSED before any RDMA call.  The
 * guard matters only when the open outlives the connection, as with a second
 * channel bound to the session, which this harness cannot build.  The mode
 * pins the part that is reachable: a request that starts after the drop
 * completes, releases its RDMA buffers and leaves the server serving.
 *
 * Either way the probe closes the client's connection, waits until the server
 * has run its disconnect callback for that connection, then releases the held
 * request.  The server must drop the request and keep serving a new
 * connection.  The in-process datagram transport stands in for RDMA, as in
 * the SMB Direct probe.
 */

#include <stdatomic.h>
#include "smb2_mbt_common.h"
#include "smb2_direct_disconnect_server.h"
#include "vfs/vfs.h"

extern struct chimera_vfs_module vfs_memfs;

#define FILE_SIZE       4096
#define CHANNEL_RDMA_V1 1
#define SETTLE_MS       300

static void (*memfs_dispatch)(
    struct chimera_vfs_request *,
    void *);
static struct chimera_vfs_request *held_read;
static void                       *held_private;
static struct evpl_doorbell        resume_read;
static atomic_int                  hold_armed;
static uint32_t                    hold_opcode;
static void                       *held_smb;
static atomic_int                  read_held;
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

static void
resume_dispatch(
    struct evpl          *evpl,
    struct evpl_doorbell *doorbell)
{
    evpl_remove_doorbell(evpl, doorbell);
    memfs_dispatch(held_read, held_private);
} /* resume_dispatch */

static void
hold_read_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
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

/* Wait until the server thread has run its disconnect callback for the
 * connection the held request belongs to.  Without this the release could
 * outrun the server noticing the drop, and the probe would pass without
 * reaching the guarded path. */
/* Pump the client side while the server finishes the released request. */
static void
settle(struct smb2_env *env)
{
    uint64_t until = smb2c_now_ms() + SETTLE_MS;

    while (smb2c_now_ms() < until) {
        smb2_pump(env);
    }
} /* settle */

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
        exit(1);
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

/* Post, in ONE compound, a FLUSH of `fid` and a WRITE to the same file that
 * moves FILE_SIZE bytes of `data` by RDMA Read from the client's buffer.  The
 * two are unrelated requests naming the FileId themselves: only a CREATE
 * leaves a FileId for a related request to inherit.  The connection must not
 * sign. */
static void
post_flush_rdma_write(
    struct smb2_conn  *c,
    const uint8_t      fid[16],
    const uint8_t     *data,
    struct evpl_iovec *buf)
{
    uint8_t *h1, *h2, *body;
    uint32_t token;
    uint64_t addr;
    int      next, total;

    if (c->signing_on) {
        fprintf(stderr, "the compound builder does not sign\n");
        exit(1);
    }

    smb2c_begin(c, SMB2_FLUSH, 0);
    h1   = c->sbuf + 4;
    body = h1 + SMB2_HDR_SIZE;
    p16(body, 0, 24);                 /* StructureSize */
    memcpy(body + 8, fid, 16);        /* FileId */
    next  = (SMB2_HDR_SIZE + 24 + 7) & ~7;
    total = next + SMB2_HDR_SIZE + 48 + 16;
    p32(h1, 20, next);                /* NextCommand */

    h2 = h1 + next;
    memset(h2, 0, SMB2_HDR_SIZE + 48 + 16);
    memcpy(h2, h1, 4);                /* protocol id */
    p16(h2, 4, SMB2_HDR_SIZE);
    p16(h2, 6, 1);
    p16(h2, 12, SMB2_WRITE);
    p16(h2, 14, 256);
    p64(h2, 24, c->msg_id + 1);
    p32(h2, 36, c->tree_id);
    p64(h2, 40, c->session_id);

    if (evpl_iovec_alloc(c->env->evpl, FILE_SIZE, 4096, 1, 0, buf) != 1) {
        fprintf(stderr, "could not allocate the RDMA buffer\n");
        exit(1);
    }
    memcpy(buf->data, data, FILE_SIZE);
    evpl_rdma_get_address(c->env->evpl, c->bind, buf, &token, &addr);

    body = h2 + SMB2_HDR_SIZE;
    p16(body, 0, 49);
    p64(body, 8, 0);                  /* Offset */
    memcpy(body + 16, fid, 16);       /* FileId */
    p32(body, 32, CHANNEL_RDMA_V1);
    p32(body, 36, FILE_SIZE);         /* RemainingBytes */
    p16(body, 40, SMB2_HDR_SIZE + 48);
    p16(body, 42, 16);
    p64(body + 48, 0, addr);
    p32(body + 48, 8, token);
    p32(body + 48, 12, FILE_SIZE);

    smb2c_send(c, total - SMB2_HDR_SIZE);
    c->msg_id++;                      /* the WRITE used the next id */
} /* post_flush_rdma_write */

int
main(
    int   argc,
    char *argv[])
{
    int                    write_mode = argc > 1 && strcmp(argv[1], "write") == 0;
    struct smb2_env        env;
    struct smb2_env_opts   opts = { 0 };
    struct smb2_conn      *c, *c2;
    struct smb2_create_out co, co2;
    struct evpl_iovec      buf;
    uint8_t                data[FILE_SIZE], out[FILE_SIZE];
    uint32_t               st, count = 0, length = 0;
    uint64_t               deadline;

    for (int i = 0; i < FILE_SIZE; i++) {
        data[i] = (uint8_t) (i * 7 + 3);
    }

    memfs_dispatch     = vfs_memfs.dispatch;
    vfs_memfs.dispatch = hold_read_dispatch;

    opts.smb_direct = 1;
    smb2_env_open_opts(&env, &opts);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open_direct(&env, 8192);
    if (!c->direct_negotiated) {
        fprintf(stderr, "SMB Direct negotiate failed\n");
        return 1;
    }
    smb2_handshake(c);
    st = smb2_create(c, "gone.bin", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "create: 0x%08x", st);
    st = smb2_write(c, co.file_id, 0, data, FILE_SIZE, &count);
    CHECK(st == ST_SUCCESS && count == FILE_SIZE, "write: 0x%08x", st);

    atomic_store(&hold_armed, 1);
    if (write_mode) {
        hold_opcode = CHIMERA_VFS_OP_COMMIT;
        post_flush_rdma_write(c, co.file_id, data, &buf);
    } else {
        hold_opcode = CHIMERA_VFS_OP_READ;
        post_rdma_read(c, co.file_id, &buf);
    }
    deadline = smb2c_now_ms() + SMB2C_HANG_MS;
    while (!atomic_load(&read_held)) {
        smb2_pump(&env);
        if (c->reply_ready || smb2c_now_ms() >= deadline) {
            fprintf(stderr, "the READ did not reach the backend hold\n");
            smb2c_exit(1);
        }
    }

    /* The client leaves with the request still at the backend.  Release it
     * only once the server thread has run the disconnect callback. */
    smb2_conn_disconnect(c);
    wait_server_saw_disconnect(&env);
    evpl_ring_doorbell(&resume_read);
    settle(&env);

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
        printf("SMB Direct disconnect during %s passed\n", write_mode ? "WRITE" : "READ");
    }
    return failures ? 1 : 0;
} /* main */
