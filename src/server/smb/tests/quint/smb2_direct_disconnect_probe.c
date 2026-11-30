/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * A client that disconnects while an SMB Direct READ is in flight must not
 * take the server down.  The READ's data goes out by RDMA Write after the VFS
 * read completes, and libevpl aborts on an RDMA call against a disconnected
 * bind.  The probe holds the READ at the backend, closes the client's
 * connection, lets the server observe the disconnect, and then releases the
 * read.  The server must drop the request and keep serving a new connection.
 * The in-process datagram transport stands in for RDMA, as in the SMB Direct
 * probe.
 */

#include <stdatomic.h>
#include "smb2_mbt_common.h"
#include "vfs/vfs.h"

extern struct chimera_vfs_module   vfs_memfs;

#define FILE_SIZE    4096
#define CHANNEL_RDMA_V1 1
#define SETTLE_MS    300

static void                        (*memfs_dispatch)(
    struct chimera_vfs_request *,
    void *);
static struct chimera_vfs_request *held_read;
static void                       *held_private;
static struct evpl_doorbell        resume_read;
static atomic_int                  hold_armed;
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
    if (request->opcode == CHIMERA_VFS_OP_READ &&
        atomic_load(&hold_armed) && !atomic_load(&read_held)) {
        held_read    = request;
        held_private = private_data;
        evpl_add_doorbell(request->thread->evpl, &resume_read, resume_dispatch);
        atomic_store(&read_held, 1);
        return;
    }
    memfs_dispatch(request, private_data);
} /* hold_read_dispatch */

/* Pump the client side for ms milliseconds. */
static void
settle(struct smb2_env *env)
{
    uint64_t until = smb2c_now_ms() + SETTLE_MS;

    while (smb2c_now_ms() < until) {
        smb2_pump(env);
    }
} /* settle */

/* Post an RDMA READ of FILE_SIZE bytes through one descriptor; the caller
 * decides when to wait for the reply. */
static void
post_rdma_read(
    struct smb2_conn  *c,
    const uint8_t      fid[16],
    struct evpl_iovec *buf)
{
    int       b    = smb2c_begin(c, SMB2_READ, 0);
    uint8_t  *body = c->sbuf + b;
    uint32_t  token;
    uint64_t  addr;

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

int
main(void)
{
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
    post_rdma_read(c, co.file_id, &buf);
    deadline = smb2c_now_ms() + SMB2C_HANG_MS;
    while (!atomic_load(&read_held)) {
        smb2_pump(&env);
        if (c->reply_ready || smb2c_now_ms() >= deadline) {
            fprintf(stderr, "the READ did not reach the backend hold\n");
            smb2c_exit(1);
        }
    }

    /* The client leaves with the READ still at the backend.  Give the server
     * thread time to see the disconnect before the read is released. */
    smb2_conn_disconnect(c);
    settle(&env);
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
        printf("SMB Direct disconnect during READ passed\n");
    }
    return failures ? 1 : 0;
} /* main */
