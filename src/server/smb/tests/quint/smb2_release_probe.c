// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Parse-time buffer release probe.
 *
 * A WRITE's data, a SESSION_SETUP's security blob, a TRANSCEIVE IOCTL's input
 * and a SET_INFO FileFullEaInformation buffer are taken when the request is
 * parsed, and only the command's handler releases them.  Each case here sends
 * a request that is answered, or dropped with its compound, without its
 * handler running, and the run then checks that the buffer was released
 * exactly once:
 *
 *   - released twice: AddressSanitizer reports a use-after-free, or the
 *     buffer's reference count underflows;
 *   - never released: the evpl allocator aborts at teardown on the buffer's
 *     leaked reference, or LeakSanitizer reports the EA buffer at exit.
 *
 * So a case passes when the server answers as below AND the process tears
 * down cleanly.  --case runs one case alone, to tell which one leaks.
 * --policy closed turns the server's AllowAnonymousAccess off, for the case
 * that needs the 3.3.5.2.9 drop.  --backend linux or io_uring mounts the share
 * on a passthrough backend, where a CREATE completes asynchronously, for the
 * case that needs a request ahead of the failed one to go asynchronous.
 */

#include <errno.h>

#include "smb2_mbt_common.h"
#include "vfs/sdk/vfs_error.h"

static int failures = 0;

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

#define SHARE_UNC                "\\\\server\\share"
#define IPC_UNC                  "\\\\server\\IPC$"

#define FSCTL_PIPE_TRANSCEIVE    0x0011C017u
#define FSCTL_VALIDATE_NEGOTIATE 0x00140204u
#define SMB2_CHANNEL_RDMA_V1     0x00000001u
#define BOGUS_TREE_ID            0x7777u
#define ST_NETWORK_NAME_DELETED  0xC00000C9u

static const char *
outcome(int r)
{
    return r == 1 ? "a reply" : r == 0 ? "connection closed" : "no reply, no close";
} /* outcome */

/* Pump until a reply lands or the server drops the connection: 1 for a
 * reply, 0 for a drop, -1 for the wedge ceiling. */
static int
pump_reply_or_drop(struct smb2_conn *c)
{
    uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;

    while (!c->reply_ready && !c->disconnected) {
        smb2_pump(c->env);
        if (smb2c_now_ms() >= deadline) {
            return -1;
        }
    }
    return c->reply_ready ? 1 : 0;
} /* pump_reply_or_drop */

/* Pump until the server closes `c`; returns whether it did.  A failed parse
 * with soft_fail_bad_req off half-closes the connection once the compound's
 * reply is sent, so a case that expects that close waits for it here: the
 * smb2_quiesce that follows sends an ECHO barrier on every connection still
 * open, and one sent into the closing connection would be read as the server
 * dropping it. */
static int
wait_closed(struct smb2_conn *c)
{
    uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;

    while (!c->disconnected && smb2c_now_ms() < deadline) {
        smb2_pump(c->env);
    }
    return c->disconnected;
} /* wait_closed */

/* Status of the reply element at byte offset `off` of the reply message. */
static uint32_t
reply_status(
    struct smb2_conn *c,
    int               off)
{
    return g32(c->rbuf + 4 + off, 8);
} /* reply_status */

/* The first element is already built with smb2c_begin and has a `len1`-byte
 * body.  Chain a second element behind it: `cmd2` with body `body2`, its
 * MessageId `mid_delta` past the first's, on tree `tree2` (0: the first's),
 * with `flags2` added to its header Flags, and send it.  send_pair below
 * also pumps for the reply. */
static void
chain_pair_flags(
    struct smb2_conn *c,
    int               len1,
    uint16_t          cmd2,
    const uint8_t    *body2,
    int               len2,
    uint64_t          mid_delta,
    uint32_t          tree2,
    uint32_t          flags2)
{
    uint8_t *h1   = c->sbuf + 4;
    int      next = (SMB2_HDR_SIZE + len1 + 7) & ~7;
    uint8_t *h2   = h1 + next;

    memset(h1 + SMB2_HDR_SIZE + len1, 0, (size_t) (next - SMB2_HDR_SIZE - len1));
    p32(h1, 20, (uint32_t) next);           /* NextCommand */
    memcpy(h2, h1, SMB2_HDR_SIZE);
    p16(h2, 12, cmd2);
    p32(h2, 20, 0);
    p64(h2, 24, g64(h1, 24) + mid_delta);   /* MessageId */
    p64(h2, 40, c->session_id);             /* SessionId: the connection's */
    if (tree2) {
        p32(h2, 36, tree2);
    }
    p32(h2, 16, g32(h2, 16) | flags2);      /* Flags */
    memcpy(h2 + SMB2_HDR_SIZE, body2, (size_t) len2);
    smb2c_send(c, next + len2);
    c->msg_id++;                            /* the second element took one */
} /* chain_pair_flags */

static void
chain_pair(
    struct smb2_conn *c,
    int               len1,
    uint16_t          cmd2,
    const uint8_t    *body2,
    int               len2,
    uint64_t          mid_delta,
    uint32_t          tree2)
{
    chain_pair_flags(c, len1, cmd2, body2, len2, mid_delta, tree2, 0);
} /* chain_pair */

/* chain_pair, then pump.  Returns pump_reply_or_drop's result. */
static int
send_pair(
    struct smb2_conn *c,
    int               len1,
    uint16_t          cmd2,
    const uint8_t    *body2,
    int               len2,
    uint64_t          mid_delta,
    uint32_t          tree2)
{
    chain_pair(c, len1, cmd2, body2, len2, mid_delta, tree2);
    return pump_reply_or_drop(c);
} /* send_pair */

/* WRITE body with `len` bytes of inline data (pattern 0xA5) into `body`. */
static int
write_body(
    uint8_t      *body,
    const uint8_t file_id[16],
    uint32_t      len)
{
    memset(body, 0, 48);
    p16(body, 0, 49);                       /* StructureSize */
    p16(body, 2, SMB2_HDR_SIZE + 48);       /* DataOffset */
    p32(body, 4, len);                      /* Length */
    memcpy(body + 16, file_id, 16);         /* FileId */
    memset(body + 48, 0xA5, len);
    return 48 + (int) len;
} /* write_body */

/* WRITE body on the RDMA_V1 channel with one descriptor whose length does
 * not match RemainingBytes: the parser fails it with -1. */
static int
write_rdma_mismatch_body(uint8_t *body)
{
    memset(body, 0, 64);
    p16(body, 0, 49);                       /* StructureSize */
    p16(body, 2, SMB2_HDR_SIZE + 48);       /* DataOffset */
    memset(body + 16, 0xFF, 16);            /* FileId: none */
    p32(body, 32, SMB2_CHANNEL_RDMA_V1);    /* Channel */
    p32(body, 36, 8192);                    /* RemainingBytes */
    p16(body, 40, SMB2_HDR_SIZE + 48);      /* WriteChannelInfoOffset */
    p16(body, 42, 16);                      /* WriteChannelInfoLength */
    p64(body, 48, 0x1000);                  /* descriptor: Offset */
    p32(body, 56, 0x42);                    /* Token */
    p32(body, 60, 4096);                    /* Length != RemainingBytes */
    return 64;
} /* write_rdma_mismatch_body */

/* IOCTL body: `ctl` on `file_id` with `in_len` input bytes (0x5A) and
 * MaxOutputResponse `max_out`. */
static int
ioctl_body(
    uint8_t      *body,
    uint32_t      ctl,
    const uint8_t file_id[16],
    uint32_t      in_len,
    uint32_t      max_out)
{
    memset(body, 0, 56);
    p16(body, 0, 57);                       /* StructureSize */
    p32(body, 4, ctl);                      /* CtlCode */
    memcpy(body + 8, file_id, 16);          /* FileId */
    p32(body, 24, SMB2_HDR_SIZE + 56);      /* InputOffset */
    p32(body, 28, in_len);                  /* InputCount */
    p32(body, 44, max_out);                 /* MaxOutputResponse */
    p32(body, 48, 1);                       /* Flags: SMB2_0_IOCTL_IS_FSCTL */
    memset(body + 56, 0x5A, in_len);
    return 56 + (int) in_len;
} /* ioctl_body */

/* SET_INFO FileFullEaInformation body on `file_id`, one entry. */
static int
set_ea_body(
    uint8_t      *body,
    const uint8_t file_id[16])
{
    uint8_t *ea = body + 32;

    memset(body, 0, 32 + 16);
    p16(body, 0, 33);                       /* StructureSize */
    body[2] = SMB2_INFO_FILE_T;
    body[3] = SMB2_FILE_FULL_EA_INFO_T;
    p32(body, 4, 13);                       /* BufferLength */
    p16(body, 8, SMB2_HDR_SIZE + 32);       /* BufferOffset */
    memcpy(body + 16, file_id, 16);         /* FileId */
    ea[5] = 3;                              /* EaNameLength */
    p16(ea, 6, 1);                          /* EaValueLength */
    memcpy(ea + 8, "REL", 4);               /* EaName, with its NUL */
    ea[12] = 'x';                           /* EaValue */
    return 32 + 13;
} /* set_ea_body */

/* CREATE body for `name` with `disposition`, full access, share RWD. */
static int
create_body(
    uint8_t    *body,
    const char *name,
    uint32_t    disposition)
{
    int nlen;

    memset(body, 0, 56);
    p16(body, 0, 57);                       /* StructureSize */
    p32(body, 4, 2);                        /* ImpersonationLevel */
    p32(body, 24, MBT_FILE_ALL_ACCESS);     /* DesiredAccess */
    p32(body, 32, 7);                       /* ShareAccess: RWD */
    p32(body, 36, disposition);             /* CreateDisposition */
    nlen = utf16le(name, body + 56);
    p16(body, 44, SMB2_HDR_SIZE + 56);      /* NameOffset */
    p16(body, 46, (uint16_t) nlen);         /* NameLength */
    return 56 + nlen;
} /* create_body */

/* The FileId a related request names to inherit the preceding one's. */
static const uint8_t inherit_fid[16] = {
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF
};

static const uint8_t echo_body[4] = { 4, 0, 0, 0 };

/* A connection that logs on anonymously. */
static struct smb2_conn *
anon_conn(struct smb2_env *env)
{
    struct smb2_conn *c = smb2_conn_open(env);
    uint32_t          st;

    c->wire = NULL;
    st      = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "anon: NEGOTIATE -> 0x%08x", st);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "anon: null SESSION_SETUP -> 0x%08x", st);
    return c;
} /* anon_conn */

/* A user connection on the share, with file `name` open for write. */
static struct smb2_conn *
user_with_file(
    struct smb2_env        *env,
    const char             *name,
    struct smb2_create_out *co)
{
    struct smb2_conn *c = smb2_conn_open(env);
    uint32_t          st;

    smb2_handshake(c);
    st = smb2_create(c, name, MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, co);
    CHECK(st == ST_SUCCESS, "setup: CREATE %s -> 0x%08x", name, st);
    return c;
} /* user_with_file */

/* R1, the reviewer's sequence, with AllowAnonymousAccess off.  A dropped
 * [WRITE, ECHO] leaves its WRITE's iovecs released in the pooled request; a
 * [ECHO with SessionId 0, RDMA WRITE the parser fails with -1] on a new
 * connection reuses that request.  The failed WRITE must not be dispatched
 * out of order, and its drop must not release the stale iovecs again. */
static void
case_drop_stale(struct smb2_env *env)
{
    static uint8_t    body2[64];
    struct smb2_conn *a, *b;
    uint8_t          *body;
    uint8_t           none[16];
    int               len, r;

    printf("# --- R1 dropped WRITE, then a failed RDMA WRITE in a dropped compound ---\n");
    memset(none, 0xFF, sizeof(none));

    /* B logs on first, so that no request is allocated between A's drop and
     * B's compound: B's ECHO and WRITE then reuse A's. */
    b    = anon_conn(env);
    a    = anon_conn(env);
    body = a->sbuf + smb2c_begin(a, SMB2_WRITE, 0);
    len  = write_body(body, none, 65536);
    r    = send_pair(a, len, SMB2_ECHO, echo_body, 4, 1, 0);
    CHECK(r == 0, "R1 [WRITE 64 KiB, ECHO] from a null session -> %s "
          "(want the connection closed)", outcome(r));

    body = b->sbuf + smb2c_begin(b, SMB2_ECHO, 0);
    memcpy(body, echo_body, 4);
    p64(b->sbuf + 4, 40, 0);                /* ECHO: SessionId 0 */
    len = write_rdma_mismatch_body(body2);
    r   = send_pair(b, 4, SMB2_WRITE, body2, len, 1, 0);
    CHECK(r != -1, "R1 [ECHO SessionId 0, RDMA WRITE with a mismatched "
          "descriptor] -> %s", outcome(r));
    CHECK(wait_closed(b), "R1 the connection is then closed");
    smb2_quiesce(env);
} /* case_drop_stale */

/* R2, the same stale request on the "no tree" reject: a WRITE that ran and
 * released its data, then [ECHO, RDMA WRITE the parser fails, on an unknown
 * TreeId]. */
static void
case_no_tree_stale(struct smb2_env *env)
{
    static uint8_t         body2[64];
    struct smb2_create_out co;
    struct smb2_conn      *c;
    uint8_t               *body;
    uint32_t               st;
    int                    len, r;

    printf("# --- R2 a failed RDMA WRITE on an unknown tree after a WRITE ---\n");
    /* [WRITE, ECHO] that both run: freed in that order, the ECHO's request
     * is reused by the next ECHO and the WRITE's by the next WRITE. */
    c    = user_with_file(env, "r2", &co);
    body = c->sbuf + smb2c_begin(c, SMB2_WRITE, 0);
    len  = write_body(body, co.file_id, 4096);
    r    = send_pair(c, len, SMB2_ECHO, echo_body, 4, 1, 0);
    st   = r == 1 ? reply_status(c, 0) : 0xFFFFFFFFu;
    CHECK(r == 1 && st == ST_SUCCESS, "R2 seed [WRITE, ECHO] -> %s 0x%08x",
          outcome(r), st);

    body = c->sbuf + smb2c_begin(c, SMB2_ECHO, 0);
    memcpy(body, echo_body, 4);
    len = write_rdma_mismatch_body(body2);
    r   = send_pair(c, 4, SMB2_WRITE, body2, len, 1, BOGUS_TREE_ID);
    CHECK(r != -1, "R2 [ECHO, RDMA WRITE with a mismatched descriptor on an "
          "unknown tree] -> %s", outcome(r));
    if (r == 1) {
        /* Both answered, in order: the ECHO, then the WRITE's parse error. */
        uint32_t next = g32(c->rbuf + 4, 20);
        uint32_t st2  = next ? reply_status(c, (int) next) : 0xFFFFFFFFu;

        st = reply_status(c, 0);
        CHECK(st == ST_SUCCESS && g16(c->rbuf + 4, 12) == SMB2_ECHO &&
              next && st2 == ST_INVALID_PARAMETER &&
              g16(c->rbuf + 4 + next, 12) == SMB2_WRITE,
              "R2 answered in order: ECHO 0x%08x, then WRITE 0x%08x "
              "(want 0x%08x)", st, st2, ST_INVALID_PARAMETER);
    }
    CHECK(wait_closed(c), "R2 the connection is then closed");
    smb2_quiesce(env);
} /* case_no_tree_stale */

/* R3: a WRITE over 64 KiB with CreditCharge 1 is failed by the CreditCharge
 * check after its parse took the data; the connection stays up. */
static void
case_credit_charge(struct smb2_env *env)
{
    struct smb2_create_out co;
    struct smb2_conn      *c;
    uint8_t               *body;
    uint32_t               st;
    int                    len, r;

    printf("# --- R3 WRITE failed by the CreditCharge check ---\n");
    c    = user_with_file(env, "r3", &co);
    body = c->sbuf + smb2c_begin(c, SMB2_WRITE, 0);
    len  = write_body(body, co.file_id, 131072);
    p16(c->sbuf + 4, 6, 1);                 /* CreditCharge 1 for 128 KiB */
    smb2c_send(c, len);
    r  = pump_reply_or_drop(c);
    st = r == 1 ? reply_status(c, 0) : 0xFFFFFFFFu;
    CHECK(r == 1 && st == ST_INVALID_PARAMETER,
          "R3 128 KiB WRITE with CreditCharge 1 -> %s 0x%08x (want 0x%08x)",
          outcome(r), st, ST_INVALID_PARAMETER);
    smb2_close(c, co.file_id);
    smb2_quiesce(env);
} /* case_credit_charge */

/* R4/R5: a TRANSCEIVE and a SET_INFO FileFullEaInformation on a TreeId the
 * session does not have get NETWORK_NAME_DELETED without running. */
static void
case_no_tree_inputs(struct smb2_env *env)
{
    struct smb2_create_out co;
    struct smb2_conn      *c;
    uint8_t               *body;
    uint32_t               st;
    int                    len, r;

    printf("# --- R4/R5 TRANSCEIVE and SET_INFO FullEa on an unknown tree ---\n");
    c = user_with_file(env, "r4", &co);

    body = c->sbuf + smb2c_begin(c, SMB2_IOCTL, 0);
    len  = ioctl_body(body, FSCTL_PIPE_TRANSCEIVE, co.file_id, 64, 1024);
    p32(c->sbuf + 4, 36, BOGUS_TREE_ID);
    smb2c_send(c, len);
    r  = pump_reply_or_drop(c);
    st = r == 1 ? reply_status(c, 0) : 0xFFFFFFFFu;
    CHECK(r == 1 && st == ST_NETWORK_NAME_DELETED,
          "R4 TRANSCEIVE on an unknown tree -> %s 0x%08x", outcome(r), st);

    body = c->sbuf + smb2c_begin(c, SMB2_SET_INFO, 0);
    len  = set_ea_body(body, co.file_id);
    p32(c->sbuf + 4, 36, BOGUS_TREE_ID);
    smb2c_send(c, len);
    r  = pump_reply_or_drop(c);
    st = r == 1 ? reply_status(c, 0) : 0xFFFFFFFFu;
    CHECK(r == 1 && st == ST_NETWORK_NAME_DELETED,
          "R5 SET_INFO FullEa on an unknown tree -> %s 0x%08x", outcome(r), st);

    smb2_close(c, co.file_id);
    smb2_quiesce(env);
} /* case_no_tree_inputs */

/* R6: a SET_INFO FileFullEaInformation on a FileId that does not resolve is
 * answered FILE_CLOSED by the handler's early exit. */
static void
case_set_ea_closed(struct smb2_env *env)
{
    struct smb2_create_out co;
    struct smb2_conn      *c;
    uint8_t               *body;
    uint8_t                gone[16];
    uint32_t               st;
    int                    len, r;

    printf("# --- R6 SET_INFO FullEa on a closed FileId ---\n");
    c = user_with_file(env, "r6", &co);
    memcpy(gone, co.file_id, 16);
    smb2_close(c, co.file_id);

    body = c->sbuf + smb2c_begin(c, SMB2_SET_INFO, 0);
    len  = set_ea_body(body, gone);
    smb2c_send(c, len);
    r  = pump_reply_or_drop(c);
    st = r == 1 ? reply_status(c, 0) : 0xFFFFFFFFu;
    CHECK(r == 1 && st == ST_FILE_CLOSED,
          "R6 SET_INFO FullEa on a closed FileId -> %s 0x%08x", outcome(r), st);
    smb2_quiesce(env);
} /* case_set_ea_closed */

/* R7: a parse-time fatal exit after a WRITE was parsed: [WRITE, ECHO with a
 * MessageId far outside the window] closes the connection. */
static void
case_fatal_exit(struct smb2_env *env)
{
    struct smb2_create_out co;
    struct smb2_conn      *c;
    uint8_t               *body;
    int                    len, r;

    printf("# --- R7 WRITE, then an element the parse closes the connection on ---\n");
    c    = user_with_file(env, "r7", &co);
    body = c->sbuf + smb2c_begin(c, SMB2_WRITE, 0);
    len  = write_body(body, co.file_id, 4096);
    r    = send_pair(c, len, SMB2_ECHO, echo_body, 4, 100000, 0);
    CHECK(r == 0, "R7 [WRITE, ECHO with a MessageId outside the window] -> %s "
          "(want the connection closed)", outcome(r));
    smb2_quiesce(env);
} /* case_fatal_exit */

/* R8: a failed VALIDATE_NEGOTIATE_INFO terminates the connection with a
 * WRITE behind it in the compound (MS-SMB2 3.3.5.15.12). */
static void
case_validate_negotiate(struct smb2_env *env)
{
    static uint8_t         body2[48 + 4096];
    struct smb2_create_out co;
    struct smb2_conn      *c;
    uint8_t               *body;
    uint8_t                none[16];
    uint32_t               st, share_tree;
    int                    len, len2, r;

    printf("# --- R8 failed VALIDATE_NEGOTIATE_INFO with a WRITE behind it ---\n");
    memset(none, 0xFF, sizeof(none));
    c          = user_with_file(env, "r8", &co);
    share_tree = c->tree_id;
    st         = smb2_tree_connect(c, IPC_UNC);
    CHECK(st == ST_SUCCESS, "R8 TREE_CONNECT IPC$ -> 0x%08x", st);

    body = c->sbuf + smb2c_begin(c, SMB2_IOCTL, 0);
    len  = ioctl_body(body, FSCTL_VALIDATE_NEGOTIATE, none, 24, 0);
    memset(body + 56, 0, 24);               /* no dialects: parses cleanly */
    len2 = write_body(body2, co.file_id, 4096);
    r    = send_pair(c, len, SMB2_WRITE, body2, len2, 1, share_tree);
    CHECK(r == 0, "R8 [VALIDATE_NEGOTIATE_INFO with MaxOutputResponse 0, "
          "WRITE] -> %s (want the connection closed)", outcome(r));
    smb2_quiesce(env);
} /* case_validate_negotiate */

/* R9: [CREATE, RDMA WRITE the parser fails] on a backend where the CREATE
 * goes asynchronous.  With soft_fail_bad_req off (the default) the server
 * half-closes the connection, but only after the compound's reply: both
 * answers arrive, the CREATE's and the WRITE's INVALID_PARAMETER. */
static void
case_async_lead(struct smb2_env *env)
{
    static uint8_t    body2[64];
    struct smb2_conn *c;
    uint8_t          *body;
    uint32_t          st, st2, next;
    int               len, len2, r;

    printf("# --- R9 a failed RDMA WRITE behind an asynchronous CREATE ---\n");
    c = smb2_conn_open(env);
    smb2_handshake(c);

    body = c->sbuf + smb2c_begin(c, SMB2_CREATE, 0);
    len  = create_body(body, "r9", MBT_FILE_OVERWRITE_IF);
    len2 = write_rdma_mismatch_body(body2);
    r    = send_pair(c, len, SMB2_WRITE, body2, len2, 1, 0);
    st   = r == 1 ? reply_status(c, 0) : 0xFFFFFFFFu;
    next = r == 1 ? g32(c->rbuf + 4, 20) : 0;
    st2  = next ? reply_status(c, (int) next) : 0xFFFFFFFFu;
    CHECK(r == 1 && st == ST_SUCCESS && st2 == ST_INVALID_PARAMETER,
          "R9 [CREATE, RDMA WRITE with a mismatched descriptor] -> %s: "
          "CREATE 0x%08x, WRITE 0x%08x (want both answered before the close)",
          outcome(r), st, st2);
    if (r == 1) {
        CHECK(wait_closed(c), "R9 the connection is then closed");
    }
    smb2_quiesce(env);
} /* case_async_lead */

/* R10: the client disconnects while a CREATE is parked on the oplock break it
 * triggered.  Its compound [CREATE that breaks another client's BATCH oplock,
 * WRITE 64 KiB] is abandoned with the CREATE; the WRITE never runs, and its
 * iovecs must be released with it (teardown aborts on a leaked one). */
static void
case_break_parked(struct smb2_env *env)
{
    static uint8_t         body2[48 + 65536];
    struct smb2_oplock_req req = { 0 };
    struct smb2_create_out ho, wo;
    struct smb2_conn      *holder, *c;
    uint8_t               *body;
    uint64_t               deadline;
    uint32_t               st;
    int                    len, len2;

    printf("# --- R10 disconnect while a CREATE is parked on a break ---\n");
    holder = smb2_conn_open(env);
    smb2_handshake(holder);
    req.level = SMB2_OPLOCK_LEVEL_BATCH;
    st        = smb2_create(holder, "r10", MBT_FILE_OVERWRITE_IF,
                            MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, &req, &ho);
    CHECK(st == ST_SUCCESS && ho.oplock == SMB2_OPLOCK_LEVEL_BATCH,
          "R10 setup: holder CREATE r10 -> 0x%08x, oplock 0x%02x (want BATCH)",
          st, ho.oplock);

    c = user_with_file(env, "r10w", &wo);

    body = c->sbuf + smb2c_begin(c, SMB2_CREATE, 0);
    len  = create_body(body, "r10", MBT_FILE_OPEN);
    len2 = write_body(body2, wo.file_id, 65536);
    chain_pair(c, len, SMB2_WRITE, body2, len2, 1, 0);

    /* The break reaching the holder means the CREATE has parked on it. */
    deadline = smb2c_now_ms() + SMB2C_HANG_MS;
    while (smb2_conn_nbreaks(holder) == 0 && smb2c_now_ms() < deadline) {
        smb2_pump(env);
    }
    CHECK(smb2_conn_nbreaks(holder) > 0,
          "R10 the holder receives the oplock break");

    smb2_conn_disconnect(c);
    smb2_quiesce(env);
} /* case_break_parked */

/* R11/R12: a related request behind a CREATE that failed is answered with
 * the CREATE's status without its handler running.  [CREATE FILE_OPEN of a
 * missing name, related `cmd2` on the inherited FileId]: both elements get
 * OBJECT_NAME_NOT_FOUND, and what the related request's parse took must be
 * released. */
static void
related_after_failed_open(
    struct smb2_env *env,
    const char      *id,
    const char      *what,
    uint16_t         cmd2,
    const uint8_t   *body2,
    int              len2)
{
    struct smb2_conn *c;
    uint8_t          *body;
    uint32_t          st, st2, next;
    int               len, r;

    printf("# --- %s related %s behind a failed CREATE ---\n", id, what);
    c = smb2_conn_open(env);
    smb2_handshake(c);

    body = c->sbuf + smb2c_begin(c, SMB2_CREATE, 0);
    len  = create_body(body, "missing", MBT_FILE_OPEN);
    chain_pair_flags(c, len, cmd2, body2, len2, 1, 0,
                     SMB2_FLAGS_RELATED_OPERATIONS);
    r    = pump_reply_or_drop(c);
    st   = r == 1 ? reply_status(c, 0) : 0xFFFFFFFFu;
    next = r == 1 ? g32(c->rbuf + 4, 20) : 0;
    st2  = next ? reply_status(c, (int) next) : 0xFFFFFFFFu;
    CHECK(r == 1 && st == ST_OBJECT_NAME_NOT_FOUND &&
          st2 == ST_OBJECT_NAME_NOT_FOUND,
          "%s [CREATE of a missing name, related %s] -> %s: CREATE 0x%08x, "
          "%s 0x%08x (want both OBJECT_NAME_NOT_FOUND)",
          id, what, outcome(r), st, what, st2);
    smb2_quiesce(env);
} /* related_after_failed_open */

static void
case_related_set_ea(struct smb2_env *env)
{
    static uint8_t body2[64];
    int            len2 = set_ea_body(body2, inherit_fid);

    related_after_failed_open(env, "R11", "SET_INFO FullEa", SMB2_SET_INFO,
                              body2, len2);
} /* case_related_set_ea */

static void
case_related_write(struct smb2_env *env)
{
    static uint8_t body2[48 + 65536];
    int            len2 = write_body(body2, inherit_fid, 65536);

    related_after_failed_open(env, "R12", "WRITE", SMB2_WRITE, body2, len2);
} /* case_related_write */

/* R13: a related request that inherits no session -- the request ahead of
 * it named a SessionId that does not exist -- is answered INVALID_PARAMETER
 * without its handler running.  [CREATE on an unknown SessionId, related
 * WRITE 64 KiB]: the WRITE's iovecs must be released. */
static void
case_related_no_session(struct smb2_env *env)
{
    static uint8_t    body2[48 + 65536];
    struct smb2_conn *c;
    uint8_t          *body;
    uint32_t          st, st2, next;
    int               len, len2, r;

    printf("# --- R13 related WRITE that inherits no session ---\n");
    c = smb2_conn_open(env);
    smb2_handshake(c);

    body = c->sbuf + smb2c_begin(c, SMB2_CREATE, 0);
    len  = create_body(body, "r13", MBT_FILE_OVERWRITE_IF);
    p64(c->sbuf + 4, 40, c->session_id ^ 0x5A5A0000u);  /* unknown session */
    len2 = write_body(body2, inherit_fid, 65536);
    chain_pair_flags(c, len, SMB2_WRITE, body2, len2, 1, 0,
                     SMB2_FLAGS_RELATED_OPERATIONS);
    r    = pump_reply_or_drop(c);
    st   = r == 1 ? reply_status(c, 0) : 0xFFFFFFFFu;
    next = r == 1 ? g32(c->rbuf + 4, 20) : 0;
    st2  = next ? reply_status(c, (int) next) : 0xFFFFFFFFu;
    CHECK(r == 1 && st != ST_SUCCESS && st2 == ST_INVALID_PARAMETER,
          "R13 [CREATE on an unknown SessionId, related WRITE] -> %s: "
          "CREATE 0x%08x, WRITE 0x%08x (want the WRITE INVALID_PARAMETER)",
          outcome(r), st, st2);
    smb2_quiesce(env);
} /* case_related_no_session */

/* Pump for up to `ms` for a reply on `c`: 1 for a reply, 0 for a drop, -1
 * when none came in that time. */
static int
pump_reply_for(
    struct smb2_conn *c,
    uint64_t          ms)
{
    uint64_t deadline = smb2c_now_ms() + ms;

    while (!c->reply_ready && !c->disconnected) {
        smb2_pump(c->env);
        if (smb2c_now_ms() >= deadline) {
            return -1;
        }
    }
    return c->reply_ready ? 1 : 0;
} /* pump_reply_for */

/* R14: with soft_fail_bad_req off, a compound [blocking LOCK that waits on
 * another client's lock, RDMA WRITE that fails to parse] holds its reply,
 * and with it the close, until the LOCK is granted.  Nothing the client
 * sends after it may be served meanwhile: an ECHO gets no answer.  Once the
 * other client unlocks, the compound is answered and the connection
 * closed. */
static void
case_locked_lead(struct smb2_env *env)
{
    static uint8_t         body2[64];
    struct smb2_create_out ho, co;
    struct smb2_conn      *holder, *c;
    uint8_t               *body;
    uint64_t               deadline;
    uint32_t               st;
    int                    len2, r, interim0;

    printf("# --- R14 a failed RDMA WRITE behind a blocking LOCK ---\n");
    holder = user_with_file(env, "r14", &ho);
    st     = smb2_lock(holder, ho.file_id, 0, 10,
                       SMB2_LOCKFLAG_EXCLUSIVE | SMB2_LOCKFLAG_FAIL_IMMEDIATELY);
    CHECK(st == ST_SUCCESS, "R14 setup: holder LOCK [0, 10) -> 0x%08x", st);

    c = smb2_conn_open(env);
    smb2_handshake(c);
    st = smb2_create(c, "r14", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "R14 setup: CREATE r14 -> 0x%08x", st);

    interim0 = c->ninterim;
    body     = c->sbuf + smb2c_begin(c, SMB2_LOCK, 0);
    memset(body, 0, 48);
    p16(body, 0, 48);                       /* StructureSize */
    p16(body, 2, 1);                        /* LockCount */
    memcpy(body + 8, co.file_id, 16);       /* FileId */
    p64(body, 24, 0);                       /* Element[0].Offset */
    p64(body, 32, 10);                      /* Element[0].Length */
    p32(body, 40, SMB2_LOCKFLAG_EXCLUSIVE); /* blocking */
    len2 = write_rdma_mismatch_body(body2);
    chain_pair(c, 48, SMB2_WRITE, body2, len2, 1, 0);

    deadline = smb2c_now_ms() + SMB2C_HANG_MS;
    while (c->ninterim == interim0 && !c->disconnected &&
           smb2c_now_ms() < deadline) {
        smb2_pump(env);
    }
    CHECK(c->ninterim > interim0, "R14 the LOCK goes pending");

    body = c->sbuf + smb2c_begin(c, SMB2_ECHO, 0);
    memcpy(body, echo_body, 4);
    smb2c_send(c, 4);
    r = pump_reply_for(c, 2000);
    CHECK(r == -1, "R14 an ECHO sent after it -> %s (want no answer)",
          r == 1 ? "a reply" : r == 0 ? "a drop" : "none");

    st = smb2_lock(holder, ho.file_id, 0, 10, SMB2_LOCKFLAG_UNLOCK);
    CHECK(st == ST_SUCCESS, "R14 holder UNLOCK -> 0x%08x", st);
    CHECK(wait_closed(c), "R14 the connection is then closed");

    smb2_close(holder, ho.file_id);
    smb2_quiesce(env);
} /* case_locked_lead */

struct release_case {
    const char *name;
    int         closed;       /* needs AllowAnonymousAccess off */
    int         passthrough;  /* needs an asynchronous backend */
    void        (*run)(
        struct smb2_env *env);
};

/* *INDENT-OFF* */
static const struct release_case cases[] = {
    { "drop_stale",         1, 0, case_drop_stale         },
    { "no_tree_stale",      0, 0, case_no_tree_stale      },
    { "credit_charge",      0, 0, case_credit_charge      },
    { "no_tree_inputs",     0, 0, case_no_tree_inputs     },
    { "set_ea_closed",      0, 0, case_set_ea_closed      },
    { "fatal_exit",         0, 0, case_fatal_exit         },
    { "validate_negotiate", 0, 0, case_validate_negotiate },
    { "break_parked",       0, 0, case_break_parked       },
    { "related_set_ea",     0, 0, case_related_set_ea     },
    { "related_write",      0, 0, case_related_write      },
    { "related_no_session", 0, 0, case_related_no_session },
    { "locked_lead",        0, 0, case_locked_lead        },
    { "async_lead",         0, 1, case_async_lead         },
};
/* *INDENT-ON* */

/* Mount the share on passthrough `module` over a fresh directory under
 * $CHIMERA_MBT_SCRATCH (default: the working directory).  Exits 77 when that
 * filesystem cannot produce file handles. */
static void
passthrough_setup(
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
    snprintf(dir, dir_len, "%s/smb2_rel_XXXXXX", abs_scratch);
    free(abs_scratch);
    if (!mkdtemp(dir)) {
        fprintf(stderr, "mkdtemp(%s) failed: %s\n", dir, strerror(errno));
        exit(1);
    }

    rc = chimera_server_mount(env->server, "share", module, dir, NULL);
    if (rc == CHIMERA_VFS_ENOTSUP) {
        fprintf(stderr, "SKIP: %s backend needs a name_to_handle_at-capable "
                "scratch fs; %s is not one (set CHIMERA_MBT_SCRATCH)\n",
                module, dir);
        chimera_test_remove_tree(dir);
        _exit(77);
    }
    if (rc != 0) {
        fprintf(stderr, "mount %s at %s failed: status=%d\n", module, dir, rc);
        _exit(1);
    }
    chimera_server_create_share(env->server, "share", "share", 0);
    chimera_server_share_set_anonymous_access(env->server, "share");
} /* passthrough_setup */

int
main(
    int   argc,
    char *argv[])
{
    struct smb2_env                       env;
    struct smb2_env_opts                  opts        = { 0 };
    const char                           *policy      = "on";
    const char                           *only        = NULL;
    const char                           *module      = "memfs";
    char                                  pt_dir[512] = { 0 };
    static const struct smb2_wire_profile w           = {
        .name = "release", .max_dialect = 0x0300, .ntlmv2 = 1
    };
    size_t                                i;
    int                                   a, ran = 0;

    setvbuf(stdout, NULL, _IONBF, 0);

    for (a = 1; a < argc; a++) {
        if (strcmp(argv[a], "--policy") == 0 && a + 1 < argc) {
            policy = argv[++a];
        } else if (strcmp(argv[a], "--case") == 0 && a + 1 < argc) {
            only = argv[++a];
        } else if (strcmp(argv[a], "--backend") == 0 && a + 1 < argc) {
            module = argv[++a];
        }
    }

    opts.anon_policy = SMB2_ANON_HARNESS;
    opts.oplocks     = 1;               /* R10 parks a CREATE on a break */
    if (strcmp(policy, "closed") == 0) {
        opts.anon_server_closed = 1;
    } else if (strcmp(policy, "on") != 0) {
        fprintf(stderr, "unknown --policy '%s' (on|closed)\n", policy);
        return 2;
    }

    if (strcmp(module, "memfs") != 0 && strcmp(module, "linux") != 0 &&
        strcmp(module, "io_uring") != 0) {
        fprintf(stderr, "unknown --backend '%s' (memfs|linux|io_uring)\n", module);
        return 2;
    }

    smb2_env_open_wire(&env, &opts, &w);
    if (strcmp(module, "memfs") == 0) {
        smb2_env_fs_setup(&env, "fs0");
    } else {
        passthrough_setup(&env, module, pt_dir, sizeof(pt_dir));
    }

    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        if (cases[i].closed != opts.anon_server_closed ||
            cases[i].passthrough != (pt_dir[0] != 0)) {
            continue;
        }
        if (only && strcmp(only, cases[i].name) != 0) {
            continue;
        }
        cases[i].run(&env);
        ran++;
    }

    /* Teardown is part of the check: a buffer the server never released
     * aborts it here. */
    if (!pt_dir[0]) {
        smb2_env_fs_teardown(&env, "fs0");
    }
    smb2_env_stop(&env);
    if (pt_dir[0] && chimera_test_remove_tree(pt_dir) != 0) {
        fprintf(stderr, "warning: failed to remove %s\n", pt_dir);
    }

    if (!ran) {
        fprintf(stderr, "no case ran (policy %s, case %s)\n", policy,
                only ? only : "all");
        return 2;
    }
    if (failures) {
        fprintf(stderr, "%d release check(s) FAILED\n", failures);
        return 1;
    }

    printf("# all release checks passed (%s)\n", policy);
    return 0;
} /* main */
