/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * SMB Direct (MS-SMBD) probe.  Drives the in-process chimera SMB server over
 * its SMB Direct listener, which on the in-process transport is a datagram
 * endpoint standing in for RDMA, so the SMB Direct framing -- the transport
 * negotiate, the data-transfer header, and the server's fragmentation of a
 * reply larger than the client's MaxReceiveSize -- runs without RDMA hardware.
 * The harness splits each request into messages of a size the test sets, as
 * Windows does at 1364 bytes, and reassembles each reply and records how it
 * was fragmented, so every READ here is checked twice: the bytes against what
 * was written, and the fragment count and sizes against what MaxReceiveSize
 * dictates.  The harness accepts no message larger than the PreferredSendSize
 * the server answered the negotiate with, as Windows does, and each connection
 * checks that PreferredSendSize is the smaller of the server's own send size
 * and the MaxReceiveSize offered.  The datagram transport also performs real
 * one-sided transfers, so READs and WRITEs under both RDMA channel values are
 * checked to move their data through a client buffer by RDMA.  Keepalives --
 * empty messages asking for a response -- are checked to be answered on a
 * full-size and a minimum-size connection.
 *
 * Requests split over several messages must reach the server whole, however
 * short their last fragment and however many fragments they take, up to
 * MaxFragmentedSize.  A malformed message, or a fragment that contradicts the
 * size its first fragment announced, must close the connection (MS-SMBD
 * 3.1.5.8), and a connection that ends mid-request must leave no buffer
 * behind, which libevpl's leak check at exit confirms.  Before a session
 * exists on a connection, a request over 68 KiB must close it too.
 *
 * Given a wire profile name (signed311), every session is signed and every
 * signed reply's signature is checked, which is what shows the server signed
 * each reply from the right place behind the SMB Direct header.  Given
 * smallbuf instead, libevpl's buffers are 256 KiB, so the server reassembles a
 * large request into several of them, and refuses a query whose reply does not
 * fit one.
 */

#include "smb2_mbt_common.h"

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

/* The MaxReceiveSize this client offers, and so the largest message the server
 * may send it; each fragment carries that less the 24-byte header. */
#define DIRECT_MAX_RECV        8192
#define DIRECT_MAX_SEND        (DIRECT_MAX_RECV - SMB2C_DIRECT_HDR) /* 8168 */
#define DIRECT_FILE_SIZE       65536

/* The most the server sends in one message, however much a client offers. */
#define DIRECT_SERVER_MAX_SEND 8192

static uint8_t pattern[DIRECT_FILE_SIZE];
static uint8_t rdbuf[DIRECT_FILE_SIZE];

/* An SMB Direct connection that also checks the signature on every signed
 * reply, which only matters on a signed run.  Once negotiated, the server's
 * PreferredSendSize must be its MaxSendSize, the smaller of its own and the
 * MaxReceiveSize offered (MS-SMBD 3.1.5.6 and 3.1.5.3): a client takes it as
 * the most the server will send and sizes its receive buffers to it. */
static struct smb2_conn *
open_direct(
    struct smb2_env *env,
    uint32_t         max_receive_size)
{
    struct smb2_conn *c        = smb2_conn_open_direct(env, max_receive_size);
    uint32_t          max_send = max_receive_size < DIRECT_SERVER_MAX_SEND ?
        max_receive_size : DIRECT_SERVER_MAX_SEND;

    c->check_reply_sigs = 1;
    if (c->direct_negotiated) {
        CHECK(c->direct_peer_pref_send == max_send,
              "MaxReceiveSize %u: server PreferredSendSize %u (%u)",
              max_receive_size, max_send, c->direct_peer_pref_send);
    }
    return c;
} /* open_direct */

static uint8_t fragdata[1048460];
static uint8_t fragread[1048460];

/* WRITE len bytes at offset 0 of the file in messages of at most send_size
 * bytes, then check how the request went out (nfrag messages, the last
 * carrying last payload bytes) and that the data reads back intact. */
static void
check_frag_write(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    int               k,
    uint32_t          len,
    uint32_t          send_size,
    int               nfrag,
    uint32_t          last)
{
    uint32_t st, got, charge = 1, off;
    int      blen;

    for (uint32_t i = 0; i < len; i++) {
        fragdata[i] = (uint8_t) (i ^ (i >> 8) ^ (i >> 16) ^ k);
    }
    c->direct_send_size = send_size;
    blen                = smb2c_build_write(c, fid, 0, fragdata, len);
    if (len > 65536) {
        /* Signing happens in smb2c_send, so charge before the transfer. */
        charge = (len - 1) / 65536 + 1;
        p16(c->sbuf + 4, 6, charge);
    }
    st = smb2c_xfer(c, blen);
    if (len > 65536) {
        c->msg_id += charge - 1;
    }
    c->direct_send_size = 0;
    CHECK(st == ST_SUCCESS && smb2c_write_count(c) == len,
          "F%d: WRITE %u in %u-byte messages -> 0x%08x", k, len, send_size, st);
    CHECK(c->direct_last_tx_nfrag == nfrag && c->direct_last_tx_last == last,
          "F%d: sent as %d fragment(s), the last %u bytes (%d, %u)", k, nfrag, last,
          c->direct_last_tx_nfrag, c->direct_last_tx_last);

    memset(fragread, 0, len);
    for (off = 0; off < len; off += 65536) {
        uint32_t piece = len - off < 65536 ? len - off : 65536;

        got = 0;
        st  = smb2_read(c, fid, off, piece, fragread + off, &got);
        if (st != ST_SUCCESS || got != piece) {
            break;
        }
    }
    CHECK(memcmp(fragread, fragdata, len) == 0, "F%d: read back intact", k);
} /* check_frag_write */

/* S1: a SET_INFO too large for one message.  A DACL of 35 ACEs is a 1288-byte
 * descriptor, so the request is 1384 bytes: 2 messages at 1364, the last
 * carrying 44 bytes.  The DACL must come back from a QUERY_INFO whole.  It
 * grants the test user nothing, and memfs checks it on every WRITE, so it
 * goes on a file of its own. */
static void
check_frag_set_security(struct smb2_conn *c)
{
    struct smb2_create_out co;
    struct smb2_sd_ace     aces[35];
    struct smb2_sd         d;
    uint8_t                buf[2048], sd[4096];
    uint32_t               st, len = 0;
    int                    nlen, i, same = 1;

    memset(aces, 0, sizeof(aces));
    for (i = 0; i < 35; i++) {
        aces[i].access_mask = 0x001f01ffu;
        snprintf(aces[i].sid, sizeof(aces[i].sid), "S-1-5-21-1-2-3-%d", 2000 + i);
    }
    nlen = smb2_sd_build(buf, sizeof(buf), NULL, NULL, aces, 35);
    CHECK(nlen == 1288, "S1: a 35-ACE DACL is a 1288-byte descriptor (%d)", nlen);
    if (nlen != 1288) {
        return;
    }

    st = smb2_create(c, "frag-sd.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "S1: CREATE frag-sd.bin -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }

    c->direct_send_size = 1364;
    st                  = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, co.file_id, SMB2_SEC_DACL,
                                             buf, (uint32_t) nlen);
    c->direct_send_size = 0;
    CHECK(st == ST_SUCCESS, "S1: SET_INFO of the DACL in 1364-byte messages -> 0x%08x", st);
    CHECK(c->direct_last_tx_nfrag == 2 && c->direct_last_tx_last == 44,
          "S1: sent as 2 fragments, the last 44 bytes (%d, %u)",
          c->direct_last_tx_nfrag, c->direct_last_tx_last);

    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id, SMB2_SEC_DACL, sd, sizeof(sd), &len);
    CHECK(st == ST_SUCCESS, "S1: QUERY_INFO of the DACL -> 0x%08x", st);
    if (st == ST_SUCCESS && smb2_sd_parse(sd, len, &d) == 0) {
        CHECK(d.nace == 35, "S1: the DACL read back has 35 ACEs (%d)", d.nace);
        for (i = 0; i < d.nace && i < 35; i++) {
            if (strcmp(d.ace[i].sid, aces[i].sid) != 0) {
                same = 0;
            }
        }
        CHECK(same, "S1: every ACE's SID reads back as set");
    } else {
        CHECK(0, "S1: the DACL read back decodes");
    }

    st = smb2_close(c, co.file_id);
    CHECK(st == ST_SUCCESS, "S1: CLOSE frag-sd.bin -> 0x%08x", st);
} /* check_frag_set_security */

/* K5: a keepalive between the fragments of a request.  It carries no payload,
 * so it is answered and leaves the reassembly alone: the WRITE around it still
 * completes, and its data reads back intact. */
static void
check_keepalive_mid_request(
    struct smb2_conn *c,
    const uint8_t     fid[16])
{
    uint32_t st, count = 0, got = 0;
    int      n0 = c->direct_nempty;

    for (uint32_t i = 0; i < 2000; i++) {
        fragdata[i] = (uint8_t) (i * 7 + 5);
    }
    c->direct_send_size       = 1364;
    c->direct_keepalive_after = 1;
    st                        = smb2_write(c, fid, 0, fragdata, 2000, &count);
    c->direct_send_size       = 0;
    CHECK(st == ST_SUCCESS && count == 2000,
          "K5: WRITE 2000 with a keepalive after the first fragment -> 0x%08x count=%u", st, count);
    CHECK(c->direct_last_tx_nfrag == 2 && c->direct_last_tx_last == 772,
          "K5: sent as 2 fragments, the last 772 bytes (%d, %u)",
          c->direct_last_tx_nfrag, c->direct_last_tx_last);
    CHECK(c->direct_nempty == n0 + 1, "K5: the keepalive is answered (%d)", c->direct_nempty - n0);

    memset(fragread, 0, 2000);
    st = smb2_read(c, fid, 0, 2000, fragread, &got);
    CHECK(st == ST_SUCCESS && got == 2000 && memcmp(fragread, fragdata, 2000) == 0,
          "K5: read back intact (0x%08x, %u bytes)", st, got);
} /* check_keepalive_mid_request */

/* H1: a handshake in which every request is split over several messages.
 * The server must reassemble NEGOTIATE and each SESSION_SETUP before the
 * 3.1.1 preauth hash folds them in and the session keys are derived from it,
 * and on a signed session every request must verify over the reassembled
 * bytes.  At 96 bytes a message carries 72 of payload, less than the
 * smallest handshake request: the 100-byte TREE_CONNECT. */
#define H1_SEND_SIZE 96

static void
check_fragmented_handshake(struct smb2_env *env)
{
    struct smb2_conn      *h = open_direct(env, DIRECT_MAX_RECV);
    struct smb2_create_out co;
    uint32_t               st, count = 0, got = 0;
    int                    split0, whole0;

    for (uint32_t i = 0; i < 300; i++) {
        fragdata[i] = (uint8_t) (i * 11 + 3);
    }
    h->direct_send_size = H1_SEND_SIZE;

    split0 = h->direct_tx_nsplit;
    whole0 = h->direct_tx_nwhole;
    st     = smb2_negotiate(h);
    CHECK(st == ST_SUCCESS && h->direct_tx_nsplit == split0 + 1 && h->direct_tx_nwhole == whole0,
          "H1: NEGOTIATE in %d-byte messages -> 0x%08x, %d fragments",
          H1_SEND_SIZE, st, h->direct_last_tx_nfrag);
    if (st != ST_SUCCESS) {
        return;
    }

    /* Every leg of the logon, not just the last. */
    split0 = h->direct_tx_nsplit;
    whole0 = h->direct_tx_nwhole;
    st     = smb2_session_setup(h);
    CHECK(st == ST_SUCCESS && h->direct_tx_nsplit - split0 >= 2 && h->direct_tx_nwhole == whole0,
          "H1: SESSION_SETUP -> 0x%08x, %d legs in more than one fragment, %d whole",
          st, h->direct_tx_nsplit - split0, h->direct_tx_nwhole - whole0);
    if (st != ST_SUCCESS) {
        return;
    }

    split0 = h->direct_tx_nsplit;
    whole0 = h->direct_tx_nwhole;
    st     = smb2_tree_connect(h, "\\\\server\\share");
    CHECK(st == ST_SUCCESS && h->direct_tx_nsplit == split0 + 1 && h->direct_tx_nwhole == whole0,
          "H1: TREE_CONNECT -> 0x%08x, %d fragments", st, h->direct_last_tx_nfrag);
    if (st != ST_SUCCESS) {
        return;
    }

    smb2_echo_barrier(h);

    st = smb2_create(h, "h1.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "H1: CREATE h1.bin -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_write(h, co.file_id, 0, fragdata, 300, &count);
    CHECK(st == ST_SUCCESS && count == 300 && h->direct_last_tx_nfrag > 1,
          "H1: WRITE 300 -> 0x%08x count=%u, %d fragments", st, count, h->direct_last_tx_nfrag);
    memset(fragread, 0, 300);
    st = smb2_read(h, co.file_id, 0, 300, fragread, &got);
    CHECK(st == ST_SUCCESS && got == 300 && memcmp(fragread, fragdata, 300) == 0,
          "H1: read back intact (0x%08x, %u bytes)", st, got);
    st = smb2_close(h, co.file_id);
    CHECK(st == ST_SUCCESS, "H1: CLOSE h1.bin -> 0x%08x", st);
    h->direct_send_size = 0;
} /* check_fragmented_handshake */

/* Pump until the server closes c, for at most 5000 ms, and say whether it
 * did. */
static int
expect_server_close(struct smb2_conn *c)
{
    uint64_t deadline = smb2c_now_ms() + 5000;

    while (!c->disconnected && smb2c_now_ms() < deadline) {
        smb2_pump(c->env);
    }
    return c->disconnected;
} /* expect_server_close */

/* Send one data-transfer message with exactly these header fields. */
static void
send_raw(
    struct smb2_conn *c,
    uint16_t          credits_requested,
    uint32_t          remaining,
    uint32_t          data_offset,
    uint32_t          data_length,
    const void       *payload,
    uint32_t          payload_len)
{
    struct smb2_direct_raw m;

    m.credits_requested = credits_requested;
    m.remaining         = remaining;
    m.data_offset       = data_offset;
    m.data_length       = data_length;
    smb2_direct_send_raw(c, &m, payload, payload_len);
} /* send_raw */

/* A fresh SMB Direct connection, past the SMB2 handshake. */
static struct smb2_conn *
open_session(struct smb2_env *env)
{
    struct smb2_conn *c = open_direct(env, DIRECT_MAX_RECV);

    smb2_handshake(c);
    return c;
} /* open_session */

/* After a connection ended mid-request or was closed for a malformed message,
 * the server still serves a fresh one. */
static void
check_server_serves(
    struct smb2_env *env,
    const char      *after)
{
    struct smb2_conn *c = open_session(env);

    smb2_echo_barrier(c);
    CHECK(smb2c_check_live(c), "%s: a fresh connection handshakes and echoes", after);
} /* check_server_serves */

static uint8_t zeros[1340];

/* Send a keepalive and say whether the server answered it, within 5000 ms and
 * with the connection still up.  The server reads a connection's messages in
 * order and answers a keepalive as it reads it, so an answer also shows that
 * it took in whatever was sent before, without closing the connection. */
static int
keepalive_answered(struct smb2_conn *c)
{
    int      n0       = c->direct_nempty;
    uint64_t deadline = smb2c_now_ms() + 5000;

    smb2_direct_send_empty(c, SMB2C_DIRECT_RESPONSE_REQUESTED);
    while (c->direct_nempty == n0 && !c->disconnected && smb2c_now_ms() < deadline) {
        smb2_pump(c->env);
    }
    return c->direct_nempty == n0 + 1 && !c->disconnected;
} /* keepalive_answered */

/* C1: a stream of requests that each take more messages than one reply grants
 * credits for, which is what a large copy over a signed session is: its WRITE
 * data cannot go by RDMA, so each megabyte goes inline in 783 messages at
 * Windows' 1364 bytes.  A client spends a send credit on every message and
 * stops at none (MS-SMBD 3.1.5.1), so the server has to grant more as the
 * fragments arrive (3.1.5.8, 3.1.5.9).  Granting only with what it sends
 * anyway -- one reply per request -- leaves the client fewer credits after
 * each WRITE, until it can send neither the rest of one nor anything else. */
#define CREDIT_STREAM_WRITES 8
static void
check_credit_stream(struct smb2_env *env)
{
    struct smb2_conn      *c = open_session(env);
    struct smb2_create_out co;
    const uint32_t         len    = sizeof(fragdata), charge = (len - 1) / 65536 + 1;
    uint32_t               st, got, off;
    int                    blen, k, done = 0, nempty0;

    st = smb2_create(c, "credits.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "C1: CREATE credits.bin -> 0x%08x", st);
    nempty0 = c->direct_nempty;

    c->direct_send_size = 1364;
    for (k = 0; k < CREDIT_STREAM_WRITES; k++) {
        for (uint32_t i = 0; i < len; i++) {
            fragdata[i] = (uint8_t) (i ^ (i >> 8) ^ (i >> 16) ^ (0xc0 + k));
        }
        blen = smb2c_build_write(c, co.file_id, 0, fragdata, len);
        /* Signing happens in smb2c_send, so charge before the transfer. */
        p16(c->sbuf + 4, 6, charge);
        st         = smb2c_xfer(c, blen);
        c->msg_id += charge - 1;
        if (st != ST_SUCCESS || smb2c_write_count(c) != len || c->direct_last_tx_nfrag != 783) {
            break;
        }
        done++;
    }
    c->direct_send_size = 0;
    CHECK(done == CREDIT_STREAM_WRITES,
          "C1: %d WRITEs of %u bytes, 783 messages each, back to back (%d done, last 0x%08x)",
          CREDIT_STREAM_WRITES, len, done, st);
    /* Credits granted in bulk as the client runs low, not one empty message
     * for each one received: 783 messages a WRITE against 255 credits is a
     * handful of grants. */
    CHECK(c->direct_nempty - nempty0 <= 8 * CREDIT_STREAM_WRITES,
          "C1: the server granted the credits in a few messages (%d empty ones for %d received)",
          c->direct_nempty - nempty0, 783 * CREDIT_STREAM_WRITES);

    memset(fragread, 0, len);
    for (off = 0; off < len; off += 65536) {
        uint32_t piece = len - off < 65536 ? len - off : 65536;

        got = 0;
        st  = smb2_read(c, co.file_id, off, piece, fragread + off, &got);
        if (st != ST_SUCCESS || got != piece) {
            break;
        }
    }
    CHECK(memcmp(fragread, fragdata, len) == 0, "C1: the last WRITE reads back intact");
    st = smb2_close(c, co.file_id);
    CHECK(st == ST_SUCCESS, "C1: CLOSE credits.bin -> 0x%08x", st);

    /* C2: a credit is a receive buffer the server keeps for this client, so
     * through the handshake, the WRITEs and the fragmented READ replies the
     * client must never have held more than the 255 it asked for. */
    CHECK(c->direct_send_credits_peak <= 255,
          "C2: the client never held more send credits than the 255 it asked for (%u)",
          c->direct_send_credits_peak);
} /* check_credit_stream */

/* C3: the server keeps the client at the number of credits its messages ask
 * for (CreditsRequested, MS-SMBD 3.1.5.8), granting the difference with each
 * message it sends: a client that starts asking for 8 is granted nothing
 * until it has spent down to that, and one that asks for 255 again is brought
 * straight back up. */
static void
check_credit_target(struct smb2_env *env)
{
    struct smb2_conn *c = open_session(env);

    c->direct_credits_requested = 8;
    for (int i = 0; i < 150; i++) {
        smb2_echo_barrier(c);                   /* two round trips each */
    }
    CHECK(c->direct_send_credits == 8,
          "C3: after 300 requests asking for 8 credits the client holds 8 (%u)",
          c->direct_send_credits);

    c->direct_credits_requested = 0;
    smb2_echo_barrier(c);
    CHECK(c->direct_send_credits == 255,
          "C3: asking for 255 again brings the client back to 255 (%u)",
          c->direct_send_credits);
} /* check_credit_target */

/* C5: the server spends a send credit on every message it sends and stops at
 * none (MS-SMBD 3.1.5.1).  It starts with none, and has only what the client
 * grants in the CreditsGranted of its own messages, which a Windows client
 * does a few at a time: 15 with its first message on a connection.  A reply
 * of more messages than that has to wait part way for the next grant.
 * Windows drops the connection, as a protocol violation, on the first message
 * that arrives without a credit, which is what a read of any size over a
 * signed session ran into: its data comes back inline, a megabyte in 129
 * messages.  Here the client keeps the server at 4 credits and reads 64 KiB
 * at a time, 9 messages a reply. */
static void
check_send_credits(struct smb2_env *env)
{
    struct smb2_conn      *c;
    struct smb2_create_out co;
    const uint32_t         len = 4 * 65536;
    uint32_t               st  = ST_SUCCESS, got, off;

    env->direct_grant_target = 4;
    c                        = open_session(env);

    st = smb2_create(c, "sendcredits.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "C5: CREATE sendcredits.bin -> 0x%08x", st);

    for (uint32_t i = 0; i < len; i++) {
        fragdata[i] = (uint8_t) (i ^ (i >> 8) ^ (i >> 16) ^ 0x5c);
    }
    for (off = 0; off < len && st == ST_SUCCESS; off += 65536) {
        got = 0;
        st  = smb2_write(c, co.file_id, off, fragdata + off, 65536, &got);
        if (got != 65536) {
            break;
        }
    }
    CHECK(st == ST_SUCCESS && off == len, "C5: %u bytes written (stopped at %u, 0x%08x)", len, off, st);

    memset(fragread, 0, len);
    for (off = 0; off < len; off += 65536) {
        got = 0;
        st  = smb2_read(c, co.file_id, off, 65536, fragread + off, &got);
        if (st != ST_SUCCESS || got != 65536 || c->direct_nfrag != 9) {
            break;
        }
    }
    CHECK(off == len && memcmp(fragread, fragdata, len) == 0,
          "C5: %u bytes read back intact in replies of 9 messages against 4 credits "
          "(stopped at %u, 0x%08x, %d messages)", len, off, st, c->direct_nfrag);
    CHECK(c->direct_rx_overdrafts == 0,
          "C5: every message the server sent had a send credit (%" PRIu64 " had none)",
          c->direct_rx_overdrafts);

    st = smb2_close(c, co.file_id);
    CHECK(st == ST_SUCCESS, "C5: CLOSE sendcredits.bin -> 0x%08x", st);

    env->direct_grant_target = 0;
} /* check_send_credits */

/* Send a 64 KiB READ of file_id on c without waiting for the reply, then run
 * the event loop until `want` messages of the reply have arrived and for
 * `settle_ms` more, so that any the server sends beyond them arrive too.
 * Returns how many messages of the reply are in. */
static int
read_then_pump(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    int               want,
    int               settle_ms)
{
    int      b        = smb2c_begin(c, SMB2_READ, 0);
    uint8_t *body     = c->sbuf + b;
    uint64_t deadline = smb2c_now_ms() + 5000;

    p16(body, 0, 49);                 /* StructureSize */
    body[2] = SMB2_HDR_SIZE + 16;     /* Padding: desired data offset (80) */
    p32(body, 4, 65536);              /* Length */
    p64(body, 8, 0);                  /* Offset */
    memcpy(body + 16, file_id, 16);   /* FileId */
    smb2c_send(c, 49);

    while (c->direct_rx_nfrag < want && !c->disconnected && smb2c_now_ms() < deadline) {
        smb2_pump(c->env);
    }

    deadline = smb2c_now_ms() + settle_ms;
    while (!c->disconnected && smb2c_now_ms() < deadline) {
        smb2_pump(c->env);
    }
    return c->direct_rx_nfrag;
} /* read_then_pump */

/* C7: a server out of send credits waits, for as long as it takes, and what it
 * was holding does not outlive the connection.  The client grants 4 credits
 * and then no more: the server sends 4 of a READ reply's 9 messages and
 * stops; the other 5 follow when the client grants again.  A second READ is
 * left like that and the client disconnects, which is a Windows client that
 * dropped the connection for a reason of its own, and the server has to let
 * go of the 5 messages it never sent (the leak check of a Debug build is what
 * sees it if not). */
static void
check_send_credit_wait(struct smb2_env *env)
{
    struct smb2_conn      *c, *c2;
    struct smb2_create_out co;
    uint32_t               st, got = 0;
    int                    n;

    env->direct_grant_target = 4;
    c                        = open_session(env);

    st = smb2_create(c, "sendwait.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "C7: CREATE sendwait.bin -> 0x%08x", st);
    st = smb2_write(c, co.file_id, 0, fragdata, 65536, &got);
    CHECK(st == ST_SUCCESS && got == 65536, "C7: WRITE 65536 -> 0x%08x count=%u", st, got);

    env->direct_grant_hold = 1;
    n                      = read_then_pump(c, co.file_id, 4, 100);
    CHECK(n == 4 && c->direct_rx_overdrafts == 0,
          "C7: with 4 credits and no further grant the server sent 4 of a reply's 9 messages "
          "and stopped (%d sent, %" PRIu64 " without a credit)", n, c->direct_rx_overdrafts);

    env->direct_grant_hold = 0;
    st                     = smb2c_wait(c);
    CHECK(st == ST_SUCCESS && c->direct_nfrag == 9 && c->direct_rx_overdrafts == 0,
          "C7: the other 5 followed once the client granted more (0x%08x, %d messages, "
          "%" PRIu64 " without a credit)", st, c->direct_nfrag, c->direct_rx_overdrafts);

    env->direct_grant_hold = 1;
    n                      = read_then_pump(c, co.file_id, 4, 20);
    smb2_conn_disconnect(c);
    env->direct_grant_hold   = 0;
    env->direct_grant_target = 0;

    c2 = open_session(env);
    smb2_echo_barrier(c2);
    CHECK(n == 4 && smb2c_check_live(c2),
          "C7: a client that disconnects with 5 messages of a reply unsent leaves the server "
          "serving others (%d sent before it left)", n);
} /* check_send_credit_wait */

/* C4: the negotiate grants what the client asks for, up to the 255 receive
 * credits the server gives any one connection. */
static void
check_credit_negotiate(struct smb2_env *env)
{
    struct smb2_conn *c;

    env->direct_negotiate_credits = 1000;
    c                             = open_direct(env, DIRECT_MAX_RECV);
    CHECK(c->direct_negotiated && c->direct_negotiate_granted == 255,
          "C4: a negotiate asking for 1000 credits is granted 255 (%u)", c->direct_negotiate_granted);

    env->direct_negotiate_credits = 16;
    c                             = open_direct(env, DIRECT_MAX_RECV);
    CHECK(c->direct_negotiated && c->direct_negotiate_granted == 16,
          "C4: a negotiate asking for 16 credits is granted 16 (%u)", c->direct_negotiate_granted);

    env->direct_negotiate_credits = 0;
} /* check_credit_negotiate */

/* D1: the client goes away with a request half sent.  The server must drop
 * the reassembly it had begun, and the checks at exit are what show the
 * buffer was released: libevpl aborts on a buffer still referenced, and in a
 * Debug build, where it only logs one, LeakSanitizer reports the reference's
 * trace record.  A keepalive after the fragment, answered before the
 * disconnect, shows the server had taken the fragment in. */
static void
check_abandoned_reassembly(struct smb2_env *env)
{
    struct smb2_conn *c5 = open_session(env);

    send_raw(c5, 255, 772, SMB2C_DIRECT_HDR, 1340, zeros, 1340);
    CHECK(keepalive_answered(c5),
          "D1: the server took in the first fragment (the keepalive after it was answered)");
    smb2_conn_disconnect(c5);
    check_server_serves(env, "D1");
} /* check_abandoned_reassembly */

/* Build, but do not send, a WRITE request of total bytes -- 112 of header and
 * body, the rest data -- to a file of c's own, and return where it starts.
 * The malformed-fragment cases carry it, so that a server which dispatched
 * what it had instead of closing the connection would answer: SUCCESS, or
 * ACCESS_DENIED on a signed session, since the request is not signed
 * (MS-SMB2 3.3.5.2.9).  Such a case then fails by timeout, rather than pass
 * because bytes that are not SMB2 got the connection closed anyway. */
static const uint8_t *
write_request(
    struct smb2_conn *c,
    uint32_t          total)
{
    struct smb2_create_out co;
    uint32_t               st;

    st = smb2_create(c, "malformed.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "CREATE malformed.bin -> 0x%08x", st);
    smb2c_build_write(c, co.file_id, 0, zeros, total - (SMB2_HDR_SIZE + 48));
    c->msg_id++;
    return c->sbuf + 4;
} /* write_request */

/* Messages MS-SMBD 3.1.5.8 says the receiver must terminate the connection
 * for, and fragments that contradict the size the first fragment announced.
 * Each runs on a fresh connection, which the server must close. */
static void
check_malformed(struct smb2_env *env)
{
    struct smb2_conn *b;
    const uint8_t    *w;
    int               e;

    /* M1: a 68-byte ECHO whose DataLength says 76, 8 bytes past the end of
     * the message. */
    b = open_session(env);
    e = smb2c_begin(b, SMB2_ECHO, 0);
    p16(b->sbuf + e, 0, 4);           /* StructureSize */
    b->msg_id++;
    send_raw(b, 255, 0, SMB2C_DIRECT_HDR, 76, b->sbuf + 4, 68);
    CHECK(expect_server_close(b), "M1: DataOffset + DataLength past the end of the message closes");

    /* M2: a 68-byte ECHO at offset 28, which is not 8-byte aligned.  The
     * message is 96 bytes, so it is in bounds. */
    b = open_session(env);
    e = smb2c_begin(b, SMB2_ECHO, 0);
    p16(b->sbuf + e, 0, 4);           /* StructureSize */
    b->msg_id++;
    send_raw(b, 255, 0, 28, 68, b->sbuf + 4, 68);
    CHECK(expect_server_close(b), "M2: a DataOffset that is not 8-byte aligned closes");

    /* M3: an ECHO whose CreditsRequested is 0. */
    b = open_session(env);
    e = smb2c_begin(b, SMB2_ECHO, 0);
    p16(b->sbuf + e, 0, 4);           /* StructureSize */
    b->msg_id++;
    send_raw(b, 0, 0, SMB2C_DIRECT_HDR, 68, b->sbuf + 4, 68);
    CHECK(expect_server_close(b), "M3: CreditsRequested of 0 closes");

    /* M4: DataLength + RemainingDataLength over MaxFragmentedSize. */
    b = open_session(env);
    send_raw(b, 255, 1048576 - 1340 + 1, SMB2C_DIRECT_HDR, 1340, zeros, 1340);
    CHECK(expect_server_close(b), "M4: a message over MaxFragmentedSize closes");

    /* M5: the second fragment's RemainingDataLength disagrees with the size
     * the first announced.  The fragments carry the start of a 300-byte
     * WRITE. */
    b = open_session(env);
    w = write_request(b, 300);
    send_raw(b, 255, 200, SMB2C_DIRECT_HDR, 100, w, 100);
    send_raw(b, 255, 50, SMB2C_DIRECT_HDR, 100, w + 100, 100);
    CHECK(expect_server_close(b), "M5: a fragment that changes the message size closes");

    /* M6: the message ends before the size the first fragment announced.  The
     * fragments carry the first 200 bytes of a 300-byte WRITE. */
    b = open_session(env);
    w = write_request(b, 300);
    send_raw(b, 255, 200, SMB2C_DIRECT_HDR, 100, w, 100);
    send_raw(b, 255, 0, SMB2C_DIRECT_HDR, 100, w + 100, 100);
    CHECK(expect_server_close(b), "M6: a truncated message closes");

    /* M7: the last fragment carries more than was announced: a 200-byte
     * WRITE, and 50 bytes past it. */
    b = open_session(env);
    w = write_request(b, 200);
    send_raw(b, 255, 100, SMB2C_DIRECT_HDR, 100, w, 100);
    send_raw(b, 255, 0, SMB2C_DIRECT_HDR, 150, w + 100, 150);
    CHECK(expect_server_close(b), "M7: a last fragment that overshoots closes");

    check_server_serves(env, "malformed messages");
} /* check_malformed */

/* The most a request may hold before a session exists on its connection:
 * what MS-SMB2 3.3.5.2 allows NEGOTIATE and SESSION_SETUP, the only requests
 * a peer has cause to send by then. */
#define PRESESSION_MAX (68 * 1024)

/* P1, P2: a peer that has not logged on cannot make the server set aside a
 * MaxFragmentedSize buffer.  On a connection with no session, a first
 * fragment announcing one byte over the limit closes it, and one announcing
 * exactly the limit is taken in.  F7 is the other half: on a connection with
 * a session, a request of 1 MiB goes through. */
static void
check_presession_limit(struct smb2_env *env)
{
    struct smb2_conn *p;

    p = open_direct(env, DIRECT_MAX_RECV);
    send_raw(p, 255, PRESESSION_MAX + 1 - 1340, SMB2C_DIRECT_HDR, 1340, zeros, 1340);
    CHECK(expect_server_close(p), "P1: a request over 68 KiB before a session exists closes");

    p = open_direct(env, DIRECT_MAX_RECV);
    send_raw(p, 255, PRESESSION_MAX - 1340, SMB2C_DIRECT_HDR, 1340, zeros, 1340);
    CHECK(keepalive_answered(p), "P2: a request of exactly 68 KiB before a session exists is taken in");
    smb2_conn_disconnect(p);

    check_server_serves(env, "the pre-session limit");
} /* check_presession_limit */

/* READ len bytes at offset 0, then check the data and the fragmentation: the
 * reply arrived in nfrag fragments, each but the final one carrying max_send
 * bytes and the final one carrying last bytes. */
static void
check_read(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          len,
    uint32_t          max_send,
    int               nfrag,
    uint32_t          last)
{
    uint32_t rlen = 0;
    uint32_t st   = smb2_read(c, fid, 0, len, rdbuf, &rlen);

    CHECK(st == ST_SUCCESS && rlen == len, "READ %u -> 0x%08x len=%u", len, st, rlen);
    CHECK(memcmp(rdbuf, pattern, len) == 0, "READ %u data intact", len);
    if (c->signing_on) {
        /* The harness already rejected a bad signature; this makes sure there
         * was one to check. */
        CHECK(g32(c->rbuf + 4, 16) & SMB2_FLAGS_SIGNED, "READ %u reply is signed", len);
    }
    CHECK(c->direct_nfrag == nfrag, "READ %u in %d fragment(s) (%d)", len, nfrag, c->direct_nfrag);
    CHECK(c->direct_nfrag > 0, "READ %u left a fragment record", len);
    if (c->direct_nfrag == 0) {
        return;
    }
    for (int i = 0; i + 1 < c->direct_nfrag; i++) {
        CHECK(c->direct_frag_len[i] == max_send, "fragment %d is full (%u)", i, c->direct_frag_len[i]);
    }
    CHECK(c->direct_frag_len[c->direct_nfrag - 1] == last, "last fragment %u (%u)", last,
          c->direct_frag_len[c->direct_nfrag - 1]);
} /* check_read */

/* COUNT unrelated READs of LEN bytes (the i-th at offset BASE + STEP * i) in
 * ONE compound.  The reply carries an iovec for each READ's header and body
 * and one for each memfs block its data touches. */
static void
check_compound_read(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    int               count,
    uint32_t          base,
    uint32_t          step,
    uint32_t          len)
{
    int      off, total, nrsp, i;
    int      one  = SMB2_HDR_SIZE + 16 + (int) len; /* a READ response */
    int      want = ((one + 7) & ~7) * (count - 1) + one;
    uint8_t *h, *body;

    /* Each request is a 64-byte header and a 49-byte body, padded to 120 so
     * the next header is 8-byte aligned; the last one is not padded. */
    total = 120 * (count - 1) + SMB2_HDR_SIZE + 49;
    memset(c->sbuf, 0, 4 + (size_t) total);

    for (i = 0; i < count; i++) {
        h    = c->sbuf + 4 + 120 * i;
        body = h + SMB2_HDR_SIZE;

        h[0] = 0xFE;
        h[1] = 'S';
        h[2] = 'M';
        h[3] = 'B';
        p16(h, 4, SMB2_HDR_SIZE);
        p16(h, 6, 1);                     /* CreditCharge */
        p16(h, 12, SMB2_READ);
        p16(h, 14, 256);                  /* CreditRequest */
        p32(h, 20, i + 1 < count ? 120 : 0); /* NextCommand */
        p64(h, 24, c->msg_id + (uint64_t) i);
        p32(h, 36, c->tree_id);
        p64(h, 40, c->session_id);

        p16(body, 0, 49);                 /* StructureSize */
        body[2] = SMB2_HDR_SIZE + 16;     /* Padding: desired data offset */
        p32(body, 4, len);                /* Length */
        p64(body, 8, base + step * (uint32_t) i); /* Offset */
        memcpy(body + 16, fid, 16);       /* FileId */
    }

    if (c->signing_on) {
        uint8_t sig[16];

        /* Each request in a compound is signed on its own, up to its
         * NextCommand (MS-SMB2 3.2.4.1.1), but smb2c_send signs its buffer as
         * one message: sign here and keep smb2c_send from signing again. */
        for (i = 0; i < count; i++) {
            h = c->sbuf + 4 + 120 * i;
            p32(h, 16, g32(h, 16) | SMB2_FLAGS_SIGNED);
            smb2w_sign(c->dialect, c->signing_alg, c->signing_key, h,
                       i + 1 < count ? 120 : SMB2_HDR_SIZE + 49, sig);
            memcpy(h + 48, sig, 16);
        }
        c->signing_on = 0;
        smb2c_send(c, total - SMB2_HDR_SIZE);
        c->signing_on = 1;
    } else {
        smb2c_send(c, total - SMB2_HDR_SIZE);
    }
    c->msg_id += (uint64_t) (count - 1);
    smb2c_wait(c);

    /* Walk the responses by NextCommand. */
    nrsp = 0;
    off  = 4;
    while (off + SMB2_HDR_SIZE + 16 <= c->rlen) {
        uint32_t st, dlen, next;
        uint8_t  doff;

        h    = c->rbuf + off;
        body = h + SMB2_HDR_SIZE;
        st   = g32(h, 8);
        next = g32(h, 20);
        doff = body[2];
        dlen = g32(body, 4);

        CHECK(nrsp < count && st == ST_SUCCESS && dlen == len &&
              off + doff + (int) len <= c->rlen &&
              memcmp(h + doff, pattern + base + step * (uint32_t) nrsp, len) == 0,
              "compound READ %d intact (0x%08x, %u bytes)", nrsp, st, dlen);
        if (c->signing_on) {
            CHECK(g32(h, 16) & SMB2_FLAGS_SIGNED, "compound READ %d reply is signed", nrsp);
        }
        nrsp++;
        if (next == 0) {
            break;
        }
        off += (int) next;
    }

    CHECK(nrsp == count, "compound READ: %d responses (%d)", count, nrsp);
    CHECK(c->rlen - 4 == want, "compound reply is %d bytes (%d)", want, c->rlen - 4);
} /* check_compound_read */

/* QUERY_INFO(FileAllInformation) of a file whose path is the longest the server
 * opens.  The reply is 8,362 bytes, most of them the name. */
#define LONG_PATH 4095

static void
check_long_name(struct smb2_conn *c)
{
    static char            path[LONG_PATH + 1];
    static uint8_t         info[100 + 2 * LONG_PATH];
    struct smb2_create_out f;
    uint32_t               st, len = 0, differ = 0;

    /* Directories of 200 characters each, then the file. */
    memset(path, 'n', LONG_PATH);
    for (int i = 200; LONG_PATH - i > 1; i += 201) {
        path[i] = 0;
        st      = smb2_create_opts(c, path, MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD,
                                   MBT_FILE_DIRECTORY_FILE, NULL, &f);
        CHECK(st == ST_SUCCESS, "CREATE of a directory %d characters deep -> 0x%08x", i, st);
        smb2_close(c, f.file_id);
        path[i] = '\\';
    }
    st = smb2_create(c, path, MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, NULL, &f);
    CHECK(st == ST_SUCCESS, "CREATE of a %d-character path -> 0x%08x", LONG_PATH, st);

    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, info, sizeof(info), &len);
    CHECK(st == ST_SUCCESS && len == sizeof(info) && g32(info, 96) == 2 * LONG_PATH,
          "QUERY_INFO of it -> 0x%08x, %u bytes, a name of %u", st, len, g32(info, 96));
    while (differ < LONG_PATH && g16(info, 100 + 2 * (int) differ) == (uint8_t) path[differ]) {
        differ++;
    }
    CHECK(differ == LONG_PATH, "the reply holds the whole name (%u characters of it)", differ);
    smb2_close(c, f.file_id);
} /* check_long_name */

/* With libevpl buffers of 256 KiB, an EA list of 300 KB does not fit the one
 * buffer a reply is written in.  The query is refused, on its own and behind
 * another request in a compound, and the connection goes on. */
static void
check_large_ea(
    struct smb2_conn *c,
    const uint8_t     fid[16])
{
    static uint8_t ea[12 + 60000];
    uint8_t        query[40] = { 0 };
    const uint8_t *h;
    uint32_t       st, next, len = 0, rlen = 0;

    memset(ea, 'e', sizeof(ea));
    p32(ea, 0, 0);                    /* NextEntryOffset */
    ea[4] = 0;                        /* Flags */
    ea[5] = 3;                        /* EaNameLength */
    p16(ea, 6, 60000);                /* EaValueLength */
    for (int i = 0; i < 5; i++) {
        snprintf((char *) ea + 8, 4, "EA%d", i);
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T, fid, ea, sizeof(ea));
        CHECK(st == ST_SUCCESS, "SET_INFO of EA %d, 60000 bytes -> 0x%08x", i, st);
    }
    st = smb2_query_info_len(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T, fid, 0, 1048576, NULL, 0, &len);
    CHECK(st == 0xC000009Au, "QUERY_INFO of all five -> 0x%08x", st);
    st = smb2_read(c, fid, 0, 16, rdbuf, &rlen);
    CHECK(st == ST_SUCCESS && rlen == 16 && memcmp(rdbuf, pattern, 16) == 0,
          "a READ after it -> 0x%08x, %u bytes", st, rlen);

    p16(query, 0, 41);                /* StructureSize */
    query[2] = SMB2_INFO_FILE_T;
    query[3] = SMB2_FILE_FULL_EA_INFO_T;
    p32(query, 4, 1048576);           /* OutputBufferLength */
    p32(query, 20, 1);                /* Flags: SL_RESTART_SCAN */
    memcpy(query + 24, fid, 16);
    smb2c_set_next_behind(c, SMB2_QUERY_INFO, query, sizeof(query));
    st   = smb2_read(c, fid, 0, 16, rdbuf, &rlen);
    next = g32(c->rbuf + 4, 20);
    CHECK(st == ST_SUCCESS && rlen == 16 && memcmp(rdbuf, pattern, 16) == 0 && next == 96,
          "a READ ahead of the query -> 0x%08x, %u bytes", st, rlen);
    if (next == 96) {
        h = c->rbuf + 4 + next;
        CHECK(c->rlen == 4 + 96 + SMB2_HDR_SIZE + 9 && g32(h, 8) == 0xC000009Au && g16(h, SMB2_HDR_SIZE) == 9,
              "the query behind it -> 0x%08x", g32(h, 8));
    }
    smb2_echo_barrier(c);
} /* check_large_ea */

/* SMB2 READ and WRITE Channel values (MS-SMB2 2.2.19, 2.2.21).  Both mean
 * "the data moves by RDMA, through the buffer descriptors in the request";
 * V1_INVALIDATE also asks the server to invalidate the first descriptor's
 * token remotely, which MS-SMBD 3.1.5.1 lets it skip.  Windows asks for
 * V1_INVALIDATE on every RDMA read and write once the dialect is 3.0.2 or
 * later. */
#define CHANNEL_RDMA_V1            1
#define CHANNEL_RDMA_V1_INVALIDATE 2

/* Allocate a len-byte client buffer the server can reach by one-sided RDMA,
 * and describe it at desc with ndesc SMB_DIRECT_BUFFER_DESCRIPTOR_V1s (MS-SMBD
 * 2.2.3.1): Offset, Token, Length.  The descriptors split the buffer into
 * consecutive pieces, as Windows describes a large buffer in pieces of up to
 * 1 MB.  The in-process transport performs the server's RDMA Read and Write
 * as a memcpy against registered memory, so the bytes really move through
 * the buffer. */
static uint8_t *
rdma_buffer(
    struct smb2_conn  *c,
    struct evpl_iovec *buf,
    uint32_t           len,
    uint32_t           ndesc,
    uint8_t           *desc)
{
    uint32_t token, piece, i;
    uint64_t addr;

    if (evpl_iovec_alloc(c->env->evpl, len, 4096, 1, 0, buf) != 1) {
        fprintf(stderr, "could not allocate a contiguous %u-byte RDMA buffer\n", len);
        exit(1);
    }
    evpl_rdma_get_address(c->env->evpl, c->bind, buf, &token, &addr);
    piece = len / ndesc;
    for (i = 0; i < ndesc; i++) {
        p64(desc + 16 * i, 0, addr + (uint64_t) piece * i);                      /* Offset */
        p32(desc + 16 * i, 8, token);                                            /* Token */
        p32(desc + 16 * i, 12, i + 1 < ndesc ? piece : len - piece * (ndesc - 1)); /* Length */
    }
    return evpl_iovec_data(buf);
} /* rdma_buffer */

/* READ len bytes at offset 0 with the given Channel and ndesc buffer
 * descriptors.  The data must arrive by RDMA Write into the client's buffer,
 * and the reply must carry none of it: DataLength 0 and DataRemaining len
 * (MS-SMB2 3.3.5.12).  The reply is still a whole READ response -- Windows
 * refuses one shorter than the 16-byte fixed body as an invalid response. */
static void
check_rdma_read(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          channel,
    uint32_t          len,
    uint32_t          ndesc)
{
    struct evpl_iovec buf;
    const uint8_t    *rb;
    uint8_t          *body, *data;
    uint32_t          st;
    int               b;

    b    = smb2c_begin(c, SMB2_READ, 0);
    body = c->sbuf + b;
    p16(body, 0, 49);                 /* StructureSize */
    p32(body, 4, len);                /* Length; Offset 0 */
    memcpy(body + 16, fid, 16);       /* FileId */
    p32(body, 36, channel);           /* Channel */
    p32(body, 40, len);               /* RemainingBytes: the length to read */
    p16(body, 44, SMB2_HDR_SIZE + 48); /* ReadChannelInfoOffset */
    p16(body, 46, 16 * ndesc);        /* ReadChannelInfoLength */
    data = rdma_buffer(c, &buf, len, ndesc, body + 48);
    memset(data, 0, len);

    st = smb2c_xfer(c, 48 + 16 * ndesc);
    rb = c->rbuf + 4 + SMB2_HDR_SIZE;
    CHECK(st == ST_SUCCESS, "RDMA READ %u, Channel %u, %u descriptors -> 0x%08x", len, channel, ndesc, st);
    if (st == ST_SUCCESS) {
        CHECK(c->rlen - 4 >= SMB2_HDR_SIZE + 16,
              "RDMA READ %u, Channel %u: the reply holds the whole fixed body (%d bytes)",
              len, channel, c->rlen - 4);
        CHECK(g32(rb, 4) == 0 && g32(rb, 8) == len,
              "RDMA READ %u, Channel %u: no data in the reply (DataLength %u, DataRemaining %u)",
              len, channel, g32(rb, 4), g32(rb, 8));
        /* DataOffset still names the (empty) Buffer field. */
        CHECK(rb[2] == SMB2_HDR_SIZE + 16, "RDMA READ %u, Channel %u: DataOffset %u (%u)",
              len, channel, SMB2_HDR_SIZE + 16, rb[2]);
    }
    CHECK(memcmp(data, pattern, len) == 0,
          "RDMA READ %u, Channel %u: data written into the client's buffer", len, channel);
    evpl_iovec_release(c->env->evpl, &buf);
} /* check_rdma_read */

/* READ 32768 bytes at off, where only avail are left before the end of the
 * file, with two descriptors of 16384: the data ends inside the first and the
 * second gets none.  The reply must still come, and count avail bytes. */
static void
check_rdma_short_read(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          channel,
    uint64_t          off,
    uint32_t          avail,
    const uint8_t    *want)
{
    struct evpl_iovec buf;
    const uint8_t    *rb;
    uint8_t          *body, *data;
    uint32_t          st;
    int               b;

    b    = smb2c_begin(c, SMB2_READ, 0);
    body = c->sbuf + b;
    p16(body, 0, 49);                 /* StructureSize */
    p32(body, 4, 32768);              /* Length */
    p64(body, 8, off);                /* Offset */
    memcpy(body + 16, fid, 16);       /* FileId */
    p32(body, 36, channel);           /* Channel */
    p32(body, 40, 32768);             /* RemainingBytes: the length to read */
    p16(body, 44, SMB2_HDR_SIZE + 48); /* ReadChannelInfoOffset */
    p16(body, 46, 32);                /* ReadChannelInfoLength */
    data = rdma_buffer(c, &buf, 32768, 2, body + 48);
    memset(data, 0, 32768);

    st = smb2c_xfer(c, 48 + 32);
    rb = c->rbuf + 4 + SMB2_HDR_SIZE;
    CHECK(st == ST_SUCCESS && g32(rb, 4) == 0 && g32(rb, 8) == avail,
          "RDMA READ 32768 with %u left, Channel %u -> 0x%08x DataLength %u DataRemaining %u",
          avail, channel, st, g32(rb, 4), g32(rb, 8));
    CHECK(memcmp(data, want, avail) == 0,
          "RDMA READ 32768 with %u left, Channel %u: data written into the client's buffer", avail, channel);
    evpl_iovec_release(c->env->evpl, &buf);
} /* check_rdma_short_read */

/* WRITE len bytes at off with the given Channel, as Windows sends an RDMA
 * write: no data in the request (Length and DataOffset 0), RemainingBytes
 * len, and ndesc buffer descriptors naming the client buffer the server must
 * RDMA Read the data from (MS-SMB2 2.2.21).  The reply must count len bytes,
 * and a plain READ must return what the buffer held. */
static void
check_rdma_write(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          channel,
    uint64_t          off,
    uint32_t          len,
    uint32_t          ndesc)
{
    struct evpl_iovec buf;
    uint8_t          *body, *data;
    uint32_t          st, count, rlen, i;
    int               b;

    b    = smb2c_begin(c, SMB2_WRITE, 0);
    body = c->sbuf + b;
    p16(body, 0, 49);                 /* StructureSize; DataOffset, Length 0 */
    p64(body, 8, off);                /* Offset */
    memcpy(body + 16, fid, 16);       /* FileId */
    p32(body, 32, channel);           /* Channel */
    p32(body, 36, len);               /* RemainingBytes: the length to write */
    p16(body, 40, SMB2_HDR_SIZE + 48); /* WriteChannelInfoOffset */
    p16(body, 42, 16 * ndesc);        /* WriteChannelInfoLength */
    data = rdma_buffer(c, &buf, len, ndesc, body + 48);
    for (i = 0; i < len; i++) {
        data[i] = (uint8_t) (pattern[i] ^ (0x50 + channel));
    }

    st    = smb2c_xfer(c, 48 + 16 * ndesc);
    count = st == ST_SUCCESS ? smb2c_write_count(c) : 0;
    CHECK(st == ST_SUCCESS && count == len,
          "RDMA WRITE %u at %" PRIu64 ", Channel %u, %u descriptors -> 0x%08x count=%u",
          len, off, channel, ndesc, st, count);

    rlen = 0;
    st   = smb2_read(c, fid, off, len, rdbuf, &rlen);
    CHECK(st == ST_SUCCESS && rlen == len && memcmp(rdbuf, data, len) == 0,
          "RDMA WRITE %u, Channel %u: read back intact (0x%08x, %u bytes)", len, channel, st, rlen);
    evpl_iovec_release(c->env->evpl, &buf);
} /* check_rdma_write */

/* Keepalives (MS-SMBD 3.1.5.8): a data-transfer message with
 * SMB_DIRECT_RESPONSE_REQUESTED must be answered promptly, or the peer's
 * idle timer tears the connection down.  The answer is checked after an ECHO
 * round trip: the transport keeps order and the server answers as it
 * receives, so an answer would have landed before the ECHO reply. */
static void
check_keepalives(struct smb2_conn *c)
{
    int n0;

    /* K1: an empty message asking for a response, as an idle peer's
     * keepalive timer sends it, gets exactly one empty message back: no
     * payload (DataOffset 0, 20 bytes), not asking for one in turn, and
     * granting credits. */
    n0 = c->direct_nempty;
    smb2_direct_send_empty(c, SMB2C_DIRECT_RESPONSE_REQUESTED);
    smb2_echo_barrier(c);
    CHECK(c->direct_nempty == n0 + 1, "K1: keepalive answered with one empty message (%d)",
          c->direct_nempty - n0);
    if (c->direct_nempty == n0 + 1) {
        CHECK(c->direct_empty_len == 20 && c->direct_empty_data_offset == 0,
              "K1: the answer is a bare header (%d bytes, DataOffset %u)",
              c->direct_empty_len, c->direct_empty_data_offset);
        CHECK(!(c->direct_empty_flags & SMB2C_DIRECT_RESPONSE_REQUESTED),
              "K1: the answer does not ask for a response (Flags 0x%04x)", c->direct_empty_flags);
        CHECK(c->direct_empty_credits_granted > 0, "K1: the answer grants credits (%u)",
              c->direct_empty_credits_granted);
    }

    /* K2: an empty message that does not ask for a response is a bare
     * credit grant, and nothing comes back. */
    n0 = c->direct_nempty;
    smb2_direct_send_empty(c, 0);
    smb2_echo_barrier(c);
    CHECK(c->direct_nempty == n0, "K2: an empty message without the flag is not answered (%d)",
          c->direct_nempty - n0);

    /* K3: the flag on a message that carries an SMB2 request: answered at
     * once, whether or not the request itself completes soon. */
    n0                   = c->direct_nempty;
    c->direct_next_flags = SMB2C_DIRECT_RESPONSE_REQUESTED;
    smb2_echo_barrier(c);
    CHECK(c->direct_nempty == n0 + 1, "K3: a request asking for a response is answered at once (%d)",
          c->direct_nempty - n0);

    /* K4: repeated keepalives on an idle connection are each answered. */
    n0 = c->direct_nempty;
    for (int i = 0; i < 3; i++) {
        smb2_direct_send_empty(c, SMB2C_DIRECT_RESPONSE_REQUESTED);
    }
    smb2_echo_barrier(c);
    CHECK(c->direct_nempty == n0 + 3, "K4: three keepalives, three answers (%d)", c->direct_nempty - n0);
} /* check_keepalives */

int
main(
    int   argc,
    char *argv[])
{
    struct smb2_env                 env;
    struct smb2_env_opts            opts     = { 0 };
    int                             smallbuf = argc > 1 && strcmp(argv[1], "smallbuf") == 0;
    const struct smb2_wire_profile *wire     = argc > 1 && !smallbuf ? smb2_wire_profile_find(argv[1]) : NULL;
    struct smb2_conn               *c, *c2, *c3, *c4, *bad;
    struct smb2_create_out          co, co2, co3, co4, cf;
    uint32_t                        st, count, off;
    uint8_t                         tail[4096];

    if (smallbuf) {
        /* 256 KiB buffers, so a request reassembled to 1 MiB spans several
         * iovecs.  Set before anything creates an evpl. */
        struct evpl_global_config *g = evpl_global_config_init();

        evpl_global_config_set_buffer_size(g, 262144);
        evpl_init(g);
    }

    for (uint32_t i = 0; i < DIRECT_FILE_SIZE; i++) {
        pattern[i] = (uint8_t) (i ^ (i >> 8) ^ (i >> 16));
    }

    opts.smb_direct       = 1;
    opts.memfs_block_size = 4096;
    smb2_env_open_wire(&env, &opts, wire);
    smb2_env_fs_setup(&env, "fs0");

    c = open_direct(&env, DIRECT_MAX_RECV);
    CHECK(c->direct_negotiated, "SMB Direct negotiate accepted");
    if (!c->direct_negotiated) {
        /* Nothing below can run on a connection the server refused. */
        smb2_env_stop(&env);
        fprintf(stderr, "SMB Direct negotiate failed\n");
        return 1;
    }
    CHECK(c->direct_peer_max_recv == 8192, "server MaxReceiveSize 8192 (%u)", c->direct_peer_max_recv);
    smb2_handshake(c);
    check_keepalives(c);

    st = smb2_create(c, "direct.bin", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "CREATE direct.bin -> 0x%08x", st);

    /* 16 WRITEs of 4096: the 8192-byte MaxReceiveSize is the default send
     * size, and a 4208-byte request fits one message with room to spare. */
    for (off = 0; off < DIRECT_FILE_SIZE; off += 4096) {
        count = 0;
        st    = smb2_write(c, co.file_id, off, pattern + off, 4096, &count);
        CHECK(st == ST_SUCCESS && count == 4096, "WRITE 4096 at %u -> 0x%08x count=%u",
              off, st, count);
    }

    /* R1: a reply well under MaxReceiveSize is one fragment, the whole
     * 88-byte READ response (80 bytes of header and body, 8 of data). */
    check_read(c, co.file_id, 8, DIRECT_MAX_SEND, 1, 88);

    /* Replies past MaxReceiveSize: every fragment but the last carries
     * DIRECT_MAX_SEND bytes, and memfs hands the data back as one iovec per
     * 4096-byte block, so most fragments span several reply iovecs. */
    check_read(c, co.file_id, 8088, DIRECT_MAX_SEND, 1, 8168);    /* R2: exactly one fragment */
    check_read(c, co.file_id, 8089, DIRECT_MAX_SEND, 2, 1);       /* R3: 1-byte tail (inline send on RDMA) */
    check_read(c, co.file_id, 13088, DIRECT_MAX_SEND, 2, 5000);   /* R4: tail between 4096 and max_send */
    check_read(c, co.file_id, 32768, DIRECT_MAX_SEND, 5, 176);    /* R5: fragments span 3 block iovecs */
    check_read(c, co.file_id, 65536, DIRECT_MAX_SEND, 9, 272);    /* R6 */

    /* A reply short enough for one fragment, 12 * 96 bytes, but with too many
     * iovecs for one send.  Its bytes sit in 2 * 12 iovecs (the one after the
     * last READ's data is empty), and a fragment carries at most 7 of them,
     * SMB_DIRECT_FRAGMENT_MAX_IOV less its header.  The fragment count pins
     * that limit, which the in-process transport would otherwise never notice:
     * unlike an RDMA device, it has no send-SGE budget to overrun. */
    check_compound_read(c, co.file_id, 12, 0, 16, 16);
    CHECK(c->direct_nfrag == 4, "a reply with too many iovecs for one send is split 4 ways (%d)", c->direct_nfrag);

    /* From offset 4095, 12290 bytes touch 5 blocks: a byte, three whole
     * blocks, a byte.  That is 6 iovecs a READ, and 64 READs are the most the
     * server takes in a compound. */
    check_compound_read(c, co.file_id, 43, 4095, 0, 12290);
    check_compound_read(c, co.file_id, 64, 4095, 0, 12290);

    check_long_name(c);
    if (smallbuf) {
        check_large_ea(c, co.file_id);
    }

    /* Data moved by RDMA under each RDMA channel value; the writes land past
     * DIRECT_FILE_SIZE, so every READ below still sees the pattern. */
    check_rdma_read(c, co.file_id, CHANNEL_RDMA_V1, 32768, 1);
    check_rdma_read(c, co.file_id, CHANNEL_RDMA_V1_INVALIDATE, 32768, 1);
    check_rdma_write(c, co.file_id, CHANNEL_RDMA_V1, DIRECT_FILE_SIZE, 32768, 1);
    check_rdma_write(c, co.file_id, CHANNEL_RDMA_V1_INVALIDATE, DIRECT_FILE_SIZE + 32768, 32768, 1);

    /* Nine descriptors is what Windows sends for the largest READ or WRITE
     * the server allows, 8 MB, from a buffer that is not page aligned: one
     * per megabyte and one for the overhang. */
    check_rdma_read(c, co.file_id, CHANNEL_RDMA_V1_INVALIDATE, 32768, 9);
    check_rdma_write(c, co.file_id, CHANNEL_RDMA_V1_INVALIDATE, DIRECT_FILE_SIZE + 65536, 32768, 9);

    /* The file now ends at DIRECT_FILE_SIZE + 98304, at the end of that
     * WRITE; read across the end, starting 4096 bytes before it. */
    for (uint32_t i = 0; i < 4096; i++) {
        tail[i] = (uint8_t) (pattern[28672 + i] ^ (0x50 + CHANNEL_RDMA_V1_INVALIDATE));
    }
    check_rdma_short_read(c, co.file_id, CHANNEL_RDMA_V1_INVALIDATE, DIRECT_FILE_SIZE + 98304 - 4096, 4096, tail);

    st = smb2_close(c, co.file_id);
    CHECK(st == ST_SUCCESS, "CLOSE -> 0x%08x", st);

    /* Requests split across several messages, as Windows sends them at its
     * 1364-byte send size: 1340 payload bytes per message.  First a whole
     * handshake that way, on a connection of its own. */
    check_fragmented_handshake(&env);                             /* H1 */

    st = smb2_create(c, "frag.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &cf);
    CHECK(st == ST_SUCCESS, "CREATE frag.bin -> 0x%08x", st);
    CHECK(c->direct_peer_max_frag == 1048576, "server MaxFragmentedSize 1048576 (%u)", c->direct_peer_max_frag);
    check_frag_write(c, cf.file_id, 1, 1228, 1364, 1, 1340);      /* F1: exactly one message */
    check_frag_write(c, cf.file_id, 2, 1229, 1364, 2, 1);         /* F2: a 1-byte last fragment */
    check_frag_write(c, cf.file_id, 3, 1250, 1364, 2, 22);        /* F3 */
    check_frag_write(c, cf.file_id, 4, 1291, 1364, 2, 63);        /* F4: largest tail the old check refused */
    check_frag_write(c, cf.file_id, 5, 1292, 1364, 2, 64);        /* F5: 64-byte last fragment */
    check_frag_write(c, cf.file_id, 6, 65536, 1364, 49, 1328);    /* F6: 49 fragments */
    check_frag_write(c, cf.file_id, 7, 1048460, 1364, 783, 692);  /* F7: 783 > 256 fragments, 4 bytes under MaxFragmentedSize */
    check_frag_write(c, cf.file_id, 8, 300, 25, 412, 1);          /* F8: 412 one-byte fragments */
    check_frag_set_security(c);                                   /* S1 */
    check_keepalive_mid_request(c, cf.file_id);                   /* K5 */
    st = smb2_close(c, cf.file_id);
    CHECK(st == ST_SUCCESS, "CLOSE frag.bin -> 0x%08x", st);

    check_abandoned_reassembly(&env);                             /* D1 */
    check_malformed(&env);                                        /* M1-M7 */
    check_presession_limit(&env);                                 /* P1, P2 */

    /* A second connection offering a small MaxReceiveSize, so every reply
     * larger than 1000 bytes fragments, the handshake's included. */
    c2 = open_direct(&env, 1024);
    CHECK(c2->direct_negotiated, "SMB Direct negotiate accepted at MaxReceiveSize 1024");
    smb2_handshake(c2);
    st = smb2_create(c2, "direct.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co2);
    CHECK(st == ST_SUCCESS, "re-open on the small-MTU connection -> 0x%08x", st);
    check_read(c2, co2.file_id, 4096, 1000, 5, 176);              /* R7: 4176 = 4 * 1000 + 176 */
    st = smb2_close(c2, co2.file_id);
    CHECK(st == ST_SUCCESS, "CLOSE on the small-MTU connection -> 0x%08x", st);

    /* Below the MS-SMBD minimum: refused, and the server keeps serving. */
    bad = open_direct(&env, 64);
    CHECK(!bad->direct_negotiated && bad->disconnected, "MaxReceiveSize 64 is refused");
    bad = open_direct(&env, 127);
    CHECK(!bad->direct_negotiated && bad->disconnected, "MaxReceiveSize 127 is refused");
    bad = open_direct(&env, 16);
    CHECK(!bad->direct_negotiated && bad->disconnected, "MaxReceiveSize 16 is refused");

    /* The minimum itself works: 104-byte fragments. */
    c3 = open_direct(&env, 128);
    CHECK(c3->direct_negotiated, "MaxReceiveSize 128 is accepted");
    smb2_handshake(c3);
    check_keepalives(c3);
    st = smb2_create(c3, "direct.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co3);
    CHECK(st == ST_SUCCESS, "open on the minimum-size connection -> 0x%08x", st);
    check_read(c3, co3.file_id, 1024, 104, 11, 64);               /* 1104 = 10 * 104 + 64 */
    st = smb2_close(c3, co3.file_id);
    CHECK(st == ST_SUCCESS, "CLOSE on the minimum-size connection -> 0x%08x", st);

    /* A peer that would take 64 KiB at once still gets the server's own size. */
    c4 = open_direct(&env, 65536);
    CHECK(c4->direct_negotiated, "MaxReceiveSize 65536 is accepted");
    smb2_handshake(c4);
    st = smb2_create(c4, "direct.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co4);
    CHECK(st == ST_SUCCESS, "open on the large-MTU connection -> 0x%08x", st);
    check_read(c4, co4.file_id, 32768, DIRECT_MAX_SEND, 5, 176);
    st = smb2_close(c4, co4.file_id);
    CHECK(st == ST_SUCCESS, "CLOSE on the large-MTU connection -> 0x%08x", st);

    /* Last, on a connection of its own: a server that fails it leaves the
     * client nothing to wait for but the hang guard. */
    check_credit_negotiate(&env);                                 /* C4 */
    check_credit_target(&env);                                    /* C3 */
    check_credit_stream(&env);                                    /* C1, C2 */
    check_send_credits(&env);                                     /* C5 */
    check_send_credit_wait(&env);                                 /* C7 */

    /* C6: and the same for every other connection this probe opened, which
     * kept the server at 255 credits. */
    CHECK(env.direct_rx_overdrafts == 0,
          "C6: no connection received a message the server had no send credit for (%" PRIu64 ")",
          env.direct_rx_overdrafts);

    smb2_env_stop(&env);

    if (failures) {
        fprintf(stderr, "%d SMB Direct check(s) FAILED\n", failures);
        return 1;
    }
    printf("all SMB Direct checks passed\n");
    return 0;
} /* main */
