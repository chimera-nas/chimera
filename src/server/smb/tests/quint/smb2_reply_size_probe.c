/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * Reply size probe.  The length of an SMB2 reply often depends on what is
 * stored: a path of up to 4,095 characters, an EA list, the target of a
 * symbolic link, a list of streams or of allocated ranges.  A compound holds
 * up to 64 such replies in one message.  Each row below asks for one kind of
 * variable-length reply, alone or in a compound, at sizes around the 8,192
 * bytes the server starts a reply with and at the largest size the protocol
 * or the server allows, and checks the content of every reply: its status, its
 * exact length, its data, and its place in the compound (NextCommand,
 * MessageId, 8-byte alignment).  An ECHO after each case shows the connection
 * still serves.  The last four rows are of requests the server refuses
 * instead: toolong, a CREATE whose name is too long or is not UTF-16;
 * refused, an IOCTL too short to parse and a CREATE that takes the status of the
 * one before it; copychunk_ahead, a COPYCHUNK over the limit ahead of other
 * requests; and symlink_unparsed, a CREATE of a name that is not ASCII behind a
 * link.
 *
 * usage: smb2_reply_size_probe [profile] [row]
 *
 * The profile is one of smb2_wire_profile_find's: "plain" by default,
 * "signed311" to have the signature of every reply checked, "encrypted311" to
 * have the replies come encrypted.  Without a row, all of them run.
 *
 * Every compound here is answered in at most 128 iovecs, the most the
 * in-process stream client takes in one message.  Compounds of READs, whose
 * replies carry many more, are in smb2_direct_probe.c.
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

#define MBT_FILE_OPEN_REPARSE_POINT 0x00200000u
#define ST_INFO_LENGTH_MISMATCH     0xC0000004u

#define MAX_ELEM                    64      /* the most requests the server takes in a compound */
#define PATH_LEN_MAX                4095    /* the longest path the server opens */
#define ALL_INFO_NAME               100     /* where FileAllInformation's name starts */

static char    path[PATH_LEN_MAX + 1];
static uint8_t bigbuf[70000];

/* A compound being built in c->sbuf, each element 8-byte aligned. */
struct compound {
    int n;
    int len;                /* bytes of SMB2 message so far */
    int off[MAX_ELEM];      /* where each element's header starts in it */
};

/* One element of the reply to a compound. */
struct reply {
    const uint8_t *hdr;
    uint32_t       len;     /* header, body, and the padding before the next */
    int            last;
};

static struct reply rsp[MAX_ELEM];

/* Append a request with a zeroed body of body_len bytes and return the body. */
static uint8_t *
compound_add(
    struct smb2_conn *c,
    struct compound  *cp,
    uint16_t          command,
    uint32_t          flags,
    int               body_len)
{
    uint8_t *msg = c->sbuf + 4;
    int      off = (cp->len + 7) & ~7;
    uint8_t *h   = msg + off;

    memset(msg + cp->len, 0, (size_t) (off - cp->len + SMB2_HDR_SIZE + body_len));
    if (cp->n) {
        p32(msg + cp->off[cp->n - 1], 20, (uint32_t) (off - cp->off[cp->n - 1])); /* NextCommand */
    }

    h[0] = 0xFE;
    h[1] = 'S';
    h[2] = 'M';
    h[3] = 'B';
    p16(h, 4, SMB2_HDR_SIZE);
    p16(h, 6, 1);                     /* CreditCharge */
    p16(h, 12, command);
    p16(h, 14, 256);                  /* CreditRequest */
    p32(h, 16, flags);
    p64(h, 24, c->msg_id + (uint64_t) cp->n);
    p32(h, 36, c->tree_id);
    p64(h, 40, c->session_id);

    cp->off[cp->n++] = off;
    cp->len          = off + SMB2_HDR_SIZE + body_len;
    return h + SMB2_HDR_SIZE;
} /* compound_add */

/* Send a compound, wait for the reply and cut it into rsp[].  Returns 1 if it
 * is well formed: one element per request, in order, each 8-byte aligned and
 * ending where the next begins, the last one at the end of the message, and
 * signed if the requests were. */
static int
compound_send(
    struct smb2_conn *c,
    struct compound  *cp)
{
    int            signing = c->signing_on;
    const uint8_t *h;
    uint8_t       *req, sig[16];
    uint64_t       mid  = c->msg_id;
    uint32_t       next = 0;
    int            off, i;

    /* Each request in a compound is signed on its own, up to its NextCommand
     * (MS-SMB2 3.2.4.1.1), but smb2c_send signs its buffer as one message:
     * sign here and keep smb2c_send from signing again.  A SESSION_SETUP is
     * for a new session (row_setup_ahead), which has no key yet. */
    for (i = 0; signing && i < cp->n; i++) {
        req = c->sbuf + 4 + cp->off[i];
        if (g16(req, 12) == SMB2_SESSION_SETUP) {
            continue;
        }
        p32(req, 16, g32(req, 16) | SMB2_FLAGS_SIGNED);
        smb2w_sign(c->dialect, c->signing_alg, c->signing_key, req,
                   (i + 1 < cp->n ? cp->off[i + 1] : cp->len) - cp->off[i], sig);
        memcpy(req + 48, sig, 16);
    }
    c->signing_on = 0;
    smb2c_send(c, cp->len - SMB2_HDR_SIZE);
    c->signing_on = signing;
    c->msg_id     = mid + (uint64_t) cp->n;
    smb2c_wait(c);

    if (c->rlen > SMB2C_BUFSZ) {
        printf("       the reply is %d bytes, more than the probe holds\n", c->rlen);
        return 0;
    }

    for (i = 0, off = 4; i < cp->n; i++, off += (int) next) {
        if (off + SMB2_HDR_SIZE > c->rlen) {
            printf("       reply %d: its header runs past the message\n", i);
            return 0;
        }
        h    = c->rbuf + off;
        req  = c->sbuf + 4 + cp->off[i];
        next = g32(h, 20);
        if (h[0] != 0xFE || h[1] != 'S' || h[2] != 'M' || h[3] != 'B' || g16(h, 4) != SMB2_HDR_SIZE ||
            g16(h, 12) != g16(req, 12) || g64(h, 24) != mid + (uint64_t) i ||
            !(g32(h, 16) & SMB2_FLAGS_SERVER_TO_REDIR)) {
            printf("       reply %d: not the header of the answer to request %d\n", i, i);
            return 0;
        }
        if (signing && g16(h, 12) != SMB2_SESSION_SETUP && !(g32(h, 16) & SMB2_FLAGS_SIGNED)) {
            printf("       reply %d: not signed\n", i);
            return 0;
        }
        if (!next != (i + 1 == cp->n) || (next & 7) || (next && next < SMB2_HDR_SIZE) ||
            off + (int) next > c->rlen) {
            printf("       reply %d of %d: NextCommand is %u\n", i, cp->n, next);
            return 0;
        }
        rsp[i].hdr  = h;
        rsp[i].len  = next ? next : (uint32_t) (c->rlen - off);
        rsp[i].last = !next;
    }
    return 1;
} /* compound_send */

/* Append a QUERY_INFO. */
static void
add_query(
    struct smb2_conn *c,
    struct compound  *cp,
    uint32_t          flags,
    uint8_t           type,
    uint8_t           cls,
    const uint8_t     fid[16],
    uint32_t          addl,
    uint32_t          out_len)
{
    uint8_t *body = compound_add(c, cp, SMB2_QUERY_INFO, flags, 40);

    p16(body, 0, 41);                 /* StructureSize */
    body[2] = type;
    body[3] = cls;
    p32(body, 4, out_len);            /* OutputBufferLength */
    p32(body, 16, addl);              /* AdditionalInformation */
    memcpy(body + 24, fid, 16);
} /* add_query */

/* Append a READ. */
static void
add_read(
    struct smb2_conn *c,
    struct compound  *cp,
    const uint8_t     fid[16],
    uint32_t          len)
{
    uint8_t *body = compound_add(c, cp, SMB2_READ, 0, 49);

    p16(body, 0, 49);                 /* StructureSize */
    body[2] = SMB2_HDR_SIZE + 16;     /* Padding: desired data offset */
    p32(body, 4, len);
    memcpy(body + 16, fid, 16);
} /* add_read */

/* Append an IOCTL with an input of in_len bytes. */
static void
add_ioctl(
    struct smb2_conn *c,
    struct compound  *cp,
    uint32_t          ctl_code,
    const uint8_t     fid[16],
    const void       *in,
    uint32_t          in_len,
    uint32_t          max_out)
{
    uint8_t *body = compound_add(c, cp, SMB2_IOCTL, 0, 56 + (int) in_len);

    p16(body, 0, 57);                 /* StructureSize */
    p32(body, 4, ctl_code);
    memcpy(body + 8, fid, 16);
    p32(body, 24, SMB2_HDR_SIZE + 56); /* InputOffset */
    p32(body, 28, in_len);            /* InputCount */
    p32(body, 36, SMB2_HDR_SIZE + 56); /* OutputOffset */
    p32(body, 44, max_out);           /* MaxOutputResponse */
    p32(body, 48, SMB2C_IOCTL_IS_FSCTL);
    if (in_len) {
        memcpy(body + 56, in, in_len);
    }
} /* add_ioctl */

/* Does the element end right after used bytes, but for the padding that aligns
 * the next one? */
static int
ends_at(
    const struct reply *r,
    uint32_t            used)
{
    return r->len == (r->last ? used : ((used + 7) & ~7u));
} /* ends_at */

/* The data of reply i, which must be a QUERY_INFO response with that status
 * and that much data, or NULL after saying what it is instead. */
static const uint8_t *
query_data(
    int      i,
    uint32_t status,
    uint32_t len)
{
    const struct reply *r    = &rsp[i];
    const uint8_t      *body = r->hdr + SMB2_HDR_SIZE;

    if (g32(r->hdr, 8) != status || r->len < SMB2_HDR_SIZE + 8 || g16(body, 0) != 9 ||
        g16(body, 2) != SMB2_HDR_SIZE + 8 || g32(body, 4) != len || !ends_at(r, SMB2_HDR_SIZE + 8 + len)) {
        printf("       reply %d: status 0x%08x, %u bytes, OutputBufferLength %u; wanted 0x%08x and %u\n",
               i, g32(r->hdr, 8), r->len, r->len >= SMB2_HDR_SIZE + 8 ? g32(body, 4) : 0, status, len);
        return NULL;
    }
    return body + 8;
} /* query_data */

/* The output of reply i, which must be a successful IOCTL response with that
 * much output, or NULL after saying what it is instead. */
static const uint8_t *
ioctl_data(
    int      i,
    uint32_t len)
{
    const struct reply *r    = &rsp[i];
    const uint8_t      *body = r->hdr + SMB2_HDR_SIZE;

    if (g32(r->hdr, 8) != ST_SUCCESS || r->len < SMB2_HDR_SIZE + 48 || g16(body, 0) != 49 ||
        g32(body, 32) != SMB2_HDR_SIZE + 48 || g32(body, 36) != len || !ends_at(r, SMB2_HDR_SIZE + 48 + len)) {
        printf("       reply %d: status 0x%08x, %u bytes, OutputCount %u; wanted %u\n",
               i, g32(r->hdr, 8), r->len, r->len >= SMB2_HDR_SIZE + 48 ? g32(body, 36) : 0, len);
        return NULL;
    }
    return body + 48;
} /* ioctl_data */

/* Is p the first len bytes of name in UTF-16LE? */
static int
is_name(
    const uint8_t *p,
    const char    *name,
    uint32_t       len)
{
    for (uint32_t i = 0; i < len; i++) {
        if (p[i] != (i & 1 ? 0 : (uint8_t) name[i / 2])) {
            printf("       the name differs at byte %u of %u\n", i, len);
            return 0;
        }
    }
    return 1;
} /* is_name */

/* Is reply i the whole FileAllInformation of the file called name? */
static int
is_all_info(
    int         i,
    const char *name)
{
    uint32_t       len = 2 * (uint32_t) strlen(name);
    const uint8_t *d   = query_data(i, ST_SUCCESS, ALL_INFO_NAME + len);

    return d && g32(d, 76) == MBT_FILE_ALL_ACCESS && /* AccessFlags */
           g32(d, ALL_INFO_NAME - 4) == len &&       /* FileNameLength */
           is_name(d + ALL_INFO_NAME, name, len);
} /* is_all_info */

/* Is reply i the whole FileNormalizedNameInformation of the file called name? */
static int
is_normalized_name(
    int         i,
    const char *name)
{
    uint32_t       len = 2 * (uint32_t) strlen(name);
    const uint8_t *d   = query_data(i, ST_SUCCESS, 4 + len);

    return d && g32(d, 0) == len && is_name(d + 4, name, len);
} /* is_normalized_name */

/* Open something the rest of a row needs; the probe ends if it cannot. */
static void
open_with(
    struct smb2_conn       *c,
    const char             *name,
    uint32_t                disposition,
    uint32_t                access,
    uint32_t                options,
    struct smb2_create_out *out)
{
    uint32_t st = smb2_create_opts(c, name, disposition, access, MBT_FILE_SHARE_RWD, options, NULL, out);

    if (st != ST_SUCCESS) {
        fprintf(stderr, "CREATE of a %zu-character name -> 0x%08x\n", strlen(name), st);
        smb2c_exit(1);
    }
} /* open_with */

/* Create or open a file for all access. */
static void
open_file(
    struct smb2_conn       *c,
    const char             *name,
    uint32_t                options,
    struct smb2_create_out *out)
{
    open_with(c, name, MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS, options, out);
} /* open_file */

/* Put a path of exactly len characters in path[]: directories of 200
 * characters each, which are created, and a leaf, which is not. */
static void
make_path(
    struct smb2_conn *c,
    int               len)
{
    struct smb2_create_out out;
    int                    off = 0;

    while (len - off > 250) {
        memset(path + off, 'a' + (off / 201) % 26, 200);
        off      += 200;
        path[off] = 0;
        open_file(c, path, MBT_FILE_DIRECTORY_FILE, &out);
        smb2_close(c, out.file_id);
        path[off++] = '\\';
    }
    memset(path + off, 'z', (size_t) (len - off));
    path[len] = 0;
} /* make_path */

/* One query of the name of a file with a path of len characters. */
static void
check_name(
    struct smb2_conn *c,
    uint8_t           cls,
    int               len)
{
    struct smb2_create_out f;
    struct compound        cp = { 0 };
    int                    ok;

    make_path(c, len);
    open_file(c, path, MBT_FILE_NON_DIRECTORY_FILE, &f);
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, cls, f.file_id, 0, 65536);
    ok = compound_send(c, &cp) &&
        (cls == SMB2_FILE_ALL_INFO_T ? is_all_info(0, path) : is_normalized_name(0, path));
    CHECK(ok, "class 0x%02x of a %d-character path, %d bytes of reply", cls, len, c->rlen - 4);
    smb2_echo_barrier(c);
    smb2_close(c, f.file_id);
} /* check_name */

static void
row_normalized(struct smb2_conn *c)
{
    check_name(c, SMB2_FILE_NORMALIZED_NAME_T, 300);
    check_name(c, SMB2_FILE_NORMALIZED_NAME_T, 4055);
    check_name(c, SMB2_FILE_NORMALIZED_NAME_T, 4056);
    check_name(c, SMB2_FILE_NORMALIZED_NAME_T, PATH_LEN_MAX);
} /* row_normalized */

static void
row_all(struct smb2_conn *c)
{
    check_name(c, SMB2_FILE_ALL_INFO_T, 300);
    check_name(c, SMB2_FILE_ALL_INFO_T, 4007);
    check_name(c, SMB2_FILE_ALL_INFO_T, 4008);
    check_name(c, SMB2_FILE_ALL_INFO_T, PATH_LEN_MAX);
} /* row_all */

/* A buffer too small for the name gets the part that fits, under
 * BUFFER_OVERFLOW (MS-SMB2 3.3.5.20.1).  FileNameLength still counts the whole
 * name. */
static void
row_smallbuf(struct smb2_conn *c)
{
    struct smb2_create_out f;
    struct compound        cp;
    const uint8_t         *d;

    make_path(c, PATH_LEN_MAX);
    open_file(c, path, MBT_FILE_NON_DIRECTORY_FILE, &f);

    memset(&cp, 0, sizeof(cp));
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_NORMALIZED_NAME_T, f.file_id, 0, 1024);
    d = compound_send(c, &cp) ? query_data(0, ST_BUFFER_OVERFLOW, 1024) : NULL;
    CHECK(d && g32(d, 0) == 2 * PATH_LEN_MAX && is_name(d + 4, path, 1020),
          "FileNormalizedNameInformation in 1024 bytes of buffer is cut to it");
    smb2_echo_barrier(c);

    memset(&cp, 0, sizeof(cp));
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 1024);
    d = compound_send(c, &cp) ? query_data(0, ST_BUFFER_OVERFLOW, 1024) : NULL;
    CHECK(d && g32(d, ALL_INFO_NAME - 4) == 2 * PATH_LEN_MAX &&
          is_name(d + ALL_INFO_NAME, path, 1024 - ALL_INFO_NAME),
          "FileAllInformation in 1024 bytes of buffer is cut to it");
    smb2_echo_barrier(c);
    smb2_close(c, f.file_id);
} /* row_smallbuf */

/* count queries of FileAllInformation of one file in a compound. */
static void
check_compound_all(
    struct smb2_conn *c,
    int               count,
    int               len)
{
    struct smb2_create_out f;
    struct compound        cp   = { 0 };
    int                    good = 0;

    make_path(c, len);
    open_file(c, path, MBT_FILE_NON_DIRECTORY_FILE, &f);
    for (int i = 0; i < count; i++) {
        add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);
    }
    if (compound_send(c, &cp)) {
        while (good < count && is_all_info(good, path)) {
            good++;
        }
    }
    CHECK(good == count, "%d of %d queries of a %d-character path in a compound, %d bytes of reply",
          good, count, len, c->rlen - 4);
    smb2_echo_barrier(c);
    smb2_close(c, f.file_id);
} /* check_compound_all */

static void
row_compound_all(struct smb2_conn *c)
{
    check_compound_all(c, 46, 1);
    check_compound_all(c, 47, 1);
    check_compound_all(c, MAX_ELEM, 1);
    check_compound_all(c, 40, 100);
    check_compound_all(c, MAX_ELEM, 100);
    check_compound_all(c, MAX_ELEM, PATH_LEN_MAX);
} /* row_compound_all */

/* count security queries in a compound, each answered with the descriptor a
 * query on its own gets. */
static void
check_compound_sd(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    int               count,
    const uint8_t    *sd,
    uint32_t          len)
{
    struct compound cp   = { 0 };
    const uint8_t  *d    = NULL;
    int             good = 0;

    for (int i = 0; i < count; i++) {
        add_query(c, &cp, 0, SMB2_INFO_SECURITY_T, 0, fid, SMB2_SEC_OWNER | SMB2_SEC_GROUP | SMB2_SEC_DACL, 65536);
    }
    if (compound_send(c, &cp)) {
        while (good < count && (d = query_data(good, ST_SUCCESS, len)) && memcmp(d, sd, len) == 0) {
            good++;
        }
    }
    CHECK(good == count, "%d of %d queries of a %u-byte security descriptor in a compound, %d bytes of reply",
          good, count, len, c->rlen - 4);
    smb2_echo_barrier(c);
} /* check_compound_sd */

/* ACEs for a descriptor just under the 4,096 bytes the server holds: two of
 * them do not fit the first 8,192 bytes of a reply.  Each has a SID of 13
 * sub-authorities. */
#define NACE     59
#define ACE_SIZE (8 + 8 + 4 * 13)

static void
row_compound_sd(struct smb2_conn *c)
{
    static struct smb2_sd_ace aces[NACE];
    static uint8_t            set[4096], sd[4096];
    struct smb2_create_out    f;
    struct smb2_sd            parsed;
    uint32_t                  st, len = 0;
    int                       n;

    open_file(c, "sd", MBT_FILE_NON_DIRECTORY_FILE, &f);
    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, f.file_id, SMB2_SEC_OWNER | SMB2_SEC_GROUP | SMB2_SEC_DACL,
                         sd, sizeof(sd), &len);
    CHECK(st == ST_SUCCESS && smb2_sd_parse(sd, len, &parsed) == 0 && parsed.have_owner && parsed.have_group &&
          parsed.have_dacl, "a security query on its own -> 0x%08x, %u bytes", st, len);
    check_compound_sd(c, f.file_id, 40, sd, len);
    check_compound_sd(c, f.file_id, MAX_ELEM, sd, len);

    for (int i = 0; i < NACE; i++) {
        aces[i].access_mask = MBT_FILE_ALL_ACCESS;
        snprintf(aces[i].sid, sizeof(aces[i].sid), "S-1-5-21-1-2-3-4-5-6-7-8-9-10-11-%d", 2000 + i);
    }
    n  = smb2_sd_build(set, sizeof(set), NULL, NULL, aces, NACE);
    st = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, f.file_id, SMB2_SEC_DACL, set, (uint32_t) n);
    CHECK(st == ST_SUCCESS, "SET_INFO of a DACL of %d ACEs -> 0x%08x", NACE, st);
    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, f.file_id, SMB2_SEC_OWNER | SMB2_SEC_GROUP | SMB2_SEC_DACL,
                         sd, sizeof(sd), &len);
    /* Both descriptors end with the ACEs. */
    CHECK(st == ST_SUCCESS && len > NACE * ACE_SIZE && n > NACE * ACE_SIZE &&
          memcmp(sd + len - NACE * ACE_SIZE, set + n - NACE * ACE_SIZE, NACE * ACE_SIZE) == 0,
          "a query of it on its own -> 0x%08x, %u bytes", st, len);
    check_compound_sd(c, f.file_id, MAX_ELEM, sd, len);
    smb2_close(c, f.file_id);
} /* row_compound_sd */

/* Append a CLOSE of fid, which a related request takes from the one before. */
static void
add_close_related(
    struct smb2_conn *c,
    struct compound  *cp,
    const uint8_t     fid[16])
{
    uint8_t *body = compound_add(c, cp, SMB2_CLOSE, SMB2_FLAGS_RELATED_OPERATIONS, 24);

    p16(body, 0, 24);                 /* StructureSize */
    memcpy(body + 8, fid, 16);
} /* add_close_related */

/* What a client sends to stat a path: CREATE, QUERY_INFO and CLOSE, related, so
 * that the last two work on the file the first one opens. */
static void
row_create_compound(struct smb2_conn *c)
{
    struct compound cp = { 0 };
    uint8_t         related[16], fid[16], *body;
    const uint8_t  *rb;
    int             ok;

    memset(related, 0xFF, sizeof(related));
    make_path(c, PATH_LEN_MAX);

    body = compound_add(c, &cp, SMB2_CREATE, 0, 56 + 2 * PATH_LEN_MAX);
    p16(body, 0, 57);                 /* StructureSize */
    p32(body, 4, 2);                  /* ImpersonationLevel */
    p32(body, 24, MBT_FILE_ALL_ACCESS);
    p32(body, 28, MBT_FILE_ATTRIBUTE_NORMAL);
    p32(body, 32, MBT_FILE_SHARE_RWD);
    p32(body, 36, MBT_FILE_OPEN_IF);
    p32(body, 40, MBT_FILE_NON_DIRECTORY_FILE);
    p16(body, 44, SMB2_HDR_SIZE + 56); /* NameOffset */
    p16(body, 46, 2 * PATH_LEN_MAX);  /* NameLength */
    utf16le(path, body + 56);

    add_query(c, &cp, SMB2_FLAGS_RELATED_OPERATIONS, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, related, 0, 65536);

    add_close_related(c, &cp, related);

    ok = compound_send(c, &cp);
    CHECK(ok, "CREATE + QUERY_INFO + CLOSE of a %d-character path is answered in full", PATH_LEN_MAX);
    if (!ok) {
        return;
    }
    rb = rsp[0].hdr + SMB2_HDR_SIZE;
    CHECK(g32(rsp[0].hdr, 8) == ST_SUCCESS && g16(rb, 0) == 89, "  the CREATE -> 0x%08x", g32(rsp[0].hdr, 8));
    memcpy(fid, rb + 64, 16);
    CHECK(is_all_info(1, path), "  the QUERY_INFO returns the whole name");
    CHECK(g32(rsp[2].hdr, 8) == ST_SUCCESS && rsp[2].len >= SMB2_HDR_SIZE + 60 &&
          g16(rsp[2].hdr + SMB2_HDR_SIZE, 0) == 60, "  the CLOSE -> 0x%08x", g32(rsp[2].hdr, 8));
    CHECK(smb2_close(c, fid) == ST_FILE_CLOSED, "  and it closed the file");
    smb2_echo_barrier(c);
} /* row_create_compound */

/* An EA of size bytes, written and read back. */
static void
check_ea(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          size)
{
    static uint8_t  ea[70000];
    struct compound cp = { 0 };
    uint32_t        len = 12 + size, st;
    const uint8_t  *d;

    memset(ea, 0, 12);
    ea[5] = 3;                        /* EaNameLength */
    p16(ea, 6, (uint16_t) size);      /* EaValueLength */
    memcpy(ea + 8, "BIG", 4);
    for (uint32_t i = 0; i < size; i++) {
        ea[12 + i] = (uint8_t) (i ^ (i >> 8) ^ size);
    }
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T, fid, ea, len);
    CHECK(st == ST_SUCCESS, "SET_INFO of a %u-byte EA -> 0x%08x", size, st);

    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T, fid, 0, 65536);
    /* SL_RESTART_SCAN, or the scan goes on after the EA the last one
     * returned. */
    p32(c->sbuf + 4 + SMB2_HDR_SIZE, 20, 1);
    d = compound_send(c, &cp) ? query_data(0, ST_SUCCESS, len) : NULL;
    CHECK(d && memcmp(d, ea, len) == 0, "the EA list of %u bytes comes back as written", len);
    smb2_echo_barrier(c);
} /* check_ea */

static void
row_ea(struct smb2_conn *c)
{
    struct smb2_create_out f;

    open_file(c, "ea", MBT_FILE_NON_DIRECTORY_FILE, &f);
    check_ea(c, f.file_id, 8000);
    check_ea(c, f.file_id, 8200);
    check_ea(c, f.file_id, 60000);
    smb2_close(c, f.file_id);
} /* row_ea */

/* The most streams with 3-character names the server lists, besides the
 * default one: it gathers the list in 4,096 bytes, 24 for the default stream
 * and 32 for each of these. */
#define NSTREAM 127

/* Is reply i a FileStreamInformation naming the default stream, then "000" to
 * "126" once each, in any order? */
static int
is_stream_list(int i)
{
    /* Entries are 24 bytes and the name, "::$DATA" or ":nnn:$DATA", and all
     * but the last are padded to 8 bytes. */
    uint32_t       len = 40 + 48 * (NSTREAM - 1) + 44, off = 0, next;
    const uint8_t *d   = query_data(i, ST_SUCCESS, len), *e;
    uint8_t        seen[NSTREAM] = { 0 };
    char           name[11];
    int            id;

    if (!d) {
        return 0;
    }
    for (int k = 0; k <= NSTREAM; k++, off += next) {
        e    = d + off;
        next = g32(e, 0);
        if (next != (k == 0 ? 40 : k < NSTREAM ? 48 : 0) || g64(e, 8) != 0) {
            printf("       stream %d: NextEntryOffset %u\n", k, next);
            return 0;
        }
        if (k == 0) {
            if (g32(e, 4) != 14 || !is_name(e + 24, "::$DATA", 14)) {
                return 0;
            }
            continue;
        }
        id = (e[26] - '0') * 100 + (e[28] - '0') * 10 + (e[30] - '0');
        if (g32(e, 4) != 20 || id < 0 || id >= NSTREAM || seen[id]++) {
            printf("       stream %d: name of %u bytes, number %d\n", k, g32(e, 4), id);
            return 0;
        }
        snprintf(name, sizeof(name), ":%03u:$DATA", (unsigned) id % 1000);
        if (!is_name(e + 24, name, 20)) {
            return 0;
        }
    }
    return 1;
} /* is_stream_list */

static void
row_streams(struct smb2_conn *c)
{
    struct smb2_create_out f, s;
    struct compound        cp;
    char                   name[16];
    uint32_t               st, len;
    int                    ok;

    open_file(c, "st", MBT_FILE_NON_DIRECTORY_FILE, &f);
    for (int i = 0; i < NSTREAM; i++) {
        snprintf(name, sizeof(name), "st:%03d", i);
        open_file(c, name, MBT_FILE_NON_DIRECTORY_FILE, &s);
        smb2_close(c, s.file_id);
    }

    memset(&cp, 0, sizeof(cp));
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_STREAM_INFO_T, f.file_id, 0, 65536);
    ok = compound_send(c, &cp) && is_stream_list(0);
    CHECK(ok, "%d streams are listed, %d bytes of reply", NSTREAM + 1, c->rlen - 4);
    smb2_echo_barrier(c);

    memset(&cp, 0, sizeof(cp));
    for (int i = 0; i < 4; i++) {
        add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_STREAM_INFO_T, f.file_id, 0, 65536);
    }
    ok = compound_send(c, &cp) && is_stream_list(0) && is_stream_list(1) && is_stream_list(2) && is_stream_list(3);
    CHECK(ok, "and four times in a compound, %d bytes of reply", c->rlen - 4);
    smb2_echo_barrier(c);

    /* With 15 short replies of 176 bytes ahead of it, it crosses the end of the
     * first 8,192 bytes. */
    memset(&cp, 0, sizeof(cp));
    for (int i = 0; i < 15; i++) {
        add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);
    }
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_STREAM_INFO_T, f.file_id, 0, 65536);
    ok = compound_send(c, &cp) && is_all_info(14, "st") && is_stream_list(15);
    CHECK(ok, "and after 15 short replies, %d bytes of reply", c->rlen - 4);
    smb2_echo_barrier(c);

    /* NSTREAM is the most: the server refuses to list one more. */
    open_file(c, "st:xyz", MBT_FILE_NON_DIRECTORY_FILE, &s);
    smb2_close(c, s.file_id);
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_STREAM_INFO_T, f.file_id, 0, NULL, 0, &len);
    CHECK(st == ST_INFO_LENGTH_MISMATCH, "one stream more is refused -> 0x%08x", st);
    smb2_close(c, f.file_id);
} /* row_streams */

/* A symbolic link's target, in UTF-16 units. */
struct target {
    uint16_t unit[4096];
    int      len;
};

static struct target target;

/* Make target len copies of unit, with a backslash every 101 if it is to be a
 * path of several components. */
static void
set_target(
    int      len,
    uint16_t unit,
    int      split)
{
    target.len = len;
    for (int i = 0; i < len; i++) {
        target.unit[i] = split && i % 101 == 100 ? '\\' : unit;
    }
} /* set_target */

/* Write the two names a symbolic link's reparse data and its error response
 * both end with: lengths, offsets, flags, then the target twice (MS-FSCC
 * 2.1.2.4).  Returns the length, 12 + 4 * target.len. */
static int
put_link_names(uint8_t *buf)
{
    int nlen = 2 * target.len;

    p16(buf, 0, 0);                   /* SubstituteNameOffset */
    p16(buf, 2, (uint16_t) nlen);     /* SubstituteNameLength */
    p16(buf, 4, (uint16_t) nlen);     /* PrintNameOffset */
    p16(buf, 6, (uint16_t) nlen);     /* PrintNameLength */
    p32(buf, 8, 1);                   /* SYMLINK_FLAG_RELATIVE */
    for (int i = 0; i < target.len; i++) {
        p16(buf, 12 + 2 * i, target.unit[i]);
        p16(buf, 12 + nlen + 2 * i, target.unit[i]);
    }
    return 12 + 2 * nlen;
} /* put_link_names */

/* Turn a new file into a symbolic link to target.  The reparse data it was
 * made with is left in bigbuf, and its length returned. */
static int
make_link(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out f;
    int                    len = put_link_names(bigbuf + 8);
    uint32_t               st;

    p32(bigbuf, 0, SMB2_IO_REPARSE_TAG_SYMLINK);
    p16(bigbuf, 4, (uint16_t) len);   /* ReparseDataLength */
    p16(bigbuf, 6, 0);                /* Reserved */

    open_file(c, name, MBT_FILE_NON_DIRECTORY_FILE, &f);
    st = smb2_ioctl(c, SMB2_FSCTL_SET_REPARSE_POINT, f.file_id, bigbuf, (uint32_t) (8 + len));
    CHECK(st == ST_SUCCESS, "%s made a link to a %d-character target -> 0x%08x", name, target.len, st);
    smb2_close(c, f.file_id);
    return 8 + len;
} /* make_link */

/* Write the error response to a CREATE of a name behind a link to target: the
 * body of the response, which carries the target for the client to resolve
 * (MS-SMB2 2.2.2.2.1).  Returns the length of the target's part, 24 less than
 * the body. */
static int
put_link_error(uint8_t *want)
{
    int len = put_link_names(want + 24);

    p16(want, 0, 9);                  /* StructureSize */
    p16(want, 2, 0);                  /* ErrorContextCount, Reserved */
    p32(want, 4, (uint32_t) (16 + len)); /* ByteCount */
    p32(want, 8, (uint32_t) (12 + len)); /* SymLinkLength */
    p32(want, 12, 0x4C4D5953);        /* SymLinkErrorTag */
    p32(want, 16, SMB2_IO_REPARSE_TAG_SYMLINK);
    p16(want, 20, (uint16_t) len);    /* ReparseDataLength */
    p16(want, 22, 4);                 /* UnparsedPathLength: "\x" */
    return len;
} /* put_link_error */

/* A CREATE of a name behind the link stops on it.  The error response carries
 * the target, for the client to resolve (MS-SMB2 2.2.2.2.1). */
static void
check_symlink_open(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out f;
    static uint8_t         want[8 + 16 + 12 + 4 * 4096];
    char                   behind[32];
    uint32_t               st;
    int                    len;

    make_link(c, name);

    len = put_link_error(want);
    snprintf(behind, sizeof(behind), "%s\\x", name);
    st = smb2_create(c, behind, MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, NULL, &f);
    CHECK(st == ST_STOPPED_ON_SYMLINK && c->rlen == 4 + SMB2_HDR_SIZE + 24 + len &&
          memcmp(c->rbuf + 4 + SMB2_HDR_SIZE, want, (size_t) (24 + len)) == 0,
          "CREATE of %s -> 0x%08x and the target, %d bytes of reply", behind, st, c->rlen - 4);
    if (c->signing_on) {
        CHECK(g32(c->rbuf + 4, 16) & SMB2_FLAGS_SIGNED, "  signed");
    }
    smb2_echo_barrier(c);
} /* check_symlink_open */

static void
row_symlink_open(struct smb2_conn *c)
{
    set_target(1000, 't', 1);
    check_symlink_open(c, "lo1");
    set_target(2100, 't', 1);
    check_symlink_open(c, "lo2");
    set_target(4000, 't', 1);
    check_symlink_open(c, "lo3");
    set_target(1300, 0x00E9, 0);
    check_symlink_open(c, "lo4");
} /* row_symlink_open */

/* The link's reparse data comes back as it was set. */
static void
check_symlink_get(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out f;
    struct compound        cp  = { 0 };
    uint32_t               len = (uint32_t) make_link(c, name);
    const uint8_t         *d;

    /* The link itself opens only for its attributes: it has no data. */
    open_with(c, name, MBT_FILE_OPEN, MBT_FILE_READ_ATTRIBUTES, MBT_FILE_OPEN_REPARSE_POINT, &f);
    add_ioctl(c, &cp, SMB2_FSCTL_GET_REPARSE_POINT, f.file_id, NULL, 0, 65536);
    d = compound_send(c, &cp) ? ioctl_data(0, len) : NULL;
    CHECK(d && memcmp(d, bigbuf, len) == 0, "FSCTL_GET_REPARSE_POINT of %s returns its %u bytes", name, len);
    smb2_echo_barrier(c);
    smb2_close(c, f.file_id);
} /* check_symlink_get */

static void
row_symlink_get(struct smb2_conn *c)
{
    set_target(1000, 't', 1);
    check_symlink_get(c, "lg1");
    set_target(2100, 't', 1);
    check_symlink_get(c, "lg2");
    set_target(4000, 't', 1);
    check_symlink_get(c, "lg3");
    set_target(1300, 0x00E9, 0);
    check_symlink_get(c, "lg4");
} /* row_symlink_get */

/* A file with data in every other block (main sets the block size), so that it
 * has NRANGE allocated ranges: the most the server returns. */
#define NRANGE     256
#define BLOCK_SIZE 4096

static void
row_ranges(struct smb2_conn *c)
{
    struct smb2_create_out f;
    struct compound        cp = { 0 };
    const uint8_t         *d;
    uint8_t                in[16];
    uint32_t               st = ST_SUCCESS, count = 0;
    int                    good = 0, i, k;

    open_file(c, "ranges", MBT_FILE_NON_DIRECTORY_FILE, &f);
    memset(bigbuf, 'r', BLOCK_SIZE);
    for (i = 0; i < NRANGE && st == ST_SUCCESS; i++) {
        st = smb2_write(c, f.file_id, (uint64_t) i * 2 * BLOCK_SIZE, bigbuf, BLOCK_SIZE, &count);
    }
    CHECK(st == ST_SUCCESS, "%d WRITEs with holes between them -> 0x%08x", NRANGE, st);

    p64(in, 0, 0);                    /* FileOffset */
    p64(in, 8, NRANGE * 2 * BLOCK_SIZE); /* Length */
    for (i = 0; i < 4; i++) {
        add_ioctl(c, &cp, SMB2_FSCTL_QUERY_ALLOCATED_RANGES, f.file_id, in, sizeof(in), 65536);
    }
    if (compound_send(c, &cp)) {
        for (i = 0; i < 4 && (d = ioctl_data(i, 16 * NRANGE)); i++) {
            for (k = 0; k < NRANGE; k++) {
                if (g64(d, 16 * k) != (uint64_t) k * 2 * BLOCK_SIZE || g64(d, 16 * k + 8) != BLOCK_SIZE) {
                    printf("       reply %d: range %d is wrong\n", i, k);
                    break;
                }
            }
            good += k == NRANGE;
        }
    }
    CHECK(good == 4, "FSCTL_QUERY_ALLOCATED_RANGES of %d ranges, %d of 4 in a compound, %d bytes of reply",
          NRANGE, good, c->rlen - 4);
    smb2_echo_barrier(c);
    smb2_close(c, f.file_id);
} /* row_ranges */

/* The server has one interface to report (main sets it). */
static void
row_interfaces(struct smb2_conn *c)
{
    struct compound cp = { 0 };
    uint8_t         none[16], want[152] = { 0 };
    const uint8_t  *d;
    int             good = 0;

    /* NETWORK_INTERFACE_INFO (MS-SMB2 2.2.32.5) of 127.0.0.1. */
    p32(want, 4, 1);                  /* IfIndex */
    p32(want, 8, 2);                  /* Capability: RDMA_CAPABLE */
    p16(want, 24, 2);                 /* SockAddr: AF_INET */
    want[28] = 127;
    want[31] = 1;

    memset(none, 0xFF, sizeof(none));
    for (int i = 0; i < MAX_ELEM; i++) {
        add_ioctl(c, &cp, SMB2_FSCTL_QUERY_NETWORK_INTERFACE_INFO, none, NULL, 0, 65536);
    }
    if (compound_send(c, &cp)) {
        while (good < MAX_ELEM && (d = ioctl_data(good, sizeof(want))) && g64(d, 16) != 0 &&
               memcmp(d, want, 16) == 0 && memcmp(d + 24, want + 24, sizeof(want) - 24) == 0) {
            good++;
        }
    }
    CHECK(good == MAX_ELEM, "FSCTL_QUERY_NETWORK_INTERFACE_INFO, %d of %d in a compound, %d bytes of reply",
          good, MAX_ELEM, c->rlen - 4);
    smb2_echo_barrier(c);
} /* row_interfaces */

/* The most changes the server returns in one reply. */
#define NCHANGE 16

/* A name of len characters that starts with prefix and ends with id. */
static void
long_name(
    char       *out,
    const char *prefix,
    int         len,
    int         id)
{
    int n = (int) strlen(prefix);

    memcpy(out, prefix, (size_t) n);
    memset(out + n, 'n', (size_t) (len - 3));
    snprintf(out + n + len - 3, 4, "%03u", (unsigned) id % 1000);
} /* long_name */

/* Ask for the changes to a directory some of which are pending, so that the
 * answer is immediate.  Returns the number of bytes of records, or -1. */
static int
pending_changes(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          status)
{
    const uint8_t *body = c->rbuf + 4 + SMB2_HDR_SIZE;
    uint32_t       len;

    smb2c_post_change_notify(c, fid, 0, 16384, SMB2_NOTIFY_CHANGE_FILE_NAME);
    if (smb2c_wait(c) != status || g16(body, 0) != 9 || c->rlen < 4 + SMB2_HDR_SIZE + 8 ||
        (c->signing_on && !(g32(c->rbuf + 4, 16) & SMB2_FLAGS_SIGNED))) {
        printf("       CHANGE_NOTIFY -> 0x%08x, %d bytes\n", g32(c->rbuf + 4, 8), c->rlen - 4);
        return -1;
    }
    len = g32(body, 4);
    if (len && (g16(body, 2) != SMB2_HDR_SIZE + 8 || c->rlen != 4 + SMB2_HDR_SIZE + 8 + (int) len)) {
        printf("       CHANGE_NOTIFY: %u bytes of records in a reply of %d\n", len, c->rlen - 4);
        return -1;
    }
    return (int) len;
} /* pending_changes */

/* Is the record at off a change of that kind to that name?  Moves off to the
 * next record. */
static int
is_change(
    const uint8_t *d,
    uint32_t      *off,
    uint32_t       action,
    const char    *name,
    int            last)
{
    const uint8_t *e    = d + *off;
    uint32_t       nlen = 2 * (uint32_t) strlen(name);

    *off += g32(e, 0);
    return g32(e, 0) == (last ? 0 : 12 + nlen) && g32(e, 4) == action && g32(e, 8) == nlen &&
           is_name(e + 12, name, nlen);
} /* is_change */

static void
row_notify(struct smb2_conn *c)
{
    struct smb2_create_out dir, f, files[NCHANGE];
    struct smb2_notify_msg first;
    const uint8_t         *d = c->rbuf + 4 + SMB2_HDR_SIZE + 8;
    char                   name[256], to[256];
    uint64_t               async_id;
    uint32_t               st = ST_SUCCESS, off = 0;
    int                    i, len, good = 0;

    /* Without DELETE access, which would keep the renames below out of it. */
    open_with(c, "dir", MBT_FILE_OPEN_IF, MBT_FILE_READ_DATA, MBT_FILE_DIRECTORY_FILE, &dir);

    /* The first request starts the watch, and waits for a change. */
    smb2c_post_change_notify(c, dir.file_id, 0, 16384, SMB2_NOTIFY_CHANGE_FILE_NAME);
    smb2_quiesce(c->env);
    async_id = c->last_async_id;
    open_file(c, "dir\\first", MBT_FILE_NON_DIRECTORY_FILE, &f);
    smb2_close(c, f.file_id);
    smb2_quiesce(c->env);
    CHECK(smb2_conn_take_notify(c, async_id, &first) && first.status == ST_SUCCESS && first.nrec == 1,
          "a CHANGE_NOTIFY with nothing pending is answered by the first change");

    /* 60 pending changes are more than the server keeps.  The answer is to list
     * the directory again, until the ones it kept are gone: two replies. */
    for (i = 0; i < 60; i++) {
        long_name(name, "dir\\", 100, i);
        open_file(c, name, MBT_FILE_NON_DIRECTORY_FILE, &f);
        smb2_close(c, f.file_id);
    }
    CHECK(pending_changes(c, dir.file_id, ST_NOTIFY_ENUM_DIR) == 0 &&
          pending_changes(c, dir.file_id, ST_NOTIFY_ENUM_DIR) == 0,
          "CHANGE_NOTIFY with 60 changes pending -> NOTIFY_ENUM_DIR");
    smb2_echo_barrier(c);

    /* As many as one reply takes, with 200-character names. */
    for (i = 0; i < NCHANGE; i++) {
        long_name(name, "dir\\", 200, 100 + i);
        open_file(c, name, MBT_FILE_NON_DIRECTORY_FILE, &files[i]);
    }
    len = pending_changes(c, dir.file_id, ST_SUCCESS);
    for (i = 0; len == NCHANGE * 412 && i < NCHANGE; i++) {
        long_name(name, "", 200, 100 + i);
        good += is_change(d, &off, MBT_FILE_ACTION_ADDED, name, i + 1 == NCHANGE);
    }
    CHECK(good == NCHANGE, "CHANGE_NOTIFY with %d files added, %d bytes of records", NCHANGE, len);
    smb2_echo_barrier(c);

    /* A rename is two records, so these are the longest reply. */
    for (i = 0; i < NCHANGE && st == ST_SUCCESS; i++) {
        long_name(to, "dir\\", 200, 200 + i);
        st = smb2_rename(c, files[i].file_id, to, 0);
    }
    CHECK(st == ST_SUCCESS, "%d renames -> 0x%08x", NCHANGE, st);
    len = pending_changes(c, dir.file_id, ST_SUCCESS);
    for (i = 0, good = 0, off = 0; len == NCHANGE * 2 * 412 && i < NCHANGE; i++) {
        long_name(name, "", 200, 100 + i);
        long_name(to, "", 200, 200 + i);
        good += is_change(d, &off, MBT_FILE_ACTION_RENAMED_OLD_NAME, name, 0) &&
            is_change(d, &off, MBT_FILE_ACTION_RENAMED_NEW_NAME, to, i + 1 == NCHANGE);
    }
    CHECK(good == NCHANGE, "CHANGE_NOTIFY with %d files renamed, %d bytes of records", NCHANGE, len);
    smb2_echo_barrier(c);

    for (i = 0; i < NCHANGE; i++) {
        smb2_close(c, files[i].file_id);
    }
    smb2_close(c, dir.file_id);
} /* row_notify */

/* A READ whose data travels in an iovec of its own, then a long name.  With 16
 * bytes the READ response needs no padding; with 13 it does. */
static void
check_after_read(
    struct smb2_conn *c,
    const uint8_t     fid[16],
    uint32_t          len)
{
    struct compound cp = { 0 };
    const uint8_t  *rb;
    int             ok;

    add_read(c, &cp, fid, len);
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, fid, 0, 65536);
    ok = compound_send(c, &cp);
    rb = ok ? rsp[0].hdr + SMB2_HDR_SIZE : NULL;
    CHECK(ok && g32(rsp[0].hdr, 8) == ST_SUCCESS && g16(rb, 0) == 17 && rb[2] == SMB2_HDR_SIZE + 16 &&
          g32(rb, 4) == len && ends_at(&rsp[0], SMB2_HDR_SIZE + 16 + len) &&
          memcmp(rb + 16, "0123456789abcdef", len) == 0, "a READ of %u bytes ahead of a query", len);
    CHECK(ok && is_all_info(1, path), "  and the query returns the whole name");
    smb2_echo_barrier(c);
} /* check_after_read */

static void
row_after_read(struct smb2_conn *c)
{
    struct smb2_create_out f;
    uint32_t               count = 0, st;

    make_path(c, PATH_LEN_MAX);
    open_file(c, path, MBT_FILE_NON_DIRECTORY_FILE, &f);
    st = smb2_write(c, f.file_id, 0, "0123456789abcdef", 16, &count);
    CHECK(st == ST_SUCCESS && count == 16, "WRITE -> 0x%08x", st);
    check_after_read(c, f.file_id, 16);
    check_after_read(c, f.file_id, 13);
    smb2_close(c, f.file_id);
} /* row_after_read */

/* A failed query between two that return a long name: the error response is
 * the bare 9-byte one. */
static void
row_error_between(struct smb2_conn *c)
{
    struct smb2_create_out f, closed;
    struct compound        cp = { 0 };
    const uint8_t         *h;
    int                    ok;

    open_file(c, "closed", MBT_FILE_NON_DIRECTORY_FILE, &closed);
    smb2_close(c, closed.file_id);
    make_path(c, PATH_LEN_MAX);
    open_file(c, path, MBT_FILE_NON_DIRECTORY_FILE, &f);

    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, closed.file_id, 0, 65536);
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);
    ok = compound_send(c, &cp);
    CHECK(ok && is_all_info(0, path), "a query of a long name");
    h = ok ? rsp[1].hdr : NULL;
    CHECK(ok && g32(h, 8) == ST_FILE_CLOSED && g16(h, SMB2_HDR_SIZE) == 9 && g32(h, SMB2_HDR_SIZE + 4) == 0 &&
          ends_at(&rsp[1], SMB2_HDR_SIZE + 9), "  then one on a closed FileId -> 0x%08x", ok ? g32(h, 8) : 0);
    CHECK(ok && is_all_info(2, path), "  then the long name again");
    smb2_echo_barrier(c);
    smb2_close(c, f.file_id);
} /* row_error_between */

/* Append a SESSION_SETUP of a new session, with the n bytes of blob as its
 * security token. */
static void
add_setup(
    struct smb2_conn *c,
    struct compound  *cp,
    const uint8_t    *blob,
    int               n)
{
    uint8_t *body = compound_add(c, cp, SMB2_SESSION_SETUP, 0, 24 + n);

    p32(body - SMB2_HDR_SIZE, 36, 0); /* TreeId */
    p64(body - SMB2_HDR_SIZE, 40, 0); /* SessionId: a new session */
    p16(body, 0, 25);                 /* StructureSize */
    body[3] = 1;                      /* SecurityMode: SIGNING_ENABLED */
    p16(body, 12, SMB2_HDR_SIZE + 24); /* SecurityBufferOffset */
    p16(body, 14, (uint16_t) n);      /* SecurityBufferLength */
    memcpy(body + 24, blob, (size_t) n);
} /* add_setup */

/* The first leg of a second logon, with queries of the session there is behind
 * it in the same compound.  The keys of an SMB 3.1.1 session are derived from a
 * hash of the messages of its logon (MS-SMB2 3.3.5.5.3), this reply included:
 * the new session works only if server and client hashed all of it. */
static void
row_setup_ahead(struct smb2_conn *c)
{
    const struct smb2_wire_profile *w = c->wire;
    struct smb2_create_out          f;
    struct compound                 cp = { 0 };
    uint8_t                         blob[2048], hash[SMB2W_PREAUTH_HASH_SIZE];
    const uint8_t                  *rb;
    uint32_t                        st;
    int                             n, ok;

    if (!c->signing_on) {
        printf("skip - the profile has no signing key to check\n");
        return;
    }
    make_path(c, PATH_LEN_MAX);
    open_file(c, path, MBT_FILE_NON_DIRECTORY_FILE, &f);

    n = smb2w_ntlm_negotiate(blob, 0, !w->no_key_exch);
    add_setup(c, &cp, blob, n);
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);

    ok = compound_send(c, &cp);
    CHECK(ok && g32(rsp[0].hdr, 8) == ST_MORE_PROCESSING_REQUIRED && is_all_info(1, path) && is_all_info(2, path),
          "the first leg of a logon, ahead of two queries, %d bytes of reply", c->rlen - 4);
    if (!ok || g32(rsp[0].hdr, 8) != ST_MORE_PROCESSING_REQUIRED) {
        return;
    }

    c->session_id = g64(rsp[0].hdr, 40);
    c->signing_on = 0;                /* until the logon gives the new session its key */
    rb            = rsp[0].hdr + SMB2_HDR_SIZE;
    n             = smb2w_ntlm_auth_ntlmv2(rsp[0].hdr + g16(rb, 4), g16(rb, 6), SMB2W_USER, SMB2W_PASSWORD,
                                           w->winbind_domain ? w->winbind_domain : SMB2W_DOMAIN,
                                           !w->no_key_exch, blob, c->session_key);
    st = smb2c_session_setup_leg_capture(c, blob, n, hash);
    CHECK(st == ST_SUCCESS, "  its last leg -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        smb2c_arm_protection(c, hash);
        smb2_echo_barrier(c);
        CHECK(g32(c->rbuf + 4, 16) & SMB2_FLAGS_SIGNED, "  and the new session signs as the client expects");
    }
} /* row_setup_ahead */

/* A logon that is refused, ahead of two queries in the same message.  Its reply
 * is not a multiple of 8 bytes long, so it is padded to put the next header
 * where NextCommand says. */
static void
row_setup_refused(struct smb2_conn *c)
{
    static const uint8_t   bad[8] = "garbage";
    struct smb2_create_out f;
    struct compound        cp = { 0 };
    int                    ok;

    open_file(c, "refused", MBT_FILE_NON_DIRECTORY_FILE, &f);
    add_setup(c, &cp, bad, sizeof(bad));
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);

    ok = compound_send(c, &cp);
    CHECK(ok, "a refused logon, ahead of two queries, is answered at the offsets NextCommand gives");
    if (ok) {
        CHECK(g32(rsp[0].hdr, 8) != ST_SUCCESS && g32(rsp[0].hdr, 8) != ST_MORE_PROCESSING_REQUIRED &&
              (rsp[0].len & 7) == 0, "  the logon -> 0x%08x, %u bytes", g32(rsp[0].hdr, 8), rsp[0].len);
        CHECK(is_all_info(1, "refused") && is_all_info(2, "refused"), "  and both queries are answered");
    }
    smb2_echo_barrier(c);
    smb2_close(c, f.file_id);
} /* row_setup_refused */

/* The most requests in a message, all of them logons, on a connection that has
 * negotiated and not logged on. */
static void
row_before_logon(struct smb2_conn *c)
{
    struct smb2_conn *n  = smb2_conn_open(c->env);
    struct compound   cp = { 0 };
    uint8_t           blob[2048];
    uint32_t          st;
    int               len, good = 0;

    smb2_negotiate(n);
    len = smb2w_ntlm_negotiate(blob, 0, 1);
    for (int i = 0; i < MAX_ELEM; i++) {
        add_setup(n, &cp, blob, len);
    }
    if (compound_send(n, &cp)) {
        while (good < MAX_ELEM && g32(rsp[good].hdr, 8) == ST_MORE_PROCESSING_REQUIRED) {
            good++;
        }
    }
    CHECK(good == MAX_ELEM, "%d logons in one message before any logon, %d answered, %d bytes of reply",
          MAX_ELEM, good, n->rlen - 4);
    if (good == MAX_ELEM) {
        n->session_id = 0;
        st            = smb2_session_setup(n);
        CHECK(st == ST_SUCCESS, "  and a normal logon after them -> 0x%08x", st);
    }
} /* row_before_logon */

/* Open the file whose name is the n UTF-16 code units in units[], sent as
 * they are; the probe ends if it cannot. */
static void
open_units(
    struct smb2_conn *c,
    const uint16_t   *units,
    int               n,
    uint8_t           fid[16])
{
    struct compound cp = { 0 };
    uint8_t        *body;

    body = compound_add(c, &cp, SMB2_CREATE, 0, 56 + 2 * n);
    p16(body, 0, 57);                 /* StructureSize */
    p32(body, 4, 2);                  /* ImpersonationLevel */
    p32(body, 24, n ? MBT_FILE_ALL_ACCESS : MBT_FILE_READ_ACCESS);
    p32(body, 28, MBT_FILE_ATTRIBUTE_NORMAL);
    p32(body, 32, MBT_FILE_SHARE_RWD);
    p32(body, 36, n ? MBT_FILE_OPEN_IF : MBT_FILE_OPEN);
    p32(body, 40, n ? MBT_FILE_NON_DIRECTORY_FILE : MBT_FILE_DIRECTORY_FILE);
    p16(body, 44, SMB2_HDR_SIZE + 56); /* NameOffset */
    p16(body, 46, 2 * n);             /* NameLength */
    for (int i = 0; i < n; i++) {
        p16(body, 56 + 2 * i, units[i]);
    }

    if (!compound_send(c, &cp) || g32(rsp[0].hdr, 8) != ST_SUCCESS) {
        fprintf(stderr, "CREATE of a name of %d code units -> 0x%08x\n", n, g32(rsp[0].hdr, 8));
        smb2c_exit(1);
    }
    memcpy(fid, rsp[0].hdr + SMB2_HDR_SIZE + 64, 16);
} /* open_units */

/* The name of a file given as UTF-16 code units, asked for with
 * OutputBufferLength exactly the size of the reply; want_len is the length it
 * must report and exp[] the code units it must carry (want_len / 2 of them). */
static void
check_units(
    struct smb2_conn *c,
    uint8_t           cls,
    const uint16_t   *units,
    int               n,
    const uint16_t   *exp,
    uint32_t          want_len,
    const char       *what)
{
    struct compound cp = { 0 };
    uint8_t         fid[16];
    uint32_t        fixed = cls == SMB2_FILE_ALL_INFO_T ? ALL_INFO_NAME : 4;
    uint32_t        out_len;
    const uint8_t  *d;
    int             ok = 0;

    open_units(c, units, n, fid);
    /* FileAllInformation needs a buffer of at least 104 bytes, the fixed part
     * and the FileNameLength field; the name of the root is only 2 bytes
     * beyond the 100, so for it ask for the 104. */
    out_len = fixed + want_len;
    if (cls == SMB2_FILE_ALL_INFO_T && out_len < ALL_INFO_NAME + 4) {
        out_len = ALL_INFO_NAME + 4;
    }
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, cls, fid, 0, out_len);
    if (compound_send(c, &cp) && (d = query_data(0, ST_SUCCESS, fixed + want_len)) != NULL &&
        g32(d, fixed - 4) == want_len) {
        ok = 1;
        for (uint32_t i = 0; i < want_len / 2; i++) {
            ok = ok && g16(d, fixed + 2 * i) == exp[i];
        }
    }
    CHECK(ok, "class 0x%02x of %s: FileNameLength %u", cls, what, want_len);
    smb2_echo_barrier(c);
    smb2_close(c, fid);
} /* check_units */

/* Names with characters of 2, 3 and 4 bytes in UTF-8, and the share root. */
static void
row_utf8(struct smb2_conn *c)
{
    static const uint16_t e8[8]   = { 0x00E9, 0x00E9, 0x00E9, 0x00E9, 0x00E9, 0x00E9, 0x00E9, 0x00E9 };
    static const uint16_t j8[8]   = { 0x65E5, 0x65E5, 0x65E5, 0x65E5, 0x65E5, 0x65E5, 0x65E5, 0x65E5 };
    static const uint16_t s4[8]   = { 0xD83D, 0xDE00, 0xD83D, 0xDE00, 0xD83D, 0xDE00, 0xD83D, 0xDE00 };
    static const uint16_t mix[5]  = { 0x0061, 0x00E9, 0x65E5, 0xD83D, 0xDE00 };
    static const uint16_t root[1] = { 0x005C };

    for (int cls = 0; cls < 2; cls++) {
        uint8_t k = cls ? SMB2_FILE_NORMALIZED_NAME_T : SMB2_FILE_ALL_INFO_T;

        check_units(c, k, e8, 8, e8, 16, "8 characters of 2 bytes");
        check_units(c, k, j8, 8, j8, 16, "8 characters of 3 bytes");
        check_units(c, k, s4, 8, s4, 16, "4 characters of 4 bytes");
        check_units(c, k, mix, 5, mix, 10, "one character of each size");
    }
    check_units(c, SMB2_FILE_ALL_INFO_T, NULL, 0, root, 2, "the share root");
    check_units(c, SMB2_FILE_NORMALIZED_NAME_T, NULL, 0, NULL, 0, "the share root");
} /* row_utf8 */

/* Append a CREATE that opens, and creates nothing, a name of the n UTF-16
 * code units in units[], sent as they are. */
static void
add_create_units(
    struct smb2_conn *c,
    struct compound  *cp,
    const uint16_t   *units,
    int               n)
{
    uint8_t *body = compound_add(c, cp, SMB2_CREATE, 0, 56 + 2 * n);

    p16(body, 0, 57);                 /* StructureSize */
    p32(body, 4, 2);                  /* ImpersonationLevel */
    p32(body, 24, MBT_FILE_READ_ACCESS);
    p32(body, 28, MBT_FILE_ATTRIBUTE_NORMAL);
    p32(body, 32, MBT_FILE_SHARE_RWD);
    p32(body, 36, MBT_FILE_OPEN);
    p16(body, 44, SMB2_HDR_SIZE + 56); /* NameOffset */
    p16(body, 46, (uint16_t) (2 * n)); /* NameLength */
    for (int i = 0; i < n; i++) {
        p16(body, 56 + 2 * i, units[i]);
    }
} /* add_create_units */

/* An open of the n code units in units[] must get status want, in a message of
 * its own, and the connection must go on serving. */
static void
check_open_refused(
    struct smb2_conn *c,
    const uint16_t   *units,
    int               n,
    uint32_t          want,
    const char       *what)
{
    struct compound cp = { 0 };
    int             ok = 0;

    add_create_units(c, &cp, units, n);
    if (compound_send(c, &cp)) {
        ok = g32(rsp[0].hdr, 8) == want;
        CHECK(ok, "CREATE of %s -> 0x%08x", what, g32(rsp[0].hdr, 8));
    } else {
        CHECK(0, "CREATE of %s is not answered", what);
    }
    if (ok) {
        smb2_echo_barrier(c);
    }
} /* check_open_refused */

/* A name of n code units: components of 200 characters, which are not there. */
static void
fill_missing(
    uint16_t *units,
    int       n)
{
    for (int i = 0; i < n; i++) {
        units[i] = (i % 201) == 200 ? '\\' : 'a';
    }
} /* fill_missing */

/* A CREATE with a name too long, or that is not UTF-16, is refused with
 * OBJECT_NAME_INVALID: that request only, so the rest of its compound is
 * answered and the connection goes on serving. */
static void
row_toolong(struct smb2_conn *c)
{
    static uint16_t       units[PATH_LEN_MAX + 2];
    static const uint16_t bad[2] = { 0xD800, 'a' };
    struct compound       cp     = { 0 };
    uint8_t               related[16];
    int                   ok;

    memset(related, 0xFF, sizeof(related));

    fill_missing(units, PATH_LEN_MAX);
    check_open_refused(c, units, PATH_LEN_MAX, ST_OBJECT_PATH_NOT_FOUND, "a missing 4095-character path");
    fill_missing(units, PATH_LEN_MAX + 1);
    check_open_refused(c, units, PATH_LEN_MAX + 1, ST_OBJECT_NAME_INVALID, "a 4096-character path");
    fill_missing(units, PATH_LEN_MAX + 2);
    check_open_refused(c, units, PATH_LEN_MAX + 2, ST_OBJECT_NAME_INVALID, "a 4097-character path");
    check_open_refused(c, bad, 2, ST_OBJECT_NAME_INVALID, "a name that is not UTF-16");

    add_create_units(c, &cp, units, PATH_LEN_MAX + 2);
    add_query(c, &cp, SMB2_FLAGS_RELATED_OPERATIONS, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, related, 0, 65536);
    add_close_related(c, &cp, related);
    ok = compound_send(c, &cp);
    CHECK(ok, "CREATE + QUERY_INFO + CLOSE of a 4097-character path is answered in full");
    if (ok) {
        /* MS-SMB2 3.3.5.2.7.2: a related request after a failed CREATE fails
         * with the same error. */
        CHECK(g32(rsp[0].hdr, 8) == ST_OBJECT_NAME_INVALID, "  the CREATE -> 0x%08x", g32(rsp[0].hdr, 8));
        CHECK(g32(rsp[1].hdr, 8) == ST_OBJECT_NAME_INVALID, "  the QUERY_INFO -> 0x%08x", g32(rsp[1].hdr, 8));
        CHECK(g32(rsp[2].hdr, 8) == ST_OBJECT_NAME_INVALID, "  the CLOSE -> 0x%08x", g32(rsp[2].hdr, 8));
        smb2_echo_barrier(c);
    }
} /* row_toolong */

/* Append a CREATE that opens, and creates nothing, the file called name. */
static void
add_create_path(
    struct smb2_conn *c,
    struct compound  *cp,
    uint32_t          flags,
    const char       *name)
{
    int      n    = (int) strlen(name);
    uint8_t *body = compound_add(c, cp, SMB2_CREATE, flags, 56 + 2 * n);

    p16(body, 0, 57);                 /* StructureSize */
    p32(body, 4, 2);                  /* ImpersonationLevel */
    p32(body, 24, MBT_FILE_READ_ACCESS);
    p32(body, 28, MBT_FILE_ATTRIBUTE_NORMAL);
    p32(body, 32, MBT_FILE_SHARE_RWD);
    p32(body, 36, MBT_FILE_OPEN);
    p16(body, 44, SMB2_HDR_SIZE + 56); /* NameOffset */
    p16(body, 46, (uint16_t) (2 * n)); /* NameLength */
    utf16le(name, body + 56);
} /* add_create_path */

/* Is reply i the error response of a CREATE behind a link to target, with
 * unparsed bytes of UTF-16 in the rest of the path, from its backslash on? */
static int
is_link_error(
    int      i,
    uint16_t unparsed)
{
    static uint8_t want[8 + 16 + 12 + 4 * 4096];
    int            len = put_link_error(want);

    p16(want, 22, unparsed);          /* UnparsedPathLength */

    if (g32(rsp[i].hdr, 8) != ST_STOPPED_ON_SYMLINK || !ends_at(&rsp[i], SMB2_HDR_SIZE + 24 + len) ||
        memcmp(rsp[i].hdr + SMB2_HDR_SIZE, want, (size_t) (24 + len)) != 0) {
        printf("       reply %d: status 0x%08x, %u bytes; wanted the target of %d characters "
               "and UnparsedPathLength %u\n",
               i, g32(rsp[i].hdr, 8), rsp[i].len, target.len, unparsed);
        return 0;
    }
    return 1;
} /* is_link_error */

/* Is reply i an error response with that status and nothing in its body? */
static int
is_plain_error(
    int      i,
    uint32_t status)
{
    const uint8_t *body = rsp[i].hdr + SMB2_HDR_SIZE;

    if (g32(rsp[i].hdr, 8) != status || rsp[i].len < SMB2_HDR_SIZE + 9 || g16(body, 0) != 9 ||
        g32(body, 4) != 0 || !ends_at(&rsp[i], SMB2_HDR_SIZE + 9)) {
        printf("       reply %d: status 0x%08x, %u bytes; wanted 0x%08x and a body of nothing\n",
               i, g32(rsp[i].hdr, 8), rsp[i].len, status);
        return 0;
    }
    return 1;
} /* is_plain_error */

/* A request that is refused, or that takes the status of the one before it,
 * gets a plain error response. */
static void
row_refused(struct smb2_conn *c)
{
    struct smb2_create_out f;
    struct compound        cp     = { 0 };
    uint8_t                in[56] = { 0 };
    uint8_t               *body;
    int                    ok;

    /* A COPYCHUNK over the limit, and then a COPYCHUNK too short to parse. */
    open_file(c, "chunks", MBT_FILE_NON_DIRECTORY_FILE, &f);
    p32(in, 24, 1);                   /* ChunkCount */
    p32(in, 48, 8u << 20);            /* Length: over the limit */
    add_ioctl(c, &cp, SMB2_FSCTL_SRV_COPYCHUNK, f.file_id, in, sizeof(in), 65536);
    ok = compound_send(c, &cp);
    CHECK(ok && g32(rsp[0].hdr, 8) == ST_INVALID_PARAMETER && g16(rsp[0].hdr, SMB2_HDR_SIZE) == 49 &&
          rsp[0].len == SMB2_HDR_SIZE + 49 + 11, "a COPYCHUNK over the limit -> 0x%08x, %u bytes",
          ok ? g32(rsp[0].hdr, 8) : 0, ok ? rsp[0].len : 0);

    memset(&cp, 0, sizeof(cp));
    body = compound_add(c, &cp, SMB2_IOCTL, 0, 20);
    p16(body, 0, 57);                 /* StructureSize */
    p32(body, 4, SMB2_FSCTL_SRV_COPYCHUNK);
    ok = compound_send(c, &cp);
    CHECK(ok && is_plain_error(0, ST_INVALID_PARAMETER), "  then one cut to 20 bytes gets a plain error");
    smb2_echo_barrier(c);
    smb2_close(c, f.file_id);

    /* A request related to a CREATE that stopped on a link. */
    set_target(20, 'S', 0);
    make_link(c, "long20");
    set_target(6, 'p', 0);
    make_link(c, "short6");

    memset(&cp, 0, sizeof(cp));
    set_target(20, 'S', 0);
    add_create_path(c, &cp, 0, "long20\\x");
    add_create_path(c, &cp, 0, "long20\\y");
    ok = compound_send(c, &cp) && is_link_error(0, 4) && is_link_error(1, 4);
    CHECK(ok, "two CREATEs through a link to a 20-character target");

    memset(&cp, 0, sizeof(cp));
    add_create_path(c, &cp, 0, "short6\\x");
    add_create_path(c, &cp, SMB2_FLAGS_RELATED_OPERATIONS, "other");
    set_target(6, 'p', 0);
    ok = compound_send(c, &cp);
    CHECK(ok && is_link_error(0, 4), "then one through a link to a 6-character target");
    CHECK(ok && is_plain_error(1, ST_STOPPED_ON_SYMLINK), "  and a related CREATE after it gets a plain error");
    smb2_echo_barrier(c);
} /* row_refused */

/* A COPYCHUNK over the limit, whose error response carries 12 bytes of limits,
 * ahead of a query and a CLOSE.  That response is 124 bytes long, so it is
 * padded to put the next header where NextCommand says, 8-byte aligned. */
static void
row_copychunk_ahead(struct smb2_conn *c)
{
    struct smb2_create_out f;
    struct compound        cp     = { 0 };
    uint8_t                in[56] = { 0 };
    uint8_t               *body;
    const uint8_t         *rb;
    int                    ok;

    open_file(c, "ahead", MBT_FILE_NON_DIRECTORY_FILE, &f);
    p32(in, 24, 1);                   /* ChunkCount */
    p32(in, 48, 8u << 20);            /* Length: over the limit */
    add_ioctl(c, &cp, SMB2_FSCTL_SRV_COPYCHUNK, f.file_id, in, sizeof(in), 65536);
    add_query(c, &cp, 0, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id, 0, 65536);
    body = compound_add(c, &cp, SMB2_CLOSE, 0, 24);
    p16(body, 0, 24);                 /* StructureSize */
    memcpy(body + 8, f.file_id, 16);

    ok = compound_send(c, &cp);
    CHECK(ok, "a COPYCHUNK over the limit, a query and a CLOSE are answered at the offsets NextCommand gives");
    if (ok) {
        rb = rsp[0].hdr + SMB2_HDR_SIZE;
        CHECK(g32(rsp[0].hdr, 8) == ST_INVALID_PARAMETER && g16(rb, 0) == 49 && g32(rb, 36) == 12 &&
              g32(rb, 48) == 256 && g32(rb, 52) == 1u << 20 && g32(rb, 56) == 16u << 20 &&
              ends_at(&rsp[0], SMB2_HDR_SIZE + 48 + 12),
              "  the COPYCHUNK -> 0x%08x and the limits, %u bytes", g32(rsp[0].hdr, 8), rsp[0].len);
        CHECK(is_all_info(1, "ahead"), "  the query returns the name");
        /* The server ends a CLOSE response with 4 bytes more than its 60. */
        CHECK(g32(rsp[2].hdr, 8) == ST_SUCCESS && g16(rsp[2].hdr, SMB2_HDR_SIZE) == 60 &&
              rsp[2].len >= SMB2_HDR_SIZE + 60, "  the CLOSE -> 0x%08x, %u bytes",
              g32(rsp[2].hdr, 8), rsp[2].len);
    }
    smb2_echo_barrier(c);
} /* row_copychunk_ahead */

/* UnparsedPathLength counts bytes of UTF-16, so for a name behind a link with
* characters of 2, 3 and 4 bytes in UTF-8 it is not twice the UTF-8 length. */
static void
row_symlink_unparsed(struct smb2_conn *c)
{
    static const uint16_t units[9] = { 'l', 'u', '\\', 0x00E9, 0x65E5, 0xD83D, 0xDE00, 'x', 'y' };
    struct compound       cp       = { 0 };
    int                   ok;

    set_target(6, 't', 0);
    make_link(c, "lu");

    for (int n = 4; n <= 9; n++) {
        if (n == 6) {
            continue;                 /* would cut the surrogate pair */
        }
        memset(&cp, 0, sizeof(cp));
        add_create_units(c, &cp, units, n);
        ok = compound_send(c, &cp) && is_link_error(0, (uint16_t) (2 * (n - 2)));
        CHECK(ok, "CREATE of %d code units behind a link: UnparsedPathLength %d", n - 3, 2 * (n - 2));
    }
    smb2_echo_barrier(c);
} /* row_symlink_unparsed */

typedef void (*row_fn)(
    struct smb2_conn *);

static int rows_run = 0;

/* Run a row, on a connection of its own, if it is the one asked for or if none
 * was. */
static void
run_row(
    struct smb2_env *env,
    const char      *wanted,
    const char      *name,
    row_fn           row)
{
    struct smb2_conn *c;

    if (wanted && strcmp(wanted, name) != 0) {
        return;
    }
    printf("# --- %s ---\n", name);
    fflush(stdout);
    smb2c_set_context(name);
    c                   = smb2_conn_open(env);
    c->check_reply_sigs = 1;
    smb2_handshake(c);
    row(c);
    rows_run++;
} /* run_row */

int
main(
    int   argc,
    char *argv[])
{
    struct smb2_env                 env;
    struct smb2_env_opts            opts = { 0 };
    const struct smb2_wire_profile *wire = argc > 1 ? smb2_wire_profile_find(argv[1]) : NULL;
    const char                     *row  = argc > 2 ? argv[2] : NULL;

    setvbuf(stdout, NULL, _IONBF, 0);

    opts.named_streams    = 1;
    opts.memfs_block_size = BLOCK_SIZE;
    opts.smb_direct       = 1;        /* for the interface it has the server report */
    smb2_env_open_wire(&env, &opts, wire);
    smb2_env_fs_setup(&env, "fs0");

    run_row(&env, row, "normalized", row_normalized);
    run_row(&env, row, "all", row_all);
    run_row(&env, row, "smallbuf", row_smallbuf);
    run_row(&env, row, "compound_all", row_compound_all);
    run_row(&env, row, "compound_sd", row_compound_sd);
    run_row(&env, row, "create_compound", row_create_compound);
    run_row(&env, row, "ea", row_ea);
    run_row(&env, row, "streams", row_streams);
    run_row(&env, row, "symlink_open", row_symlink_open);
    run_row(&env, row, "symlink_get", row_symlink_get);
    run_row(&env, row, "ranges", row_ranges);
    run_row(&env, row, "interfaces", row_interfaces);
    run_row(&env, row, "notify", row_notify);
    run_row(&env, row, "after_read", row_after_read);
    run_row(&env, row, "error_between", row_error_between);
    run_row(&env, row, "setup_ahead", row_setup_ahead);
    run_row(&env, row, "setup_refused", row_setup_refused);
    run_row(&env, row, "before_logon", row_before_logon);
    run_row(&env, row, "utf8", row_utf8);
    run_row(&env, row, "toolong", row_toolong);
    run_row(&env, row, "refused", row_refused);
    run_row(&env, row, "copychunk_ahead", row_copychunk_ahead);
    run_row(&env, row, "symlink_unparsed", row_symlink_unparsed);

    smb2_env_stop(&env);

    if (rows_run == 0) {
        fprintf(stderr, "no row is called %s\n", row);
        return 2;
    }
    if (failures) {
        fprintf(stderr, "%d reply size check(s) FAILED\n", failures);
        return 1;
    }
    printf("all reply size checks passed\n");
    return 0;
} /* main */
