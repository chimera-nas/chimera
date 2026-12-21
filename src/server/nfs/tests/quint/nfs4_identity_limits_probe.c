// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Wire-level probe for the NFSv4.1 server identity EXCHANGE_ID returns and the
 * channel limits CREATE_SESSION negotiates, against the in-process server.
 *
 *   clamp             CREATE_SESSION echoes the limits the server will enforce:
 *                     ca_maxrequestsize and ca_maxresponsesize no larger than
 *                     1 MiB + 64 KiB, ca_maxoperations no larger than 64 (0
 *                     becomes 64), values within limits unchanged, sizes below
 *                     64 still NFS4ERR_TOOSMALL.
 *   enforce           SEQUENCE enforces the echoed values: REQ_TOO_BIG for a
 *                     COMPOUND over ca_maxrequestsize, TOO_MANY_OPS over
 *                     ca_maxoperations, including a limit that was clamped.
 *   identity_default  The default scope and server owner major ID are the 16 raw
 *                     bytes of the machine ID; the owner minor ID is the node ID.
 *   identity_override server_scope and owner_major each override only their own
 *                     field (integer -> 8 little-endian bytes, bytes setter ->
 *                     as given); minor is the configured node ID.
 *
 * AUTH_SYS only.  --check NAME runs one check; no --check runs them all.
 */

#include "nfs3_mbt_common.h"
#include "common/mbt_watchdog.h"

#define NFS4_MAX_FORE_WIRE 1114112u /* 1 MiB + 64 KiB, spelled out on purpose */

static int failures = 0;

static void
expect(
    const char *label,
    int         ok,
    const char *fmt,
    ...)
{
    va_list ap;

    printf("  %s %s: ", ok ? "ok  " : "FAIL", label);
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
    if (!ok) {
        failures++;
    }
} /* expect */

/* ---- one COMPOUND --------------------------------------------------------- */

struct il_reply {
    int                   done;
    int                   rpc_err;
    uint32_t              status;
    int                   nres;
    uint32_t              st[8];
    uint64_t              clientid;
    uint32_t              eir_seq;
    uint8_t               sessionid[NFS4_SESSIONID_SIZE];
    struct channel_attrs4 fore;
    uint8_t               scope[1024];
    uint32_t              scope_len;
    uint8_t               major[1024];
    uint32_t              major_len;
    uint64_t              minor;
};

static void
il_reply_cb(
    struct evpl                 *evpl,
    const struct evpl_rpc2_verf *verf,
    struct COMPOUND4res         *reply,
    int                          status,
    void                        *private_data)
{
    struct il_reply *r = private_data;
    uint32_t         i;

    (void) evpl;
    (void) verf;

    r->rpc_err = status;
    if (status == 0) {
        r->status = reply->status;
        r->nres   = (int) reply->num_resarray;
        for (i = 0; i < reply->num_resarray && i < 8; i++) {
            const struct nfs_resop4 *op = &reply->resarray[i];

            switch (op->resop) {
                case OP_SEQUENCE:
                    r->st[i] = op->opsequence.sr_status;
                    break;
                case OP_EXCHANGE_ID:
                    r->st[i] = op->opexchange_id.eir_status;
                    if (r->st[i] == NFS4_OK) {
                        const struct EXCHANGE_ID4resok *ok =
                            &op->opexchange_id.eir_resok4;

                        r->clientid  = ok->eir_clientid;
                        r->eir_seq   = ok->eir_sequenceid;
                        r->scope_len = ok->eir_server_scope.len;
                        if (r->scope_len <= sizeof(r->scope)) {
                            memcpy(r->scope, ok->eir_server_scope.data,
                                   r->scope_len);
                        }
                        r->major_len = ok->eir_server_owner.so_major_id.len;
                        if (r->major_len <= sizeof(r->major)) {
                            memcpy(r->major,
                                   ok->eir_server_owner.so_major_id.data,
                                   r->major_len);
                        }
                        r->minor = ok->eir_server_owner.so_minor_id;
                    }
                    break;
                case OP_CREATE_SESSION:
                    r->st[i] = op->opcreate_session.csr_status;
                    if (r->st[i] == NFS4_OK) {
                        memcpy(r->sessionid,
                               op->opcreate_session.csr_resok4.csr_sessionid,
                               NFS4_SESSIONID_SIZE);
                        r->fore =
                            op->opcreate_session.csr_resok4.csr_fore_chan_attrs;
                    }
                    break;
                case OP_PUTROOTFH:
                    r->st[i] = op->opputrootfh.status;
                    break;
                case OP_LOOKUP:
                    r->st[i] = op->oplookup.status;
                    break;
                default:
                    r->st[i] = 0;
                    break;
            } /* switch */
        }
    }
    r->done = 1;
} /* il_reply_cb */

struct il_session {
    uint8_t  id[NFS4_SESSIONID_SIZE];
    uint32_t seq;
};

#define IL_MAX_OPS 96

/* Send ops on conn, preceded by SEQUENCE on `sess` unless it is NULL. */
static struct il_reply
il_compound(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    struct il_session     *sess,
    struct nfs_argop4     *ops,
    int                    nops)
{
    static struct nfs_argop4 argarray[IL_MAX_OPS];
    struct COMPOUND4args     args;
    struct il_reply          r;
    int                      base = 0;
    int                      i;

    memset(&r, 0, sizeof(r));
    memset(&args, 0, sizeof(args));
    memset(argarray, 0, sizeof(argarray));

    if (sess) {
        argarray[0].argop = OP_SEQUENCE;
        memcpy(argarray[0].opsequence.sa_sessionid, sess->id,
               NFS4_SESSIONID_SIZE);
        argarray[0].opsequence.sa_sequenceid = sess->seq + 1;
        base                                 = 1;
    }
    for (i = 0; i < nops; i++) {
        argarray[base + i] = ops[i];
    }
    args.minorversion = 1;
    args.argarray     = argarray;
    args.num_argarray = (uint32_t) (base + nops);

    env->nfs_v4.send_call_NFSPROC4_COMPOUND(&env->nfs_v4.rpc2, env->evpl, conn,
                                            &env->cred, &args,
                                            0, 0, NULL, 0, 0,
                                            il_reply_cb, &r);
    while (!r.done) {
        evpl_continue(env->evpl);
    }
    if (r.rpc_err) {
        fprintf(stderr, "transport error %d\n", r.rpc_err);
        exit(2);
    }
    if (sess && r.nres > 0 && r.st[0] == NFS4_OK) {
        sess->seq++;
    }
    return r;
} /* il_compound */

static struct evpl_rpc2_conn *
il_connect(struct mbt_env *env)
{
    struct evpl_endpoint  *ep;
    struct evpl_rpc2_conn *conn;

    ep = chimera_tcp_flavor_endpoint_create(CHIMERA_TCP_FLAVOR_INPROC,
                                            "127.0.0.1", 2049);
    conn = evpl_rpc2_client_connect(env->rpc2_thread, EVPL_STREAM_INPROC, ep,
                                    NULL, 0, NULL);
    if (!conn) {
        fprintf(stderr, "cannot open a connection\n");
        exit(2);
    }
    return conn;
} /* il_connect */

static struct il_reply
il_exchange_id(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    const char            *owner)
{
    struct nfs_argop4 op;
    struct il_reply   r;

    memset(&op, 0, sizeof(op));
    op.argop = OP_EXCHANGE_ID;
    memset(op.opexchange_id.eia_clientowner.co_verifier, 0x5b, 8);
    op.opexchange_id.eia_clientowner.co_ownerid.data = (void *) owner;
    op.opexchange_id.eia_clientowner.co_ownerid.len  = (uint32_t) strlen(owner);
    op.opexchange_id.eia_state_protect.spa_how       = SP4_NONE;

    r = il_compound(env, conn, NULL, &op, 1);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "EXCHANGE_ID (%s) failed: %u\n", owner, r.status);
        exit(2);
    }
    return r;
} /* il_exchange_id */

/* CREATE_SESSION with the given fore-channel limits; returns the whole reply. */
static struct il_reply
il_create_session_raw(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    uint64_t               clientid,
    uint32_t              *csa_seq,
    uint32_t               maxreq,
    uint32_t               maxresp,
    uint32_t               maxops)
{
    struct channel_attrs4             fore = {
        .ca_maxrequestsize         = maxreq,
        .ca_maxresponsesize        = maxresp,
        .ca_maxresponsesize_cached = 65536,
        .ca_maxoperations          = maxops,
        .ca_maxrequests            = 8,
    };
    struct channel_attrs4             back = {
        .ca_maxrequestsize         = 65536,
        .ca_maxresponsesize        = 65536,
        .ca_maxresponsesize_cached = 4096,
        .ca_maxoperations          = 8,
        .ca_maxrequests            = 2,
    };
    static struct callback_sec_parms4 sec = { .cb_secflavor = 0 };
    struct nfs_argop4                 op;

    memset(&op, 0, sizeof(op));
    op.argop                                = OP_CREATE_SESSION;
    op.opcreate_session.csa_clientid        = clientid;
    op.opcreate_session.csa_sequence        = (*csa_seq)++;
    op.opcreate_session.csa_fore_chan_attrs = fore;
    op.opcreate_session.csa_back_chan_attrs = back;
    op.opcreate_session.num_csa_sec_parms   = 1;
    op.opcreate_session.csa_sec_parms       = &sec;

    return il_compound(env, conn, NULL, &op, 1);
} /* il_create_session_raw */

/* A client of its own (so each session negotiation has a fresh sequence id). */
struct il_client {
    uint64_t clientid;
    uint32_t csa_seq;
};

static struct il_client
il_client_new(
    struct mbt_env        *env,
    struct evpl_rpc2_conn *conn,
    const char            *owner)
{
    struct il_reply  r = il_exchange_id(env, conn, owner);
    struct il_client c = { .clientid = r.clientid, .csa_seq = r.eir_seq };

    return c;
} /* il_client_new */

/* ---- check: clamp --------------------------------------------------------- */

static void
check_clamp(struct mbt_env *env)
{
    struct evpl_rpc2_conn *conn = il_connect(env);
    struct il_client       c    = il_client_new(env, conn, "il-clamp");
    struct il_reply        r;

    printf("clamp: CREATE_SESSION echoes the limits it will enforce\n");

    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq,
                              0x7fffffff, 0x7fffffff, 100000);
    expect("clamp", r.status == NFS4_OK && r.st[0] == NFS4_OK,
           "huge request accepted: status %u op %u", r.status, r.st[0]);
    expect("clamp", r.fore.ca_maxrequestsize == NFS4_MAX_FORE_WIRE,
           "ca_maxrequestsize %u (want %u)", r.fore.ca_maxrequestsize,
           NFS4_MAX_FORE_WIRE);
    expect("clamp", r.fore.ca_maxresponsesize == NFS4_MAX_FORE_WIRE,
           "ca_maxresponsesize %u (want %u)", r.fore.ca_maxresponsesize,
           NFS4_MAX_FORE_WIRE);
    expect("clamp", r.fore.ca_maxoperations == 64,
           "ca_maxoperations %u (want 64)", r.fore.ca_maxoperations);

    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq,
                              65536, 65536, 0);
    expect("clamp0", r.status == NFS4_OK &&
           r.fore.ca_maxoperations == 64,
           "ca_maxoperations 0 echoed as %u (want 64), status %u",
           r.fore.ca_maxoperations, r.status);

    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq,
                              65536, 65536, 8);
    expect("within", r.status == NFS4_OK &&
           r.fore.ca_maxrequestsize == 65536 &&
           r.fore.ca_maxresponsesize == 65536 &&
           r.fore.ca_maxoperations == 8,
           "within limits echoed as %u/%u/%u (want 65536/65536/8), status %u",
           r.fore.ca_maxrequestsize, r.fore.ca_maxresponsesize,
           r.fore.ca_maxoperations, r.status);

    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq,
                              NFS4_MAX_FORE_WIRE, NFS4_MAX_FORE_WIRE, 64);
    expect("edge", r.status == NFS4_OK &&
           r.fore.ca_maxrequestsize == NFS4_MAX_FORE_WIRE &&
           r.fore.ca_maxresponsesize == NFS4_MAX_FORE_WIRE &&
           r.fore.ca_maxoperations == 64,
           "exactly at the ceiling is unchanged: %u/%u/%u, status %u",
           r.fore.ca_maxrequestsize, r.fore.ca_maxresponsesize,
           r.fore.ca_maxoperations, r.status);

    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq, 63, 65536, 8);
    expect("toosmall", r.status == NFS4ERR_TOOSMALL,
           "ca_maxrequestsize 63: %u (want %u)", r.status, NFS4ERR_TOOSMALL);
    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq, 65536, 63, 8);
    expect("toosmall", r.status == NFS4ERR_TOOSMALL,
           "ca_maxresponsesize 63: %u (want %u)", r.status, NFS4ERR_TOOSMALL);

    evpl_rpc2_client_disconnect(env->rpc2_thread, conn);
} /* check_clamp */

/* ---- check: enforce ------------------------------------------------------- */

static void
fill_putrootfh(
    struct nfs_argop4 *ops,
    int                n)
{
    memset(ops, 0, sizeof(*ops) * n);
    for (int i = 0; i < n; i++) {
        ops[i].argop = OP_PUTROOTFH;
    }
} /* fill_putrootfh */

static void
check_enforce(struct mbt_env *env)
{
    struct evpl_rpc2_conn *conn = il_connect(env);
    struct il_client       c    = il_client_new(env, conn, "il-enforce");
    struct il_session      s;
    struct nfs_argop4      ops[IL_MAX_OPS];
    struct il_reply        r;
    static char            longname[5000];

    printf("enforce: SEQUENCE enforces the echoed limits\n");

    /* A small request size. */
    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq, 4096, 65536,
                              16);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "CREATE_SESSION failed: %u\n", r.status);
        exit(2);
    }
    memcpy(s.id, r.sessionid, NFS4_SESSIONID_SIZE);
    s.seq = 0;

    fill_putrootfh(ops, 1);
    r = il_compound(env, conn, &s, ops, 1);
    expect("small ok", r.status == NFS4_OK && r.nres == 2,
           "a small COMPOUND passes: %u", r.status);

    memset(longname, 'a', sizeof(longname));
    memset(ops, 0, sizeof(ops));
    ops[0].argop                 = OP_PUTROOTFH;
    ops[1].argop                 = OP_LOOKUP;
    ops[1].oplookup.objname.data = longname;
    ops[1].oplookup.objname.len  = sizeof(longname);
    r                            = il_compound(env, conn, &s, ops, 2);
    expect("req_too_big", r.status == NFS4ERR_REQ_TOO_BIG,
           "COMPOUND of ~5000 bytes on a 4096 session: %u (want %u)",
           r.status, NFS4ERR_REQ_TOO_BIG);

    fill_putrootfh(ops, 1);
    r = il_compound(env, conn, &s, ops, 1);
    expect("req_too_big", r.status == NFS4_OK,
           "the slot is not wedged: %u", r.status);

    /* A small operation count. */
    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq, 65536, 65536,
                              4);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "CREATE_SESSION failed: %u\n", r.status);
        exit(2);
    }
    memcpy(s.id, r.sessionid, NFS4_SESSIONID_SIZE);
    s.seq = 0;

    fill_putrootfh(ops, 3);
    r = il_compound(env, conn, &s, ops, 3);
    expect("ops ok", r.status == NFS4_OK,
           "SEQUENCE + 3 ops on ca_maxoperations 4: %u", r.status);
    fill_putrootfh(ops, 4);
    r = il_compound(env, conn, &s, ops, 4);
    expect("too_many_ops", r.status == NFS4ERR_TOO_MANY_OPS,
           "SEQUENCE + 4 PUTROOTFH on ca_maxoperations 4: %u (want %u)",
           r.status, NFS4ERR_TOO_MANY_OPS);

    /* A request for far more operations than the server allows, then a
     * COMPOUND of 65: the clamped value is what is enforced. */
    r = il_create_session_raw(env, conn, c.clientid, &c.csa_seq, 0x7fffffff,
                              0x7fffffff, 100000);
    if (r.status != NFS4_OK) {
        fprintf(stderr, "CREATE_SESSION failed: %u\n", r.status);
        exit(2);
    }
    memcpy(s.id, r.sessionid, NFS4_SESSIONID_SIZE);
    s.seq = 0;

    fill_putrootfh(ops, 63);
    r = il_compound(env, conn, &s, ops, 63);
    expect("clamped ops ok", r.status == NFS4_OK,
           "SEQUENCE + 63 ops (64 total) after asking for 100000: %u",
           r.status);
    fill_putrootfh(ops, 64);
    r = il_compound(env, conn, &s, ops, 64);
    expect("clamped ops", r.status == NFS4ERR_TOO_MANY_OPS,
           "SEQUENCE + 64 ops (65 total) after asking for 100000: %u (want %u)",
           r.status, NFS4ERR_TOO_MANY_OPS);

    evpl_rpc2_client_disconnect(env->rpc2_thread, conn);
} /* check_enforce */

/* ---- identity ------------------------------------------------------------- */

struct il_cfg {
    int            have_scope_u64, have_major_u64;
    uint64_t       scope_u64, major_u64;
    const uint8_t *scope_bytes;
    uint32_t       scope_bytes_len;
    const uint8_t *major_bytes;
    uint32_t       major_bytes_len;
    int            node_id;
};

static void
il_cfg_hook(
    struct chimera_server_config *config,
    void                         *arg)
{
    struct il_cfg *c = arg;

    if (c->have_scope_u64) {
        chimera_server_config_set_nfs_server_scope(config, c->scope_u64);
    }
    if (c->have_major_u64) {
        chimera_server_config_set_nfs_owner_major(config, c->major_u64);
    }
    if (c->scope_bytes) {
        chimera_server_config_set_nfs_server_scope_bytes(config,
                                                         c->scope_bytes,
                                                         c->scope_bytes_len);
    }
    if (c->major_bytes) {
        chimera_server_config_set_nfs_owner_major_bytes(config,
                                                        c->major_bytes,
                                                        c->major_bytes_len);
    }
    if (c->node_id) {
        chimera_server_config_set_nfs4_node_id(config, c->node_id);
    }
} /* il_cfg_hook */

/* Start a server with cfg, return the identity EXCHANGE_ID reports. */
static struct il_reply
il_identity(const struct il_cfg *cfg)
{
    struct mbt_env_opts    opts = { .disable_caches = 1 };
    struct mbt_env        *env  = malloc(sizeof(*env));
    struct evpl_rpc2_conn *conn;
    struct il_reply        r;

    opts.config_hook     = il_cfg_hook;
    opts.config_hook_arg = (void *) cfg;
    mbt_env_start_opts(env, &opts);
    conn = il_connect(env);
    r    = il_exchange_id(env, conn, "il-identity");
    evpl_rpc2_client_disconnect(env->rpc2_thread, conn);
    mbt_env_stop(env);
    free(env);
    return r;
} /* il_identity */

static void
le64(
    uint64_t v,
    uint8_t *out)
{
    for (int i = 0; i < 8; i++) {
        out[i] = (uint8_t) (v >> (8 * i));
    }
} /* le64 */

static int
bytes_eq(
    const uint8_t *a,
    uint32_t       alen,
    const uint8_t *b,
    uint32_t       blen)
{
    return alen == blen && memcmp(a, b, alen) == 0;
} /* bytes_eq */

/* /etc/machine-id as 16 raw bytes; 0 when absent or not 32 hex digits. */
static int
read_machine_id(uint8_t *out)
{
    char  buf[64];
    FILE *fp = fopen("/etc/machine-id", "r");
    int   n;

    if (!fp) {
        return 0;
    }
    n = (int) fread(buf, 1, sizeof(buf) - 1, fp);
    fclose(fp);
    while (n > 0 && (buf[n - 1] == '\n' || buf[n - 1] == '\r')) {
        n--;
    }
    if (n != 32) {
        return 0;
    }
    for (int i = 0; i < 16; i++) {
        unsigned v;
        char     h[3] = { buf[2 * i], buf[2 * i + 1], 0 };
        char    *end;

        v = (unsigned) strtoul(h, &end, 16);
        if (*end) {
            return 0;
        }
        out[i] = (uint8_t) v;
    }
    return 1;
} /* read_machine_id */

static void
check_identity_default(void)
{
    uint8_t         mid[16], c42[8];
    struct il_cfg   cfg = { 0 };
    struct il_reply r;

    printf("identity_default: scope and owner major from the machine ID\n");

    if (!read_machine_id(mid)) {
        printf("no usable /etc/machine-id; skipping\n");
        exit(77);
    }
    le64(42, c42);

    r = il_identity(&cfg);
    expect("scope", bytes_eq(r.scope, r.scope_len, mid, 16),
           "default scope is the 16 machine-ID bytes (len %u)", r.scope_len);
    expect("major", bytes_eq(r.major, r.major_len, mid, 16),
           "default owner major is the 16 machine-ID bytes (len %u)",
           r.major_len);
    expect("not42", !bytes_eq(r.scope, r.scope_len, c42, 8) &&
           !bytes_eq(r.major, r.major_len, c42, 8),
           "neither is the old constant 42");
    expect("minor-derived", r.minor != 0 && r.minor <= 0xFFFE,
           "owner minor with node_id unset: %llu (nonzero, derived)",
           (unsigned long long) r.minor);

    cfg.node_id = 7;
    r           = il_identity(&cfg);
    expect("minor", r.minor == 7, "owner minor with node_id 7: %llu",
           (unsigned long long) r.minor);
    expect("scope", bytes_eq(r.scope, r.scope_len, mid, 16),
           "node_id does not change the scope");
    expect("major", bytes_eq(r.major, r.major_len, mid, 16),
           "node_id does not change the owner major");
} /* check_identity_default */

static void
check_identity_override(void)
{
    uint8_t              mid[16], s8[8], m8[8];
    static const uint8_t uuid_s[16] = {
        0xde, 0xad, 0xbe, 0xef, 0x00, 0x11, 0x22, 0x33,
        0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb
    };
    static const uint8_t uuid_m[16] = {
        0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
        0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10
    };
    struct il_cfg        cfg = { 0 };
    struct il_reply      r;
    int                  have_mid = read_machine_id(mid);

    printf("identity_override: scope and owner_major are independent\n");
    le64(0x1111, s8);
    le64(0x2222, m8);

    cfg.have_scope_u64 = 1;
    cfg.scope_u64      = 0x1111;
    cfg.have_major_u64 = 1;
    cfg.major_u64      = 0x2222;
    cfg.node_id        = 9;
    r                  = il_identity(&cfg);
    expect("both", bytes_eq(r.scope, r.scope_len, s8, 8),
           "scope 0x1111 is 8 LE bytes (len %u)", r.scope_len);
    expect("both", bytes_eq(r.major, r.major_len, m8, 8),
           "owner major 0x2222 is 8 LE bytes (len %u)", r.major_len);
    expect("both", r.minor == 9, "minor is node_id 9: %llu",
           (unsigned long long) r.minor);

    memset(&cfg, 0, sizeof(cfg));
    cfg.have_scope_u64 = 1;
    cfg.scope_u64      = 0x1111;
    r                  = il_identity(&cfg);
    expect("scope-only", bytes_eq(r.scope, r.scope_len, s8, 8),
           "scope override applied (len %u)", r.scope_len);
    if (have_mid) {
        expect("scope-only", bytes_eq(r.major, r.major_len, mid, 16),
               "owner major stays the machine-ID default (len %u)",
               r.major_len);
    } else {
        expect("scope-only", !bytes_eq(r.major, r.major_len, s8, 8),
               "owner major does not follow the scope (len %u)", r.major_len);
    }

    memset(&cfg, 0, sizeof(cfg));
    cfg.have_major_u64 = 1;
    cfg.major_u64      = 0x2222;
    r                  = il_identity(&cfg);
    expect("major-only", bytes_eq(r.major, r.major_len, m8, 8),
           "owner major override applied (len %u)", r.major_len);
    if (have_mid) {
        expect("major-only", bytes_eq(r.scope, r.scope_len, mid, 16),
               "scope stays the machine-ID default (len %u)", r.scope_len);
    } else {
        expect("major-only", !bytes_eq(r.scope, r.scope_len, m8, 8),
               "scope does not follow the owner major (len %u)", r.scope_len);
    }

    memset(&cfg, 0, sizeof(cfg));
    cfg.scope_bytes     = uuid_s;
    cfg.scope_bytes_len = 16;
    cfg.major_bytes     = uuid_m;
    cfg.major_bytes_len = 16;
    r                   = il_identity(&cfg);
    expect("uuid", bytes_eq(r.scope, r.scope_len, uuid_s, 16),
           "16-byte scope comes back as given (len %u)", r.scope_len);
    expect("uuid", bytes_eq(r.major, r.major_len, uuid_m, 16),
           "16-byte owner major comes back as given (len %u)", r.major_len);
} /* check_identity_override */

int
main(
    int    argc,
    char **argv)
{
    struct mbt_env_opts opts  = { .disable_caches = 1 };
    const char         *check = NULL;
    int                 i;

    for (i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--check") == 0 && i + 1 < argc) {
            check = argv[++i];
        }
    }
    opts.sec = mbt_sec_scan_argv(argc, argv);
    if (opts.sec != MBT_SEC_SYS) {
        printf("AUTH_SYS only; skipping\n");
        return 77;
    }
    if (check && strcmp(check, "clamp") && strcmp(check, "enforce") &&
        strcmp(check, "identity_default") &&
        strcmp(check, "identity_override")) {
        fprintf(stderr, "unknown check '%s'\n", check);
        return 2;
    }

    setvbuf(stdout, NULL, _IONBF, 0);
    mbt_watchdog_arm(60);

    if (!check || !strcmp(check, "clamp") || !strcmp(check, "enforce")) {
        struct mbt_env *env = malloc(sizeof(*env));

        mbt_env_start_opts(env, &opts);
        if (!check || !strcmp(check, "clamp")) {
            check_clamp(env);
        }
        if (!check || !strcmp(check, "enforce")) {
            check_enforce(env);
        }
        mbt_env_stop(env);
        free(env);
    }
    if (!check || !strcmp(check, "identity_default")) {
        check_identity_default();
    }
    if (!check || !strcmp(check, "identity_override")) {
        check_identity_override();
    }

    if (failures) {
        printf("\nFAIL: %d check(s) failed\n", failures);
        return 1;
    }
    printf("\nPASS: all checks passed\n");
    return 0;
} /* main */
