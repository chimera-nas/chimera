// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Anonymous (null-session) access probe.
 *
 * One per-share setting governs an anonymous NTLM logon, off by default:
 *   anonymous_access -- may it TREE_CONNECT to that share?
 * Once admitted it counts as Everyone and gets the "other" bits of a
 * mode-only file, as any caller does; it never counts as Authenticated Users
 * (MS-DTYP 2.4.2.4), and an ACE naming ANONYMOUS LOGON (S-1-5-7) applies to it.
 *
 * Every other probe runs with the setting on for the harness share (the
 * harness default), so this one is the only place a share's default is
 * exercised.  --policy picks the harness share's configuration: defaults
 * (off) or on.
 *
 * Above it sits the server-wide AllowAnonymousAccess (MS-SMB2 3.3.1.5), on by
 * default.  --policy closed turns it off, with the harness share still
 * allowing anonymous access, so only the server setting can refuse.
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

#define FILE_ALL_ACCESS_MASK    0x001f01ffu
#define FILE_WRITE_DATA_MASK    0x00000002u
#define READ_CONTROL_ACCESS     0x00020000u

#define SID_AUTHENTICATED       "S-1-5-11"
#define SID_ANONYMOUS           "S-1-5-7"
#define SID_EVERYONE            "S-1-1-0"

#define SHARE_UNC               "\\\\server\\share"
#define IPC_UNC                 "\\\\server\\IPC$"

/* A second share on the same mount, left at its default (anonymous access
 * off) while the harness share allows it. */
#define CLOSED_SHARE            "closed"
#define CLOSED_UNC              "\\\\server\\closed"

#define ST_USER_SESSION_DELETED 0xC0000203u

/* A real account that maps to the same uid/gid as a null session -- the
 * local "nobody", or a Kerberos principal on the uid-65534 fallback. */
#define NOBODY_USER             "nobody65534"
#define NOBODY_PASSWORD         "Nobody65534pw"
#define NOBODY_ID               65534

/* A connection that logs on anonymously: the harness picks the null session
 * when the connection has no wire profile. */
static struct smb2_conn *
anon_conn(struct smb2_env *env)
{
    struct smb2_conn *c = smb2_conn_open(env);
    uint32_t          st;

    c->wire = NULL;

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "anon: NEGOTIATE -> 0x%08x", st);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "anon: null SESSION_SETUP -> 0x%08x", st);
    return c;
} /* anon_conn */

static struct smb2_conn *
user_conn(struct smb2_env *env)
{
    struct smb2_conn *c = smb2_conn_open(env);

    smb2_handshake(c);
    return c;
} /* user_conn */

/* The owner SID the server reports for `file_id`, into `owner`. */
static int
owner_of(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    char             *owner,
    size_t            cap)
{
    uint8_t        sd[2048];
    uint32_t       st, len = 0;
    struct smb2_sd d;

    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, file_id, SMB2_SEC_OWNER,
                         sd, sizeof(sd), &len);
    if (st != ST_SUCCESS || smb2_sd_parse(sd, len, &d) != 0) {
        return -1;
    }
    snprintf(owner, cap, "%s", d.owner);
    return 0;
} /* owner_of */

/* As the real user, make directory `name` whose DACL grants full control to
 * its creator and to `grantee`, and nothing else. */
static void
make_dir_granting(
    struct smb2_conn *user,
    const char       *name,
    const char       *grantee)
{
    struct smb2_create_out co;
    struct smb2_sd_ace     ace[2];
    char                   owner[SMB2_SID_STR_MAX];
    uint8_t                built[1024];
    uint32_t               st;
    int                    nlen;

    st = smb2_create_opts(user, name, MBT_FILE_CREATE, FILE_ALL_ACCESS_MASK,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: user mkdir %s -> 0x%08x", name, st);
    if (st != ST_SUCCESS) {
        return;
    }

    CHECK(owner_of(user, co.file_id, owner, sizeof(owner)) == 0,
          "setup: read %s owner SID", name);

    memset(ace, 0, sizeof(ace));
    ace[0].type        = 0;                       /* ACCESS_ALLOWED */
    ace[0].access_mask = FILE_ALL_ACCESS_MASK;
    snprintf(ace[0].sid, sizeof(ace[0].sid), "%s", owner);
    ace[1].type        = 0;
    ace[1].access_mask = FILE_ALL_ACCESS_MASK;
    snprintf(ace[1].sid, sizeof(ace[1].sid), "%s", grantee);

    nlen = smb2_sd_build(built, sizeof(built), NULL, NULL, ace, 2);
    CHECK(nlen > 0, "setup: built DACL for %s", name);
    if (nlen > 0) {
        st = smb2_set_info_addl(user, SMB2_INFO_SECURITY_T, 0, co.file_id,
                                SMB2_SEC_DACL, built, (uint32_t) nlen);
        CHECK(st == ST_SUCCESS, "setup: %s DACL grants %s -> 0x%08x",
              name, grantee, st);
    }
    smb2_close(user, co.file_id);
} /* make_dir_granting */

/* CREATE a new file `name` for write; returns the status, closing on
 * success. */
static uint32_t
try_create(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out co;
    uint32_t               st;

    st = smb2_create(c, name, MBT_FILE_CREATE, FILE_WRITE_DATA_MASK,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    if (st == ST_SUCCESS) {
        smb2_close(c, co.file_id);
    }
    return st;
} /* try_create */

/* Re-authenticate an established session anonymously on the same
 * connection: the session keeps its SessionId and its trees, and the server
 * replaces its security context (smbtorture smb2.session.reauth5). */
static uint32_t
reauth_anon(struct smb2_conn *c)
{
    c->wire = NULL;
    return smb2_session_setup(c);
} /* reauth_anon */

static void
expect_create(
    struct smb2_conn *c,
    const char       *label,
    const char       *name,
    uint32_t          want)
{
    uint32_t st = try_create(c, name);

    CHECK(st == want, "%s: CREATE %s -> 0x%08x (want 0x%08x)", label, name, st,
          want);
} /* expect_create */

/* The ACL cases, once the null session is admitted. */
static void
probe_acl(
    struct smb2_env  *env,
    struct smb2_conn *anon)
{
    struct smb2_conn               *user, *flip;
    const struct smb2_wire_profile *profile;

    printf("# --- ACL cases ---\n");

    user = user_conn(env);
    make_dir_granting(user, "d_auth", SID_AUTHENTICATED);
    make_dir_granting(user, "d_anon", SID_ANONYMOUS);
    make_dir_granting(user, "d_every", SID_EVERYONE);

    expect_create(anon, "create_in_d_auth", "d_auth\\a1", ST_ACCESS_DENIED);
    expect_create(anon, "create_in_d_anon", "d_anon\\a1", ST_SUCCESS);
    expect_create(anon, "create_in_d_every", "d_every\\a1", ST_SUCCESS);
    expect_create(anon, "create_in_root_0777", "a1_root", ST_SUCCESS);

    /* A real user's session, its tree connected while authenticated, turns
     * anonymous: Authenticated Users no longer applies to it, ANONYMOUS LOGON
     * does. */
    flip    = user_conn(env);
    profile = flip->wire;
    expect_create(flip, "reauth_before", "d_auth\\u1", ST_SUCCESS);
    CHECK(reauth_anon(flip) == ST_SUCCESS,
          "reauth_to_anon: anonymous re-authentication");
    expect_create(flip, "reauth_to_anon_drops_authenticated", "d_auth\\u2",
                  ST_ACCESS_DENIED);
    expect_create(flip, "reauth_to_anon_matches_anonymous", "d_anon\\u2",
                  ST_SUCCESS);

    /* Back to the user: the anonymous identity is cleared, and Authenticated
     * Users applies again. */
    flip->wire = profile;
    CHECK(smb2_session_setup(flip) == ST_SUCCESS,
          "reauth_to_user: re-authentication as the user");
    expect_create(flip, "reauth_to_user_matches_authenticated", "d_auth\\u3",
                  ST_SUCCESS);
} /* probe_acl */

/* A logon still in progress is not a session.  One compound: the first
 * SESSION_SETUP leg of an NTLM logon, then a RELATED TREE_CONNECT that
 * inherits the session that leg has only begun (MS-SMB2 3.3.5.2.7.2).  The
 * TREE_CONNECT must be refused whatever the anonymous policy. */
static void
probe_inprogress_compound(
    struct smb2_env *env,
    const char      *policy)
{
    struct smb2_conn *c = smb2_conn_open(env);
    uint8_t          *h1, *h2, *b1, *b2;
    int               blob, next, plen, total;
    uint32_t          st, st2, off2;

    c->wire = NULL;
    st      = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s_inprogress: NEGOTIATE -> 0x%08x", policy, st);

    b1   = c->sbuf + smb2c_begin(c, SMB2_SESSION_SETUP, 0);
    h1   = c->sbuf + 4;
    blob = ntlm_type1(b1 + 24);
    p16(b1, 0, 25);                    /* StructureSize */
    b1[3] = 1;                         /* SecurityMode = SIGNING_ENABLED */
    p16(b1, 12, SMB2_HDR_SIZE + 24);   /* SecurityBufferOffset */
    p16(b1, 14, (uint16_t) blob);      /* SecurityBufferLength */
    next = (SMB2_HDR_SIZE + 24 + blob + 7) & ~7;
    p32(h1, 20, (uint32_t) next);      /* NextCommand */

    h2 = h1 + next;
    memset(h2, 0, SMB2_HDR_SIZE + 8 + 128);
    memcpy(h2, h1, 16);                /* ProtocolId .. CreditRequest */
    p16(h2, 12, SMB2_TREE_CONNECT);
    p32(h2, 16, SMB2_FLAGS_RELATED_OPERATIONS);
    p64(h2, 24, g64(h1, 24) + 1);      /* MessageId */
    p32(h2, 36, 0xFFFFFFFFu);          /* TreeId: inherited */
    p64(h2, 40, UINT64_MAX);           /* SessionId: inherited */
    b2   = h2 + SMB2_HDR_SIZE;
    plen = utf16le(SHARE_UNC, b2 + 8);
    p16(b2, 0, 9);                     /* StructureSize */
    p16(b2, 4, SMB2_HDR_SIZE + 8);     /* PathOffset, from this header */
    p16(b2, 6, (uint16_t) plen);       /* PathLength */
    total = next + SMB2_HDR_SIZE + 8 + plen;

    smb2c_send(c, total - SMB2_HDR_SIZE);
    c->msg_id++;                       /* the related request took one more */
    st = smb2c_wait(c);

    off2 = g32(c->rbuf + 4, 20);       /* the first response's NextCommand */
    st2  = (off2 && (int) (4 + off2 + SMB2_HDR_SIZE) <= c->rlen) ?
        g32(c->rbuf + 4 + off2, 8) : 0xFFFFFFFFu;

    CHECK(st == ST_MORE_PROCESSING_REQUIRED,
          "%s_inprogress: first SESSION_SETUP leg -> 0x%08x", policy, st);
    CHECK(off2 != 0 && st2 != ST_SUCCESS,
          "%s_inprogress_tree_refused: related TREE_CONNECT on an unfinished "
          "logon -> 0x%08x", policy, st2);
} /* probe_inprogress_compound */

static struct smb2_conn *
nobody_conn(struct smb2_env *env)
{
    struct smb2_conn *c = smb2_conn_open(env);

    smb2_handshake_as(c, NOBODY_USER, NOBODY_PASSWORD);
    return c;
} /* nobody_conn */

/* Same owner, durable reconnect (MS-SMB2 3.3.5.9.7 step 9): a handle a real
 * uid-65534 account left parked is not the null session's to reclaim, though
 * the uid matches; the account's own reconnect still reclaims it. */
static void
probe_durable_owner(struct smb2_env *env)
{
    struct smb2_conn       *a, *n, *r;
    struct smb2_oplock_req  oreq;
    struct smb2_durable_req dur;
    struct smb2_create_out  o, rec;
    uint32_t                st;

    printf("# --- same owner: durable reconnect ---\n");

    a = nobody_conn(env);
    memset(&oreq, 0, sizeof(oreq));
    oreq.level = SMB2_OPLOCK_LEVEL_BATCH;
    memset(&dur, 0, sizeof(dur));
    dur.dh2q = 1;
    memset(dur.create_guid, 0xA5, sizeof(dur.create_guid));
    st = smb2_create_dur(a, "dur_nobody", MBT_FILE_OPEN_IF, FILE_ALL_ACCESS_MASK,
                         MBT_FILE_SHARE_RWD, &oreq, &dur, &o);
    CHECK(st == ST_SUCCESS && o.has_dh2q,
          "durable_setup: account's durable open -> 0x%08x (dh2q %d)", st,
          o.has_dh2q);
    if (st != ST_SUCCESS || !o.has_dh2q) {
        return;
    }
    smb2_conn_disconnect(a);
    smb2_quiesce(env);

    memset(&dur, 0, sizeof(dur));
    dur.dh2c = 1;
    memcpy(dur.file_id, o.file_id, 16);
    memset(dur.create_guid, 0xA5, sizeof(dur.create_guid));

    n       = smb2_conn_reopen_raw(env, a);
    n->wire = NULL;
    st      = smb2_negotiate(n);
    st      = st == ST_SUCCESS ? smb2_session_setup(n) : st;
    st      = st == ST_SUCCESS ? smb2_tree_connect(n, SHARE_UNC) : st;
    CHECK(st == ST_SUCCESS, "durable_null: null session on the share -> 0x%08x",
          st);
    st = smb2_create_dur(n, "", MBT_FILE_OPEN, FILE_ALL_ACCESS_MASK,
                         MBT_FILE_SHARE_RWD, &oreq, &dur, &rec);
    CHECK(st == ST_ACCESS_DENIED,
          "durable_null_denied: null session reclaims the account's handle -> "
          "0x%08x (want 0x%08x)", st, ST_ACCESS_DENIED);

    r = smb2_conn_reopen_raw(env, a);
    smb2_handshake_as(r, NOBODY_USER, NOBODY_PASSWORD);
    st = smb2_create_dur(r, "", MBT_FILE_OPEN, FILE_ALL_ACCESS_MASK,
                         MBT_FILE_SHARE_RWD, &oreq, &dur, &rec);
    CHECK(st == ST_SUCCESS,
          "durable_owner_reclaims: the account reclaims its own handle -> 0x%08x",
          st);
    if (st == ST_SUCCESS) {
        smb2_close(r, rec.file_id);
    }
} /* probe_durable_owner */

/* Same owner, replay (MS-SMB2 3.3.5.9): a replayed DH2Q create that finds
 * the account's parked open by CreateGuid is refused to a null session
 * (Open.DurableOwner is another user), and the account's own replay
 * reclaims it. */
static void
probe_replay_owner(struct smb2_env *env)
{
    struct smb2_conn       *a, *n, *r;
    struct smb2_oplock_req  oreq;
    struct smb2_durable_req dur;
    struct smb2_create_out  o, rec;
    uint32_t                st;

    printf("# --- same owner: durable replay ---\n");

    a = nobody_conn(env);
    memset(&oreq, 0, sizeof(oreq));
    oreq.level = SMB2_OPLOCK_LEVEL_BATCH;
    memset(&dur, 0, sizeof(dur));
    dur.dh2q = 1;
    memset(dur.create_guid, 0xB6, sizeof(dur.create_guid));
    st = smb2_create_dur(a, "replay_nobody", MBT_FILE_OPEN_IF,
                         FILE_ALL_ACCESS_MASK, MBT_FILE_SHARE_RWD, &oreq, &dur,
                         &o);
    CHECK(st == ST_SUCCESS && o.has_dh2q,
          "replay_setup: account's durable open -> 0x%08x (dh2q %d)", st,
          o.has_dh2q);
    if (st != ST_SUCCESS || !o.has_dh2q) {
        return;
    }
    smb2_conn_disconnect(a);
    smb2_quiesce(env);

    n       = smb2_conn_reopen_raw(env, a);
    n->wire = NULL;
    st      = smb2_negotiate(n);
    st      = st == ST_SUCCESS ? smb2_session_setup(n) : st;
    st      = st == ST_SUCCESS ? smb2_tree_connect(n, SHARE_UNC) : st;
    CHECK(st == ST_SUCCESS, "replay_null: null session on the share -> 0x%08x",
          st);
    smb2c_set_next_flags(n, SMB2_FLAGS_REPLAY_OPERATION);
    st = smb2_create_dur(n, "replay_nobody", MBT_FILE_OPEN_IF,
                         FILE_ALL_ACCESS_MASK, MBT_FILE_SHARE_RWD, &oreq, &dur,
                         &rec);
    CHECK(st == ST_ACCESS_DENIED,
          "replay_null_denied: null session replays the account's create -> "
          "0x%08x (want 0x%08x)", st, ST_ACCESS_DENIED);

    r = smb2_conn_reopen_raw(env, a);
    smb2_handshake_as(r, NOBODY_USER, NOBODY_PASSWORD);
    smb2c_set_next_flags(r, SMB2_FLAGS_REPLAY_OPERATION);
    st = smb2_create_dur(r, "replay_nobody", MBT_FILE_OPEN_IF,
                         FILE_ALL_ACCESS_MASK, MBT_FILE_SHARE_RWD, &oreq, &dur,
                         &rec);
    CHECK(st == ST_SUCCESS && memcmp(rec.file_id, o.file_id, 16) == 0,
          "replay_owner_reclaims: the account's replay reclaims its own open "
          "-> 0x%08x (same FileId %d)", st,
          st == ST_SUCCESS && memcmp(rec.file_id, o.file_id, 16) == 0);
    if (st == ST_SUCCESS) {
        smb2_close(r, rec.file_id);
    }
} /* probe_replay_owner */

/* Same owner, PreviousSessionId (MS-SMB2 3.3.5.5.3): a null session that names
 * a real uid-65534 account's session must leave it running; the account
 * naming its own session does close it. */
static void
probe_previous_session_owner(struct smb2_env *env)
{
    struct smb2_conn *p, *n, *q;
    uint32_t          st;

    printf("# --- same owner: PreviousSessionId ---\n");

    p = nobody_conn(env);

    n                  = smb2_conn_open(env);
    n->wire            = NULL;
    st                 = smb2_negotiate(n);
    n->prev_session_id = p->session_id;
    st                 = st == ST_SUCCESS ? smb2_session_setup(n) : st;
    n->prev_session_id = 0;
    CHECK(st == ST_SUCCESS,
          "prev_null: null session naming the account's session -> 0x%08x", st);
    smb2_quiesce(env);
    expect_create(p, "prev_null_leaves_it_running", "prev_p1", ST_SUCCESS);

    q                  = smb2_conn_open(env);
    st                 = smb2_negotiate(q);
    q->prev_session_id = p->session_id;
    st                 = st == ST_SUCCESS ?
        smb2_session_setup_as(q, NOBODY_USER, NOBODY_PASSWORD) : st;
    q->prev_session_id = 0;
    CHECK(st == ST_SUCCESS,
          "prev_owner: the account naming its own session -> 0x%08x", st);
    smb2_quiesce(env);
    expect_create(p, "prev_owner_closes_it", "prev_p2", ST_USER_SESSION_DELETED);
} /* probe_previous_session_owner */

static void
probe_defaults(struct smb2_env *env)
{
    struct smb2_conn *anon, *user;
    uint32_t          st;

    printf("# --- share default: anonymous access off ---\n");

    anon = anon_conn(env);
    st   = smb2_tree_connect(anon, SHARE_UNC);
    CHECK(st == ST_ACCESS_DENIED,
          "defaults_disk_refused: anon TREE_CONNECT share -> 0x%08x", st);

    st = smb2_tree_connect(anon, IPC_UNC);
    CHECK(st == ST_SUCCESS,
          "defaults_ipc_admitted: anon TREE_CONNECT IPC$ -> 0x%08x", st);

    /* smb2_handshake exits on any failure, so reaching the CHECK is the
     * assertion that a real user still connects. */
    user = user_conn(env);
    CHECK(user != NULL, "defaults_user_admitted: user TREE_CONNECT share");
} /* probe_defaults */

static struct smb2_conn *
probe_admitted(struct smb2_env *env)
{
    struct smb2_conn *anon;
    uint32_t          st;

    printf("# --- on: the share allows anonymous access ---\n");

    anon = anon_conn(env);
    st   = smb2_tree_connect(anon, SHARE_UNC);
    CHECK(st == ST_SUCCESS,
          "on_disk_admitted: anon TREE_CONNECT share -> 0x%08x", st);
    return anon;
} /* probe_admitted */

/* The setting belongs to the share (MS-SMB2 3.3.5.7, Share.ConnectSecurity):
 * on one server, a null session is admitted to the share that allows it and
 * refused on a share left at its default.  A real account connects to both. */
static void
probe_per_share(struct smb2_env *env)
{
    struct smb2_conn               *anon, *user;
    struct smb2_create_out          held;
    const struct smb2_wire_profile *profile;
    uint8_t                         info[256];
    uint32_t                        st, info_len = 0;

    printf("# --- per share ---\n");

    anon = anon_conn(env);
    st   = smb2_tree_connect(anon, CLOSED_UNC);
    CHECK(st == ST_ACCESS_DENIED,
          "per_share_default_refused: anon TREE_CONNECT %s -> 0x%08x "
          "(want 0x%08x)", CLOSED_SHARE, st, ST_ACCESS_DENIED);

    st = smb2_tree_connect(anon, SHARE_UNC);
    CHECK(st == ST_SUCCESS,
          "per_share_allowed_admitted: anon TREE_CONNECT share -> 0x%08x", st);

    user = user_conn(env);
    st   = smb2_tree_connect(user, CLOSED_UNC);
    CHECK(st == ST_SUCCESS,
          "per_share_user_admitted: user TREE_CONNECT %s -> 0x%08x",
          CLOSED_SHARE, st);

    /* The same user's session turns anonymous by re-authenticating.  Through
     * its tree on the share that refuses anonymous logons it may not open
     * anything as a null session, but a handle it opened as the user is not
     * refused by that check: QUERY_INFO and CLOSE on it still work. */
    expect_create(user, "per_share_reauth_before", "closed_u1", ST_SUCCESS);
    st = smb2_create(user, "closed_held", MBT_FILE_CREATE,
                     MBT_FILE_READ_ATTRIBUTES,
                     MBT_FILE_SHARE_RWD, NULL, &held);
    CHECK(st == ST_SUCCESS, "per_share_held_open: CREATE closed_held -> 0x%08x",
          st);
    profile = user->wire;
    CHECK(reauth_anon(user) == ST_SUCCESS,
          "per_share_reauth_to_anon: anonymous re-authentication");
    expect_create(user, "per_share_reauth_anon_refused", "closed_u2",
                  ST_ACCESS_DENIED);

    st = smb2_query_info(user, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T,
                         held.file_id, 0, info, sizeof(info), &info_len);
    CHECK(st == ST_SUCCESS, "per_share_held_query: QUERY_INFO on a handle "
          "opened before the re-authentication -> 0x%08x", st);
    st = smb2_close(user, held.file_id);
    CHECK(st == ST_SUCCESS, "per_share_held_close: CLOSE on it -> 0x%08x", st);

    /* Re-authenticating as the user again restores CREATE on that tree. */
    user->wire = profile;
    CHECK(smb2_session_setup(user) == ST_SUCCESS,
          "per_share_reauth_to_user: re-authentication as the user");
    expect_create(user, "per_share_reauth_user_restored", "closed_u3",
                  ST_SUCCESS);
} /* probe_per_share */

/* MS-SMB2 3.3.5.5 step 4: "If Session.IsAnonymous or Session.IsGuest is TRUE,
 * the server MUST fail the request with STATUS_NOT_SUPPORTED."  The check
 * comes before the server verifies the bind's signature.  A null session's
 * signing key derives from an all-zero session key, so any client can sign a
 * bind to it correctly; the refusal must still come on the first leg, and the
 * null session must keep working. */
static void
probe_bind_to_null(
    struct smb2_env *env,
    const char      *policy)
{
    static const uint8_t zero16[16] = { 0 };
    struct smb2_conn    *a, *b, *c;
    uint8_t              key[16];
    uint32_t             st;

    printf("# --- %s: a channel bind to a null session ---\n", policy);

    a = anon_conn(env);
    CHECK(a->dialect == 0x0300,
          "%s_bind_null: null session dialect 0x%04x (want 0x0300)",
          policy, a->dialect);
    smb2w_derive_signing_key(a->dialect, zero16, NULL, key);

    b       = smb2_conn_open(env);
    b->wire = NULL;
    st      = smb2_negotiate(b);
    CHECK(st == ST_SUCCESS, "%s_bind_null: NEGOTIATE -> 0x%08x", policy, st);
    st = smb2c_session_setup_bind_leg(b, a->session_id, key, 1);
    CHECK(st == ST_NOT_SUPPORTED,
          "%s_bind_null_signed: bind leg -> 0x%08x (want 0x%08x)",
          policy, st, ST_NOT_SUPPORTED);

    c       = smb2_conn_open(env);
    c->wire = NULL;
    st      = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s_bind_null: NEGOTIATE -> 0x%08x", policy, st);
    st = smb2c_session_setup_bind_leg(c, a->session_id, key, 0);
    CHECK(st == ST_INVALID_PARAMETER,
          "%s_bind_null_unsigned: bind leg -> 0x%08x (want 0x%08x)",
          policy, st, ST_INVALID_PARAMETER);

    st = smb2_tree_connect(a, IPC_UNC);
    CHECK(st == ST_SUCCESS,
          "%s_bind_null_survives: null session TREE_CONNECT IPC$ -> 0x%08x",
          policy, st);
} /* probe_bind_to_null */

/* Pump until a reply lands or the server drops the connection: 1 for a
 * reply, 0 for a drop, -1 for the wedge ceiling.  The harness's own waits
 * treat a drop as fatal; here it is the expected outcome. */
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

/* TREE_CONNECT to `unc` without the harness's fatal wait. */
static int
tree_connect_or_drop(
    struct smb2_conn *c,
    const char       *unc)
{
    int      b    = smb2c_begin(c, SMB2_TREE_CONNECT, 0);
    uint8_t *body = c->sbuf + b;
    int      plen = utf16le(unc, body + 8);

    p16(body, 0, 9);                    /* StructureSize */
    p16(body, 4, SMB2_HDR_SIZE + 8);    /* PathOffset */
    p16(body, 6, plen);                 /* PathLength */
    smb2c_send(c, 8 + plen);
    return pump_reply_or_drop(c);
} /* tree_connect_or_drop */

/* ECHO without the harness's fatal wait; the header carries the connection's
 * current SessionId. */
static int
echo_or_drop(struct smb2_conn *c)
{
    int      b    = smb2c_begin(c, SMB2_ECHO, 0);
    uint8_t *body = c->sbuf + b;

    p16(body, 0, 4);                    /* StructureSize */
    smb2c_send(c, 4);
    return pump_reply_or_drop(c);
} /* echo_or_drop */

/* One leg of a channel bind carrying `blob`, signed with `signing_key` (the
 * session's key, MS-SMB2 3.2.4.2.3).  Returns the status. */
static uint32_t
bind_leg(
    struct smb2_conn *c,
    uint64_t          target_session_id,
    const uint8_t     signing_key[16],
    const uint8_t    *blob,
    int               blob_len)
{
    int      b;
    uint8_t *body;

    c->session_id = target_session_id;
    b             = smb2c_begin(c, SMB2_SESSION_SETUP, 0);
    body          = c->sbuf + b;
    p16(body, 0, 25);                   /* StructureSize */
    body[2] = 0x01;                     /* Flags = SMB2_SESSION_FLAG_BINDING */
    body[3] = 1;                        /* SecurityMode = SIGNING_ENABLED */
    p16(body, 12, SMB2_HDR_SIZE + 24);  /* SecurityBufferOffset */
    p16(body, 14, (uint16_t) blob_len); /* SecurityBufferLength */
    memcpy(body + 24, blob, blob_len);

    memcpy(c->signing_key, signing_key, 16);
    c->signing_on = 1;
    smb2c_send(c, 24 + blob_len);
    c->signing_on = 0;
    return smb2c_wait(c);
} /* bind_leg */

/* MS-SMB2 3.3.5.5.3 step 4: a successful non-anonymous logon, a channel bind
 * included, ends the connection's constrained state.  So with
 * AllowAnonymousAccess FALSE, a connection whose only logon is a bind to a
 * real user's session must still be served. */
static void
probe_closed_bound_channel(struct smb2_env *env)
{
    static const struct smb2_wire_profile w = {
        .name = "anon", .max_dialect = 0x0300, .ntlmv2 = 1
    };
    struct smb2_conn                     *a, *b, *c;
    uint8_t                               key[16], blob[2048], bind_key[16];
    int                                   n, r;
    uint32_t                              st;

    a       = smb2_conn_open(env);
    a->wire = &w;
    st      = smb2_negotiate(a);
    CHECK(st == ST_SUCCESS, "closed_bound: NEGOTIATE A -> 0x%08x", st);
    st = smb2_session_setup(a);
    CHECK(st == ST_SUCCESS, "closed_bound: user SESSION_SETUP A -> 0x%08x", st);
    smb2w_derive_signing_key(a->dialect, a->session_key, NULL, key);

    b       = smb2_conn_open(env);
    b->wire = &w;
    st      = smb2_negotiate(b);
    CHECK(st == ST_SUCCESS, "closed_bound: NEGOTIATE B -> 0x%08x", st);

    n  = smb2w_ntlm_negotiate(blob, 0, 1);
    st = bind_leg(b, a->session_id, key, blob, n);
    CHECK(st == ST_MORE_PROCESSING_REQUIRED,
          "closed_bound: bind leg 1 -> 0x%08x", st);
    {
        const uint8_t *rbody = b->rbuf + 4 + SMB2_HDR_SIZE;
        uint16_t       soff  = g16(rbody, 4);
        uint16_t       slen  = g16(rbody, 6);

        n = smb2w_ntlm_auth_ntlmv2(b->rbuf + 4 + soff, slen, SMB2W_USER,
                                   SMB2W_PASSWORD, SMB2W_DOMAIN, 1, blob,
                                   bind_key);
    }
    st = bind_leg(b, a->session_id, key, blob, n);
    CHECK(st == ST_SUCCESS, "closed_bound: bind leg 2 -> 0x%08x", st);

    r  = tree_connect_or_drop(b, IPC_UNC);
    st = r == 1 ? g32(b->rbuf + 4, 8) : 0xFFFFFFFFu;
    CHECK(r == 1,
          "closed_bound_served: TREE_CONNECT on a bound channel -> %s 0x%08x "
          "(want a reply)",
          r == 1 ? "reply" : r == 0 ? "connection closed" : "no reply", st);

    /* A bind that authenticates a different user than the session's is
     * refused with STATUS_ACCESS_DENIED, and is not a logon that succeeded:
     * connection C stays constrained, and its next request closes it. */
    c       = smb2_conn_open(env);
    c->wire = &w;
    st      = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "closed_bound: NEGOTIATE C -> 0x%08x", st);

    n  = smb2w_ntlm_negotiate(blob, 0, 1);
    st = bind_leg(c, a->session_id, key, blob, n);
    CHECK(st == ST_MORE_PROCESSING_REQUIRED,
          "closed_bound_refused: bind leg 1 -> 0x%08x", st);
    {
        const uint8_t *rbody = c->rbuf + 4 + SMB2_HDR_SIZE;
        uint16_t       soff  = g16(rbody, 4);
        uint16_t       slen  = g16(rbody, 6);

        n = smb2w_ntlm_auth_ntlmv2(c->rbuf + 4 + soff, slen, NOBODY_USER,
                                   NOBODY_PASSWORD, SMB2W_DOMAIN, 1, blob,
                                   bind_key);
    }
    st = bind_leg(c, a->session_id, key, blob, n);
    CHECK(st == ST_ACCESS_DENIED,
          "closed_bound_refused: bind leg 2 as another user -> 0x%08x "
          "(want 0x%08x)", st, ST_ACCESS_DENIED);

    r = tree_connect_or_drop(c, IPC_UNC);
    CHECK(r == 0,
          "closed_bound_refused_still_constrained: TREE_CONNECT after the "
          "refused bind -> %s (want the connection closed)",
          r == 1 ? "a reply" : r == 0 ? "connection closed" : "no reply, no close");
} /* probe_closed_bound_channel */

/* MS-SMB2 3.3.5.2.9: with AllowAnonymousAccess FALSE, a request that verifies
 * its session on a connection where no non-anonymous logon has succeeded
 * (ConstrainedConnection TRUE) disconnects the connection, with no reply.
 * NEGOTIATE and SESSION_SETUP still work, so the null logon itself succeeds;
 * its first TREE_CONNECT is what closes the connection.  A connection that
 * has had a real logon is no longer constrained, so its null session's
 * requests work. */
static void
probe_server_closed(struct smb2_env *env)
{
    static const struct smb2_wire_profile w = {
        .name = "anon", .max_dialect = 0x0300, .ntlmv2 = 1
    };
    struct smb2_conn                     *anon, *user, *mixed;
    uint64_t                              null_id;
    uint32_t                              st;
    int                                   r;

    printf("# --- closed: the server does not allow anonymous access ---\n");

    anon = anon_conn(env);
    r    = tree_connect_or_drop(anon, IPC_UNC);
    CHECK(r == 0,
          "closed_null_dropped: null session TREE_CONNECT IPC$ -> %s "
          "(want the connection closed)",
          r == 1 ? "a reply" : r == 0 ? "connection closed" : "no reply, no close");

    /* MS-SMB2 3.3.5.17: an ECHO verifies its session (3.3.5.2.9, whose first
     * rule is the disconnect) when it is signed, or unencrypted with a
     * non-zero SessionId.  An unencrypted, unsigned ECHO with SessionId 0
     * verifies nothing and is answered. */
    anon             = anon_conn(env);
    anon->session_id = 0;
    r                = echo_or_drop(anon);
    CHECK(r == 1,
          "closed_echo_no_session_kept: ECHO with SessionId 0 -> %s "
          "(want a reply)",
          r == 1 ? "a reply" : r == 0 ? "connection closed" : "no reply, no close");

    anon = anon_conn(env);
    r    = echo_or_drop(anon);
    CHECK(r == 0,
          "closed_echo_null_session_dropped: ECHO with the null session's "
          "SessionId -> %s (want the connection closed)",
          r == 1 ? "a reply" : r == 0 ? "connection closed" : "no reply, no close");

    user = user_conn(env);
    CHECK(user != NULL, "closed_user_admitted: user TREE_CONNECT share");

    /* One compound: the refused TREE_CONNECT, then a WRITE carrying a
     * payload.  The WRITE never runs, so the server must release its payload
     * when it drops the compound. */
    {
        struct smb2_conn *cc = anon_conn(env);
        uint8_t          *h1 = cc->sbuf + 4, *h2, *b1, *b2;
        int               next, plen, wlen = 65536;

        b1   = cc->sbuf + smb2c_begin(cc, SMB2_TREE_CONNECT, 0);
        plen = utf16le(IPC_UNC, b1 + 8);
        p16(b1, 0, 9);                      /* StructureSize */
        p16(b1, 4, SMB2_HDR_SIZE + 8);      /* PathOffset */
        p16(b1, 6, (uint16_t) plen);        /* PathLength */
        next = (SMB2_HDR_SIZE + 8 + plen + 7) & ~7;
        p32(h1, 20, (uint32_t) next);       /* NextCommand */

        h2 = h1 + next;
        memset(h2, 0, SMB2_HDR_SIZE + 48 + wlen);
        memcpy(h2, h1, 16);                 /* ProtocolId .. CreditRequest */
        p16(h2, 12, SMB2_WRITE);
        p64(h2, 24, g64(h1, 24) + 1);       /* MessageId */
        p64(h2, 40, cc->session_id);
        b2 = h2 + SMB2_HDR_SIZE;
        p16(b2, 0, 49);                     /* StructureSize */
        p16(b2, 2, SMB2_HDR_SIZE + 48);     /* DataOffset */
        p32(b2, 4, (uint32_t) wlen);        /* Length */
        memset(b2 + 16, 0xFF, 16);          /* FileId: none */
        memset(b2 + 48, 0xA5, wlen);

        smb2c_send(cc, next + 48 + wlen);
        cc->msg_id++;                       /* the WRITE took one more */
        r = pump_reply_or_drop(cc);
        CHECK(r == 0,
              "closed_compound_dropped: TREE_CONNECT + WRITE compound -> %s "
              "(want the connection closed)",
              r == 1 ? "a reply" : r == 0 ? "connection closed" : "no reply, no close");
    }

    mixed             = anon_conn(env);
    null_id           = mixed->session_id;
    mixed->wire       = &w;
    mixed->session_id = 0;
    st                = smb2_session_setup(mixed);
    CHECK(st == ST_SUCCESS,
          "closed_mixed: real SESSION_SETUP after a null one -> 0x%08x", st);
    mixed->session_id = null_id;
    r                 = tree_connect_or_drop(mixed, IPC_UNC);
    st                = r == 1 ? g32(mixed->rbuf + 4, 8) : 0xFFFFFFFFu;
    CHECK(r == 1 && st == ST_SUCCESS,
          "closed_mixed_null_admitted: null session TREE_CONNECT IPC$ after a "
          "real logon -> %s 0x%08x",
          r == 1 ? "reply" : r == 0 ? "connection closed" : "no reply", st);

    /* Only a logon that succeeds ends the constrained state (3.3.5.5.3 step
     * 4): after a real logon with the wrong password, the connection is still
     * constrained, and its null session's TREE_CONNECT closes it. */
    mixed             = anon_conn(env);
    null_id           = mixed->session_id;
    mixed->wire       = &w;
    mixed->session_id = 0;
    st                = smb2_session_setup_as(mixed, SMB2W_USER, "not-the-password");
    CHECK(st != ST_SUCCESS,
          "closed_failed_logon: SESSION_SETUP with a wrong password -> 0x%08x "
          "(want a failure)", st);
    mixed->session_id = null_id;
    r                 = tree_connect_or_drop(mixed, IPC_UNC);
    CHECK(r == 0,
          "closed_failed_logon_still_constrained: null session TREE_CONNECT "
          "IPC$ after a failed real logon -> %s (want the connection closed)",
          r == 1 ? "a reply" : r == 0 ? "connection closed" : "no reply, no close");

    probe_closed_bound_channel(env);
} /* probe_server_closed */

int
main(
    int   argc,
    char *argv[])
{
    struct smb2_env                       env;
    struct smb2_env_opts                  opts   = { 0 };
    const char                           *policy = "defaults";
    static const struct smb2_wire_profile w      = {
        .name = "anon", .max_dialect = 0x0300, .ntlmv2 = 1
    };
    int                                   i;

    setvbuf(stdout, NULL, _IONBF, 0);

    /* The durable-reconnect case needs durable handles on and a batch oplock
     * for its handle to be made durable. */
    opts.oplocks            = 1;
    opts.persistent_handles = 1;

    for (i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--policy") == 0 && i + 1 < argc) {
            policy = argv[++i];
        }
    }

    if (strcmp(policy, "defaults") == 0) {
        opts.anon_policy = SMB2_ANON_SHARE_DEFAULT;
    } else if (strcmp(policy, "on") == 0) {
        opts.anon_policy = SMB2_ANON_HARNESS;
    } else if (strcmp(policy, "closed") == 0) {
        opts.anon_policy        = SMB2_ANON_HARNESS;
        opts.anon_server_closed = 1;
    } else {
        fprintf(stderr, "unknown --policy '%s' (defaults|on|closed)\n", policy);
        return 2;
    }

    /* The ntlmv2 profile registers the harness's real account; the anonymous
     * connections drop the profile per connection. */
    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");

    {
        const uint32_t gids[1] = { NOBODY_ID };

        if (chimera_server_add_user(env.server, NOBODY_USER, NOBODY_PASSWORD,
                                    NOBODY_PASSWORD, NULL, NOBODY_ID, NOBODY_ID,
                                    1, gids, 1) != 0) {
            fprintf(stderr, "failed to register %s\n", NOBODY_USER);
            return 1;
        }
    }

    if (opts.anon_server_closed) {
        probe_server_closed(&env);
    } else if (opts.anon_policy == SMB2_ANON_SHARE_DEFAULT) {
        probe_defaults(&env);
        probe_inprogress_compound(&env, "defaults");
        probe_bind_to_null(&env, "defaults");
    } else {
        probe_acl(&env, probe_admitted(&env));
        probe_inprogress_compound(&env, "on");
        probe_bind_to_null(&env, "on");
        probe_durable_owner(&env);
        probe_replay_owner(&env);
        probe_previous_session_owner(&env);

        /* Same mount, second share name, default setting. */
        if (chimera_server_create_share(env.server, CLOSED_SHARE, "share",
                                        0) != 0) {
            fprintf(stderr, "failed to create share %s\n", CLOSED_SHARE);
            return 1;
        }
        probe_per_share(&env);
        smb2_quiesce(&env);
        chimera_server_remove_share(env.server, CLOSED_SHARE);
    }

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);

    if (failures) {
        fprintf(stderr, "%d anonymous-access check(s) FAILED\n", failures);
        return 1;
    }

    printf("# all anonymous-access checks passed (%s)\n", policy);
    return 0;
} /* main */
