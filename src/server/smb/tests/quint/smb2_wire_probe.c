/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * SMB2/3 wire-protection ground-truth probe.
 *
 * Every other probe and the whole trace corpus run over ONE connection
 * profile: SMB 2.1/3.0, an anonymous logon, no signing, no encryption.  That
 * leaves the server's entire protection layer untested -- dialect 3.1.1 and
 * its negotiate contexts, algorithm selection, NTLMv2 credential validation,
 * SMB3 key derivation, message signing, and the TRANSFORM-header encryption
 * path -- even though it sits under every request the corpus already sends.
 *
 * This probe walks a matrix of profiles and, for each, asserts that a full
 * session works end to end: handshake, TREE_CONNECT, CREATE, WRITE, READ back
 * the same bytes, CLOSE.  The assertions are deliberately ordinary file I/O,
 * because that is what makes them ground truth for the protection layer --
 * a wrong signing key, a wrong KDF label, a mis-built transform header or a
 * botched negotiate context does not produce subtly wrong data, it produces a
 * dropped connection or an undecryptable reply.  If the bytes come back, both
 * sides agreed on every one of those.
 *
 * What each profile pins:
 *   W1  3.0  + NTLMv2, unsigned      -- real credential validation
 *                                       (smb_ntlm.c validate_local_user)
 *   W2  2.1  + signing               -- HMAC-SHA256, session key used verbatim
 *   W3  3.0  + signing               -- AES-CMAC, SP800-108 signing-key KDF
 *   W4  3.1.1 + signing, AES-GMAC    -- preauth-bound keys, GMAC nonce rules,
 *                                       negotiate contexts + algorithm select
 *   W5  3.1.1 + signing, AES-CMAC    -- the server honours a client's
 *                                       non-default signing preference
 *   W6  3.0  + encryption            -- pre-3.1.1 cipher KDF ("SMB2AESCCM",
 *                                       "ServerIn "/"ServerOut")
 *   W7  3.1.1 + encryption, GCM      -- transform header + AEAD, 3.1.1 KDF
 *   W8  3.1.1 + encryption, CCM      -- the CCM arm of the same path
 *   W12 3.0  + signing, no KEY_EXCH  -- the session key is the key-exchange
 *                                       key itself, as for every client that
 *                                       follows the server's flags
 *   W16 3.1.1 + signing, steered     -- a Kerberos-first SPNEGO logon the
 *                                       server steers to NTLMSSP, with the
 *                                       extra round trip in the preauth hash
 *                                       (the probe's server has Kerberos off)
 *   W17 3.1.1 + signing, steered     -- the same from a NEGOEX-first client
 *   W18 3.1.1 + signing, steered     -- a NEGOEX-first client whose list also
 *                                       offers Kerberos, against a server
 *                                       that has Kerberos enabled: still
 *                                       steered to NTLMSSP (GSSAPI builds only)
 *
 * A bad-credential case (W9) pins the negative: authentication must FAIL, so
 * that a profile passing tells us the exchange was actually verified rather
 * than waved through.  W10, W11, W13 and W14 pin the key exchange's own
 * negative: an AUTHENTICATE that sets KEY_EXCH must carry a 16-byte
 * EncryptedRandomSessionKey inside the message, and one that carries none, 8
 * bytes, 24 bytes, or 16 bytes running past the end of the message is refused
 * as a bad token (MS-NLMP 3.2.5.1.2) rather than keyed with the wrong key.
 * W12 is the allowed side of that refusal: no KEY_EXCH, no key, accepted.
 *
 * The E profiles pin each server.protocols.smb.encryption mode, as the server
 * presents it and as it answers:
 *   E1, E2    off: no ENCRYPTION_CAPABILITIES context (3.1.1), no
 *             SMB2_GLOBAL_CAP_ENCRYPTION (3.0)
 *   E8, E12   off with a share marked encrypt_data: the cipher (3.1.1) or the
 *             capability (3.0) is offered, and the share's I/O is encrypted
 *   E3-E5     available: the session is not ENCRYPT_DATA; encrypted requests
 *             are answered encrypted, cleartext ones in cleartext
 *   E11       available with a 3.0 client that only signs: let in, cleartext
 *   E6, E7    enabled and required: the session is ENCRYPT_DATA, every reply
 *             encrypted
 *   E13       a mode outside the four, set through the library, fails closed:
 *             it acts as required
 *   E9, E10   a compressed READ reply to an encrypted request, under available
 *             and under an encrypt_data share, is compressed and encrypted
 *
 * L1-L3 are SESSION_SETUPs refused after authentication: L1 a reconnect
 * whose PreviousSessionId names a session of another dialect (MS-SMB2
 * 3.3.5.5.1), L2 "required" refusing a client that does not encrypt, L3 a
 * mode outside the four refusing it the same way.
 *
 * The T profiles pin MS-SMB2 3.3.5.7's rule for a TREE_CONNECT that is
 * neither signed nor encrypted:
 *   T1        3.1.1 on an authenticated session, signing not required: the
 *             server disconnects
 *   T2, T5    3.1.1 with signing required, or on a session that requires
 *             encryption: STATUS_ACCESS_DENIED first (MS-SMB2 3.3.5.2.4,
 *             3.3.5.2.9), connection kept
 *   T3        3.1.1 on an anonymous (null) session: served
 *   T4        3.0 on an authenticated session: served (the rule is 3.1.1's)
 *   T6        T1's session with the TREE_CONNECT signed: served
 *   T7        a related TREE_CONNECT in a compound on an authenticated
 *             session, with a null session set up after it on the same
 *             connection: disconnected (the session is the compound's, not
 *             the connection's last)
 *   T8, T9    T2's and T5's sessions with the TREE_CONNECT related to a
 *             signed ECHO: STATUS_ACCESS_DENIED, as unrelated
 *   T10       a TREE_CONNECT related to the SESSION_SETUP leg that completes
 *             an authenticated logon: disconnected
 *   T11       T1's session with the TREE_CONNECT related to a named-pipe
 *             TRANSCEIVE that carries no input, on a request recycled from
 *             one that did: disconnected, releasing none of the earlier
 *             request's input vectors
 *   T12       T1's session with the TREE_CONNECT related to a SET_INFO
 *             FileFullEaInformation: disconnected, freeing the EA buffer the
 *             parse allocated
 *
 * The R cases put two logons on one connection that requires signing, and
 * send a compound on the first: a signed ECHO, then a signed TREE_CONNECT
 * related to it.  A related request runs on the session of the request before
 * it (MS-SMB2 3.3.5.2.7.2), so that session's key is the one its signature is
 * checked with, whatever else the connection has seen:
 *   R1        after the second logon: both elements served, signed replies
 *   R2        after the second logon logged off again: the same
 *   R3        the TREE_CONNECT signed with the second logon's key instead:
 *             a bad signature, the connection is closed
 *
 * R4 and R5 are what else a related request must not get past on such a
 * connection, with one logon:
 *   R4        an unsigned LOGOFF related to a signed ECHO: every request of
 *             a compound is checked (MS-SMB2 3.3.5.2.4), so it is answered
 *             STATUS_ACCESS_DENIED and the session stays
 *   R5        a TREE_CONNECT related to the SESSION_SETUP leg that completes
 *             the logon, signed with the all-zero key a session has before
 *             its own is derived: disconnected, as T10's unsigned one is
 *
 * Q1 is a request the parse rejects before it looks up a session, an ECHO
 * with a NextCommand of 4 as the second element of a compound, sent after a
 * LOGOFF: it is answered STATUS_INVALID_PARAMETER.  The server takes its
 * request records from a pool, and the one this element gets last served a
 * request of the session that logged off.
 *
 * The C profiles pin cipher selection against
 * server.protocols.smb.encryption_ciphers:
 *   C1-C3     3.1.1 takes the first cipher in the client's list that the
 *             server allows
 *   C4, C5    3.1.1 with nothing in common: the context carries cipher 0;
 *             available lets the session in, in cleartext, required refuses it
 *   C6, C7    3.0 and 3.0.2 without AES-128-CCM: no capability; available lets
 *             the session in, required refuses it
 *
 * With --winbind (run under scripts/ad_test_wrapper.sh) W2-W4 and W7 (as
 * WB2-WB4 and WB7), W10, W11 and W12 run again as a domain user that the
 * server validates through winbind.  winbind returns only the session base
 * key, so this is the case where the server must unwrap the client's key
 * itself.  A client that key-exchanges (as this one does except in W12, and as
 * older Linux kernel cifs clients such as 4.18 do on every new session, whether
 * or not the server offers it) signs with the unwrapped key, so without that
 * step its first signed request fails verification.
 *
 * WB9, the counterpart of W9, logs on as that domain user with the wrong
 * password and must be refused.
 *
 * Built as smb2_wire_probe_wbstub (SMB2W_WBSTUB), --winbind runs the same
 * profiles against wbclient_stub.c instead of a domain controller.  That needs
 * no root, netns or DC, so the winbind branch of the server's NTLM validation
 * runs in the quick tier too.  Against the stub, whose SIDs are known, WB15
 * also checks the identity the logon produced: a file the domain user creates
 * is owned by the user's SID, with its primary group's SID as the group.  WB16
 * sets a DACL naming a user the stub deletes -- winbind cannot name the SID,
 * its idmap cache still maps it -- and reads the same ACE back.  WB17 logs on
 * as a user of a trusted domain whose controller winbind cannot reach, and a
 * DENY naming that user must still refuse it.
 */

#include "smb2_mbt_common.h"
#ifdef SMB2W_WBSTUB
#include "wbclient_stub.h"
#endif /* ifdef SMB2W_WBSTUB */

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

/* *INDENT-OFF* */
/* uncrustify 0.78.1 does not converge on aligned designated initializers: each
 * pass widens the '=' column, so `make syntax` and syntax-check disagree
 * forever.  Same guard as the other aligned tables in the tree. */
static const struct smb2_wire_profile profiles[] = {
    { .name = "W1 3.0 ntlmv2 plain",
      .max_dialect = 0x0300, .ntlmv2 = 1 },
    { .name = "W2 2.1 signed hmac-sha256",
      .max_dialect = 0x0210, .ntlmv2 = 1, .sign = 1 },
    { .name = "W3 3.0 signed aes-cmac",
      .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1 },
    { .name = "W4 3.1.1 signed aes-gmac",
      .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
      .signing_alg = SMB2W_SIGN_AES_GMAC },
    { .name = "W5 3.1.1 signed aes-cmac",
      .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
      .signing_alg = SMB2W_SIGN_AES_CMAC },
    { .name = "W6 3.0 encrypted aes-128-ccm",
      .max_dialect = 0x0300, .ntlmv2 = 1, .encrypt = 1,
      .cipher = SMB2W_CIPHER_AES128_CCM },
    { .name = "W7 3.1.1 encrypted aes-128-gcm",
      .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
      .cipher = SMB2W_CIPHER_AES128_GCM,
      .signing_alg = SMB2W_SIGN_AES_GMAC },
    { .name = "W8 3.1.1 encrypted aes-128-ccm",
      .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
      .cipher = SMB2W_CIPHER_AES128_CCM,
      .signing_alg = SMB2W_SIGN_AES_GMAC },
    { .name = "W12 3.0 signed without key exchange",
      .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1, .no_key_exch = 1 },
};
/* *INDENT-ON* */

/* Drive one profile through a complete session.  Returns the dialect actually
 * negotiated so the caller can assert the profile got the wire it asked for. */
static uint16_t
run_profile(
    const struct smb2_wire_profile *w,
    const char                     *user,
    const char                     *password)
{
    struct smb2_env        env;
    struct smb2_env_opts   opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn      *c;
    struct smb2_create_out co;
    const char             payload[] = "WIREPROBE";   /* 9 bytes, no NUL */
    uint8_t                rdbuf[64];
    uint32_t               st, count = 0, rlen = 0;
    uint16_t               dialect;

    printf("# --- %s ---\n", w->name);

    smb2_env_open_wire(&env, &opts, w);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open(&env);

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w->name, st);

    st = smb2_session_setup_as(c, user, password);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w->name, st);

    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w->name, st);

    printf("#   dialect=0x%04x signing_alg=0x%04x cipher=0x%04x "
           "signing_on=%d encrypt_on=%d\n",
           c->dialect, c->signing_alg, c->cipher, c->signing_on, c->encrypt_on);

    st = smb2_create(c, "wire.txt", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "%s: CREATE -> 0x%08x", w->name, st);

    st = smb2_write(c, co.file_id, 0, payload, 9, &count);
    CHECK(st == ST_SUCCESS && count == 9,
          "%s: WRITE 9 bytes -> 0x%08x (count=%u)", w->name, st, count);

    st = smb2_read(c, co.file_id, 0, 9, rdbuf, &rlen);
    CHECK(st == ST_SUCCESS && rlen == 9 && memcmp(rdbuf, payload, 9) == 0,
          "%s: READ returns the bytes written (len=%u)", w->name, rlen);

    st = smb2_close(c, co.file_id);
    CHECK(st == ST_SUCCESS, "%s: CLOSE -> 0x%08x", w->name, st);

    dialect = c->dialect;

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
    return dialect;
} /* run_profile */

/* A profile whose password is wrong must be REFUSED.  Without this, every
 * positive result above is compatible with a server that accepts anything. */
static void
run_bad_credentials(void)
{
    struct smb2_env                       env;
    struct smb2_env_opts                  opts = { 0 };
    struct smb2_conn                     *c;
    uint32_t                              st;
    static const struct smb2_wire_profile w = {
        .name = "W9 bad password", .max_dialect = 0x0300, .ntlmv2 = 1
    };

    printf("# --- %s ---\n", w.name);

    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");

    /* Re-register the account with a DIFFERENT password than the client will
     * present, so the NTLMv2 proof cannot verify. */
    chimera_server_remove_user(env.server, SMB2W_USER);
    {
        const uint32_t gids[1] = { SMB2W_GID };

        chimera_server_add_user(env.server, SMB2W_USER, "not-the-password",
                                "not-the-password", NULL,
                                SMB2W_UID, SMB2W_GID, 1, gids, 1);
    }

    c = smb2_conn_open(&env);

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w.name, st);

    st = smb2_session_setup(c);
    CHECK(st != ST_SUCCESS,
          "%s: SESSION_SETUP is REFUSED (0x%08x)", w.name, st);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_bad_credentials */

/* SESSION_SETUP whose AUTHENTICATE sets KEY_EXCH but carries an
 * EncryptedRandomSessionKey of kx_len bytes instead of 16, or, with
 * past_end, 16 bytes whose offset runs them 8 bytes past the end of the
 * message.  The key is the last field of the payload smb2w_ntlm_auth_ntlmv2
 * builds, so resizing it is a matter of trimming or padding the message and
 * fixing its length fields. */
static uint32_t
session_setup_bad_kx(
    struct smb2_conn *c,
    const char       *user,
    const char       *password,
    uint16_t          kx_len,
    int               past_end)
{
    const struct smb2_wire_profile *w = c->wire;
    uint8_t                         blob[2048], session_key[16];
    int                             n;
    uint32_t                        st;

    n  = smb2w_ntlm_negotiate(blob, 0, 1);
    st = smb2c_session_setup_leg(c, blob, n);
    if (st != ST_MORE_PROCESSING_REQUIRED) {
        return st;
    }
    c->session_id = g64(c->rbuf + 4, 40);

    {
        const uint8_t *rbody = c->rbuf + 4 + SMB2_HDR_SIZE;
        uint16_t       soff  = g16(rbody, 4);
        uint16_t       slen  = g16(rbody, 6);

        n = smb2w_ntlm_auth_ntlmv2(c->rbuf + 4 + soff, slen, user, password,
                                   w->winbind_domain ? w->winbind_domain : SMB2W_DOMAIN,
                                   1, blob, session_key);
    }

    if (past_end) {
        p32(blob, 56, n - 8);
    } else {
        if (kx_len > 16) {
            memset(blob + n, 0xa5, kx_len - 16);
        }
        n += kx_len - 16;
        p16(blob, 52, kx_len);
        p16(blob, 54, kx_len);
    }

    return smb2c_session_setup_leg(c, blob, n);
} /* session_setup_bad_kx */

/* A KEY_EXCH AUTHENTICATE without a usable EncryptedRandomSessionKey must be
 * refused as a malformed token.  Accepting it would key the session with the
 * key-exchange key, which a key-exchanging client never signs with. */
static void
run_bad_key_exchange(
    const struct smb2_wire_profile *w,
    const char                     *user,
    const char                     *password,
    uint16_t                        kx_len,
    int                             past_end)
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { 0 };
    struct smb2_conn    *c;
    uint32_t             st;

    printf("# --- %s ---\n", w->name);

    smb2_env_open_wire(&env, &opts, w);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open(&env);

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w->name, st);

    st = session_setup_bad_kx(c, user, password, kx_len, past_end);
    CHECK(st == ST_INVALID_PARAMETER,
          "%s: SESSION_SETUP is refused as a bad token (0x%08x)", w->name, st);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_bad_key_exchange */

static void
run_profiles(
    const struct smb2_wire_profile *list,
    unsigned int                    count,
    const char                     *user,
    const char                     *password)
{
    unsigned int i;

    for (i = 0; i < count; i++) {
        uint16_t dialect = run_profile(&list[i], user, password);

        /* The profile asked for a ceiling; the server picks within it.  A
         * 3.1.1 profile that quietly settled for 3.0 would still pass every
         * I/O check above while testing none of the 3.1.1 paths, so pin the
         * dialect itself. */
        if (list[i].max_dialect == 0x0311) {
            CHECK(dialect == 0x0311,
                  "%s: negotiated 3.1.1 (0x%04x)", list[i].name, dialect);
        }
    }
} /* run_profiles */

/* SMB2_SESSION_FLAG_ENCRYPT_DATA (MS-SMB2 2.2.6): the server requires the
 * session's traffic to be encrypted. */
#define WIRE_SESSION_FLAG_ENCRYPT_DATA 0x0004

/* One CREATE / WRITE / READ / CLOSE round on an established tree, so a check
 * can say "I/O works" in one line. */
static void
wire_io(
    struct smb2_conn *c,
    const char       *name,
    const char       *step)
{
    struct smb2_create_out co;
    const char             payload[] = "WIREPROBE";   /* 9 bytes, no NUL */
    uint8_t                rdbuf[64];
    uint32_t               st, count = 0, rlen = 0;

    st = smb2_create(c, "wire.txt", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "%s: %s CREATE -> 0x%08x", name, step, st);
    st = smb2_write(c, co.file_id, 0, payload, 9, &count);
    CHECK(st == ST_SUCCESS && count == 9,
          "%s: %s WRITE -> 0x%08x (count=%u)", name, step, st, count);
    st = smb2_read(c, co.file_id, 0, 9, rdbuf, &rlen);
    CHECK(st == ST_SUCCESS && rlen == 9 && memcmp(rdbuf, payload, 9) == 0,
          "%s: %s READ returns the bytes written (len=%u)", name, step, rlen);
    st = smb2_close(c, co.file_id);
    CHECK(st == ST_SUCCESS, "%s: %s CLOSE -> 0x%08x", name, step, st);
} /* wire_io */

/* With server.protocols.smb.encryption off the server must not claim to
 * encrypt: a 3.1.1 NEGOTIATE that carries an ENCRYPTION_CAPABILITIES context
 * gets none back (MS-SMB2 3.3.5.4: "If IsEncryptionSupported is FALSE, the
 * server MUST ignore the context"), and a 3.0 client that advertises
 * SMB2_GLOBAL_CAP_ENCRYPTION does not get it echoed.  A client that sees
 * neither knows at NEGOTIATE that the server does not encrypt, instead of
 * encrypting anyway and being disconnected. */
static void
run_encryption_off(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile off311 = {
        .name = "E1 3.1.1 server encryption off",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC,
        .server_encryption = SMB2W_SERVER_ENC_OFF
    };
    static const struct smb2_wire_profile off30 = {
        .name = "E2 3.0 server encryption off",
        .max_dialect = 0x0300, .ntlmv2 = 1, .encrypt = 1,
        .server_encryption = SMB2W_SERVER_ENC_OFF
    };
    /* *INDENT-ON* */
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint32_t             st;

    printf("# --- %s ---\n", off311.name);
    smb2_env_open_wire(&env, &opts, &off311);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "%s: NEGOTIATE 3.1.1 -> 0x%08x (0x%04x)", off311.name, st, c->dialect);
    CHECK(!c->encryption_ctx,
          "%s: no ENCRYPTION_CAPABILITIES context in the response", off311.name);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", off311.name, st);
    CHECK(!(c->session_flags & WIRE_SESSION_FLAG_ENCRYPT_DATA),
          "%s: session not marked ENCRYPT_DATA (0x%04x)", off311.name,
          c->session_flags);
    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", off311.name, st);
    wire_io(c, off311.name, "signed");
    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);

    /* NEGOTIATE only: this client advertises encryption and would encrypt
     * after SESSION_SETUP, which is exactly what the missing capability tells
     * it not to do. */
    printf("# --- %s ---\n", off30.name);
    smb2_env_open_wire(&env, &opts, &off30);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0300,
          "%s: NEGOTIATE 3.0 -> 0x%08x (0x%04x)", off30.name, st, c->dialect);
    CHECK(!(c->server_caps & SMB2_GLOBAL_CAP_ENCRYPTION),
          "%s: SMB2_GLOBAL_CAP_ENCRYPTION not echoed (caps 0x%08x)",
          off30.name, c->server_caps);
    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_encryption_off */

/* server.protocols.smb.encryption "available": the server offers encryption
 * but does not ask for it.  A client that encrypts on its own is answered
 * encrypted; the session is not marked ENCRYPT_DATA, so the same session's
 * cleartext requests are answered in cleartext. */
static void
run_encryption_available(const struct smb2_wire_profile *w)
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint32_t             st, before;

    printf("# --- %s ---\n", w->name);
    smb2_env_open_wire(&env, &opts, w);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == w->max_dialect,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", w->name, st, c->dialect);
    if (w->max_dialect == 0x0311) {
        CHECK(c->encryption_ctx && c->cipher == w->cipher,
              "%s: ENCRYPTION_CAPABILITIES context selects 0x%04x (got %d, 0x%04x)",
              w->name, w->cipher, c->encryption_ctx, c->cipher);
    } else {
        CHECK(c->server_caps & SMB2_GLOBAL_CAP_ENCRYPTION,
              "%s: SMB2_GLOBAL_CAP_ENCRYPTION echoed (caps 0x%08x)",
              w->name, c->server_caps);
    }
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w->name, st);
    CHECK(!(c->session_flags & WIRE_SESSION_FLAG_ENCRYPT_DATA),
          "%s: session not marked ENCRYPT_DATA (0x%04x)", w->name,
          c->session_flags);
    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w->name, st);

    /* The client encrypts on its own (the profile arms it at SESSION_SETUP). */
    before = c->encrypted_replies;
    wire_io(c, w->name, "encrypted");
    CHECK(c->encrypted_replies >= before + 4,
          "%s: encrypted requests answered encrypted (%u of 4)", w->name,
          c->encrypted_replies - before);

    /* The same session in cleartext, signed as a client that does not
     * encrypt would. */
    c->encrypt_on = 0;
    c->signing_on = 1;
    before        = c->encrypted_replies;
    wire_io(c, w->name, "cleartext");
    CHECK(c->encrypted_replies == before,
          "%s: cleartext requests answered in cleartext (%u encrypted)",
          w->name, c->encrypted_replies - before);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_encryption_available */

/* "enabled" and "required" still force encryption: the session is marked
 * ENCRYPT_DATA. */
static void
run_encryption_forced(const struct smb2_wire_profile *w)
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint32_t             st, before;

    printf("# --- %s ---\n", w->name);
    smb2_env_open_wire(&env, &opts, w);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w->name, st);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w->name, st);
    CHECK(c->session_flags & WIRE_SESSION_FLAG_ENCRYPT_DATA,
          "%s: session marked ENCRYPT_DATA (0x%04x)", w->name, c->session_flags);
    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w->name, st);
    before = c->encrypted_replies;
    wire_io(c, w->name, "encrypted");
    CHECK(c->encrypted_replies >= before + 4,
          "%s: requests answered encrypted (%u of 4)", w->name,
          c->encrypted_replies - before);
    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_encryption_forced */

/* Off, but the share is marked encrypt_data: the server still supports
 * encryption (MS-SMB2 IsEncryptionSupported), so the client is told so -- a
 * 3.1.1 client by a cipher in the ENCRYPTION_CAPABILITIES context, a 3.0 or
 * 3.0.2 client by SMB2_GLOBAL_CAP_ENCRYPTION -- and can reach the share
 * encrypted.  The session itself is not encrypt-all; the share is what asks
 * for encryption. */
static void
run_encryption_off_share(const struct smb2_wire_profile *w)
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint32_t             st, before;

    printf("# --- %s ---\n", w->name);
    smb2_env_open_wire(&env, &opts, w);
    smb2_env_fs_setup(&env, "fs0");
    CHECK(chimera_server_share_set_encrypt_data(env.server, "share") == 0,
          "%s: share marked encrypt_data", w->name);
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == w->max_dialect,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", w->name, st, c->dialect);
    if (w->max_dialect == 0x0311) {
        CHECK(c->encryption_ctx && c->cipher == w->cipher,
              "%s: ENCRYPTION_CAPABILITIES context selects 0x%04x (got %d, 0x%04x)",
              w->name, w->cipher, c->encryption_ctx, c->cipher);
    } else {
        CHECK(c->server_caps & SMB2_GLOBAL_CAP_ENCRYPTION,
              "%s: SMB2_GLOBAL_CAP_ENCRYPTION echoed (caps 0x%08x)",
              w->name, c->server_caps);
    }
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w->name, st);
    CHECK(!(c->session_flags & WIRE_SESSION_FLAG_ENCRYPT_DATA),
          "%s: session not marked ENCRYPT_DATA (0x%04x)", w->name,
          c->session_flags);
    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w->name, st);
    before = c->encrypted_replies;
    wire_io(c, w->name, "encrypted");
    CHECK(c->encrypted_replies >= before + 4,
          "%s: encrypted requests answered encrypted (%u of 4)", w->name,
          c->encrypted_replies - before);
    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_encryption_off_share */

/* "available" lets in a client that does not encrypt at all: a 3.0 client
 * that signs and never advertises encryption gets a session that is not
 * ENCRYPT_DATA, and its cleartext requests are answered in cleartext. */
static void
run_encryption_available_cleartext(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile w = {
        .name = "E11 3.0 server encryption available, client signs only",
        .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1,
        .server_encryption = SMB2W_SERVER_ENC_AVAILABLE
    };
    /* *INDENT-ON* */
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint32_t             st;

    printf("# --- %s ---\n", w.name);
    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0300,
          "%s: NEGOTIATE 3.0 -> 0x%08x (0x%04x)", w.name, st, c->dialect);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w.name, st);
    CHECK(!(c->session_flags & WIRE_SESSION_FLAG_ENCRYPT_DATA),
          "%s: session not marked ENCRYPT_DATA (0x%04x)", w.name,
          c->session_flags);
    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w.name, st);
    wire_io(c, w.name, "signed");
    CHECK(c->encrypted_replies == 0,
          "%s: answered in cleartext (%u encrypted)", w.name,
          c->encrypted_replies);
    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_encryption_available_cleartext */

/* A READ that asks for a compressed reply, on a request the client
 * encrypted, is answered compressed AND encrypted (MS-SMB2 3.3.4.1.4,
 * compress-then-encrypt 3.1.4.4), whether the encryption came from the
 * client's own choice under "available" or from a share marked
 * encrypt_data.  Neither marks the session ENCRYPT_DATA, which is the case a
 * compression decision keyed on that flag alone sends in cleartext. */
static void
run_encryption_compressed(
    const struct smb2_wire_profile *w,
    int                             share_encrypt)
{
    struct smb2_env        env;
    struct smb2_env_opts   opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn      *c;
    struct smb2_create_out co;
    static uint8_t         payload[32 * 1024];
    static uint8_t         readback[16 * 1024];
    uint32_t               st, count = 0, rlen = 0, enc0, comp0;
    int                    off;

    for (off = 0; off < (int) sizeof(payload); off++) {
        payload[off] = (uint8_t) ("WIREPROBE"[off % 9]);
    }

    printf("# --- %s ---\n", w->name);
    smb2_env_open_wire(&env, &opts, w);
    smb2_env_fs_setup(&env, "fs0");
    if (share_encrypt) {
        CHECK(chimera_server_share_set_encrypt_data(env.server, "share") == 0,
              "%s: share marked encrypt_data", w->name);
    }
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->compress_on && c->encryption_ctx &&
          c->cipher == w->cipher,
          "%s: NEGOTIATE selects compression and 0x%04x (0x%08x, comp %d, ctx %d)",
          w->name, w->cipher, st, c->compress_on, c->encryption_ctx);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w->name, st);
    CHECK(!(c->session_flags & WIRE_SESSION_FLAG_ENCRYPT_DATA),
          "%s: session not marked ENCRYPT_DATA (0x%04x)", w->name,
          c->session_flags);
    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w->name, st);
    st = smb2_create(c, "comp.dat", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "%s: CREATE -> 0x%08x", w->name, st);
    for (off = 0; off < (int) sizeof(payload); off += 16384) {
        st = smb2_write(c, co.file_id, (uint64_t) off, payload + off, 16384,
                        &count);
        CHECK(st == ST_SUCCESS && count == 16384,
              "%s: WRITE at %d -> 0x%08x (count=%u)", w->name, off, st, count);
    }

    enc0  = c->encrypted_replies;
    comp0 = c->compressed_replies;
    st    = smb2_read(c, co.file_id, 0, sizeof(readback), readback, &rlen);
    CHECK(st == ST_SUCCESS && rlen == sizeof(readback) &&
          memcmp(readback, payload, sizeof(readback)) == 0,
          "%s: READ returns the bytes written (0x%08x, len=%u)", w->name, st,
          rlen);
    CHECK(c->compressed_replies - comp0 == 1,
          "%s: READ reply compressed (%u)", w->name,
          c->compressed_replies - comp0);
    CHECK(c->encrypted_replies - enc0 == 1,
          "%s: compressed READ reply encrypted (%u)", w->name,
          c->encrypted_replies - enc0);
    st = smb2_close(c, co.file_id);
    CHECK(st == ST_SUCCESS, "%s: CLOSE -> 0x%08x", w->name, st);
    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_encryption_compressed */

static void
run_encryption_modes(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile available[] = {
        { .name = "E3 3.1.1 server encryption available, aes-128-gcm",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .cipher = SMB2W_CIPHER_AES128_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_AVAILABLE },
        { .name = "E4 3.0 server encryption available",
          .max_dialect = 0x0300, .ntlmv2 = 1, .encrypt = 1,
          .server_encryption = SMB2W_SERVER_ENC_AVAILABLE },
        { .name = "E5 3.0.2 server encryption available",
          .max_dialect = 0x0302, .ntlmv2 = 1, .encrypt = 1,
          .server_encryption = SMB2W_SERVER_ENC_AVAILABLE },
    };
    static const struct smb2_wire_profile forced[] = {
        { .name = "E6 3.1.1 server encryption enabled",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .cipher = SMB2W_CIPHER_AES128_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_ENABLED },
        { .name = "E7 3.1.1 server encryption required",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .cipher = SMB2W_CIPHER_AES128_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_REQUIRED },
        { .name = "E13 3.1.1 server encryption mode outside the four, as required",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .cipher = SMB2W_CIPHER_AES128_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_INVALID },
    };
    static const struct smb2_wire_profile off_share[] = {
        { .name = "E8 3.1.1 server encryption off, share encrypt_data",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .cipher = SMB2W_CIPHER_AES128_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_OFF },
        { .name = "E12 3.0 server encryption off, share encrypt_data",
          .max_dialect = 0x0300, .ntlmv2 = 1, .encrypt = 1,
          .server_encryption = SMB2W_SERVER_ENC_OFF },
    };
    static const struct smb2_wire_profile comp_available = {
        .name = "E9 3.1.1 server encryption available, compressed READ",
        .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
        .cipher = SMB2W_CIPHER_AES128_GCM,
        .signing_alg = SMB2W_SIGN_AES_GMAC,
        .compress = 1, .compress_alg = SMB2_COMPRESSION_LZ77,
        .server_encryption = SMB2W_SERVER_ENC_AVAILABLE
    };
    static const struct smb2_wire_profile comp_share = {
        .name = "E10 3.1.1 server encryption off, share encrypt_data, compressed READ",
        .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
        .cipher = SMB2W_CIPHER_AES128_GCM,
        .signing_alg = SMB2W_SIGN_AES_GMAC,
        .compress = 1, .compress_alg = SMB2_COMPRESSION_LZ77,
        .server_encryption = SMB2W_SERVER_ENC_OFF
    };
    /* *INDENT-ON* */
    unsigned int i;

    run_encryption_off();
    for (i = 0; i < sizeof(off_share) / sizeof(off_share[0]); i++) {
        run_encryption_off_share(&off_share[i]);
    }
    for (i = 0; i < sizeof(available) / sizeof(available[0]); i++) {
        run_encryption_available(&available[i]);
    }
    for (i = 0; i < sizeof(forced) / sizeof(forced[0]); i++) {
        run_encryption_forced(&forced[i]);
    }
    run_encryption_compressed(&comp_available, 0);
    run_encryption_compressed(&comp_share, 1);
    run_encryption_available_cleartext();
} /* run_encryption_modes */

/* The server offers encryption but no cipher the client can use: a 3.1.1
 * client gets an ENCRYPTION_CAPABILITIES context carrying cipher 0 (MS-SMB2
 * 3.3.5.4), a 3.0/3.0.2 client no SMB2_GLOBAL_CAP_ENCRYPTION.  Under
 * "available" the session goes on in cleartext; under "required" it is
 * refused. */
static void
run_cipher_none(const struct smb2_wire_profile *w)
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint32_t             st, before;
    int                  required = (w->server_encryption == SMB2W_SERVER_ENC_REQUIRED);

    printf("# --- %s ---\n", w->name);
    smb2_env_open_wire(&env, &opts, w);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == w->max_dialect,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", w->name, st, c->dialect);
    if (w->max_dialect == 0x0311) {
        CHECK(c->encryption_ctx && c->cipher == 0,
              "%s: ENCRYPTION_CAPABILITIES context carries cipher 0 (got %d, 0x%04x)",
              w->name, c->encryption_ctx, c->cipher);
    } else {
        CHECK(!(c->server_caps & SMB2_GLOBAL_CAP_ENCRYPTION),
              "%s: no SMB2_GLOBAL_CAP_ENCRYPTION (caps 0x%08x)",
              w->name, c->server_caps);
    }
    st = smb2_session_setup(c);
    if (required) {
        CHECK(st == ST_ACCESS_DENIED,
              "%s: SESSION_SETUP refused -> 0x%08x", w->name, st);
    } else {
        CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w->name, st);
        CHECK(!(c->session_flags & WIRE_SESSION_FLAG_ENCRYPT_DATA),
              "%s: session not marked ENCRYPT_DATA (0x%04x)", w->name,
              c->session_flags);
        /* A client with no cipher signs instead. */
        c->encrypt_on = 0;
        c->signing_on = 1;
        st            = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
        CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w->name, st);
        before = c->encrypted_replies;
        wire_io(c, w->name, "cleartext");
        CHECK(c->encrypted_replies == before,
              "%s: cleartext requests answered in cleartext (%u encrypted)",
              w->name, c->encrypted_replies - before);
    }
    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_cipher_none */

/* A SESSION_SETUP the server refuses after authenticating releases the
 * request's security buffer like any other: under AddressSanitizer a refusal
 * that skips it fails the run on the leak.  L2 is "required" refusing a
 * session that cannot encrypt: a 3.0 client that signs and never offers
 * encryption (MS-SMB2 3.3.5.5.3: STATUS_ACCESS_DENIED).  L3 is the same
 * client against a mode outside the four, set through the library: it acts
 * as required, so it refuses too, where "enabled" would let the session in. */
static void
run_required_refusal(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile refusals[] = {
        { .name = "L2 3.0 server encryption required, client does not encrypt",
          .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1,
          .server_encryption = SMB2W_SERVER_ENC_REQUIRED },
        { .name = "L3 3.0 server encryption mode outside the four, client does not encrypt",
          .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1,
          .server_encryption = SMB2W_SERVER_ENC_INVALID },
    };
    /* *INDENT-ON* */
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint32_t             st;
    size_t               i;

    for (i = 0; i < sizeof(refusals) / sizeof(refusals[0]); i++) {
        const struct smb2_wire_profile *w = &refusals[i];

        printf("# --- %s ---\n", w->name);
        smb2_env_open_wire(&env, &opts, w);
        smb2_env_fs_setup(&env, "fs0");
        c  = smb2_conn_open(&env);
        st = smb2_negotiate(c);
        CHECK(st == ST_SUCCESS && c->dialect == 0x0300,
              "%s: NEGOTIATE 3.0 -> 0x%08x (0x%04x)", w->name, st, c->dialect);
        st = smb2_session_setup(c);
        CHECK(st == ST_ACCESS_DENIED,
              "%s: SESSION_SETUP -> 0x%08x (want ACCESS_DENIED)", w->name, st);
        smb2_env_fs_teardown(&env, "fs0");
        smb2_env_stop(&env);
    }
} /* run_required_refusal */

/* L1 is the other refusal: a reconnect whose PreviousSessionId names a session
 * of another dialect (MS-SMB2 3.3.5.5.1: STATUS_USER_SESSION_DELETED). */
static void
run_reconnect_other_dialect(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile w30 = {
        .name = "L1 3.0 session, then a 3.1.1 reconnect naming it",
        .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1,
    };
    static const struct smb2_wire_profile w311 = {
        .name = "L1 3.1.1 reconnect",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_CMAC,
    };
    /* *INDENT-ON* */
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c1, *c2;
    uint32_t             st;

    printf("# --- %s ---\n", w30.name);
    smb2_env_open_wire(&env, &opts, &w30);
    smb2_env_fs_setup(&env, "fs0");
    c1 = smb2_conn_open(&env);
    st = smb2_negotiate(c1);
    CHECK(st == ST_SUCCESS && c1->dialect == 0x0300,
          "%s: first NEGOTIATE -> 0x%08x (0x%04x)", w30.name, st, c1->dialect);
    st = smb2_session_setup(c1);
    CHECK(st == ST_SUCCESS, "%s: first SESSION_SETUP -> 0x%08x", w30.name, st);

    c2                  = smb2_conn_open(&env);
    c2->wire            = &w311;
    c2->prev_session_id = c1->session_id;
    st                  = smb2_negotiate(c2);
    CHECK(st == ST_SUCCESS && c2->dialect == 0x0311,
          "%s: reconnect NEGOTIATE -> 0x%08x (0x%04x)", w30.name, st, c2->dialect);
    st = smb2_session_setup(c2);
    CHECK(st == 0xC0000203u,
          "%s: reconnect SESSION_SETUP -> 0x%08x (want USER_SESSION_DELETED)",
          w30.name, st);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_reconnect_other_dialect */

/* server.protocols.smb.encryption_ciphers: the server selects from the
 * client's list in the client's order, skipping any cipher the setting leaves
 * out. */
static void
run_cipher_list(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile selected[] = {
        /* .cipher is the cipher the server must select. */
        { .name = "C1 3.1.1 client prefers aes-128-ccm over aes-128-gcm",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .ciphers = { SMB2W_CIPHER_AES128_CCM, SMB2W_CIPHER_AES128_GCM },
          .ncipher = 2, .cipher = SMB2W_CIPHER_AES128_CCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_AVAILABLE },
        { .name = "C2 3.1.1 server allows only aes-256-gcm, client lists it second",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .ciphers = { SMB2W_CIPHER_AES128_GCM, SMB2W_CIPHER_AES256_GCM },
          .ncipher = 2, .cipher = SMB2W_CIPHER_AES256_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_AVAILABLE,
          .server_ciphers = CHIMERA_SMB_CIPHER_AES_256_GCM },
        { .name = "C3 3.1.1 client's first cipher not allowed, second taken",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .ciphers = { SMB2W_CIPHER_AES256_GCM, SMB2W_CIPHER_AES128_CCM,
                       SMB2W_CIPHER_AES128_GCM },
          .ncipher = 3, .cipher = SMB2W_CIPHER_AES128_CCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_AVAILABLE,
          .server_ciphers = CHIMERA_SMB_CIPHER_AES_128_CCM |
                            CHIMERA_SMB_CIPHER_AES_128_GCM },
    };
    static const struct smb2_wire_profile none[] = {
        { .name = "C4 3.1.1 available, no allowed cipher in the client's list",
          .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
          .ciphers = { SMB2W_CIPHER_AES128_GCM, SMB2W_CIPHER_AES128_CCM },
          .ncipher = 2,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_AVAILABLE,
          .server_ciphers = CHIMERA_SMB_CIPHER_AES_256_GCM },
        { .name = "C5 3.1.1 required, no allowed cipher in the client's list",
          .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
          .ciphers = { SMB2W_CIPHER_AES128_GCM },
          .ncipher = 1,
          .signing_alg = SMB2W_SIGN_AES_GMAC,
          .server_encryption = SMB2W_SERVER_ENC_REQUIRED,
          .server_ciphers = CHIMERA_SMB_CIPHER_AES_256_GCM },
        { .name = "C6 3.0 available, aes-128-ccm not allowed",
          .max_dialect = 0x0300, .ntlmv2 = 1, .encrypt = 1,
          .server_encryption = SMB2W_SERVER_ENC_AVAILABLE,
          .server_ciphers = CHIMERA_SMB_CIPHER_AES_128_GCM |
                            CHIMERA_SMB_CIPHER_AES_256_GCM },
        { .name = "C7 3.0.2 required, aes-128-ccm not allowed",
          .max_dialect = 0x0302, .ntlmv2 = 1, .encrypt = 1,
          .server_encryption = SMB2W_SERVER_ENC_REQUIRED,
          .server_ciphers = CHIMERA_SMB_CIPHER_AES_256_GCM },
    };
    /* *INDENT-ON* */
    unsigned int i;

    for (i = 0; i < sizeof(selected) / sizeof(selected[0]); i++) {
        run_encryption_available(&selected[i]);
    }
    for (i = 0; i < sizeof(none) / sizeof(none[0]); i++) {
        run_cipher_none(&none[i]);
    }
} /* run_cipher_list */

/* ---- SPNEGO steering ---------------------------------------------------- */

/* *INDENT-OFF* */
/* negTokenInit, mechTypes [MS KRB5, KRB5, NEGOEX, NTLMSSP] with an opaque
 * mechToken standing in for the AP-REQ: the first SESSION_SETUP leg of a
 * domain-joined Windows client that holds a ticket for the server name. */
static const uint8_t spnego_windows_kerberos_first[] = {
    0x60, 0x46,
    0x06, 0x06, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x02,
    0xa0, 0x3c,
    0x30, 0x3a,
    0xa0, 0x30,
    0x30, 0x2e,
    0x06, 0x09, 0x2a, 0x86, 0x48, 0x82, 0xf7, 0x12, 0x01, 0x02, 0x02,
    0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02,
    0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x1e,
    0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x0a,
    0xa2, 0x06,
    0x04, 0x04, 0xde, 0xad, 0xbe, 0xef,
};

/* negTokenInit, mechTypes [NEGOEX, NTLMSSP] with an opaque mechToken: a
 * NEGOEX-first client that does not offer Kerberos. */
static const uint8_t spnego_negoex_first[] = {
    0x60, 0x30,
    0x06, 0x06, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x02,
    0xa0, 0x26,
    0x30, 0x24,
    0xa0, 0x1a,
    0x30, 0x18,
    0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x1e,
    0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x0a,
    0xa2, 0x06,
    0x04, 0x04, 0xde, 0xad, 0xbe, 0xef,
};

#ifdef CHIMERA_HAVE_GSSAPI
/* negTokenInit, mechTypes [NEGOEX, KRB5, NTLMSSP] with an opaque mechToken:
 * NEGOEX first; Kerberos offered, but not as the optimistic mechanism. */
static const uint8_t spnego_negoex_then_kerberos[] = {
    0x60, 0x3b,
    0x06, 0x06, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x02,
    0xa0, 0x31,
    0x30, 0x2f,
    0xa0, 0x25,
    0x30, 0x23,
    0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x1e,
    0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02,
    0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x0a,
    0xa2, 0x06,
    0x04, 0x04, 0xde, 0xad, 0xbe, 0xef,
};
#endif /* ifdef CHIMERA_HAVE_GSSAPI */

/* The steering reply: negTokenResp { negState accept-incomplete,
 * supportedMech NTLMSSP } and no responseToken. */
static const uint8_t spnego_ntlmssp_hint[] = {
    0xa1, 0x15,
    0x30, 0x13,
    0xa0, 0x03, 0x0a, 0x01, 0x01,
    0xa1, 0x0c,
    0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x0a,
};

/* The reply that completes the logon: negTokenResp { negState
 * accept-completed }. */
static const uint8_t spnego_accept_completed[] = {
    0xa1, 0x07,
    0x30, 0x05,
    0xa0, 0x03, 0x0a, 0x01, 0x00,
};
/* *INDENT-ON* */

static int
der_len_size(int len)
{
    return len < 0x80 ? 1 : (len < 0x100 ? 2 : 3);
} /* der_len_size */

static int
der_put_header(
    uint8_t *o,
    uint8_t  tag,
    int      len)
{
    int n = 0;

    o[n++] = tag;
    if (len < 0x80) {
        o[n++] = (uint8_t) len;
    } else if (len < 0x100) {
        o[n++] = 0x81;
        o[n++] = (uint8_t) len;
    } else {
        o[n++] = 0x82;
        o[n++] = (uint8_t) (len >> 8);
        o[n++] = (uint8_t) len;
    }
    return n;
} /* der_put_header */

/* negTokenResp { responseToken tok }: how a client carries each token of the
 * mechanism it was steered to (a1 L  30 L  a2 L  04 L tok). */
static int
spnego_response_token(
    const uint8_t *tok,
    int            tok_len,
    uint8_t       *o)
{
    int octet = 1 + der_len_size(tok_len) + tok_len;
    int a2    = 1 + der_len_size(octet) + octet;
    int seq   = 1 + der_len_size(a2) + a2;
    int n     = 0;

    n += der_put_header(o + n, 0xa1, seq);
    n += der_put_header(o + n, 0x30, a2);
    n += der_put_header(o + n, 0xa2, octet);
    n += der_put_header(o + n, 0x04, tok_len);
    memcpy(o + n, tok, tok_len);
    return n + tok_len;
} /* spnego_response_token */

/* The security buffer of the SESSION_SETUP response in c->rbuf, or NULL and
 * a zero length when the response carries none or is too short to hold the
 * one it declares. */
static const uint8_t *
session_setup_reply_token(
    struct smb2_conn *c,
    int              *len)
{
    const uint8_t *rbody = c->rbuf + 4 + SMB2_HDR_SIZE;
    uint16_t       soff, slen;

    *len = 0;
    if (c->rlen < 4 + SMB2_HDR_SIZE + 8) {
        return NULL;
    }
    soff = g16(rbody, 4);
    slen = g16(rbody, 6);
    if (slen == 0 || 4 + (int) soff + slen > c->rlen) {
        return NULL;
    }
    *len = slen;
    return c->rbuf + 4 + soff;
} /* session_setup_reply_token */

/* Step *off past the DER header of the element at p[*off], which must carry
 * `tag`.  Returns 0 when the tag differs, the header does not fit in len
 * bytes, or the length uses a form no SESSION_SETUP token needs. */
static int
der_enter(
    const uint8_t *p,
    int            len,
    int           *off,
    uint8_t        tag)
{
    int left = len - *off;

    if (left < 2 || p[*off] != tag) {
        return 0;
    }
    if (p[*off + 1] < 0x80) {
        *off += 2;
    } else if (p[*off + 1] == 0x81 && left >= 3) {
        *off += 3;
    } else if (p[*off + 1] == 0x82 && left >= 4) {
        *off += 4;
    } else {
        return 0;
    }
    return 1;
} /* der_enter */

/* The mechanism token of a negTokenResp { negState accept-incomplete,
 * supportedMech NTLMSSP, responseToken }, which is how the server carries its
 * CHALLENGE to a client that wraps its own tokens.  NULL and a zero length
 * for any other shape. */
static const uint8_t *
spnego_challenge_token(
    const uint8_t *tok,
    int            tok_len,
    int           *len)
{
    /* The steering hint is the same negState and supportedMech with no
     * responseToken after them, so its body is the prefix expected here. */
    const uint8_t *state     = spnego_ntlmssp_hint + 4;
    const int      state_len = (int) sizeof(spnego_ntlmssp_hint) - 4;
    int            off       = 0;

    *len = 0;
    if (!tok || !der_enter(tok, tok_len, &off, 0xa1) ||
        !der_enter(tok, tok_len, &off, 0x30)) {
        return NULL;
    }
    if (tok_len - off < state_len || memcmp(tok + off, state, state_len) != 0) {
        return NULL;
    }
    off += state_len;
    if (!der_enter(tok, tok_len, &off, 0xa2) ||
        !der_enter(tok, tok_len, &off, 0x04)) {
        return NULL;
    }
    *len = tok_len - off;
    return tok + off;
} /* spnego_challenge_token */

/* A complete steered logon.  The client opens with a negTokenInit whose
 * optimistic mechanism the server does not accept but which also offers
 * NTLMSSP.  The server must answer with the steering hint rather than refuse,
 * and the client then runs NTLMSSP on the same SessionId, each token inside a
 * negTokenResp:
 *
 *   negTokenInit              -> MORE_PROCESSING_REQUIRED, hint
 *   NTLMSSP NEGOTIATE         -> MORE_PROCESSING_REQUIRED, CHALLENGE
 *   NTLMSSP AUTHENTICATE      -> SUCCESS
 *   signed file I/O
 *
 * At 3.1.1 the signing key is bound to the preauth-integrity hash, and the
 * steering round trip is one more request and one more response in it.  If
 * either side left that leg out, the keys would differ, so the signed
 * TREE_CONNECT and the file I/O after it are what show the hash was kept
 * right across the extra leg. */
static void
run_steered_logon(
    const struct smb2_wire_profile *w,
    const uint8_t                  *init_token,
    int                             init_len)
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { 0 };
    struct smb2_conn    *c;
    const uint8_t       *tok, *chal;
    uint8_t              ntlm[2048], blob[2048];
    uint8_t              preauth_at_auth[SMB2W_PREAUTH_HASH_SIZE];
    uint64_t             session_id;
    uint32_t             st;
    int                  n, tok_len = 0, chal_len = 0, have_chal;

    printf("# --- %s ---\n", w->name);

    smb2_env_open_wire(&env, &opts, w);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open(&env);

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w->name, st);
    CHECK(c->dialect == w->max_dialect,
          "%s: negotiated 0x%04x (wanted 0x%04x)", w->name, c->dialect, w->max_dialect);

    /* Leg 1: the optimistic token the server cannot take. */
    st = smb2c_session_setup_leg(c, init_token, init_len);
    CHECK(st == ST_MORE_PROCESSING_REQUIRED,
          "%s: the first leg is steered, not refused (0x%08x)", w->name, st);
    if (st != ST_MORE_PROCESSING_REQUIRED) {
        goto out;
    }

    session_id = g64(c->rbuf + 4, 40);
    CHECK(session_id != 0, "%s: the steering reply carries a SessionId", w->name);

    tok = session_setup_reply_token(c, &tok_len);
    CHECK(tok && tok_len == (int) sizeof(spnego_ntlmssp_hint) &&
          memcmp(tok, spnego_ntlmssp_hint, sizeof(spnego_ntlmssp_hint)) == 0,
          "%s: the steering reply names NTLMSSP as supportedMech (%d bytes)",
          w->name, tok_len);

    c->session_id = session_id;

    /* Leg 2: restart with NTLMSSP on the SessionId the hint came back with. */
    n  = smb2w_ntlm_negotiate(ntlm, 0, 1);
    n  = spnego_response_token(ntlm, n, blob);
    st = smb2c_session_setup_leg(c, blob, n);
    CHECK(st == ST_MORE_PROCESSING_REQUIRED,
          "%s: NTLMSSP NEGOTIATE on the steered session -> 0x%08x", w->name, st);
    if (st != ST_MORE_PROCESSING_REQUIRED) {
        goto out;
    }
    CHECK(g64(c->rbuf + 4, 40) == session_id,
          "%s: the CHALLENGE comes back on the same SessionId", w->name);

    tok       = session_setup_reply_token(c, &tok_len);
    chal      = spnego_challenge_token(tok, tok_len, &chal_len);
    have_chal = chal && chal_len >= 48 &&
        memcmp(chal, "NTLMSSP\0", 8) == 0 && g32(chal, 8) == 2;
    CHECK(have_chal,
          "%s: the reply is negTokenResp accept-incomplete carrying an NTLMSSP CHALLENGE (%d bytes)",
          w->name, chal_len);
    if (!have_chal) {
        goto out;
    }

    /* Leg 3: AUTHENTICATE.  The session keys bind to the preauth hash as it
     * stands once this request is folded in. */
    n = smb2w_ntlm_auth_ntlmv2(chal, chal_len, SMB2W_USER, SMB2W_PASSWORD,
                               SMB2W_DOMAIN, 1, ntlm, c->session_key);
    n  = spnego_response_token(ntlm, n, blob);
    st = smb2c_session_setup_leg_capture(c, blob, n, preauth_at_auth);
    CHECK(st == ST_SUCCESS, "%s: AUTHENTICATE completes the logon (0x%08x)", w->name, st);
    if (st != ST_SUCCESS) {
        goto out;
    }
    tok = session_setup_reply_token(c, &tok_len);
    CHECK(tok && tok_len == (int) sizeof(spnego_accept_completed) &&
          memcmp(tok, spnego_accept_completed, sizeof(spnego_accept_completed)) == 0,
          "%s: the final reply is negTokenResp accept-completed (%d bytes)",
          w->name, tok_len);
    smb2c_arm_protection(c, preauth_at_auth);

    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: signed TREE_CONNECT -> 0x%08x", w->name, st);

    wire_io(c, w->name, "steered");

 out:
    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_steered_logon */

#ifdef SMB2W_WBSTUB
/* The account the stub answers for. */
#define WINBIND_USER        WBSTUB_USER
#define WINBIND_PASSWORD    WBSTUB_PASSWORD
#else /* ifdef SMB2W_WBSTUB */
/* The domain user scripts/ad_test_wrapper.sh creates. */
#define WINBIND_USER        "testuser1"
#define WINBIND_PASSWORD    "Password1!"
#endif /* ifdef SMB2W_WBSTUB */

/* STATUS_LOGON_FAILURE.  The server returns it for every logon winbind
 * refuses, whatever the reason, so on its own it does not say the password
 * was the reason.  The WB profiles that log on with the right password in the
 * same run are what show that. */
#define WB_ST_LOGON_FAILURE 0xc000006du

/* The winbind counterpart of W9: the domain controller (or the stub playing
 * one) must refuse a proof made with the wrong password, or the WB profiles
 * passing would show nothing about the winbind branch's checks. */
static void
run_bad_winbind_password(const char *domain)
{
    struct smb2_env      env;
    struct smb2_env_opts opts = { 0 };
    struct smb2_conn    *c;
    uint32_t             st;

    /* *INDENT-OFF* */
    const struct smb2_wire_profile w = {
        .name = "WB9 bad password through winbind",
        .max_dialect = 0x0300, .ntlmv2 = 1, .winbind_domain = domain
    };
    /* *INDENT-ON* */

    printf("# --- %s ---\n", w.name);

    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open(&env);

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w.name, st);

    st = smb2_session_setup_as(c, WINBIND_USER, "not-the-password");
    CHECK(st == WB_ST_LOGON_FAILURE,
          "%s: SESSION_SETUP is REFUSED as a logon failure (0x%08x)", w.name, st);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_bad_winbind_password */

#ifdef SMB2W_WBSTUB
/* The identity half of the winbind logon.  A file the domain user creates must
 * be owned by the user's SID, with the primary group's SID as its group.  The
 * owner is the SID the logon returned.  The group comes back through the gid
 * it mapped to, so a primary group that failed to map (the server then falls
 * back to gid = uid) shows here as the uid's algorithmic SID. */
static void
run_winbind_identity(const char *domain)
{
    struct smb2_env        env;
    struct smb2_env_opts   opts = { 0 };
    struct smb2_conn      *c;
    struct smb2_create_out co;
    struct smb2_sd         sd;
    uint8_t                buf[2048];
    uint32_t               st, len = 0;

    /* *INDENT-OFF* */
    const struct smb2_wire_profile w = {
        .name = "WB15 a new file is owned by the domain user",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC, .winbind_domain = domain
    };
    /* *INDENT-ON* */

    printf("# --- %s ---\n", w.name);

    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open(&env);

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w.name, st);

    st = smb2_session_setup_as(c, WINBIND_USER, WINBIND_PASSWORD);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w.name, st);

    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w.name, st);

    st = smb2_create(c, "owned.txt", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "%s: CREATE -> 0x%08x", w.name, st);

    if (st == ST_SUCCESS) {
        st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                             SMB2_SEC_OWNER | SMB2_SEC_GROUP, buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS, "%s: QUERY_INFO security -> 0x%08x", w.name, st);

        if (st == ST_SUCCESS && smb2_sd_parse(buf, len, &sd) == 0) {
            CHECK(sd.have_owner && strcmp(sd.owner, WBSTUB_USER_SID) == 0,
                  "%s: owner is the user's SID %s (got %s)", w.name,
                  WBSTUB_USER_SID, sd.have_owner ? sd.owner : "none");
            CHECK(sd.have_group && strcmp(sd.group, WBSTUB_GROUP_SID) == 0,
                  "%s: group is the primary group's SID %s (got %s)", w.name,
                  WBSTUB_GROUP_SID, sd.have_group ? sd.group : "none");
        } else if (st == ST_SUCCESS) {
            CHECK(0, "%s: security descriptor parses (%u bytes)", w.name, len);
        }

        st = smb2_close(c, co.file_id);
        CHECK(st == ST_SUCCESS, "%s: CLOSE -> 0x%08x", w.name, st);
    }

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_winbind_identity */

/* A DACL that still names a deleted user, as a client applying an inherited
 * ACL to existing files sends it.  Winbind can no longer name the SID, though
 * its idmap cache still maps it to a uid: the server must take the DACL and
 * keep that ACE as the same SID -- an opaque principal that matches nobody --
 * not refuse the descriptor or drop the entry. */
static void
run_winbind_deleted_ace(const char *domain)
{
    struct smb2_env        env;
    struct smb2_env_opts   opts = { 0 };
    struct smb2_conn      *c;
    struct smb2_create_out co;
    struct smb2_sd         sd;
    struct smb2_sd_ace     ace[2];
    uint8_t                built[1024], buf[2048];
    uint32_t               st, len = 0;
    unsigned               before;
    int                    nlen, i, found = 0;

    /* *INDENT-OFF* */
    const struct smb2_wire_profile w = {
        .name = "WB16 a DACL naming a deleted domain user round-trips",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC, .winbind_domain = domain
    };
    /* *INDENT-ON* */

    printf("# --- %s ---\n", w.name);

    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open(&env);

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w.name, st);

    st = smb2_session_setup_as(c, WINBIND_USER, WINBIND_PASSWORD);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w.name, st);

    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w.name, st);

    st = smb2_create(c, "gone_ace.txt", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "%s: CREATE -> 0x%08x", w.name, st);

    if (st == ST_SUCCESS) {
        memset(ace, 0, sizeof(ace));
        ace[0].type        = 0; /* ACCESS_ALLOWED */
        ace[0].access_mask = MBT_FILE_ALL_ACCESS;
        snprintf(ace[0].sid, sizeof(ace[0].sid), "%s", WBSTUB_USER_SID);
        ace[1].type        = 0;
        ace[1].access_mask = 0x00120089u; /* FILE_GENERIC_READ */
        snprintf(ace[1].sid, sizeof(ace[1].sid), "%s", WBSTUB_GONE_SID);

        nlen = smb2_sd_build(built, sizeof(built), NULL, NULL, ace, 2);
        CHECK(nlen > 0, "%s: built the DACL (%d bytes)", w.name, nlen);

        before = __atomic_load_n(&wbstub_lookup_calls, __ATOMIC_RELAXED);
        st     = nlen > 0 ?
            smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                               SMB2_SEC_DACL, built, (uint32_t) nlen) :
            ST_INVALID_PARAMETER;
        CHECK(st == ST_SUCCESS, "%s: SET_INFO dacl -> 0x%08x", w.name, st);
        CHECK(__atomic_load_n(&wbstub_lookup_calls, __ATOMIC_RELAXED) > before,
              "%s: the server asked winbind about the DACL's SIDs", w.name);

        st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                             SMB2_SEC_DACL, buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS, "%s: QUERY_INFO dacl -> 0x%08x", w.name, st);

        if (st == ST_SUCCESS && smb2_sd_parse(buf, len, &sd) == 0) {
            CHECK(sd.have_dacl, "%s: the descriptor has a DACL", w.name);
            for (i = 0; i < sd.nace; i++) {
                if (strcmp(sd.ace[i].sid, WBSTUB_GONE_SID) == 0 &&
                    sd.ace[i].type == 0 &&
                    sd.ace[i].access_mask == 0x00120089u) {
                    found++;
                }
            }
            CHECK(found == 1, "%s: the ACE for %s comes back once, unchanged "
                  "(%d found in %d ACEs)", w.name, WBSTUB_GONE_SID, found,
                  sd.nace);
        } else if (st == ST_SUCCESS) {
            CHECK(0, "%s: security descriptor parses (%u bytes)", w.name, len);
        }

        st = smb2_close(c, co.file_id);
        CHECK(st == ST_SUCCESS, "%s: CLOSE -> 0x%08x", w.name, st);
    }

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_winbind_deleted_ace */

/* A DENY naming a live user of a trusted domain while winbind cannot name
 * that user.  Winbind looks a trusted domain's SIDs up through its own
 * controller, which answers here while the trusted domain's does not (the
 * stub names none of its SIDs), so the failed lookup says nothing about the
 * account.  The user denies itself FILE_READ_DATA and allows Everyone
 * everything: a read open must be refused by the DENY, and a write open shows
 * the ALLOW still applies. */
static void
run_winbind_trusted_deny(const char *domain)
{
    struct smb2_env        env;
    struct smb2_env_opts   opts = { 0 };
    struct smb2_conn      *c;
    struct smb2_create_out co;
    struct smb2_sd_ace     ace[2];
    uint8_t                built[1024];
    uint32_t               st;
    int                    nlen;

    /* *INDENT-OFF* */
    const struct smb2_wire_profile w = {
        .name = "WB17 a DENY naming a trusted-domain user holds while its "
                "controller is out of reach",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC, .winbind_domain = domain
    };
    /* *INDENT-ON* */

    printf("# --- %s ---\n", w.name);

    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");

    c = smb2_conn_open(&env);

    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS, "%s: NEGOTIATE -> 0x%08x", w.name, st);

    st = smb2_session_setup_in(c, WBSTUB_TRUST_DOMAIN, WBSTUB_TRUST_USER,
                               WBSTUB_PASSWORD);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP as %s\\%s -> 0x%08x", w.name,
          WBSTUB_TRUST_DOMAIN, WBSTUB_TRUST_USER, st);

    /* The logon caches the user's SID and uid for ten minutes, and a session
     * outlives that.  Drop the entry, as its expiry would, so that the
     * DACL's SID is resolved through winbind. */
    CHECK(chimera_server_remove_user(env.server, WBSTUB_TRUST_USER) == 0,
          "%s: dropped the identity the logon cached", w.name);

    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT -> 0x%08x", w.name, st);

    st = smb2_create(c, "trust_deny.txt", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "%s: CREATE -> 0x%08x", w.name, st);

    if (st == ST_SUCCESS) {
        memset(ace, 0, sizeof(ace));
        ace[0].type        = 1; /* ACCESS_DENIED */
        ace[0].access_mask = MBT_FILE_READ_DATA;
        snprintf(ace[0].sid, sizeof(ace[0].sid), "%s", WBSTUB_TRUST_SID);
        ace[1].type        = 0; /* ACCESS_ALLOWED */
        ace[1].access_mask = MBT_FILE_ALL_ACCESS;
        snprintf(ace[1].sid, sizeof(ace[1].sid), "S-1-1-0"); /* Everyone */

        nlen = smb2_sd_build(built, sizeof(built), NULL, NULL, ace, 2);
        CHECK(nlen > 0, "%s: built the DACL (%d bytes)", w.name, nlen);

        st = nlen > 0 ?
            smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                               SMB2_SEC_DACL, built, (uint32_t) nlen) :
            ST_INVALID_PARAMETER;
        CHECK(st == ST_SUCCESS, "%s: SET_INFO dacl -> 0x%08x", w.name, st);

        st = smb2_close(c, co.file_id);
        CHECK(st == ST_SUCCESS, "%s: CLOSE -> 0x%08x", w.name, st);

        st = smb2_create(c, "trust_deny.txt", MBT_FILE_OPEN, MBT_FILE_READ_DATA,
                         MBT_FILE_SHARE_RWD, NULL, &co);
        CHECK(st == ST_ACCESS_DENIED,
              "%s: the DENY refuses a read open -> 0x%08x", w.name, st);
        if (st == ST_SUCCESS) {
            smb2_close(c, co.file_id);
        }

        st = smb2_create(c, "trust_deny.txt", MBT_FILE_OPEN, MBT_FILE_WRITE_DATA,
                         MBT_FILE_SHARE_RWD, NULL, &co);
        CHECK(st == ST_SUCCESS,
              "%s: the ALLOW still grants a write open -> 0x%08x", w.name, st);
        if (st == ST_SUCCESS) {
            st = smb2_close(c, co.file_id);
            CHECK(st == ST_SUCCESS, "%s: CLOSE -> 0x%08x", w.name, st);
        }
    }

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_winbind_trusted_deny */
#endif /* ifdef SMB2W_WBSTUB */

static int
run_winbind(void)
{
#ifdef SMB2W_WBSTUB
    const char *domain = WBSTUB_DOMAIN;
#else /* ifdef SMB2W_WBSTUB */
    const char *domain     = getenv("AD_DOMAIN");
    const char *socket_dir = getenv("WINBINDD_SOCKET_DIR");

    if (!domain || !socket_dir) {
        printf("# SKIP: --winbind needs AD_DOMAIN and WINBINDD_SOCKET_DIR "
               "(run under scripts/ad_test_wrapper.sh)\n");
        return 77;
    }
#endif /* ifdef SMB2W_WBSTUB */

    /* *INDENT-OFF* */
    const struct smb2_wire_profile wb_profiles[] = {
        { .name = "WB2 2.1 signed hmac-sha256",
          .max_dialect = 0x0210, .ntlmv2 = 1, .sign = 1,
          .winbind_domain = domain },
        { .name = "WB3 3.0 signed aes-cmac",
          .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1,
          .winbind_domain = domain },
        { .name = "WB4 3.1.1 signed aes-gmac",
          .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
          .signing_alg = SMB2W_SIGN_AES_GMAC, .winbind_domain = domain },
        { .name = "WB7 3.1.1 encrypted aes-128-gcm",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .cipher = SMB2W_CIPHER_AES128_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC, .winbind_domain = domain },
        { .name = "WB12 3.0 signed without key exchange",
          .max_dialect = 0x0300, .ntlmv2 = 1, .sign = 1, .no_key_exch = 1,
          .winbind_domain = domain },
    };
    const struct smb2_wire_profile no_key = {
        .name = "WB10 key exchange without a key", .max_dialect = 0x0300,
        .ntlmv2 = 1, .winbind_domain = domain
    };
    const struct smb2_wire_profile short_key = {
        .name = "WB11 key exchange with an 8-byte key", .max_dialect = 0x0300,
        .ntlmv2 = 1, .winbind_domain = domain
    };
    /* *INDENT-ON* */

    run_profiles(wb_profiles,
                 sizeof(wb_profiles) / sizeof(wb_profiles[0]),
                 WINBIND_USER, WINBIND_PASSWORD);
    run_bad_key_exchange(&no_key, WINBIND_USER, WINBIND_PASSWORD, 0, 0);
    run_bad_key_exchange(&short_key, WINBIND_USER, WINBIND_PASSWORD, 8, 0);
    run_bad_winbind_password(domain);
#ifdef SMB2W_WBSTUB
    run_winbind_identity(domain);
    run_winbind_deleted_ace(domain);
    run_winbind_trusted_deny(domain);

    /* Every check above can fail for one reason: the server's libwbclient
     * calls bound to the real library, not the stub.  Name it. */
    CHECK(wbstub_auth_calls > 0,
          "the server's winbind logons reached the stub (%u calls)",
          wbstub_auth_calls);
#endif /* ifdef SMB2W_WBSTUB */
    return 0;
} /* run_winbind */

/* Pump until the server answers (1, its status in *status) or closes the
 * connection (0).  -1 is the hang ceiling: neither happened. */
static int
wait_reply_or_drop(
    struct smb2_conn *c,
    uint32_t         *status)
{
    uint64_t deadline = smb2c_now_ms() + SMB2C_HANG_MS;

    while (!c->reply_ready && !c->disconnected) {
        smb2_pump(c->env);
        if (smb2c_now_ms() >= deadline) {
            return -1;
        }
    }
    if (c->reply_ready) {
        *status = g32(c->rbuf + 4, 8);
        return 1;
    }
    return 0;
} /* wait_reply_or_drop */

/* Send a TREE_CONNECT with neither a signature nor encryption, whatever the
 * session would otherwise apply, and wait for the outcome. */
static int
tree_connect_unprotected(
    struct smb2_conn *c,
    uint32_t         *status)
{
    int      b          = smb2c_begin(c, SMB2_TREE_CONNECT, 0);
    uint8_t *body       = c->sbuf + b;
    int      plen       = utf16le("\\\\127.0.0.1\\share", body + 8);
    int      signing_on = c->signing_on;
    int      encrypt_on = c->encrypt_on;

    p16(body, 0, 9);                        /* StructureSize */
    p16(body, 4, SMB2_HDR_SIZE + 8);        /* PathOffset */
    p16(body, 6, plen);                     /* PathLength */

    c->signing_on = 0;
    c->encrypt_on = 0;
    smb2c_send(c, 8 + plen);
    c->signing_on = signing_on;
    c->encrypt_on = encrypt_on;

    return wait_reply_or_drop(c, status);
} /* tree_connect_unprotected */

/* Wait for the answer to a two-element compound.  On a reply, *status is the
 * second element's status: the TREE_CONNECT's. */
static int
wait_compound_reply_or_drop(
    struct smb2_conn *c,
    uint32_t         *status)
{
    int      r = wait_reply_or_drop(c, status);
    uint32_t next;

    if (r == 1) {
        next = g32(c->rbuf + 4, 20);
        if (next == 0 || 4 + next + SMB2_HDR_SIZE > (uint32_t) c->rlen) {
            *status = 0xFFFFFFFF;            /* one element only */
        } else {
            *status = g32(c->rbuf + 4 + next, 8);
        }
    }
    return r;
} /* wait_compound_reply_or_drop */

/* Append a TREE_CONNECT at `h2`, related to the element at `h1`, whose header
 * it copies; returns its length.  The caller sets h1's NextCommand. */
static int
append_related_tree_connect(
    struct smb2_conn *c,
    const uint8_t    *h1,
    uint8_t          *h2)
{
    uint8_t *body = h2 + SMB2_HDR_SIZE;
    int      plen;

    memset(h2, 0, SMB2_HDR_SIZE + 8 + 128);
    memcpy(h2, h1, SMB2_HDR_SIZE);
    p16(h2, 12, SMB2_TREE_CONNECT);
    p32(h2, 16, SMB2_FLAGS_RELATED_OPERATIONS);
    p32(h2, 20, 0);                          /* NextCommand: last */
    p64(h2, 24, c->msg_id + 1);
    memset(h2 + 48, 0, 16);                  /* Signature: unsigned */
    plen = utf16le("\\\\127.0.0.1\\share", body + 8);
    p16(body, 0, 9);                         /* StructureSize */
    p16(body, 4, SMB2_HDR_SIZE + 8);         /* PathOffset */
    p16(body, 6, plen);                      /* PathLength */
    return SMB2_HDR_SIZE + 8 + plen;
} /* append_related_tree_connect */

/* Send a built compound of `len` bytes after the first header with neither
 * session signing nor encryption applied, and wait for the outcome. */
static int
send_compound_unprotected(
    struct smb2_conn *c,
    int               len,
    uint32_t         *status)
{
    int signing_on = c->signing_on;
    int encrypt_on = c->encrypt_on;
    int r;

    c->signing_on = 0;
    c->encrypt_on = 0;
    smb2c_send(c, len - SMB2_HDR_SIZE);
    c->msg_id++;                             /* the related element's id */
    r             = wait_compound_reply_or_drop(c, status);
    c->signing_on = signing_on;
    c->encrypt_on = encrypt_on;
    return r;
} /* send_compound_unprotected */

/* A compound on the connection's current session: an ECHO, then an unsigned,
 * unencrypted TREE_CONNECT related to it, which inherits the ECHO's session
 * (MS-SMB2 3.3.5.2.7.2).  With `sign_lead` the ECHO alone is signed with the
 * session's key, as each element of a compound is signed on its own. */
static int
compound_related_tree_connect(
    struct smb2_conn *c,
    int               sign_lead,
    uint32_t         *status)
{
    int      b    = smb2c_begin(c, SMB2_ECHO, 0);
    uint8_t *h1   = c->sbuf + 4;
    int      len1 = SMB2_HDR_SIZE + 8;       /* ECHO body 4, padded to 8 */
    int      len2;

    p16(c->sbuf + b, 0, 4);                  /* ECHO StructureSize */
    p32(h1, 20, len1);                       /* NextCommand */
    len2 = append_related_tree_connect(c, h1, h1 + len1);

    if (sign_lead) {
        uint8_t sig[16];

        p32(h1, 16, g32(h1, 16) | SMB2_FLAGS_SIGNED);
        memset(h1 + 48, 0, 16);
        smb2w_sign(c->dialect, c->signing_alg, c->signing_key, h1, len1, sig);
        memcpy(h1 + 48, sig, 16);
    }

    return send_compound_unprotected(c, len1 + len2, status);
} /* compound_related_tree_connect */

/* Log on in a compound: the NTLM NEGOTIATE leg alone, then the AUTHENTICATE
 * leg with an unencrypted TREE_CONNECT related to it, unsigned, or signed
 * with `key` when one is given.  The related TREE_CONNECT inherits the
 * session the AUTHENTICATE leg completes. */
static int
compound_authenticate_tree_connect(
    struct smb2_conn *c,
    const uint8_t    *key,
    uint32_t         *status)
{
    const struct smb2_wire_profile *w = c->wire;
    uint8_t                         blob[2048];
    uint8_t                         session_key[16];
    uint8_t                        *h1;
    uint8_t                        *body;
    int                             b, n, len1, len2;
    uint32_t                        st;

    n  = smb2w_ntlm_negotiate(blob, 0, !w->no_key_exch);
    st = smb2c_session_setup_leg(c, blob, n);
    CHECK(st == ST_MORE_PROCESSING_REQUIRED,
          "%s: SESSION_SETUP NEGOTIATE leg -> 0x%08x", w->name, st);
    c->session_id = g64(c->rbuf + 4, 40);
    {
        const uint8_t *rbody = c->rbuf + 4 + SMB2_HDR_SIZE;
        uint16_t       soff  = g16(rbody, 4);
        uint16_t       slen  = g16(rbody, 6);

        n = smb2w_ntlm_auth_ntlmv2(c->rbuf + 4 + soff, slen, SMB2W_USER,
                                   SMB2W_PASSWORD, SMB2W_DOMAIN,
                                   !w->no_key_exch, blob, session_key);
    }

    b    = smb2c_begin(c, SMB2_SESSION_SETUP, 0);
    h1   = c->sbuf + 4;
    body = c->sbuf + b;
    p16(body, 0, 25);                        /* StructureSize */
    body[3] = 1;                             /* SecurityMode = SIGNING_ENABLED */
    p16(body, 12, SMB2_HDR_SIZE + 24);       /* SecurityBufferOffset */
    p16(body, 14, (uint16_t) n);             /* SecurityBufferLength */
    memcpy(body + 24, blob, (size_t) n);
    len1 = (SMB2_HDR_SIZE + 24 + n + 7) & ~7;
    memset(body + 24 + n, 0, (size_t) (len1 - (SMB2_HDR_SIZE + 24 + n)));
    p32(h1, 20, len1);                       /* NextCommand */
    len2 = append_related_tree_connect(c, h1, h1 + len1);

    if (key) {
        uint8_t *h2 = h1 + len1;
        uint8_t  sig[16];

        p32(h2, 16, g32(h2, 16) | SMB2_FLAGS_SIGNED);
        smb2w_sign(c->dialect, c->signing_alg, key, h2, len2, sig);
        memcpy(h2 + 48, sig, 16);
    }

    return send_compound_unprotected(c, len1 + len2, status);
} /* compound_authenticate_tree_connect */

#define WIRE_FSCTL_PIPE_TRANSCEIVE 0x0011C017u

/* Send the request built at the start of c->sbuf, `len1` bytes with its
 * padding, signed with the session's key, followed by an unsigned,
 * unencrypted TREE_CONNECT related to it. */
static int
compound_signed_lead_tree_connect(
    struct smb2_conn *c,
    int               len1,
    uint32_t         *status)
{
    uint8_t *h1 = c->sbuf + 4;
    int      len2;
    uint8_t  sig[16];

    p32(h1, 20, len1);                       /* NextCommand */
    len2 = append_related_tree_connect(c, h1, h1 + len1);

    p32(h1, 16, g32(h1, 16) | SMB2_FLAGS_SIGNED);
    memset(h1 + 48, 0, 16);
    smb2w_sign(c->dialect, c->signing_alg, c->signing_key, h1, len1, sig);
    memcpy(h1 + 48, sig, 16);

    return send_compound_unprotected(c, len1 + len2, status);
} /* compound_signed_lead_tree_connect */

/* A signed named-pipe TRANSCEIVE with no input on `file_id`, then an
 * unsigned, unencrypted TREE_CONNECT related to it. */
static int
compound_transceive_tree_connect(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint32_t         *status)
{
    int      b    = smb2c_begin(c, SMB2_IOCTL, 0);
    uint8_t *body = c->sbuf + b;
    int      len1 = SMB2_HDR_SIZE + 56;      /* already 8-aligned */

    memset(body, 0, 56);
    p16(body, 0, 57);                        /* StructureSize */
    p32(body, 4, WIRE_FSCTL_PIPE_TRANSCEIVE);
    memcpy(body + 8, file_id, 16);           /* FileId */
    p32(body, 24, (uint32_t) len1);          /* InputOffset */
    p32(body, 28, 0);                        /* InputCount: no input */
    p32(body, 36, (uint32_t) len1);          /* OutputOffset */
    p32(body, 44, 4096);                     /* MaxOutputResponse */
    p32(body, 48, SMB2C_IOCTL_IS_FSCTL);

    return compound_signed_lead_tree_connect(c, len1, status);
} /* compound_transceive_tree_connect */

/* A signed SET_INFO FileFullEaInformation on `file_id`, carrying one EA, then
 * an unsigned, unencrypted TREE_CONNECT related to it. */
static int
compound_set_ea_tree_connect(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint32_t         *status)
{
    int      b    = smb2c_begin(c, SMB2_SET_INFO, 0);
    uint8_t *body = c->sbuf + b;
    uint8_t *ea   = body + 32;
    int      ea_len, len1;

    /* FILE_FULL_EA_INFORMATION (MS-FSCC 2.4.15): one entry, "T12" = "x". */
    memset(ea, 0, 16);
    ea[5] = 3;                               /* EaNameLength */
    p16(ea, 6, 1);                           /* EaValueLength */
    memcpy(ea + 8, "T12", 4);                /* EaName, with its NUL */
    ea[12] = 'x';                            /* EaValue */
    ea_len = 13;

    memset(body, 0, 32);
    p16(body, 0, 33);                        /* StructureSize */
    body[2] = SMB2_INFO_FILE_T;
    body[3] = SMB2_FILE_FULL_EA_INFO_T;
    p32(body, 4, (uint32_t) ea_len);         /* BufferLength */
    p16(body, 8, SMB2_HDR_SIZE + 32);        /* BufferOffset */
    memcpy(body + 16, file_id, 16);          /* FileId */
    len1 = (SMB2_HDR_SIZE + 32 + ea_len + 7) & ~7;
    memset(body + 32 + ea_len, 0, (size_t) (len1 - (SMB2_HDR_SIZE + 32 + ea_len)));

    return compound_signed_lead_tree_connect(c, len1, status);
} /* compound_set_ea_tree_connect */

enum tcon_expect {
    TCON_DISCONNECT,
    TCON_SERVED,
    TCON_DENIED,
};

static const char *
tcon_outcome(int r)
{
    return r == 1 ? "answered" : r == 0 ? "disconnected" : "no reply";
} /* tcon_outcome */

static void
check_tcon(
    const char      *name,
    const char      *what,
    enum tcon_expect expect,
    int              r,
    uint32_t         st)
{
    switch (expect) {
        case TCON_DISCONNECT:
            CHECK(r == 0, "%s: %s disconnects (%s, 0x%08x)", name, what,
                  tcon_outcome(r), st);
            break;
        case TCON_SERVED:
            CHECK(r == 1 && st == ST_SUCCESS, "%s: %s served (%s, 0x%08x)",
                  name, what, tcon_outcome(r), st);
            break;
        case TCON_DENIED:
            CHECK(r == 1 && st == ST_ACCESS_DENIED,
                  "%s: %s answered ACCESS_DENIED, connection kept (%s, 0x%08x)",
                  name, what, tcon_outcome(r), st);
            break;
    } /* switch */
} /* check_tcon */

/* MS-SMB2 3.3.5.7: "If Connection.Dialect is "3.1.1" and Session.IsAnonymous
 * and Session.IsGuest are set to FALSE and the request is not signed or not
 * encrypted, then the server MUST disconnect the connection."  The general
 * request checks come first: with signing required (T2) MS-SMB2 3.3.5.2.4
 * fails an unsigned request with STATUS_ACCESS_DENIED, and on a session that
 * requires encryption (T5) 3.3.5.2.9 fails an unencrypted one the same way.
 * So the disconnect is for a connection that does not require signing (T1).
 * Null sessions (T3) and dialects before 3.1.1 (T4) are left out, and a
 * signed TREE_CONNECT is served (T6). */
static void
run_tree_connect_unprotected(void)
{
    /* *INDENT-OFF* */
    static const struct {
        struct smb2_wire_profile w;
        enum tcon_expect         expect;
        int                      sign;      /* send it signed, as a client does */
    } cases[] = {
        { { .name = "T1 3.1.1 authenticated, signing not required",
            .max_dialect = 0x0311, .ntlmv2 = 1,
            .signing_alg = SMB2W_SIGN_AES_GMAC }, TCON_DISCONNECT, 0 },
        { { .name = "T2 3.1.1 authenticated, signing required",
            .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
            .signing_alg = SMB2W_SIGN_AES_GMAC }, TCON_DENIED, 0 },
        { { .name = "T3 3.1.1 anonymous",
            .max_dialect = 0x0311,
            .signing_alg = SMB2W_SIGN_AES_GMAC }, TCON_SERVED, 0 },
        { { .name = "T4 3.0 authenticated",
            .max_dialect = 0x0300, .ntlmv2 = 1 }, TCON_SERVED, 0 },
        { { .name = "T5 3.1.1 authenticated, encryption required",
            .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
            .cipher = SMB2W_CIPHER_AES128_GCM,
            .signing_alg = SMB2W_SIGN_AES_GMAC }, TCON_DENIED, 0 },
        { { .name = "T6 3.1.1 authenticated, signing not required, signed",
            .max_dialect = 0x0311, .ntlmv2 = 1,
            .signing_alg = SMB2W_SIGN_AES_GMAC }, TCON_SERVED, 1 },
    };
    /* *INDENT-ON* */
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    unsigned int         i;

    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const struct smb2_wire_profile *w  = &cases[i].w;
        uint32_t                        st = 0;
        int                             r;

        printf("# --- %s ---\n", w->name);
        smb2_env_open_wire(&env, &opts, w);
        smb2_env_fs_setup(&env, "fs0");
        c  = smb2_conn_open(&env);
        st = smb2_negotiate(c);
        CHECK(st == ST_SUCCESS && c->dialect == w->max_dialect,
              "%s: NEGOTIATE -> 0x%08x (0x%04x)", w->name, st, c->dialect);
        st = smb2_session_setup(c);
        CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w->name, st);

        if (cases[i].sign) {
            st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
            check_tcon(w->name, "signed TREE_CONNECT", cases[i].expect, 1, st);
        } else {
            r = tree_connect_unprotected(c, &st);
            check_tcon(w->name, "unsigned TREE_CONNECT", cases[i].expect, r, st);
        }

        smb2_env_fs_teardown(&env, "fs0");
        smb2_env_stop(&env);
    }
} /* run_tree_connect_unprotected */

/* T7: a related TREE_CONNECT takes the session of the request before it in
 * the compound, not the session the connection set up last.  Session A
 * authenticates, then a null session B is set up on the same connection, and
 * an unsigned compound on A (ECHO, then a related TREE_CONNECT) must still be
 * disconnected under MS-SMB2 3.3.5.7. */
static void
run_tree_connect_related(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile auth = {
        .name = "T7 3.1.1 related TREE_CONNECT, null session set up after",
        .max_dialect = 0x0311, .ntlmv2 = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    static const struct smb2_wire_profile anon = {
        .name = "T7 anonymous", .max_dialect = 0x0311,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    /* *INDENT-ON* */
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint64_t             session_a;
    uint32_t             st = 0;
    int                  r;

    printf("# --- %s ---\n", auth.name);
    smb2_env_open_wire(&env, &opts, &auth);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", auth.name, st, c->dialect);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP A -> 0x%08x", auth.name, st);
    session_a = c->session_id;

    c->wire       = &anon;
    c->session_id = 0;
    st            = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS && c->session_id != session_a,
          "%s: SESSION_SETUP B (anonymous) -> 0x%08x", auth.name, st);
    c->wire       = &auth;
    c->session_id = session_a;

    r = compound_related_tree_connect(c, 0, &st);
    check_tcon(auth.name, "unsigned related TREE_CONNECT on A",
               TCON_DISCONNECT, r, st);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_tree_connect_related */

/* T8, T9: MS-SMB2 3.3.5.2.4 and 3.3.5.2.9 check every request of a compound.
 * So on a connection that requires signing (T8), or a session that requires
 * encryption (T9), an unsigned related TREE_CONNECT after a signed ECHO is
 * answered STATUS_ACCESS_DENIED, as an unrelated one is (T2, T5).  T10: a
 * TREE_CONNECT related to the SESSION_SETUP that completes the logon is
 * disconnected under MS-SMB2 3.3.5.7, though the session is not yet
 * authenticated when the compound arrives. */
static void
run_tree_connect_related_protected(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile cases[] = {
        { .name = "T8 3.1.1 related TREE_CONNECT, signing required",
          .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
          .signing_alg = SMB2W_SIGN_AES_GMAC },
        { .name = "T9 3.1.1 related TREE_CONNECT, encryption required",
          .max_dialect = 0x0311, .ntlmv2 = 1, .encrypt = 1,
          .cipher = SMB2W_CIPHER_AES128_GCM,
          .signing_alg = SMB2W_SIGN_AES_GMAC },
    };
    static const struct smb2_wire_profile auth = {
        .name = "T10 3.1.1 TREE_CONNECT related to the AUTHENTICATE leg",
        .max_dialect = 0x0311, .ntlmv2 = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    /* *INDENT-ON* */
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    unsigned int         i;
    uint32_t             st;
    int                  r;

    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        const struct smb2_wire_profile *w = &cases[i];

        printf("# --- %s ---\n", w->name);
        smb2_env_open_wire(&env, &opts, w);
        smb2_env_fs_setup(&env, "fs0");
        c  = smb2_conn_open(&env);
        st = smb2_negotiate(c);
        CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
              "%s: NEGOTIATE -> 0x%08x (0x%04x)", w->name, st, c->dialect);
        st = smb2_session_setup(c);
        CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w->name, st);

        st = 0;
        r  = compound_related_tree_connect(c, 1, &st);
        check_tcon(w->name, "unsigned related TREE_CONNECT after a signed ECHO",
                   TCON_DENIED, r, st);

        smb2_env_fs_teardown(&env, "fs0");
        smb2_env_stop(&env);
    }

    printf("# --- %s ---\n", auth.name);
    smb2_env_open_wire(&env, &opts, &auth);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", auth.name, st, c->dialect);

    st = 0;
    r  = compound_authenticate_tree_connect(c, NULL, &st);
    check_tcon(auth.name, "unsigned TREE_CONNECT related to the AUTHENTICATE leg",
               TCON_DISCONNECT, r, st);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_tree_connect_related_protected */

/* T11: the disconnect releases the input vectors that the parse moved into
 * the requests already in the compound.  A TRANSCEIVE with input, then one
 * with none: the second takes the first's request off the server's free
 * list, with the first's input vector count still in it.  With the second
 * leading a compound whose related TREE_CONNECT is disconnected, the
 * teardown must release nothing for it.  A double release here is a
 * heap-use-after-free under ASan. */
static void
run_tree_connect_recycled_transceive(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile w = {
        .name = "T11 3.1.1 TREE_CONNECT related to a TRANSCEIVE with no input",
        .max_dialect = 0x0311, .ntlmv2 = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    /* *INDENT-ON* */
    struct smb2_env        env;
    struct smb2_env_opts   opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn      *c;
    struct smb2_create_out po;
    uint8_t                junk[16];
    uint32_t               st;
    int                    r;

    printf("# --- %s ---\n", w.name);
    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", w.name, st, c->dialect);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w.name, st);
    st = smb2_tree_connect(c, "\\\\127.0.0.1\\IPC$");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT IPC$ -> 0x%08x", w.name, st);
    st = smb2_create_opts(c, "srvsvc", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, 0, NULL, &po);
    CHECK(st == ST_SUCCESS, "%s: CREATE srvsvc -> 0x%08x", w.name, st);

    if (st == ST_SUCCESS) {
        /* Not a DCE/RPC PDU: the pipe refuses it, after the parse has moved
         * the bytes into the request's input vectors. */
        memset(junk, 0xA5, sizeof(junk));
        st = smb2_ioctl(c, WIRE_FSCTL_PIPE_TRANSCEIVE, po.file_id, junk,
                        sizeof(junk));
        CHECK(st != ST_SUCCESS, "%s: TRANSCEIVE of 16 junk bytes -> 0x%08x",
              w.name, st);

        st = 0;
        r  = compound_transceive_tree_connect(c, po.file_id, &st);
        check_tcon(w.name, "unsigned TREE_CONNECT related to an empty TRANSCEIVE",
                   TCON_DISCONNECT, r, st);
    }

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_tree_connect_recycled_transceive */

/* T12: the disconnect frees the EA buffer that the parse allocated for a
 * SET_INFO FileFullEaInformation already in the compound.  A leak here is a
 * LeakSanitizer report at exit. */
static void
run_tree_connect_set_ea(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile w = {
        .name = "T12 3.1.1 TREE_CONNECT related to a SET_INFO FileFullEaInformation",
        .max_dialect = 0x0311, .ntlmv2 = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    /* *INDENT-ON* */
    struct smb2_env        env;
    struct smb2_env_opts   opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn      *c;
    struct smb2_create_out co;
    uint32_t               st;
    int                    r;

    printf("# --- %s ---\n", w.name);
    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", w.name, st, c->dialect);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w.name, st);
    st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
    CHECK(st == ST_SUCCESS, "%s: TREE_CONNECT share -> 0x%08x", w.name, st);
    st = smb2_create(c, "t12", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "%s: CREATE t12 -> 0x%08x", w.name, st);

    if (st == ST_SUCCESS) {
        st = 0;
        r  = compound_set_ea_tree_connect(c, co.file_id, &st);
        check_tcon(w.name, "unsigned TREE_CONNECT related to a SET_INFO "
                   "FileFullEaInformation", TCON_DISCONNECT, r, st);
    }

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_tree_connect_set_ea */

/* What a request needs to go out as one logon of a connection that carries
 * several: its session, its tree and its signing key. */
struct wire_logon {
    uint64_t session_id;
    uint32_t tree_id;
    uint8_t  key[16];
};

static void
wire_logon_save(
    const struct smb2_conn *c,
    struct wire_logon      *l)
{
    l->session_id = c->session_id;
    l->tree_id    = c->tree_id;
    memcpy(l->key, c->signing_key, sizeof(l->key));
} /* wire_logon_save */

static void
wire_logon_use(
    struct smb2_conn        *c,
    const struct wire_logon *l)
{
    c->session_id = l->session_id;
    c->tree_id    = l->tree_id;
    memcpy(c->signing_key, l->key, sizeof(l->key));
    c->signing_on = 1;
} /* wire_logon_use */

/* A compound on the connection's current session: an ECHO signed with the
 * session's key, then a TREE_CONNECT related to it, signed with `key`.  Each
 * element of a compound is signed on its own (MS-SMB2 3.2.4.1.1).  On a reply
 * *lead is the ECHO's status and *status the TREE_CONNECT's. */
static int
compound_signed_related_tree_connect(
    struct smb2_conn *c,
    const uint8_t     key[16],
    uint32_t         *lead,
    uint32_t         *status)
{
    int      b          = smb2c_begin(c, SMB2_ECHO, 0);
    uint8_t *h1         = c->sbuf + 4;
    int      len1       = SMB2_HDR_SIZE + 8; /* ECHO body 4, padded to 8 */
    uint8_t *h2         = h1 + len1;
    int      signing_on = c->signing_on;
    int      len2, r;
    uint8_t  sig[16];

    p16(c->sbuf + b, 0, 4);                  /* ECHO StructureSize */
    p32(h1, 20, len1);                       /* NextCommand */
    len2 = append_related_tree_connect(c, h1, h2);

    p32(h1, 16, g32(h1, 16) | SMB2_FLAGS_SIGNED);
    memset(h1 + 48, 0, 16);
    smb2w_sign(c->dialect, c->signing_alg, c->signing_key, h1, len1, sig);
    memcpy(h1 + 48, sig, 16);

    p32(h2, 16, g32(h2, 16) | SMB2_FLAGS_SIGNED);
    memset(h2 + 48, 0, 16);
    smb2w_sign(c->dialect, c->signing_alg, key, h2, len2, sig);
    memcpy(h2 + 48, sig, 16);

    /* Both elements are signed already: smb2c_send must not sign them again.
     * Signing is back on for the wait, so the replies' signatures are checked
     * with the session's key (check_reply_sigs). */
    c->signing_on = 0;
    smb2c_send(c, len1 + len2 - SMB2_HDR_SIZE);
    c->signing_on = signing_on;
    c->msg_id++;                             /* the related element's id */

    r = wait_compound_reply_or_drop(c, status);
    if (r == 1) {
        *lead = g32(c->rbuf + 4, 8);
    }
    return r;
} /* compound_signed_related_tree_connect */

/* Open a connection with two logons on it, the first saved in *la and the
 * second in *lb, and leave the second current. */
static struct smb2_conn *
two_logons(
    struct smb2_env   *env,
    const char        *name,
    struct wire_logon *la,
    struct wire_logon *lb)
{
    struct smb2_conn *c = smb2_conn_open(env);
    uint32_t          st;

    c->check_reply_sigs = 1;
    st                  = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", name, st, c->dialect);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: first SESSION_SETUP -> 0x%08x", name, st);
    wire_logon_save(c, la);

    c->session_id = 0;
    c->signing_on = 0;
    st            = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS && c->session_id != la->session_id,
          "%s: second SESSION_SETUP on the connection -> 0x%08x", name, st);
    wire_logon_save(c, lb);
    return c;
} /* two_logons */

/* R1-R3: a signed related request is checked with the key of the session it
 * runs on, the one of the request before it in the compound, on a connection
 * that carries another session as well.  A Windows client puts two sessions on
 * one connection whenever two of its logon sessions reach the same server. */
static void
run_related_signed_two_sessions(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile w = {
        .name = "R 3.1.1 signing required, two sessions on a connection",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    /* *INDENT-ON* */
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    struct wire_logon    la, lb;
    uint32_t             st, lead;
    int                  r;

    printf("# --- %s ---\n", w.name);
    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");

    /* R1: the second logon is the last session the connection set up. */
    c = two_logons(&env, "R1", &la, &lb);
    wire_logon_use(c, &la);
    st = lead = 0xFFFFFFFF;
    r  = compound_signed_related_tree_connect(c, la.key, &lead, &st);
    CHECK(r == 1 && lead == ST_SUCCESS && st == ST_SUCCESS,
          "R1 a signed related request of the first session, after a second "
          "session logged on to the connection, is served: %s, ECHO -> "
          "0x%08x, related TREE_CONNECT -> 0x%08x", tcon_outcome(r), lead, st);

    /* R2: the second logon is gone again, and no session was set up since. */
    c = two_logons(&env, "R2", &la, &lb);
    wire_logon_use(c, &lb);
    st = smb2_logoff(c);
    CHECK(st == ST_SUCCESS, "R2: LOGOFF of the second session -> 0x%08x", st);
    wire_logon_use(c, &la);
    st = lead = 0xFFFFFFFF;
    r  = compound_signed_related_tree_connect(c, la.key, &lead, &st);
    CHECK(r == 1 && lead == ST_SUCCESS && st == ST_SUCCESS,
          "R2 a signed related request of the first session, after the second "
          "session logged off, is served: %s, ECHO -> 0x%08x, related "
          "TREE_CONNECT -> 0x%08x", tcon_outcome(r), lead, st);

    /* R3: the other session's key does not sign for this one. */
    c = two_logons(&env, "R3", &la, &lb);
    wire_logon_use(c, &la);
    st = lead = 0xFFFFFFFF;
    r  = compound_signed_related_tree_connect(c, lb.key, &lead, &st);
    CHECK(r == 0,
          "R3 a related request of the first session signed with the second "
          "session's key is a bad signature, and the connection is closed: "
          "%s, ECHO -> 0x%08x, related TREE_CONNECT -> 0x%08x",
          tcon_outcome(r), lead, st);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_related_signed_two_sessions */

/* A compound on the connection's session: an ECHO signed with the session's
 * key, then a LOGOFF related to it that is not signed.  On a reply *lead is
 * the ECHO's status and *status the LOGOFF's. */
static int
compound_unsigned_related_logoff(
    struct smb2_conn *c,
    uint32_t         *lead,
    uint32_t         *status)
{
    int      b          = smb2c_begin(c, SMB2_ECHO, 0);
    uint8_t *h1         = c->sbuf + 4;
    int      len1       = SMB2_HDR_SIZE + 8; /* ECHO body 4, padded to 8 */
    uint8_t *h2         = h1 + len1;
    int      signing_on = c->signing_on;
    int      r;
    uint8_t  sig[16];

    p16(c->sbuf + b, 0, 4);                  /* ECHO StructureSize */
    p32(h1, 20, len1);                       /* NextCommand */

    memset(h2, 0, SMB2_HDR_SIZE + 8);
    memcpy(h2, h1, SMB2_HDR_SIZE);
    p16(h2, 12, SMB2_LOGOFF);
    p32(h2, 16, SMB2_FLAGS_RELATED_OPERATIONS);
    p32(h2, 20, 0);                          /* NextCommand: last */
    p64(h2, 24, c->msg_id + 1);
    p16(h2 + SMB2_HDR_SIZE, 0, 4);           /* LOGOFF StructureSize */

    p32(h1, 16, g32(h1, 16) | SMB2_FLAGS_SIGNED);
    memset(h1 + 48, 0, 16);
    smb2w_sign(c->dialect, c->signing_alg, c->signing_key, h1, len1, sig);
    memcpy(h1 + 48, sig, 16);

    c->signing_on = 0;                       /* the ECHO is signed already */
    smb2c_send(c, len1 + 4);
    c->signing_on = signing_on;
    c->msg_id++;                             /* the related element's id */

    r = wait_compound_reply_or_drop(c, status);
    if (r == 1) {
        *lead = g32(c->rbuf + 4, 8);
    }
    return r;
} /* compound_unsigned_related_logoff */

/* R4, R5: on a connection that requires signing, a related request is held
 * to what an unrelated one is.  It is refused when it is not signed, and a
 * signature does not count while the session it will run on has no key of
 * its own yet. */
static void
run_related_protected(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile w = {
        .name = "R 3.1.1 signing required, one session",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    /* *INDENT-ON* */
    static const uint8_t no_key[16];
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint32_t             st, lead;
    int                  r;

    /* R5 first, as the server's first logon: the record it keeps of a
     * connection's session comes from a pool once one has been given back,
     * and still holds that session's key. */
    printf("# --- %s ---\n", w.name);
    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "R5: NEGOTIATE -> 0x%08x (0x%04x)", st, c->dialect);
    st = 0xFFFFFFFF;
    r  = compound_authenticate_tree_connect(c, no_key, &st);
    CHECK(r == 0,
          "R5 a TREE_CONNECT related to the SESSION_SETUP leg that completes "
          "the logon, signed with an all-zero key, is disconnected: %s, "
          "0x%08x", tcon_outcome(r), st);

    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "R4: NEGOTIATE -> 0x%08x (0x%04x)", st, c->dialect);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "R4: SESSION_SETUP -> 0x%08x", st);
    c->check_reply_sigs = 1;
    st                  = lead = 0xFFFFFFFF;
    r                   = compound_unsigned_related_logoff(c, &lead, &st);
    CHECK(r == 1 && lead == ST_SUCCESS && st == ST_ACCESS_DENIED,
          "R4 an unsigned LOGOFF related to a signed ECHO is answered "
          "ACCESS_DENIED: %s, ECHO -> 0x%08x, related LOGOFF -> 0x%08x",
          tcon_outcome(r), lead, st);
    if (r == 1) {
        st = smb2_tree_connect(c, "\\\\127.0.0.1\\share");
        CHECK(st == ST_SUCCESS,
              "R4 and the session is still there: a signed TREE_CONNECT on "
              "it -> 0x%08x", st);
    }

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_related_protected */

/* Q1: a request rejected for its NextCommand is answered without a session.
 * The parse rejects it before it looks one up, and the record the server
 * takes for it from its pool last served a request of a session that has
 * logged off since.  A two-element compound on the session puts such a
 * record second in the pool; the LOGOFF, a request on its own, recycles
 * only the first. */
static void
run_recycled_request_session(void)
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile w = {
        .name = "Q1 3.1.1 signing required, a bad NextCommand after a LOGOFF",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    /* *INDENT-ON* */
    static const uint8_t echo_body[4] = { 4, 0, 0, 0 };
    struct smb2_env      env;
    struct smb2_env_opts opts = { .leases = 1, .oplocks = 1 };
    struct smb2_conn    *c;
    uint8_t             *h1, *h2;
    uint32_t             st, lead;
    int                  b, len1, r;

    printf("# --- %s ---\n", w.name);
    smb2_env_open_wire(&env, &opts, &w);
    smb2_env_fs_setup(&env, "fs0");
    c  = smb2_conn_open(&env);
    st = smb2_negotiate(c);
    CHECK(st == ST_SUCCESS && c->dialect == 0x0311,
          "%s: NEGOTIATE -> 0x%08x (0x%04x)", w.name, st, c->dialect);
    st = smb2_session_setup(c);
    CHECK(st == ST_SUCCESS, "%s: SESSION_SETUP -> 0x%08x", w.name, st);

    /* Two signed ECHOs of the session in one message. */
    smb2c_set_next_behind(c, SMB2_ECHO, echo_body, 4);
    b = smb2c_begin(c, SMB2_ECHO, 0);
    p16(c->sbuf + b, 0, 4);                  /* StructureSize */
    smb2c_send(c, 4);
    c->msg_id++;                             /* the second element's id */
    st = 0xFFFFFFFF;
    r  = wait_compound_reply_or_drop(c, &st);
    CHECK(r == 1 && st == ST_SUCCESS,
          "%s: two ECHOs of the session in a compound -> %s, 0x%08x", w.name,
          tcon_outcome(r), st);

    st = smb2_logoff(c);
    CHECK(st == ST_SUCCESS, "%s: LOGOFF -> 0x%08x", w.name, st);

    /* Two ECHOs of no session, the second with a NextCommand of 4. */
    c->session_id = 0;
    c->tree_id    = 0;
    c->signing_on = 0;
    b             = smb2c_begin(c, SMB2_ECHO, 0);
    h1            = c->sbuf + 4;
    len1          = SMB2_HDR_SIZE + 8;       /* ECHO body 4, padded to 8 */
    h2            = h1 + len1;
    p16(c->sbuf + b, 0, 4);                  /* StructureSize */
    p32(h1, 20, len1);                       /* NextCommand */
    memset(h2, 0, SMB2_HDR_SIZE + 8);
    memcpy(h2, h1, SMB2_HDR_SIZE);
    p32(h2, 20, 4);                          /* NextCommand: inside the header */
    p64(h2, 24, c->msg_id + 1);
    p16(h2 + SMB2_HDR_SIZE, 0, 4);           /* StructureSize */
    smb2c_send(c, len1 + 4);
    c->msg_id++;                             /* the second element's id */
    st = lead = 0xFFFFFFFF;
    r  = wait_compound_reply_or_drop(c, &st);
    if (r == 1) {
        lead = g32(c->rbuf + 4, 8);
    }
    CHECK(r == 1 && lead == ST_SUCCESS && st == ST_INVALID_PARAMETER,
          "Q1 an ECHO with a NextCommand of 4, behind another in a compound "
          "sent after a LOGOFF, is answered INVALID_PARAMETER: %s, first "
          "ECHO -> 0x%08x, second -> 0x%08x", tcon_outcome(r), lead, st);

    smb2_env_fs_teardown(&env, "fs0");
    smb2_env_stop(&env);
} /* run_recycled_request_session */

int
main(
    int   argc,
    char *argv[])
{
    /* *INDENT-OFF* */
    static const struct smb2_wire_profile no_key = {
        .name = "W10 key exchange without a key", .max_dialect = 0x0300,
        .ntlmv2 = 1
    };
    static const struct smb2_wire_profile short_key = {
        .name = "W11 key exchange with an 8-byte key", .max_dialect = 0x0300,
        .ntlmv2 = 1
    };
    static const struct smb2_wire_profile past_end_key = {
        .name = "W13 key exchange with a key past the end of the message",
        .max_dialect = 0x0300, .ntlmv2 = 1
    };
    static const struct smb2_wire_profile long_key = {
        .name = "W14 key exchange with a 24-byte key", .max_dialect = 0x0300,
        .ntlmv2 = 1
    };
    static const struct smb2_wire_profile steered_kerberos = {
        .name = "W16 3.1.1 signed, Kerberos-first SPNEGO steered to NTLMSSP",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
    static const struct smb2_wire_profile steered_negoex = {
        .name = "W17 3.1.1 signed, NEGOEX-first SPNEGO steered to NTLMSSP",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC
    };
#ifdef CHIMERA_HAVE_GSSAPI
    static const struct smb2_wire_profile steered_negoex_kerberos = {
        .name = "W18 3.1.1 signed, NEGOEX-first SPNEGO offering Kerberos, Kerberos-enabled server",
        .max_dialect = 0x0311, .ntlmv2 = 1, .sign = 1,
        .signing_alg = SMB2W_SIGN_AES_GMAC, .server_kerberos = 1
    };
#endif /* ifdef CHIMERA_HAVE_GSSAPI */
    /* *INDENT-ON* */

    /* The server logs to stderr; keeping stdout unbuffered means a drop or an
     * abort lands in the transcript after the check that provoked it rather
     * than after everything. */
    setvbuf(stdout, NULL, _IONBF, 0);

    if (argc > 1 && strcmp(argv[1], "--winbind") == 0) {
        if (run_winbind() == 77) {
            return 77;
        }
    } else {
        run_profiles(profiles, sizeof(profiles) / sizeof(profiles[0]),
                     SMB2W_USER, SMB2W_PASSWORD);
        run_bad_credentials();
        run_bad_key_exchange(&no_key, SMB2W_USER, SMB2W_PASSWORD, 0, 0);
        run_bad_key_exchange(&short_key, SMB2W_USER, SMB2W_PASSWORD, 8, 0);
        run_bad_key_exchange(&past_end_key, SMB2W_USER, SMB2W_PASSWORD, 16, 1);
        run_bad_key_exchange(&long_key, SMB2W_USER, SMB2W_PASSWORD, 24, 0);
        run_encryption_modes();
        run_cipher_list();
        run_reconnect_other_dialect();
        run_required_refusal();
        run_tree_connect_unprotected();
        run_tree_connect_related();
        run_tree_connect_related_protected();
        run_tree_connect_recycled_transceive();
        run_tree_connect_set_ea();
        run_related_signed_two_sessions();
        run_related_protected();
        run_recycled_request_session();
        run_steered_logon(&steered_kerberos, spnego_windows_kerberos_first,
                          sizeof(spnego_windows_kerberos_first));
        run_steered_logon(&steered_negoex, spnego_negoex_first,
                          sizeof(spnego_negoex_first));
#ifdef CHIMERA_HAVE_GSSAPI
        run_steered_logon(&steered_negoex_kerberos, spnego_negoex_then_kerberos,
                          sizeof(spnego_negoex_then_kerberos));
#endif /* ifdef CHIMERA_HAVE_GSSAPI */
    }

    if (failures) {
        fprintf(stderr, "%d wire-protection check(s) FAILED\n", failures);
        return 1;
    }
    printf("all SMB2 wire-protection checks passed\n");
    return 0;
} /* main */
