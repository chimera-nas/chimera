// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include "server/server.h"
#include "smb_internal.h"
#include "smb_procs.h"
#include "smb_common/smb_signing.h"
#include "smb_common/smb_encrypt.h"
#include "smb_auth.h"
#include "smb_wbclient.h"
#include "smb_kerberos_identity.h"
#include "vfs/vfs.h"
#include "smb_lsarpc.h"

// Process NTLM authentication
/*
 * Record the session's native owner/group SIDs, from the authority that
 * answered the logon.  A SID winbind named is taken as it is; otherwise the
 * user and group records are probed once, now, so a local account registered
 * with a SID (chimera_server_add_user / chimera_server_add_group) is an
 * authority too.  Anything absent stays absent (len 0): a CREATE then stores
 * nothing native for that half and the backend keeps its algorithmic form.
 *
 * chimera_sid_from_str zeroes the target on failure, so a malformed string
 * degrades to "absent" rather than to a partial SID.
 */
static void
chimera_smb_session_capture_identity(
    struct chimera_vfs         *vfs,
    struct chimera_smb_session *session,
    const char                 *owner_sid,
    const char                 *group_sid,
    uint32_t                    uid,
    uint32_t                    gid)
{
    char sidstr[SMB_WBCLIENT_SID_MAX_LEN];

    memset(&session->owner_sid, 0, sizeof(session->owner_sid));
    memset(&session->group_sid, 0, sizeof(session->group_sid));

    if (!owner_sid && vfs &&
        chimera_vfs_identity_uid_to_sid(vfs, uid, sidstr, sizeof(sidstr)) > 0) {
        owner_sid = sidstr;
    }
    if (owner_sid) {
        chimera_sid_from_str(&session->owner_sid, owner_sid);
    }

    if (!group_sid && vfs &&
        chimera_vfs_identity_gid_to_sid(vfs, gid, sidstr, sizeof(sidstr)) > 0) {
        group_sid = sidstr;
    }
    if (group_sid) {
        chimera_sid_from_str(&session->group_sid, group_sid);
    }
} /* chimera_smb_session_capture_identity */

static int
process_ntlm_auth(
    struct chimera_smb_request       *request,
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_conn          *conn,
    const uint8_t                    *input,
    size_t                            input_len)
{
    uint8_t *output     = NULL;
    size_t   output_len = 0;
    int      rc;

    rc = smb_ntlm_process(&conn->ntlm_ctx,
                          shared->vfs,
                          &shared->config.auth,
                          input,
                          input_len,
                          &output,
                          &output_len);

    // Store output token for reply
    conn->ntlm_output     = output;
    conn->ntlm_output_len = output_len;

    return rc;
} // process_ntlm_auth

// Process Kerberos authentication
static int
process_kerberos_auth(
    struct chimera_smb_request       *request,
    struct chimera_server_smb_shared *shared,
    struct chimera_smb_conn          *conn,
    const uint8_t                    *input,
    size_t                            input_len)
{
    uint8_t *output     = NULL;
    size_t   output_len = 0;
    int      rc;

    // Initialize GSSAPI context if not already done
    if (!conn->gssapi_ctx.initialized) {
        const char *keytab = shared->config.auth.kerberos_keytab[0] ?
            shared->config.auth.kerberos_keytab : NULL;

        if (smb_gssapi_init(&conn->gssapi_ctx, keytab) < 0) {
            chimera_smb_error("Failed to initialize GSSAPI context");
            return -1;
        }
    }

    rc = smb_gssapi_process(&conn->gssapi_ctx,
                            input,
                            input_len,
                            &output,
                            &output_len);

    // Store output token for reply
    conn->ntlm_output     = output;
    conn->ntlm_output_len = output_len;

    return rc;
} // process_kerberos_auth

/* The signing algorithm a connection effectively uses, derived from its dialect
 * and (for 3.1.1) its negotiated SMB2_SIGNING_* value.  Only 3.1.1 negotiates a
 * signing algorithm; 2.x is fixed at HMAC-SHA256 and 3.0/3.0.2 at AES-128-CMAC
 * (MS-SMB2 §3.1.4.1 / §3.3.5.4), and for those dialects negotiated.signing_alg
 * is left at its 0 default rather than the true algorithm.  Used to compare a
 * binding connection against the connection the session was established on. */
static inline uint16_t
chimera_smb_effective_signing_alg(
    uint16_t dialect,
    uint16_t signing_alg)
{
    switch (dialect) {
        case SMB2_DIALECT_2_0_2:
        case SMB2_DIALECT_2_1:
            return SMB2_SIGNING_HMAC_SHA256;
        case SMB2_DIALECT_3_0:
        case SMB2_DIALECT_3_0_2:
            return SMB2_SIGNING_AES_CMAC;
        default: /* 3.1.1: the negotiated algorithm is authoritative. */
            return signing_alg;
    } /* switch */
} /* chimera_smb_effective_signing_alg */

void
chimera_smb_session_setup(struct chimera_smb_request *request)
{
    struct chimera_server_smb_thread  *thread = request->compound->thread;
    struct chimera_server_smb_shared  *shared = thread->shared;
    struct chimera_smb_conn           *conn   = request->compound->conn;
    struct chimera_smb_session        *session;
    struct chimera_smb_session_handle *session_handle;
    struct evpl_iovec_cursor           input_cursor;
    uint8_t                           *input = NULL;
    size_t                             input_len;
    enum smb_auth_mech                 mech;
    int                                rc;
    uint32_t                           uid = 0, gid = 0, ngids = 0;
    uint32_t                           gids[32];

    // Free any previous output buffer
    if (conn->ntlm_output) {
        free(conn->ntlm_output);
        conn->ntlm_output     = NULL;
        conn->ntlm_output_len = 0;
    }

    if (request->session_setup.blob_length > 0) {
        input_len = request->session_setup.blob_length;
        input     = alloca(input_len);

        evpl_iovec_cursor_init(&input_cursor,
                               request->session_setup.input_iov,
                               request->session_setup.input_niov);

        evpl_iovec_cursor_get_blob(&input_cursor, input, input_len);
    } else {
        input_len = 0;
    }

    /* SMB3 multichannel session binding (MS-SMB2 3.3.5.5.3).  A SESSION_SETUP
     * whose SMB2_SESSION_FLAG_BINDING bit is set asks to add this connection as
     * an additional channel of an existing session.  The server MUST reject the
     * bind with STATUS_REQUEST_NOT_ACCEPTED when the connection's dialect is not
     * in the SMB 3.x family (or the server is not multichannel-capable — chimera
     * always is).  Caught before authentication so a 2.x client never binds. */
    if ((request->session_setup.flags & SMB2_SESSION_FLAG_BINDING) &&
        conn->dialect < SMB2_DIALECT_3_0) {
        chimera_smb_complete_request(request, SMB2_STATUS_REQUEST_NOT_ACCEPTED);
        evpl_iovecs_release(thread->evpl, request->session_setup.input_iov,
                            request->session_setup.input_niov);
        return;
    }

    /* MS-SMB2 3.3.5.2.4 (Verifying the Signature): a request whose SMB2 header
    * has SMB2_FLAGS_SIGNED set is signature-verified against the session named
    * by the header SessionId.  If that SessionId resolves to no session -- a
    * signed first-leg SESSION_SETUP carrying SessionId 0, or any signed
    * SESSION_SETUP whose id names no live session -- the lookup fails the
    * request with STATUS_USER_SESSION_DELETED before authentication runs (a
    * signed leg of an in-progress exchange resolves to its in-progress session
    * handle and is unaffected).  SMB2Model Signing InvalidIdentifier cases. */
    if ((request->smb2_hdr.flags & SMB2_FLAGS_SIGNED) &&
        !request->session_handle) {
        chimera_smb_complete_request(request, SMB2_STATUS_USER_SESSION_DELETED);
        evpl_iovecs_release(thread->evpl, request->session_setup.input_iov,
                            request->session_setup.input_niov);
        return;
    }

    /* MS-SMB2 3.3.5.5 step 4: a SESSION_SETUP that binds a new channel to an
     * existing session (SMB2_SESSION_FLAG_BINDING set, non-zero header
     * SessionId, dialect in the 3.x family, and the session found in the
     * dispatcher's lookup) MUST satisfy several constraints before the bind is
     * processed.  A header SessionId of zero is handled earlier as a new
     * authentication (step 3), so binding validation only applies once a
     * session has been resolved.  The checks that are observable here and the
     * status each mandates:
     *
     *   - the bind request MUST be signed (SMB2_FLAGS_SIGNED): an unsigned
     *     bind is failed with STATUS_INVALID_PARAMETER;
     *   - a bind to an anonymous (null) session is failed with
     *     STATUS_NOT_SUPPORTED;
     *   - for 3.1.1, Session.SupportsNotifications MUST equal the binding
     *     Connection.SupportsNotifications, else STATUS_INVALID_PARAMETER.
     *
     * (Chimera does not advertise SMB2_GLOBAL_CAP_NOTIFICATIONS, so both
     * values are always FALSE and the notifications check never fires on its
     * own; it is included to keep the validation faithful to the spec for when
     * the capability is implemented.)  WPTS SessionMgmt_SupportsNotifications-
     * Mismatch exercises this path with an unsigned bind and expects
     * STATUS_INVALID_PARAMETER. */
    if ((request->session_setup.flags & SMB2_SESSION_FLAG_BINDING) &&
        conn->dialect >= SMB2_DIALECT_3_0 &&
        request->smb2_hdr.session_id != 0 &&
        request->session_handle) {
        struct chimera_smb_session *bind_session  = request->session_handle->session;
        uint32_t                    reject_status = 0;
        uint16_t                    bind_sign_alg =
            chimera_smb_effective_signing_alg(conn->dialect,
                                              conn->negotiated.signing_alg);
        uint16_t                    sess_sign_alg =
            chimera_smb_effective_signing_alg(bind_session->dialect,
                                              bind_session->sign_alg);

        if (!(request->smb2_hdr.flags & SMB2_FLAGS_SIGNED)) {
            reject_status = SMB2_STATUS_INVALID_PARAMETER;
        } else if ((bind_session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) &&
                   bind_sign_alg == SMB2_SIGNING_AES_GMAC &&
                   sess_sign_alg != SMB2_SIGNING_AES_GMAC) {
            /* MS-SMB2 3.3.5.5: AES-128-GMAC ties the per-message signing key to
             * the connection's GMAC nonce derivation, so a connection that
             * negotiated GMAC cannot bind to a session whose establishing
             * connection used a different (non-GMAC) signing algorithm.  This is
             * rejected with STATUS_NOT_SUPPORTED -- a DIFFERENT status from the
             * cipher/dialect/unsigned cases (which return INVALID_PARAMETER).
             * Checked before the dialect mismatch because a 3.0.2-established
             * session bound from a 3.1.1/GMAC connection (smb2.session.
             * bind_negative_smb3signC30toG*) differs in both dialect and signing
             * algorithm yet must report NOT_SUPPORTED.  smb2.session.bind_
             * negative_smb3sign{CtoG,HtoG,C30toG} and smb3sne{CtoG,HtoG}
             * exercise this; the reverse (a non-GMAC connection binding a
             * GMAC-established session, GtoX) fails earlier in signature
             * verification, and a CMAC/HMAC mismatch (CtoH or HtoC) is
             * permitted (bind succeeds). */
            reject_status = SMB2_STATUS_NOT_SUPPORTED;
        } else if ((bind_session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) &&
                   bind_session->dialect != conn->dialect) {
            /* MS-SMB2 3.3.5.5: the binding connection's dialect MUST equal the
             * dialect of the connection the session was established on
             * (smb2.session.bind_negative_smb3to3* binds a 3.0.2 session from
             * a 3.1.1 connection and expects STATUS_INVALID_PARAMETER). */
            reject_status = SMB2_STATUS_INVALID_PARAMETER;
        } else if ((bind_session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) &&
                   conn->negotiated.cipher_id != bind_session->conn_cipher_id) {
            /* MS-SMB2 3.3.5.5: likewise the negotiated cipher must match the
             * establishing connection's (smb2.session.bind_negative_
             * smb3encGtoC* negotiates AES-128-GCM on the first connection and
             * AES-128-CCM on the binding one). */
            reject_status = SMB2_STATUS_INVALID_PARAMETER;
        } else if ((bind_session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) &&
                   (bind_session->flags & CHIMERA_SMB_SESSION_NULL)) {
            /* MS-SMB2 3.3.5.5 step 4: "If Session.IsAnonymous or
             * Session.IsGuest is TRUE, the server MUST fail the request with
             * STATUS_NOT_SUPPORTED."  Chimera has no guest sessions.  Refused
             * here, before the signature verdict below and before any
             * authentication: a null session's signing key derives from an
             * all-zero session key, so the signature proves nothing. */
            reject_status = SMB2_STATUS_NOT_SUPPORTED;
        } else if (conn->dialect == SMB2_DIALECT_3_1_1 &&
                   bind_session->supports_notifications !=
                   conn->supports_notifications) {
            reject_status = SMB2_STATUS_INVALID_PARAMETER;
        }

        if (reject_status) {
            chimera_smb_complete_request(request, reject_status);
            evpl_iovecs_release(thread->evpl, request->session_setup.input_iov,
                                request->session_setup.input_niov);
            return;
        }

        /* MS-SMB2 3.3.5.5 / 3.3.5.2.4: the bind request's signature, verified at
         * dispatch against the established Session.SigningKey, must hold.  Applied
         * HERE -- after the dialect/cipher/algorithm compatibility checks above --
         * so those statuses (INVALID_PARAMETER / NOT_SUPPORTED) take precedence
         * over the ACCESS_DENIED a signature failure yields, and so a bind that
         * resolves to no session is answered USER_SESSION_DELETED rather than
         * ACCESS_DENIED (smb2model SessionMgmtBindSession S268/S431). */
        if (request->bind_sig_failed) {
            chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
            evpl_iovecs_release(thread->evpl, request->session_setup.input_iov,
                                request->session_setup.input_niov);
            return;
        }
    }

    /* A non-binding SESSION_SETUP that names an established session which has
     * no channel on THIS connection is invalid: re-authentication is only
     * possible over a connection the session is bound to.  The session itself
     * is left untouched and the request answered STATUS_USER_SESSION_DELETED
     * (MS-SMB2 3.3.5.5; Samba bug 14512 — the response is signed with the
     * session's key by the reply path since the handle remains attached). */
    if (!(request->session_setup.flags & SMB2_SESSION_FLAG_BINDING) &&
        request->session_handle &&
        (request->session_handle->session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) &&
        !request->session_handle->is_channel) {
        chimera_smb_complete_request(request, SMB2_STATUS_USER_SESSION_DELETED);
        evpl_iovecs_release(thread->evpl, request->session_setup.input_iov,
                            request->session_setup.input_niov);
        return;
    }

    int is_binding = (request->session_setup.flags &
                      SMB2_SESSION_FLAG_BINDING) != 0;

    /* Re-authentication: a non-binding SESSION_SETUP over an established
     * channel of a live session (MS-SMB2 3.3.5.5.2).  The session, its open
     * handles and trees, and crucially its keys are all preserved — the server
     * MUST NOT change Session.SessionKey or the signing/encryption keys on
     * re-authentication; only the security context is refreshed. */
    int is_reauth = !is_binding &&
        request->session_handle &&
        (request->session_handle->session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) &&
        request->session_handle->is_channel;

    // Detect authentication mechanism
    mech = smb_auth_detect_mechanism(input, input_len);
    chimera_smb_debug("Session setup: detected mechanism %s", smb_auth_mech_name(mech));

    /* A security buffer the server cannot parse as a recognised mechanism token
     * is a malformed request, not an authentication failure: MS-SMB2 answers it
     * with STATUS_INVALID_PARAMETER rather than STATUS_LOGON_FAILURE (the
     * GSS/SSPI layer reports SEC_E_INVALID_TOKEN).  Track it so the failure
     * completion below returns the right status. */
    int bad_token = 0;

    /* RFC 4178 3.2 / MS-SPNG: a negTokenInit's optimistic mechanism the
     * server does not accept is answered with negTokenResp { accept-incomplete,
     * supportedMech } naming one the client also offered, under
     * STATUS_MORE_PROCESSING_REQUIRED; the client then restarts with that
     * mechanism's first token.  Chimera only ever steers to NTLMSSP, and only
     * when the client's mechTypes list offers it: a Kerberos-only client gets
     * the LOGON_FAILURE it would get from any server without its realm.
     * Without this a domain-joined Windows client, which goes Kerberos first
     * whenever its KDC issues a ticket for the server name, never reaches NTLM
     * at all and only ever sees its credential prompt. */
    int steer_to_ntlm = 0;

    // Route to appropriate handler
    switch (mech) {
        case SMB_AUTH_MECH_NTLM:
            rc = process_ntlm_auth(request, shared, conn, input, input_len);
            break;

        case SMB_AUTH_MECH_KERBEROS:
            if (shared->config.auth.kerberos_enabled) {
                rc = process_kerberos_auth(request, shared, conn, input, input_len);
            } else if (smb_auth_spnego_offers_ntlmssp(input, input_len)) {
                steer_to_ntlm = 1;
            } else {
                chimera_smb_error("Kerberos authentication not enabled");
                rc = -1;
            }
            break;

        case SMB_AUTH_MECH_NEGOEX:
            if (smb_auth_spnego_offers_ntlmssp(input, input_len)) {
                steer_to_ntlm = 1;
            } else {
                chimera_smb_error("NEGOEX authentication not supported");
                rc = -1;
            }
            break;

        default:
            chimera_smb_error("Unknown authentication mechanism");
            rc        = -1;
            bad_token = 1;
            break;
    } /* switch */

    if (steer_to_ntlm) {
        size_t hint_len = 0;

        conn->ntlm_output = smb_auth_spnego_ntlmssp_hint(&hint_len);
        if (conn->ntlm_output) {
            conn->ntlm_output_len = hint_len;
            chimera_smb_debug("Session setup: steering %s-first client to NTLMSSP",
                              smb_auth_mech_name(mech));
            rc = 1;
        } else {
            rc = -1;
        }
    }

    /* A structurally malformed authentication token (e.g. an NTLMv2_RESPONSE
     * whose client-challenge AvPairs cannot be parsed) is reported as
     * SMB_NTLM_STATUS_BAD_TOKEN and answered STATUS_INVALID_PARAMETER, not
     * STATUS_LOGON_FAILURE (Samba bug 14932). */
    if (rc == SMB_NTLM_STATUS_BAD_TOKEN) {
        rc        = -1;
        bad_token = 1;
    }

    /* Anonymous (null-session) NTLM authentication (MS-SMB2 3.3.5.5.3 /
     * MS-NLMP 3.2.5.1.2).  An anonymous AUTHENTICATE carries no password proof
     * and yields no session key; the server establishes a NULL session mapped
     * to the nobody identity (see ctx->is_anonymous in smb_ntlm.c).  Such a
     * session is never signed or encrypted.
     *
     * Accepted as an initial session and as a re-authentication of an
     * established session (smb2.session.reauth2-5 switch a user session to
     * anonymous and back, keeping its keys/handles).  An anonymous CHANNEL BIND
     * is still refused: a null session has no key to bind a new channel with. */
    if (rc == 0 && mech == SMB_AUTH_MECH_NTLM &&
        conn->ntlm_ctx.is_anonymous && is_binding) {
        chimera_smb_error("Anonymous channel bind rejected (a null session has no key)");
        rc = -1;
    }

    /* An accepted Kerberos context is not yet a logon.  The principal still has
     * to map to a Unix identity, and a deployment that configured winbind asked
     * for real identities: if winbindd is down or cannot map the principal the
     * logon is refused with STATUS_LOGON_FAILURE, the answer the NTLM
     * pass-through path gives a logon winbind cannot validate.  Resolved here,
     * ahead of session allocation, so the refusal takes the ordinary failure
     * path below -- no session, and a session an earlier interim leg allocated
     * is torn down -- instead of falling back to an anonymous identity that an
     * accepted service ticket alone never earned. */
    struct smb_kerberos_identity krb_ident = { 0 };

    if (rc == 0 && mech == SMB_AUTH_MECH_KERBEROS &&
        smb_kerberos_resolve_identity(shared->config.auth.winbind_enabled,
                                      shared->config.auth.kerberos_anonymous_fallback,
                                      smb_gssapi_get_principal(&conn->gssapi_ctx),
                                      &krb_ident) != 0) {
        /* Do not hand the client the AP-REP of a logon being refused: the
         * failure response carries an empty security buffer, like NTLM's. */
        free(conn->ntlm_output);
        conn->ntlm_output     = NULL;
        conn->ntlm_output_len = 0;
        rc                    = -1;
    }

    /* Allocate the session (and its SessionId) on the first leg, whether the
     * exchange completes now or needs another round trip. The server MUST
     * return this SessionId in the interim STATUS_MORE_PROCESSING_REQUIRED
     * response so the client echoes it on subsequent legs (MS-SMB2 3.3.5.5).
     * Crucially for SMB 3.1.1, the client keys its session preauth-integrity
     * hash by the response's SessionId: a zero id on the interim response
     * splits the hash across buckets and breaks signing-key derivation. */
    if ((rc == 0 || rc == 1) && !request->session_handle) {
        session = chimera_smb_session_alloc(shared);

        /* Record the connection's negotiated dialect so a later
         * PreviousSessionId reconnect can enforce MS-SMB2 3.3.5.5.1. */
        session->dialect = conn->dialect;

        /* Session.SupportsNotifications is inherited from the connection that
         * first establishes the session (MS-SMB2 3.3.5.5); a later binding
         * connection must match it. */
        session->supports_notifications = conn->supports_notifications;

        /* Bind the lease owner key to the client (ClientGuid captured at
         * NEGOTIATE), not the session id, so same-client sessions share a
         * lease namespace (MS-SMB2 3.3.5.9.8). */
        session->client_key = chimera_smb_lease_client_key(conn->client_guid,
                                                           session->session_id);

        session_handle = chimera_smb_session_handle_alloc(thread);

        session_handle->session_id = session->session_id;
        session_handle->session    = session;

        chimera_smb_debug("chimera_smb_session_setup adding session_handle %p\n",
                          session_handle);

        HASH_ADD(hh, conn->session_handles, session_id, sizeof(uint64_t), session_handle);

#ifdef CHIMERA_HAVE_GSSAPI
        session_handle->ctx = GSS_C_NO_CONTEXT;
#endif /* ifdef CHIMERA_HAVE_GSSAPI */

        request->compound->conn->last_session_handle = session_handle;

        request->session_handle = session_handle;
    }

    if (rc == 0) {
        // Authentication complete
        session_handle = request->session_handle;
        session        = session_handle->session;

        // Get session key and set credentials based on mechanism
        const char *sid        = NULL;
        const char *group_sid  = NULL;
        const char *username   = NULL;
        int         is_ad_user = 0;
        char        sid_buf[SMB_WBCLIENT_SID_MAX_LEN];
        char        group_sid_buf[SMB_WBCLIENT_SID_MAX_LEN];

        /* Raw session key saved for SMB3 encryption key derivation below: the
         * whole GSS key for Kerberos (Session.FullSessionKey), the 16-byte key
         * for NTLM.  An anonymous/guest (null) session has no usable key and
         * is never encrypted. */
        uint8_t     session_key_saved[32];
        size_t      session_key_saved_len = 0;
        int         is_anonymous          = (mech == SMB_AUTH_MECH_NTLM &&
                                             conn->ntlm_ctx.is_anonymous);

        /* SMB3 multichannel session binding (MS-SMB2 §3.3.5.5.3): account for
         * the new channel and enforce the per-session channel limit BEFORE any
         * per-channel key derivation below.  Doing it first keeps the rejection
         * response signed with the established session key the client verifies
         * it against -- the over-limit channel never derives a channel key.  The
         * check and increment share sessions_lock so concurrent binds on
         * different connections cannot race past the limit. */
        if (is_binding &&
            (session->flags & CHIMERA_SMB_SESSION_AUTHORIZED)) {
            int over_limit = 0;

            /* MS-SMB2 3.3.5.5.3: the binding user MUST be the user the session
             * was established by; a successful authentication as a DIFFERENT
             * principal is rejected with STATUS_ACCESS_DENIED and the session
             * (and its channels) survive (smb2.session.bind_different_user).
             * NTLM matches on the resolved uid; Kerberos matches on the
             * establishing principal captured at session setup -- without this a
             * service ticket for ANY principal could bind a channel onto a
             * victim's session (cross-user session hijack). */
            int bind_user_mismatch = 0;

            if (mech == SMB_AUTH_MECH_NTLM) {
                bind_user_mismatch = !chimera_smb_same_owner(
                    smb_ntlm_get_uid(&conn->ntlm_ctx), is_anonymous,
                    session->cred.uid, chimera_smb_cred_is_anonymous(&session->cred));
            } else if (mech == SMB_AUTH_MECH_KERBEROS) {
                const char *bind_principal =
                    smb_gssapi_get_principal(&conn->gssapi_ctx);

                bind_user_mismatch =
                    !bind_principal || session->principal[0] == '\0' ||
                    strcmp(bind_principal, session->principal) != 0;
            }

            if (bind_user_mismatch) {
                chimera_smb_error("Channel bind rejected: binding user does not match session owner (%s)",
                                  smb_auth_mech_name(mech));
                chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
                evpl_iovecs_release(thread->evpl,
                                    request->session_setup.input_iov,
                                    request->session_setup.input_niov);
                return;
            }

            evpl_mutex_lock(&shared->sessions_lock);
            if (session->num_channels >= SMB2_MAX_CHANNELS) {
                over_limit = 1;
            } else {
                session->num_channels++;
                session_handle->bound_channel = 1;
            }
            evpl_mutex_unlock(&shared->sessions_lock);

            if (over_limit) {
                chimera_smb_complete_request(request, SMB2_STATUS_INSUFFICIENT_RESOURCES);
                evpl_iovecs_release(thread->evpl,
                                    request->session_setup.input_iov,
                                    request->session_setup.input_niov);
                return;
            }
        }

        if (mech == SMB_AUTH_MECH_NTLM) {
            uint8_t session_key[SMB_NTLM_SESSION_KEY_SIZE];

            /* Re-authentication MUST NOT change the session's keys (MS-SMB2
             * 3.3.5.5.2): the client keeps signing with the original session
             * key, so skip key derivation entirely on a re-auth leg.  A
             * channel bind derives this CHANNEL's signing key from the new
             * exchange's session key and this connection's preauth hash. */
            if (!is_reauth &&
                smb_ntlm_get_session_key(&conn->ntlm_ctx, session_key, sizeof(session_key)) == 0) {
                chimera_smb_derive_signing_key(conn->dialect,
                                               session_handle->signing_key,
                                               session_key,
                                               SMB_NTLM_SESSION_KEY_SIZE,
                                               conn->dialect == SMB2_DIALECT_3_1_1 ?
                                               conn->preauth_hash : NULL);
                memcpy(session_key_saved, session_key, SMB_NTLM_SESSION_KEY_SIZE);
                session_key_saved_len = SMB_NTLM_SESSION_KEY_SIZE;
            }

            uid        = smb_ntlm_get_uid(&conn->ntlm_ctx);
            gid        = smb_ntlm_get_gid(&conn->ntlm_ctx);
            ngids      = conn->ntlm_ctx.ngids;
            username   = smb_ntlm_get_username(&conn->ntlm_ctx);
            sid        = smb_ntlm_get_sid(&conn->ntlm_ctx);
            group_sid  = smb_ntlm_get_group_sid(&conn->ntlm_ctx);
            is_ad_user = smb_ntlm_is_winbind_user(&conn->ntlm_ctx);

            if (ngids > 32) {
                ngids = 32;
            }
            memcpy(gids, conn->ntlm_ctx.gids, ngids * sizeof(uint32_t));

            // Synthesize Unix SID for local users
            if (!sid && !is_ad_user) {
                smb_ntlm_synthesize_unix_sid(uid, sid_buf, sizeof(sid_buf));
                sid = sid_buf;
            }

            chimera_smb_info("NTLM auth complete: user=%s uid=%u gid=%u sid=%s",
                             username, uid, gid, sid ? sid : "none");

        } else if (mech == SMB_AUTH_MECH_KERBEROS) {
            uint8_t full_key[SMB_GSSAPI_FULL_SESSION_KEY_SIZE];
            int     full_len = -1;

            if (!is_reauth) {
                full_len = smb_gssapi_get_session_key(&conn->gssapi_ctx, full_key,
                                                      sizeof(full_key));
            }
            if (full_len > 0) {
                /* Session.SessionKey: the first 16 bytes of the GSS key,
                 * right-padded with zeros (MS-SMB2 3.3.5.5.3).  Signing always
                 * uses it; the encryption block below picks between it and the
                 * full key. */
                uint8_t session_key[SMB_GSSAPI_SESSION_KEY_SIZE] = { 0 };

                memcpy(session_key, full_key,
                       full_len < SMB_GSSAPI_SESSION_KEY_SIZE ?
                       (size_t) full_len : SMB_GSSAPI_SESSION_KEY_SIZE);
                chimera_smb_derive_signing_key(conn->dialect,
                                               session_handle->signing_key,
                                               session_key,
                                               SMB_GSSAPI_SESSION_KEY_SIZE,
                                               conn->dialect == SMB2_DIALECT_3_1_1 ?
                                               conn->preauth_hash : NULL);
                memcpy(session_key_saved, full_key, (size_t) full_len);
                session_key_saved_len = (size_t) full_len;
            }

            /* Identity resolved before session allocation (see above): a
             * principal that could not be mapped never reaches this point. */
            const char *principal = smb_gssapi_get_principal(&conn->gssapi_ctx);
            username = principal;

            /* The resolve above is the only writer; the zero value of krb_ident is
             * uid 0 / gid 0, so consuming an unresolved identity would be a root
             * session.  Fail closed if control flow ever decouples the two. */
            chimera_smb_abort_if(!krb_ident.resolved,
                                 "Kerberos identity consumed without resolution");

            uid   = krb_ident.uid;
            gid   = krb_ident.gid;
            ngids = krb_ident.ngids;
            _Static_assert(sizeof(gids) == sizeof(krb_ident.gids),
                           "session gids and Kerberos identity gids must match");
            memcpy(gids, krb_ident.gids, ngids * sizeof(uint32_t));
            memcpy(sid_buf, krb_ident.sid, sizeof(sid_buf));
            sid = sid_buf;
            memcpy(group_sid_buf, krb_ident.group_sid, sizeof(group_sid_buf));
            group_sid  = group_sid_buf[0] ? group_sid_buf : NULL;
            is_ad_user = krb_ident.is_ad_user;

            chimera_smb_info("Kerberos auth complete: principal=%s uid=%u gid=%u sid=%s",
                             principal, uid, gid, sid ? sid : "none");

            /* Record the establishing principal so a later multichannel bind can
             * verify the binding connection authenticated as the SAME principal
             * (MS-SMB2 3.3.5.5.3).  Only on the authorizing leg -- a bind/re-auth
             * must not move the session's owning identity. */
            if (!(session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) && principal) {
                snprintf(session->principal, sizeof(session->principal), "%s", principal);
            }
        }

        // Cache AD users in VFS user cache (non-pinned, will expire)
        if (is_ad_user && username && username[0]) {
            chimera_vfs_add_user(shared->vfs,
                                 username,
                                 NULL,  // No password for AD users
                                 NULL,  // No SMB password hash
                                 sid,
                                 uid, gid, ngids, gids,
                                 0);    // Not pinned - can expire
            chimera_smb_debug("Cached AD user '%s' in VFS user cache", username);
        }

        /* Set session credentials.  A binding leg must NOT replace the session's
         * credentials: the binding user was already verified to match the
         * session owner, and overwriting here would let a bind move the owning
         * identity.  Re-authentication does refresh the security context. */
        if (!is_binding) {
            chimera_vfs_cred_init_attr(&session->cred, uid, gid, ngids, gids);
            /* Mark a null session's identity for the ACL engine: never one of
             * Authenticated Users, and matched by ANONYMOUS LOGON ACEs.
             * init_attr clears the flags, so a re-auth to a real user drops
             * the mark again; a binding leg never reaches this block. */
            if (is_anonymous) {
                session->cred.flags |= CHIMERA_VFS_CRED_FLAG_ANONYMOUS;
            }
            /* A synthesized S-1-22 unix SID is not a native identity; only a
             * SID an authority named is captured.  The local user and group
             * records are that authority for a local account. */
            chimera_smb_session_capture_identity(shared->vfs, session,
                                                 is_ad_user ? sid : NULL,
                                                 group_sid, uid, gid);
        }

        /* SMB3 transport encryption: derive per-session keys from the raw
         * session key.
         *
         * Keys are derived whenever encryption is possible at all -- either the
         * global server.protocols.smb.encryption knob OR any per-share
         * encrypt_data share -- because a client may tree-connect to a
         * per-share-encrypted share even when global encryption is off.  The
         * global knob alone decides whether
         * the whole session is marked encrypt-all (CHIMERA_SMB_SESSION_ENCRYPT_
         * DATA): enabled and required mark it, available does not; per-share
         * encryption leaves the flag clear and encrypts per tree (see the
         * reply path in smb.c).
         *
         * A null (anonymous) session derives keys from its all-zero session key
         * too: a client may still (per smbtorture's anonymous_encryption) wrap a
         * request in a TRANSFORM, and the server must be able to decrypt it with
         * the same zero-derived key.  A null session is NEVER marked encrypt-all
         * though -- it has no secret to protect (MS-SMB2 §3.3.5.5.3) -- so the
         * server neither requires nor advertises encryption on it. */
        if ((shared->config.encryption != CHIMERA_SMB_ENCRYPTION_OFF ||
             shared->any_share_encrypt) &&
            conn->negotiated.cipher_id != 0 &&
            conn->dialect >= SMB2_DIALECT_3_0 &&
            session_key_saved_len > 0 &&
            !is_reauth && !is_binding) {
            size_t   klen                               = 0;
            uint8_t  kdk16[SMB_GSSAPI_SESSION_KEY_SIZE] = { 0 };
            uint8_t *kdk                                = kdk16;
            size_t   kdk_len                            = sizeof(kdk16);

            /* MS-SMB2 3.3.5.5.3: 3.1.1 with AES-256-CCM or AES-256-GCM derives
             * the cipher keys from Session.FullSessionKey, every other case
             * from Session.SessionKey, its first 16 bytes.  The two differ only
             * for a Kerberos key longer than 16 bytes; cutting it to 16 for
             * AES-256 gave keys the client did not have. */
            if (conn->dialect == SMB2_DIALECT_3_1_1 &&
                (conn->negotiated.cipher_id == SMB2_ENCRYPTION_AES_256_CCM ||
                 conn->negotiated.cipher_id == SMB2_ENCRYPTION_AES_256_GCM)) {
                kdk     = session_key_saved;
                kdk_len = session_key_saved_len;
            } else {
                memcpy(kdk16, session_key_saved,
                       session_key_saved_len < sizeof(kdk16) ?
                       session_key_saved_len : sizeof(kdk16));
            }

            if (chimera_smb_derive_encryption_keys(
                    0 /* server */,
                    conn->dialect, conn->negotiated.cipher_id,
                    kdk, kdk_len,
                    conn->dialect == SMB2_DIALECT_3_1_1 ? conn->preauth_hash : NULL,
                    session_handle->enc_key, session_handle->dec_key, &klen) == 0) {
                session_handle->enc_key_len = klen;
                session_handle->cipher_id   = conn->negotiated.cipher_id;
                /* "available" derives the keys but leaves encryption to
                 * the client: a request that arrives encrypted is answered
                 * encrypted, a cleartext one in cleartext. */
                if ((shared->config.encryption == CHIMERA_SMB_ENCRYPTION_ENABLED ||
                     shared->config.encryption == CHIMERA_SMB_ENCRYPTION_REQUIRED) &&
                    !is_anonymous) {
                    session->flags |= CHIMERA_SMB_SESSION_ENCRYPT_DATA;
                }
            }
        }

        /* server.protocols.smb.encryption "required" REQUIRES encryption
         * ("enabled" merely turns it on for clients that can).  A client that
         * never advertised
         * an encryption capability negotiates cipher_id 0, so the block above
         * derives no keys and the session is never marked encrypt-all; this
         * check refuses that session rather than serving it in cleartext.
         *
         * MS-SMB2 3.3.5.5.3: when Server.EncryptData is TRUE and the client did
         * not negotiate encryption, the server MUST fail the session setup with
         * ACCESS_DENIED.  Anonymous is exempt: a null session has no secret to
         * protect and is never encrypt-all (as above), so requiring encryption
         * of it would reject the guest probe every SMB client opens with.
         *
         * The per-share requirement has the same shape at the request gate
         * (smb.c: share->encrypt_data && !received_encrypted -> ACCESS_DENIED);
         * this check is its server-wide counterpart. */
        if (shared->config.encryption == CHIMERA_SMB_ENCRYPTION_REQUIRED &&
            !is_anonymous && !is_binding &&
            !(session->flags & CHIMERA_SMB_SESSION_ENCRYPT_DATA)) {
            chimera_smb_error("Session setup refused: encryption is required "
                              "but the client negotiated none (dialect 0x%04x, "
                              "cipher 0x%04x)",
                              conn->dialect, conn->negotiated.cipher_id);
            chimera_smb_complete_request(request, SMB2_STATUS_ACCESS_DENIED);
            evpl_iovecs_release(thread->evpl,
                                request->session_setup.input_iov,
                                request->session_setup.input_niov);
            return;
        }

        /* Track whether the established/current security context is anonymous.
         * A null session has no key, so it is never signed or encrypted and its
         * SESSION_SETUP response carries SMB2_SESSION_FLAG_IS_NULL.  Re-auth can
         * flip a session between a real user and anonymous (reauth5), so the
         * flag follows the current context on every non-binding leg. */
        if (!is_binding) {
            if (is_anonymous) {
                session->flags |= CHIMERA_SMB_SESSION_NULL;
            } else {
                session->flags &= ~CHIMERA_SMB_SESSION_NULL;
            }
        }

        /* A real (non-anonymous) logon lifts the connection out of the MS-SMB2
         * constrained-connection state (3.3.5.5.3 step 4), permitting
         * encrypted traffic on its other (including null) sessions, and its
         * requests when AllowAnonymousAccess is FALSE.  The step has no
         * binding condition: a successful channel bind, which is never to an
         * anonymous session, lifts the binding connection too. */
        if (!is_anonymous) {
            conn->flags |= CHIMERA_SMB_CONN_FLAG_AUTHENTICATED;
        }

        if (!(session->flags & CHIMERA_SMB_SESSION_AUTHORIZED)) {
            memcpy(session->signing_key, session_handle->signing_key, sizeof(session_handle->signing_key));
            /* The primary channel counts as the session's first channel. */
            session->num_channels = 1;
            /* Record the establishing connection's signing algorithm and
             * negotiated cipher: SESSION_SETUP responses verified against
             * Session.SigningKey must be signed with this algorithm even when
             * they go out on a binding connection that negotiated another, and
             * a binding connection's cipher must match this one. */
            session->sign_alg       = conn->negotiated.signing_alg;
            session->conn_cipher_id = conn->negotiated.cipher_id;
            if (session_handle->enc_key_len > 0) {
                memcpy(session->enc_key, session_handle->enc_key, sizeof(session->enc_key));
                memcpy(session->dec_key, session_handle->dec_key, sizeof(session->dec_key));
                session->enc_key_len = session_handle->enc_key_len;
                session->cipher_id   = session_handle->cipher_id;
                /* Seed the server's monotonic per-session nonce counter.  It is
                 * never reset for the session's lifetime; reusing a GCM nonce
                 * would be catastrophic. */
                atomic_store(&session->enc_nonce_counter, 1);
            }
            chimera_smb_session_authorize(shared, session);
        }

        /* This connection now legitimately owns a channel of the session:
         * the establishing/binding/re-authenticated SESSION_SETUP succeeded. */
        session_handle->is_channel = 1;

        /* If the client named a previous session (reconnect on a fresh
         * transport), close it now that this one is established.  MS-SMB2
         * 3.3.5.5.1: when the previous session was negotiated at a different
         * dialect than this connection, the reconnect is rejected -- close the
         * just-created session and fail with STATUS_USER_SESSION_DELETED
         * (smb2.session ReconnectWithDifferentDialect).  PreviousSessionId is
         * ignored on a binding SESSION_SETUP (MS-SMB2 3.3.5.5.3). */
        if (!is_binding &&
            request->session_setup.prev_session_id &&
            chimera_smb_session_invalidate_previous(thread, shared,
                                                    request->session_setup.prev_session_id,
                                                    session, conn->dialect)) {
            struct chimera_smb_session_handle *ending = request->session_handle;

            /* Off the connection before the reply: completing this request
             * gives the rest of its compound its turn, and a request there
             * that names this session, or inherits it as a related one, must
             * not start work on it.  The handle itself stays until the reply
             * is built. */
            chimera_smb_conn_remove_session_handle(conn, ending);

            /* The token was read at the start.  Its buffers go back before
             * the reply: completing the request can run other requests, of
             * this compound and, below, of others, and what follows reads
             * nothing of the request. */
            evpl_iovecs_release(thread->evpl,
                                request->session_setup.input_iov,
                                request->session_setup.input_niov);

            chimera_smb_complete_request(request, SMB2_STATUS_USER_SESSION_DELETED);

            /* A re-authentication reaches here on a session already in use:
             * fail its lookups still waiting on the identity resolver. */
            chimera_smb_lsarpc_session_closing(conn, ending);
            chimera_smb_session_release(thread, shared, session, false);
            chimera_smb_session_handle_free(thread, ending);
            /* A compound whose reply is still to be built must not sign it
             * with the handle just freed. */
            request->session_handle   = NULL;
            conn->last_session_handle = NULL;
            return;
        }

        chimera_smb_complete_request(request, SMB2_STATUS_SUCCESS);
    } else if (rc == 1) {
        // Continue needed
        chimera_smb_complete_request(request, SMB2_STATUS_MORE_PROCESSING_REQUIRED);
    } else {
        // Authentication failed
        /* A failed channel-bind (SMB2_SESSION_FLAG_BINDING) must NOT tear the
         * existing session down -- the established channel(s) survive.  Only a
         * failed initial auth (never-authorized session) or a failed non-binding
         * REAUTH invalidates the session. */
        struct chimera_smb_session_handle *ending = request->session_handle &&
            !((request->session_handle->session->flags &
               CHIMERA_SMB_SESSION_AUTHORIZED) && is_binding) ?
            request->session_handle : NULL;

        chimera_smb_error("Authentication failed (mechanism: %s)", smb_auth_mech_name(mech));

        /* Off the connection before the reply: completing this request gives
         * the rest of its compound its turn, and a request there that names
         * this session, or inherits it as a related one, must not start work
         * on it or take it down a second time.  The handle itself stays until
         * the reply is built. */
        if (ending) {
            chimera_smb_conn_remove_session_handle(conn, ending);
        }

        /* The token was read at the start.  Its buffers go back before the
         * reply: completing the request can run other requests, of this
         * compound and, below, of others, and what follows reads nothing of
         * the request. */
        evpl_iovecs_release(thread->evpl, request->session_setup.input_iov,
                            request->session_setup.input_niov);

        chimera_smb_complete_request(request,
                                     bad_token ? SMB2_STATUS_INVALID_PARAMETER :
                                     SMB2_STATUS_LOGON_FAILURE);

        if (ending) {
            /* The handle was registered in conn->session_handles when the
             * session was allocated (possibly on an earlier interim leg), so
             * remove it there before freeing — otherwise connection teardown
             * iterates it again and double-releases the session.
             *
             * This tears the session down on auth failure in two cases:
             *   - a brand-new session whose initial authentication failed
             *     (never authorized);
             *   - a failed REAUTH of an already-authorized session, which
             *     MS-SMB2 invalidates.  The LOGON_FAILURE reply above was
             *     already built with the still-valid handle; releasing the
             *     session now frees its trees, which completes any pending
             *     CHANGE_NOTIFY with STATUS_NOTIFY_CLEANUP
             *     (smb2.notify.invalid-reauth) and makes the SessionId
             *     invalid for subsequent requests.  A failed auth holds no
             *     preservable durable opens, so nothing to preserve. */
            struct chimera_smb_session *failed_session = ending->session;

            /* The session's lookups still waiting on the identity resolver
             * are failed now, while it can sign the replies.  That can run
             * other requests of this session, parsed in a compound before
             * this point; the handle is off the connection already, so none
             * of them is run. */
            chimera_smb_lsarpc_session_closing(conn, ending);

            /* A failed REAUTH invalidates the whole session, not just this
             * connection's handle: remove it from the global table and mark it
             * DELETED so requests arriving on OTHER channels (and later
             * global lookups) are answered USER_SESSION_DELETED while the
             * session lingers until every referencing connection drops
             * (smb2.session.bind_invalid_auth re-auths a bound session with
             * invalid credentials and expects both channels dead).  Clearing
             * AUTHORIZED keeps the refcnt-driven release below from HASH_DELing
             * a second time. */
            evpl_mutex_lock(&shared->sessions_lock);
            if (failed_session->flags & CHIMERA_SMB_SESSION_AUTHORIZED) {
                failed_session->flags |= CHIMERA_SMB_SESSION_DELETED;
                failed_session->flags &= ~CHIMERA_SMB_SESSION_AUTHORIZED;
                HASH_DEL(shared->sessions, failed_session);
            }
            evpl_mutex_unlock(&shared->sessions_lock);

            chimera_smb_session_release(thread, shared, failed_session, false);
            chimera_smb_session_handle_free(thread, ending);
            /* A compound whose reply is still to be built must not sign it
             * with the handle just freed. */
            request->session_handle = NULL;
        }
        return;
    }

    evpl_iovecs_release(thread->evpl, request->session_setup.input_iov, request->session_setup.input_niov);

} /* smb_proc_session_setup */


void
chimera_smb_session_setup_reply(
    struct evpl_iovec_cursor   *reply_cursor,
    struct chimera_smb_request *request)
{
    struct chimera_smb_conn *conn                   = request->compound->conn;
    uint16_t                 security_buffer_offset = sizeof(struct smb2_header) + 8;
    uint16_t                 security_buffer_length = conn->ntlm_output_len;
    uint16_t                 session_flags          = 0;

    /* SessionFlags (MS-SMB2 §2.2.6): advertise per-session encryption so the
     * client encrypts subsequent requests on this session.  A null (anonymous)
     * session instead carries SMB2_SESSION_FLAG_IS_NULL: it has no key, so the
     * client treats it as unauthenticated (no signing/encryption expected). */
    if (request->session_handle) {
        uint32_t sflags = request->session_handle->session->flags;

        if (sflags & CHIMERA_SMB_SESSION_NULL) {
            session_flags |= SMB2_SESSION_FLAG_IS_NULL;
        } else if (sflags & CHIMERA_SMB_SESSION_ENCRYPT_DATA) {
            session_flags |= SMB2_SESSION_FLAG_ENCRYPT_DATA;
        }
    }

    evpl_iovec_cursor_append_uint16(reply_cursor, SMB2_SESSION_SETUP_REPLY_SIZE);

    evpl_iovec_cursor_append_uint16(reply_cursor, session_flags);

    evpl_iovec_cursor_append_uint16(reply_cursor, security_buffer_offset);

    evpl_iovec_cursor_append_uint16(reply_cursor, security_buffer_length);

    if (security_buffer_length > 0) {
        evpl_iovec_cursor_append_blob(reply_cursor,
                                      conn->ntlm_output,
                                      security_buffer_length);
    }
} /* chimera_smb_session_setup_reply */

int
chimera_smb_parse_session_setup(
    struct evpl_iovec_cursor   *request_cursor,
    struct chimera_smb_request *request)
{


    if (request->request_struct_size != SMB2_SESSION_SETUP_REQUEST_SIZE) {
        chimera_smb_error("Received SMB2 SESSION_SETUP request with invalid struct size (%u expected %u)",
                          request->request_struct_size,
                          SMB2_SESSION_SETUP_REQUEST_SIZE);
        request->status = SMB2_STATUS_INVALID_PARAMETER;
        return -1;
    }

    int prc = 0;
    prc |= evpl_iovec_cursor_try_get_uint8(request_cursor, &request->session_setup.flags);
    prc |= evpl_iovec_cursor_try_get_uint8(request_cursor, &request->session_setup.security_mode);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->session_setup.capabilities);
    prc |= evpl_iovec_cursor_try_get_uint32(request_cursor, &request->session_setup.channel);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &request->session_setup.blob_offset);
    prc |= evpl_iovec_cursor_try_get_uint16(request_cursor, &request->session_setup.blob_length);
    prc |= evpl_iovec_cursor_try_get_uint64(request_cursor, &request->session_setup.prev_session_id);

    if (unlikely(prc)) {
        chimera_smb_error("Received SMB2 SESSION_SETUP request truncated in fixed body");
        return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
    }

    /* The security buffer sits at a client-declared offset and must fit within
     * this request's window; reject a bogus offset/length rather than seeking or
     * moving out of bounds. */
    if (request->session_setup.blob_length > 0) {
        if (unlikely(smb_cursor_seek_to(request_cursor, request->session_setup.blob_offset) != 0 ||
                     request->session_setup.blob_length > (uint32_t) evpl_iovec_cursor_remaining(request_cursor))) {
            chimera_smb_error("Received SMB2 SESSION_SETUP with security buffer out of range");
            return chimera_smb_parse_reject(request, SMB2_STATUS_INVALID_PARAMETER);
        }
    }

    request->session_setup.input_niov = evpl_iovec_cursor_move(request_cursor,
                                                               request->session_setup.input_iov,
                                                               64,
                                                               request->session_setup.blob_length,
                                                               1);

    return 0;
} /* chimera_smb_parse_session_setup */
