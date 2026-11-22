// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The DCE/RPC half of the named-pipe services (see smb_rpc_host.h): one
 * libdcerpc server and pipe per client open, and helpers the stubs share.  No
 * chimera server header is included here.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "smb_rpc_service.h"

static const struct {
    const char           *name;
    struct dcerpc_server *(*endpoint)(
        void);
} chimera_smb_rpc_services[] = {
    {
        "srvsvc", chimera_smb_srvsvc_endpoint
    },
    {
        "wkssvc", chimera_smb_wkssvc_endpoint
    },
    {
        "lsarpc", chimera_smb_lsarpc_endpoint
    },
    {
        "samr", chimera_smb_samr_endpoint
    },
};

int
chimera_smb_rpc_state_init(void)
{
    struct dcerpc_context *dce;

    /* dcerpc_create_context() registers every interface's coders in a global
     * list without locking; later calls (one per dcerpc_server_create) find
     * them registered and only read it.  Do the first one here, before the
     * SMB threads start. */
    dce = dcerpc_create_context(NULL);

    if (!dce) {
        chimera_smb_rpc_host_log(CHIMERA_SMB_RPC_LOG_ERROR,
                                 "libdcerpc: failed to create the coder context");
        return -1;
    }

    dcerpc_destroy_context(dce);
    return 0;
} /* chimera_smb_rpc_state_init */

static void
chimera_smb_rpc_log(
    void       *private_data,
    int         level,
    const char *msg)
{
    (void) private_data;

    switch (level) {
        case DCERPC_SERVER_LOG_ERROR:
            chimera_smb_rpc_host_log(CHIMERA_SMB_RPC_LOG_ERROR, msg);
            break;
        case DCERPC_SERVER_LOG_INFO:
            chimera_smb_rpc_host_log(CHIMERA_SMB_RPC_LOG_INFO, msg);
            break;
        default:
            chimera_smb_rpc_host_log(CHIMERA_SMB_RPC_LOG_DEBUG, msg);
            break;
    } /* switch */
} /* chimera_smb_rpc_log */

struct chimera_smb_rpc_state *
chimera_smb_rpc_state_open(
    const char                  *name,
    struct chimera_smb_rpc_host *host)
{
    struct chimera_smb_rpc_state *state;
    unsigned int                  i;
    int                           level;

    for (i = 0; i < sizeof(chimera_smb_rpc_services) /
         sizeof(chimera_smb_rpc_services[0]); i++) {
        if (chimera_smb_rpc_strcasecmp(name, chimera_smb_rpc_services[i].name) == 0) {
            break;
        }
    }

    if (i == sizeof(chimera_smb_rpc_services) / sizeof(chimera_smb_rpc_services[0])) {
        return NULL;
    }

    state = calloc(1, sizeof(*state));

    if (!state) {
        return NULL;
    }

    state->host = host;
    state->srv  = chimera_smb_rpc_services[i].endpoint();

    if (!state->srv) {
        chimera_smb_rpc_state_close(state);
        return NULL;
    }

    /* With chimera at debug level, libdcerpc logs every call: its request
     * and reply NDR stubs as hex dumps and transcoded to YAML.  Only ask for
     * that then -- building the dumps costs a YAML transcoding per call. */
    switch (chimera_smb_rpc_host_log_level()) {
        case CHIMERA_SMB_RPC_LOG_DEBUG:
            level = DCERPC_SERVER_LOG_DEBUG;
            break;
        case CHIMERA_SMB_RPC_LOG_INFO:
            level = DCERPC_SERVER_LOG_INFO;
            break;
        default:
            level = DCERPC_SERVER_LOG_ERROR;
            break;
    } /* switch */

    dcerpc_server_set_log(state->srv, level, chimera_smb_rpc_log, state);

    state->rpc = dcerpc_server_pipe_create(state->srv, state);

    if (!state->rpc) {
        chimera_smb_rpc_state_close(state);
        return NULL;
    }

    return state;
} /* chimera_smb_rpc_state_open */

void
chimera_smb_rpc_state_close(struct chimera_smb_rpc_state *state)
{
    if (!state) {
        return;
    }

    if (state->rpc) {
        dcerpc_server_pipe_destroy(state->rpc);
    }

    if (state->srv) {
        dcerpc_server_destroy(state->srv);
    }

    free(state);
} /* chimera_smb_rpc_state_close */

int
chimera_smb_rpc_state_write(
    struct chimera_smb_rpc_state *state,
    const void                   *buf,
    size_t                        len)
{
    return dcerpc_server_pipe_write(state->rpc, buf, len);
} /* chimera_smb_rpc_state_write */

size_t
chimera_smb_rpc_state_read(
    struct chimera_smb_rpc_state *state,
    void                         *buf,
    size_t                        max,
    int                          *more)
{
    return dcerpc_server_pipe_read(state->rpc, buf, max, more);
} /* chimera_smb_rpc_state_read */

int
chimera_smb_rpc_state_has_output(struct chimera_smb_rpc_state *state)
{
    return dcerpc_server_pipe_has_output(state->rpc);
} /* chimera_smb_rpc_state_has_output */

void
chimera_smb_rpc_state_rerun(struct dcerpc_server_call *call)
{
    /* -1 is a reply that could not be queued, which leaves the pipe without
     * one; the client's next read of it finds nothing. */
    (void) dcerpc_server_call_rerun(call);
} /* chimera_smb_rpc_state_rerun */

void
chimera_smb_rpc_state_drop(struct dcerpc_server_call *call)
{
    dcerpc_server_call_drop(call);
} /* chimera_smb_rpc_state_drop */

/* ---- helpers for the stubs ---- */

struct chimera_smb_rpc_state *
chimera_smb_rpc_state_of_pdu(struct dcerpc_pdu *pdu)
{
    struct dcerpc_server_call *call = dcerpc_pdu_server_call(pdu);
    struct dcerpc_server_pipe *rpc;

    rpc = call ? dcerpc_server_call_get_pipe(call) : NULL;

    return rpc ? dcerpc_server_pipe_get_private(rpc) : NULL;
} /* chimera_smb_rpc_state_of_pdu */

char *
chimera_smb_rpc_strdup(
    struct dcerpc_pdu *pdu,
    const char        *s)
{
    size_t len;
    char  *d;

    if (!s) {
        return NULL;
    }

    len = strlen(s) + 1;
    d   = dcerpc_alloc_data(pdu, len);

    if (d) {
        memcpy(d, s, len);
    }

    return d;
} /* chimera_smb_rpc_strdup */

static int
chimera_smb_rpc_lower(int c)
{
    return c >= 'A' && c <= 'Z' ? c - 'A' + 'a' : c;
} /* chimera_smb_rpc_lower */

int
chimera_smb_rpc_strncasecmp(
    const char *a,
    const char *b,
    size_t      n)
{
    for (; n; n--, a++, b++) {
        int ca = chimera_smb_rpc_lower((unsigned char) *a);
        int cb = chimera_smb_rpc_lower((unsigned char) *b);

        if (ca != cb || ca == 0) {
            return ca - cb;
        }
    }

    return 0;
} /* chimera_smb_rpc_strncasecmp */

int
chimera_smb_rpc_strcasecmp(
    const char *a,
    const char *b)
{
    return chimera_smb_rpc_strncasecmp(a, b, (size_t) -1);
} /* chimera_smb_rpc_strcasecmp */

/* The session keeps bare 16-byte ids; the client sees one with the handle's
 * type folded into its last byte, so that a handle presented to calls of
 * another kind names an id the session does not hold. */
static void
chimera_smb_rpc_ctx_id(
    enum chimera_smb_rpc_handle_type    type,
    const struct dcerpc_context_handle *handle,
    uint8_t                             id[16])
{
    memcpy(id, &handle->context_handle_uuid, 16);
    id[15] ^= (uint8_t) type;
} /* chimera_smb_rpc_ctx_id */

int
chimera_smb_rpc_ctx_open(
    struct chimera_smb_rpc_state    *state,
    enum chimera_smb_rpc_handle_type type,
    struct dcerpc_context_handle    *handle)
{
    uint8_t id[16];

    if (chimera_smb_rpc_host_handle_open(state->host, id) != 0) {
        return -1;
    }

    id[15]                           ^= (uint8_t) type;
    handle->context_handle_attributes = 0;
    memcpy(&handle->context_handle_uuid, id, 16);
    return 0;
} /* chimera_smb_rpc_ctx_open */

int
chimera_smb_rpc_ctx_valid(
    struct chimera_smb_rpc_state       *state,
    enum chimera_smb_rpc_handle_type    type,
    const struct dcerpc_context_handle *handle)
{
    uint8_t id[16];

    chimera_smb_rpc_ctx_id(type, handle, id);
    return state && chimera_smb_rpc_host_handle_valid(state->host, id);
} /* chimera_smb_rpc_ctx_valid */

int
chimera_smb_rpc_ctx_close(
    struct chimera_smb_rpc_state       *state,
    enum chimera_smb_rpc_handle_type    type,
    const struct dcerpc_context_handle *handle)
{
    uint8_t id[16];

    chimera_smb_rpc_ctx_id(type, handle, id);
    return state && chimera_smb_rpc_host_handle_close(state->host, id);
} /* chimera_smb_rpc_ctx_close */

/* ---- SIDs ---- */

void
chimera_smb_rpc_account_sid(
    RPC_SID                           *sid,
    const struct chimera_smb_rpc_host *host)
{
    uint32_t sub[3];

    chimera_smb_rpc_host_machine_sid(host, sub);

    memset(sid, 0, sizeof(*sid));
    sid->Revision               = 1;
    sid->IdentifierAuthority[5] = 5;
    sid->SubAuthorityCount      = 4;
    sid->SubAuthority[0]        = 21;
    sid->SubAuthority[1]        = sub[0];
    sid->SubAuthority[2]        = sub[1];
    sid->SubAuthority[3]        = sub[2];
} /* chimera_smb_rpc_account_sid */

void
chimera_smb_rpc_builtin_sid(RPC_SID *sid)
{
    memset(sid, 0, sizeof(*sid));
    sid->Revision               = 1;
    sid->IdentifierAuthority[5] = 5;
    sid->SubAuthorityCount      = 1;
    sid->SubAuthority[0]        = 32;
} /* chimera_smb_rpc_builtin_sid */

int
chimera_smb_rpc_sid_to_string(
    const RPC_SID *sid,
    char          *buf,
    size_t         buflen)
{
    uint64_t auth = 0;
    int      n, i;

    for (i = 0; i < 6; i++) {
        auth = (auth << 8) | sid->IdentifierAuthority[i];
    }

    n = snprintf(buf, buflen, "S-%u-%llu", sid->Revision, (unsigned long long) auth);

    for (i = 0; i < sid->SubAuthorityCount && i < MAXSUBAUTH &&
         n > 0 && (size_t) n < buflen; i++) {
        n += snprintf(buf + n, buflen - n, "-%u", sid->SubAuthority[i]);
    }

    return n;
} /* chimera_smb_rpc_sid_to_string */

int
chimera_smb_rpc_string_to_sid(
    const char *str,
    RPC_SID    *sid)
{
    unsigned int       rev;
    unsigned long long auth;
    int                pos = 0, i;
    const char        *p;

    memset(sid, 0, sizeof(*sid));

    if (sscanf(str, "S-%u-%llu%n", &rev, &auth, &pos) < 2) {
        return -1;
    }

    sid->Revision = (uint8_t) rev;

    for (i = 5; i >= 0; i--) {
        sid->IdentifierAuthority[i] = (uint8_t) (auth & 0xff);
        auth                      >>= 8;
    }

    p = str + pos;
    i = 0;

    while (*p == '-' && i < MAXSUBAUTH) {
        unsigned int sa;
        int          adv = 0;

        if (sscanf(p, "-%u%n", &sa, &adv) < 1) {
            break;
        }
        sid->SubAuthority[i++] = sa;
        p                     += adv;
    }

    sid->SubAuthorityCount = (uint8_t) i;
    return 0;
} /* chimera_smb_rpc_string_to_sid */

int
chimera_smb_rpc_sid_equal(
    const RPC_SID *a,
    const RPC_SID *b)
{
    if (a->Revision != b->Revision ||
        a->SubAuthorityCount != b->SubAuthorityCount ||
        a->SubAuthorityCount > MAXSUBAUTH ||
        memcmp(a->IdentifierAuthority, b->IdentifierAuthority, 6) != 0) {
        return 0;
    }

    return memcmp(a->SubAuthority, b->SubAuthority,
                  a->SubAuthorityCount * sizeof(uint32_t)) == 0;
} /* chimera_smb_rpc_sid_equal */

RPC_SID *
chimera_smb_rpc_sid_dup(
    struct dcerpc_pdu *pdu,
    const RPC_SID     *sid)
{
    RPC_SID *d = dcerpc_alloc_data(pdu, sizeof(*d));

    if (d) {
        *d = *sid;
    }

    return d;
} /* chimera_smb_rpc_sid_dup */
