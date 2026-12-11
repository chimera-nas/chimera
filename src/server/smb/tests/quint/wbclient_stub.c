// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/* A stand-in for libwbclient, linked into smb2_wire_probe_wbstub.  The
 * executable exports these definitions, so the server's calls into
 * libwbclient bind here instead of to the real library.  That takes both
 * halves: SYMBOL_EXPORT on each function, since the tree builds with
 * -fvisibility=hidden, and ENABLE_EXPORTS on the executable (CMakeLists.txt),
 * which puts them in its dynamic symbol table.
 *
 * It defines the calls smb_wbclient.c makes, and knows the accounts in
 * wbclient_stub.h.  It answers for them as a domain controller would: the
 * logons, and their user and primary group SIDs to and from their ids.  Every
 * other lookup is not found. */

#include <ctype.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <sys/types.h>
#include <pwd.h>
#include <grp.h>
/* wbclient.h uses uint8_t, bool and uid_t without including their headers. */
#include <wbclient.h>

#include "common/crypto.h"
#include "common/export.h"
#include "wbclient_stub.h"
#include "smb2_mbt_wire.h"

SYMBOL_EXPORT wbcErr
wbcPing(void)
{
    return WBC_ERR_SUCCESS;
} /* wbcPing */

int          wbstub_dc_down;
int          wbstub_dc_offline;
int          wbstub_passdb_down;
int          wbstub_trust_up;
unsigned int wbstub_ping_calls;

/* Reaching a domain's controller, as winbindd pings one: no name means the
 * domain winbind is joined to, and the host's own passdb, an internal domain,
 * answers without a controller.  libwbclient reports a failed ping, a domain
 * winbind does not know included, as an authentication error; the stub hands
 * back no error record, which the handler only frees.  Winbind never answers
 * a ping from its cache, so wbstub_dc_offline fails it as wbstub_dc_down
 * does. */
SYMBOL_EXPORT wbcErr
wbcPingDc(
    const char               *domain,
    struct wbcAuthErrorInfo **error)
{
    __atomic_add_fetch(&wbstub_ping_calls, 1, __ATOMIC_RELAXED);
    if (error) {
        *error = NULL;
    }
    if (domain && strcasecmp(domain, WBSTUB_NETBIOS_NAME) == 0) {
        return WBC_ERR_SUCCESS;
    }
    if (domain && domain[0] && strcasecmp(domain, WBSTUB_DOMAIN) != 0) {
        return WBC_ERR_AUTH_ERROR;
    }
    return __atomic_load_n(&wbstub_dc_down, __ATOMIC_ACQUIRE) ||
           __atomic_load_n(&wbstub_dc_offline, __ATOMIC_ACQUIRE) ?
           WBC_ERR_AUTH_ERROR : WBC_ERR_SUCCESS;
} /* wbcPingDc */

unsigned int wbstub_auth_calls;

/* The errors the stub returns, named, so a red transcript says which. */
SYMBOL_EXPORT const char *
wbcErrorString(wbcErr error)
{
    switch (error) {
        case WBC_ERR_SUCCESS:
            return "WBC_ERR_SUCCESS";
        case WBC_ERR_NO_MEMORY:
            return "wbclient stub: WBC_ERR_NO_MEMORY";
        case WBC_ERR_INVALID_SID:
            return "wbclient stub: WBC_ERR_INVALID_SID";
        case WBC_ERR_INVALID_PARAM:
            return "wbclient stub: WBC_ERR_INVALID_PARAM";
        case WBC_ERR_DOMAIN_NOT_FOUND:
            return "wbclient stub: WBC_ERR_DOMAIN_NOT_FOUND (not the stub's account)";
        case WBC_ERR_AUTH_ERROR:
            return "wbclient stub: WBC_ERR_AUTH_ERROR";
        case WBC_ERR_WINBIND_NOT_AVAILABLE:
            return "wbclient stub: WBC_ERR_WINBIND_NOT_AVAILABLE";
        case WBC_ERR_INVALID_RESPONSE:
            return "wbclient stub: WBC_ERR_INVALID_RESPONSE";
        default:
            return "wbclient stub: unexpected error";
    } /* switch */
} /* wbcErrorString */

SYMBOL_EXPORT void
wbcFreeMemory(void *p)
{
    free(p);
} /* wbcFreeMemory */

/* A logon refusal: WBC_ERR_AUTH_ERROR with an error record, one block, as the
 * caller frees it with wbcFreeMemory. */
static wbcErr
stub_auth_error(
    struct wbcAuthErrorInfo **error,
    const char               *msg)
{
    size_t                   len = strlen(msg) + 1;
    struct wbcAuthErrorInfo *e;

    if (error) {
        e = calloc(1, sizeof(*e) + len);
        if (e) {
            e->nt_status      = 0xc000006du; /* STATUS_LOGON_FAILURE */
            e->display_string = memcpy(e + 1, msg, len);
        }
        *error = e;
    }
    return WBC_ERR_AUTH_ERROR;
} /* stub_auth_error */

/* Defined below; wbcAuthenticateUserEx builds its SIDs with it. */
SYMBOL_EXPORT wbcErr wbcStringToSid(
    const char          *sid_string,
    struct wbcDomainSid *sid);

/* What the domain controller does for a network logon (MS-NLMP 3.3.2):
 * recompute NTProofStr = HMAC-MD5(NTOWFv2, ServerChallenge || blob) for one
 * of the two accounts that log on, and on a match hand back the session base
 * key HMAC-MD5(NTOWFv2, NTProofStr) as the user session key.  Only that: like a
 * real DC, winbind never sees the AUTHENTICATE's EncryptedRandomSessionKey, so
 * the KEY_EXCH unwrap stays the server's job.
 *
 * The check is not independent of the client: it uses the same smb2w_ntowfv2
 * and chimera_crypto_hmac the probe's client signs on with, so a bug in those
 * would cancel out here.  The extended tier's run against a real DC is what
 * checks them. */
SYMBOL_EXPORT wbcErr
wbcAuthenticateUserEx(
    const struct wbcAuthUserParams *params,
    struct wbcAuthUserInfo        **info,
    struct wbcAuthErrorInfo       **error)
{
    const uint8_t          *nt;
    uint32_t                nt_len;
    uint8_t                 ntowf[16], proof[16], hmac_in[8 + 1024];
    struct wbcAuthUserInfo *u;
    char                   *strings;
    size_t                  ulen, dlen;
    const char             *user_sid;

    __atomic_add_fetch(&wbstub_auth_calls, 1, __ATOMIC_RELAXED);

    if (error) {
        *error = NULL;
    }
    if (!params || !info) {
        return WBC_ERR_INVALID_PARAM;
    }
    *info = NULL;

    if (params->level != WBC_AUTH_USER_LEVEL_RESPONSE ||
        !params->account_name || !params->domain_name) {
        return stub_auth_error(error, "wbclient stub: no such user");
    }
    if (strcasecmp(params->account_name, WBSTUB_USER) == 0 &&
        strcasecmp(params->domain_name, WBSTUB_DOMAIN) == 0) {
        user_sid = WBSTUB_USER_SID;
    } else if (strcasecmp(params->account_name, WBSTUB_TRUST_USER) == 0 &&
               strcasecmp(params->domain_name, WBSTUB_TRUST_DOMAIN) == 0) {
        user_sid = WBSTUB_TRUST_SID;
    } else {
        return stub_auth_error(error, "wbclient stub: no such user");
    }

    nt     = params->password.response.nt_data;
    nt_len = params->password.response.nt_length;
    if (!nt || nt_len <= 16) {
        return stub_auth_error(error, "wbclient stub: not an NTLMv2 response");
    }
    if (nt_len - 16 > sizeof(hmac_in) - 8) {
        return stub_auth_error(error, "wbclient stub: NTLMv2 response too long");
    }

    smb2w_ntowfv2(params->account_name, WBSTUB_PASSWORD, params->domain_name,
                  ntowf);

    memcpy(hmac_in, params->password.response.challenge, 8);
    memcpy(hmac_in + 8, nt + 16, nt_len - 16);
    if (!chimera_crypto_hmac(CHIMERA_CRYPTO_HMAC_MD5, ntowf, 16, hmac_in,
                             8 + (nt_len - 16), proof, 16)) {
        return stub_auth_error(error, "wbclient stub: HMAC-MD5 failed");
    }
    if (chimera_crypto_compare(proof, nt, 16) != 0) {
        return stub_auth_error(error, "wbclient stub: wrong password");
    }

    /* One block: the struct, its two SIDs, then the strings.  Both accounts
     * get WBSTUB_GROUP_SID as their primary group, the one group the stub
     * maps. */
    ulen = strlen(params->account_name) + 1;
    dlen = strlen(params->domain_name) + 1;
    u    = calloc(1, sizeof(*u) + 2 * sizeof(struct wbcSidWithAttr) + ulen + dlen);
    if (!u) {
        return WBC_ERR_NO_MEMORY;
    }
    u->num_sids = 2;
    u->sids     = (struct wbcSidWithAttr *) (u + 1);
    if (wbcStringToSid(user_sid, &u->sids[0].sid) != WBC_ERR_SUCCESS ||
        wbcStringToSid(WBSTUB_GROUP_SID, &u->sids[1].sid) != WBC_ERR_SUCCESS) {
        free(u);
        return WBC_ERR_INVALID_SID;
    }
    strings         = (char *) (u->sids + 2);
    u->account_name = memcpy(strings, params->account_name, ulen);
    u->domain_name  = memcpy(strings + ulen, params->domain_name, dlen);

    if (!chimera_crypto_hmac(CHIMERA_CRYPTO_HMAC_MD5, ntowf, 16, proof, 16,
                             u->user_session_key, 16)) {
        free(u);
        return stub_auth_error(error, "wbclient stub: HMAC-MD5 failed");
    }

    *info = u;
    return WBC_ERR_SUCCESS;
} /* wbcAuthenticateUserEx */

SYMBOL_EXPORT wbcErr
wbcInterfaceDetails(struct wbcInterfaceDetails **details)
{
    static const char           name[] = WBSTUB_NETBIOS_NAME;
    static const char           dom[]  = WBSTUB_DOMAIN;
    static const char           dns[]  = WBSTUB_DNS_DOMAIN;
    struct wbcInterfaceDetails *d;
    char                       *p;

    d = calloc(1, sizeof(*d) + sizeof(name) + sizeof(dom) + sizeof(dns));
    if (!d) {
        *details = NULL;
        return WBC_ERR_NO_MEMORY;
    }
    p                    = (char *) (d + 1);
    d->netbios_name      = memcpy(p, name, sizeof(name));
    d->netbios_domain    = memcpy(p + sizeof(name), dom, sizeof(dom));
    d->dns_domain        = memcpy(p + sizeof(name) + sizeof(dom), dns, sizeof(dns));
    d->winbind_separator = '\\';
    *details             = d;
    return WBC_ERR_SUCCESS;
} /* wbcInterfaceDetails */

int wbstub_domain_info_down;

/* The domains winbind knows by name: the one it is joined to
 * (WBSTUB_DOMAIN) and the host's own passdb (WBSTUB_NETBIOS_NAME).  The
 * handler only asks about the two names wbcInterfaceDetails gives, so the
 * trusted domain is left out.  One block, as the caller frees it with
 * wbcFreeMemory. */
SYMBOL_EXPORT wbcErr
wbcDomainInfo(
    const char            *domain,
    struct wbcDomainInfo **dinfo)
{
    const char           *sid;
    uint32_t              flags = 0;
    struct wbcDomainInfo *d;
    size_t                len;

    if (!domain || !dinfo) {
        return WBC_ERR_INVALID_PARAM;
    }
    *dinfo = NULL;
    if (__atomic_load_n(&wbstub_domain_info_down, __ATOMIC_ACQUIRE)) {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }
    if (strcasecmp(domain, WBSTUB_DOMAIN) == 0) {
        sid   = WBSTUB_DOMAIN_SID;
        flags = WBC_DOMINFO_DOMAIN_PRIMARY | WBC_DOMINFO_DOMAIN_AD;
    } else if (strcasecmp(domain, WBSTUB_NETBIOS_NAME) == 0) {
        sid = WBSTUB_LOCAL_SAM_SID;
    } else {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }

    len = strlen(domain) + 1;
    d   = calloc(1, sizeof(*d) + len);
    if (!d) {
        return WBC_ERR_NO_MEMORY;
    }
    d->short_name = memcpy(d + 1, domain, len);
    if (wbcStringToSid(sid, &d->sid) != WBC_ERR_SUCCESS) {
        free(d);
        return WBC_ERR_INVALID_SID;
    }
    d->domain_flags = flags;
    *dinfo          = d;
    return WBC_ERR_SUCCESS;
} /* wbcDomainInfo */

/* S-1-<authority>-<sub>... (MS-DTYP 2.4.2.1); authorities above 2^32 do not
 * occur here. */
SYMBOL_EXPORT wbcErr
wbcSidToString(
    const struct wbcDomainSid *sid,
    char                     **sid_string)
{
    /* "S-255-" + a 48-bit authority + 15 "-4294967295": 15 * 11 + 25, as
     * Samba sizes it (WBC_SID_STRING_BUFLEN). */
    char     buf[WBC_MAXSUBAUTHS * 11 + 25];
    uint64_t auth = 0;
    int      n, i;

    if (!sid_string) {
        return WBC_ERR_INVALID_PARAM;
    }
    *sid_string = NULL;
    if (!sid || sid->num_auths > WBC_MAXSUBAUTHS) {
        return WBC_ERR_INVALID_SID;
    }
    for (i = 0; i < 6; i++) {
        auth = (auth << 8) | sid->id_auth[i];
    }
    n = snprintf(buf, sizeof(buf), "S-%u-%llu", sid->sid_rev_num,
                 (unsigned long long) auth);
    for (i = 0; i < sid->num_auths && n > 0 && (size_t) n < sizeof(buf); i++) {
        n += snprintf(buf + n, sizeof(buf) - n, "-%u", sid->sub_auths[i]);
    }
    if (n < 0 || (size_t) n >= sizeof(buf)) {
        return WBC_ERR_INVALID_SID;
    }
    *sid_string = strdup(buf);
    return *sid_string ? WBC_ERR_SUCCESS : WBC_ERR_NO_MEMORY;
} /* wbcSidToString */

SYMBOL_EXPORT wbcErr
wbcStringToSid(
    const char          *sid_string,
    struct wbcDomainSid *sid)
{
    const char        *p;
    char              *end;
    unsigned long long v;
    int                i;

    if (!sid_string || strncmp(sid_string, "S-1-", 4) != 0) {
        return WBC_ERR_INVALID_SID;
    }
    memset(sid, 0, sizeof(*sid));
    sid->sid_rev_num = 1;

    /* Each field must start with a digit: strtoull alone would also take
     * leading space, a sign, or an empty field before a '-'. */
    if (!isdigit((unsigned char) sid_string[4])) {
        return WBC_ERR_INVALID_SID;
    }
    v = strtoull(sid_string + 4, &end, 10);
    if (end == sid_string + 4 || v > 0xffffffffull) {
        return WBC_ERR_INVALID_SID;
    }
    for (i = 0; i < 6; i++) {
        sid->id_auth[5 - i] = (uint8_t) (v >> (8 * i));
    }

    for (p = end; *p == '-'; p = end) {
        if (sid->num_auths == WBC_MAXSUBAUTHS || !isdigit((unsigned char) p[1])) {
            return WBC_ERR_INVALID_SID;
        }
        v = strtoull(p + 1, &end, 10);
        if (end == p + 1 || v > 0xffffffffull) {
            return WBC_ERR_INVALID_SID;
        }
        sid->sub_auths[sid->num_auths++] = (uint32_t) v;
    }
    return *p == '\0' ? WBC_ERR_SUCCESS : WBC_ERR_INVALID_SID;
} /* wbcStringToSid */

static int
stub_sid_is(
    const struct wbcDomainSid *sid,
    const char                *str)
{
    struct wbcDomainSid want;

    return sid && wbcStringToSid(str, &want) == WBC_ERR_SUCCESS &&
           memcmp(sid, &want, sizeof(want)) == 0;
} /* stub_sid_is */

int wbstub_sid_to_uid_down;

/* The users the idmap maps: the logon accounts, and the accounts of
 * wbclient_stub.h that only the idmap still knows or that winbind drops. */
SYMBOL_EXPORT wbcErr
wbcSidToUid(
    const struct wbcDomainSid *sid,
    uid_t                     *puid)
{
    if (__atomic_load_n(&wbstub_sid_to_uid_down, __ATOMIC_ACQUIRE)) {
        return WBC_ERR_WINBIND_NOT_AVAILABLE;
    }
    if (stub_sid_is(sid, WBSTUB_USER_SID)) {
        *puid = WBSTUB_UID;
    } else if (stub_sid_is(sid, WBSTUB_GONE_SID)) {
        *puid = WBSTUB_GONE_UID;
    } else if (stub_sid_is(sid, WBSTUB_UNSEEN_SID)) {
        *puid = WBSTUB_UNSEEN_UID;
    } else if (stub_sid_is(sid, WBSTUB_PWDOWN_SID)) {
        *puid = WBSTUB_PWDOWN_UID;
    } else if (stub_sid_is(sid, WBSTUB_TRUST_SID)) {
        *puid = WBSTUB_TRUST_UID;
    } else if (stub_sid_is(sid, WBSTUB_TRUST_NOPW_SID)) {
        *puid = WBSTUB_TRUST_NOPW_UID;
    } else if (stub_sid_is(sid, WBSTUB_LOCALGONE_SID)) {
        *puid = WBSTUB_LOCALGONE_UID;
    } else if (stub_sid_is(sid, WBSTUB_TOMB_SID)) {
        *puid = WBSTUB_TOMB_UID;
    } else {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }
    return WBC_ERR_SUCCESS;
} /* wbcSidToUid */

SYMBOL_EXPORT wbcErr
wbcSidToGid(
    const struct wbcDomainSid *sid,
    gid_t                     *pgid)
{
    if (stub_sid_is(sid, WBSTUB_GROUP_SID)) {
        *pgid = WBSTUB_GID;
    } else if (stub_sid_is(sid, WBSTUB_GONEGROUP_SID)) {
        *pgid = WBSTUB_GONEGROUP_GID;
    } else if (stub_sid_is(sid, WBSTUB_TRUST_GROUP_SID)) {
        *pgid = WBSTUB_TRUST_GID;
    } else {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }
    return WBC_ERR_SUCCESS;
} /* wbcSidToGid */

SYMBOL_EXPORT wbcErr
wbcUidToSid(
    uid_t                uid,
    struct wbcDomainSid *sid)
{
    switch (uid) {
        case WBSTUB_UID:
            return wbcStringToSid(WBSTUB_USER_SID, sid);
        case WBSTUB_GONE_UID:
            return wbcStringToSid(WBSTUB_GONE_SID, sid);
        case WBSTUB_UNSEEN_UID:
            return wbcStringToSid(WBSTUB_UNSEEN_SID, sid);
        case WBSTUB_PWDOWN_UID:
            return wbcStringToSid(WBSTUB_PWDOWN_SID, sid);
        case WBSTUB_TRUST_UID:
            return wbcStringToSid(WBSTUB_TRUST_SID, sid);
        case WBSTUB_TRUST_NOPW_UID:
            return wbcStringToSid(WBSTUB_TRUST_NOPW_SID, sid);
        case WBSTUB_LOCALGONE_UID:
            return wbcStringToSid(WBSTUB_LOCALGONE_SID, sid);
        case WBSTUB_TOMB_UID:
            return wbcStringToSid(WBSTUB_TOMB_SID, sid);
        default:
            return WBC_ERR_DOMAIN_NOT_FOUND;
    } /* switch */
} /* wbcUidToSid */

SYMBOL_EXPORT wbcErr
wbcGidToSid(
    gid_t                gid,
    struct wbcDomainSid *sid)
{
    if (gid != WBSTUB_GID) {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }
    return wbcStringToSid(WBSTUB_GROUP_SID, sid);
} /* wbcGidToSid */

SYMBOL_EXPORT wbcErr
wbcLookupUserSids(
    const struct wbcDomainSid *user_sid,
    bool                       domain_groups_only,
    uint32_t                  *num_sids,
    struct wbcDomainSid      **sids)
{
    (void) domain_groups_only;
    *num_sids = 0;
    *sids     = NULL;
    if (!stub_sid_is(user_sid, WBSTUB_USER_SID)) {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }
    *sids = malloc(sizeof(**sids));
    if (!*sids) {
        return WBC_ERR_NO_MEMORY;
    }
    if (wbcStringToSid(WBSTUB_GROUP_SID, *sids) != WBC_ERR_SUCCESS) {
        free(*sids);
        *sids = NULL;
        return WBC_ERR_INVALID_SID;
    }
    *num_sids = 1;
    return WBC_ERR_SUCCESS;
} /* wbcLookupUserSids */

unsigned int  wbstub_lookup_calls;
unsigned int  wbstub_bare_name_calls;
int           wbstub_hold;
__thread char wbstub_last_lookup_domain[256];
__thread char wbstub_last_lookup_name[256];

/* Count the call, honour WBSTUB_LOOKUP_DELAY_MS, then wait for as long as
 * wbstub_hold is set.  The environment is read on every call so a test can
 * change it between lookups. */
static void
stub_lookup_begin(void)
{
    const char *delay = getenv("WBSTUB_LOOKUP_DELAY_MS");
    long        ms    = delay ? strtol(delay, NULL, 10) : 0;

    __atomic_add_fetch(&wbstub_lookup_calls, 1, __ATOMIC_RELAXED);
    if (ms > 0) {
        usleep((useconds_t) ms * 1000);
    }
    while (__atomic_load_n(&wbstub_hold, __ATOMIC_ACQUIRE)) {
        usleep(1000);
    }
} /* stub_lookup_begin */

/* Non-zero, and the rid, if `name` is "user<rid>" for a pool rid. */
static int
stub_pool_name(
    const char *name,
    unsigned   *rid)
{
    char         *end;
    unsigned long v;

    if (strncasecmp(name, "user", 4) != 0 || !isdigit((unsigned char) name[4])) {
        return 0;
    }
    v = strtoul(name + 4, &end, 10);
    if (*end != '\0' || v < WBSTUB_POOL_FIRST_RID || v > WBSTUB_POOL_LAST_RID) {
        return 0;
    }
    *rid = (unsigned) v;
    return 1;
} /* stub_pool_name */

SYMBOL_EXPORT wbcErr
wbcLookupName(
    const char          *dom_name,
    const char          *name,
    struct wbcDomainSid *sid,
    enum wbcSidType     *name_type)
{
    char     sidstr[64];
    unsigned rid;

    stub_lookup_begin();
    snprintf(wbstub_last_lookup_domain, sizeof(wbstub_last_lookup_domain),
             "%s", dom_name ? dom_name : "");
    snprintf(wbstub_last_lookup_name, sizeof(wbstub_last_lookup_name),
             "%s", name ? name : "");

    if (!dom_name || !dom_name[0]) {
        __atomic_add_fetch(&wbstub_bare_name_calls, 1, __ATOMIC_RELAXED);
    }

    if (!name || (dom_name && dom_name[0] &&
                  strcasecmp(dom_name, WBSTUB_DOMAIN) != 0)) {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }
    if (strcasecmp(name, WBSTUB_HALF_NAME) == 0) {
        *name_type = WBC_SID_NAME_USER;
        return wbcStringToSid(WBSTUB_HALF_SID, sid);
    }
    if (strcasecmp(name, WBSTUB_USER) == 0) {
        *name_type = WBC_SID_NAME_USER;
        return wbcStringToSid(WBSTUB_USER_SID, sid);
    }
    if (strcasecmp(name, WBSTUB_GROUP_NAME) == 0) {
        *name_type = WBC_SID_NAME_DOM_GRP;
        return wbcStringToSid(WBSTUB_GROUP_SID, sid);
    }
    if (stub_pool_name(name, &rid)) {
        snprintf(sidstr, sizeof(sidstr), WBSTUB_DOMAIN_SID "-%u", rid);
        *name_type = WBC_SID_NAME_USER;
        return wbcStringToSid(sidstr, sid);
    }
    return WBC_ERR_DOMAIN_NOT_FOUND;
} /* wbcLookupName */

/* Non-zero if `sid` is an account of the domain whose SID is `domain`. */
static int
stub_sid_in(
    const struct wbcDomainSid *sid,
    const char                *domain)
{
    struct wbcDomainSid dom;

    if (wbcStringToSid(domain, &dom) != WBC_ERR_SUCCESS ||
        sid->sid_rev_num != dom.sid_rev_num ||
        sid->num_auths != dom.num_auths + 1 ||
        memcmp(sid->id_auth, dom.id_auth, sizeof(dom.id_auth)) != 0) {
        return 0;
    }
    return memcmp(sid->sub_auths, dom.sub_auths,
                  dom.num_auths * sizeof(dom.sub_auths[0])) == 0;
} /* stub_sid_in */

/* The domains winbindd files SIDs under, with the name it gives each: the
 * one it is joined to, the host's own passdb, and the trusted domain. */
static const char *const stub_domain_sids[] = {
    WBSTUB_DOMAIN_SID,
    WBSTUB_LOCAL_SAM_SID,
    WBSTUB_TRUST_DOM_SID,
};
static const char *const stub_domain_names[] = {
    WBSTUB_DOMAIN,
    WBSTUB_NETBIOS_NAME,
    WBSTUB_TRUST_DOMAIN,
};

#define STUB_NDOMAINS (int) (sizeof(stub_domain_sids) / sizeof(stub_domain_sids[0]))

/* The index in stub_domain_sids of the domain `sid` is an account of, or
 * -1. */
static int
stub_sid_domain(const struct wbcDomainSid *sid)
{
    int d;

    for (d = 0; d < STUB_NDOMAINS; d++) {
        if (stub_sid_in(sid, stub_domain_sids[d])) {
            return d;
        }
    }
    return -1;
} /* stub_sid_domain */

/* What winbind's lookup of `sid` answers: 1 with the account's name (static
 * storage, or `buf`) and type; 0 if it names no such account; or -1 if the
 * lookup did not run, with the error libwbclient reports for that in
 * `*fail`.  Shared by wbcLookupSid and wbcLookupSids, which report these
 * differently. */
static int
stub_name_sid(
    const struct wbcDomainSid *sid,
    char                      *buf,
    size_t                     buf_len,
    const char               **name,
    enum wbcSidType           *type,
    wbcErr                    *fail)
{
    unsigned rid;

    if (stub_sid_is(sid, WBSTUB_DOWN_SID)) {
        *fail = WBC_ERR_WINBIND_NOT_AVAILABLE;
        return -1;
    }
    /* winbindd fails the lookup; libwbclient folds that into this code. */
    if ((__atomic_load_n(&wbstub_dc_down, __ATOMIC_ACQUIRE) &&
         stub_sid_in(sid, WBSTUB_DOMAIN_SID)) ||
        (__atomic_load_n(&wbstub_passdb_down, __ATOMIC_ACQUIRE) &&
         stub_sid_in(sid, WBSTUB_LOCAL_SAM_SID))) {
        *fail = WBC_ERR_DOMAIN_NOT_FOUND;
        return -1;
    }
    if (stub_sid_is(sid, WBSTUB_USER_SID)) {
        *name = WBSTUB_USER;
        *type = WBC_SID_NAME_USER;
    } else if (stub_sid_is(sid, WBSTUB_GROUP_SID)) {
        *name = WBSTUB_GROUP_NAME;
        *type = WBC_SID_NAME_DOM_GRP;
    } else if (stub_sid_is(sid, WBSTUB_LOCAL_NONE_SID)) {
        *name = WBSTUB_LOCAL_NONE_NAME;
        *type = WBC_SID_NAME_DOM_GRP;
    } else if (stub_sid_is(sid, WBSTUB_PWDOWN_SID)) {
        *name = WBSTUB_PWDOWN_USER;
        *type = WBC_SID_NAME_USER;
    } else if (stub_sid_is(sid, WBSTUB_TOMB_SID)) {
        *name = WBSTUB_TOMB_USER;
        *type = WBC_SID_NAME_DELETED;
    } else if (__atomic_load_n(&wbstub_trust_up, __ATOMIC_ACQUIRE) &&
               stub_sid_is(sid, WBSTUB_TRUST_SID)) {
        *name = WBSTUB_TRUST_USER;
        *type = WBC_SID_NAME_USER;
    } else if (__atomic_load_n(&wbstub_trust_up, __ATOMIC_ACQUIRE) &&
               stub_sid_is(sid, WBSTUB_TRUST_NOPW_SID)) {
        *name = WBSTUB_TRUST_NOPW_USER;
        *type = WBC_SID_NAME_USER;
    } else if (__atomic_load_n(&wbstub_trust_up, __ATOMIC_ACQUIRE) &&
               stub_sid_is(sid, WBSTUB_TRUST_GROUP_SID)) {
        *name = WBSTUB_TRUST_GRP_NAME;
        *type = WBC_SID_NAME_DOM_GRP;
    } else {
        for (rid = WBSTUB_POOL_FIRST_RID; rid <= WBSTUB_POOL_LAST_RID; rid++) {
            snprintf(buf, buf_len, WBSTUB_DOMAIN_SID "-%u", rid);
            if (stub_sid_is(sid, buf)) {
                snprintf(buf, buf_len, "user%u", rid);
                *name = buf;
                *type = WBC_SID_NAME_USER;
                return 1;
            }
        }
        return 0;
    }
    return 1;
} /* stub_name_sid */

/* libwbclient fails the one-SID lookup alike for an account winbind names
 * none for and for a lookup that did not run (smb_wbclient_status.h). */
SYMBOL_EXPORT wbcErr
wbcLookupSid(
    const struct wbcDomainSid *sid,
    char                     **domain,
    char                     **name,
    enum wbcSidType           *name_type)
{
    char        buf[64];
    const char *found = NULL;
    char       *dup_name;
    wbcErr      fail = WBC_ERR_DOMAIN_NOT_FOUND;
    int         rc, d;

    stub_lookup_begin();
    *domain = NULL;
    *name   = NULL;

    rc = stub_name_sid(sid, buf, sizeof(buf), &found, name_type, &fail);
    if (rc < 0) {
        return fail;
    }
    if (rc == 0) {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }
    dup_name = strdup(found);
    if (!dup_name) {
        return WBC_ERR_NO_MEMORY;
    }
    d       = stub_sid_domain(sid);
    *domain = strdup(d >= 0 ? stub_domain_names[d] : WBSTUB_DOMAIN);
    if (!*domain) {
        free(dup_name);
        return WBC_ERR_NO_MEMORY;
    }
    *name = dup_name;
    return WBC_ERR_SUCCESS;
} /* wbcLookupSid */

/* The many-SID lookup, as libwbclient answers it from winbindd:
 *
 *  - a SID winbindd can file under no domain (one of a domain it does not
 *    know, an alias BUILTIN does not have) comes back with domain index -1,
 *    which libwbclient refuses: the whole call fails with
 *    WBC_ERR_INVALID_RESPONSE;
 *  - winbindd fails the request when the host's own passdb names none of the
 *    SIDs asked about in it (its lookup of their RIDs answers NONE_MAPPED as
 *    an error), and libwbclient folds that, like any failed lookup, into
 *    WBC_ERR_DOMAIN_NOT_FOUND; a domain controller's answer of none mapped
 *    still names the domain, so for the joined domain it does not;
 *  - otherwise a SID the domain names no account for comes back as
 *    WBC_SID_NAME_UNKNOWN with no name and its domain's index.
 *
 * libwbclient never sets *pnum_domains: the domains array ends at an entry
 * with no short_name.  Each array is one block, its strings inside it, as
 * the caller frees each with one wbcFreeMemory.  The server asks about at
 * most two SIDs at a time; the stub answers up to STUB_LOOKUP_SIDS_MAX. */
#define STUB_LOOKUP_SIDS_MAX 8

SYMBOL_EXPORT wbcErr
wbcLookupSids(
    const struct wbcDomainSid *sids,
    int                        num_sids,
    struct wbcDomainInfo     **pdomains,
    int                       *pnum_domains,
    struct wbcTranslatedName **pnames)
{
    char                      bufs[STUB_LOOKUP_SIDS_MAX][64];
    const char               *found[STUB_LOOKUP_SIDS_MAX];
    enum wbcSidType           types[STUB_LOOKUP_SIDS_MAX];
    int                       dom_of[STUB_LOOKUP_SIDS_MAX];
    int                       asked[STUB_NDOMAINS] = { 0 };
    int                       named[STUB_NDOMAINS] = { 0 };
    int                       out_idx[STUB_NDOMAINS];
    int                       ndomains = 0;
    size_t                    names_len = 0, dom_len = 0;
    struct wbcTranslatedName *names;
    struct wbcDomainInfo     *dom;
    char                     *p;
    wbcErr                    fail = WBC_ERR_DOMAIN_NOT_FOUND;
    int                       i, d, rc, no_domain = 0;

    (void) pnum_domains;
    stub_lookup_begin();
    *pdomains = NULL;
    *pnames   = NULL;
    if (num_sids <= 0 || num_sids > STUB_LOOKUP_SIDS_MAX) {
        return WBC_ERR_INVALID_PARAM;
    }

    for (i = 0; i < num_sids; i++) {
        found[i] = NULL;
        rc       = stub_name_sid(&sids[i], bufs[i], sizeof(bufs[i]), &found[i],
                                 &types[i], &fail);
        if (rc < 0) {
            return fail;
        }
        if (rc == 0) {
            found[i] = NULL;
            types[i] = WBC_SID_NAME_UNKNOWN;
        }
        dom_of[i] = stub_sid_domain(&sids[i]);
        if (dom_of[i] < 0) {
            no_domain = 1;
            continue;
        }
        asked[dom_of[i]]  = 1;
        named[dom_of[i]] += rc;
        if (found[i]) {
            names_len += strlen(found[i]) + 1;
        }
    }
    if (no_domain) {
        return WBC_ERR_INVALID_RESPONSE;
    }
    for (d = 0; d < STUB_NDOMAINS; d++) {
        out_idx[d] = -1;
        if (!asked[d]) {
            continue;
        }
        if (!named[d] &&
            strcmp(stub_domain_sids[d], WBSTUB_LOCAL_SAM_SID) == 0) {
            return WBC_ERR_DOMAIN_NOT_FOUND;
        }
        out_idx[d] = ndomains++;
        dom_len   += strlen(stub_domain_names[d]) + 1;
    }

    names = calloc(1, num_sids * sizeof(*names) + names_len);
    dom   = calloc(1, (ndomains + 1) * sizeof(*dom) + dom_len);
    if (!names || !dom) {
        free(names);
        free(dom);
        return WBC_ERR_NO_MEMORY;
    }
    p = (char *) (dom + ndomains + 1);
    for (d = 0; d < STUB_NDOMAINS; d++) {
        size_t len;

        if (out_idx[d] < 0) {
            continue;
        }
        len                        = strlen(stub_domain_names[d]) + 1;
        dom[out_idx[d]].short_name = memcpy(p, stub_domain_names[d], len);
        p                         += len;
        if (wbcStringToSid(stub_domain_sids[d], &dom[out_idx[d]].sid) !=
            WBC_ERR_SUCCESS) {
            free(names);
            free(dom);
            return WBC_ERR_INVALID_SID;
        }
    }
    p = (char *) (names + num_sids);
    for (i = 0; i < num_sids; i++) {
        names[i].type         = types[i];
        names[i].domain_index = out_idx[dom_of[i]];
        if (found[i]) {
            size_t len = strlen(found[i]) + 1;

            names[i].name = memcpy(p, found[i], len);
            p            += len;
        }
    }

    *pdomains = dom;
    *pnames   = names;
    return WBC_ERR_SUCCESS;
} /* wbcLookupSids */

/* Only the deleted WBSTUB_GONE account and the trusted WBSTUB_TRUST_USER have
 * a passwd entry, as winbind's netsamlogon cache keeps one; WBSTUB_USER has
 * none, so the server has to name it some other way, and WBSTUB_PWDOWN_UID's
 * fails as if winbind were down.  One block, as the caller frees it with
 * wbcFreeMemory. */
SYMBOL_EXPORT wbcErr
wbcGetpwuid(
    uid_t           uid,
    struct passwd **pwd)
{
    const char    *name;
    size_t         len;
    struct passwd *p;

    if (!pwd) {
        return WBC_ERR_INVALID_PARAM;
    }
    *pwd = NULL;
    if (uid == WBSTUB_PWDOWN_UID) {
        return WBC_ERR_WINBIND_NOT_AVAILABLE;
    }
    if (uid == WBSTUB_GONE_UID) {
        name = WBSTUB_GONE_PWNAME;
    } else if (uid == WBSTUB_TRUST_UID) {
        name = WBSTUB_TRUST_PWNAME;
    } else {
        return WBC_ERR_DOMAIN_NOT_FOUND;
    }
    len = strlen(name) + 1;
    p   = calloc(1, sizeof(*p) + len);
    if (!p) {
        return WBC_ERR_NO_MEMORY;
    }
    p->pw_name = memcpy(p + 1, name, len);
    p->pw_uid  = uid;
    p->pw_gid  = WBSTUB_GID;
    *pwd       = p;
    return WBC_ERR_SUCCESS;
} /* wbcGetpwuid */

SYMBOL_EXPORT wbcErr
wbcGetgrgid(
    gid_t          gid,
    struct group **grp)
{
    (void) gid;
    if (!grp) {
        return WBC_ERR_INVALID_PARAM;
    }
    *grp = NULL;
    return WBC_ERR_DOMAIN_NOT_FOUND;
} /* wbcGetgrgid */
