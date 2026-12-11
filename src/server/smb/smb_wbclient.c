// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "smb_wbclient.h"
#include "smb_internal.h"
#include "vfs/vfs_user_cache.h"

#ifdef HAVE_WBCLIENT

#include <wbclient.h>
#include "smb_wbclient_status.h"
#include "smb_lsarpc_names.h"
#include "common/ratelimit.h"
#include <inttypes.h>
#include <string.h>
#include <pwd.h>
#include <grp.h>

SYMBOL_EXPORT int
smb_wbclient_available(void)
{
    wbcErr wbc_err;

    // Try pinging winbind to check availability
    wbc_err = wbcPing();

    return (wbc_err == WBC_ERR_SUCCESS) ? 1 : 0;
} // smb_wbclient_available

/* Bounded copy that always terminates.  Deliberately not strncpy: gcc's
 * -Wstringop-truncation fires on a constant-bounded strncpy whose source may
 * fill the destination, and this file is built with -Werror. */
static void
wbc_copy_string(
    char       *dst,
    size_t      dst_len,
    const char *src)
{
    size_t len = 0;

    if (!dst || dst_len == 0) {
        return;
    }

    if (src) {
        len = strnlen(src, dst_len - 1);
        memcpy(dst, src, len);
    }
    dst[len] = '\0';
} // wbc_copy_string

int
smb_wbclient_netbios_identity(
    char  *netbios_name,
    size_t netbios_name_len,
    char  *netbios_domain,
    size_t netbios_domain_len,
    char  *dns_domain,
    size_t dns_domain_len)
{
    wbcErr                      wbc_err;
    struct wbcInterfaceDetails *details = NULL;

    wbc_err = wbcInterfaceDetails(&details);
    if (wbc_err != WBC_ERR_SUCCESS || !details) {
        chimera_smb_error("wbcInterfaceDetails failed: %s",
                          wbcErrorString(wbc_err));
        return -1;
    }

    wbc_copy_string(netbios_name, netbios_name_len, details->netbios_name);
    wbc_copy_string(netbios_domain, netbios_domain_len, details->netbios_domain);
    wbc_copy_string(dns_domain, dns_domain_len, details->dns_domain);

    wbcFreeMemory(details);
    return 0;
} // smb_wbclient_netbios_identity

// Convert wbcDomainSid to string format
static int
wbc_sid_to_string(
    const struct wbcDomainSid *sid,
    char                      *buf,
    size_t                     buf_len)
{
    wbcErr wbc_err;
    char  *sid_str = NULL;

    wbc_err = wbcSidToString(sid, &sid_str);
    if (wbc_err != WBC_ERR_SUCCESS || !sid_str) {
        return -1;
    }

    wbc_copy_string(buf, buf_len, sid_str);
    wbcFreeMemory(sid_str);
    return 0;
} // wbc_sid_to_string

int
smb_wbclient_auth_ntlm(
    const char    *username,
    const char    *domain,
    const char    *workstation,
    const uint8_t *challenge,
    const uint8_t *lm_response,
    size_t         lm_response_len,
    const uint8_t *nt_response,
    size_t         nt_response_len,
    uint32_t      *uid,
    uint32_t      *gid,
    uint32_t      *ngids,
    uint32_t      *gids,
    char          *sid_out,
    char          *group_sid_out,
    uint8_t       *session_key)
{
    wbcErr                   wbc_err;
    struct wbcAuthUserParams params;
    struct wbcAuthUserInfo  *info  = NULL;
    struct wbcAuthErrorInfo *error = NULL;
    struct wbcDomainSid      user_sid;
    uint32_t                 unix_uid, unix_gid;
    struct wbcDomainSid     *groups_sids = NULL;
    uint32_t                 num_groups  = 0;
    uint32_t                 i;
    const uint8_t           *lm_data;
    uint32_t                 lm_len;

    memset(&params, 0, sizeof(params));

    params.level            = WBC_AUTH_USER_LEVEL_RESPONSE;
    params.account_name     = username;
    params.domain_name      = domain;
    params.workstation_name = workstation ? workstation : "UNKNOWN";

    /* Same MSV1_0 parameter control smbd passes for network logons; some
     * domain controllers reject requests without these bits. */
    params.parameter_control = WBC_MSV1_0_ALLOW_SERVER_TRUST_ACCOUNT |
        WBC_MSV1_0_ALLOW_WORKSTATION_TRUST_ACCOUNT;

    // Set up challenge/response authentication
    memcpy(params.password.response.challenge, challenge, 8);

    smb_wbclient_lm_response(lm_response, lm_response_len, &lm_data, &lm_len);

    params.password.response.lm_length = lm_len;
    params.password.response.lm_data   = (uint8_t *) lm_data;

    params.password.response.nt_length = nt_response_len;
    params.password.response.nt_data   = (uint8_t *) nt_response;

    wbc_err = wbcAuthenticateUserEx(&params, &info, &error);

    if (wbc_err != WBC_ERR_SUCCESS) {
        chimera_smb_error("wbcAuthenticateUserEx failed: %s",
                          error ? error->display_string : wbcErrorString(wbc_err));
        if (error) {
            wbcFreeMemory(error);
        }
        return -1;
    }

    // Get the user SID from info and convert to Unix UID
    user_sid = info->sids[0].sid;

    // Output the SID string if requested
    if (sid_out) {
        if (wbc_sid_to_string(&user_sid, sid_out, SMB_WBCLIENT_SID_MAX_LEN) < 0) {
            sid_out[0] = '\0';
        }
    }

    wbc_err = wbcSidToUid(&user_sid, &unix_uid);
    if (wbc_err != WBC_ERR_SUCCESS) {
        chimera_smb_error("wbcSidToUid failed: %s", wbcErrorString(wbc_err));
        wbcFreeMemory(info);
        return -1;
    }

    // Get primary group SID and convert to Unix GID.  The SID goes out with
    // the gid it mapped to, and only then: a SID beside a gid it does not
    // describe is worse than none.
    if (group_sid_out) {
        group_sid_out[0] = '\0';
    }
    if (info->num_sids > 1) {
        // The second SID is typically the primary group
        wbc_err = wbcSidToGid(&info->sids[1].sid, &unix_gid);
        if (wbc_err != WBC_ERR_SUCCESS) {
            // Fall back to the user's UID as GID
            unix_gid = unix_uid;
        } else if (group_sid_out &&
                   wbc_sid_to_string(&info->sids[1].sid, group_sid_out,
                                     SMB_WBCLIENT_SID_MAX_LEN) < 0) {
            group_sid_out[0] = '\0';
        }
    } else {
        unix_gid = unix_uid;
    }

    *uid = unix_uid;
    *gid = unix_gid;

    // Get supplementary groups
    wbc_err = wbcLookupUserSids(&user_sid, 0, &num_groups, &groups_sids);
    if (wbc_err == WBC_ERR_SUCCESS && num_groups > 0) {
        *ngids = 0;
        for (i = 0; i < num_groups && *ngids < SMB_WBCLIENT_MAX_GROUPS; i++) {
            uint32_t group_gid;
            wbc_err = wbcSidToGid(&groups_sids[i], &group_gid);
            if (wbc_err == WBC_ERR_SUCCESS) {
                gids[(*ngids)++] = group_gid;
            }
        }
        wbcFreeMemory(groups_sids);
    } else {
        *ngids = 0;
    }

    // Copy session key if requested
    if (session_key) {
        memcpy(session_key, info->user_session_key, 16);
    }

    chimera_smb_info("wbclient auth success: user=%s\\%s uid=%u gid=%u ngids=%u",
                     domain, username, *uid, *gid, *ngids);

    wbcFreeMemory(info);
    return 0;
} // smb_wbclient_auth_ntlm

int
smb_wbclient_map_principal(
    const char *principal,
    uint32_t   *uid,
    uint32_t   *gid,
    uint32_t   *ngids,
    uint32_t   *gids,
    char       *sid_out,
    char       *group_sid_out)
{
    wbcErr               wbc_err;
    struct wbcDomainSid  user_sid;
    struct wbcDomainSid  group_sid;
    enum wbcSidType      sid_type;
    char                *domain = NULL;
    char                *name   = NULL;
    char                 principal_copy[256];
    char                *at_sign;
    uint32_t             unix_uid, unix_gid;
    struct wbcDomainSid *groups_sids = NULL;
    uint32_t             num_groups  = 0;
    uint32_t             i;

    // Parse the principal name
    // Format can be "user@REALM" or "DOMAIN\user"
    wbc_copy_string(principal_copy, sizeof(principal_copy), principal);

    at_sign = strchr(principal_copy, '@');
    if (at_sign) {
        // user@REALM format
        *at_sign = '\0';
        name     = principal_copy;
        domain   = at_sign + 1;
    } else {
        char *backslash = strchr(principal_copy, '\\');
        if (backslash) {
            // DOMAIN\user format
            *backslash = '\0';
            domain     = principal_copy;
            name       = backslash + 1;
        } else {
            // Just a username - use default domain
            name   = principal_copy;
            domain = NULL;
        }
    }

    // Look up the user by name to get their SID
    wbc_err = wbcLookupName(domain ? domain : "", name, &user_sid, &sid_type);
    if (wbc_err != WBC_ERR_SUCCESS) {
        chimera_smb_debug("wbcLookupName failed for %s\\%s: %s",
                          domain ? domain : "", name, wbcErrorString(wbc_err));
        return -1;
    }

    if (sid_type != WBC_SID_NAME_USER) {
        chimera_smb_debug("wbcLookupName: %s\\%s is not a user (type %d)",
                          domain ? domain : "", name, sid_type);
        return -1;
    }

    // Output the SID string if requested
    if (sid_out) {
        if (wbc_sid_to_string(&user_sid, sid_out, SMB_WBCLIENT_SID_MAX_LEN) < 0) {
            sid_out[0] = '\0';
        }
    }

    // Convert SID to UID
    wbc_err = wbcSidToUid(&user_sid, &unix_uid);
    if (wbc_err != WBC_ERR_SUCCESS) {
        chimera_smb_error("wbcSidToUid failed: %s", wbcErrorString(wbc_err));
        return -1;
    }

    // Get primary GID
    wbc_err = wbcGetpwuid(unix_uid, NULL);
    if (wbc_err == WBC_ERR_SUCCESS) {
        // Try to get the primary group from passwd struct
        struct passwd *pwd = NULL;
        wbc_err = wbcGetpwuid(unix_uid, &pwd);
        if (wbc_err == WBC_ERR_SUCCESS && pwd) {
            unix_gid = pwd->pw_gid;
            wbcFreeMemory(pwd);
        } else {
            unix_gid = unix_uid;
        }
    } else {
        unix_gid = unix_uid;
    }

    *uid = unix_uid;
    *gid = unix_gid;

    // The primary group's SID, for the gid winbind just named; empty when
    // winbind maps that gid to none.
    if (group_sid_out) {
        group_sid_out[0] = '\0';
        if (wbcGidToSid(unix_gid, &group_sid) == WBC_ERR_SUCCESS &&
            wbc_sid_to_string(&group_sid, group_sid_out,
                              SMB_WBCLIENT_SID_MAX_LEN) < 0) {
            group_sid_out[0] = '\0';
        }
    }

    // Get supplementary groups
    wbc_err = wbcLookupUserSids(&user_sid, 0, &num_groups, &groups_sids);
    if (wbc_err == WBC_ERR_SUCCESS && num_groups > 0) {
        *ngids = 0;
        for (i = 0; i < num_groups && *ngids < SMB_WBCLIENT_MAX_GROUPS; i++) {
            uint32_t group_gid;
            wbc_err = wbcSidToGid(&groups_sids[i], &group_gid);
            if (wbc_err == WBC_ERR_SUCCESS) {
                gids[(*ngids)++] = group_gid;
            }
        }
        wbcFreeMemory(groups_sids);
    } else {
        *ngids = 0;
    }

    chimera_smb_info("wbclient mapped principal %s to uid=%u gid=%u ngids=%u",
                     principal, *uid, *gid, *ngids);

    return 0;
} // smb_wbclient_map_principal

/* Report a failed wbc call that leaves the identity service unavailable, at
 * error level -- at most every ten seconds, as such failures come in floods
 * -- in winbind's own words.  Every wbc call shares the one limiter: a report
 * names whichever call failed first in its interval. */
static void
wbc_report_outage(
    wbcErr      wbc_err,
    const char *call)
{
    static struct chimera_ratelimit rl;
    uint64_t                        held_back;

    if (chimera_ratelimit_allow(&rl, 10ULL * 1000000000ULL, &held_back)) {
        chimera_smb_error("winbind: %s failed: %s; treating the identity "
                          "service as unavailable (%" PRIu64 " more since the "
                          "last report)", call, wbcErrorString(wbc_err),
                          held_back);
    }
} // wbc_report_outage

/* Classify a wbc error for the identity resolver (smb_wbclient_status.h),
 * reporting an outage (wbc_report_outage). */
static enum chimera_vfs_identity_status
wbc_status(
    wbcErr      wbc_err,
    const char *call)
{
    enum chimera_vfs_identity_status st = smb_wbclient_err_to_status(wbc_err);

    if (st == CHIMERA_VFS_IDENTITY_UNAVAILABLE) {
        wbc_report_outage(wbc_err, call);
    }
    return st;
} // wbc_status

/* "<domain>\<name>" for an account winbind named, or "<name>" when it gave no
 * domain.  Returns 0, or -1 if that does not fit in `buf`: a truncated name
 * would name somebody else. */
static int
wbc_account_username(
    const char *domain,
    const char *name,
    char       *buf,
    size_t      buf_len)
{
    int n;

    if (!name || !name[0]) {
        return -1;
    }
    if (domain && domain[0]) {
        n = snprintf(buf, buf_len, "%s\\%s", domain, name);
    } else {
        n = snprintf(buf, buf_len, "%s", name);
    }
    return (n < 0 || (size_t) n >= buf_len) ? -1 : 0;
} // wbc_account_username

/* Non-zero if `type` names a group rather than a user. */
static int
wbc_sid_type_is_group(enum wbcSidType type)
{
    return type == WBC_SID_NAME_DOM_GRP ||
           type == WBC_SID_NAME_ALIAS ||
           type == WBC_SID_NAME_WKN_GRP;
} // wbc_sid_type_is_group

/* Non-zero if `type` says winbind knows no such account. */
static int
wbc_sid_type_is_absent(enum wbcSidType type)
{
    return type == WBC_SID_NAME_USE_NONE ||
           type == WBC_SID_NAME_DELETED ||
           type == WBC_SID_NAME_INVALID ||
           type == WBC_SID_NAME_UNKNOWN;
} // wbc_sid_type_is_absent

/* Non-zero if `sid` is an account of the domain `domain_sid`: the same
 * authority and sub-authorities, and one more for the account. */
static int
wbc_sid_in_domain(
    const struct wbcDomainSid *sid,
    const struct wbcDomainSid *domain_sid)
{
    int i;

    if (domain_sid->num_auths < 0 || domain_sid->num_auths >= WBC_MAXSUBAUTHS ||
        sid->num_auths != domain_sid->num_auths + 1 ||
        sid->sid_rev_num != domain_sid->sid_rev_num ||
        memcmp(sid->id_auth, domain_sid->id_auth, sizeof(sid->id_auth)) != 0) {
        return 0;
    }
    for (i = 0; i < domain_sid->num_auths; i++) {
        if (sid->sub_auths[i] != domain_sid->sub_auths[i]) {
            return 0;
        }
    }
    return 1;
} // wbc_sid_in_domain

/* Non-zero if `sid` is an account of the domain winbind knows as `name`. */
static int
wbc_sid_in_named_domain(
    const struct wbcDomainSid *sid,
    const char                *name)
{
    struct wbcDomainInfo *dinfo = NULL;
    int                   in    = 0;

    if (name && name[0] &&
        wbcDomainInfo(name, &dinfo) == WBC_ERR_SUCCESS && dinfo) {
        in = wbc_sid_in_domain(sid, &dinfo->sid);
    }
    if (dinfo) {
        wbcFreeMemory(dinfo);
    }
    return in;
} // wbc_sid_in_named_domain

/* Copy to `buf` the name of the domain winbind answers for itself that `sid`
 * is an account of: the one named by its netbios domain (the domain it is
 * joined to, or a domain controller's own), or the one named by its netbios
 * name (the host's own passdb, on a server that is not a domain controller).
 * Returns 0, or -1 for a trusted domain's SID, and when winbind names
 * neither. */
static int
wbc_sid_own_domain(
    const struct wbcDomainSid *sid,
    char                      *buf,
    size_t                     buf_len)
{
    struct wbcInterfaceDetails *details = NULL;
    const char                 *own     = NULL;

    if (wbcInterfaceDetails(&details) != WBC_ERR_SUCCESS || !details) {
        return -1;
    }
    if (wbc_sid_in_named_domain(sid, details->netbios_domain)) {
        own = details->netbios_domain;
    } else if (wbc_sid_in_named_domain(sid, details->netbios_name)) {
        own = details->netbios_name;
    }
    if (own) {
        wbc_copy_string(buf, buf_len, own);
    }
    wbcFreeMemory(details);
    return own ? 0 : -1;
} // wbc_sid_own_domain

/* What winbind answers for `sid`, a SID of the domain it answers for itself
 * named `domain`: the one it is joined to, or the host's own passdb.
 * Returns as wbc_resolve_sid.
 *
 * The SID is looked up in one wbcLookupSids call together with RID 513 of
 * its domain (Domain Users; "None" in a member server's own SAM).  Alone it
 * would not do: libwbclient's one-SID lookup fails alike for an account the
 * domain names none for and for a lookup that did not run
 * (smb_wbclient_status.h), and winbindd fails a many-SID lookup in which the
 * host's own passdb names none of the SIDs asked about in it.  With the
 * anchor named, the call fails only when the lookup did not run -- a
 * controller, or for an ldapsam passdb an LDAP server, that winbind cannot
 * reach -- which is UNAVAILABLE, never cached.  That holds only for the
 * Samba setup smb_wbclient_status.h lists, RID 513 named included.
 *
 * A SID the call answers with no account is NOT_FOUND only once wbcPingDc
 * still reaches the domain: with the joined domain's controller unreachable,
 * winbind answers its lookups from its cache, a cached "no such account"
 * included, but never its ping (Samba short-circuits the ping for the
 * passdb, an internal domain).  The ping can only turn a deletion into
 * UNAVAILABLE: whether the account exists is the lookup's answer, made in
 * one call, so an outage ending between two calls cannot read as a deletion
 * and be cached as one. */
static enum chimera_vfs_identity_status
wbc_resolve_own_sid(
    const struct wbcDomainSid *sid,
    const char                *domain,
    int                       *is_group,
    char                      *user,
    size_t                     user_len)
{
    struct wbcDomainSid              pair[2];
    struct wbcDomainInfo            *domains = NULL;
    struct wbcTranslatedName        *names   = NULL;
    struct wbcAuthErrorInfo         *error   = NULL;
    int unset    = 0;
    int ndomains = 0;
    int idx      = -1;
    enum chimera_vfs_identity_status st;
    wbcErr wbc_err;

    pair[0]                               = *sid;
    pair[1]                               = *sid;
    pair[1].sub_auths[sid->num_auths - 1] = 513;

    /* libwbclient leaves the domain count unset: the array ends at an entry
     * with no name. */
    wbc_err = wbcLookupSids(pair, 2, &domains, &unset, &names);
    if (wbc_err == WBC_ERR_SUCCESS) {
        while (domains && domains[ndomains].short_name) {
            ndomains++;
        }
        idx = names ? names[0].domain_index : -1;
        if (idx < 0 || idx >= ndomains) {
            wbc_err = WBC_ERR_INVALID_RESPONSE;
        }
    }

    if (wbc_err != WBC_ERR_SUCCESS) {
        wbc_report_outage(wbc_err, "wbcLookupSids");
        st = CHIMERA_VFS_IDENTITY_UNAVAILABLE;
    } else if (wbc_sid_type_is_absent(names[0].type)) {
        wbc_err = wbcPingDc(domain, &error);
        if (error) {
            wbcFreeMemory(error);
        }
        if (wbc_err != WBC_ERR_SUCCESS) {
            wbc_report_outage(wbc_err, "wbcPingDc");
            st = CHIMERA_VFS_IDENTITY_UNAVAILABLE;
        } else {
            st = CHIMERA_VFS_IDENTITY_NOT_FOUND;
        }
    } else if (wbc_sid_type_is_group(names[0].type)) {
        *is_group = 1;
        st        = CHIMERA_VFS_IDENTITY_OK;
    } else if (wbc_account_username(domains[idx].short_name, names[0].name,
                                    user, user_len) < 0) {
        st = CHIMERA_VFS_IDENTITY_NOT_FOUND;
    } else {
        st = CHIMERA_VFS_IDENTITY_OK;
    }

    if (domains) {
        wbcFreeMemory(domains);
    }
    if (names) {
        wbcFreeMemory(names);
    }
    return st;
} // wbc_resolve_own_sid

/* What winbind answers for `sid`, a SID of no domain it answers for itself: a
 * trusted domain's, BUILTIN's, a well-known one, or one of a domain it does
 * not know.  Returns as wbc_resolve_sid.
 *
 * The many-SID lookup is no help here: libwbclient fails it for a SID
 * winbindd files under no domain, and winbind's answer for a trusted
 * domain's SID comes from beyond the trust, so nothing it answers tells a
 * deleted account there from a controller nobody can reach.  The SID is
 * looked up alone.  When that fails while winbindd still answers, the SID is
 * answered from the uid, else the gid, the idmap maps it to -- a DENY naming
 * a live account keeps applying to it, where the idmap records which of the
 * two the SID is (smb_wbclient_status.h) -- and only one the idmap maps to
 * neither is not found. */
static enum chimera_vfs_identity_status
wbc_resolve_other_sid(
    const struct wbcDomainSid *sid,
    int                       *is_group,
    char                      *user,
    size_t                     user_len)
{
    char *domain = NULL, *name = NULL;
    enum wbcSidType                  type;
    enum chimera_vfs_identity_status st;
    uid_t uid;
    gid_t gid;
    wbcErr wbc_err;

    wbc_err = wbcLookupSid(sid, &domain, &name, &type);
    if (wbc_err == WBC_ERR_SUCCESS) {
        if (wbc_sid_type_is_absent(type)) {
            st = CHIMERA_VFS_IDENTITY_NOT_FOUND;
        } else if (wbc_sid_type_is_group(type)) {
            *is_group = 1;
            st        = CHIMERA_VFS_IDENTITY_OK;
        } else if (wbc_account_username(domain, name, user, user_len) < 0) {
            st = CHIMERA_VFS_IDENTITY_NOT_FOUND;
        } else {
            st = CHIMERA_VFS_IDENTITY_OK;
        }
        if (domain) {
            wbcFreeMemory(domain);
        }
        if (name) {
            wbcFreeMemory(name);
        }
        return st;
    }
    if (wbc_status(wbc_err, "wbcLookupSid") == CHIMERA_VFS_IDENTITY_UNAVAILABLE) {
        return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
    }

    wbc_err = wbcSidToUid(sid, &uid);
    if (wbc_err == WBC_ERR_SUCCESS) {
        return CHIMERA_VFS_IDENTITY_OK;
    }
    if (wbc_status(wbc_err, "wbcSidToUid") == CHIMERA_VFS_IDENTITY_UNAVAILABLE) {
        return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
    }
    wbc_err = wbcSidToGid(sid, &gid);
    if (wbc_err == WBC_ERR_SUCCESS) {
        *is_group = 1;
        return CHIMERA_VFS_IDENTITY_OK;
    }
    return wbc_status(wbc_err, "wbcSidToGid");
} // wbc_resolve_other_sid

/* What account `sid` is, as winbind can vouch for it now.  Returns OK with
 * `*is_group` set for a group, or clear for a user, with `user` holding
 * "<domain>\<name>" when winbind named the user and empty when the answer
 * comes from the uid the idmap maps the SID to; NOT_FOUND when winbind
 * answers that no such account exists, or, for a SID of no domain winbind
 * answers for itself, when it names none and the idmap maps the SID to
 * nothing; or UNAVAILABLE when it cannot say.  A SID counts as one of
 * winbind's own domains only while winbind can name them: when
 * wbcInterfaceDetails or wbcDomainInfo fails, every SID takes the other
 * path. */
static enum chimera_vfs_identity_status
wbc_resolve_sid(
    const struct wbcDomainSid *sid,
    int                       *is_group,
    char                      *user,
    size_t                     user_len)
{
    char domain[256];

    *is_group = 0;
    user[0]   = '\0';
    if (wbc_sid_own_domain(sid, domain, sizeof(domain)) == 0) {
        return wbc_resolve_own_sid(sid, domain, is_group, user, user_len);
    }
    return wbc_resolve_other_sid(sid, is_group, user, user_len);
} // wbc_resolve_sid

/* Name the user `user_sid` is, for a uid that has no passwd entry: the account
 * winbind names for the SID right now, or the SID itself when the answer comes
 * from the idmap (wbc_resolve_sid).  Returns OK with `buf` filled, NOT_FOUND
 * if winbind names no such user, or UNAVAILABLE. */
static enum chimera_vfs_identity_status
wbc_lookup_username(
    const struct wbcDomainSid *user_sid,
    char                      *buf,
    size_t                     buf_len)
{
    enum chimera_vfs_identity_status st;
    int is_group;

    st = wbc_resolve_sid(user_sid, &is_group, buf, buf_len);
    if (st != CHIMERA_VFS_IDENTITY_OK) {
        return st;
    }
    /* A group's SID, or one the idmap maps only to a gid, names no user. */
    if (is_group) {
        return CHIMERA_VFS_IDENTITY_NOT_FOUND;
    }
    if (!buf[0] && wbc_sid_to_string(user_sid, buf, buf_len) < 0) {
        return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
    }
    return CHIMERA_VFS_IDENTITY_OK;
} // wbc_lookup_username

/* Fill a chimera_vfs_user (uid/gid/groups/name + real SID) for a user SID.
 * Returns OK; NOT_FOUND if the SID does not map to a Unix user, or has no
 * passwd entry and winbind names no such user; or UNAVAILABLE if winbind
 * could not be asked.
 *
 * A user answer always carries a name.  The winbind passwd entry gives it,
 * with the primary gid.  A uid with no passwd entry keeps gid = uid and takes
 * `known_name` -- the name the caller already holds -- or, without one, the
 * account winbind names for the SID now: an extra lookup made only on this
 * path.  When winbind names none, the SID is no user to answer for, whatever
 * its idmap cache still maps it to, unless the answer comes from the idmap
 * (wbc_resolve_sid, for a SID of no domain winbind answers for itself); the
 * SID then names it. */
static enum chimera_vfs_identity_status
wbc_fill_user(
    const struct wbcDomainSid *user_sid,
    const char                *sidstr,
    const char                *known_name,
    struct chimera_vfs_user   *out)
{
    wbcErr wbc_err;
    uint32_t unix_uid;
    struct passwd                   *pwd         = NULL;
    struct wbcDomainSid             *groups_sids = NULL;
    uint32_t num_groups = 0;
    uint32_t i;
    enum chimera_vfs_identity_status st;

    wbc_err = wbcSidToUid(user_sid, &unix_uid);
    if (wbc_err != WBC_ERR_SUCCESS) {
        return wbc_status(wbc_err, "wbcSidToUid");
    }

    out->uid = unix_uid;
    if (sidstr) {
        wbc_copy_string(out->sid, sizeof(out->sid), sidstr);
    }

    /* Primary gid + name from the winbind passwd entry. */
    wbc_err = wbcGetpwuid(unix_uid, &pwd);
    if (wbc_err == WBC_ERR_SUCCESS && pwd) {
        out->gid = pwd->pw_gid;
        wbc_copy_string(out->username, sizeof(out->username), pwd->pw_name);
        wbcFreeMemory(pwd);
    } else if (wbc_err != WBC_ERR_SUCCESS &&
               smb_wbclient_err_to_status(wbc_err) ==
               CHIMERA_VFS_IDENTITY_UNAVAILABLE) {
        /* Winbind stopped answering: a gid = uid stand-in would be cached as
         * the user's for the full TTL. */
        return wbc_status(wbc_err, "wbcGetpwuid");
    } else {
        out->gid = unix_uid;
        if (known_name) {
            wbc_copy_string(out->username, sizeof(out->username), known_name);
        } else {
            st = wbc_lookup_username(user_sid, out->username,
                                     sizeof(out->username));
            if (st != CHIMERA_VFS_IDENTITY_OK) {
                return st;
            }
        }
    }
    out->username_len = (int) strlen(out->username);

    /* Supplementary groups. */
    out->ngids = 0;
    wbc_err    = wbcLookupUserSids(user_sid, 0, &num_groups, &groups_sids);
    if (wbc_err == WBC_ERR_SUCCESS && num_groups > 0) {
        for (i = 0; i < num_groups && out->ngids < CHIMERA_VFS_CRED_MAX_GIDS; i++) {
            uint32_t group_gid;
            if (wbcSidToGid(&groups_sids[i], &group_gid) == WBC_ERR_SUCCESS) {
                out->gids[out->ngids++] = group_gid;
            }
        }
        wbcFreeMemory(groups_sids);
    }

    return CHIMERA_VFS_IDENTITY_OK;
} // wbc_fill_user

/* Fill a chimera_vfs_group (gid/name + real SID) from a resolved group SID.
 * Returns OK, NOT_FOUND if the SID does not map to a Unix group, or
 * UNAVAILABLE if winbind could not be asked. */
static enum chimera_vfs_identity_status
wbc_fill_group(
    const struct wbcDomainSid *group_sid,
    const char                *sidstr,
    struct chimera_vfs_group  *out)
{
    wbcErr wbc_err;
    uint32_t unix_gid;
    struct group *grp = NULL;

    wbc_err = wbcSidToGid(group_sid, &unix_gid);
    if (wbc_err != WBC_ERR_SUCCESS) {
        return wbc_status(wbc_err, "wbcSidToGid");
    }

    out->gid = unix_gid;
    if (sidstr) {
        wbc_copy_string(out->sid, sizeof(out->sid), sidstr);
    }

    /* Name from the winbind group entry (best effort -- the gid<->SID mapping
     * is what callers need). */
    wbc_err = wbcGetgrgid(unix_gid, &grp);
    if (wbc_err == WBC_ERR_SUCCESS && grp) {
        wbc_copy_string(out->groupname, sizeof(out->groupname), grp->gr_name);
        out->groupname_len = (int) strlen(out->groupname);
        wbcFreeMemory(grp);
    }

    return CHIMERA_VFS_IDENTITY_OK;
} // wbc_fill_group

/* Fill `acct` with the account `sid` names: the SID string the caller already
 * holds, plus the domain, name and type winbind reports for it. */
static enum chimera_vfs_identity_status
wbc_fill_account(
    const struct wbcDomainSid           *sid,
    const char                          *sidstr,
    struct chimera_vfs_identity_account *acct)
{
    wbcErr wbc_err;
    enum wbcSidType sid_type;
    char *domain = NULL, *name = NULL;

    wbc_err = wbcLookupSid(sid, &domain, &name, &sid_type);
    if (wbc_err != WBC_ERR_SUCCESS) {
        return wbc_status(wbc_err, "wbcLookupSid");
    }
    if (wbc_sid_type_is_absent(sid_type)) {
        if (domain) {
            wbcFreeMemory(domain);
        }
        if (name) {
            wbcFreeMemory(name);
        }
        return CHIMERA_VFS_IDENTITY_NOT_FOUND;
    }

    wbc_copy_string(acct->sid, sizeof(acct->sid), sidstr);
    wbc_copy_string(acct->domain, sizeof(acct->domain), domain);
    wbc_copy_string(acct->name, sizeof(acct->name), name);
    acct->sid_type = (uint32_t) sid_type;

    if (domain) {
        wbcFreeMemory(domain);
    }
    if (name) {
        wbcFreeMemory(name);
    }
    return CHIMERA_VFS_IDENTITY_OK;
} // wbc_fill_account

enum chimera_vfs_identity_status
smb_wbclient_identity_handler(
    enum chimera_vfs_identity_key       key,
    uint32_t                            id,
    const char                         *name,
    struct chimera_vfs_identity_result *out,
    void                               *private_data)
{
    wbcErr wbc_err;
    struct wbcDomainSid              sid;
    enum wbcSidType                  sid_type;
    char sidbuf[SMB_WBCLIENT_SID_MAX_LEN];
    int is_group;
    char acct_domain[CHIMERA_VFS_IDENTITY_ACCOUNT_NAME_MAX];
    char acct_name[CHIMERA_VFS_IDENTITY_ACCOUNT_NAME_MAX];
    char acct_user[sizeof(out->user.username)];
    enum chimera_vfs_identity_status rc;

    (void) private_data;

    switch (key) {
        case CHIMERA_VFS_IDENTITY_BY_UID:
            wbc_err = wbcUidToSid(id, &sid);
            if (wbc_err != WBC_ERR_SUCCESS) {
                return wbc_status(wbc_err, "wbcUidToSid");
            }
            /* Winbind named a SID: failing to format it here is ours, not
             * an answer that the identity has none. */
            if (wbc_sid_to_string(&sid, sidbuf, sizeof(sidbuf)) < 0) {
                return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
            }
            /* The SID and the passwd entry are trusted here even when
             * winbind answers them from its caches alone, on purpose: while
             * winbind still keeps a deleted user's passwd entry (its
             * netsamlogon cache does not expire), the user's files keep
             * showing its SID as their owner, as on NTFS.  The record this
             * caches also answers BY_SID for that SID until it expires; it
             * maps the SID to a uid nobody holds any more. */
            return wbc_fill_user(&sid, sidbuf, NULL, &out->user);

        case CHIMERA_VFS_IDENTITY_BY_GID:
            wbc_err = wbcGidToSid(id, &sid);
            if (wbc_err != WBC_ERR_SUCCESS) {
                return wbc_status(wbc_err, "wbcGidToSid");
            }
            if (wbc_sid_to_string(&sid, sidbuf, sizeof(sidbuf)) < 0) {
                return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
            }
            out->is_group = 1;
            return wbc_fill_group(&sid, sidbuf, &out->group);

        case CHIMERA_VFS_IDENTITY_BY_SID:
            if (!name) {
                return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
            }
            wbc_err = wbcStringToSid(name, &sid);
            if (wbc_err != WBC_ERR_SUCCESS) {
                return wbc_status(wbc_err, "wbcStringToSid");
            }
            /* A SID is ambiguous.  Ask winbind what it names before choosing
             * the fill: a group SID put through the user-shaped fill fails at
             * wbcSidToUid, which is why domain-group ACEs used to be dropped.
             *
             * The lookup is also the only one of winbind's answers that
             * reflects the account database.  For a deleted account
             * wbcSidToUid keeps answering from the idmap cache (seven days by
             * default) and wbcGetpwuid from the netsamlogon cache (no
             * expiry), so a SID winbind cannot name is not resolved from them
             * where winbind can vouch that the account is gone: it is not
             * found, and the resolver caches that, rather than re-caching the
             * old uid and name each time an ACL naming it is read.  Where it
             * cannot (wbc_resolve_sid), the SID is answered from the uid or
             * gid the idmap maps it to and, without a passwd entry, named by
             * itself; a lookup that did not run is UNAVAILABLE. */
            rc = wbc_resolve_sid(&sid, &is_group, acct_user, sizeof(acct_user));
            if (rc != CHIMERA_VFS_IDENTITY_OK) {
                return rc;
            }
            if (is_group) {
                out->is_group = 1;
                return wbc_fill_group(&sid, name, &out->group);
            }
            return wbc_fill_user(&sid, name, acct_user[0] ? acct_user : name,
                                 &out->user);

        case CHIMERA_VFS_IDENTITY_BY_NAME:
            if (!name) {
                return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
            }
            wbc_err = wbcLookupName("", name, &sid, &sid_type);
            if (wbc_err != WBC_ERR_SUCCESS) {
                return wbc_status(wbc_err, "wbcLookupName");
            }
            if (wbc_sid_to_string(&sid, sidbuf, sizeof(sidbuf)) < 0) {
                return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
            }
            if (wbc_sid_type_is_group(sid_type)) {
                out->is_group = 1;
                rc            = wbc_fill_group(&sid, sidbuf,
                                               &out->group);
                if (rc == CHIMERA_VFS_IDENTITY_OK && !out->group.groupname[0]) {
                    wbc_copy_string(out->group.groupname,
                                    sizeof(out->group.groupname), name);
                    out->group.groupname_len = (int) strlen(out->group.groupname);
                }
                return rc;
            }
            if (sid_type != WBC_SID_NAME_USER) {
                return CHIMERA_VFS_IDENTITY_NOT_FOUND;
            }
            /* Winbind has just resolved the caller's name: it names the user
             * when there is no passwd entry. */
            return wbc_fill_user(&sid, sidbuf, name, &out->user);

        case CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT:
            if (!name) {
                return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
            }
            wbc_err = wbcStringToSid(name, &sid);
            if (wbc_err != WBC_ERR_SUCCESS) {
                return wbc_status(wbc_err, "wbcStringToSid");
            }
            return wbc_fill_account(&sid, name, &out->account);

        case CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT:
            if (!name) {
                return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
            }
            /* A part that does not fit names no account winbind could hold. */
            if (chimera_smb_lsa_split_name(name, acct_domain,
                                           sizeof(acct_domain), acct_name,
                                           sizeof(acct_name)) < 0) {
                return CHIMERA_VFS_IDENTITY_NOT_FOUND;
            }
            wbc_err = wbcLookupName(acct_domain, acct_name, &sid, &sid_type);
            if (wbc_err != WBC_ERR_SUCCESS) {
                return wbc_status(wbc_err, "wbcLookupName");
            }
            if (wbc_sid_type_is_absent(sid_type)) {
                return CHIMERA_VFS_IDENTITY_NOT_FOUND;
            }
            if (wbc_sid_to_string(&sid, sidbuf, sizeof(sidbuf)) < 0) {
                return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
            }
            /* The canonical domain and name come from the SID, not the input.
             * Winbind has just named this SID for the name, so an answer that
             * it knows no such SID does not say the name is unknown: the
             * lookup did not finish (a domain controller that stopped
             * answering in between reads this way), and must not be cached
             * as an answer. */
            rc = wbc_fill_account(&sid, sidbuf, &out->account);
            return rc == CHIMERA_VFS_IDENTITY_NOT_FOUND ?
                   CHIMERA_VFS_IDENTITY_UNAVAILABLE : rc;

        default:
            return CHIMERA_VFS_IDENTITY_PASS;
    } // switch
} // smb_wbclient_identity_handler

int
smb_wbclient_auth_password(
    const char *username,
    const char *domain,
    const char *password,
    uint32_t   *uid,
    uint32_t   *gid,
    uint32_t   *ngids,
    uint32_t   *gids,
    char       *sid_out)
{
    wbcErr                   wbc_err;
    struct wbcAuthUserParams params;
    struct wbcAuthUserInfo  *info  = NULL;
    struct wbcAuthErrorInfo *error = NULL;
    struct wbcDomainSid      user_sid;
    uint32_t                 unix_uid, unix_gid;
    struct wbcDomainSid     *groups_sids = NULL;
    uint32_t                 num_groups  = 0;
    uint32_t                 i;

    memset(&params, 0, sizeof(params));

    params.level              = WBC_AUTH_USER_LEVEL_PLAIN;
    params.account_name       = username;
    params.domain_name        = domain ? domain : "";
    params.password.plaintext = password;

    wbc_err = wbcAuthenticateUserEx(&params, &info, &error);

    if (wbc_err != WBC_ERR_SUCCESS) {
        chimera_smb_error("wbcAuthenticateUserEx (plain) failed: %s",
                          error ? error->display_string : wbcErrorString(
                              wbc_err));
        if (error) {
            wbcFreeMemory(error);
        }
        return -1;
    }

    user_sid = info->sids[0].sid;

    if (sid_out) {
        if (wbc_sid_to_string(&user_sid, sid_out,
                              SMB_WBCLIENT_SID_MAX_LEN) < 0) {
            sid_out[0] = '\0';
        }
    }

    wbc_err = wbcSidToUid(&user_sid, &unix_uid);
    if (wbc_err != WBC_ERR_SUCCESS) {
        chimera_smb_error("wbcSidToUid failed: %s", wbcErrorString(wbc_err));
        wbcFreeMemory(info);
        return -1;
    }

    if (info->num_sids > 1) {
        wbc_err = wbcSidToGid(&info->sids[1].sid, &unix_gid);
        if (wbc_err != WBC_ERR_SUCCESS) {
            unix_gid = unix_uid;
        }
    } else {
        unix_gid = unix_uid;
    }

    *uid = unix_uid;
    *gid = unix_gid;

    wbc_err = wbcLookupUserSids(&user_sid, 0, &num_groups, &groups_sids);
    if (wbc_err == WBC_ERR_SUCCESS && num_groups > 0) {
        *ngids = 0;
        for (i = 0; i < num_groups && *ngids < SMB_WBCLIENT_MAX_GROUPS; i++) {
            uint32_t group_gid;
            wbc_err = wbcSidToGid(&groups_sids[i], &group_gid);
            if (wbc_err == WBC_ERR_SUCCESS) {
                gids[(*ngids)++] = group_gid;
            }
        }
        wbcFreeMemory(groups_sids);
    } else {
        *ngids = 0;
    }

    chimera_smb_info(
        "wbclient plain auth success: user=%s\\%s uid=%u gid=%u ngids=%u",
        domain ? domain : "", username, *uid, *gid, *ngids);

    wbcFreeMemory(info);
    return 0;
} // smb_wbclient_auth_password

#else // HAVE_WBCLIENT

// Stub implementations when libwbclient is not available

SYMBOL_EXPORT int
smb_wbclient_available(void)
{
    return 0;
} // smb_wbclient_available

int
smb_wbclient_netbios_identity(
    char  *netbios_name,
    size_t netbios_name_len,
    char  *netbios_domain,
    size_t netbios_domain_len,
    char  *dns_domain,
    size_t dns_domain_len)
{
    (void) netbios_name;
    (void) netbios_name_len;
    (void) netbios_domain;
    (void) netbios_domain_len;
    (void) dns_domain;
    (void) dns_domain_len;

    return -1;
} // smb_wbclient_netbios_identity

int
smb_wbclient_auth_ntlm(
    const char    *username,
    const char    *domain,
    const char    *workstation,
    const uint8_t *challenge,
    const uint8_t *lm_response,
    size_t         lm_response_len,
    const uint8_t *nt_response,
    size_t         nt_response_len,
    uint32_t      *uid,
    uint32_t      *gid,
    uint32_t      *ngids,
    uint32_t      *gids,
    char          *sid_out,
    char          *group_sid_out,
    uint8_t       *session_key)
{
    (void) username;
    (void) domain;
    (void) workstation;
    (void) challenge;
    (void) lm_response;
    (void) lm_response_len;
    (void) nt_response;
    (void) nt_response_len;
    (void) uid;
    (void) gid;
    (void) ngids;
    (void) gids;
    (void) sid_out;
    (void) group_sid_out;
    (void) session_key;

    return -1;
} // smb_wbclient_auth_ntlm

int
smb_wbclient_map_principal(
    const char *principal,
    uint32_t   *uid,
    uint32_t   *gid,
    uint32_t   *ngids,
    uint32_t   *gids,
    char       *sid_out,
    char       *group_sid_out)
{
    (void) principal;
    (void) uid;
    (void) gid;
    (void) ngids;
    (void) gids;
    (void) sid_out;
    (void) group_sid_out;

    return -1;
} // smb_wbclient_map_principal

enum chimera_vfs_identity_status
smb_wbclient_identity_handler(
    enum chimera_vfs_identity_key       key,
    uint32_t                            id,
    const char                         *name,
    struct chimera_vfs_identity_result *out,
    void                               *private_data)
{
    (void) key;
    (void) id;
    (void) name;
    (void) out;
    (void) private_data;

    return CHIMERA_VFS_IDENTITY_PASS;
} // smb_wbclient_identity_handler

int
smb_wbclient_auth_password(
    const char *username,
    const char *domain,
    const char *password,
    uint32_t   *uid,
    uint32_t   *gid,
    uint32_t   *ngids,
    uint32_t   *gids,
    char       *sid_out)
{
    (void) username;
    (void) domain;
    (void) password;
    (void) uid;
    (void) gid;
    (void) ngids;
    (void) gids;
    (void) sid_out;

    return -1;
} // smb_wbclient_auth_password

#endif // HAVE_WBCLIENT
