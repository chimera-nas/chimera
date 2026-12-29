// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * LSARPC (MS-LSAD / MS-LSAT) on libdcerpc: policy handles, the server's domain
 * information, and SID <-> name translation for the ACL editor and friends.
 *
 * What a SID or a name is called is decided on the other side of the seam
 * (chimera_smb_rpc_host_lsa_lookup_*).  When that needs an answer from winbind
 * the lookup stubs leave their call pending, and are run again with it.
 */

#include <stdio.h>
#include <string.h>

#include <dcerpc/lsa.h>

#include "smb_rpc_service.h"

/* Referenced-domain list a lookup builds; one entry per distinct domain SID. */
struct lsa_refdoms {
    struct lsa_LSAPR_TRUST_INFORMATION *dom;
    uint32_t                            count;
    uint32_t                            max;
};

/* What one name or SID resolved to. */
struct lsa_xlat {
    enum lsa_SID_NAME_USE type;
    RPC_SID     sid;                 /* the account's full SID */
    const char *name;                /* the account's name (without domain) */
    int32_t     domain;              /* index into the referenced domains, or -1 */
};

static int
chimera_smb_lsarpc_refdoms_init(
    struct dcerpc_pdu  *pdu,
    struct lsa_refdoms *rd,
    uint32_t            max)
{
    rd->count = 0;
    rd->max   = max ? max : 1;
    rd->dom   = dcerpc_alloc_data(pdu, rd->max * sizeof(*rd->dom));
    return rd->dom ? 0 : -1;
} /* chimera_smb_lsarpc_refdoms_init */

/* Index of the domain `sid` named `name` in the referenced list, adding it if
 * new; -1 when out of memory. */
static int32_t
chimera_smb_lsarpc_refdom(
    struct dcerpc_pdu  *pdu,
    struct lsa_refdoms *rd,
    const RPC_SID      *sid,
    const char         *name)
{
    uint32_t i;

    for (i = 0; i < rd->count; i++) {
        if (chimera_smb_rpc_sid_equal(rd->dom[i].Sid, sid)) {
            return (int32_t) i;
        }
    }

    /* One domain per name or SID at most, which is what max is. */
    if (rd->count == rd->max) {
        return -1;
    }

    rd->dom[i].Sid  = chimera_smb_rpc_sid_dup(pdu, sid);
    rd->dom[i].Name = chimera_smb_rpc_strdup(pdu, name);

    if (!rd->dom[i].Sid || !rd->dom[i].Name) {
        return -1;
    }

    return (int32_t) rd->count++;
} /* chimera_smb_lsarpc_refdom */

/* Fill x from an account whose SID is x->sid.  Its domain (the SID without the
 * RID, or the SID itself for a domain) is entered in the referenced list.
 * Returns 0, or -1 when out of memory. */
static int
chimera_smb_lsarpc_set_xlat(
    struct dcerpc_pdu                    *pdu,
    const struct chimera_smb_rpc_account *acct,
    struct lsa_refdoms                   *rd,
    struct lsa_xlat                      *x)
{
    RPC_SID dom = x->sid;

    x->type = (enum lsa_SID_NAME_USE) acct->type;

    if (x->type != LSA_SidTypeDomain && dom.SubAuthorityCount > 0) {
        dom.SubAuthorityCount--;
    }

    x->domain = chimera_smb_lsarpc_refdom(pdu, rd, &dom, acct->domain);
    x->name   = chimera_smb_rpc_strdup(pdu, acct->name);

    return x->domain < 0 || !x->name ? -1 : 0;
} /* chimera_smb_lsarpc_set_xlat */

/* The server's own account domain, by the name its accounts are looked up
 * under. */
static void
chimera_smb_lsarpc_own_domain(
    const struct chimera_smb_rpc_host *host,
    struct chimera_smb_rpc_account    *acct)
{
    const char *name = chimera_smb_rpc_host_workgroup(host);

    acct->type = LSA_SidTypeDomain;
    snprintf(acct->name, sizeof(acct->name), "%s", name);
    snprintf(acct->domain, sizeof(acct->domain), "%s", name);
} /* chimera_smb_lsarpc_own_domain */

/*
 * Resolve `count` names; fills xlat[] and the referenced domains, and sets
 * *mapped to the number mapped.  Returns 0, or what the stub must return:
 * a fault, or DCERPC_SERVER_STUB_PENDING.
 */
static int
chimera_smb_lsarpc_lookup_names(
    struct dcerpc_pdu            *pdu,
    struct chimera_smb_rpc_state *state,
    char                        **names,
    uint32_t                      count,
    struct lsa_xlat              *xlat,
    struct lsa_refdoms           *rd,
    uint32_t                     *mapped)
{
    struct dcerpc_server_call     *call = dcerpc_pdu_server_call(pdu);
    struct chimera_smb_rpc_account acct;
    uint32_t                       i;
    int                            rc = 0;

    *mapped = 0;
    chimera_smb_rpc_host_lsa_begin(state->host, call);

    for (i = 0; i < count && !rc; i++) {
        const char      *name = names ? names[i] : NULL;
        struct lsa_xlat *x    = &xlat[i];

        memset(x, 0, sizeof(*x));
        x->type   = LSA_SidTypeUnknown;
        x->domain = -1;

        /* An empty name is the server's own (account) domain. */
        if (!name || !name[0] ||
            chimera_smb_rpc_strcasecmp(name, chimera_smb_rpc_host_identity(state->host)) == 0) {
            chimera_smb_lsarpc_own_domain(state->host, &acct);
            chimera_smb_rpc_account_sid(&x->sid, state->host);
        } else if (chimera_smb_rpc_host_lsa_lookup_name(state->host, name, &acct) != 0 ||
                   chimera_smb_rpc_string_to_sid(acct.sid, &x->sid) != 0 ||
                   x->sid.SubAuthorityCount == 0) {
            continue;
        }

        if (chimera_smb_lsarpc_set_xlat(pdu, &acct, rd, x) != 0) {
            rc = DCERPC_FAULT_REMOTE_NO_MEMORY;
        }
        (*mapped)++;
    }

    if (chimera_smb_rpc_host_lsa_end(state->host, call, rc != 0)) {
        return DCERPC_SERVER_STUB_PENDING;
    }

    return rc;
} /* chimera_smb_lsarpc_lookup_names */

/* The same for SIDs. */
static int
chimera_smb_lsarpc_lookup_sids(
    struct dcerpc_pdu                      *pdu,
    struct chimera_smb_rpc_state           *state,
    const struct lsa_LSAPR_SID_ENUM_BUFFER *sids,
    struct lsa_xlat                        *xlat,
    struct lsa_refdoms                     *rd,
    uint32_t                               *mapped)
{
    struct dcerpc_server_call     *call = dcerpc_pdu_server_call(pdu);
    struct chimera_smb_rpc_account acct;
    RPC_SID                        own;
    char                           sidstr[256];
    uint32_t                       i;
    int                            rc = 0, found;

    *mapped = 0;
    chimera_smb_rpc_account_sid(&own, state->host);
    chimera_smb_rpc_host_lsa_begin(state->host, call);

    for (i = 0; i < sids->Entries && !rc; i++) {
        RPC_SID         *sid = sids->SidInfo ? sids->SidInfo[i] : NULL;
        struct lsa_xlat *x   = &xlat[i];

        memset(x, 0, sizeof(*x));
        x->type   = LSA_SidTypeUnknown;
        x->domain = -1;
        x->name   = "";

        if (!sid) {
            continue;
        }

        /* The longest SID, with MAXSUBAUTH sub-authorities, fits. */
        x->sid = *sid;
        chimera_smb_rpc_sid_to_string(sid, sidstr, sizeof(sidstr));

        if (chimera_smb_rpc_sid_equal(sid, &own)) {
            chimera_smb_lsarpc_own_domain(state->host, &acct);
            found = 1;
        } else {
            found = chimera_smb_rpc_host_lsa_lookup_sid(state->host, sidstr, &acct) == 0;
        }

        if (found) {
            if (chimera_smb_lsarpc_set_xlat(pdu, &acct, rd, x) != 0) {
                rc = DCERPC_FAULT_REMOTE_NO_MEMORY;
            }
            (*mapped)++;
            continue;
        }

        /* MS-LSAT: an untranslated SID comes back as its string form. */
        x->name = chimera_smb_rpc_strdup(pdu, sidstr);

        if (!x->name) {
            rc = DCERPC_FAULT_REMOTE_NO_MEMORY;
        }
    }

    if (chimera_smb_rpc_host_lsa_end(state->host, call, rc != 0)) {
        return DCERPC_SERVER_STUB_PENDING;
    }

    return rc;
} /* chimera_smb_lsarpc_lookup_sids */

static uint32_t
chimera_smb_lsarpc_map_status(
    uint32_t mapped,
    uint32_t count)
{
    if (count == 0 || mapped == count) {
        return CHIMERA_SMB_RPC_STATUS_OK;
    }

    return mapped ? CHIMERA_SMB_RPC_STATUS_SOME_NOT_MAPPED :
           CHIMERA_SMB_RPC_STATUS_NONE_MAPPED;
} /* chimera_smb_lsarpc_map_status */

static void
chimera_smb_lsarpc_set_refdoms(
    struct lsa_LSAPR_REFERENCED_DOMAIN_LIST *list,
    const struct lsa_refdoms                *rd)
{
    list->Entries    = rd->count;
    list->Domains    = rd->count ? rd->dom : NULL;
    list->MaxEntries = rd->count;
} /* chimera_smb_lsarpc_set_refdoms */

/* ---- policy handles ---- */

static int
chimera_smb_lsarpc_open_policy_handle(
    struct dcerpc_pdu            *pdu,
    struct dcerpc_context_handle *handle,
    uint32_t                     *status)
{
    struct chimera_smb_rpc_state *state = chimera_smb_rpc_state_of_pdu(pdu);

    if (chimera_smb_rpc_ctx_open(state, CHIMERA_SMB_RPC_HANDLE_LSA_POLICY, handle)) {
        memset(handle, 0, sizeof(*handle));
        *status = CHIMERA_SMB_RPC_STATUS_INSUFFICIENT_RESOURCES;
    } else {
        *status = CHIMERA_SMB_RPC_STATUS_OK;
    }

    return 0;
} /* chimera_smb_lsarpc_open_policy_handle */

static int
chimera_smb_lsarpc_policy_valid(
    struct dcerpc_pdu                  *pdu,
    const struct dcerpc_context_handle *handle)
{
    return chimera_smb_rpc_ctx_valid(chimera_smb_rpc_state_of_pdu(pdu),
                                     CHIMERA_SMB_RPC_HANDLE_LSA_POLICY, handle);
} /* chimera_smb_lsarpc_policy_valid */

/* LsarClose (opnum 0). */
static int
chimera_smb_lsarpc_close(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_Close_req *req = reqv;
    struct lsa_Close_rep *rep = repv;

    (void) dce;

    if (!chimera_smb_rpc_ctx_close(chimera_smb_rpc_state_of_pdu(pdu),
                                   CHIMERA_SMB_RPC_HANDLE_LSA_POLICY,
                                   &req->PolicyHandle)) {
        return DCERPC_FAULT_CONTEXT_MISMATCH;
    }

    /* The reply handle stays zeroed: a closed handle. */
    rep->status = CHIMERA_SMB_RPC_STATUS_OK;
    return 0;
} /* chimera_smb_lsarpc_close */

/* LsarOpenPolicy (opnum 6). */
static int
chimera_smb_lsarpc_open_policy(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_OpenPolicy_rep *rep = repv;

    (void) dce;
    (void) reqv;

    return chimera_smb_lsarpc_open_policy_handle(pdu, &rep->PolicyHandle, &rep->status);
} /* chimera_smb_lsarpc_open_policy */

/* LsarOpenPolicy2 (opnum 44). */
static int
chimera_smb_lsarpc_open_policy2(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_OpenPolicy2_rep *rep = repv;

    (void) dce;
    (void) reqv;

    return chimera_smb_lsarpc_open_policy_handle(pdu, &rep->PolicyHandle, &rep->status);
} /* chimera_smb_lsarpc_open_policy2 */

/* LsarQueryInformationPolicy / LsarQueryInformationPolicy2 (opnums 7 / 46). */
static int
chimera_smb_lsarpc_query_info(
    struct dcerpc_pdu                   *pdu,
    const struct dcerpc_context_handle  *handle,
    enum lsa_POLICY_INFORMATION_CLASS    level,
    union lsa_LSAPR_POLICY_INFORMATION **info,
    uint32_t                            *status)
{
    const struct chimera_smb_rpc_host  *host      = chimera_smb_rpc_state_of_pdu(pdu)->host;
    const char                         *workgroup = chimera_smb_rpc_host_workgroup(host);
    const char                         *identity  = chimera_smb_rpc_host_identity(host);
    union lsa_LSAPR_POLICY_INFORMATION *pi;
    RPC_SID                             sid;
    char                               *name;

    if (!chimera_smb_lsarpc_policy_valid(pdu, handle)) {
        return DCERPC_FAULT_CONTEXT_MISMATCH;
    }

    pi = dcerpc_alloc_data(pdu, sizeof(*pi));

    if (!pi) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    chimera_smb_rpc_account_sid(&sid, host);

    switch (level) {
        case LSA_PolicyPrimaryDomainInformation:
            /* The workgroup the server is in, with the machine SID. */
            name                             = chimera_smb_rpc_strdup(pdu, workgroup);
            pi->PolicyPrimaryDomainInfo.Name = name;
            pi->PolicyPrimaryDomainInfo.Sid  = chimera_smb_rpc_sid_dup(pdu, &sid);
            if (!name || !pi->PolicyPrimaryDomainInfo.Sid) {
                return DCERPC_FAULT_REMOTE_NO_MEMORY;
            }
            break;
        case LSA_PolicyAccountDomainInformation:
        case LSA_PolicyLocalAccountDomainInformation:
            /* The account domain is the server's own: the name SAMR reports. */
            name                                   = chimera_smb_rpc_strdup(pdu, identity);
            pi->PolicyAccountDomainInfo.DomainName = name;
            pi->PolicyAccountDomainInfo.DomainSid  = chimera_smb_rpc_sid_dup(pdu, &sid);
            if (!name || !pi->PolicyAccountDomainInfo.DomainSid) {
                return DCERPC_FAULT_REMOTE_NO_MEMORY;
            }
            break;
        case LSA_PolicyDnsDomainInformation:
        case LSA_PolicyDnsDomainInformationInt:
            /* The workgroup, no DNS names, no SID. */
            name                                  = chimera_smb_rpc_strdup(pdu, workgroup);
            pi->PolicyDnsDomainInfo.Name          = name;
            pi->PolicyDnsDomainInfo.DnsDomainName = "";
            pi->PolicyDnsDomainInfo.DnsForestName = "";
            if (!name) {
                return DCERPC_FAULT_REMOTE_NO_MEMORY;
            }
            break;
        case LSA_PolicyLsaServerRoleInformation:
            pi->PolicyServerRoleInfo.LsaServerRole = LSA_PolicyServerRolePrimary;
            break;
        default:
            *info   = NULL;
            *status = CHIMERA_SMB_RPC_STATUS_INVALID_PARAMETER;
            return 0;
    } /* switch */

    *info   = pi;
    *status = CHIMERA_SMB_RPC_STATUS_OK;
    return 0;
} /* chimera_smb_lsarpc_query_info */

static int
chimera_smb_lsarpc_query_info_policy(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_QueryInformationPolicy_req *req = reqv;
    struct lsa_QueryInformationPolicy_rep *rep = repv;

    (void) dce;

    return chimera_smb_lsarpc_query_info(pdu, &req->PolicyHandle, req->InformationClass,
                                         &rep->PolicyInformation, &rep->status);
} /* chimera_smb_lsarpc_query_info_policy */

static int
chimera_smb_lsarpc_query_info_policy2(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_QueryInformationPolicy2_req *req = reqv;
    struct lsa_QueryInformationPolicy2_rep *rep = repv;

    (void) dce;

    return chimera_smb_lsarpc_query_info(pdu, &req->PolicyHandle, req->InformationClass,
                                         &rep->PolicyInformation, &rep->status);
} /* chimera_smb_lsarpc_query_info_policy2 */

/* LsarEnumerateTrustedDomains (opnum 13): a standalone server trusts nobody. */
static int
chimera_smb_lsarpc_enum_trusted_domains(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_EnumerateTrustedDomains_req *req = reqv;
    struct lsa_EnumerateTrustedDomains_rep *rep = repv;

    (void) dce;

    if (!chimera_smb_lsarpc_policy_valid(pdu, &req->PolicyHandle)) {
        return DCERPC_FAULT_CONTEXT_MISMATCH;
    }

    rep->status = CHIMERA_SMB_RPC_STATUS_NO_MORE_ENTRIES;
    return 0;
} /* chimera_smb_lsarpc_enum_trusted_domains */

/* LsarGetUserName (opnum 45): the account the caller is authenticated as. */
static int
chimera_smb_lsarpc_get_user_name(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_GetUserName_req   *req   = reqv;
    struct lsa_GetUserName_rep   *rep   = repv;
    struct chimera_smb_rpc_state *state = chimera_smb_rpc_state_of_pdu(pdu);
    uint32_t                      uid   = chimera_smb_rpc_host_uid(state->host);
    char                          user[256];

    (void) dce;

    if (chimera_smb_rpc_host_uid_name(state->host, uid, user, sizeof(user)) != 0) {
        snprintf(user, sizeof(user), "%u", uid);
    }

    rep->UserName.Name = dcerpc_alloc_data(pdu, sizeof(char *));

    if (!rep->UserName.Name) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    *rep->UserName.Name = chimera_smb_rpc_strdup(pdu, user);

    if (!*rep->UserName.Name) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    if (req->DomainName) {
        rep->DomainName = dcerpc_alloc_data(pdu, sizeof(*rep->DomainName));

        if (!rep->DomainName) {
            return DCERPC_FAULT_REMOTE_NO_MEMORY;
        }

        rep->DomainName->Name = dcerpc_alloc_data(pdu, sizeof(char *));

        if (!rep->DomainName->Name) {
            return DCERPC_FAULT_REMOTE_NO_MEMORY;
        }

        *rep->DomainName->Name = chimera_smb_rpc_strdup(
            pdu, chimera_smb_rpc_host_identity(state->host));

        if (!*rep->DomainName->Name) {
            return DCERPC_FAULT_REMOTE_NO_MEMORY;
        }
    }

    rep->status = CHIMERA_SMB_RPC_STATUS_OK;
    return 0;
} /* chimera_smb_lsarpc_get_user_name */

/* LsarLookupNames (opnum 14). */
static int
chimera_smb_lsarpc_lookup_names_v1(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_LookupNames_req   *req   = reqv;
    struct lsa_LookupNames_rep   *rep   = repv;
    struct chimera_smb_rpc_state *state = chimera_smb_rpc_state_of_pdu(pdu);
    struct lsa_xlat              *xlat;
    struct lsa_refdoms            rd;
    uint32_t                      i, n = req->Count, mapped;
    int                           rc;

    (void) dce;

    if (!chimera_smb_lsarpc_policy_valid(pdu, &req->PolicyHandle)) {
        return DCERPC_FAULT_CONTEXT_MISMATCH;
    }

    xlat                     = dcerpc_alloc_data(pdu, (n ? n : 1) * sizeof(*xlat));
    rep->TranslatedSids.Sids = dcerpc_alloc_data(pdu, (n ? n : 1) *
                                                 sizeof(*rep->TranslatedSids.Sids));

    if (!xlat || !rep->TranslatedSids.Sids || chimera_smb_lsarpc_refdoms_init(pdu, &rd, n)) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    rc = chimera_smb_lsarpc_lookup_names(pdu, state, req->Names, n, xlat, &rd, &mapped);

    if (rc) {
        return rc;
    }

    for (i = 0; i < n; i++) {
        rep->TranslatedSids.Sids[i].Use         = xlat[i].type;
        rep->TranslatedSids.Sids[i].DomainIndex = xlat[i].domain;
        if (xlat[i].domain < 0) {
            rep->TranslatedSids.Sids[i].RelativeId = 0;
        } else if (xlat[i].type == LSA_SidTypeDomain) {
            rep->TranslatedSids.Sids[i].RelativeId = 0xffffffff;
        } else {
            rep->TranslatedSids.Sids[i].RelativeId =
                xlat[i].sid.SubAuthority[xlat[i].sid.SubAuthorityCount - 1];
        }
    }

    rep->TranslatedSids.Entries = n;
    if (!n) {
        rep->TranslatedSids.Sids = NULL;
    }
    chimera_smb_lsarpc_set_refdoms(&rep->ReferencedDomains, &rd);
    rep->MappedCount = mapped;
    rep->status      = chimera_smb_lsarpc_map_status(mapped, n);
    return 0;
} /* chimera_smb_lsarpc_lookup_names_v1 */

/* LsarLookupNames2 (opnum 58). */
static int
chimera_smb_lsarpc_lookup_names2(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_LookupNames2_req  *req   = reqv;
    struct lsa_LookupNames2_rep  *rep   = repv;
    struct chimera_smb_rpc_state *state = chimera_smb_rpc_state_of_pdu(pdu);
    struct lsa_xlat              *xlat;
    struct lsa_refdoms            rd;
    uint32_t                      i, n = req->Count, mapped;
    int                           rc;

    (void) dce;

    if (!chimera_smb_lsarpc_policy_valid(pdu, &req->PolicyHandle)) {
        return DCERPC_FAULT_CONTEXT_MISMATCH;
    }

    xlat                     = dcerpc_alloc_data(pdu, (n ? n : 1) * sizeof(*xlat));
    rep->TranslatedSids.Sids = dcerpc_alloc_data(pdu, (n ? n : 1) *
                                                 sizeof(*rep->TranslatedSids.Sids));

    if (!xlat || !rep->TranslatedSids.Sids || chimera_smb_lsarpc_refdoms_init(pdu, &rd, n)) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    rc = chimera_smb_lsarpc_lookup_names(pdu, state, req->Names, n, xlat, &rd, &mapped);

    if (rc) {
        return rc;
    }

    for (i = 0; i < n; i++) {
        rep->TranslatedSids.Sids[i].Use         = xlat[i].type;
        rep->TranslatedSids.Sids[i].DomainIndex = xlat[i].domain;
        if (xlat[i].domain < 0) {
            rep->TranslatedSids.Sids[i].RelativeId = 0;
        } else if (xlat[i].type == LSA_SidTypeDomain) {
            rep->TranslatedSids.Sids[i].RelativeId = 0xffffffff;
        } else {
            rep->TranslatedSids.Sids[i].RelativeId =
                xlat[i].sid.SubAuthority[xlat[i].sid.SubAuthorityCount - 1];
        }
    }

    rep->TranslatedSids.Entries = n;
    if (!n) {
        rep->TranslatedSids.Sids = NULL;
    }
    chimera_smb_lsarpc_set_refdoms(&rep->ReferencedDomains, &rd);
    rep->MappedCount = mapped;
    rep->status      = chimera_smb_lsarpc_map_status(mapped, n);
    return 0;
} /* chimera_smb_lsarpc_lookup_names2 */

/* LsarLookupNames3 (opnum 68): the full account SID per entry. */
static int
chimera_smb_lsarpc_lookup_names3(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_LookupNames3_req  *req   = reqv;
    struct lsa_LookupNames3_rep  *rep   = repv;
    struct chimera_smb_rpc_state *state = chimera_smb_rpc_state_of_pdu(pdu);
    struct lsa_xlat              *xlat;
    struct lsa_refdoms            rd;
    uint32_t                      i, n = req->Count, mapped;
    int                           rc;

    (void) dce;

    if (!chimera_smb_lsarpc_policy_valid(pdu, &req->PolicyHandle)) {
        return DCERPC_FAULT_CONTEXT_MISMATCH;
    }

    xlat                     = dcerpc_alloc_data(pdu, (n ? n : 1) * sizeof(*xlat));
    rep->TranslatedSids.Sids = dcerpc_alloc_data(pdu, (n ? n : 1) *
                                                 sizeof(*rep->TranslatedSids.Sids));

    if (!xlat || !rep->TranslatedSids.Sids || chimera_smb_lsarpc_refdoms_init(pdu, &rd, n)) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    rc = chimera_smb_lsarpc_lookup_names(pdu, state, req->Names, n, xlat, &rd, &mapped);

    if (rc) {
        return rc;
    }

    for (i = 0; i < n; i++) {
        rep->TranslatedSids.Sids[i].Use         = xlat[i].type;
        rep->TranslatedSids.Sids[i].DomainIndex = xlat[i].domain;
        if (xlat[i].domain >= 0) {
            rep->TranslatedSids.Sids[i].Sid = chimera_smb_rpc_sid_dup(pdu, &xlat[i].sid);
            if (!rep->TranslatedSids.Sids[i].Sid) {
                return DCERPC_FAULT_REMOTE_NO_MEMORY;
            }
        }
    }

    rep->TranslatedSids.Entries = n;
    if (!n) {
        rep->TranslatedSids.Sids = NULL;
    }
    chimera_smb_lsarpc_set_refdoms(&rep->ReferencedDomains, &rd);
    rep->MappedCount = mapped;
    rep->status      = chimera_smb_lsarpc_map_status(mapped, n);
    return 0;
} /* chimera_smb_lsarpc_lookup_names3 */

/* LsarLookupSids (opnum 15). */
static int
chimera_smb_lsarpc_lookup_sids_v1(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_LookupSids_req    *req   = reqv;
    struct lsa_LookupSids_rep    *rep   = repv;
    struct chimera_smb_rpc_state *state = chimera_smb_rpc_state_of_pdu(pdu);
    struct lsa_xlat              *xlat;
    struct lsa_refdoms            rd;
    uint32_t                      i, n = req->SidEnumBuffer.Entries, mapped;
    int                           rc;

    (void) dce;

    if (!chimera_smb_lsarpc_policy_valid(pdu, &req->PolicyHandle)) {
        return DCERPC_FAULT_CONTEXT_MISMATCH;
    }

    xlat                       = dcerpc_alloc_data(pdu, (n ? n : 1) * sizeof(*xlat));
    rep->TranslatedNames.Names = dcerpc_alloc_data(pdu, (n ? n : 1) *
                                                   sizeof(*rep->TranslatedNames.Names));

    if (!xlat || !rep->TranslatedNames.Names || chimera_smb_lsarpc_refdoms_init(pdu, &rd, n)) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    rc = chimera_smb_lsarpc_lookup_sids(pdu, state, &req->SidEnumBuffer, xlat, &rd, &mapped);

    if (rc) {
        return rc;
    }

    for (i = 0; i < n; i++) {
        rep->TranslatedNames.Names[i].Use         = xlat[i].type;
        rep->TranslatedNames.Names[i].Name        = (char *) xlat[i].name;
        rep->TranslatedNames.Names[i].DomainIndex = xlat[i].domain;
    }

    rep->TranslatedNames.Entries = n;
    if (!n) {
        rep->TranslatedNames.Names = NULL;
    }
    chimera_smb_lsarpc_set_refdoms(&rep->ReferencedDomains, &rd);
    rep->MappedCount = mapped;
    rep->status      = chimera_smb_lsarpc_map_status(mapped, n);
    return 0;
} /* chimera_smb_lsarpc_lookup_sids_v1 */

/* LsarLookupSids2 (opnum 57). */
static int
chimera_smb_lsarpc_lookup_sids2(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct lsa_LookupSids2_req   *req   = reqv;
    struct lsa_LookupSids2_rep   *rep   = repv;
    struct chimera_smb_rpc_state *state = chimera_smb_rpc_state_of_pdu(pdu);
    struct lsa_xlat              *xlat;
    struct lsa_refdoms            rd;
    uint32_t                      i, n = req->SidEnumBuffer.Entries, mapped;
    int                           rc;

    (void) dce;

    if (!chimera_smb_lsarpc_policy_valid(pdu, &req->PolicyHandle)) {
        return DCERPC_FAULT_CONTEXT_MISMATCH;
    }

    xlat                       = dcerpc_alloc_data(pdu, (n ? n : 1) * sizeof(*xlat));
    rep->TranslatedNames.Names = dcerpc_alloc_data(pdu, (n ? n : 1) *
                                                   sizeof(*rep->TranslatedNames.Names));

    if (!xlat || !rep->TranslatedNames.Names || chimera_smb_lsarpc_refdoms_init(pdu, &rd, n)) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    rc = chimera_smb_lsarpc_lookup_sids(pdu, state, &req->SidEnumBuffer, xlat, &rd, &mapped);

    if (rc) {
        return rc;
    }

    for (i = 0; i < n; i++) {
        rep->TranslatedNames.Names[i].Use         = xlat[i].type;
        rep->TranslatedNames.Names[i].Name        = (char *) xlat[i].name;
        rep->TranslatedNames.Names[i].DomainIndex = xlat[i].domain;
    }

    rep->TranslatedNames.Entries = n;
    if (!n) {
        rep->TranslatedNames.Names = NULL;
    }
    chimera_smb_lsarpc_set_refdoms(&rep->ReferencedDomains, &rd);
    rep->MappedCount = mapped;
    rep->status      = chimera_smb_lsarpc_map_status(mapped, n);
    return 0;
} /* chimera_smb_lsarpc_lookup_sids2 */

/* uncrustify does not settle on a layout for this table. */
/* *INDENT-OFF* */
static const struct dcerpc_stub chimera_smb_lsarpc_stubs[] = {
    { LSA_CLOSE,                   "Close",                       chimera_smb_lsarpc_close },
    { LSA_OPENPOLICY,              "OpenPolicy",                  chimera_smb_lsarpc_open_policy },
    { LSA_QUERYINFORMATIONPOLICY,  "QueryInformationPolicy",      chimera_smb_lsarpc_query_info_policy },
    { LSA_ENUMERATETRUSTEDDOMAINS, "EnumerateTrustedDomains",     chimera_smb_lsarpc_enum_trusted_domains },
    { LSA_LOOKUPNAMES,             "LookupNames",                 chimera_smb_lsarpc_lookup_names_v1 },
    { LSA_LOOKUPSIDS,              "LookupSids",                  chimera_smb_lsarpc_lookup_sids_v1 },
    { LSA_OPENPOLICY2,             "OpenPolicy2",                 chimera_smb_lsarpc_open_policy2 },
    { LSA_GETUSERNAME,             "GetUserName",                 chimera_smb_lsarpc_get_user_name },
    { LSA_QUERYINFORMATIONPOLICY2, "QueryInformationPolicy2",     chimera_smb_lsarpc_query_info_policy2 },
    { LSA_LOOKUPSIDS2,             "LookupSids2",                 chimera_smb_lsarpc_lookup_sids2 },
    { LSA_LOOKUPNAMES2,            "LookupNames2",                chimera_smb_lsarpc_lookup_names2 },
    { LSA_LOOKUPNAMES3,            "LookupNames3",                chimera_smb_lsarpc_lookup_names3 },
    { -1,                          NULL,                          NULL }
};
/* *INDENT-ON* */

struct dcerpc_server *
chimera_smb_lsarpc_endpoint(void)
{
    struct dcerpc_server *srv = dcerpc_server_create("lsarpc");

    if (srv && dcerpc_server_add_interface(srv, &lsa_interface, lsa_procs,
                                           chimera_smb_lsarpc_stubs,
                                           DCERPC_SERVER_ALL_NDR)) {
        dcerpc_server_destroy(srv);
        return NULL;
    }

    /* Clients bind DSSETUP on this pipe too. */
    if (srv && chimera_smb_dssetup_add(srv)) {
        dcerpc_server_destroy(srv);
        srv = NULL;
    }

    return srv;
} /* chimera_smb_lsarpc_endpoint */
