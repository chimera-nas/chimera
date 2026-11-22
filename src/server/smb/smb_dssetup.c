// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * DSSETUP (MS-DSSP, Directory Services Setup) on libdcerpc.  Not a pipe of its
 * own: clients bind it on the lsarpc pipe, next to LSA.  Its one remote call,
 * DsRolerGetPrimaryDomainInformation, is how a client learns the server's
 * domain role -- the Windows permission editor's user picker asks it before it
 * opens.
 */

#include <string.h>

#include <dcerpc/dssetup.h>

#include "smb_rpc_service.h"

/* Level 1, DSROLER_PRIMARY_DOMAIN_INFO_BASIC.  The flat name is the domain
 * LSA's lookups name an account from the server's own caches under
 * (chimera_smb_rpc_host_workgroup).  In an AD domain the DNS domain also
 * stands for the forest, and no domain GUID is given, so
 * DSROLE_PRIMARY_DOMAIN_GUID_PRESENT stays clear: the server holds only
 * winbind's interface details, which name neither. */
static int
chimera_smb_dssetup_basic(
    struct dcerpc_pdu                                *pdu,
    const struct chimera_smb_rpc_host                *host,
    struct dssetup_DSROLER_PRIMARY_DOMAIN_INFO_BASIC *basic)
{
    const char *ad_domain = chimera_smb_rpc_host_ad_domain(host);
    char       *dns, *p;

    basic->DomainNameFlat = chimera_smb_rpc_strdup(pdu, chimera_smb_rpc_host_workgroup(host));

    if (!basic->DomainNameFlat) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    if (!ad_domain) {
        basic->MachineRole = DSSETUP_DsRole_RoleStandaloneServer;
        return 0;
    }

    /* The DNS name in lower case, as DNS names are usually written, not in a
     * Kerberos realm's upper case. */
    dns = chimera_smb_rpc_strdup(pdu, ad_domain);

    if (!dns) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    for (p = dns; *p; p++) {
        if (*p >= 'A' && *p <= 'Z') {
            *p += 'a' - 'A';
        }
    }

    basic->MachineRole      = DSSETUP_DsRole_RoleMemberServer;
    basic->DomainNameDns    = dns;
    basic->DomainForestName = dns;
    return 0;
} /* chimera_smb_dssetup_basic */

/* DsRolerGetPrimaryDomainInformation (opnum 0). */
static int
chimera_smb_dssetup_get_primary_domain_info(
    struct dcerpc_context *dce,
    struct dcerpc_pdu     *pdu,
    void                  *reqv,
    void                  *repv)
{
    struct dssetup_GetPrimaryDomainInformation_req   *req   = reqv;
    struct dssetup_GetPrimaryDomainInformation_rep   *rep   = repv;
    struct chimera_smb_rpc_state                     *state = chimera_smb_rpc_state_of_pdu(pdu);
    union dssetup_DSROLER_PRIMARY_DOMAIN_INFORMATION *info;

    (void) dce;

    switch (req->InfoLevel) {
        case DSSETUP_DsRolePrimaryDomainInfoBasic:
        case DSSETUP_DsRoleUpgradeStatus:
        case DSSETUP_DsRoleOperationState:
            break;
        default:
            /* A level MS-DSSP does not define: no info. */
            rep->status = CHIMERA_SMB_RPC_WERR_INVALID_PARAMETER;
            return 0;
    } /* switch */

    /* Zeroed: unset strings are NULL, flags and GUID zero.  At levels 2 and 3
     * that is the whole answer: nothing is being upgraded or set up here. */
    info = dcerpc_alloc_data(pdu, sizeof(*info));

    if (!info) {
        return DCERPC_FAULT_REMOTE_NO_MEMORY;
    }

    rep->DomainInfo = info;
    rep->status     = CHIMERA_SMB_RPC_WERR_OK;

    if (req->InfoLevel == DSSETUP_DsRolePrimaryDomainInfoBasic) {
        return chimera_smb_dssetup_basic(pdu, state->host, &info->DomainInfoBasic);
    }

    return 0;
} /* chimera_smb_dssetup_get_primary_domain_info */

/* Opnums 1-11 are not used on the wire (MS-DSSP 3.2.5) and fault. */
static const struct dcerpc_stub chimera_smb_dssetup_stubs[] = {
    { DSSETUP_GETPRIMARYDOMAININFORMATION, "GetPrimaryDomainInformation",
      chimera_smb_dssetup_get_primary_domain_info },
    { -1,                                  NULL,                                 NULL }
};

int
chimera_smb_dssetup_add(struct dcerpc_server *srv)
{
    return dcerpc_server_add_interface(srv, &dssetup_interface, dssetup_procs,
                                       chimera_smb_dssetup_stubs,
                                       DCERPC_SERVER_ALL_NDR);
} /* chimera_smb_dssetup_add */
