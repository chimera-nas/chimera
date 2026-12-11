// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include <ctype.h>
#include "smb_dssetup.h"
#include "smb_lsarpc_names.h"
#include "dssetup_ndr.h"

/* DSSETUP interface 3919286a-b10c-11d0-9ba8-00c04fd92ef5 v0.0 (GUID wire
 * form: first three fields little-endian, last two big-endian). */
const dce_if_uuid_t CHIMERA_SMB_DSSETUP_INTERFACE = {
    .if_uuid       = { 0x6a, 0x28, 0x19, 0x39, 0x0c, 0xb1, 0xd0, 0x11,
                       0x9b, 0xa8, 0x00, 0xc0, 0x4f, 0xd9, 0x2e, 0xf5 },
    .if_vers_major = 0,
    .if_vers_minor = 0,
};

#define DS_OP_GETPRIMARYDOMAININFORMATION 0

/* DSROLE_PRIMARY_DOMAIN_INFO_LEVEL (MS-DSSP 2.2.7) */
#define DS_ROLE_BASIC_INFORMATION         1
#define DS_ROLE_UPGRADE_STATUS            2
#define DS_ROLE_OP_STATUS                 3

/* DSROLE_MACHINE_ROLE (MS-DSSP 2.2.2) */
#define DS_ROLE_STANDALONE_SERVER         2
#define DS_ROLE_MEMBER_SERVER             3

/* DSROLE_UPGRADE_STATUS_INFO.OperationState, DSROLE_SERVER_STATE and
 * DSROLE_OPERATION_STATE: nothing is ever being upgraded or set up here. */
#define DS_ROLE_NOT_UPGRADING             0
#define DS_ROLE_PREVIOUS_UNKNOWN          0
#define DS_ROLE_OP_IDLE                   0

#define DS_WERR_INVALID_PARAMETER         0x00000057

#define DS_RPC_STUB_MAX                   (65535 - (int) (sizeof(dce_common_t) + sizeof(dce_co_response_t)))

/* The DNS name of the Active Directory domain the server is a member of, or
 * NULL when it is in none: the domain winbind says the host is joined to,
 * else the realm a Kerberos setup names as the host's own. */
static const char *
chimera_smb_dssetup_ad_domain(const struct chimera_smb_auth_config *auth)
{
    if (auth->winbind_enabled && auth->server_identity.dns_domain[0]) {
        return auth->server_identity.dns_domain;
    }
    if (auth->kerberos_enabled && auth->kerberos_realm[0]) {
        return auth->kerberos_realm;
    }
    return NULL;
} /* chimera_smb_dssetup_ad_domain */

/* Level 1, DSROLER_PRIMARY_DOMAIN_INFO_BASIC.  The flat name is the domain
 * LSA's lookups name an account from the server's own caches under
 * (chimera_smb_lsa_fallback_domain): the domain winbind says the host is
 * joined to, else the configured winbind_domain, else WORKGROUP.  In an AD
 * domain the DNS domain also stands for the forest, and no domain GUID is
 * given, so DS_ROLE_PRIMARY_DOMAIN_GUID_PRESENT stays clear: the server holds
 * only winbind's interface details, which name neither. */
static int
chimera_smb_dssetup_basic(
    struct dssetup_DsRolePrimaryDomInfoBasic *basic,
    struct ndr_dbuf                          *dbuf,
    const struct chimera_smb_auth_config     *auth)
{
    const char *ad_domain = chimera_smb_dssetup_ad_domain(auth);
    char       *dns;
    size_t      i, len;

    basic->domain = (char *) chimera_smb_lsa_fallback_domain(
        auth->winbind_enabled ? auth->server_identity.netbios_domain : NULL,
        auth->winbind_domain);

    if (!ad_domain) {
        basic->role = DS_ROLE_STANDALONE_SERVER;
        return 0;
    }

    /* The DNS name in lower case, as DNS names are usually written, not in a
     * Kerberos realm's upper case. */
    len = strlen(ad_domain);
    dns = ndr_dbuf_alloc(dbuf, len + 1);
    if (!dns) {
        return DCE_RC_FAULT_NO_MEMORY;
    }
    for (i = 0; i < len; i++) {
        dns[i] = (char) tolower((unsigned char) ad_domain[i]);
    }
    dns[len] = '\0';

    basic->role       = DS_ROLE_MEMBER_SERVER;
    basic->dns_domain = dns;
    basic->forest     = dns;
    return 0;
} /* chimera_smb_dssetup_basic */

/* Fill the _out struct for DsRolerGetPrimaryDomainInformation.  Returns 0, or
 * DCE_RC_FAULT_NO_MEMORY when the reply could not be built. */
static int
chimera_smb_dssetup_get_primary_domain_info(
    const struct dssetup_DsRoleGetPrimaryDomainInformation_in *in,
    struct dssetup_DsRoleGetPrimaryDomainInformation_out      *out,
    struct ndr_dbuf                                           *dbuf,
    const struct chimera_smb_auth_config                      *auth)
{
    struct dssetup_DsRoleInfo *info;

    /* A level MS-DSSP does not define: no info, ERROR_INVALID_PARAMETER. */
    if (in->level < DS_ROLE_BASIC_INFORMATION || in->level > DS_ROLE_OP_STATUS) {
        out->info   = NULL;
        out->status = DS_WERR_INVALID_PARAMETER;
        return 0;
    }

    /* Zeroed by the arena: unset strings are NULL, flags and GUID zero. */
    info = ndr_dbuf_alloc(dbuf, sizeof(*info));
    if (!info) {
        return DCE_RC_FAULT_NO_MEMORY;
    }
    info->switch_value = in->level;
    out->info          = info;
    out->status        = 0;

    switch (in->level) {
        case DS_ROLE_BASIC_INFORMATION:
            return chimera_smb_dssetup_basic(&info->u.basic, dbuf, auth);
        case DS_ROLE_UPGRADE_STATUS:
            info->u.upgrade.upgrading     = DS_ROLE_NOT_UPGRADING;
            info->u.upgrade.previous_role = DS_ROLE_PREVIOUS_UNKNOWN;
            return 0;
        default:
            /* The 16-bit operation state is the high half of the switch
             * value (dssetup.idl). */
            info->switch_value |= (uint32_t) DS_ROLE_OP_IDLE << 16;
            return 0;
    } /* switch */
} /* chimera_smb_dssetup_get_primary_domain_info */

int
chimera_smb_dssetup_handler(
    int                       opnum,
    struct evpl_iovec_cursor *cursor,
    void                     *output,
    void                     *private_data)
{
    struct chimera_smb_request *request = private_data;
    const struct ndr_op_desc   *op;
    struct ndr_cursor           c;
    struct ndr_writer           w;
    struct ndr_dbuf             dbuf;
    void                       *in, *out;
    int                         n;

    /* Opnums 1-11 are not used on the wire (MS-DSSP 3.2.5): an unknown
     * opnum faults. */
    op = ndr_find_op(dssetup_op_table, dssetup_op_count, opnum);
    if (!op || op->opnum != DS_OP_GETPRIMARYDOMAININFORMATION) {
        return -1;
    }

    ndr_cursor_init(&c, evpl_iovec_cursor_data(cursor),
                    cursor->iov->length - cursor->offset);
    ndr_dbuf_init(&dbuf, 4096);

    in  = ndr_dbuf_alloc(&dbuf, op->in_size);
    out = ndr_dbuf_alloc(&dbuf, op->out_size);

    if (!in || !out) {
        ndr_dbuf_destroy(&dbuf);
        return DCE_RC_FAULT_NO_MEMORY;
    }

    if (op->pull_in(&c, in, &dbuf) != 0) {
        ndr_dbuf_destroy(&dbuf);
        return -1;
    }

    n = chimera_smb_dssetup_get_primary_domain_info(
        in, out, &dbuf, &request->compound->thread->shared->config.auth);

    if (n < 0) {
        ndr_dbuf_destroy(&dbuf);
        return n;
    }

    ndr_writer_init(&w, output, DS_RPC_STUB_MAX);
    n = op->push_out(&w, out);

    ndr_dbuf_destroy(&dbuf);
    return n;
} /* chimera_smb_dssetup_handler */
