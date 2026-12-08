// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#ifdef HAVE_WBCLIENT

/* wbclient.h uses fixed-width types, bool and time_t without including them. */
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <time.h>
#include <wbclient.h>
#include "vfs/vfs_identity.h"

/*
 * Classify a wbc error for the identity resolver.  Winbind answering that an
 * identity does not exist, or a SID string too malformed to name anyone, is
 * authoritative (NOT_FOUND).  Anything suggesting the lookup did not really
 * run -- the daemon missing, out of memory, a garbled response, a bad
 * request, or a code this table does not know -- is UNAVAILABLE, so it is
 * never cached as an answer.
 *
 * One limit is libwbclient's.  It reports every failure winbindd returns as
 * WBC_ERR_DOMAIN_NOT_FOUND (wb_common.c turns any result other than
 * WINBINDD_OK into NSS_STATUS_NOTFOUND, which wbclient.c maps to that code),
 * and its single-SID calls use the same code for "not mapped"; winbindd
 * itself reports an idmap backend that failed as "not mapped"
 * (wb_sids2xids.c).  So while winbindd is up, a one-SID answer of "not
 * found" -- wbcLookupSid, wbcSidToUid, wbcSidToGid -- may stand for a domain
 * controller or idmap backend winbind cannot reach.
 *
 * The identity handler's BY_SID key, and the name it looks up for a uid with
 * no passwd entry, do not rely on such an answer for a SID of a domain
 * winbind answers for itself: the one it is joined to, or the host's own
 * passdb.  They look such a SID up in one wbcLookupSids call together with
 * RID 513 of its domain.  Winbindd fails a many-SID lookup in which the
 * host's own passdb names none of the SIDs asked about, so with the anchor
 * named the call fails only when the lookup did not run -- a controller, or
 * for an ldapsam passdb an LDAP server, that winbind cannot reach -- and the
 * answer is UNAVAILABLE.  A SID the call answers with no account is
 * NOT_FOUND once wbcPingDc still reaches its domain (smb_wbclient.c,
 * wbc_resolve_own_sid).  That holds only where Samba answers as this
 * assumes:
 *
 *  - Samba 4.7 or later.  Older winbindd retried a failed many-SID lookup
 *    one SID at a time and turned each failure into an unknown account;
 *  - an ldapsam passdb with "ldapsam:trusted = yes", which
 *    docs/smb-domain-auth.md requires.  Without it, passdb takes an LDAP
 *    error for "no such account" and names RID 513 "None" without asking,
 *    so an LDAP outage reads as a deletion;
 *  - RID 513 named.  tdbsam, a member server's own SAM and an AD domain
 *    always name it; ldapsam:trusted only from the group mapping for it in
 *    the directory, which smbldap-populate creates.  Without it every
 *    lookup of a deleted passdb account fails, so a DENY naming one fails
 *    the op for good.
 *
 * What remains on a windows-identity mount:
 *
 *  - reads: libwbclient fails a many-SID lookup outright for a SID winbindd
 *    files under no domain, and winbind's answer for a trusted domain's SID
 *    comes from beyond the trust, so any other SID is looked up alone.  One
 *    winbind cannot name is answered from the uid, else the gid, the idmap
 *    maps it to; one the idmap maps to neither -- while a trusted domain's
 *    controller is unreachable, as for a deleted account -- stays an opaque
 *    principal, negatively cached for up to
 *    CHIMERA_VFS_IDENTITY_NEGATIVE_TTL.  An idmap that maps every SID as both
 *    a uid and a gid (idmap_rid, idmap_autorid) answers a trusted group's SID
 *    as a uid, so while that domain's controller is unreachable the group
 *    reads as a user, a DENY naming it misses its members, and that answer
 *    is cached as positive, for the user cache's full TTL;
 *  - reads: a SID of winbind's own domain that the lookup names, from
 *    winbind's cache while its controller or LDAP server is unreachable, is
 *    answered from the idmap.  Winbindd reports an idmap backend it cannot
 *    reach (the passdb's LDAP server for ldapsam, the directory of idmap_ad
 *    or idmap_ldap) as "not mapped", so unless winbindd's idmap cache still
 *    maps the SID, it reads as deleted;
 *  - writes: a uid/gid whose domain SID cannot be looked up is stored as its
 *    algorithmic S-1-5-88 SID, on disk and for good; and if NSS knows the
 *    id, its SID-less answer is cached as positive, for the user cache's
 *    full TTL, rather than as a short-lived miss;
 *  - the account keys (SID_TO_ACCOUNT, used for display) still take a failed
 *    wbcLookupSid as NOT_FOUND.
 *
 * Winbindd itself being down is always UNAVAILABLE.  This is the canonical
 * statement of the limit; docs/vfs-module-sdk.md points here.
 */
static inline enum chimera_vfs_identity_status
smb_wbclient_err_to_status(wbcErr wbc_err)
{
    switch (wbc_err) {
        case WBC_ERR_SUCCESS:
            return CHIMERA_VFS_IDENTITY_OK;
        case WBC_ERR_DOMAIN_NOT_FOUND:
        case WBC_ERR_UNKNOWN_USER:
        case WBC_ERR_UNKNOWN_GROUP:
#ifdef HAVE_WBC_ERR_NOT_MAPPED
        /* Newer than the Samba in Ubuntu 24.04; cmake probes for it.  An
         * older libwbclient reports the not-mapped answer as
         * WBC_ERR_DOMAIN_NOT_FOUND, classified above. */
        case WBC_ERR_NOT_MAPPED:
#endif // ifdef HAVE_WBC_ERR_NOT_MAPPED
        case WBC_ERR_INVALID_SID:
            return CHIMERA_VFS_IDENTITY_NOT_FOUND;
        default:
            return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
    } /* switch */
} /* smb_wbclient_err_to_status */

#endif /* HAVE_WBCLIENT */
