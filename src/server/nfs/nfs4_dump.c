// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_dump.h"
#include "nfs.h"
#include "nfs_internal.h"
#include "nfs_common.h"
#include "nfs4_session.h"
#include "common/format.h"



void
_nfs4_dump_null(struct nfs_request *req)
{
    chimera_nfs_debug("NFS4 Request %p: Null", req);
} /* nfs4_dump_null */

void
_nfs4_dump_compound(
    struct nfs_request   *req,
    struct COMPOUND4args *args)
{
    int  i;
    char namestr[FORMAT_SAFE_NAME_MAX];
    char namestr2[FORMAT_SAFE_NAME_MAX];

    chimera_nfs_debug("NFS4 Request %p: Compound", req);

    for (i = 0; i < args->num_argarray; i++) {
        switch (args->argarray[i].argop) {
            case OP_ACCESS:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Access",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_CLOSE:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Close",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_COMMIT:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Commit offset=%lu count=%u",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].opcommit.offset,
                                  args->argarray[i].opcommit.count);
                break;

            case OP_READ:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Read offset=%lu count=%u",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].opread.offset,
                                  args->argarray[i].opread.count);
                break;

            case OP_WRITE:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Write offset=%lu stable=%d",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].opwrite.offset,
                                  args->argarray[i].opwrite.stable);
                break;

            case OP_CREATE:
                format_safe_name(namestr, sizeof(namestr), args->argarray[i].opcreate.objname.data,
                                 args->argarray[i].opcreate.objname.len);
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Create name=%s",
                                  req, i + 1, args->num_argarray,
                                  namestr);
                break;

            case OP_OPEN:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Open access=%u deny=%u",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].opopen.share_access,
                                  args->argarray[i].opopen.share_deny);
                break;

            case OP_SETATTR:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Setattr",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_RENAME:
                format_safe_name(namestr, sizeof(namestr), args->argarray[i].oprename.oldname.data,
                                 args->argarray[i].oprename.oldname.len);
                format_safe_name(namestr2, sizeof(namestr2), args->argarray[i].oprename.newname.data,
                                 args->argarray[i].oprename.newname.len);
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Rename old=%s new=%s",
                                  req, i + 1, args->num_argarray,
                                  namestr,
                                  namestr2);
                break;

            case OP_REMOVE:
                format_safe_name(namestr, sizeof(namestr), args->argarray[i].opremove.target.data,
                                 args->argarray[i].opremove.target.len);
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Remove target=%s",
                                  req, i + 1, args->num_argarray,
                                  namestr);
                break;

            case OP_PUTFH:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d PutFH",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SAVEFH:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d SaveFH",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_RESTOREFH:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d RestoreFH",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_READDIR:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d ReadDir count=%u",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].opreaddir.maxcount);
                break;

            case OP_DELEGPURGE:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d DelegPurge clientid=0x%016llx",
                                  req, i + 1, args->num_argarray,
                                  (unsigned long long) args->argarray[i].opdelegpurge.clientid);
                break;

            case OP_DELEGRETURN:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d DelegReturn",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_GETATTR:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d GetAttr",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_GETFH:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d GetFH",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_LINK:
                format_safe_name(namestr, sizeof(namestr), args->argarray[i].oplink.newname.data,
                                 args->argarray[i].oplink.newname.len);
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Link name=%s",
                                  req, i + 1, args->num_argarray,
                                  namestr);
                break;

            case OP_LOCK:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Lock type=%d",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].oplock.locktype);
                break;

            case OP_LOCKT:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d LockT type=%d",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].oplockt.locktype);
                break;

            case OP_LOCKU:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d LockU type=%d",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].oplocku.locktype);
                break;
            case OP_LOOKUP:
                format_safe_name(namestr, sizeof(namestr), args->argarray[i].oplookup.objname.data,
                                 args->argarray[i].oplookup.objname.len);
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Lookup name=%s",
                                  req, i + 1, args->num_argarray,
                                  namestr);
                break;

            case OP_LOOKUPP:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d LookupP",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_NVERIFY:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d NVerify",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_OPENATTR:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d OpenAttr createdir=%d",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].opopenattr.createdir);
                break;

            case OP_OPEN_DOWNGRADE:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d OpenDowngrade access=%u deny=%u",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].opopen_downgrade.share_access,
                                  args->argarray[i].opopen_downgrade.share_deny);
                break;

            case OP_PUTPUBFH:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d PutPubFH",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_PUTROOTFH:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d PutRootFH",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_READLINK:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d ReadLink",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_VERIFY:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Verify",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_OPEN_CONFIRM:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d OpenConfirm",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_RENEW:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Renew",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SETCLIENTID:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d SetClientID",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SETCLIENTID_CONFIRM:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d SetClientIDConfirm",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_RELEASE_LOCKOWNER:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d ReleaseLockOwner",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_EXCHANGE_ID:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d ExchangeID",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_CREATE_SESSION:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d CreateSession",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_DESTROY_SESSION:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d DestroySession",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_DESTROY_CLIENTID:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d DestroyClientID",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SEQUENCE:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Sequence",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_RECLAIM_COMPLETE:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d ReclaimComplete",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SECINFO_NO_NAME:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d SecInfoNoName",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_TEST_STATEID:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d TestStateId",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SECINFO:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d SecInfo",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_BACKCHANNEL_CTL:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d BackchannelCtl",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_BIND_CONN_TO_SESSION:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d BindConnToSession",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_FREE_STATEID:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d FreeStateId",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SET_SSV:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d SetSSV",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_GETDEVICEINFO:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d GetDeviceInfo",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_GETDEVICELIST:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d GetDeviceList",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_LAYOUTGET:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d LayoutGet",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_LAYOUTCOMMIT:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d LayoutCommit",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_LAYOUTRETURN:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d LayoutReturn",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_LAYOUTSTATS:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d LayoutStats",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_LAYOUTERROR:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d LayoutError",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_ALLOCATE:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Allocate",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_DEALLOCATE:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Deallocate",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_COPY:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Copy",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SEEK:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Seek",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_GETXATTR:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d GetXattr",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_SETXATTR:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d SetXattr",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_LISTXATTRS:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d ListXattrs",
                                  req, i + 1, args->num_argarray);
                break;

            case OP_REMOVEXATTR:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d RemoveXattr",
                                  req, i + 1, args->num_argarray);
                break;

            default:
                chimera_nfs_debug("NFS4 Request %p: %02d/%02d Unknown op=%d",
                                  req, i + 1, args->num_argarray,
                                  args->argarray[i].argop);
                break;
        } /* switch */
    }
} /* nfs4_dump_compound */ /* nfs4_dump_compound */


SYMBOL_EXPORT int
chimera_nfs_session_dump_lookup(
    void          *nfs_shared,
    const uint8_t *sessionid,
    const char   **state,
    uint32_t      *admitted)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;

    return nfs4_session_report_lookup(&shared->nfs4_shared_clients,
                                      sessionid, state, admitted);
} /* chimera_nfs_session_dump_lookup */

SYMBOL_EXPORT int
chimera_nfs_session_dump_assocs(
    void          *nfs_shared,
    const uint8_t *sessionid,
    uint32_t      *fore,
    uint32_t      *back,
    uint32_t      *both,
    uint32_t      *conn_sessions,
    uint32_t       max,
    uint32_t      *nconn)
{
    struct chimera_server_nfs_shared *shared = nfs_shared;

    return nfs4_session_report_assocs(&shared->nfs4_shared_clients, sessionid,
                                      fore, back, both, conn_sessions, max,
                                      nconn);
} /* chimera_nfs_session_dump_assocs */
