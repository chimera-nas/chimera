// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "nfs4_reply_bound.h"

/*
 * marshall_length_* from the XDR generator leaves out the bytes of a fixed-size
 * opaque array (session id, verifier, stateid "other"): it adds their padding,
 * which is none, and not their length.  Until the generator counts them, add
 * them back for the results that carry them, so the measure is the size the
 * encoder will write.  Detected, not assumed: the SEQUENCE result is measured
 * against its known wire size, and when the generator is right nothing is added.
 *
 * Not covered, and so measured short by the array's bytes: results with a
 * stateid, verifier or session id that no case below adds back.  Everything the
 * server implements that carries one is listed below.  A reply that sits within
 * that many bytes under the limit can pass this and still be over it at capture
 * time, where it is demoted to uncached (RETRY_UNCACHED_REP for the
 * retransmit) as before.
 */
int
nfs4_resop_unmeasured_bytes(const struct nfs_resop4 *resop)
{
    if (resop->opillegal.status != NFS4_OK) {
        return 0;
    }

    switch (resop->resop) {
        case OP_WRITE:
        case OP_COMMIT:
        case OP_READDIR:
            return NFS4_VERIFIER_SIZE;
        case OP_CLOSE:
        case OP_LOCK:
        case OP_LOCKU:
        case OP_OPEN_CONFIRM:
        case OP_OPEN_DOWNGRADE:
        case OP_LAYOUTGET:
            return NFS4_OTHER_SIZE;
        case OP_OPEN:
            /* The open stateid, and the delegation's when one is granted. */
            switch (resop->opopen.resok4.delegation.delegation_type) {
                case OPEN_DELEGATE_READ:
                case OPEN_DELEGATE_WRITE:
                    return 2 * NFS4_OTHER_SIZE;
                default:
                    return NFS4_OTHER_SIZE;
            } /* switch */
        case OP_CREATE_SESSION:
            return NFS4_SESSIONID_SIZE;
        case OP_GETDEVICELIST:
            /* Cookie verifier and the one device id the result holds. */
            return NFS4_VERIFIER_SIZE + NFS4_DEVICEID4_SIZE;
        case OP_LAYOUTRETURN:
            return resop->oplayoutreturn.lorr_stateid.lrs_present ?
                   NFS4_OTHER_SIZE : 0;
        case OP_SETCLIENTID:
            return NFS4_VERIFIER_SIZE;
        case OP_BIND_CONN_TO_SESSION:
            return NFS4_SESSIONID_SIZE;
        case OP_WRITE_SAME:
            return NFS4_VERIFIER_SIZE +
                   resop->opwrite_same.resok4.num_wr_callback_id *
                   NFS4_OTHER_SIZE;
        case OP_COPY:
            return NFS4_VERIFIER_SIZE +
                   resop->opcopy.cr_resok4.cr_response.num_wr_callback_id *
                   NFS4_OTHER_SIZE;
        default:
            return 0;
    } /* switch */
} /* nfs4_resop_unmeasured_bytes */

/*
 * An upper bound on the encoded size of the successful result of an operation
 * that changes state, operation code and status included, or 0 for an
 * operation that changes none (those are measured after they ran, in
 * nfs4_compound_reply_cap, which is also the backstop for everything here).
 *
 * Each figure is derived from the XDR: operation code 4 and status 4, then
 * the body.  stateid4 is 16 (seqid and 12 bytes of "other"), change_info4 is 20
 * (atomic flag and two 64-bit change ids), verifier4 is 8.  A bitmap4 is
 * counted at three words, 16 bytes, which holds every attribute the server
 * knows.  The ACE of a delegation is counted in NFS4_OPEN_DELEG_EXTRA_BYTES.
 *
 *   SETATTR                   8 + bitmap 16                              24
 *   CREATE                    8 + change_info 20 + bitmap 16             44
 *   LINK, REMOVE              8 + change_info 20                         28
 *   RENAME                    8 + 2 change_info 40                       48
 *   OPEN                      8 + stateid 16 + change_info 20 + flags 4
 *                             + bitmap 16 + delegation type 4 and, for no
 *                             delegation, a reason 4 and a flag 4         76,
 *                             counted at                                  80
 *                             A delegation adds NFS4_OPEN_DELEG_EXTRA_BYTES
 *                             (296): the open path is told the room left
 *                             (req->reply_room) and declines a delegation that
 *                             would not fit, with WND4_RESOURCE.
 *   OPEN_CONFIRM, OPEN_DOWNGRADE, CLOSE, LOCK, LOCKU
 *                             8 + stateid 16                             24
 *   WRITE                     8 + count 4 + committed 4 + verifier 8     24
 *   COMMIT                    8 + verifier 8                             16
 *   LAYOUTGET                 8 + return-on-close 4 + stateid 16 + count 4
 *                             (the layouts are not bounded here: the
 *                             pre-dispatch check clamps loga_maxcount to the
 *                             room the reply has left, and the layout code
 *                             answers before it registers anything if they do
 *                             not fit)               32
 *   EXCHANGE_ID, CREATE_SESSION  results carry a server owner, scope or channel
 *                             attributes; sized generously, not derived  256
 *   LAYOUTRETURN              8 + present 4 + stateid 16                 28
 *   LAYOUTCOMMIT              8 + size changed 4 + size 8                20
 *   COPY                      8 + callback id (count 4 + stateid 16) + count 8
 *                             + committed 4 + verifier 8 + requirements 8  56
 *   WRITE_SAME                8 + same, without the requirements         48
 *   SETXATTR, REMOVEXATTR     8 + change_info 20                         28
 *   CLONE, ALLOCATE, DEALLOCATE, DELEGRETURN, OPENATTR
 *                             8                                           8
 *
 *   DELEGPURGE, RENEW, SETCLIENTID_CONFIRM, RELEASE_LOCKOWNER, BACKCHANNEL_CTL,
 *   DESTROY_SESSION, FREE_STATEID, DESTROY_CLIENTID, RECLAIM_COMPLETE,
 *   LAYOUTSTATS, LAYOUTERROR   status only                                 8
 *   SETCLIENTID               8 + client id 8 + confirm verifier 8        24
 *   BIND_CONN_TO_SESSION      8 + session id 16 + direction 4 + flag 4    32
 *   IO_ADVISE                 8 + hints bitmap (count 4 + 3 words 12)     24
 *   SET_SSV                   8 + digest (length 4 + hash); sized, not derived 128
 *
 * An operation code with no entry is NFS4_RESOP_NO_ENTRY; the compound code
 * sizes it as a status-only error, 8 bytes.
 *
 * These err high.  That is safe: an operation refused because its bound does
 * not fit never ran, the client is answered NFS4ERR_REP_TOO_BIG_TO_CACHE, and it
 * resends the operation without sa_cachethis.  An operation that runs with a
 * bound that was too low is still caught afterwards.
 */
uint32_t
nfs4_resop_table_len(uint32_t op)
{
    switch (op) {
        case OP_ACCESS:
        case OP_GETATTR:
        case OP_GETFH:
        case OP_LOOKUP:
        case OP_LOOKUPP:
        case OP_NVERIFY:
        case OP_VERIFY:
        case OP_PUTFH:
        case OP_PUTPUBFH:
        case OP_PUTROOTFH:
        case OP_READ:
        case OP_READDIR:
        case OP_READLINK:
        case OP_RESTOREFH:
        case OP_SAVEFH:
        case OP_SECINFO:
        case OP_SECINFO_NO_NAME:
        case OP_LOCKT:
        case OP_TEST_STATEID:
        case OP_GETDEVICEINFO:
        case OP_GETDEVICELIST:
        case OP_GETXATTR:
        case OP_LISTXATTRS:
        case OP_READ_PLUS:
        case OP_SEEK:
        case OP_ILLEGAL:
        case OP_SEQUENCE: /* always first, and sized in nfs4_proc_sequence.c */
            return 0;
        case OP_SETATTR:
            return 24;
        case OP_CREATE:
            return 44;
        case OP_LINK:
        case OP_REMOVE:
        case OP_SETXATTR:
        case OP_REMOVEXATTR:
            return 28;
        case OP_RENAME:
            return 48;
        case OP_OPEN:
            return 80;
        case OP_OPEN_CONFIRM:
        case OP_OPEN_DOWNGRADE:
        case OP_CLOSE:
        case OP_LOCK:
        case OP_LOCKU:
            return 24;
        case OP_WRITE:
            return 24;
        case OP_COMMIT:
            return 16;
        case OP_LAYOUTGET:
            return 32;
        case OP_EXCHANGE_ID:
        case OP_CREATE_SESSION:
            return 256;
        case OP_LAYOUTRETURN:
            return 28;
        case OP_LAYOUTCOMMIT:
            return 20;
        case OP_COPY:
            return 56;
        case OP_WRITE_SAME:
            return 48;
        case OP_CLONE:
        case OP_ALLOCATE:
        case OP_DEALLOCATE:
        case OP_DELEGRETURN:
        case OP_OPENATTR:
        case OP_DELEGPURGE:
        case OP_RENEW:
        case OP_SETCLIENTID_CONFIRM:
        case OP_RELEASE_LOCKOWNER:
        case OP_BACKCHANNEL_CTL:
        case OP_DESTROY_SESSION:
        case OP_FREE_STATEID:
        case OP_DESTROY_CLIENTID:
        case OP_RECLAIM_COMPLETE:
        case OP_LAYOUTSTATS:
        case OP_LAYOUTERROR:
            return 8;
        case OP_SETCLIENTID:
            return 24;
        case OP_BIND_CONN_TO_SESSION:
            return 32;
        case OP_IO_ADVISE:
            return 24;
        case OP_SET_SSV:
            return 128;
        default:
            /* Every operation the dispatcher handles is listed above.  An
             * operation code with no entry is one the server does not
             * implement, or one added later; the test that walks every
             * operation code requires an implemented one to have an entry. */
            return NFS4_RESOP_NO_ENTRY;
    } /* switch */
} /* nfs4_resop_table_len */
