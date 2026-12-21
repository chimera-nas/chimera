// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The size table behind the cached-reply check (nfs4_reply_bound.c) must be an
 * upper bound: an operation that changes state is refused before it runs only
 * if its worst-case result does not fit, so a result larger than its entry
 * would be the one case the check cannot stop.  This fills the variable-length
 * fields of each state-changing result to their limit, encodes it with
 * marshall_nfs_resop4 (the bytes that go on the wire, not a length helper), and
 * fails if the result is larger than its entry.  It also fails if the length
 * the compound code computes (marshall_length plus nfs4_resop_unmeasured_bytes)
 * differs from the encoded size, if an operation code the server implements has
 * no entry, or if an operation is on the wrong side of the read-only / state-
 * changing split.
 *
 * The limits used: an attribute bitmap of three words (the server reports words
 * 0 and 1 only), and a delegation ACE name of CHIMERA_IDMAP_WHO_MAX bytes.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "evpl/evpl.h"
#include "nfs_common.h"
#include "nfs4_reply_bound.h"
#include "vfs/vfs_idmap.h"

static int failures;

#define CHECK(cond, ...) \
        do { \
            if (!(cond)) { \
                failures++; \
                printf("FAIL: "); \
                printf(__VA_ARGS__); \
                printf("\n"); \
            } \
        } while (0)

/* The size of the result as the encoder writes it.  The encoder clones what it
 * writes, so it is given a real buffer from an evpl instance. */
static struct evpl *evpl;

static int
wire_len(const struct nfs_resop4 *r)
{
    struct evpl_iovec in;
    struct evpl_iovec out[16];
    int               nout = 16, len;

    if (evpl_iovec_reserve(evpl, 16384, 8, 1, &in) != 1) {
        return -1;
    }

    len = marshall_nfs_resop4((struct nfs_resop4 *) r, &in, out, &nout, NULL, 0);

    if (len > 0) {
        xdr_iovec_set_len(&in, len);
        evpl_iovec_commit(evpl, 0, &in, 1);

        evpl_iovecs_release(evpl, out, nout);
    }

    evpl_iovec_release(evpl, &in);

    return len;
} /* wire_len */

static void
check_len(
    const char              *name,
    const struct nfs_resop4 *r,
    uint32_t                 allowed)
{
    int wire     = wire_len(r);
    int computed = marshall_length_nfs_resop4(r) + nfs4_resop_unmeasured_bytes(r);

    CHECK(wire > 0 && (uint32_t) wire <= allowed,
          "%s: result is %d bytes on the wire, table entry allows %u",
          name, wire, allowed);
    CHECK(computed == wire,
          "%s: the compound code measures %d bytes, the encoder writes %d",
          name, computed, wire);
} /* check_len */

static void
fill_bitmap(
    uint32_t **words,
    uint32_t  *num,
    uint32_t  *store)
{
    store[0] = store[1] = store[2] = 0xffffffff;
    *words   = store;
    *num     = 3;
} /* fill_bitmap */

/* Every operation code the server dispatches has an explicit entry. */
static void
check_every_implemented_op_has_an_entry(void)
{
    static const uint32_t not_implemented[] = {
        OP_GET_DIR_DELEGATION, OP_WANT_DELEGATION,    OP_COPY_NOTIFY,
        OP_OFFLOAD_CANCEL,     OP_OFFLOAD_STATUS,
    };

    for (uint32_t op = OP_ACCESS; op <= OP_REMOVEXATTR; op++) {
        int skip = 0;

        for (unsigned i = 0; i < sizeof(not_implemented) / sizeof(*not_implemented); i++) {
            skip |= (op == not_implemented[i]);
        }

        if (skip) {
            continue;
        }

        CHECK(nfs4_resop_table_len(op) != NFS4_RESOP_NO_ENTRY,
              "operation %u has no size-table entry", op);
    }
    CHECK(nfs4_resop_table_len(OP_ILLEGAL) != NFS4_RESOP_NO_ENTRY,
          "OP_ILLEGAL has no size-table entry");
} /* check_every_implemented_op_has_an_entry */

/* Operations whose result is not bounded up front (they are measured after they
 * ran) and those that are.  Moving an operation from one list to the other
 * changes what the server does with it, so each list is pinned. */
static void
check_read_only_split(void)
{
    static const uint32_t read_only[] = {
        OP_ACCESS,          OP_GETATTR,            OP_GETFH,                     OP_LOOKUP,
        OP_LOOKUPP,         OP_NVERIFY,            OP_VERIFY,                    OP_PUTFH,
        OP_PUTPUBFH,        OP_PUTROOTFH,          OP_READ,                      OP_READDIR,
        OP_READLINK,        OP_RESTOREFH,          OP_SAVEFH,                    OP_SECINFO,
        OP_SECINFO_NO_NAME, OP_LOCKT,              OP_TEST_STATEID,              OP_GETDEVICEINFO,
        OP_GETDEVICELIST,   OP_GETXATTR,           OP_LISTXATTRS,                OP_READ_PLUS,
        OP_SEEK,            OP_ILLEGAL,            OP_SEQUENCE,
    };
    static const uint32_t changes_state[] = {
        OP_SETATTR,           OP_CREATE,                  OP_LINK,                            OP_REMOVE,
        OP_RENAME,            OP_OPEN,                    OP_OPEN_CONFIRM,                    OP_OPEN_DOWNGRADE,
        OP_CLOSE,             OP_LOCK,                    OP_LOCKU,                           OP_WRITE,
        OP_COMMIT,            OP_LAYOUTGET,               OP_LAYOUTRETURN,                    OP_LAYOUTCOMMIT,
        OP_COPY,              OP_WRITE_SAME,              OP_CLONE,                           OP_ALLOCATE,
        OP_DEALLOCATE,        OP_DELEGRETURN,             OP_OPENATTR,                        OP_DELEGPURGE,
        OP_RENEW,             OP_SETCLIENTID,             OP_SETCLIENTID_CONFIRM,
        OP_RELEASE_LOCKOWNER, OP_SETXATTR,                OP_REMOVEXATTR,                     OP_EXCHANGE_ID,
        OP_CREATE_SESSION,    OP_DESTROY_SESSION,         OP_FREE_STATEID,
        OP_DESTROY_CLIENTID,  OP_RECLAIM_COMPLETE,        OP_BIND_CONN_TO_SESSION,
        OP_BACKCHANNEL_CTL,   OP_SET_SSV,                 OP_IO_ADVISE,                       OP_LAYOUTSTATS,
        OP_LAYOUTERROR,
    };

    for (unsigned i = 0; i < sizeof(read_only) / sizeof(*read_only); i++) {
        CHECK(nfs4_resop_table_len(read_only[i]) == 0,
              "operation %u is read-only and must have a zero entry",
              read_only[i]);
    }

    for (unsigned i = 0; i < sizeof(changes_state) / sizeof(*changes_state); i++) {
        uint32_t len = nfs4_resop_table_len(changes_state[i]);

        CHECK(len != 0 && len != NFS4_RESOP_NO_ENTRY,
              "operation %u changes state and must have a bound", changes_state[i]);
    }
} /* check_read_only_split */

static void
fill_stateid(struct stateid4 *s)
{
    s->seqid = 0xffffffff;
    memset(s->other, 0xff, sizeof(s->other));
} /* fill_stateid */

static void
fill_cinfo(struct change_info4 *c)
{
    c->atomic = 1;
    c->before = c->after = UINT64_MAX;
} /* fill_cinfo */

static void
check_results(void)
{
    uint32_t          bm[3];
    struct nfs_resop4 r;

    /* SETATTR */
    memset(&r, 0, sizeof(r));
    r.resop            = OP_SETATTR;
    r.opsetattr.status = NFS4_OK;
    fill_bitmap(&r.opsetattr.attrsset, &r.opsetattr.num_attrsset, bm);
    check_len("SETATTR", &r, nfs4_resop_table_len(OP_SETATTR));

    /* CREATE */
    memset(&r, 0, sizeof(r));
    r.resop           = OP_CREATE;
    r.opcreate.status = NFS4_OK;
    fill_cinfo(&r.opcreate.resok4.cinfo);
    fill_bitmap(&r.opcreate.resok4.attrset, &r.opcreate.resok4.num_attrset, bm);
    check_len("CREATE", &r, nfs4_resop_table_len(OP_CREATE));

    /* LINK, REMOVE */
    memset(&r, 0, sizeof(r));
    r.resop         = OP_LINK;
    r.oplink.status = NFS4_OK;
    fill_cinfo(&r.oplink.resok4.cinfo);
    check_len("LINK", &r, nfs4_resop_table_len(OP_LINK));

    memset(&r, 0, sizeof(r));
    r.resop           = OP_REMOVE;
    r.opremove.status = NFS4_OK;
    fill_cinfo(&r.opremove.resok4.cinfo);
    check_len("REMOVE", &r, nfs4_resop_table_len(OP_REMOVE));

    /* RENAME */
    memset(&r, 0, sizeof(r));
    r.resop           = OP_RENAME;
    r.oprename.status = NFS4_OK;
    fill_cinfo(&r.oprename.resok4.source_cinfo);
    fill_cinfo(&r.oprename.resok4.target_cinfo);
    check_len("RENAME", &r, nfs4_resop_table_len(OP_RENAME));

    /* OPEN: the entry is the result with no delegation; a delegation adds at
     * most NFS4_OPEN_DELEG_EXTRA_BYTES, which the open path checks the room for. */
    {
        static char     who[CHIMERA_IDMAP_WHO_MAX];
        struct nfsace4 *ace;

        memset(who, 'x', sizeof(who));
        memset(&r, 0, sizeof(r));
        r.resop         = OP_OPEN;
        r.opopen.status = NFS4_OK;
        fill_stateid(&r.opopen.resok4.stateid);
        fill_cinfo(&r.opopen.resok4.cinfo);
        r.opopen.resok4.rflags = 0xffffffff;
        fill_bitmap(&r.opopen.resok4.attrset, &r.opopen.resok4.num_attrset, bm);

        r.opopen.resok4.delegation.delegation_type                         = OPEN_DELEGATE_NONE_EXT;
        r.opopen.resok4.delegation.od_whynone.ond_why                      = WND4_RESOURCE;
        r.opopen.resok4.delegation.od_whynone.ond_server_will_signal_avail = 1;
        check_len("OPEN without a delegation", &r, nfs4_resop_table_len(OP_OPEN));

        r.opopen.resok4.delegation.delegation_type = OPEN_DELEGATE_WRITE;
        fill_stateid(&r.opopen.resok4.delegation.write.stateid);
        r.opopen.resok4.delegation.write.space_limit.limitby  = NFS_LIMIT_SIZE;
        r.opopen.resok4.delegation.write.space_limit.filesize = UINT64_MAX;
        ace                                                   = &r.opopen.resok4.delegation.write.permissions;
        ace->who.len                                          = sizeof(who);
        ace->who.data                                         = who;
        check_len("OPEN with a write delegation", &r,
                  nfs4_resop_table_len(OP_OPEN) + NFS4_OPEN_DELEG_EXTRA_BYTES);

        r.opopen.resok4.delegation.delegation_type = OPEN_DELEGATE_READ;
        fill_stateid(&r.opopen.resok4.delegation.read.stateid);
        ace           = &r.opopen.resok4.delegation.read.permissions;
        ace->who.len  = sizeof(who);
        ace->who.data = who;
        check_len("OPEN with a read delegation", &r,
                  nfs4_resop_table_len(OP_OPEN) + NFS4_OPEN_DELEG_EXTRA_BYTES);
    }

    /* The stateid results. */
    memset(&r, 0, sizeof(r));
    r.resop          = OP_CLOSE;
    r.opclose.status = NFS4_OK;
    fill_stateid(&r.opclose.open_stateid);
    check_len("CLOSE", &r, nfs4_resop_table_len(OP_CLOSE));

    memset(&r, 0, sizeof(r));
    r.resop         = OP_LOCK;
    r.oplock.status = NFS4_OK;
    fill_stateid(&r.oplock.resok4.lock_stateid);
    check_len("LOCK", &r, nfs4_resop_table_len(OP_LOCK));

    memset(&r, 0, sizeof(r));
    r.resop          = OP_LOCKU;
    r.oplocku.status = NFS4_OK;
    fill_stateid(&r.oplocku.lock_stateid);
    check_len("LOCKU", &r, nfs4_resop_table_len(OP_LOCKU));

    /* WRITE, COMMIT */
    memset(&r, 0, sizeof(r));
    r.resop                = OP_WRITE;
    r.opwrite.status       = NFS4_OK;
    r.opwrite.resok4.count = 0xffffffff;
    memset(r.opwrite.resok4.writeverf, 0xff, sizeof(r.opwrite.resok4.writeverf));
    check_len("WRITE", &r, nfs4_resop_table_len(OP_WRITE));

    memset(&r, 0, sizeof(r));
    r.resop           = OP_COMMIT;
    r.opcommit.status = NFS4_OK;
    memset(r.opcommit.resok4.writeverf, 0xff, sizeof(r.opcommit.resok4.writeverf));
    check_len("COMMIT", &r, nfs4_resop_table_len(OP_COMMIT));

    /* OPEN_CONFIRM, OPEN_DOWNGRADE */
    memset(&r, 0, sizeof(r));
    r.resop                 = OP_OPEN_CONFIRM;
    r.opopen_confirm.status = NFS4_OK;
    fill_stateid(&r.opopen_confirm.resok4.open_stateid);
    check_len("OPEN_CONFIRM", &r, nfs4_resop_table_len(OP_OPEN_CONFIRM));

    memset(&r, 0, sizeof(r));
    r.resop                   = OP_OPEN_DOWNGRADE;
    r.opopen_downgrade.status = NFS4_OK;
    fill_stateid(&r.opopen_downgrade.resok4.open_stateid);
    check_len("OPEN_DOWNGRADE", &r, nfs4_resop_table_len(OP_OPEN_DOWNGRADE));

    /* LAYOUTRETURN with a stateid, LAYOUTCOMMIT with a size */
    memset(&r, 0, sizeof(r));
    r.resop                                   = OP_LAYOUTRETURN;
    r.oplayoutreturn.lorr_status              = NFS4_OK;
    r.oplayoutreturn.lorr_stateid.lrs_present = 1;
    fill_stateid(&r.oplayoutreturn.lorr_stateid.lrs_stateid);
    check_len("LAYOUTRETURN", &r, nfs4_resop_table_len(OP_LAYOUTRETURN));

    memset(&r, 0, sizeof(r));
    r.resop                                                  = OP_LAYOUTCOMMIT;
    r.oplayoutcommit.locr_status                             = NFS4_OK;
    r.oplayoutcommit.locr_resok4.locr_newsize.ns_sizechanged = 1;
    r.oplayoutcommit.locr_resok4.locr_newsize.ns_size        = UINT64_MAX;
    check_len("LAYOUTCOMMIT", &r, nfs4_resop_table_len(OP_LAYOUTCOMMIT));

    /* LAYOUTGET without layouts: the fixed part of the result */
    memset(&r, 0, sizeof(r));
    r.resop                                        = OP_LAYOUTGET;
    r.oplayoutget.logr_status                      = NFS4_OK;
    r.oplayoutget.logr_resok4.logr_return_on_close = 1;
    fill_stateid(&r.oplayoutget.logr_resok4.logr_stateid);
    check_len("LAYOUTGET without layouts", &r, nfs4_resop_table_len(OP_LAYOUTGET));

    /* CREATE_SESSION: the session id, sequence and flags (channel attributes
     * are zeroed; the table counts them generously). */
    memset(&r, 0, sizeof(r));
    r.resop                       = OP_CREATE_SESSION;
    r.opcreate_session.csr_status = NFS4_OK;
    memset(r.opcreate_session.csr_resok4.csr_sessionid, 0xff, NFS4_SESSIONID_SIZE);
    r.opcreate_session.csr_resok4.csr_sequence = 0xffffffff;
    r.opcreate_session.csr_resok4.csr_flags    = 0xffffffff;
    check_len("CREATE_SESSION", &r, nfs4_resop_table_len(OP_CREATE_SESSION));

    /* The status-only results */
    {
        static const uint32_t status_only[] = {
            OP_CLONE,             OP_ALLOCATE,              OP_DEALLOCATE,                          OP_DELEGRETURN,
            OP_OPENATTR,
            OP_DELEGPURGE,        OP_RENEW,                 OP_SETCLIENTID_CONFIRM,
            OP_RELEASE_LOCKOWNER, OP_BACKCHANNEL_CTL,       OP_DESTROY_SESSION,
            OP_FREE_STATEID,      OP_DESTROY_CLIENTID,      OP_RECLAIM_COMPLETE,
            OP_LAYOUTSTATS,       OP_LAYOUTERROR,
        };

        for (unsigned i = 0; i < sizeof(status_only) / sizeof(*status_only); i++) {
            memset(&r, 0, sizeof(r));
            r.resop            = status_only[i];
            r.opillegal.status = NFS4_OK;
            check_len("status-only result", &r, nfs4_resop_table_len(status_only[i]));
        }
    }

    /* COPY and WRITE_SAME, each with a callback id */
    {
        struct stateid4 cb;

        fill_stateid(&cb);

        memset(&r, 0, sizeof(r));
        r.resop                                           = OP_COPY;
        r.opcopy.cr_status                                = NFS4_OK;
        r.opcopy.cr_resok4.cr_response.num_wr_callback_id = 1;
        r.opcopy.cr_resok4.cr_response.wr_callback_id     = &cb;
        r.opcopy.cr_resok4.cr_response.wr_count           = UINT64_MAX;
        r.opcopy.cr_resok4.cr_response.wr_committed       = 2;
        memset(r.opcopy.cr_resok4.cr_response.wr_writeverf, 0xff,
               NFS4_VERIFIER_SIZE);
        r.opcopy.cr_resok4.cr_requirements.cr_consecutive = 1;
        r.opcopy.cr_resok4.cr_requirements.cr_synchronous = 1;
        check_len("COPY", &r, nfs4_resop_table_len(OP_COPY));

        memset(&r, 0, sizeof(r));
        r.resop                                  = OP_WRITE_SAME;
        r.opwrite_same.wsr_status                = NFS4_OK;
        r.opwrite_same.resok4.num_wr_callback_id = 1;
        r.opwrite_same.resok4.wr_callback_id     = &cb;
        r.opwrite_same.resok4.wr_count           = UINT64_MAX;
        r.opwrite_same.resok4.wr_committed       = 2;
        memset(r.opwrite_same.resok4.wr_writeverf, 0xff, NFS4_VERIFIER_SIZE);
        check_len("WRITE_SAME", &r, nfs4_resop_table_len(OP_WRITE_SAME));
    }

    /* The xattr operations */
    memset(&r, 0, sizeof(r));
    r.resop                 = OP_SETXATTR;
    r.opsetxattr.sxr_status = NFS4_OK;
    fill_cinfo(&r.opsetxattr.sxr_info);
    check_len("SETXATTR", &r, nfs4_resop_table_len(OP_SETXATTR));

    memset(&r, 0, sizeof(r));
    r.resop                    = OP_REMOVEXATTR;
    r.opremovexattr.rxr_status = NFS4_OK;
    fill_cinfo(&r.opremovexattr.rxr_info);
    check_len("REMOVEXATTR", &r, nfs4_resop_table_len(OP_REMOVEXATTR));

    /* SETCLIENTID, BIND_CONN_TO_SESSION, IO_ADVISE (hints at three words) */
    memset(&r, 0, sizeof(r));
    r.resop                         = OP_SETCLIENTID;
    r.opsetclientid.status          = NFS4_OK;
    r.opsetclientid.resok4.clientid = UINT64_MAX;
    check_len("SETCLIENTID", &r, nfs4_resop_table_len(OP_SETCLIENTID));

    memset(&r, 0, sizeof(r));
    r.resop                                                           = OP_BIND_CONN_TO_SESSION;
    r.opbind_conn_to_session.bctsr_status                             = NFS4_OK;
    r.opbind_conn_to_session.bctsr_resok4.bctsr_dir                   = 3;
    r.opbind_conn_to_session.bctsr_resok4.bctsr_use_conn_in_rdma_mode = 1;
    check_len("BIND_CONN_TO_SESSION", &r,
              nfs4_resop_table_len(OP_BIND_CONN_TO_SESSION));

    memset(&r, 0, sizeof(r));
    r.resop                            = OP_IO_ADVISE;
    r.opio_advise.ior_status           = NFS4_OK;
    r.opio_advise.resok4.num_ior_hints = 3;
    r.opio_advise.resok4.ior_hints     = bm;
    bm[0]                              = bm[1] = bm[2] = 0xffffffff;
    check_len("IO_ADVISE", &r, nfs4_resop_table_len(OP_IO_ADVISE));
} /* check_results */

int
main(void)
{
    evpl = evpl_create(NULL);
    check_every_implemented_op_has_an_entry();
    check_read_only_split();
    check_results();
    evpl_destroy(evpl);

    if (failures) {
        printf("%d check(s) failed\n", failures);
        return 1;
    }

    printf("size table: all checks passed\n");
    return 0;
} /* main */
