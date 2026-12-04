// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "smb_samr.h"
#include "smb_dcerpc.h"
#include "smb_rpc_handles.h"
#include "samr_ndr.h"

/* SAMR interface 12345778-1234-abcd-ef00-0123456789ac v1.0 (note the trailing
 * ...ac, vs LSARPC's ...ab). */
static const dce_if_uuid_t SAMR_INTERFACE = {
    .if_uuid       = { 0x78, 0x57, 0x34, 0x12, 0x34, 0x12, 0xCD, 0xAB,
                       0xEF, 0x00, 0x01, 0x23, 0x45, 0x67, 0x89, 0xac },
    .if_vers_major = 1,
    .if_vers_minor = 0,
};

#define SAMR_OP_CONNECT            0
#define SAMR_OP_CLOSE              1
#define SAMR_OP_LOOKUPDOMAIN       5
#define SAMR_OP_ENUMDOMAINS        6
#define SAMR_OP_CONNECT2           21
#define SAMR_OP_CONNECT5           64

#define SAMR_STATUS_NO_SUCH_DOMAIN 0xC00000DF

#define SAMR_RPC_STUB_MAX          (65535 - (int) (sizeof(dce_common_t) + sizeof(dce_co_response_t)))

/* ---- helpers ---- */
static void
chimera_smb_samr_set_ustr(
    struct samr_String *s,
    const char         *utf8)
{
    s->length = (uint16_t) (strlen(utf8) * 2);
    s->size   = (uint16_t) (strlen(utf8) * 2);
    s->buffer = (char *) utf8;
} /* chimera_smb_samr_set_ustr */

/* BUILTIN domain SID S-1-5-32. */
static void
chimera_smb_samr_builtin_sid(struct ndr_sid *sid)
{
    memset(sid, 0, sizeof(*sid));
    sid->revision                = 1;
    sid->identifier_authority[5] = 5;
    sid->sub_authority_count     = 1;
    sid->sub_authority[0]        = 32;
} /* chimera_smb_samr_builtin_sid */

/* The server's account-domain (machine) SID S-1-5-21-X-Y-Z. */
static void
chimera_smb_samr_account_sid(
    struct ndr_sid                         *sid,
    const struct chimera_server_smb_shared *shared)
{
    memset(sid, 0, sizeof(*sid));
    sid->revision                = 1;
    sid->identifier_authority[5] = 5;
    sid->sub_authority_count     = 4;
    sid->sub_authority[0]        = 21;
    sid->sub_authority[1]        = shared->machine_domain_sub[0];
    sid->sub_authority[2]        = shared->machine_domain_sub[1];
    sid->sub_authority[3]        = shared->machine_domain_sub[2];
} /* chimera_smb_samr_account_sid */

/*
 * Business logic for the generated SAMR ops.  Read-only foundation: connect,
 * enumerate the server's two domains (the account domain named after the
 * server, and BUILTIN), and resolve a domain name to its SID.  Returns 0,
 * DCE_RC_FAULT_CONTEXT_MISMATCH when handed a handle the session does not hold
 * (smb_rpc_handles.h, the set the LSARPC service uses too), or
 * DCE_RC_FAULT_NO_MEMORY when the reply could not be built.
 */
static int
chimera_smb_samr_impl(
    int                                     opnum,
    const void                             *in,
    void                                   *out,
    struct ndr_dbuf                        *dbuf,
    struct chimera_smb_session             *session,
    const struct chimera_server_smb_shared *shared)
{
    const char *account_domain = shared->config.identity;

    (void) in;

    switch (opnum) {
        case SAMR_OP_CONNECT: {
            struct samr_Connect_out *o = out;
            if (chimera_smb_rpc_handle_open(session, o->connect_handle.uuid) != 0) {
                memset(&o->connect_handle, 0, sizeof(o->connect_handle));
                o->status = SAMR_STATUS_NO_SUCH_DOMAIN;
            } else {
                o->connect_handle.handle_type = 0;
                o->status                     = 0;
            }
            break;
        }
        case SAMR_OP_CONNECT2: {
            struct samr_Connect2_out *o = out;
            if (chimera_smb_rpc_handle_open(session, o->connect_handle.uuid) != 0) {
                memset(&o->connect_handle, 0, sizeof(o->connect_handle));
                o->status = SAMR_STATUS_NO_SUCH_DOMAIN;
            } else {
                o->connect_handle.handle_type = 0;
                o->status                     = 0;
            }
            break;
        }
        case SAMR_OP_CONNECT5: {
            struct samr_Connect5_out *o = out;
            if (chimera_smb_rpc_handle_open(session, o->connect_handle.uuid) != 0) {
                memset(&o->connect_handle, 0, sizeof(o->connect_handle));
                o->status = SAMR_STATUS_NO_SUCH_DOMAIN;
                break;
            }
            o->connect_handle.handle_type = 0;
            /* Echo a level-1 revision info (the version the client negotiated). */
            o->level_out                         = 1;
            o->info_out.level                    = 1;
            o->info_out.info1.client_version     = 1;
            o->info_out.info1.supported_features = 0;
            o->status                            = 0;
            break;
        }
        case SAMR_OP_CLOSE: {
            const struct samr_Close_in *li = in;
            struct samr_Close_out      *o  = out;
            if (!chimera_smb_rpc_handle_close(session, li->handle.uuid)) {
                return DCE_RC_FAULT_CONTEXT_MISMATCH;
            }
            o->handle.handle_type = 0;
            memset(o->handle.uuid, 0, sizeof(o->handle.uuid));
            o->status = 0;
            break;
        }
        case SAMR_OP_ENUMDOMAINS: {
            const struct samr_EnumDomains_in *li  = in;
            struct samr_EnumDomains_out      *o   = out;
            struct samr_SamArray             *sam = ndr_dbuf_alloc(dbuf, sizeof(*sam));
            struct samr_SamEntry             *e   = ndr_dbuf_alloc(dbuf, 2 * sizeof(*e));

            if (!chimera_smb_rpc_handle_valid(session, li->connect_handle.uuid)) {
                return DCE_RC_FAULT_CONTEXT_MISMATCH;
            }

            if (!sam || !e) {
                return DCE_RC_FAULT_NO_MEMORY;
            }

            e[0].idx = 0;
            chimera_smb_samr_set_ustr(&e[0].name, account_domain);
            e[1].idx = 0;
            chimera_smb_samr_set_ustr(&e[1].name, "Builtin");

            sam->count       = 2;
            sam->entries     = e;
            o->sam           = sam;
            o->num_entries   = 2;
            o->resume_handle = 0;
            o->status        = 0;
            break;
        }
        case SAMR_OP_LOOKUPDOMAIN: {
            const struct samr_LookupDomain_in *li  = in;
            struct samr_LookupDomain_out      *o   = out;
            const char                        *dom = li->domain_name.buffer;
            struct ndr_sid                    *sid;

            if (!chimera_smb_rpc_handle_valid(session, li->connect_handle.uuid)) {
                return DCE_RC_FAULT_CONTEXT_MISMATCH;
            }

            o->sid.sid = NULL;

            if (!dom) {
                o->status = SAMR_STATUS_NO_SUCH_DOMAIN;
                break;
            }

            sid = ndr_dbuf_alloc(dbuf, sizeof(*sid));
            if (!sid) {
                return DCE_RC_FAULT_NO_MEMORY;
            }

            if (strcasecmp(dom, "Builtin") == 0) {
                chimera_smb_samr_builtin_sid(sid);
                o->sid.sid = sid;
                o->status  = 0;
            } else if (strcasecmp(dom, account_domain) == 0) {
                chimera_smb_samr_account_sid(sid, shared);
                o->sid.sid = sid;
                o->status  = 0;
            } else {
                o->status = SAMR_STATUS_NO_SUCH_DOMAIN;
            }
            break;
        }
        default:
            break;
    } /* switch */

    return 0;
} /* chimera_smb_samr_impl */

static int
chimera_smb_samr_handler(
    int                       opnum,
    struct evpl_iovec_cursor *cursor,
    void                     *output,
    void                     *private_data)
{
    struct chimera_smb_request       *request = private_data;
    struct chimera_server_smb_shared *shared  = request->compound->thread->shared;
    const struct ndr_op_desc         *op;
    struct ndr_cursor                 c;
    struct ndr_writer                 w;
    struct ndr_dbuf                   dbuf;
    void                             *in, *out;
    int                               n;

    op = ndr_find_op(samr_op_table, samr_op_count, opnum);
    if (!op) {
        return -1;
    }

    ndr_cursor_init(&c, evpl_iovec_cursor_data(cursor),
                    cursor->iov->length - cursor->offset);
    ndr_dbuf_init(&dbuf, 4096);

    in  = ndr_dbuf_alloc(&dbuf, op->in_size);
    out = ndr_dbuf_alloc(&dbuf, op->out_size);

    /* Out of memory: there is no reply structure to fill, so the call fails
     * and the client gets a fault. */
    if (!in || !out) {
        ndr_dbuf_destroy(&dbuf);
        return DCE_RC_FAULT_NO_MEMORY;
    }

    op->pull_in(&c, in, &dbuf);
    n = chimera_smb_samr_impl(op->opnum, in, out, &dbuf,
                              request->session_handle->session, shared);

    if (n < 0) {
        ndr_dbuf_destroy(&dbuf);
        return n;
    }

    ndr_writer_init(&w, output, SAMR_RPC_STUB_MAX);
    n = op->push_out(&w, out);

    ndr_dbuf_destroy(&dbuf);
    return n;
} /* chimera_smb_samr_handler */

int
chimera_smb_samr_transceive(
    struct chimera_smb_request *request,
    struct evpl_iovec          *input_iov,
    int                         input_niov,
    struct evpl_iovec          *output_iov)
{
    const dce_rpc_iface_t iface = { &SAMR_INTERFACE, chimera_smb_samr_handler, request };
    int                   status;

    status = dce_rpc(&iface, 1, &request->pipe.open_file->rpc_assoc,
                     input_iov, input_niov, output_iov);

    if (status != 0) {
        chimera_smb_error("SAMR RPC transceive failed");
        return status;
    }

    return 0;
} /* chimera_smb_samr_transceive */
