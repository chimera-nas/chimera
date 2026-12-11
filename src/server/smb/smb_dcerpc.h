// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "common/compiler.h"
#include "common/misc.h"
#include "smb_internal.h"
#include "smb_string.h"

/* DCE/RPC common (connection-oriented) PDU types (ptype field) */
#define DCE_RPC_PTYPE_REQUEST            0x00     /* normal call request (stub data follows) */
#define DCE_RPC_PTYPE_PING               0x01     /* keepalive/probe (rare over SMB) */
#define DCE_RPC_PTYPE_RESPONSE           0x02     /* normal call response */
#define DCE_RPC_PTYPE_FAULT              0x03     /* call failed; carries nca_s_* status */

/* Handler negative-return sentinels selecting the DCE/RPC fault status emitted
 * by dce_rpc().  Any negative other than these yields the default
 * nca_s_op_rng_error (e.g. an unknown opnum returning -1). */
#define DCE_RC_FAULT_CONTEXT_MISMATCH    (-2)
#define DCE_RC_FAULT_NO_MEMORY           (-3)
/* Not returned by handlers: dce_rpc() uses it for a request on a presentation
 * context no bind accepted, or one whose interface the table passed in does
 * not have. */
#define DCE_RC_FAULT_UNKNOWN_IF          (-4)
#define DCE_RPC_PTYPE_WORKING            0x04     /* server is processing (progress hint) */
#define DCE_RPC_PTYPE_NOCALL             0x05     /* server didn’t match the call (legacy) */
#define DCE_RPC_PTYPE_REJECT             0x06     /* association/call rejected */
#define DCE_RPC_PTYPE_ACK                0x07     /* acknowledge (assoc mgmt) */
#define DCE_RPC_PTYPE_CL_CANCEL          0x08     /* client-initiated cancel */
#define DCE_RPC_PTYPE_FACK               0x09     /* fragment acknowledge */
#define DCE_RPC_PTYPE_CANCEL_ACK         0x0A     /* cancel acknowledged */

#define DCE_RPC_PTYPE_BIND               0x0B     /* presentation context negotiation request */
#define DCE_RPC_PTYPE_BIND_ACK           0x0C     /* presentation context negotiation accept */
#define DCE_RPC_PTYPE_BIND_NAK           0x0D     /* bind refused */
#define DCE_RPC_PTYPE_ALTER_CONTEXT      0x0E     /* add/alter presentation contexts */
#define DCE_RPC_PTYPE_ALTER_CONTEXT_RESP 0x0F     /* response to alter-context */

#define DCE_RPC_PTYPE_AUTH3              0x10     /* 3rd leg of some auth handshakes (e.g., NTLM) */
#define DCE_RPC_PTYPE_SHUTDOWN           0x11     /* server requests association shutdown */
#define DCE_RPC_PTYPE_CO_CANCEL          0x12     /* connection-oriented cancel (server) */
#define DCE_RPC_PTYPE_ORPHANED           0x13     /* server indicates call orphaned */

/* DCE/RPC common header flags (h->flags) */
#define DCE_RPC_FLAG_FIRST_FRAG          0x01
#define DCE_RPC_FLAG_LAST_FRAG           0x02
/* (others exist but FIRST/LAST are the big ones for reassembly) */

/* Data Representation (drep[0]) canonical values you’ll see on Windows */
#define DCE_RPC_DREP_INT_LITTLE          0x10     /* little-endian ints */
#define DCE_RPC_DREP_CHAR_ASCII          0x00
#define DCE_RPC_DREP_FLOAT_IEEE          0x00

/* 16-byte common header present on every DCE/RPC PDU */
#pragma pack(push, 1)
typedef struct {
    uint8_t  ver;            // = 5
    uint8_t  ver_minor;      // = 0
    uint8_t  ptype;          // 0x0B=Bind, 0x0C=BindAck, 0x00=Request, 0x02=Response, 0x03=Fault, ...
    uint8_t  flags;          // bit0 FIRST, bit1 LAST; also may carry "no frag" = FIRST|LAST
    uint8_t  drep[4];        // data rep: [0]=0x10 (little-endian ints, ASCII), usually 10 00 00 00
    uint16_t frag_len;       // total bytes of this fragment (header + body [+ auth])
    uint16_t auth_len;       // bytes of auth verifier (optional) at end of fragment
    uint32_t call_id;        // matches request/response/bind on a logical RPC call
} dce_common_t;
#pragma pack(pop)

/* Optional auth verifier trailer (present only if auth_len > 0 and usually 8-byte aligned) */
#pragma pack(push, 1)
typedef struct {
    uint8_t  auth_type;      // e.g., 0x0A = NTLMSSP, 0x09 = Kerberos, etc.
    uint8_t  auth_level;     // connect/integrity/privacy
    uint8_t  pad_len;        // padding up to 8-byte alignment before this
    uint8_t  reserved;
    uint32_t context_id;     // security context slot
    uint8_t  auth_value[];   // auth_len bytes total after the header
} dce_auth_t;
#pragma pack(pop)

/* DCE/RPC Bind PDU body (immediately follows dce_common_t) */
#pragma pack(push, 1)
typedef struct {
    uint16_t max_xmit_frag;   // client transmit frag size (e.g., 4280)
    uint16_t max_recv_frag;   // client receive frag size
    uint32_t assoc_group_id;  // 0 or existing assoc group
    uint8_t  num_ctx_items;   // number of presentation context items
    uint8_t  _pad;            // must pad so the next is 2-byte aligned
    uint16_t _pad2;           // must pad so the next is 2-byte aligned
    // then: num_ctx_items * p_cont_elem_t
} dce_bind_t;
#pragma pack(pop)

/* Presentation context element: which interface UUID/version and transfer syntaxes (e.g., NDR) */
#pragma pack(push, 1)
typedef struct {
    uint16_t p_cont_id;       // p_context_id_t is a 16-bit value (DCE C706 12.6.3.1)
    uint8_t  n_transfer_syn;  // usually 1
    uint8_t  reserved;
    uint8_t  if_uuid[16];     // interface UUID (e.g., LSARPC = 12345778-1234-abcd-ef00-0123456789ab)
    uint16_t if_vers_major;   // e.g., 0 or 1
    uint16_t if_vers_minor;   // minor
    // then: n_transfer_syn * p_syntax_id_t
} p_cont_elem_t;
#pragma pack(pop)

/* Transfer syntax (e.g., NDR32 UUID 8a885d04-1ceb-11c9-9fe8-08002b104860 v2.0) */
#pragma pack(push, 1)
typedef struct {
    uint8_t  ts_uuid[16];
    uint32_t ts_version;      // major<<16 | minor (e.g., 2<<16 | 0)
} p_syntax_id_t;
#pragma pack(pop)

/* Interface UUID and version */
#pragma pack(push, 1)
typedef struct {
    uint8_t  if_uuid[16];
    uint16_t if_vers_major;
    uint16_t if_vers_minor;
} dce_if_uuid_t;
#pragma pack(pop)


static const p_syntax_id_t NDR32_SYNTAX = {
    .ts_uuid    = { 0x04, 0x5d, 0x88, 0x8a, 0xeb, 0x1c, 0xc9, 0x11, 0x9f, 0xe8, 0x08, 0x00, 0x2b, 0x10, 0x48, 0x60 },
    .ts_version = 2,
};

/* DCE/RPC BindAck PDU body */
#pragma pack(push, 1)
typedef struct {
    uint16_t max_xmit_frag;   // server's max xmit
    uint16_t max_recv_frag;   // server's max recv
    uint32_t assoc_group_id;  // assigned group id
    /* secondary address: counted ASCII string (port/endpoint), always empty string
     * in SMB so we just return zero bytes plus NULL and a pad byte
     */
    uint16_t sec_addr_len;
    uint16_t sec_addr;

    // followed by:
    // uint32_t num_results;
    // num_results * p_result_t
} dce_bind_ack_t;
#pragma pack(pop)

#pragma pack(push, 1)
typedef struct {
    uint8_t  num_results;
    uint8_t  _pad;
    uint16_t _pad2;
} p_result_list_t;
#pragma pack(pop)

/* One presentation result per context offered in the Bind */
#pragma pack(push, 1)
typedef struct {
    uint16_t      result;     // 0 = acceptance, 2 = provider rejection, 3 = negotiation failure
    uint16_t      reason;     // 0 = not specified (on accept) or reason code on failure
    p_syntax_id_t transfer_syntax_accepted; // usually NDR
} p_result_t;
#pragma pack(pop)


/* ------- REQUEST PDU body (immediately after dce_co_hdr_t) ------- */
#pragma pack(push, 1)
typedef struct {
    uint32_t alloc_hint;   /* total stub bytes expected for this call (may exceed this fragment) */
    uint16_t p_cont_id;    /* presentation context id accepted in Bind/Ack */
    uint16_t opnum;        /* operation number within the interface */

    /* OPTIONAL (present only if header.flags has DCE_CO_FLAG_OBJECT_UUID set): */
    /* uint8_t object_uuid[16]; */

    /* Then: NDR-encoded parameters ("stub data"); may be fragmented. */
    /* Then: optional auth verifier trailer (see dce_auth_t) if hdr.auth_len > 0. */
} dce_co_request_t;
#pragma pack(pop)

/* ------- RESPONSE PDU body (immediately after dce_co_hdr_t) ------- */
#pragma pack(push, 1)
typedef struct {
    uint32_t alloc_hint;   /* total stub bytes returned (or remaining), advisory */
    uint16_t p_cont_id;    /* echoes request's context id */
    uint8_t  cancel_count; /* usually 0 */
    uint8_t  reserved;     /* 0 */

    /* Then: NDR-encoded return values/out parameters ("stub data"). */
    /* Then: optional auth verifier trailer if hdr.auth_len > 0. */
} dce_co_response_t;
#pragma pack(pop)

typedef int (*dce_rpc_handler_t)(
    int                       opnum,
    struct evpl_iovec_cursor *cursor,
    void                     *output,
    void                     *private_data);

/* One interface a pipe serves: its identity, and the handler its calls go to
 * with that handler's private data. */
typedef struct {
    const dce_if_uuid_t *if_uuid;
    dce_rpc_handler_t    handler;
    void                *private_data;
} dce_rpc_iface_t;

/*
 * Run one PDU through a pipe serving the `nifaces` interfaces in `ifaces`.
 * A bind or alter-context accepts a context that names one of them over NDR32
 * -- unless its id is held for another interface or the table is full -- and
 * records it in `assoc`, which lives as long as the pipe; `assoc` changes only
 * when the whole PDU parses.  A request goes to the interface its
 * p_cont_id selected.  The table must list the interfaces in the same order on
 * every call for a pipe: `assoc` names them by index.
 */
static inline int
dce_rpc(
    const dce_rpc_iface_t        *ifaces,
    int                           nifaces,
    struct chimera_smb_rpc_assoc *assoc,
    struct evpl_iovec            *input_iov,
    int                           input_niov,
    struct evpl_iovec            *output_iov)
{
    struct evpl_iovec_cursor     input_cursor;
    struct chimera_smb_rpc_assoc staged;
    static char                  no_stub;
    struct evpl_iovec            no_stub_iov = { .data = &no_stub };
    dce_common_t                 request_common, *reply_common;
    dce_bind_t                   request_bind;
    dce_bind_ack_t              *reply_bind_ack;
    dce_co_request_t             request_call;
    dce_co_response_t           *reply_call;
    p_cont_elem_t                request_cont_elem;
    p_result_list_t             *reply_result_list;
    p_result_t                  *reply_result;
    const dce_rpc_iface_t       *iface;
    uint32_t                     i;
    void                        *outputp = output_iov->data;
    int                          rc;

    evpl_iovec_cursor_init(&input_cursor, input_iov, input_niov);

    rc = evpl_iovec_cursor_get_blob(&input_cursor, &request_common, sizeof(dce_common_t));

    if (unlikely(rc != 0)) {
        chimera_smb_error("failed to get DCE RPC common header");
        return -1;
    }

    if (unlikely(request_common.ver != 5 || request_common.ver_minor != 0)) {
        chimera_smb_error("invalid DCE RPC version");
        return -1;
    }

    if (unlikely(request_common.drep[0] != 0x10)) {
        chimera_smb_error("invalid DCE RPC data representation");
        return -1;
    }

    if (unlikely(request_common.flags != (DCE_RPC_FLAG_FIRST_FRAG | DCE_RPC_FLAG_LAST_FRAG))) {
        chimera_smb_error("invalid DCE RPC flags, only support single fragment");
        return -1;
    }


    reply_common = outputp;
    outputp      = (char *) outputp + sizeof(dce_common_t);

    reply_common->ver       = 5;
    reply_common->ver_minor = 0;
    reply_common->flags     = DCE_RPC_FLAG_FIRST_FRAG | DCE_RPC_FLAG_LAST_FRAG;
    reply_common->drep[0]   = 0x10;
    reply_common->drep[1]   = 0x00;
    reply_common->drep[2]   = 0x00;
    reply_common->drep[3]   = 0x00;
    reply_common->auth_len  = 0;
    reply_common->call_id   = request_common.call_id;

    switch (request_common.ptype) {
        case DCE_RPC_PTYPE_BIND:
        case DCE_RPC_PTYPE_ALTER_CONTEXT:

            /* An alter-context (C706 12.6.4.1) offers more presentation
             * contexts on an existing association -- Windows adds DSSETUP to
             * an LSA pipe this way -- and is answered like a bind, with the
             * same layout. */
            reply_common->ptype = request_common.ptype == DCE_RPC_PTYPE_BIND ?
                DCE_RPC_PTYPE_BIND_ACK : DCE_RPC_PTYPE_ALTER_CONTEXT_RESP;

            reply_bind_ack = outputp;
            outputp        = (char *) outputp + sizeof(dce_bind_ack_t);

            reply_bind_ack->max_xmit_frag = 65535;
            reply_bind_ack->max_recv_frag = 65535;
            reply_bind_ack->sec_addr_len  = 0;
            reply_bind_ack->sec_addr      = 0;

            rc = evpl_iovec_cursor_get_blob(&input_cursor, &request_bind, sizeof(dce_bind_t));

            if (unlikely(rc != 0)) {
                chimera_smb_error("failed to get DCE RPC bind");
                return -1;
            }

            /* C706 12.6.4.4: a bind carrying assoc_group_id 0 asks the server to
             * open a new association group, and the bind_ack names the group the
             * connection now belongs to.  Zero is not a group id -- it is the
             * "allocate one" request -- and the Windows RPC runtime fails the bind
             * with RPC_S_PROTOCOL_ERROR when it comes back (Explorer and `net view`
             * then report "A remote procedure call (RPC) protocol error occurred"
             * without ever sending the NetShareEnumAll).  Samba's rpcclient does
             * not check, which is how a zero id went unnoticed.  Echo a group the
             * client already holds, otherwise hand out the fixed id Windows NT
             * used and Samba and ksmbd reply with for a fresh group. */
            reply_bind_ack->assoc_group_id = request_bind.assoc_group_id ?
                request_bind.assoc_group_id : 0x53f0;

            reply_result_list = outputp;
            outputp           = (char *) outputp + sizeof(p_result_list_t);

            /* DCE/RPC 1.1: the bind-ack carries one presentation result per
             * context the client offered, in order.  Real clients (Windows,
             * Samba) send several -- e.g. NDR32, NDR64, and the bind-time
             * feature-negotiation pseudo-syntax -- so we must walk every
             * context (skipping its transfer-syntax list, 20 bytes each) and
             * answer each: accept those offering one of our interfaces over
             * NDR32, reject the rest.  (Returning a single result, or failing
             * to skip the transfer syntaxes, desynchronises the parse and
             * drops the connection.) */
            reply_result_list->num_results = request_bind.num_ctx_items;
            reply_result_list->_pad        = 0;
            reply_result_list->_pad2       = 0;

            /* A bind opens the association: it starts with no contexts.  An
             * alter-context adds to the ones it has.  The contexts are staged
             * and kept only once every one of them parsed, so a PDU that is
             * cut short leaves the association as it was. */
            staged = *assoc;
            if (request_common.ptype == DCE_RPC_PTYPE_BIND) {
                staged.ncontexts = 0;
            }

            for (i = 0; i < request_bind.num_ctx_items; i++) {
                p_syntax_id_t ts;
                int           j, k, iface_idx = -1, have_ndr32 = 0, reason;
                uint32_t      slot;

                rc = evpl_iovec_cursor_get_blob(&input_cursor, &request_cont_elem, sizeof(p_cont_elem_t));

                if (unlikely(rc != 0)) {
                    chimera_smb_error("failed to get DCE RPC cont elem");
                    return -1;
                }

                for (k = 0; k < nifaces; k++) {
                    if (memcmp(request_cont_elem.if_uuid, ifaces[k].if_uuid->if_uuid, 16) == 0 &&
                        request_cont_elem.if_vers_major == ifaces[k].if_uuid->if_vers_major &&
                        request_cont_elem.if_vers_minor == ifaces[k].if_uuid->if_vers_minor) {
                        iface_idx = k;
                        break;
                    }
                }

                for (j = 0; j < request_cont_elem.n_transfer_syn; j++) {
                    rc = evpl_iovec_cursor_get_blob(&input_cursor, &ts, sizeof(p_syntax_id_t));

                    if (unlikely(rc != 0)) {
                        chimera_smb_error("failed to get DCE RPC transfer syntax");
                        return -1;
                    }

                    if (memcmp(ts.ts_uuid, NDR32_SYNTAX.ts_uuid, 16) == 0) {
                        have_ndr32 = 1;
                    }
                }

                reply_result = outputp;
                outputp      = (char *) outputp + sizeof(p_result_t);

                /* A context id the association already holds stays with the
                 * interface it was accepted for: offered again for that
                 * interface it is accepted and nothing changes; offered for
                 * another it is refused.  (Samba fails the whole PDU instead:
                 * a bind_nak for a bind, a protocol-error fault and a
                 * disconnect for an alter-context.) */
                for (slot = 0; slot < staged.ncontexts; slot++) {
                    if (staged.contexts[slot].p_cont_id == request_cont_elem.p_cont_id) {
                        break;
                    }
                }

                /* The provider rejection reason, or -1 to accept: abstract
                 * syntax (1) or transfer syntaxes (2) not supported, the id
                 * held for another interface (0, not specified), or the
                 * context table full (3, local limit exceeded). */
                if (iface_idx < 0) {
                    reason = 1;
                } else if (!have_ndr32) {
                    reason = 2;
                } else if (slot < staged.ncontexts) {
                    reason = staged.contexts[slot].iface == iface_idx ? -1 : 0;
                } else {
                    reason = slot < CHIMERA_SMB_RPC_MAX_CONTEXTS ? -1 : 3;
                }

                if (reason < 0) {
                    staged.contexts[slot].p_cont_id = request_cont_elem.p_cont_id;
                    staged.contexts[slot].iface     = (uint16_t) iface_idx;
                    if (slot == staged.ncontexts) {
                        staged.ncontexts++;
                    }

                    reply_result->result                   = 0; /* acceptance */
                    reply_result->reason                   = 0;
                    reply_result->transfer_syntax_accepted = NDR32_SYNTAX;
                } else {
                    reply_result->result = 2;
                    reply_result->reason = (uint16_t) reason;
                    memset(&reply_result->transfer_syntax_accepted, 0, sizeof(p_syntax_id_t));
                }
            }

            *assoc = staged;

            reply_common->frag_len = (uint16_t) ((char *) outputp - (char *) reply_common);

            break;
        case DCE_RPC_PTYPE_REQUEST:

            rc = evpl_iovec_cursor_get_blob(&input_cursor, &request_call, sizeof(dce_co_request_t));

            if (unlikely(rc != 0)) {
                chimera_smb_error("failed to get DCE RPC request");
                return -1;
            }

            reply_common->ptype    = DCE_RPC_PTYPE_RESPONSE;
            reply_common->frag_len = sizeof(*reply_common) + sizeof(*reply_call);

            reply_call = outputp;
            outputp    = (char *) outputp + sizeof(dce_co_response_t);

            reply_call->alloc_hint   = 0;
            reply_call->p_cont_id    = request_call.p_cont_id;
            reply_call->cancel_count = 0;
            reply_call->reserved     = 0;

            /* The interface is the one the request's context selected.  An
             * index this table does not have (`assoc` recorded against a
             * longer one) selects none. */
            iface = NULL;
            for (i = 0; i < assoc->ncontexts; i++) {
                if (assoc->contexts[i].p_cont_id == request_call.p_cont_id) {
                    if (assoc->contexts[i].iface < nifaces) {
                        iface = &ifaces[assoc->contexts[i].iface];
                    }
                    break;
                }
            }

            /* A request with no stub leaves the cursor past the last iovec;
             * the handler reads the cursor's iovec, so it gets an empty one. */
            if (input_cursor.niov == 0) {
                evpl_iovec_cursor_init(&input_cursor, &no_stub_iov, 1);
            }

            rc = iface ? iface->handler(request_call.opnum, &input_cursor, outputp,
                                        iface->private_data)
                       : DCE_RC_FAULT_UNKNOWN_IF;

            if (unlikely(rc < 0)) {
                /* A failed call replies with a DCE/RPC fault rather than dropping
                 * the connection, so the client receives a clean nca_s_* status
                 * and the association stays usable.  The handler selects the
                 * fault via its negative return: DCE_RC_FAULT_CONTEXT_MISMATCH
                 * (a bad/foreign context handle) maps to
                 * nca_s_fault_context_mismatch, DCE_RC_FAULT_NO_MEMORY (the
                 * call could not allocate its request or reply) to
                 * nca_s_fault_remote_no_memory; anything else (e.g. an unknown
                 * opnum) to nca_s_op_rng_error.  A request on a context no bind
                 * accepted reaches no handler and gets nca_s_unknown_if.  The
                 * response header already written
                 * (alloc_hint/p_cont_id/cancel_count/reserved) matches the fault
                 * PDU's leading fields; append the status + a reserved word. */
                uint32_t *faultp = outputp;

                reply_common->ptype = DCE_RPC_PTYPE_FAULT;
                faultp[0]           = (rc == DCE_RC_FAULT_CONTEXT_MISMATCH)
                                      ? 0x1C00001A  /* nca_s_fault_context_mismatch */
                                      : (rc == DCE_RC_FAULT_NO_MEMORY)
                                      ? 0x1C00001B  /* nca_s_fault_remote_no_memory */
                                      : (rc == DCE_RC_FAULT_UNKNOWN_IF)
                                      ? 0x1C010003  /* nca_s_unknown_if */
                                      : 0x1C010002; /* nca_s_op_rng_error */
                faultp[1] = 0;                    /* reserved / pad */
                outputp   = (char *) outputp + 2 * sizeof(uint32_t);

                reply_call->alloc_hint = 0;
                reply_common->frag_len = (uint16_t) ((char *) outputp - (char *) reply_common);

                output_iov->length = (char *) outputp - (char *) output_iov->data;
                return 0;
            }

            reply_call->alloc_hint = rc;

            reply_common->frag_len += rc;
            outputp                 = (char *) outputp + rc;

            break;
        default:
            chimera_smb_error("invalid DCE RPC type");
            return -1;
    } // switch

    output_iov->length = (char *) outputp - (char *) output_iov->data;

    return 0;
} // dce_rpc

