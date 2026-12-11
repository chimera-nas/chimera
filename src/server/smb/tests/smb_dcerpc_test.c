// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * DCE/RPC bind handling (smb_dcerpc.h): the bind_ack a Windows RPC client
 * requires, the fault a failed call is answered with, the dispatch of a
 * request to the interface its presentation context selected, on a pipe that
 * serves more than one interface, and the association a bind or alter-context
 * leaves behind, whole or cut short.  Drives dce_rpc() directly with
 * hand-built PDUs on stack buffers; no server, no evpl instance.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include "common/test_host.h"
#include "common/evpl_iovec_cursor.h"
#include "server/smb/smb_dcerpc.h"

static int                 passed = 0;
static int                 failed = 0;

#define CHECK(cond, name) do { \
            if (cond) { fprintf(stderr, "  PASS: %s\n", name); passed++; } \
            else { fprintf(stderr, "  FAIL: %s (%s:%d)\n", name, __FILE__, __LINE__); failed++; } \
} while (0)

/* srvsvc 4b324fc8-1670-01d3-1278-5a47bf6ee188 v3.0, as smb_srvsvc.c declares it. */
static const dce_if_uuid_t SRVSVC_IF = {
    .if_uuid       = { 0xc8, 0x4f, 0x32, 0x4b, 0x70, 0x16, 0xd3, 0x01,
                       0x12, 0x78, 0x5a, 0x47, 0xbf, 0x6e, 0xe1, 0x88 },
    .if_vers_major = 3,
    .if_vers_minor = 0,
};

/* lsarpc 12345778-1234-abcd-ef00-0123456789ab v0.0 and dssetup
 * 3919286a-b10c-11d0-9ba8-00c04fd92ef5 v0.0: the two interfaces the lsarpc
 * pipe serves. */
static const dce_if_uuid_t LSA_IF = {
    .if_uuid       = { 0x78, 0x57, 0x34, 0x12, 0x34, 0x12, 0xcd, 0xab,
                       0xef, 0x00, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab },
    .if_vers_major = 0,
    .if_vers_minor = 0,
};

static const dce_if_uuid_t DSSETUP_IF = {
    .if_uuid       = { 0x6a, 0x28, 0x19, 0x39, 0x0c, 0xb1, 0xd0, 0x11,
                       0x9b, 0xa8, 0x00, 0xc0, 0x4f, 0xd9, 0x2e, 0xf5 },
    .if_vers_major = 0,
    .if_vers_minor = 0,
};

static const p_syntax_id_t NDR64_SYNTAX = {
    .ts_uuid    = { 0x33, 0x05, 0x71, 0x71, 0xba, 0xbe, 0x37, 0x49,
                    0x83, 0x19, 0xb5, 0xdb, 0xef, 0x9c, 0xcc, 0x36 },
    .ts_version = 1,
};

/* Bind-time feature negotiation pseudo-syntax 6cb71c2c-9812-4540-0300-000000000000
 * v1 with the two feature bits Windows sets. */
static const p_syntax_id_t BIND_TIME_SYNTAX = {
    .ts_uuid    = { 0x2c, 0x1c, 0xb7, 0x6c, 0x12, 0x98, 0x40, 0x45,
                    0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00 },
    .ts_version = 1,
};

#define NCA_S_UNKNOWN_IF 0x1C010003

static int
never_called(
    int                       opnum,
    struct evpl_iovec_cursor *cursor,
    void                     *output,
    void                     *private_data)
{
    (void) opnum;
    (void) cursor;
    (void) output;
    (void) private_data;
    return -1;
} /* never_called */

/* A handler that fails the call the way its private_data says. */
static int
fails_with(
    int                       opnum,
    struct evpl_iovec_cursor *cursor,
    void                     *output,
    void                     *private_data)
{
    (void) opnum;
    (void) cursor;
    (void) output;
    return *(int *) private_data;
} /* fails_with */

/* A handler that counts its calls in its private_data and replies with one
 * stub byte carrying the opnum. */
static int
counts_calls(
    int                       opnum,
    struct evpl_iovec_cursor *cursor,
    void                     *output,
    void                     *private_data)
{
    (void) cursor;
    (*(int *) private_data)++;
    *(uint8_t *) output = (uint8_t) opnum;
    return 1;
} /* counts_calls */

/* A handler that reads its stub the way the interface handlers do -- the
 * bytes left in the cursor's iovec -- and stores their count in its
 * private_data. */
static int
reads_stub(
    int                       opnum,
    struct evpl_iovec_cursor *cursor,
    void                     *output,
    void                     *private_data)
{
    const uint8_t *stub = evpl_iovec_cursor_data(cursor);
    int            len  = (int) cursor->iov->length - cursor->offset;
    int            i, sum = 0;

    (void) opnum;
    for (i = 0; i < len; i++) {
        sum += stub[i];
    }
    *(int *) private_data = len;
    *(uint8_t *) output   = (uint8_t) sum;
    return 1;
} /* reads_stub */

/* Room for a bind PDU: header, bind body, and up to one context more than
 * the association holds, each with one transfer syntax. */
#define TEST_BIND_MAX (sizeof(dce_common_t) + sizeof(dce_bind_t) +             \
                       (CHIMERA_SMB_RPC_MAX_CONTEXTS + 1) *                   \
                       (sizeof(p_cont_elem_t) + sizeof(p_syntax_id_t)))

/* One presentation context offered in a bind. */
struct test_ctx {
    uint16_t             p_cont_id;
    const dce_if_uuid_t *iface;
    const p_syntax_id_t *ts;
};

/* A bind, or with ptype DCE_RPC_PTYPE_ALTER_CONTEXT an alter-context: the
 * two share their layout. */
static size_t
build_bind_ptype(
    uint8_t                ptype,
    uint8_t               *buf,
    uint32_t               assoc_group_id,
    const struct test_ctx *ctxs,
    int                    nctx)
{
    dce_common_t *hdr  = (dce_common_t *) buf;
    dce_bind_t   *bind = (dce_bind_t *) (buf + sizeof(*hdr));
    uint8_t      *p    = buf + sizeof(*hdr) + sizeof(*bind);
    int           i;

    memset(buf, 0, TEST_BIND_MAX);
    hdr->ver       = 5;
    hdr->ver_minor = 0;
    hdr->ptype     = ptype;
    hdr->flags     = DCE_RPC_FLAG_FIRST_FRAG | DCE_RPC_FLAG_LAST_FRAG;
    hdr->drep[0]   = 0x10;
    hdr->call_id   = 2;

    bind->max_xmit_frag  = 4280;
    bind->max_recv_frag  = 4280;
    bind->assoc_group_id = assoc_group_id;
    bind->num_ctx_items  = (uint8_t) nctx;

    for (i = 0; i < nctx; i++) {
        p_cont_elem_t *ce = (p_cont_elem_t *) p;
        memset(ce, 0, sizeof(*ce));
        ce->p_cont_id      = ctxs[i].p_cont_id;
        ce->n_transfer_syn = 1;
        memcpy(ce->if_uuid, ctxs[i].iface->if_uuid, 16);
        ce->if_vers_major = ctxs[i].iface->if_vers_major;
        ce->if_vers_minor = ctxs[i].iface->if_vers_minor;
        p                += sizeof(*ce);
        memcpy(p, ctxs[i].ts, sizeof(p_syntax_id_t));
        p += sizeof(p_syntax_id_t);
    }

    hdr->frag_len = (uint16_t) (p - buf);
    return (size_t) (p - buf);
} /* build_bind_ptype */

/* Run one bind (or alter-context) through dce_rpc for a pipe serving
 * `ifaces`, with its last `cut` bytes left off; the reply goes to `out`
 * (zeroed first, so a failed call leaves defined bytes). */
static int
run_bind_cut(
    uint8_t                       ptype,
    const dce_rpc_iface_t        *ifaces,
    int                           nifaces,
    struct chimera_smb_rpc_assoc *assoc,
    uint32_t                      assoc_group_id,
    const struct test_ctx        *ctxs,
    int                           nctx,
    size_t                        cut,
    uint8_t                      *out,
    size_t                       *out_len)
{
    uint8_t           in[TEST_BIND_MAX];
    size_t            in_len  = build_bind_ptype(ptype, in, assoc_group_id, ctxs, nctx);
    struct evpl_iovec in_iov  = { .data = in, .length = (unsigned int) (in_len - cut) };
    struct evpl_iovec out_iov = { .data = out, .length = 65535 };
    int               rc;

    memset(out, 0, 65535);
    rc       = dce_rpc(ifaces, nifaces, assoc, &in_iov, 1, &out_iov);
    *out_len = out_iov.length;
    return rc;
} /* run_bind_cut */

static int
run_bind_ptype(
    uint8_t                       ptype,
    const dce_rpc_iface_t        *ifaces,
    int                           nifaces,
    struct chimera_smb_rpc_assoc *assoc,
    uint32_t                      assoc_group_id,
    const struct test_ctx        *ctxs,
    int                           nctx,
    uint8_t                      *out,
    size_t                       *out_len)
{
    return run_bind_cut(ptype, ifaces, nifaces, assoc, assoc_group_id, ctxs, nctx, 0,
                        out, out_len);
} /* run_bind_ptype */

static int
run_bind(
    const dce_rpc_iface_t        *ifaces,
    int                           nifaces,
    struct chimera_smb_rpc_assoc *assoc,
    uint32_t                      assoc_group_id,
    const struct test_ctx        *ctxs,
    int                           nctx,
    uint8_t                      *out,
    size_t                       *out_len)
{
    return run_bind_ptype(DCE_RPC_PTYPE_BIND, ifaces, nifaces, assoc, assoc_group_id,
                          ctxs, nctx, out, out_len);
} /* run_bind */

#define TEST_STUB_MAX 64

/* The p_cont_id of the last response or fault run_request_stub received. */
static uint16_t last_reply_cont_id;

/* Send one request on context `p_cont_id` carrying `stub_len` bytes of stub,
 * in one iovec that ends where the PDU does; the reply's packet type goes to
 * *ptype and its first stub word (the fault status, for a fault) is
 * returned.  0 with *ptype 0xff when dce_rpc failed. */
static uint32_t
run_request_stub(
    const dce_rpc_iface_t        *ifaces,
    int                           nifaces,
    struct chimera_smb_rpc_assoc *assoc,
    uint16_t                      p_cont_id,
    uint16_t                      opnum,
    const uint8_t                *stub,
    size_t                        stub_len,
    uint8_t                      *ptype,
    size_t                       *out_len)
{
    uint8_t           in[sizeof(dce_common_t) + sizeof(dce_co_request_t) + TEST_STUB_MAX];
    uint8_t           out[65535];
    size_t            in_len  = sizeof(dce_common_t) + sizeof(dce_co_request_t) + stub_len;
    dce_common_t     *hdr     = (dce_common_t *) in;
    dce_co_request_t *req     = (dce_co_request_t *) (in + sizeof(*hdr));
    struct evpl_iovec in_iov  = { .data = in, .length = (unsigned int) in_len };
    struct evpl_iovec out_iov = { .data = out, .length = sizeof(out) };
    uint32_t          status;

    memset(in, 0, sizeof(in));
    memset(out, 0, sizeof(out));
    hdr->ver       = 5;
    hdr->ver_minor = 0;
    hdr->ptype     = DCE_RPC_PTYPE_REQUEST;
    hdr->flags     = DCE_RPC_FLAG_FIRST_FRAG | DCE_RPC_FLAG_LAST_FRAG;
    hdr->drep[0]   = 0x10;
    hdr->frag_len  = (uint16_t) in_len;
    hdr->call_id   = 7;
    req->p_cont_id = p_cont_id;
    req->opnum     = opnum;
    if (stub_len) {
        memcpy(req + 1, stub, stub_len);
    }

    *ptype   = 0xff;
    *out_len = 0;
    if (dce_rpc(ifaces, nifaces, assoc, &in_iov, 1, &out_iov) != 0) {
        return 0;
    }

    *ptype             = ((dce_common_t *) out)->ptype;
    *out_len           = out_iov.length;
    last_reply_cont_id = ((dce_co_response_t *) (out + sizeof(dce_common_t)))->p_cont_id;
    memcpy(&status, out + sizeof(dce_common_t) + sizeof(dce_co_response_t),
           sizeof(status));
    return status;
} /* run_request_stub */

static uint32_t
run_request(
    const dce_rpc_iface_t        *ifaces,
    int                           nifaces,
    struct chimera_smb_rpc_assoc *assoc,
    uint16_t                      p_cont_id,
    uint16_t                      opnum,
    uint8_t                      *ptype,
    size_t                       *out_len)
{
    return run_request_stub(ifaces, nifaces, assoc, p_cont_id, opnum, NULL, 0, ptype, out_len);
} /* run_request */

/* Is `out` a whole bind_ack or alter_context_resp, of type `ptype`, with
 * `nresults` results?  A PDU dce_rpc failed leaves `out` zeroed, which would
 * otherwise read as results of acceptance. */
static int
context_reply_is(
    const uint8_t *out,
    size_t         out_len,
    uint8_t        ptype,
    int            nresults)
{
    const dce_common_t    *hdr  = (const dce_common_t *) out;
    const p_result_list_t *list = (const p_result_list_t *) (out + sizeof(*hdr) +
                                                             sizeof(dce_bind_ack_t));

    return hdr->ptype == ptype && hdr->frag_len == out_len &&
           list->num_results == nresults &&
           out_len == sizeof(*hdr) + sizeof(dce_bind_ack_t) + sizeof(*list) +
           (size_t) nresults * sizeof(p_result_t);
} /* context_reply_is */

/* The bind Windows sends for one interface: three contexts, one transfer
 * syntax each (NDR32, NDR64, bind-time features). */
static void
windows_bind_ctxs(
    const dce_if_uuid_t *iface,
    struct test_ctx     *ctxs)
{
    const p_syntax_id_t *ts[3] = { &NDR32_SYNTAX, &NDR64_SYNTAX, &BIND_TIME_SYNTAX };
    int                  i;

    for (i = 0; i < 3; i++) {
        ctxs[i].p_cont_id = (uint16_t) i;
        ctxs[i].iface     = iface;
        ctxs[i].ts        = ts[i];
    }
} /* windows_bind_ctxs */

static void
set_ctx(
    struct test_ctx     *ctx,
    uint16_t             p_cont_id,
    const dce_if_uuid_t *iface,
    const p_syntax_id_t *ts)
{
    ctx->p_cont_id = p_cont_id;
    ctx->iface     = iface;
    ctx->ts        = ts;
} /* set_ctx */

/* The lsarpc pipe's interface table, LSA then DSSETUP, each handler counting
 * its calls. */
static void
lsarpc_ifaces(
    dce_rpc_iface_t *ifaces,
    int             *lsa_calls,
    int             *ds_calls)
{
    ifaces[0].if_uuid      = &LSA_IF;
    ifaces[0].handler      = counts_calls;
    ifaces[0].private_data = lsa_calls;
    ifaces[1].if_uuid      = &DSSETUP_IF;
    ifaces[1].handler      = counts_calls;
    ifaces[1].private_data = ds_calls;
} /* lsarpc_ifaces */

static void
test_bind_ack_names_a_group(void)
{
    const dce_rpc_iface_t        srvsvc = { &SRVSVC_IF, never_called, NULL };
    struct chimera_smb_rpc_assoc assoc  = { 0 };
    struct test_ctx              ctxs[3];
    uint8_t                      out[65535];
    size_t                       out_len = 0;
    dce_common_t                *hdr;
    dce_bind_ack_t              *ack;
    p_result_list_t             *list;
    p_result_t                  *res;

    fprintf(stderr, "\nbind with assoc_group_id 0...\n");
    windows_bind_ctxs(&SRVSVC_IF, ctxs);
    if (run_bind(&srvsvc, 1, &assoc, 0, ctxs, 3, out, &out_len) != 0) {
        CHECK(0, "dce_rpc accepts the bind");
        return;
    }
    CHECK(1, "dce_rpc accepts the bind");

    hdr  = (dce_common_t *) out;
    ack  = (dce_bind_ack_t *) (out + sizeof(*hdr));
    list = (p_result_list_t *) (out + sizeof(*hdr) + sizeof(*ack));
    res  = (p_result_t *) (list + 1);

    CHECK(hdr->ptype == DCE_RPC_PTYPE_BIND_ACK, "reply is a bind_ack");
    CHECK(hdr->call_id == 2, "call_id echoed");
    CHECK(hdr->frag_len == out_len, "frag_len matches the bytes produced");
    CHECK(ack->assoc_group_id != 0, "bind_ack names a non-zero association group");
    CHECK(list->num_results == 3, "one result per offered context");
    CHECK(res[0].result == 0 &&
          memcmp(res[0].transfer_syntax_accepted.ts_uuid, NDR32_SYNTAX.ts_uuid, 16) == 0,
          "NDR32 context accepted");
    CHECK(res[1].result == 2, "NDR64 context rejected");
    CHECK(res[2].result != 0, "feature negotiation context not accepted as a transfer syntax");
    CHECK(assoc.ncontexts == 1, "only the accepted context is recorded");
} /* test_bind_ack_names_a_group */

static void
test_bind_ack_echoes_client_group(void)
{
    const dce_rpc_iface_t        srvsvc = { &SRVSVC_IF, never_called, NULL };
    struct chimera_smb_rpc_assoc assoc  = { 0 };
    struct test_ctx              ctxs[3];
    uint8_t                      out[65535];
    size_t                       out_len = 0;
    dce_bind_ack_t              *ack;

    fprintf(stderr, "\nbind with assoc_group_id 0x1234...\n");
    windows_bind_ctxs(&SRVSVC_IF, ctxs);
    if (run_bind(&srvsvc, 1, &assoc, 0x1234, ctxs, 3, out, &out_len) != 0) {
        CHECK(0, "dce_rpc accepts the bind");
        return;
    }
    CHECK(1, "dce_rpc accepts the bind");
    ack = (dce_bind_ack_t *) (out + sizeof(dce_common_t));
    CHECK(ack->assoc_group_id == 0x1234, "client-supplied association group echoed");
} /* test_bind_ack_echoes_client_group */

static void
test_failed_call_faults(void)
{
    int                          handler_rc = 0;
    const dce_rpc_iface_t        srvsvc     = { &SRVSVC_IF, fails_with, &handler_rc };
    struct chimera_smb_rpc_assoc assoc      = { 0 };
    struct test_ctx              ctxs[3];
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;
    uint32_t                     status;

    fprintf(stderr, "\nrequest whose handler fails...\n");
    windows_bind_ctxs(&SRVSVC_IF, ctxs);
    run_bind(&srvsvc, 1, &assoc, 0, ctxs, 3, out, &out_len);

    handler_rc = DCE_RC_FAULT_CONTEXT_MISMATCH;
    status     = run_request(&srvsvc, 1, &assoc, 0, 1, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == 0x1C00001A,
          "a handle the caller does not hold is nca_s_fault_context_mismatch");

    handler_rc = DCE_RC_FAULT_NO_MEMORY;
    status     = run_request(&srvsvc, 1, &assoc, 0, 1, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == 0x1C00001B,
          "out of memory is nca_s_fault_remote_no_memory");
    CHECK(out_len == sizeof(dce_common_t) + sizeof(dce_co_response_t) + 8,
          "a fault carries its status and a reserved word, no stub");

    handler_rc = -1;
    status     = run_request(&srvsvc, 1, &assoc, 0, 1, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == 0x1C010002,
          "any other failure is nca_s_op_rng_error");
} /* test_failed_call_faults */

/* The lsarpc pipe serves LSA and DSSETUP.  Windows binds DSSETUP on a pipe of
 * its own (DsRoleGetPrimaryDomainInformation): the bind must accept it and
 * its calls must reach the DSSETUP handler, not the LSA one. */
static void
test_second_interface_on_a_pipe(void)
{
    int                          lsa_calls = 0, ds_calls = 0;
    dce_rpc_iface_t              ifaces[2];
    struct chimera_smb_rpc_assoc assoc = { 0 };
    struct test_ctx              ctxs[3];
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;
    p_result_t                  *res;

    fprintf(stderr, "\nWindows DSSETUP bind on the lsarpc pipe...\n");
    lsarpc_ifaces(ifaces, &lsa_calls, &ds_calls);
    windows_bind_ctxs(&DSSETUP_IF, ctxs);
    if (run_bind(ifaces, 2, &assoc, 0, ctxs, 3, out, &out_len) != 0) {
        CHECK(0, "dce_rpc accepts the bind");
        return;
    }
    res = (p_result_t *) (out + sizeof(dce_common_t) + sizeof(dce_bind_ack_t) +
                          sizeof(p_result_list_t));
    CHECK(res[0].result == 0, "DSSETUP over NDR32 accepted on a pipe whose first interface is LSA");
    CHECK(res[1].result == 2 && res[1].reason == 2,
          "DSSETUP over NDR64 rejected: transfer syntax not supported");

    run_request(ifaces, 2, &assoc, 0, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && ds_calls == 1 && lsa_calls == 0,
          "a request on the DSSETUP context reaches the DSSETUP handler");
} /* test_second_interface_on_a_pipe */

/* One bind offering both interfaces: each request goes to the interface its
 * own context selected. */
static void
test_request_dispatched_by_context(void)
{
    int                          lsa_calls = 0, ds_calls = 0;
    dce_rpc_iface_t              ifaces[2];
    struct test_ctx              ctxs[2];
    struct chimera_smb_rpc_assoc assoc = { 0 };
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;

    fprintf(stderr, "\none bind, two interfaces...\n");
    lsarpc_ifaces(ifaces, &lsa_calls, &ds_calls);
    set_ctx(&ctxs[0], 5, &DSSETUP_IF, &NDR32_SYNTAX);
    set_ctx(&ctxs[1], 9, &LSA_IF, &NDR32_SYNTAX);
    run_bind(ifaces, 2, &assoc, 0, ctxs, 2, out, &out_len);
    CHECK(assoc.ncontexts == 2, "both contexts recorded");

    run_request(ifaces, 2, &assoc, 9, 7, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && lsa_calls == 1 && ds_calls == 0 &&
          last_reply_cont_id == 9,
          "context 9 reaches LSA, and the response names context 9");
    run_request(ifaces, 2, &assoc, 5, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && lsa_calls == 1 && ds_calls == 1 &&
          last_reply_cont_id == 5,
          "context 5 reaches DSSETUP, and the response names context 5");
} /* test_request_dispatched_by_context */

/* A request on a context no bind accepted -- never offered, or offered and
 * rejected -- is answered with nca_s_unknown_if, and no handler runs.  A
 * context naming an interface the pipe does not serve is refused as an
 * abstract syntax not supported. */
static void
test_unbound_context_faults(void)
{
    int                          calls  = 0;
    const dce_rpc_iface_t        srvsvc = { &SRVSVC_IF, counts_calls, &calls };
    struct chimera_smb_rpc_assoc assoc  = { 0 };
    struct test_ctx              ctxs[3], other;
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;
    uint32_t                     status;
    p_result_t                  *res;
    int                          rc;

    fprintf(stderr, "\nrequest on a context no bind accepted...\n");

    status = run_request(&srvsvc, 1, &assoc, 0, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == NCA_S_UNKNOWN_IF && calls == 0,
          "before any bind: nca_s_unknown_if");

    windows_bind_ctxs(&SRVSVC_IF, ctxs);
    run_bind(&srvsvc, 1, &assoc, 0, ctxs, 3, out, &out_len);
    status = run_request(&srvsvc, 1, &assoc, 1, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == NCA_S_UNKNOWN_IF && calls == 0,
          "on the rejected NDR64 context: nca_s_unknown_if");
    status = run_request(&srvsvc, 1, &assoc, 4, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == NCA_S_UNKNOWN_IF && calls == 0 &&
          last_reply_cont_id == 4,
          "on a context never offered: nca_s_unknown_if, naming that context");

    set_ctx(&other, 6, &LSA_IF, &NDR32_SYNTAX);
    rc  = run_bind(&srvsvc, 1, &assoc, 0, &other, 1, out, &out_len);
    res = (p_result_t *) (out + sizeof(dce_common_t) + sizeof(dce_bind_ack_t) +
                          sizeof(p_result_list_t));
    CHECK(rc == 0 && context_reply_is(out, out_len, DCE_RPC_PTYPE_BIND_ACK, 1) &&
          res[0].result == 2 && res[0].reason == 1 && assoc.ncontexts == 0,
          "an interface the pipe does not serve: provider rejection, abstract syntax "
          "not supported");
    status = run_request(&srvsvc, 1, &assoc, 6, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == NCA_S_UNKNOWN_IF && calls == 0,
          "on that context: nca_s_unknown_if");
} /* test_unbound_context_faults */

/* The table is bounded: a bind offering more contexts than it holds gets the
 * rest refused with "local limit exceeded", and those stay unusable. */
static void
test_context_table_is_bounded(void)
{
    int                          calls  = 0;
    const dce_rpc_iface_t        srvsvc = { &SRVSVC_IF, counts_calls, &calls };
    struct chimera_smb_rpc_assoc assoc  = { 0 };
    struct test_ctx              ctxs[CHIMERA_SMB_RPC_MAX_CONTEXTS + 1];
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;
    uint32_t                     status;
    p_result_t                  *res;
    int                          i;

    fprintf(stderr, "\nbind offering more contexts than the table holds...\n");
    for (i = 0; i <= CHIMERA_SMB_RPC_MAX_CONTEXTS; i++) {
        ctxs[i].p_cont_id = (uint16_t) (100 + i);
        ctxs[i].iface     = &SRVSVC_IF;
        ctxs[i].ts        = &NDR32_SYNTAX;
    }
    run_bind(&srvsvc, 1, &assoc, 0, ctxs, CHIMERA_SMB_RPC_MAX_CONTEXTS + 1, out, &out_len);
    res = (p_result_t *) (out + sizeof(dce_common_t) + sizeof(dce_bind_ack_t) +
                          sizeof(p_result_list_t));
    CHECK(res[CHIMERA_SMB_RPC_MAX_CONTEXTS - 1].result == 0, "the last context that fits is accepted");
    CHECK(res[CHIMERA_SMB_RPC_MAX_CONTEXTS].result == 2 &&
          res[CHIMERA_SMB_RPC_MAX_CONTEXTS].reason == 3,
          "the one past the table: provider rejection, local limit exceeded");

    status = run_request(&srvsvc, 1, &assoc, (uint16_t) (100 + CHIMERA_SMB_RPC_MAX_CONTEXTS), 0,
                         &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == NCA_S_UNKNOWN_IF && calls == 0,
          "the refused context is not dispatched");
} /* test_context_table_is_bounded */

/* Windows adds DSSETUP to an LSA pipe it already holds with an alter-context
 * (seen from the permission editor's user picker).  The reply is an
 * alter_context_resp with one result per offered context; the new context
 * joins the existing one rather than replacing it. */
static void
test_alter_context_adds_an_interface(void)
{
    int                          lsa_calls = 0, ds_calls = 0;
    dce_rpc_iface_t              ifaces[2];
    struct test_ctx              lsa_ctx, alter[2];
    struct chimera_smb_rpc_assoc assoc = { 0 };
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;
    dce_common_t                *hdr;
    dce_bind_ack_t              *resp;
    p_result_list_t             *list;
    p_result_t                  *res;

    fprintf(stderr, "\nalter-context adding DSSETUP to an LSA association...\n");
    lsarpc_ifaces(ifaces, &lsa_calls, &ds_calls);
    set_ctx(&lsa_ctx, 0, &LSA_IF, &NDR32_SYNTAX);
    set_ctx(&alter[0], 1, &DSSETUP_IF, &NDR32_SYNTAX);
    set_ctx(&alter[1], 2, &DSSETUP_IF, &NDR64_SYNTAX);
    run_bind(ifaces, 2, &assoc, 0, &lsa_ctx, 1, out, &out_len);

    if (run_bind_ptype(DCE_RPC_PTYPE_ALTER_CONTEXT, ifaces, 2, &assoc, 0x53f0,
                       alter, 2, out, &out_len) != 0) {
        CHECK(0, "dce_rpc accepts the alter-context");
        return;
    }
    hdr  = (dce_common_t *) out;
    resp = (dce_bind_ack_t *) (out + sizeof(*hdr));
    list = (p_result_list_t *) (out + sizeof(*hdr) + sizeof(*resp));
    res  = (p_result_t *) (list + 1);

    CHECK(hdr->ptype == DCE_RPC_PTYPE_ALTER_CONTEXT_RESP, "reply is an alter_context_resp");
    CHECK(hdr->frag_len == out_len, "frag_len matches the bytes produced");
    CHECK(resp->assoc_group_id == 0x53f0, "association group echoed");
    CHECK(list->num_results == 2, "one result per offered context");
    CHECK(res[0].result == 0, "DSSETUP over NDR32 accepted");
    CHECK(res[1].result == 2 && res[1].reason == 2, "DSSETUP over NDR64 rejected");
    CHECK(assoc.ncontexts == 2, "the LSA context is kept and the DSSETUP one added");

    run_request(ifaces, 2, &assoc, 1, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && ds_calls == 1 && lsa_calls == 0,
          "the added context reaches DSSETUP");
    run_request(ifaces, 2, &assoc, 0, 15, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && lsa_calls == 1 && ds_calls == 1,
          "the original context still reaches LSA");
} /* test_alter_context_adds_an_interface */

/* A context id the association holds stays with the interface it was
 * accepted for.  Offered again for that interface, by an alter-context, it is
 * accepted and nothing changes; offered for another, by an alter-context or
 * twice in one bind, it is refused and the first interface keeps it. */
static void
test_held_context_keeps_its_interface(void)
{
    int                          lsa_calls = 0, ds_calls = 0;
    dce_rpc_iface_t              ifaces[2];
    struct test_ctx              lsa_ctx, ds_ctx, both[2];
    struct chimera_smb_rpc_assoc assoc = { 0 };
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;
    p_result_t                  *res;
    int                          rc;

    fprintf(stderr, "\na held context id offered again...\n");
    lsarpc_ifaces(ifaces, &lsa_calls, &ds_calls);
    res = (p_result_t *) (out + sizeof(dce_common_t) + sizeof(dce_bind_ack_t) +
                          sizeof(p_result_list_t));
    set_ctx(&lsa_ctx, 0, &LSA_IF, &NDR32_SYNTAX);
    set_ctx(&ds_ctx, 0, &DSSETUP_IF, &NDR32_SYNTAX);
    run_bind(ifaces, 2, &assoc, 0, &lsa_ctx, 1, out, &out_len);

    rc = run_bind_ptype(DCE_RPC_PTYPE_ALTER_CONTEXT, ifaces, 2, &assoc, 0x53f0, &ds_ctx, 1, out,
                        &out_len);
    CHECK(rc == 0 && context_reply_is(out, out_len, DCE_RPC_PTYPE_ALTER_CONTEXT_RESP, 1) &&
          res[0].result == 2 && res[0].reason == 0,
          "alter-context naming another interface for a held id: provider rejection");
    CHECK(assoc.ncontexts == 1, "the id is not recorded twice");
    run_request(ifaces, 2, &assoc, 0, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && lsa_calls == 1 && ds_calls == 0,
          "the held id still reaches the interface it was accepted for");

    rc = run_bind_ptype(DCE_RPC_PTYPE_ALTER_CONTEXT, ifaces, 2, &assoc, 0x53f0, &lsa_ctx, 1, out,
                        &out_len);
    CHECK(rc == 0 && context_reply_is(out, out_len, DCE_RPC_PTYPE_ALTER_CONTEXT_RESP, 1) &&
          res[0].result == 0 &&
          memcmp(res[0].transfer_syntax_accepted.ts_uuid, NDR32_SYNTAX.ts_uuid, 16) == 0 &&
          assoc.ncontexts == 1,
          "alter-context naming the same interface for a held id: accepted, nothing added");

    set_ctx(&both[0], 3, &LSA_IF, &NDR32_SYNTAX);
    set_ctx(&both[1], 3, &DSSETUP_IF, &NDR32_SYNTAX);
    rc = run_bind(ifaces, 2, &assoc, 0, both, 2, out, &out_len);
    CHECK(rc == 0 && context_reply_is(out, out_len, DCE_RPC_PTYPE_BIND_ACK, 2) &&
          res[0].result == 0 && res[1].result == 2 && res[1].reason == 0 &&
          assoc.ncontexts == 1,
          "one bind offering an id twice for two interfaces: the second refused");
    run_request(ifaces, 2, &assoc, 3, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && lsa_calls == 2 && ds_calls == 0,
          "that id reaches the interface it was first accepted for");
} /* test_held_context_keeps_its_interface */

/* A bind or alter-context cut short in its last transfer syntax fails the
 * PDU, and the association stays as it was: the bind does not empty it, and
 * neither adds the contexts it parsed before the cut. */
static void
test_truncated_pdu_keeps_the_association(void)
{
    int                          lsa_calls = 0, ds_calls = 0;
    dce_rpc_iface_t              ifaces[2];
    struct test_ctx              lsa_ctx, more[2];
    struct chimera_smb_rpc_assoc assoc = { 0 };
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;
    uint32_t                     status;

    fprintf(stderr, "\nbind and alter-context cut short...\n");
    lsarpc_ifaces(ifaces, &lsa_calls, &ds_calls);
    set_ctx(&lsa_ctx, 0, &LSA_IF, &NDR32_SYNTAX);
    set_ctx(&more[0], 5, &DSSETUP_IF, &NDR32_SYNTAX);
    set_ctx(&more[1], 6, &DSSETUP_IF, &NDR32_SYNTAX);
    run_bind(ifaces, 2, &assoc, 0, &lsa_ctx, 1, out, &out_len);

    CHECK(run_bind_cut(DCE_RPC_PTYPE_BIND, ifaces, 2, &assoc, 0, more, 2,
                       sizeof(p_syntax_id_t) / 2, out, &out_len) != 0,
          "a truncated bind fails");
    CHECK(run_bind_cut(DCE_RPC_PTYPE_ALTER_CONTEXT, ifaces, 2, &assoc, 0x53f0, more, 2,
                       sizeof(p_syntax_id_t) / 2, out, &out_len) != 0,
          "a truncated alter-context fails");
    CHECK(assoc.ncontexts == 1 && assoc.contexts[0].p_cont_id == 0 &&
          assoc.contexts[0].iface == 0,
          "the association holds only the context the whole bind accepted");

    run_request(ifaces, 2, &assoc, 0, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && lsa_calls == 1,
          "the held context still reaches LSA");
    status = run_request(ifaces, 2, &assoc, 5, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == NCA_S_UNKNOWN_IF && ds_calls == 0,
          "a context parsed before the cut was not added");
} /* test_truncated_pdu_keeps_the_association */

/* An association recorded against a longer interface table than the one a
 * later call passes names an index that table does not have: the request is
 * answered nca_s_unknown_if, and nothing past the table is read. */
static void
test_index_past_the_table_faults(void)
{
    int                          lsa_calls = 0, ds_calls = 0;
    dce_rpc_iface_t              ifaces[2];
    struct test_ctx              ds_ctx;
    struct chimera_smb_rpc_assoc assoc = { 0 };
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;
    uint32_t                     status;

    fprintf(stderr, "\nrequest on a context naming an index past the table...\n");
    lsarpc_ifaces(ifaces, &lsa_calls, &ds_calls);
    set_ctx(&ds_ctx, 1, &DSSETUP_IF, &NDR32_SYNTAX);
    run_bind(ifaces, 2, &assoc, 0, &ds_ctx, 1, out, &out_len);
    CHECK(assoc.ncontexts == 1 && assoc.contexts[0].iface == 1, "DSSETUP recorded as index 1");

    status = run_request(ifaces, 1, &assoc, 1, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_FAULT && status == NCA_S_UNKNOWN_IF &&
          lsa_calls == 0 && ds_calls == 0,
          "through a one-entry table: nca_s_unknown_if, no handler");
} /* test_index_past_the_table_faults */

/* The handler reads its stub from the cursor's iovec.  A request with no stub
 * ends where its iovec does: the handler must still be given an iovec, an
 * empty one, and one with a stub sees exactly its bytes. */
static void
test_request_without_a_stub(void)
{
    int                          seen   = -1;
    const dce_rpc_iface_t        srvsvc = { &SRVSVC_IF, reads_stub, &seen };
    struct chimera_smb_rpc_assoc assoc  = { 0 };
    struct test_ctx              ctxs[3];
    const uint8_t                stub[4] = { 1, 2, 3, 4 };
    uint8_t                      out[65535];
    size_t                       out_len;
    uint8_t                      ptype;

    fprintf(stderr, "\nrequest with no stub...\n");
    windows_bind_ctxs(&SRVSVC_IF, ctxs);
    run_bind(&srvsvc, 1, &assoc, 0, ctxs, 3, out, &out_len);

    run_request(&srvsvc, 1, &assoc, 0, 0, &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && seen == 0,
          "no stub: the handler reads an empty iovec");

    run_request_stub(&srvsvc, 1, &assoc, 0, 0, stub, sizeof(stub), &ptype, &out_len);
    CHECK(ptype == DCE_RPC_PTYPE_RESPONSE && seen == 4,
          "a four-byte stub: the handler reads four bytes");
} /* test_request_without_a_stub */

int
main(void)
{
    test_bind_ack_names_a_group();
    test_bind_ack_echoes_client_group();
    test_failed_call_faults();
    test_second_interface_on_a_pipe();
    test_request_dispatched_by_context();
    test_unbound_context_faults();
    test_context_table_is_bounded();
    test_alter_context_adds_an_interface();
    test_held_context_keeps_its_interface();
    test_truncated_pdu_keeps_the_association();
    test_index_past_the_table_faults();
    test_request_without_a_stub();
    fprintf(stderr, "\n%d passed, %d failed\n", passed, failed);
    return failed ? 1 : 0;
} /* main */
