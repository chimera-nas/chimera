// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/*
 * The seam between the SMB server and the libdcerpc services.
 *
 * The DCE/RPC side (smb_rpc.c and the smb_srvsvc.c / smb_wkssvc.c /
 * smb_lsarpc.c / smb_dssetup.c / smb_samr.c stubs) includes libdcerpc's
 * headers; the SMB side (smb_rpc_host.c, smb_lsarpc_resolve.c) includes
 * chimera's.  Neither includes the other's: on
 * Windows chimera's platform headers bring in <windows.h>, whose MS-DTYP
 * security types (ACL, SECURITY_DESCRIPTOR, ACCESS_MASK, ...) share their
 * names with libdcerpc's <dcerpc/dcerpc-dtyp.h>.  Everything that crosses
 * between the two halves goes through this header, which is plain C.
 */

#include <stddef.h>
#include <stdint.h>

/* ---- the SMB server, as the services see it (smb_rpc_host.c) ---- */

struct chimera_smb_rpc_host;

/* One request on a pipe; libdcerpc's. */
struct dcerpc_server_call;

/* An account a name or SID resolved to. */
struct chimera_smb_rpc_account {
    uint32_t type;         /* SID_NAME_USE (MS-LSAT 2.2.13) */
    char     name[256];    /* without its domain */
    char     domain[256];
    char     sid[256];     /* "S-1-..." */
};

/* The server's name, which is also its account domain's. */
const char *
chimera_smb_rpc_host_identity(
    const struct chimera_smb_rpc_host *host);

/* The flat name of the domain or workgroup the server is in: the domain
 * winbind says the host is joined to, else the configured winbind_domain, else
 * WORKGROUP. */
const char *
chimera_smb_rpc_host_workgroup(
    const struct chimera_smb_rpc_host *host);

/* The DNS name of the Active Directory domain the server is a member of, or
 * NULL when it is in none. */
const char *
chimera_smb_rpc_host_ad_domain(
    const struct chimera_smb_rpc_host *host);

/* Sub-authorities 1-3 of the machine SID S-1-5-21-X-Y-Z. */
void
chimera_smb_rpc_host_machine_sid(
    const struct chimera_smb_rpc_host *host,
    uint32_t                           sub[3]);

/* The uid the pipe was opened as. */
uint32_t
chimera_smb_rpc_host_uid(
    const struct chimera_smb_rpc_host *host);

/* Called once per configured share, under the share list lock; a non-zero
 * return stops the walk and is returned. */
typedef int (*chimera_smb_rpc_share_cb)(
    void       *arg,
    const char *name,
    int         access_based_enum);

int
chimera_smb_rpc_host_shares(
    const struct chimera_smb_rpc_host *host,
    chimera_smb_rpc_share_cb           cb,
    void                              *arg);

/* The name of the user with this uid; 0, or -1 if it is not known. */
int
chimera_smb_rpc_host_uid_name(
    const struct chimera_smb_rpc_host *host,
    uint32_t                           uid,
    char                              *buf,
    size_t                             buflen);

/*
 * The names and SIDs an LSARPC lookup stub asks for, between _begin and _end.
 * _lookup_* return 0 with *out filled, or -1 if there is no such account.
 *
 * _end returns non-zero when the caches could not answer everything and the
 * stub must return DCERPC_SERVER_STUB_PENDING: the call is run again once the
 * identity resolver has answered.  `failed` says that the stub is going to
 * fault the call instead; then it returns 0.
 */
void
chimera_smb_rpc_host_lsa_begin(
    struct chimera_smb_rpc_host *host,
    struct dcerpc_server_call   *call);

int
chimera_smb_rpc_host_lsa_lookup_sid(
    struct chimera_smb_rpc_host    *host,
    const char                     *sid,
    struct chimera_smb_rpc_account *out);

int
chimera_smb_rpc_host_lsa_lookup_name(
    struct chimera_smb_rpc_host    *host,
    const char                     *name,
    struct chimera_smb_rpc_account *out);

int
chimera_smb_rpc_host_lsa_end(
    struct chimera_smb_rpc_host *host,
    struct dcerpc_server_call   *call,
    int                          failed);

/* The context handles of the session the call came in on
 * (smb_rpc_handles.h), by their 16-byte id.  _open returns -1 when the session
 * holds as many as it may; _valid and _close return whether it holds this
 * one. */
int
chimera_smb_rpc_host_handle_open(
    struct chimera_smb_rpc_host *host,
    uint8_t                      id[16]);

int
chimera_smb_rpc_host_handle_valid(
    struct chimera_smb_rpc_host *host,
    const uint8_t                id[16]);

int
chimera_smb_rpc_host_handle_close(
    struct chimera_smb_rpc_host *host,
    const uint8_t                id[16]);

#define CHIMERA_SMB_RPC_LOG_ERROR 0
#define CHIMERA_SMB_RPC_LOG_INFO  1
#define CHIMERA_SMB_RPC_LOG_DEBUG 2

/* The most verbose CHIMERA_SMB_RPC_LOG_* level currently logged. */
int
chimera_smb_rpc_host_log_level(
    void);

void
chimera_smb_rpc_host_log(
    int         level,
    const char *msg);

/* ---- the DCE/RPC side, as the SMB server sees it (smb_rpc.c) ---- */

/* One client's open of a named pipe.  Not thread-safe: the SMB side
 * serializes every call on a state. */
struct chimera_smb_rpc_state;

int
chimera_smb_rpc_state_init(
    void);

/* NULL if no service is offered on pipe `name`. */
struct chimera_smb_rpc_state *
chimera_smb_rpc_state_open(
    const char                  *name,
    struct chimera_smb_rpc_host *host);

void
chimera_smb_rpc_state_close(
    struct chimera_smb_rpc_state *state);

int
chimera_smb_rpc_state_write(
    struct chimera_smb_rpc_state *state,
    const void                   *buf,
    size_t                        len);

size_t
chimera_smb_rpc_state_read(
    struct chimera_smb_rpc_state *state,
    void                         *buf,
    size_t                        max,
    int                          *more);

int
chimera_smb_rpc_state_has_output(
    struct chimera_smb_rpc_state *state);

/* Run the stub of a call it left pending again; the reply, or a fault, is then
 * on the pipe. */
void
chimera_smb_rpc_state_rerun(
    struct dcerpc_server_call *call);

/* Free a call that was left pending, without a reply. */
void
chimera_smb_rpc_state_drop(
    struct dcerpc_server_call *call);
