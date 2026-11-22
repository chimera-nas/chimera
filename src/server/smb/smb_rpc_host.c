// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The SMB server's half of the named-pipe DCE/RPC services (see
 * smb_rpc_host.h): the public smb_rpc.h API the SMB2 READ / WRITE /
 * FSCTL_PIPE_TRANSCEIVE paths call, and the server state the libdcerpc stubs
 * read through smb_rpc_host.h.  No libdcerpc header is included here.
 */

#include <stdio.h>
#include <string.h>

#include "smb_internal.h"
#include "smb_lsarpc.h"
#include "smb_lsarpc_names.h"
#include "smb_rpc.h"
#include "smb_rpc_handles.h"
#include "smb_rpc_pipe.h"
#include "vfs/vfs.h"
#include "vfs/vfs_user_cache.h"

/* ---- smb_rpc.h ---- */

SYMBOL_EXPORT int
chimera_smb_rpc_init(void)
{
    return chimera_smb_rpc_state_init();
} /* chimera_smb_rpc_init */

SYMBOL_EXPORT struct chimera_smb_rpc_pipe *
chimera_smb_rpc_pipe_open(
    const char                       *name,
    struct chimera_server_smb_shared *shared,
    const struct chimera_vfs_cred    *cred)
{
    struct chimera_smb_rpc_pipe *pipe = calloc(1, sizeof(*pipe));

    if (!pipe) {
        return NULL;
    }

    pipe->host.shared = shared;

    if (cred) {
        pipe->host.cred = *cred;
    }

    pipe->state = chimera_smb_rpc_state_open(name, &pipe->host);

    if (!pipe->state) {
        free(pipe);
        return NULL;
    }

    evpl_mutex_init(&pipe->lock, NULL);
    return pipe;
} /* chimera_smb_rpc_pipe_open */

SYMBOL_EXPORT void
chimera_smb_rpc_pipe_close(struct chimera_smb_rpc_pipe *pipe)
{
    if (!pipe) {
        return;
    }

    chimera_smb_rpc_state_close(pipe->state);
    evpl_mutex_destroy(&pipe->lock);
    free(pipe);
} /* chimera_smb_rpc_pipe_close */

SYMBOL_EXPORT int
chimera_smb_rpc_pipe_write(
    struct chimera_smb_rpc_pipe        *pipe,
    struct chimera_smb_session         *session,
    const struct evpl_iovec            *iov,
    int                                 niov,
    struct chimera_smb_lsarpc_pending **pending)
{
    struct chimera_smb_rpc_host       *host = &pipe->host;
    struct chimera_smb_lsarpc_pending *created;
    int                                i, rc = 0;

    evpl_mutex_lock(&pipe->lock);

    host->session = session;
    /* A null session gets only what the caches know: it must not be able to
     * walk an account domain's RIDs through winbind. */
    host->may_resolve = pending && !(session->flags & CHIMERA_SMB_SESSION_NULL);
    host->created     = NULL;

    /* libdcerpc keeps a partial PDU between writes, so a PDU split across
     * iovecs (or across SMB2 WRITEs) is reassembled without copying here. */
    for (i = 0; i < niov && rc == 0; i++) {
        if (iov[i].length) {
            rc = chimera_smb_rpc_state_write(pipe->state, iov[i].data, iov[i].length);
        }
    }

    created       = host->created;
    host->created = NULL;
    host->session = NULL;

    /* A lookup followed by something that is not DCE/RPC: the write fails, so
     * nothing will wait for the lookup. */
    if (rc && created) {
        chimera_smb_lsarpc_pending_drop(created);
        created = NULL;
    }

    evpl_mutex_unlock(&pipe->lock);

    if (pending) {
        *pending = created;
    }

    return rc ? -1 : 0;
} /* chimera_smb_rpc_pipe_write */

SYMBOL_EXPORT uint32_t
chimera_smb_rpc_pipe_read(
    struct chimera_smb_rpc_pipe *pipe,
    void                        *buf,
    uint32_t                     max,
    int                         *more)
{
    size_t n;

    evpl_mutex_lock(&pipe->lock);
    n = chimera_smb_rpc_state_read(pipe->state, buf, max, more);
    evpl_mutex_unlock(&pipe->lock);

    return (uint32_t) n;
} /* chimera_smb_rpc_pipe_read */

SYMBOL_EXPORT int
chimera_smb_rpc_pipe_has_output(struct chimera_smb_rpc_pipe *pipe)
{
    int rc;

    evpl_mutex_lock(&pipe->lock);
    rc = chimera_smb_rpc_state_has_output(pipe->state);
    evpl_mutex_unlock(&pipe->lock);

    return rc;
} /* chimera_smb_rpc_pipe_has_output */

/* ---- smb_rpc_host.h (called with the pipe's lock held) ---- */

const char *
chimera_smb_rpc_host_identity(const struct chimera_smb_rpc_host *host)
{
    return host->shared->config.identity[0] ? host->shared->config.identity : "CHIMERA";
} /* chimera_smb_rpc_host_identity */

const char *
chimera_smb_rpc_host_workgroup(const struct chimera_smb_rpc_host *host)
{
    const struct chimera_smb_auth_config *auth = &host->shared->config.auth;

    return chimera_smb_lsa_fallback_domain(
        auth->winbind_enabled ? auth->server_identity.netbios_domain : NULL,
        auth->winbind_domain);
} /* chimera_smb_rpc_host_workgroup */

const char *
chimera_smb_rpc_host_ad_domain(const struct chimera_smb_rpc_host *host)
{
    const struct chimera_smb_auth_config *auth = &host->shared->config.auth;

    /* The domain winbind says the host is joined to, else the realm a
     * Kerberos setup names as the host's own. */
    if (auth->winbind_enabled && auth->server_identity.dns_domain[0]) {
        return auth->server_identity.dns_domain;
    }
    if (auth->kerberos_enabled && auth->kerberos_realm[0]) {
        return auth->kerberos_realm;
    }
    return NULL;
} /* chimera_smb_rpc_host_ad_domain */

void
chimera_smb_rpc_host_machine_sid(
    const struct chimera_smb_rpc_host *host,
    uint32_t                           sub[3])
{
    sub[0] = host->shared->machine_domain_sub[0];
    sub[1] = host->shared->machine_domain_sub[1];
    sub[2] = host->shared->machine_domain_sub[2];
} /* chimera_smb_rpc_host_machine_sid */

uint32_t
chimera_smb_rpc_host_uid(const struct chimera_smb_rpc_host *host)
{
    return host->cred.uid;
} /* chimera_smb_rpc_host_uid */

int
chimera_smb_rpc_host_shares(
    const struct chimera_smb_rpc_host *host,
    chimera_smb_rpc_share_cb           cb,
    void                              *arg)
{
    struct chimera_server_smb_shared *shared = host->shared;
    struct chimera_smb_share         *cur;
    int                               rc = 0;

    evpl_mutex_lock(&shared->shares_lock);

    LL_FOREACH(shared->shares, cur)
    {
        rc = cb(arg, cur->name, cur->access_based_enum);

        if (rc) {
            break;
        }
    }

    evpl_mutex_unlock(&shared->shares_lock);

    return rc;
} /* chimera_smb_rpc_host_shares */

int
chimera_smb_rpc_host_uid_name(
    const struct chimera_smb_rpc_host *host,
    uint32_t                           uid,
    char                              *buf,
    size_t                             buflen)
{
    const struct chimera_vfs_user *u;

    u = chimera_vfs_user_cache_lookup_by_uid(host->shared->vfs->vfs_user_cache, uid);

    if (!u) {
        return -1;
    }

    snprintf(buf, buflen, "%s", u->username);
    return 0;
} /* chimera_smb_rpc_host_uid_name */

int
chimera_smb_rpc_host_handle_open(
    struct chimera_smb_rpc_host *host,
    uint8_t                      id[16])
{
    return chimera_smb_rpc_handle_open(host->session, id);
} /* chimera_smb_rpc_host_handle_open */

int
chimera_smb_rpc_host_handle_valid(
    struct chimera_smb_rpc_host *host,
    const uint8_t                id[16])
{
    return chimera_smb_rpc_handle_valid(host->session, id);
} /* chimera_smb_rpc_host_handle_valid */

int
chimera_smb_rpc_host_handle_close(
    struct chimera_smb_rpc_host *host,
    const uint8_t                id[16])
{
    return chimera_smb_rpc_handle_close(host->session, id);
} /* chimera_smb_rpc_host_handle_close */

int
chimera_smb_rpc_host_log_level(void)
{
    return ChimeraLogLevel >= CHIMERA_LOG_DEBUG ? CHIMERA_SMB_RPC_LOG_DEBUG :
           ChimeraLogLevel >= CHIMERA_LOG_INFO ? CHIMERA_SMB_RPC_LOG_INFO :
           CHIMERA_SMB_RPC_LOG_ERROR;
} /* chimera_smb_rpc_host_log_level */

void
chimera_smb_rpc_host_log(
    int         level,
    const char *msg)
{
    switch (level) {
        case CHIMERA_SMB_RPC_LOG_ERROR:
            chimera_smb_error("rpc: %s", msg);
            break;
        case CHIMERA_SMB_RPC_LOG_INFO:
            chimera_smb_info("rpc: %s", msg);
            break;
        default:
            chimera_smb_debug("rpc: %s", msg);
            break;
    } /* switch */
} /* chimera_smb_rpc_host_log */
