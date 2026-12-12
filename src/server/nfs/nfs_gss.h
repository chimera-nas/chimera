// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "evpl/evpl.h"
#include "evpl/evpl_rpc2_gss.h"

struct chimera_vfs_cred;

/*
 * Chimera's RPCSEC_GSS acceptor, backed by GSSAPI/Kerberos.  This implements
 * the provider vtable that libevpl's rpc2 layer drives (see evpl_rpc2_gss.h):
 * libevpl owns all RPC-level framing and the handshake/replay state machine,
 * while this module wraps the actual Kerberos primitives.
 */

/*
 * Register the keytab to accept security contexts against (process-global,
 * via gsskrb5_register_acceptor_identity).  keytab may be NULL/empty to fall
 * back to the KRB5_KTNAME environment variable.  Returns 0 on success.
 * Idempotent; safe to call once per server start.
 */
int
chimera_nfs_gss_init(
    const char *keytab);

struct chimera_server_config;

/*
 * Install the configured principal -> UNIX identity map.  Consulted by
 * chimera_nfs_gss_map_principal ahead of nsswitch, which stays the fallback.
 * Process-global, like the acceptor identity above; call once per server
 * start, before any context is accepted.
 */
void
chimera_nfs_gss_set_principal_map(
    const struct chimera_server_config *config);

/* The GSSAPI-backed RPCSEC_GSS provider vtable. */
extern const struct evpl_rpc2_gss_provider chimera_nfs_gss_provider;

/*
 * Map an authenticated GSS principal ("user@REALM") to a VFS credential.
 * The runtime map is consulted first, by (acceptor, full principal) and then
 * by (any acceptor, full principal).  In map-only mode nothing else is: an
 * unmapped principal is anonymous.  Otherwise the static map, the
 * service-principal-is-root rule and the password database follow, as before.
 */
void
chimera_nfs_gss_map_principal(
    const char              *principal,
    const char              *acceptor,
    struct chimera_vfs_cred *cred);
