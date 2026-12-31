// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * /api/v1/principal_map: the runtime principal map (nfs_principal_map.c).
 *
 * Deletion is a POST to /api/v1/principal_map/delete rather than a DELETE on
 * a path: a principal contains '/' and '@', and the acceptor is part of the
 * key, so neither fits one path segment.
 */

#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <errno.h>
#include <jansson.h>

#include "evpl/evpl.h"
#include "evpl/evpl_http.h"
#include "server/server.h"
#include "server/nfs/nfs.h"
#include "vfs/sdk/vfs_cred.h"
#include "rest_internal.h"

/* An optional string field; returns 0 and sets *out (NULL when absent), or
 * -1 when present and not a string. */
static int
pmap_opt_string(
    json_t      *root,
    const char  *key,
    const char **out)
{
    json_t *j = json_object_get(root, key);

    *out = NULL;
    if (!j) {
        return 0;
    }
    if (!json_is_string(j)) {
        return -1;
    }
    *out = json_string_value(j);
    return 0;
} /* pmap_opt_string */

/* A required uint32 field; 0 on success. */
static int
pmap_u32(
    json_t     *root,
    const char *key,
    uint32_t   *out)
{
    json_t    *j = json_object_get(root, key);
    json_int_t v;

    if (!j || !json_is_integer(j)) {
        return -1;
    }
    v = json_integer_value(j);
    if (v < 0 || v > UINT32_MAX) {
        return -1;
    }
    *out = (uint32_t) v;
    return 0;
} /* pmap_u32 */

void
chimera_rest_handle_principal_map_upsert(
    struct evpl                *evpl,
    struct evpl_http_request   *request,
    struct chimera_rest_thread *thread,
    const char                 *body,
    int                         body_len)
{
    json_t      *root, *gids_j, *g, *obj;
    json_error_t error;
    const char  *acceptor, *principal;
    uint32_t     uid, gid, gids[CHIMERA_VFS_CRED_MAX_GIDS];
    uint32_t     num_gids = 0;
    size_t       i;
    int          rc;

    (void) thread;

    root = json_loadb(body, body_len, 0, &error);
    if (!root) {
        chimera_rest_send_error(evpl, request, 400, "Bad Request", error.text);
        return;
    }

    if (pmap_opt_string(root, "acceptor", &acceptor) ||
        pmap_opt_string(root, "principal", &principal) || !principal ||
        pmap_u32(root, "uid", &uid) || pmap_u32(root, "gid", &gid)) {
        json_decref(root);
        chimera_rest_send_error(evpl, request, 400, "Bad Request",
                                "principal (string), uid and gid (integers "
                                "0..4294967295) are required; acceptor, when "
                                "present, must be a string");
        return;
    }

    gids_j = json_object_get(root, "gids");
    if (gids_j) {
        if (!json_is_array(gids_j) ||
            json_array_size(gids_j) > CHIMERA_VFS_CRED_MAX_GIDS) {
            char msg[64];

            json_decref(root);
            snprintf(msg, sizeof(msg),
                     "gids must be an array of at most %d integers",
                     CHIMERA_VFS_CRED_MAX_GIDS);
            chimera_rest_send_error(evpl, request, 400, "Bad Request", msg);
            return;
        }
        json_array_foreach(gids_j, i, g)
        {
            json_int_t v = json_integer_value(g);

            if (!json_is_integer(g) || v < 0 || v > UINT32_MAX) {
                json_decref(root);
                chimera_rest_send_error(evpl, request, 400, "Bad Request",
                                        "gids entries must be integers "
                                        "0..4294967295");
                return;
            }
            gids[num_gids++] = (uint32_t) v;
        }
    }

    rc = chimera_nfs_principal_map_upsert(acceptor, principal, uid, gid,
                                          num_gids, gids);
    json_decref(root);

    if (rc == -EINVAL) {
        char msg[128];

        _Static_assert(CHIMERA_NFS_PRINCIPAL_MAX == CHIMERA_NFS_ACCEPTOR_MAX,
                       "the message names one limit for both names");
        snprintf(msg, sizeof(msg),
                 "principal must be non-empty, and principal and acceptor "
                 "shorter than %d bytes", CHIMERA_NFS_PRINCIPAL_MAX);
        chimera_rest_send_error(evpl, request, 400, "Bad Request", msg);
        return;
    }
    if (rc != 0) {
        chimera_rest_send_error(evpl, request, 500, "Internal Server Error",
                                "Failed to store the mapping");
        return;
    }

    obj = json_object();
    json_object_set_new(obj, "message", json_string("Principal mapping stored"));
    chimera_rest_send_json(evpl, request, 200, obj);
} /* chimera_rest_handle_principal_map_upsert */

void
chimera_rest_handle_principal_map_delete(
    struct evpl                *evpl,
    struct evpl_http_request   *request,
    struct chimera_rest_thread *thread,
    const char                 *body,
    int                         body_len)
{
    json_t      *root;
    json_error_t error;
    const char  *acceptor, *principal;
    int          rc;

    (void) thread;

    root = json_loadb(body, body_len, 0, &error);
    if (!root) {
        chimera_rest_send_error(evpl, request, 400, "Bad Request", error.text);
        return;
    }

    if (pmap_opt_string(root, "acceptor", &acceptor) ||
        pmap_opt_string(root, "principal", &principal) || !principal) {
        json_decref(root);
        chimera_rest_send_error(evpl, request, 400, "Bad Request",
                                "principal (string) is required; acceptor, "
                                "when present, must be a string");
        return;
    }

    rc = chimera_nfs_principal_map_remove(acceptor, principal);
    json_decref(root);

    if (rc != 0) {
        chimera_rest_send_error(evpl, request, 404, "Not Found",
                                "No such mapping");
        return;
    }

    evpl_http_server_dispatch_default(request, 204);
} /* chimera_rest_handle_principal_map_delete */

static int
pmap_list_cb(
    const struct chimera_nfs_principal_map_entry_info *e,
    void                                              *private_data)
{
    json_t  *array = private_data;
    json_t  *obj   = json_object();
    json_t  *gids  = json_array();
    uint32_t i;

    if (e->acceptor[0]) {
        json_object_set_new(obj, "acceptor", json_string(e->acceptor));
    }
    json_object_set_new(obj, "principal", json_string(e->principal));
    json_object_set_new(obj, "uid", json_integer(e->uid));
    json_object_set_new(obj, "gid", json_integer(e->gid));
    for (i = 0; i < e->num_gids; i++) {
        json_array_append_new(gids, json_integer(e->gids[i]));
    }
    json_object_set_new(obj, "gids", gids);
    json_array_append_new(array, obj);
    return 0;
} /* pmap_list_cb */

void
chimera_rest_handle_principal_map_list(
    struct evpl                *evpl,
    struct evpl_http_request   *request,
    struct chimera_rest_thread *thread)
{
    json_t *array = json_array();

    (void) thread;

    chimera_nfs_principal_map_iterate(pmap_list_cb, array);
    chimera_rest_send_json(evpl, request, 200, array);
} /* chimera_rest_handle_principal_map_list */

/* POST /api/v1/gss/revoke {"acceptor": "..."}: end every security context
 * accepted under that principal.  200 {"revoked": n}. */
void
chimera_rest_handle_gss_revoke(
    struct evpl                *evpl,
    struct evpl_http_request   *request,
    struct chimera_rest_thread *thread,
    const char                 *body,
    int                         body_len)
{
    json_t      *root, *obj;
    json_error_t error;
    const char  *acceptor;
    int          revoked;

    (void) thread;

    root = json_loadb(body, body_len, 0, &error);
    if (!root) {
        chimera_rest_send_error(evpl, request, 400, "Bad Request", error.text);
        return;
    }

    if (pmap_opt_string(root, "acceptor", &acceptor) || !acceptor ||
        !acceptor[0]) {
        json_decref(root);
        chimera_rest_send_error(evpl, request, 400, "Bad Request",
                                "acceptor (non-empty string) is required");
        return;
    }

    revoked = chimera_nfs_gss_revoke(acceptor);
    json_decref(root);

    obj = json_object();
    json_object_set_new(obj, "revoked", json_integer(revoked));
    chimera_rest_send_json(evpl, request, 200, obj);
} /* chimera_rest_handle_gss_revoke */
