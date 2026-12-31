// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * /api/v1/principal_map over the in-process REST API:
 *
 *   1. An upsert answers 200 and the entry is listed with its groups; a second
 *      upsert of the same (acceptor, principal) replaces it.
 *   2. The same principal under two acceptors is two entries, and an entry
 *      without an acceptor is listed without the field.
 *   3. Delete answers 204 and then 404, and removes only the entry named.
 *   4. The limits themselves are accepted: uid and gid 4294967295, the largest
 *      group list, the longest name.
 *   5. Every malformed body is refused with 400 and changes nothing.
 *   6. Methods the routes do not implement are 405.
 *   7. POST /api/v1/gss/revoke answers with the number of contexts ended, and
 *      refuses a missing or empty acceptor.
 *   8. principal_map_only without Kerberos is ignored: the mode stays off.
 */

#include "ctl_mbt_common.h"

#include <jansson.h>

#include "server/nfs/nfs.h"
#include "vfs/sdk/vfs_cred.h"

#define MAP   "/api/v1/principal_map"
#define DEL   "/api/v1/principal_map/delete"
#define GSS   "/api/v1/gss/revoke"
#define ACC_A "nfs/a.example@CORP.LOCAL"
#define ACC_B "nfs/b.example@CORP.LOCAL"
#define ALICE "alice@CORP.LOCAL"

static int passed, failed;

static void
ck(
    int         ok,
    const char *name)
{
    fprintf(stderr, "  %s: %s\n", ok ? "PASS" : "FAIL", name);
    if (ok) {
        passed++;
    } else {
        failed++;
    }
} /* ck */

/* POST a body and check the status. */
static void
post(
    struct ctl_conn *api,
    const char      *url,
    const char      *body,
    int              want,
    const char      *name)
{
    struct ctl_res res;

    ctl_post(api, url, body, &res);
    if (res.status != want) {
        fprintf(stderr, "    expected %d, got %d; body: %.*s\n", want,
                res.status, res.body_len > 300 ? 300 : res.body_len, res.body);
    }
    ck(res.status == want, name);
} /* post */

/* The whole map, as the API lists it.  The caller drops the reference. */
static json_t *
list_map(struct ctl_conn *api)
{
    struct ctl_res res;
    json_error_t   err;
    json_t        *root;

    ctl_get(api, MAP, &res);
    root = res.status == 200 ? json_loadb(res.body, res.body_len, 0, &err) : NULL;
    if (!json_is_array(root)) {
        fprintf(stderr, "ctl: the map did not list as an array (status %d)\n",
                res.status);
        exit(1);
    }
    return root;
} /* list_map */

/* The entry for (acceptor, principal), or NULL.  A NULL acceptor matches only
 * an entry listed without the field. */
static json_t *
find_entry(
    json_t     *map,
    const char *acceptor,
    const char *principal)
{
    json_t *e;
    size_t  i;

    json_array_foreach(map, i, e)
    {
        json_t     *a = json_object_get(e, "acceptor");
        const char *p = json_string_value(json_object_get(e, "principal"));

        if (!p || strcmp(p, principal) != 0) {
            continue;
        }
        if (acceptor ? (json_is_string(a) &&
                        strcmp(json_string_value(a), acceptor) == 0) : !a) {
            return e;
        }
    }
    return NULL;
} /* find_entry */

static int
entry_is(
    json_t    *e,
    json_int_t uid,
    json_int_t gid,
    size_t     num_gids)
{
    return e &&
           json_integer_value(json_object_get(e, "uid")) == uid &&
           json_integer_value(json_object_get(e, "gid")) == gid &&
           json_is_array(json_object_get(e, "gids")) &&
           json_array_size(json_object_get(e, "gids")) == num_gids;
} /* entry_is */

static void
check_lifecycle(struct ctl_conn *api)
{
    json_t *map, *e, *gids;

    map = list_map(api);
    ck(json_array_size(map) == 0, "list/empty-at-start");
    json_decref(map);

    /* ---- 1. upsert and replace ----------------------------------------- */

    post(api, MAP, "{\"acceptor\":\"" ACC_A "\",\"principal\":\"" ALICE "\","
         "\"uid\":1105,\"gid\":1106,\"gids\":[2000,2001]}", 200, "upsert/create");
    map  = list_map(api);
    e    = find_entry(map, ACC_A, ALICE);
    gids = json_object_get(e, "gids");
    ck(entry_is(e, 1105, 1106, 2) &&
       json_integer_value(json_array_get(gids, 0)) == 2000 &&
       json_integer_value(json_array_get(gids, 1)) == 2001,
       "upsert/listed-with-its-groups");
    json_decref(map);

    post(api, MAP, "{\"acceptor\":\"" ACC_A "\",\"principal\":\"" ALICE "\","
         "\"uid\":1205,\"gid\":1206}", 200, "upsert/replace");
    map = list_map(api);
    ck(json_array_size(map) == 1 &&
       entry_is(find_entry(map, ACC_A, ALICE), 1205, 1206, 0),
       "upsert/replaced-not-added");
    json_decref(map);

    /* ---- 2. the acceptor is part of the key ----------------------------- */

    post(api, MAP, "{\"acceptor\":\"" ACC_B "\",\"principal\":\"" ALICE "\","
         "\"uid\":2105,\"gid\":2105}", 200, "upsert/second-acceptor");
    post(api, MAP, "{\"principal\":\"" ALICE "\",\"uid\":3105,\"gid\":3105,"
         "\"gids\":[]}", 200, "upsert/no-acceptor");
    map = list_map(api);
    ck(json_array_size(map) == 3 &&
       entry_is(find_entry(map, ACC_A, ALICE), 1205, 1206, 0) &&
       entry_is(find_entry(map, ACC_B, ALICE), 2105, 2105, 0) &&
       entry_is(find_entry(map, NULL, ALICE), 3105, 3105, 0),
       "list/three-entries-for-one-principal");
    json_decref(map);

    /* ---- 3. delete ------------------------------------------------------ */

    post(api, DEL, "{\"acceptor\":\"" ACC_B "\",\"principal\":\"" ALICE "\"}",
         204, "delete/by-acceptor");
    post(api, DEL, "{\"acceptor\":\"" ACC_B "\",\"principal\":\"" ALICE "\"}",
         404, "delete/twice-is-404");
    map = list_map(api);
    ck(json_array_size(map) == 2 && !find_entry(map, ACC_B, ALICE),
       "delete/removes-only-its-entry");
    json_decref(map);

    post(api, DEL, "{\"principal\":\"" ALICE "\"}", 204, "delete/no-acceptor");
    map = list_map(api);
    ck(json_array_size(map) == 1 && find_entry(map, ACC_A, ALICE),
       "delete/no-acceptor-is-not-a-wildcard");
    json_decref(map);
} /* check_lifecycle */

/* A body with `num_gids` groups. */
static void
gids_body(
    char *out,
    int   size,
    int   num_gids)
{
    int len, i;

    len = snprintf(out, size, "{\"principal\":\"groups@R\",\"uid\":4294967295,"
                   "\"gid\":4294967295,\"gids\":[");
    for (i = 0; i < num_gids; i++) {
        len += snprintf(out + len, size - len, "%s%u", i ? "," : "",
                        4294967295U - i);
    }
    snprintf(out + len, size - len, "]}");
} /* gids_body */

/* A body whose principal or acceptor is `name_len` bytes long. */
static void
name_body(
    char *out,
    int   size,
    int   in_acceptor,
    int   name_len)
{
    char name[CHIMERA_NFS_PRINCIPAL_MAX + 1];

    memset(name, 'n', name_len);
    name[name_len] = '\0';
    if (in_acceptor) {
        snprintf(out, size, "{\"acceptor\":\"%s\",\"principal\":\"x@R\","
                 "\"uid\":1,\"gid\":1}", name);
    } else {
        snprintf(out, size, "{\"principal\":\"%s\",\"uid\":1,\"gid\":1}", name);
    }
} /* name_body */

static void
check_limits(struct ctl_conn *api)
{
    char    body[1024];
    json_t *map;

    gids_body(body, sizeof(body), CHIMERA_VFS_CRED_MAX_GIDS);
    post(api, MAP, body, 200, "limits/most-groups");
    map = list_map(api);
    ck(entry_is(find_entry(map, NULL, "groups@R"), 4294967295LL, 4294967295LL,
                CHIMERA_VFS_CRED_MAX_GIDS), "limits/listed-in-full");
    json_decref(map);

    name_body(body, sizeof(body), 0, CHIMERA_NFS_PRINCIPAL_MAX - 1);
    post(api, MAP, body, 200, "limits/longest-principal");
} /* check_limits */

static void
check_refusals(struct ctl_conn *api)
{
    static const struct {
        const char *url;
        const char *body;
        const char *name;
    }       bad[] = {
        { MAP, "{not json",
          "upsert/malformed-json"                                                                                                                    },
        { MAP, NULL,
          "upsert/no-body"                                                                                                                                                                                           },
        { MAP, "{\"uid\":1,\"gid\":1}",
          "upsert/no-principal"                                                                                                                                                                                                                                                     },
        { MAP, "{\"principal\":7,\"uid\":1,\"gid\":1}",
          "upsert/principal-not-string"                                                                                                                                                                                                                                                                                                            },
        { MAP, "{\"principal\":\"\",\"uid\":1,\"gid\":1}",
          "upsert/empty-principal"                                                                                                                                                                                                                                                                                                                                                                                },
        { MAP, "{\"acceptor\":1,\"principal\":\"x@R\",\"uid\":1,\"gid\":1}",
          "upsert/acceptor-not-string" },
        { MAP, "{\"principal\":\"x@R\",\"gid\":1}",
          "upsert/no-uid"                                                                                                                                                                                                                                                                                                                                                                                                                                                        },
        { MAP, "{\"principal\":\"x@R\",\"uid\":1}",
          "upsert/no-gid"                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       },
        { MAP, "{\"principal\":\"x@R\",\"uid\":\"1\",\"gid\":1}",
          "upsert/uid-not-integer"                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             },
        { MAP, "{\"principal\":\"x@R\",\"uid\":1,\"gid\":-1}",
          "upsert/negative-gid"                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               },
        { MAP, "{\"principal\":\"x@R\",\"uid\":4294967296,\"gid\":1}",
          "upsert/uid-too-large" },
        { MAP, "{\"principal\":\"x@R\",\"uid\":1,\"gid\":1,\"gids\":5}",
          "upsert/gids-not-array" },
        { MAP, "{\"principal\":\"x@R\",\"uid\":1,\"gid\":1,\"gids\":[1,\"2\"]}",
          "upsert/group-not-integer" },
        { MAP, "{\"principal\":\"x@R\",\"uid\":1,\"gid\":1,\"gids\":[1,-2]}",
          "upsert/negative-group" },
        { MAP, "{\"principal\":\"x@R\",\"uid\":1,\"gid\":1,\"gids\":[4294967296]}",
          "upsert/group-too-large" },
        { DEL, "{not json",
          "delete/malformed-json"                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            },
        { DEL, "{}",
          "delete/no-principal"                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         },
        { DEL, "{\"acceptor\":1,\"principal\":\"x@R\"}",
          "delete/acceptor-not-string"                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  },
    };
    char    body[1024];
    json_t *before = list_map(api);
    json_t *after;
    size_t  i;

    for (i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        post(api, bad[i].url, bad[i].body, 400, bad[i].name);
    }

    gids_body(body, sizeof(body), CHIMERA_VFS_CRED_MAX_GIDS + 1);
    post(api, MAP, body, 400, "upsert/too-many-groups");
    name_body(body, sizeof(body), 0, CHIMERA_NFS_PRINCIPAL_MAX);
    post(api, MAP, body, 400, "upsert/principal-too-long");
    name_body(body, sizeof(body), 1, CHIMERA_NFS_ACCEPTOR_MAX);
    post(api, MAP, body, 400, "upsert/acceptor-too-long");

    after = list_map(api);
    ck(json_equal(before, after), "refusals/change-nothing");
    json_decref(before);
    json_decref(after);
} /* check_refusals */

static void
check_gss_revoke(struct ctl_conn *api)
{
    struct ctl_res res;

    /* No client holds a context here, so the count is 0. */
    ctl_post(api, GSS, "{\"acceptor\":\"" ACC_A "\"}", &res);
    ck(res.status == 200 && strstr(res.body, "\"revoked\":0"),
       "gss-revoke/answers-the-count");
    post(api, GSS, "{not json", 400, "gss-revoke/malformed-json");
    post(api, GSS, "{}", 400, "gss-revoke/no-acceptor");
    post(api, GSS, "{\"acceptor\":\"\"}", 400, "gss-revoke/empty-acceptor");
    post(api, GSS, "{\"acceptor\":7}", 400, "gss-revoke/acceptor-not-string");
} /* check_gss_revoke */

static void
check_methods(struct ctl_conn *api)
{
    struct ctl_res res;

    /* With a body the answer must wait for it, or it is never sent. */
    ctl_http(api, EVPL_HTTP_REQUEST_TYPE_PUT, MAP, "{}", &res);
    ck(res.status == 405, "method/put-map-is-405");
    ctl_http(api, EVPL_HTTP_REQUEST_TYPE_PUT, DEL, "{}", &res);
    ck(res.status == 405, "method/put-delete-is-405");
    ctl_http(api, EVPL_HTTP_REQUEST_TYPE_DELETE, MAP, "{}", &res);
    ck(res.status == 405, "method/delete-map-with-body-is-405");
    ctl_delete(api, MAP, &res);
    ck(res.status == 405, "method/delete-map-is-405");
    ctl_get(api, DEL, &res);
    ck(res.status == 405, "method/get-delete-is-405");
    ctl_http(api, EVPL_HTTP_REQUEST_TYPE_PUT, GSS, "{}", &res);
    ck(res.status == 405, "method/put-gss-revoke-is-405");
    ctl_get(api, GSS, &res);
    ck(res.status == 405, "method/get-gss-revoke-is-405");
    ctl_get(api, MAP "/nonesuch", &res);
    ck(res.status == 404, "method/unknown-subpath-is-404");
} /* check_methods */

int
main(void)
{
    struct ctl_env      env;
    struct ctl_env_opts opts = { 0 };
    struct ctl_conn    *api;

    opts.nfs_enabled = 1;
    /* Kerberos is off, so the server must say so and leave the mode off. */
    opts.principal_map_only = 1;

    ctl_env_open(&env, &opts);
    api = ctl_conn_open(env.evpl, env.agent, CTL_REST_PORT);

    ck(!chimera_nfs_principal_map_get_only(), "map-only/ignored-without-kerberos");
    check_lifecycle(api);
    check_limits(api);
    check_refusals(api);
    check_gss_revoke(api);
    check_methods(api);

    ctl_conn_close(api);
    ctl_env_close(&env);

    fprintf(stderr, "\n%d passed, %d failed\n", passed, failed);

    return failed ? 1 : 0;
} /* main */
