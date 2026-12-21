// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
// SPDX-License-Identifier: LGPL-2.1-only

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <jansson.h>

#include "daemon/daemon_params.h"

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "failed line %d: %s\n", __LINE__, #x); return 1; } } while (0)

#define MAX_MESSAGES 32

static char messages[MAX_MESSAGES][512];
static int  message_count;

static void
collect(
    void       *arg,
    const char *message)
{
    (void) arg;
    if (message_count < MAX_MESSAGES) {
        snprintf(messages[message_count++], sizeof(messages[0]), "%s", message);
    }
} /* collect */

static int
has_message(const char *text)
{
    for (int i = 0; i < message_count; i++) {
        if (strcmp(messages[i], text) == 0) {
            return 1;
        }
    }
    return 0;
} /* has_message */

static enum chimera_cfg_result
fatal_custom(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    (void) value;
    chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path, "exploded");
    return CHIMERA_CFG_FATAL;
} /* fatal_custom */

static const struct chimera_cfg_param t_b[] = {
    CHIMERA_CFG_BOOL("ok", chimera_server_config_set_nfs4_drc),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param t_a[] = {
    CHIMERA_CFG_BLOCK("b", t_b),
    CHIMERA_CFG_END
};

/* A CUSTOM row that walks its value against t_b, as the daemon's custom
 * rows walk the entries of an array. */
static enum chimera_cfg_result
walk_custom(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    return chimera_cfg_walk(ctx, t_b, value, path);
} /* walk_custom */

static const struct chimera_cfg_param t_strict[] = {
    CHIMERA_CFG_BLOCK("a",      t_a),
    CHIMERA_CFG_CUSTOM("entry", walk_custom),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param t_params[] = {
    CHIMERA_CFG_BOOL("delegations", chimera_server_config_set_nfs4_delegations),
    CHIMERA_CFG_U32("lease_time",   chimera_server_config_set_nfs4_lease_time,        1,
                    INT32_MAX),
    CHIMERA_CFG_INT("node_id",      chimera_server_config_set_nfs4_node_id,           1,
                    65534),
    CHIMERA_CFG_INT("port",         chimera_server_config_set_nfs_port,               INT32_MIN,
                    INT32_MAX),
    CHIMERA_CFG_U64("scope",        chimera_server_config_set_nfs_server_scope,       0,
                    INT64_MAX),
    CHIMERA_CFG_STRING("kv",        chimera_server_config_set_kv_module),
    CHIMERA_CFG_INT("readonly",     NULL,                                             0,
                    10),
    CHIMERA_CFG_OBJECT("obj"),
    CHIMERA_CFG_ARRAY("arr"),
    CHIMERA_CFG_ANY("any"),
    CHIMERA_CFG_BLOCK("a",          t_a),
    CHIMERA_CFG_CUSTOM("boom",      fatal_custom),
    CHIMERA_CFG_STRICT_BLOCK("s",   t_strict),
    CHIMERA_CFG_END
};

static json_t *
parse(const char *text)
{
    json_t *doc = json_loads(text, 0, NULL);

    if (!doc) {
        fprintf(stderr, "bad test json: %s\n", text);
        exit(2);
    }
    return doc;
} /* parse */

static void
ctx_init(
    struct chimera_cfg_ctx       *ctx,
    struct chimera_server_config *config,
    json_t                       *doc)
{
    memset(ctx, 0, sizeof(*ctx));
    ctx->server_config = config;
    ctx->root          = doc;
    ctx->report        = collect;
    message_count      = 0;
} /* ctx_init */

static int
test_values_applied(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse(
        "{\"delegations\":true,\"lease_time\":120,\"node_id\":7,\"port\":2050,"
        "\"scope\":5,\"kv\":\"memkv\",\"readonly\":3}");
    struct chimera_cfg_ctx        ctx;
    enum chimera_cfg_result       rc;

    ctx_init(&ctx, config, doc);
    rc = chimera_cfg_walk(&ctx, t_params, doc, "t");

    CHECK(rc == CHIMERA_CFG_OK);
    CHECK(ctx.invalid == 0);
    CHECK(message_count == 0);
    CHECK(chimera_server_config_get_nfs4_delegations(config) == 1);
    CHECK(chimera_server_config_get_nfs4_lease_time(config) == 120);
    CHECK(chimera_server_config_get_nfs4_node_id(config) == 7);
    CHECK(chimera_server_config_get_nfs_port(config) == 2050);
    {
        const uint8_t *scope;

        CHECK(chimera_server_config_get_nfs_server_scope(config, &scope) == 8);
        CHECK(scope[0] == 5 && scope[1] == 0);
    }
    CHECK(strcmp(chimera_server_config_get_kv_module(config), "memkv") == 0);

    json_decref(doc);
    free(config);
    return 0;
} /* test_values_applied */

static int
test_unknown_key_reported(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse("{\"bogus\":1}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.bogus: unknown parameter"));
    CHECK(ctx.invalid == 1);

    json_decref(doc);
    free(config);
    return 0;
} /* test_unknown_key_reported */

static int
test_wrong_type_keeps_default(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    uint32_t                      lease  = chimera_server_config_get_nfs4_lease_time(config);
    int                           deleg  = chimera_server_config_get_nfs4_delegations(config);
    json_t                       *doc    = parse("{\"lease_time\":\"90\",\"delegations\":1}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.lease_time: expected an integer, got a string"));
    CHECK(has_message("config: t.delegations: expected a boolean, got an integer"));
    CHECK(chimera_server_config_get_nfs4_lease_time(config) == lease);
    CHECK(chimera_server_config_get_nfs4_delegations(config) == deleg);
    CHECK(ctx.invalid == 2);

    json_decref(doc);
    free(config);
    return 0;
} /* test_wrong_type_keeps_default */

static int
test_null_and_real_rejected(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse("{\"lease_time\":null}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.lease_time: expected an integer, got null"));
    json_decref(doc);

    doc = parse("{\"lease_time\":90.0}");
    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.lease_time: expected an integer, got a real"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_null_and_real_rejected */

static int
test_out_of_range(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    int                           node   = chimera_server_config_get_nfs4_node_id(config);
    int                           port   = chimera_server_config_get_nfs_port(config);
    json_t                       *doc    = parse("{\"node_id\":70000}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.node_id: 70000 is out of range 1..65534"));
    json_decref(doc);

    doc = parse("{\"port\":1099511627776}");
    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.port: 1099511627776 is out of range -2147483648..2147483647"));

    CHECK(chimera_server_config_get_nfs4_node_id(config) == node);
    CHECK(chimera_server_config_get_nfs_port(config) == port);

    json_decref(doc);
    free(config);
    return 0;
} /* test_out_of_range */

static int
test_nested_paths(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse("{\"a\":{\"b\":{\"ok\":true,\"bogus\":0}}}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.a.b.bogus: unknown parameter"));
    CHECK(chimera_server_config_get_nfs4_drc(config) == 1);

    json_decref(doc);
    free(config);
    return 0;
} /* test_nested_paths */

static int
test_block_not_object(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse("{\"a\":[]}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.a: expected an object, got an array"));
    CHECK(ctx.invalid == 1);

    json_decref(doc);
    free(config);
    return 0;
} /* test_block_not_object */

static int
test_validate_only_rows(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse("{\"obj\":{},\"arr\":[],\"any\":\"x\",\"readonly\":11}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(message_count == 1);
    CHECK(has_message("config: t.readonly: 11 is out of range 0..10"));
    json_decref(doc);

    doc = parse("{\"obj\":1}");
    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: t.obj: expected an object, got an integer"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_validate_only_rows */

static int
test_custom_fatal_does_not_stop_walk(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse("{\"boom\":1,\"bogus\":2}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_FATAL);
    CHECK(has_message("config: t.boom: exploded"));
    CHECK(has_message("config: t.bogus: unknown parameter"));
    CHECK(ctx.invalid == 2);
    CHECK(ctx.fatal == 1);

    json_decref(doc);
    free(config);
    return 0;
} /* test_custom_fatal_does_not_stop_walk */

/* Inside a strict block an unknown key is fatal at every depth, a custom
 * row's own walk included; the walk goes on, and past the block an unknown
 * key is only invalid again. */
static int
test_strict_block(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse(
        "{\"s\":{\"bogus\":1,\"a\":{\"b\":{\"bogus\":2,\"ok\":true}},"
        "\"entry\":{\"bogus\":3}},\"bogus\":4}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_FATAL);
    CHECK(has_message("config: t.s.bogus: unknown parameter"));
    CHECK(has_message("config: t.s.a.b.bogus: unknown parameter"));
    CHECK(has_message("config: t.s.entry.bogus: unknown parameter"));
    CHECK(has_message("config: t.bogus: unknown parameter"));
    CHECK(ctx.invalid == 4);
    CHECK(ctx.fatal == 3);
    CHECK(ctx.unknown_fatal == 0);
    CHECK(chimera_server_config_get_nfs4_drc(config) == 1);
    json_decref(doc);

    /* A strict block with only known keys is not a problem. */
    doc = parse("{\"s\":{\"a\":{\"b\":{\"ok\":false}}}}");
    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "t") == CHIMERA_CFG_OK);
    CHECK(ctx.invalid == 0);

    json_decref(doc);
    free(config);
    return 0;
} /* test_strict_block */

static int
test_root_path_has_no_leading_dot(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse("{\"bogus\":1}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, t_params, doc, "") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: bogus: unknown parameter"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_root_path_has_no_leading_dot */

static int
test_null_object(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, NULL);
    CHECK(chimera_cfg_walk(&ctx, t_params, NULL, "x") == CHIMERA_CFG_INVALID);
    CHECK(has_message("config: x: expected an object, got null"));
    CHECK(ctx.invalid == 1);

    free(config);
    return 0;
} /* test_null_object */

int
main(void)
{
    int failed = 0;

    failed |= test_values_applied();
    failed |= test_unknown_key_reported();
    failed |= test_wrong_type_keeps_default();
    failed |= test_null_and_real_rejected();
    failed |= test_out_of_range();
    failed |= test_nested_paths();
    failed |= test_block_not_object();
    failed |= test_validate_only_rows();
    failed |= test_custom_fatal_does_not_stop_walk();
    failed |= test_strict_block();
    failed |= test_root_path_has_no_leading_dot();
    failed |= test_null_object();

    return failed ? 1 : 0;
} /* main */
