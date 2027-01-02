// SPDX-FileCopyrightText: 2026-2027 Chimera-NAS Project Contributors
// SPDX-License-Identifier: LGPL-2.1-only

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <jansson.h>

#include "daemon/daemon_server_params.h"
#include "server/server_config_internal.h"

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "failed line %d: %s\n", __LINE__, #x); return 1; } } while (0)

#define MAX_MESSAGES 32

static char                    messages[MAX_MESSAGES][512];
static int                     message_count;
static enum chimera_cfg_result last_result;
static int                     last_fatal;

#define EXPECT_OK()      CHECK(last_result == CHIMERA_CFG_OK && last_fatal == 0)
#define EXPECT_INVALID() CHECK(last_result == CHIMERA_CFG_INVALID && last_fatal == 0)
#define EXPECT_FATAL()   CHECK(last_result == CHIMERA_CFG_FATAL && last_fatal == 1)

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
apply(
    const char                   *text,
    struct chimera_server_config *config,
    json_t                      **docp)
{
    struct chimera_cfg_ctx ctx;

    *docp = parse(text);
    ctx_init(&ctx, config, *docp);
    last_result = chimera_daemon_apply_config(&ctx);
    last_fatal  = ctx.fatal;
    return ctx.invalid;
} /* apply */

static int
test_new_form_applies(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"named_streams\":true,\"smb_auth\":{\"winbind_domain\":\"EX\"},"
        "\"protocols\":{"
        "\"nfs\":{\"enabled\":true,\"port\":2050,\"node_id\":9,"
        "\"auth\":{\"kerberos_keytab\":\"/k\"},"
        "\"versions\":{\"3\":{\"nsm_name\":\"nas\"},\"4\":{\"lease_time\":120}}},"
        "\"smb\":{\"leases\":true},\"s3\":{\"port\":9100},\"fuse\":{\"enabled\":true}}}}",
        config, &doc);

    CHECK(invalid == 0);
    CHECK(message_count == 0);
    CHECK(chimera_server_config_get_nfs_enabled(config) == 1);
    CHECK(chimera_server_config_get_nfs_port(config) == 2050);
    CHECK(chimera_server_config_get_nfs4_node_id(config) == 9);
    CHECK(strcmp(chimera_server_config_get_nfs_kerberos_keytab(config), "/k") == 0);
    CHECK(strcmp(chimera_server_config_get_nfs_nsm_name(config), "nas") == 0);
    CHECK(chimera_server_config_get_nfs4_lease_time(config) == 120);
    CHECK(chimera_server_config_get_smb_leases(config) == 1);
    CHECK(chimera_server_config_get_s3_port(config) == 9100);
    CHECK(chimera_server_config_get_fuse_enabled(config) == 1);
    CHECK(chimera_server_config_get_smb_named_streams(config) == 1);
    CHECK(strcmp(chimera_server_config_get_smb_winbind_domain(config), "EX") == 0);

    json_decref(doc);
    free(config);
    return 0;
} /* test_new_form_applies */

static int
test_old_flat_keys_unknown(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"nfs_enabled\":true,\"nfs4_lease_time\":5,\"sync_delegation\":true}}",
        config, &doc);

    CHECK(invalid == 3);
    EXPECT_INVALID();
    CHECK(has_message("config: server.nfs_enabled: unknown parameter"));
    CHECK(has_message("config: server.nfs4_lease_time: unknown parameter"));
    CHECK(has_message("config: server.sync_delegation: unknown parameter"));
    CHECK(chimera_server_config_get_nfs_enabled(config) == 0);

    json_decref(doc);
    free(config);
    return 0;
} /* test_old_flat_keys_unknown */

static int
test_old_name_inside_new_block(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    int                           port   = chimera_server_config_get_nfs_port(config);
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"nfs_port\":1,\"nfs4_lease_time\":5}}}}",
        config, &doc);

    CHECK(invalid == 2);
    CHECK(last_result == CHIMERA_CFG_FATAL && last_fatal == 2);
    CHECK(has_message("config: server.protocols.nfs.nfs_port: unknown parameter"));
    CHECK(has_message("config: server.protocols.nfs.nfs4_lease_time: unknown parameter"));
    CHECK(chimera_server_config_get_nfs_port(config) == port);

    json_decref(doc);
    free(config);
    return 0;
} /* test_old_name_inside_new_block */

static int
test_minor_version_block_unknown(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"4.1\":{\"lease_time\":5}}}}}}",
        config, &doc);

    CHECK(invalid == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.nfs.versions.4.1: unknown parameter"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_minor_version_block_unknown */

/* An unknown key anywhere under server.protocols is fatal: a misspelt
 * encryption, enabled or kerberos key must not leave the weaker default in
 * place.  The walk goes on, so the keys after it still apply. */
static int
test_unknown_under_protocols_fatal(void)
{
    static const char *const      docs[][2] = {
        { "{\"server\":{\"protocols\":{\"nsf\":{},\"s3\":{\"port\":9100}}}}",
          "config: server.protocols.nsf: unknown parameter" },
        { "{\"server\":{\"protocols\":{\"smb\":{\"encrytpion\":\"required\"},"
          "\"s3\":{\"port\":9100}}}}",
          "config: server.protocols.smb.encrytpion: unknown parameter" },
        { "{\"server\":{\"protocols\":{\"nfs\":{\"auth\":{\"kerberos_enable\":true}},"
          "\"s3\":{\"port\":9100}}}}",
          "config: server.protocols.nfs.auth.kerberos_enable: unknown parameter" },
        { "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"3\":{\"enable\":false}}},"
          "\"s3\":{\"port\":9100}}}}",
          "config: server.protocols.nfs.versions.3.enable: unknown parameter" },
    };
    struct chimera_server_config *config;
    json_t                       *doc;

    for (unsigned i = 0; i < sizeof(docs) / sizeof(docs[0]); i++) {
        config = chimera_server_config_init();
        CHECK(apply(docs[i][0], config, &doc) == 1);
        EXPECT_FATAL();
        CHECK(has_message(docs[i][1]));
        CHECK(chimera_server_config_get_s3_port(config) == 9100);
        json_decref(doc);
        free(config);
    }
    return 0;
} /* test_unknown_under_protocols_fatal */

static int
test_removed_top_level_sections(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply("{\"s3_anon\":{},\"s3_bucket_root\":\"/x\"}", config, &doc);

    CHECK(invalid == 2);
    CHECK(has_message("config: s3_anon: unknown parameter"));
    CHECK(has_message("config: s3_bucket_root: unknown parameter"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_removed_top_level_sections */

static int
test_strict_booleans(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    int                           sign   = chimera_server_config_get_nfs_fh_sign(config);
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"fh_sign\":\"true\"},\"smb\":{\"compression\":1}}}}",
        config, &doc);

    CHECK(invalid == 2);
    CHECK(has_message("config: server.protocols.nfs.fh_sign: expected a boolean, got a string"));
    CHECK(has_message("config: server.protocols.smb.compression: expected a boolean, got an integer"));
    CHECK(chimera_server_config_get_nfs_fh_sign(config) == sign);
    CHECK(sign == 1);

    json_decref(doc);
    free(config);
    return 0;
} /* test_strict_booleans */

/* principal_map_only decides who may be root, so anything but a boolean stops
 * the daemon rather than leaving name lookup in place. */
static int
test_principal_map_only(void)
{
    static const char *const      values[] = { "\"true\"", "1", "null" };
    static const char *const      types[]  = { "a string", "an integer", "null" };
    struct chimera_server_config *config   = chimera_server_config_init();
    json_t                       *doc;
    char                          text[256], want[256];

    CHECK(chimera_server_config_get_nfs_principal_map_only(config) == 0);
    CHECK(apply("{\"server\":{\"protocols\":{\"nfs\":{\"auth\":"
                "{\"principal_map_only\":true}}}}}", config, &doc) == 0);
    EXPECT_OK();
    CHECK(chimera_server_config_get_nfs_principal_map_only(config) == 1);
    json_decref(doc);
    CHECK(apply("{\"server\":{\"protocols\":{\"nfs\":{\"auth\":"
                "{\"principal_map_only\":false}}}}}", config, &doc) == 0);
    CHECK(chimera_server_config_get_nfs_principal_map_only(config) == 0);
    json_decref(doc);

    for (unsigned i = 0; i < sizeof(values) / sizeof(values[0]); i++) {
        snprintf(text, sizeof(text), "{\"server\":{\"protocols\":{\"nfs\":{\"auth\":"
                 "{\"principal_map_only\":%s}}}}}", values[i]);
        snprintf(want, sizeof(want), "config: server.protocols.nfs.auth.principal_map_only: "
                 "expected a boolean, got %s", types[i]);
        CHECK(apply(text, config, &doc) == 1);
        EXPECT_FATAL();
        CHECK(has_message(want));
        CHECK(chimera_server_config_get_nfs_principal_map_only(config) == 0);
        json_decref(doc);
    }

    free(config);
    return 0;
} /* test_principal_map_only */

static int
test_validate_only_server_rows(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"metrics_port\":0,\"rest_ssl_cert\":\"/c\","
        "\"protocols\":{\"s3\":{\"bucket_root\":\"/b\"}}}}",
        config, &doc);

    CHECK(invalid == 0);
    CHECK(message_count == 0);
    json_decref(doc);

    invalid = apply("{\"server\":{\"metrics_port\":\"x\"}}", config, &doc);
    CHECK(invalid == 1);
    CHECK(has_message("config: server.metrics_port: expected an integer, got a string"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_validate_only_server_rows */

static int
test_export_params(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc    = parse("{\"path\":\"/d\",\"acess\":\"ro\",\"root_squash\":true}");
    struct chimera_cfg_ctx        ctx;

    ctx_init(&ctx, config, doc);
    CHECK(chimera_cfg_walk(&ctx, chimera_daemon_export_params, doc, "exports./e") ==
          CHIMERA_CFG_INVALID);
    CHECK(ctx.invalid == 2);
    CHECK(has_message("config: exports./e.acess: unknown parameter"));
    CHECK(has_message("config: exports./e.root_squash: unknown parameter"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_export_params */

static int
test_max_exports(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"max_exports\":10}}}}", config, &doc);

    CHECK(invalid == 0);
    EXPECT_OK();
    CHECK(chimera_server_config_get_nfs_max_exports(config) == 10);
    json_decref(doc);

    invalid = apply("{\"server\":{\"protocols\":{\"nfs\":{\"max_exports\":0}}}}", config, &doc);
    CHECK(invalid == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.nfs.max_exports: expected an integer 1..65535"));
    json_decref(doc);

    invalid = apply("{\"server\":{\"protocols\":{\"nfs\":{\"max_exports\":\"10\"}}}}", config, &doc);
    CHECK(invalid == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.nfs.max_exports: expected an integer 1..65535"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_max_exports */

static int
test_nfs3_enabled(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"3\":{\"enabled\":false}}}}}}",
        config, &doc);

    CHECK(invalid == 0);
    EXPECT_OK();
    CHECK(chimera_server_config_get_nfs3_disabled(config) == 1);
    json_decref(doc);
    free(config);

    config  = chimera_server_config_init();
    invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"3\":{\"enabled\":true}}}}}}",
        config, &doc);
    CHECK(invalid == 0);
    EXPECT_OK();
    CHECK(chimera_server_config_get_nfs3_disabled(config) == 0);
    json_decref(doc);

    invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"3\":{\"enabled\":\"no\"}}}}}}",
        config, &doc);
    CHECK(invalid == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.nfs.versions.3.enabled: expected a boolean, got a string"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_nfs3_enabled */

static int
test_clientid_allocator(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"4\":"
        "{\"clientid_allocator\":{\"backend\":\"local\"}}}}}}}",
        config, &doc);

    CHECK(invalid == 0);
    EXPECT_OK();
    CHECK(strcmp(chimera_server_config_get_nfs4_clientid_allocator(config),
                 "{\"backend\":\"local\"}") == 0);
    json_decref(doc);

    invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"4\":{\"clientid_allocator\":\"x\"}}}}}}",
        config, &doc);
    CHECK(invalid == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.nfs.versions.4.clientid_allocator: "
                      "expected a JSON object of at most 4095 bytes"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_clientid_allocator */

static int
smb_config(
    const char                   *smb_body,
    const char                   *extra,
    struct chimera_server_config *config,
    json_t                      **docp)
{
    char text[1024];

    snprintf(text, sizeof(text), "{\"server\":{\"protocols\":{\"smb\":{%s}}}%s}", smb_body, extra);
    return apply(text, config, docp);
} /* smb_config */

static int
test_encryption_values(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    static const char *const      bad[] = { "true", "1", "\"on\"", "\"disabled\"", "\"requried\"" };
    char                          body[128];

    CHECK(smb_config("\"encryption\":\"available\"", "", config, &doc) == 0);
    EXPECT_OK();
    CHECK(chimera_server_config_get_smb_encryption(config) == CHIMERA_SMB_ENCRYPTION_AVAILABLE);
    json_decref(doc);

    for (unsigned i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        snprintf(body, sizeof(body), "\"encryption\":%s", bad[i]);
        CHECK(smb_config(body, "", config, &doc) == 1);
        EXPECT_FATAL();
        CHECK(message_count == 1);
        CHECK(strncmp(messages[0], "config: server.protocols.smb.encryption: invalid value",
                      strlen("config: server.protocols.smb.encryption: invalid value")) == 0);
        json_decref(doc);
    }

    free(config);
    return 0;
} /* test_encryption_values */

static int
test_ciphers(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;

    CHECK(smb_config("\"encryption\":\"required\",\"encryption_ciphers\":[\"aes-256-gcm\"]",
                     "", config, &doc) == 0);
    EXPECT_OK();
    CHECK(message_count == 0);
    CHECK(chimera_server_config_get_smb_encryption_ciphers(config) == CHIMERA_SMB_CIPHER_AES_256_GCM);
    json_decref(doc);

    CHECK(smb_config("\"encryption_ciphers\":[\"AES-128-GMC\"]", "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.smb.encryption_ciphers: invalid entry 'AES-128-GMC' "
                      "(expected AES-128-CCM, AES-128-GCM, AES-256-CCM or AES-256-GCM)"));
    json_decref(doc);

    CHECK(smb_config("\"encryption_ciphers\":\"AES-128-GCM\"", "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.smb.encryption_ciphers: expected an array of cipher names"));
    json_decref(doc);

    CHECK(smb_config("\"encryption_ciphers\":[1]", "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.smb.encryption_ciphers: invalid entry '(not a string)' "
                      "(expected AES-128-CCM, AES-128-GCM, AES-256-CCM or AES-256-GCM)"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_ciphers */

static int
test_ciphers_empty_post_walk(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    static const char             text[] =
        "config: server.protocols.smb.encryption_ciphers: allows no cipher: no SMB client can encrypt";

    CHECK(smb_config("\"encryption\":\"required\",\"encryption_ciphers\":[]", "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(message_count == 1);
    CHECK(has_message(text));
    json_decref(doc);
    free(config);

    config = chimera_server_config_init();
    CHECK(smb_config("\"encryption\":\"off\",\"encryption_ciphers\":[]",
                     ",\"shares\":{\"s\":{\"encrypt_data\":true}}", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(has_message(text));
    json_decref(doc);
    free(config);

    /* Encryption off and no share encrypting: an empty list is harmless. */
    config = chimera_server_config_init();
    CHECK(smb_config("\"encryption\":\"off\",\"encryption_ciphers\":[]", "", config, &doc) == 0);
    EXPECT_OK();
    json_decref(doc);
    free(config);
    return 0;
} /* test_ciphers_empty_post_walk */

static int
test_multichannel(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;

    CHECK(smb_config("\"multichannel\":[{\"address\":\"192.0.2.1\",\"speed\":10},"
                     "{\"address\":\"192.0.2.2\",\"speed\":25,\"rdma\":true,\"rss\":true}]",
                     "", config, &doc) == 0);
    EXPECT_OK();
    CHECK(chimera_server_config_get_smb_num_nic_info(config) == 2);
    CHECK(strcmp(chimera_server_config_get_smb_nic_info(config, 1)->address, "192.0.2.2") == 0);
    CHECK(chimera_server_config_get_smb_nic_info(config, 1)->rdma == 1);
    json_decref(doc);

    CHECK(smb_config("\"multichannel\":{\"address\":\"x\"}", "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.smb.multichannel: must be an array of interface objects"));
    json_decref(doc);

    CHECK(smb_config("\"multichannel\":[{\"address\":\"192.0.2.1\",\"speed\":10,\"rss\":\"true\"}]",
                     "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.smb.multichannel: "
                      "rss and rdma on interface 0 must be booleans"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_multichannel */

static int
test_min_dialect(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;

    CHECK(smb_config("\"min_dialect\":\"3.0\"", "", config, &doc) == 0);
    EXPECT_OK();
    json_decref(doc);

    CHECK(smb_config("\"min_dialect\":\"4.0\"", "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.smb.min_dialect: invalid value '4.0' "
                      "(expected 2.0.2/2.1/3.0/3.0.2/3.1.1)"));
    json_decref(doc);

    CHECK(smb_config("\"min_dialect\":3", "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.smb.min_dialect: invalid value 3"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_min_dialect */

static int
test_s3_anon(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"protocols\":{\"s3\":{\"anon\":{\"uid\":1000}}}}}", config, &doc);

    CHECK(invalid == 0);
    EXPECT_OK();
    CHECK(chimera_server_config_get_s3_anon_uid(config) == 1000);
    CHECK(chimera_server_config_get_s3_anon_gid(config) == CHIMERA_S3_ANON_GID);
    json_decref(doc);
    free(config);

    config  = chimera_server_config_init();
    invalid = apply(
        "{\"server\":{\"protocols\":{\"s3\":{\"anon\":{\"uid\":\"x\",\"foo\":1}}}}}", config, &doc);
    CHECK(invalid == 2);
    EXPECT_FATAL();
    CHECK(has_message("config: server.protocols.s3.anon.uid: expected an integer, got a string"));
    CHECK(has_message("config: server.protocols.s3.anon.foo: unknown parameter"));
    CHECK(chimera_server_config_get_s3_anon_uid(config) == CHIMERA_S3_ANON_UID);

    json_decref(doc);
    free(config);
    return 0;
} /* test_s3_anon */

static int
test_pnfs_data_servers(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"4\":{\"pnfs\":"
        "{\"data_servers\":[{\"backing_path\":\"/b\"}]},\"lease_time\":7}}}}}}",
        config, &doc);

    CHECK(invalid == 1);
    EXPECT_INVALID();
    CHECK(message_count == 1);
    CHECK(strncmp(messages[0], "config: server.protocols.nfs.versions.4.pnfs.data_servers: entry 0: ",
                  strlen("config: server.protocols.nfs.versions.4.pnfs.data_servers: entry 0: ")) == 0);
    CHECK(chimera_server_config_get_nfs4_lease_time(config) == 7);

    json_decref(doc);
    free(config);
    return 0;
} /* test_pnfs_data_servers */

static int
test_vfs_not_object(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid = apply("{\"server\":{\"vfs\":[]}}", config, &doc);

    CHECK(invalid == 1);
    EXPECT_INVALID();
    CHECK(has_message("config: server.vfs: expected an object, got an array"));
    json_decref(doc);

    invalid = apply("{\"server\":{\"vfs\":{\"m\":{\"path\":\"/p\",\"config\":3}}}}", config, &doc);
    CHECK(invalid == 1);
    EXPECT_INVALID();
    CHECK(has_message("config: server.vfs: module m: config is not an object, skipping"));

    json_decref(doc);
    free(config);
    return 0;
} /* test_vfs_not_object */

/* An unknown key inside a multichannel, data_servers or vfs entry is
 * reported under the entry's own path; the rest of the entry still applies.
 * The first two are under server.protocols, so it is fatal there. */
static int
test_unknown_key_in_entries(void)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;
    int                           invalid, found = 0;

    CHECK(smb_config("\"multichannel\":[{\"address\":\"192.0.2.1\",\"speed\":10},"
                     "{\"address\":\"192.0.2.2\",\"speed\":25,\"rmda\":true}]",
                     "", config, &doc) == 1);
    EXPECT_FATAL();
    CHECK(message_count == 1);
    CHECK(has_message("config: server.protocols.smb.multichannel.1.rmda: unknown parameter"));
    CHECK(chimera_server_config_get_smb_num_nic_info(config) == 2);
    CHECK(strcmp(chimera_server_config_get_smb_nic_info(config, 1)->address, "192.0.2.2") == 0);
    CHECK(chimera_server_config_get_smb_nic_info(config, 1)->speed == 25);
    json_decref(doc);
    free(config);

    config  = chimera_server_config_init();
    invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"4\":{\"pnfs\":{\"data_servers\":["
        "{\"tcp\":\"192.0.2.1\",\"backing_path\":\"/b\",\"rdam\":\"192.0.2.3\"}]}}}}}}}",
        config, &doc);
    CHECK(invalid == 1);
    EXPECT_FATAL();
    CHECK(message_count == 1);
    CHECK(has_message("config: server.protocols.nfs.versions.4.pnfs.data_servers.0.rdam: "
                      "unknown parameter"));
    CHECK(config->pnfs_num_ds == 1);
    CHECK(strcmp(config->pnfs_ds[0].backing_path, "/b") == 0);
    CHECK(config->pnfs_ds[0].rdma_uaddr[0] == '\0');
    json_decref(doc);
    free(config);

    /* The old netid/uaddr form: both keys are reported, and the entry,
     * which has no tcp, is skipped. */
    config  = chimera_server_config_init();
    invalid = apply(
        "{\"server\":{\"protocols\":{\"nfs\":{\"versions\":{\"4\":{\"pnfs\":{\"data_servers\":["
        "{\"netid\":\"tcp\",\"uaddr\":\"192.0.2.1.8.1\",\"backing_path\":\"/b\"}]}}}}}}}",
        config, &doc);
    CHECK(invalid == 3);
    CHECK(last_result == CHIMERA_CFG_FATAL && last_fatal == 2);
    CHECK(has_message("config: server.protocols.nfs.versions.4.pnfs.data_servers.0.netid: "
                      "unknown parameter"));
    CHECK(has_message("config: server.protocols.nfs.versions.4.pnfs.data_servers.0.uaddr: "
                      "unknown parameter"));
    CHECK(config->pnfs_num_ds == 0);
    json_decref(doc);
    free(config);

    config  = chimera_server_config_init();
    invalid = apply("{\"server\":{\"vfs\":{\"cairn\":{\"path\":\"/p\",\"confg\":{\"x\":1}}}}}",
                    config, &doc);
    CHECK(invalid == 1);
    EXPECT_INVALID();
    CHECK(message_count == 1);
    CHECK(has_message("config: server.vfs.cairn.confg: unknown parameter"));
    for (int i = 0; i < config->num_modules; i++) {
        if (strcmp(config->modules[i].module_name, "cairn") == 0) {
            CHECK(strcmp(config->modules[i].module_path, "/p") == 0);
            found = 1;
        }
    }
    CHECK(found);

    json_decref(doc);
    free(config);
    return 0;
} /* test_unknown_key_in_entries */

#define TABLE_ROWS_MAX 64

#define ROW_CHECK(x) do { if (!(x)) { \
                              fprintf(stderr, "failed line %d: %s%s%s: %s\n", __LINE__, where, \
                                      where[0] ? "." : "", row->name ? row->name : "(null)", #x); \
                              return 1; } } while (0)

/* The invariants the walker relies on, for one table and every table its
 * BLOCK rows lead to: each row's range fits the type its setter takes, a
 * BLOCK row has a table and a CUSTOM row a function, only a BLOCK row is
 * strict, names are unique, and the table ends with CHIMERA_CFG_END. */
static int
check_table(
    const struct chimera_cfg_param *table,
    const char                     *where)
{
    const struct chimera_cfg_param *row;
    char                            child[CHIMERA_CFG_PATH_MAX];
    int                             n;

    for (n = 0; n < TABLE_ROWS_MAX && table[n].kind != CHIMERA_CFG_KIND_END; n++) {
        row = &table[n];
        ROW_CHECK(row->name != NULL);
        ROW_CHECK(row->kind < CHIMERA_CFG_KIND_END);
        ROW_CHECK(!row->unknown_fatal || row->kind == CHIMERA_CFG_KIND_BLOCK);
        for (int k = 0; k < n; k++) {
            ROW_CHECK(strcmp(table[k].name, row->name) != 0);
        }

        switch (row->kind) {
            case CHIMERA_CFG_KIND_INT:
                ROW_CHECK(row->min >= INT32_MIN && row->max <= INT32_MAX);
                ROW_CHECK(row->min <= row->max);
                break;
            case CHIMERA_CFG_KIND_U32:
                ROW_CHECK(row->min >= 0 && row->max <= UINT32_MAX);
                ROW_CHECK(row->min <= row->max);
                break;
            case CHIMERA_CFG_KIND_U64:
                ROW_CHECK(row->min >= 0);
                ROW_CHECK(row->min <= row->max);
                break;
            case CHIMERA_CFG_KIND_BLOCK:
                ROW_CHECK(row->block != NULL);
                chimera_cfg_child_path(child, sizeof(child), where, row->name);
                if (check_table(row->block, child)) {
                    return 1;
                }
                break;
            case CHIMERA_CFG_KIND_CUSTOM:
                ROW_CHECK(row->custom != NULL);
                break;
            default:
                break;
        } /* switch */
    }

    if (n == TABLE_ROWS_MAX) {
        fprintf(stderr, "failed: %s: no CHIMERA_CFG_END within %d rows\n",
                where[0] ? where : "(root)", TABLE_ROWS_MAX);
        return 1;
    }
    return 0;
} /* check_table */

static int
test_table_invariants(void)
{
    CHECK(check_table(chimera_daemon_config_params, "") == 0);
    CHECK(check_table(chimera_daemon_export_params, "exports.<name>") == 0);
    return 0;
} /* test_table_invariants */

static int
test_nfs_identity(void)
{
    static const uint8_t          uuid[16] = {
        0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0,
        0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88
    };
    struct chimera_server_config *config;
    const uint8_t                *p;
    json_t                       *doc;

    /* Unset: both come from the machine id at startup. */
    config = chimera_server_config_init();
    CHECK(chimera_server_config_get_nfs_server_scope(config, &p) == 0);
    CHECK(chimera_server_config_get_nfs_owner_major(config, &p) == 0);
    free(config);

    /* Integers: 8 little-endian bytes, and each setting is independent. */
    config = chimera_server_config_init();
    apply("{\"server\":{\"protocols\":{\"nfs\":{\"server_scope\":258}}}}", config, &doc);
    EXPECT_OK();
    CHECK(chimera_server_config_get_nfs_server_scope(config, &p) == 8);
    CHECK(p[0] == 2 && p[1] == 1 && p[2] == 0);
    CHECK(chimera_server_config_get_nfs_owner_major(config, &p) == 0);
    json_decref(doc);
    free(config);

    config = chimera_server_config_init();
    apply("{\"server\":{\"protocols\":{\"nfs\":{\"owner_major\":7}}}}", config, &doc);
    EXPECT_OK();
    CHECK(chimera_server_config_get_nfs_owner_major(config, &p) == 8 && p[0] == 7);
    CHECK(chimera_server_config_get_nfs_server_scope(config, &p) == 0);
    json_decref(doc);
    free(config);

    /* UUID strings: 16 raw bytes, in either field. */
    config = chimera_server_config_init();
    apply("{\"server\":{\"protocols\":{\"nfs\":{"
          "\"server_scope\":\"12345678-9abc-def0-1122-334455667788\","
          "\"owner_major\":\"12345678-9ABC-DEF0-1122-334455667788\"}}}}", config, &doc);
    EXPECT_OK();
    CHECK(chimera_server_config_get_nfs_server_scope(config, &p) == 16);
    CHECK(memcmp(p, uuid, 16) == 0);
    CHECK(chimera_server_config_get_nfs_owner_major(config, &p) == 16);
    CHECK(memcmp(p, uuid, 16) == 0);
    json_decref(doc);
    free(config);

    /* Rejected: negative, a number as a string, a malformed UUID, a boolean. */
    {
        static const char *bad[] = {
            "{\"server\":{\"protocols\":{\"nfs\":{\"owner_major\":-1}}}}",
            "{\"server\":{\"protocols\":{\"nfs\":{\"server_scope\":\"42\"}}}}",
            "{\"server\":{\"protocols\":{\"nfs\":{\"server_scope\":\"12345678-9abc-def0-1122-33445566778\"}}}}",
            "{\"server\":{\"protocols\":{\"nfs\":{\"owner_major\":\"1234567-89abc-def0-1122-334455667788\"}}}}",
            "{\"server\":{\"protocols\":{\"nfs\":{\"owner_major\":\"1234567g-9abc-def0-1122-334455667788\"}}}}",
            "{\"server\":{\"protocols\":{\"nfs\":{\"owner_major\":true}}}}",
        };

        for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
            config = chimera_server_config_init();
            apply(bad[i], config, &doc);
            CHECK(last_result == CHIMERA_CFG_FATAL);
            CHECK(chimera_server_config_get_nfs_server_scope(config, &p) == 0);
            CHECK(chimera_server_config_get_nfs_owner_major(config, &p) == 0);
            json_decref(doc);
            free(config);
        }
    }

    return 0;
} /* test_nfs_identity */

/* The server-wide connection_placement and each protocol's override of it,
* whatever order the keys come in; a bad value in either place is fatal. */
static int
check_placement(
    const char *text,
    const char *server,
    const char *nfs,
    const char *smb,
    const char *s3)
{
    struct chimera_server_config *config = chimera_server_config_init();
    json_t                       *doc;

    apply(text, config, &doc);
    EXPECT_OK();
    CHECK(strcmp(chimera_server_config_get_connection_placement(config), server) == 0);
    CHECK(strcmp(chimera_server_config_get_nfs_connection_placement(config), nfs) == 0);
    CHECK(strcmp(chimera_server_config_get_smb_connection_placement(config), smb) == 0);
    CHECK(strcmp(chimera_server_config_get_s3_connection_placement(config), s3) == 0);
    json_decref(doc);
    free(config);
    return 0;
} /* check_placement */

static int
test_connection_placement(void)
{
    static const char *const      cb = "client_balanced", *const rr = "round_robin";
    static const char *const      paths[] = {
        "server.connection_placement",
        "server.protocols.nfs.connection_placement",
        "server.protocols.smb.connection_placement",
        "server.protocols.s3.connection_placement",
    };
    static const char *const      values[] = { "\"bogus\"", "\"\"", "1", "true", "null", "[\"round_robin\"]" };
    struct chimera_server_config *config;
    json_t                       *doc;

    CHECK(check_placement("{}", cb, cb, cb, cb) == 0);
    CHECK(check_placement("{\"server\":{\"connection_placement\":\"round_robin\"}}",
                          rr, rr, rr, rr) == 0);
    CHECK(check_placement("{\"server\":{\"protocols\":{"
                          "\"smb\":{\"connection_placement\":\"round_robin\"}}}}",
                          cb, cb, rr, cb) == 0);
    CHECK(check_placement("{\"server\":{\"connection_placement\":\"round_robin\",\"protocols\":{"
                          "\"nfs\":{\"connection_placement\":\"client_balanced\"}}}}",
                          rr, cb, rr, rr) == 0);
    CHECK(check_placement("{\"server\":{\"protocols\":{"
                          "\"nfs\":{\"connection_placement\":\"client_balanced\"}},"
                          "\"connection_placement\":\"round_robin\"}}",
                          rr, cb, rr, rr) == 0);
    CHECK(check_placement("{\"server\":{\"protocols\":{"
                          "\"s3\":{\"connection_placement\":\"round_robin\"}},"
                          "\"connection_placement\":\"client_balanced\"}}",
                          cb, cb, cb, rr) == 0);

    for (size_t p = 0; p < sizeof(paths) / sizeof(paths[0]); p++) {
        for (size_t v = 0; v < sizeof(values) / sizeof(values[0]); v++) {
            char text[256], expected[256];

            if (p == 0) {
                snprintf(text, sizeof(text), "{\"server\":{\"connection_placement\":%s}}", values[v]);
            } else {
                snprintf(text, sizeof(text),
                         "{\"server\":{\"protocols\":{\"%s\":{\"connection_placement\":%s}}}}",
                         p == 1 ? "nfs" : p == 2 ? "smb" : "s3", values[v]);
            }
            snprintf(expected, sizeof(expected),
                     "config: %s: invalid value %s (expected one of \"round_robin\", \"client_balanced\")",
                     paths[p], values[v]);

            config = chimera_server_config_init();
            apply(text, config, &doc);
            EXPECT_FATAL();
            CHECK(has_message(expected));
            json_decref(doc);
            free(config);
        }
    }

    /* An embedding caller: an unknown name or NULL unsets. */
    config = chimera_server_config_init();
    chimera_server_config_set_connection_placement(config, rr);
    chimera_server_config_set_nfs_connection_placement(config, cb);
    chimera_server_config_set_nfs_connection_placement(config, "bogus");
    CHECK(strcmp(chimera_server_config_get_nfs_connection_placement(config), rr) == 0);
    chimera_server_config_set_connection_placement(config, NULL);
    CHECK(strcmp(chimera_server_config_get_nfs_connection_placement(config), cb) == 0);
    free(config);

    return 0;
} /* test_connection_placement */

int
main(void)
{
    int failed = 0;

    failed |= test_new_form_applies();
    failed |= test_nfs_identity();
    failed |= test_old_flat_keys_unknown();
    failed |= test_old_name_inside_new_block();
    failed |= test_minor_version_block_unknown();
    failed |= test_unknown_under_protocols_fatal();
    failed |= test_removed_top_level_sections();
    failed |= test_strict_booleans();
    failed |= test_principal_map_only();
    failed |= test_validate_only_server_rows();
    failed |= test_export_params();
    failed |= test_max_exports();
    failed |= test_nfs3_enabled();
    failed |= test_clientid_allocator();
    failed |= test_encryption_values();
    failed |= test_ciphers();
    failed |= test_ciphers_empty_post_walk();
    failed |= test_multichannel();
    failed |= test_min_dialect();
    failed |= test_s3_anon();
    failed |= test_pnfs_data_servers();
    failed |= test_vfs_not_object();
    failed |= test_unknown_key_in_entries();
    failed |= test_connection_placement();
    failed |= test_table_invariants();

    return failed ? 1 : 0;
} /* main */
