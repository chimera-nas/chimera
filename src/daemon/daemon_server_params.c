// SPDX-FileCopyrightText: 2026-2027 Chimera-NAS Project Contributors
// SPDX-License-Identifier: LGPL-2.1-only

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>
#include <ctype.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <strings.h>
#endif /* ifdef _WIN32 */

#include "daemon/daemon_server_params.h"
#include "server/server_internal.h"
#include "server/nfs/nfs.h"
#include "common/logging.h"

/* An INT row that takes any value the setter's int can hold. */
#define CFG_INT(n, setter) \
        CHIMERA_CFG_INT(n, setter, INT32_MIN, INT32_MAX)

#define SMB_NIC_MAX 16

/* The more severe of two results, so a later problem in an entry never
 * hides a fatal one reported before it. */
static enum chimera_cfg_result
worst_result(
    enum chimera_cfg_result a,
    enum chimera_cfg_result b)
{
    return a > b ? a : b;
} /* worst_result */

/* Walk one entry of an array against table, so that an unknown key in it is
 * reported as "<path>.<index>.<key>".  Only the keys are checked here; the
 * caller reads and checks the values. */
static enum chimera_cfg_result
walk_array_entry(
    struct chimera_cfg_ctx         *ctx,
    const struct chimera_cfg_param *table,
    json_t                         *entry,
    const char                     *path,
    size_t                          index)
{
    char segment[24], entry_path[CHIMERA_CFG_PATH_MAX];

    snprintf(segment, sizeof(segment), "%zu", index);
    chimera_cfg_child_path(entry_path, sizeof(entry_path), path, segment);
    return chimera_cfg_walk(ctx, table, entry, entry_path);
} /* walk_array_entry */

/* Does any share in the config set encrypt_data?  The server then supports
 * encryption even with encryption off. */
static int
config_any_share_encrypts(json_t *config)
{
    json_t     *shares = json_object_get(config, "shares");
    const char *name;
    json_t     *share;

    json_object_foreach(shares, name, share)
    {
        if (json_is_true(json_object_get(share, "encrypt_data"))) {
            return 1;
        }
    }
    return 0;
} /* config_any_share_encrypts */

/*
 * Translate a human-friendly pNFS data-server address into the RFC 5665
 * universal address the flex-files layout carries on the wire.  Accepts a bare
 * host ("10.0.0.2") or host:port ("10.0.0.2:2050"); when the port is omitted it
 * defaults by transport -- 20049 for "rdma"/"rdma6", else 2049 (the IANA nfs /
 * nfsrdma ports).  The wire form appends the port as two octets,
 * "h.h.h.h.p_hi.p_lo" (port == p_hi*256 + p_lo).  Returns 0 on success.
 */
static int
pnfs_uaddr_from_human(
    const char *netid,
    const char *human,
    char       *out,
    size_t      out_size)
{
    char        host[48];   /* bounds the universal address into out[64] */
    const char *colon = strchr(human, ':');
    long        port;

    if (colon) {
        size_t hlen = (size_t) (colon - human);

        if (hlen == 0 || hlen >= sizeof(host)) {
            return -1;
        }
        memcpy(host, human, hlen);
        host[hlen] = '\0';
        port       = strtol(colon + 1, NULL, 10);
    } else {
        if (snprintf(host, sizeof(host), "%s", human) >= (int) sizeof(host)) {
            return -1;
        }
        port = (netid && (strcmp(netid, "rdma") == 0 || strcmp(netid, "rdma6") == 0))
               ? 20049 : 2049;
    }

    if (port <= 0 || port > 65535) {
        return -1;
    }

    snprintf(out, out_size, "%s.%u.%u", host,
             (unsigned) ((port >> 8) & 0xff), (unsigned) (port & 0xff));
    return 0;
} /* pnfs_uaddr_from_human */

/* Concurrent NFS export count cap.  A misconfigured limit silently ignored
 * would defeat its purpose, so a bad value is fatal.  The cap may not exceed
 * the export id space. */
static enum chimera_cfg_result
parse_nfs_max_exports(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    json_int_t v = json_is_integer(value) ? json_integer_value(value) : -1;

    if (v < 1 || v > CHIMERA_NFS_EXPORT_ID_MAX) {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "expected an integer 1..%u", CHIMERA_NFS_EXPORT_ID_MAX);
        return CHIMERA_CFG_FATAL;
    }
    chimera_server_config_set_nfs_max_exports(ctx->server_config, (uint32_t) v);
    return CHIMERA_CFG_OK;
} /* parse_nfs_max_exports */

/* A security setting: a mistyped value must not leave a server that maps
 * only through the principal map falling back to name lookup, so anything
 * but a boolean stops the daemon. */
static enum chimera_cfg_result
parse_nfs_principal_map_only(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    if (!json_is_boolean(value)) {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "expected a boolean, got %s", chimera_cfg_type_name(value));
        return CHIMERA_CFG_FATAL;
    }
    chimera_server_config_set_nfs_principal_map_only(ctx->server_config,
                                                     json_is_true(value));
    return CHIMERA_CFG_OK;
} /* parse_nfs_principal_map_only */

/* Parse a 36-character UUID string into 16 raw bytes; false if malformed. */
static bool
parse_uuid_bytes(
    const char *s,
    uint8_t     out[16])
{
    int n = 0;

    if (strlen(s) != 36) {
        return false;
    }

    for (int i = 0; i < 36; i++) {
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (s[i] != '-') {
                return false;
            }
            continue;
        }

        if (!isxdigit((unsigned char) s[i]) ||
            !isxdigit((unsigned char) s[i + 1]) ||
            s[i + 1] == '-') {
            return false;
        }

        {
            char hex[3] = { s[i], s[i + 1], '\0' };

            out[n++] = (uint8_t) strtoul(hex, NULL, 16);
            i++;
        }
    }

    return n == 16;
} /* parse_uuid_bytes */

/* NFSv4.1 server scope and owner major ID.  A JSON integer is stored as 8
 * little-endian bytes (the historical encoding); a UUID string is stored as its
 * 16 raw bytes.  Both fields are opaque on the wire (RFC 8881, up to 1024
 * bytes). */
static enum chimera_cfg_result
parse_nfs_identity(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value,
    bool                    is_major)
{
    uint8_t uuid[16];

    if (json_is_integer(value) && json_integer_value(value) >= 0) {
        uint64_t v = (uint64_t) json_integer_value(value);

        if (is_major) {
            chimera_server_config_set_nfs_owner_major(ctx->server_config, v);
        } else {
            chimera_server_config_set_nfs_server_scope(ctx->server_config, v);
        }
        return CHIMERA_CFG_OK;
    }

    if (json_is_string(value) && parse_uuid_bytes(json_string_value(value), uuid)) {
        if (is_major) {
            chimera_server_config_set_nfs_owner_major_bytes(ctx->server_config, uuid, sizeof(uuid));
        } else {
            chimera_server_config_set_nfs_server_scope_bytes(ctx->server_config, uuid, sizeof(uuid));
        }
        return CHIMERA_CFG_OK;
    }

    chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                       "expected a non-negative integer or a UUID string");
    return CHIMERA_CFG_FATAL;
} /* parse_nfs_identity */

static enum chimera_cfg_result
parse_nfs_server_scope(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    return parse_nfs_identity(ctx, path, value, false);
} /* parse_nfs_server_scope */

static enum chimera_cfg_result
parse_nfs_owner_major(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    return parse_nfs_identity(ctx, path, value, true);
} /* parse_nfs_owner_major */

/* NFSv4-only mode: with NFSv3 disabled there is no NFSv3 program, no
 * MOUNT/NLM/NSM listeners and no portmap/rpcbind registration. */
static enum chimera_cfg_result
parse_nfs3_enabled(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    if (!json_is_boolean(value)) {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "expected a boolean, got %s", chimera_cfg_type_name(value));
        return CHIMERA_CFG_FATAL;
    }

    if (json_is_false(value)) {
        chimera_server_info("NFSv3 disabled: portmap/rpcbind, MOUNT, NLM and NSM settings are ignored");
        chimera_server_config_set_nfs3_disabled(ctx->server_config, 1);
    }
    return CHIMERA_CFG_OK;
} /* parse_nfs3_enabled */

/* The NFSv4 client ID allocator (src/server/nfs/clientid_allocator.h).
 * Validated by the NFS server at startup; anything but an object is rejected
 * here outright. */
static enum chimera_cfg_result
parse_nfs4_clientid_allocator(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    char *text = json_is_object(value) ?
        json_dumps(value, JSON_COMPACT | JSON_SORT_KEYS) : NULL;

    if (!text ||
        chimera_server_config_set_nfs4_clientid_allocator(ctx->server_config, text) != 0) {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "expected a JSON object of at most 4095 bytes");
        free(text);
        return CHIMERA_CFG_FATAL;
    }
    free(text);
    return CHIMERA_CFG_OK;
} /* parse_nfs4_clientid_allocator */

static enum chimera_cfg_result
parse_pnfs_data_servers(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    static const struct chimera_cfg_param ds_params[] = {
        CHIMERA_CFG_ANY("tcp"),
        CHIMERA_CFG_ANY("rdma"),
        CHIMERA_CFG_ANY("backing_path"),
        CHIMERA_CFG_ANY("version"),
        CHIMERA_CFG_END
    };
    enum chimera_cfg_result               result = CHIMERA_CFG_OK;
    size_t ds_i;

    json_t *ds_entry;

    if (!json_is_array(value)) {
        chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                           "expected an array, got %s", chimera_cfg_type_name(value));
        return CHIMERA_CFG_INVALID;
    }

    json_array_foreach(value, ds_i, ds_entry)
    {
        const char *tcp_str     = json_string_value(json_object_get(ds_entry, "tcp"));
        const char *rdma_str    = json_string_value(json_object_get(ds_entry, "rdma"));
        const char *backing_str = json_string_value(json_object_get(ds_entry, "backing_path"));

        json_t *version_val = json_object_get(ds_entry, "version");
        char wire_tcp[64];
        char wire_rdma[64];
        char *wire_rdma_p = NULL;
        int ds_version    = 3, ds_minor = 0;

        /* An unknown key, such as the old "netid" or "uaddr", is reported,
        * and is fatal as anywhere under server.protocols; the entry is
        * still read, so its other problems are reported too.  An entry
        * that is not an object is reported below, as one without "tcp". */
        if (json_is_object(ds_entry)) {
            result = worst_result(result, walk_array_entry(ctx, ds_params, ds_entry, path, ds_i));
        }

        /* "tcp" (required): the DS's TCP address handed to clients, given
         * human-friendly as "host" or "host:port" (port defaults to 2049)
         * and advertised as the "tcp" netaddr.
         * "rdma" (optional): an additional RDMA address (port defaults to
         * 20049) advertised as a preferred "rdma" netaddr alongside tcp, so
         * RDMA-capable clients use RDMA and others fall back to tcp.
         * "backing_path": the chimera path where this DS export is mounted
         * via the nfs module, under which the MDS creates backing files. */
        if (!tcp_str || !backing_str) {
            chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                               "entry %zu: requires \"tcp\" and \"backing_path\"; skipping",
                               ds_i);
            result = worst_result(result, CHIMERA_CFG_INVALID);
            continue;
        }

        /* "version": which NFS version the client uses to reach the DS,
         * advertised in ff_device_addr4.ffda_versions.  Accepts an integer
         * (3 / 4) or a string ("3", "4.0", "4.1").  NFSv4 defaults to minor
         * version 1 (pNFS).  Default: NFSv3. */
        if (json_is_string(version_val)) {
            const char *vs  = json_string_value(version_val);
            const char *dot = strchr(vs, '.');

            ds_version = atoi(vs);
            ds_minor   = dot ? atoi(dot + 1) : (ds_version >= 4 ? 1 : 0);
        } else if (json_is_integer(version_val)) {
            ds_version = (int) json_integer_value(version_val);
            ds_minor   = ds_version >= 4 ? 1 : 0;
        }

        if (ds_version != 3 && ds_version != 4) {
            chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                               "entry %zu: version %d unsupported (use 3 or 4); skipping",
                               ds_i, ds_version);
            result = worst_result(result, CHIMERA_CFG_INVALID);
            continue;
        }

        if (pnfs_uaddr_from_human("tcp", tcp_str, wire_tcp, sizeof(wire_tcp)) != 0) {
            chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                               "entry %zu: invalid tcp address \"%s\"; skipping",
                               ds_i, tcp_str);
            result = worst_result(result, CHIMERA_CFG_INVALID);
            continue;
        }

        if (rdma_str) {
            if (pnfs_uaddr_from_human("rdma", rdma_str, wire_rdma, sizeof(wire_rdma)) != 0) {
                chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                                   "entry %zu: invalid rdma address \"%s\"; skipping RDMA advert",
                                   ds_i, rdma_str);
                result = worst_result(result, CHIMERA_CFG_INVALID);
            } else {
                wire_rdma_p = wire_rdma;
            }
        }

        chimera_server_config_add_pnfs_ds(ctx->server_config, "tcp", wire_tcp,
                                          wire_rdma_p, backing_str, ds_version, ds_minor);
    }

    return result;
} /* parse_pnfs_data_servers */

static enum chimera_cfg_result
parse_vfs_modules(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    static const struct chimera_cfg_param module_params[] = {
        CHIMERA_CFG_ANY("path"),
        CHIMERA_CFG_ANY("config"),
        CHIMERA_CFG_END
    };
    enum chimera_cfg_result               result = CHIMERA_CFG_OK;
    const char *module_name;

    json_t *module_cfg;

    if (!json_is_object(value)) {
        chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                           "expected an object, got %s", chimera_cfg_type_name(value));
        return CHIMERA_CFG_INVALID;
    }

    json_object_foreach(value, module_name, module_cfg)
    {
        const char *mod_path = json_string_value(json_object_get(module_cfg, "path"));

        json_t *config_obj = json_object_get(module_cfg, "config");
        char *config_str   = NULL;
        char module_path[CHIMERA_CFG_PATH_MAX];

        /* An unknown key is reported; the module is still loaded with the
         * keys it has, and a module that is not an object, with none. */
        chimera_cfg_child_path(module_path, sizeof(module_path), path, module_name);
        if (chimera_cfg_walk(ctx, module_params, module_cfg, module_path) != CHIMERA_CFG_OK) {
            result = CHIMERA_CFG_INVALID;
        }

        if (json_is_object(config_obj)) {
            config_str = json_dumps(config_obj, JSON_COMPACT);
        } else if (config_obj) {
            chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                               "module %s: config is not an object, skipping", module_name);
            result = CHIMERA_CFG_INVALID;
        }

        chimera_server_config_add_module(ctx->server_config, module_name, mod_path,
                                         config_str ? config_str : "");
        free(config_str);
    }

    return result;
} /* parse_vfs_modules */

/* The lowest SMB2 dialect to advertise.  Defaults to 2.0.2, the original
 * SMB2 dialect, so every dialect is offered; raise it to refuse the older
 * ones. */
static enum chimera_cfg_result
parse_smb_min_dialect(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    const char *d = json_string_value(value);
    uint32_t min_dialect;

    if (!d) {
        char *text = json_dumps(value, JSON_ENCODE_ANY);

        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "invalid value %s", text ? text : "?");
        free(text);
        return CHIMERA_CFG_FATAL;
    }

    if (strcmp(d, "2.0.2") == 0) {
        min_dialect = 0x0202;
    } else if (strcmp(d, "2.1") == 0) {
        min_dialect = 0x0210;
    } else if (strcmp(d, "3.0") == 0) {
        min_dialect = 0x0300;
    } else if (strcmp(d, "3.0.2") == 0) {
        min_dialect = 0x0302;
    } else if (strcmp(d, "3.1.1") == 0) {
        min_dialect = 0x0311;
    } else {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "invalid value '%s' (expected 2.0.2/2.1/3.0/3.0.2/3.1.1)", d);
        return CHIMERA_CFG_FATAL;
    }

    chimera_server_config_set_smb_min_dialect(ctx->server_config, min_dialect);
    return CHIMERA_CFG_OK;
} /* parse_smb_min_dialect */

/* "off", "available", "enabled" or "required".  "available" offers
 * encryption without forcing it: a client may encrypt, the others stay in
 * cleartext.  Any other value refuses to start: a typo in a security setting
 * must not leave encryption off. */
static enum chimera_cfg_result
parse_smb_encryption(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    static const char *const modes[] = {
        [CHIMERA_SMB_ENCRYPTION_OFF]       = "off",
        [CHIMERA_SMB_ENCRYPTION_AVAILABLE] = "available",
        [CHIMERA_SMB_ENCRYPTION_ENABLED]   = "enabled",
        [CHIMERA_SMB_ENCRYPTION_REQUIRED]  = "required",
    };
    const char *name = json_string_value(value);

    for (unsigned int k = 0; name && k < sizeof(modes) / sizeof(modes[0]); k++) {
        if (strcmp(name, modes[k]) == 0) {
            chimera_server_config_set_smb_encryption(ctx->server_config, (int) k);
            chimera_server_info("SMB encryption: %s", modes[k]);
            return CHIMERA_CFG_OK;
        }
    }

    char *text = json_dumps(value, JSON_ENCODE_ANY);

    chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                       "invalid value %s (expected \"off\", \"available\", \"enabled\" or \"required\")",
                       text ? text : "?");
    free(text);
    return CHIMERA_CFG_FATAL;
} /* parse_smb_encryption */

/* MS-SMB2 AllowAnonymousAccess (3.3.1.5), default true.  It exists to close
 * something, so a value that is not a boolean refuses to start rather than
 * leave anonymous logons admitted. */
static enum chimera_cfg_result
parse_smb_allow_anonymous_access(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    if (!json_is_boolean(value)) {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "expected a boolean, got %s", chimera_cfg_type_name(value));
        return CHIMERA_CFG_FATAL;
    }

    chimera_server_config_set_smb_allow_anonymous_access(ctx->server_config,
                                                         json_is_true(value));
    if (!json_is_true(value)) {
        chimera_server_info("SMB anonymous access: off (a connection is closed at its "
                            "first request that verifies its session until a "
                            "non-anonymous logon succeeds on it)");
    }
    return CHIMERA_CFG_OK;
} /* parse_smb_allow_anonymous_access */

/* The ciphers the server may select, as an array of names, in either case.
 * Default: all four.  Their order does not matter: within the list the
 * client's preference wins.  An unknown name or a value that is not such an
 * array refuses to start. */
static enum chimera_cfg_result
parse_smb_encryption_ciphers(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    static const struct {
        const char *name;
        uint32_t bit;
    } ciphers[] = {
        { "AES-128-CCM", CHIMERA_SMB_CIPHER_AES_128_CCM },
        { "AES-128-GCM", CHIMERA_SMB_CIPHER_AES_128_GCM },
        { "AES-256-CCM", CHIMERA_SMB_CIPHER_AES_256_CCM },
        { "AES-256-GCM", CHIMERA_SMB_CIPHER_AES_256_GCM },
    };
    uint32_t allowed = 0;
    size_t index;
    json_t *entry;

    if (!json_is_array(value)) {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "expected an array of cipher names");
        return CHIMERA_CFG_FATAL;
    }

    json_array_foreach(value, index, entry)
    {
        const char *name = json_string_value(entry);
        int found        = 0;

        for (unsigned int k = 0; name && k < sizeof(ciphers) / sizeof(ciphers[0]); k++) {
            if (strcasecmp(name, ciphers[k].name) == 0) {
                allowed |= ciphers[k].bit;
                found    = 1;
                break;
            }
        }
        if (!found) {
            chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                               "invalid entry '%s' (expected AES-128-CCM, AES-128-GCM, "
                               "AES-256-CCM or AES-256-GCM)",
                               name ? name : "(not a string)");
            return CHIMERA_CFG_FATAL;
        }
    }

    chimera_server_config_set_smb_encryption_ciphers(ctx->server_config, allowed);
    return CHIMERA_CFG_OK;
} /* parse_smb_encryption_ciphers */

static enum chimera_cfg_result
parse_smb_multichannel(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    static const struct chimera_cfg_param nic_params[] = {
        CHIMERA_CFG_ANY("address"),
        CHIMERA_CFG_ANY("speed"),
        CHIMERA_CFG_ANY("rss"),
        CHIMERA_CFG_ANY("rdma"),
        CHIMERA_CFG_END
    };
    struct chimera_server_config_smb_nic  smb_nic_info[SMB_NIC_MAX];
    enum chimera_cfg_result               result = CHIMERA_CFG_OK;
    size_t i;

    json_t *nic_json;

    if (!json_is_array(value)) {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "must be an array of interface objects");
        return CHIMERA_CFG_FATAL;
    }

    if (json_array_size(value) > SMB_NIC_MAX) {
        chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                           "at most %d interfaces are supported", SMB_NIC_MAX);
        return CHIMERA_CFG_FATAL;
    }

    json_array_foreach(value, i, nic_json)
    {
        const char *name;

        json_t *speed_json;
        json_t *rdma_json;
        json_t *rss_json;
        json_int_t speed;

        if (!json_is_object(nic_json)) {
            chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                               "interface %d is not an object", (int) i);
            return CHIMERA_CFG_FATAL;
        }

        /* An unknown key, such as a misspelt "rdma", is reported, and is
         * fatal as anywhere under server.protocols; the interface is still
         * read, so its other problems are reported too. */
        result = worst_result(result, walk_array_entry(ctx, nic_params, nic_json, path, i));

        name       = json_string_value(json_object_get(nic_json, "address"));
        speed_json = json_object_get(nic_json, "speed");
        rdma_json  = json_object_get(nic_json, "rdma");
        rss_json   = json_object_get(nic_json, "rss");

        if (!name) {
            chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                               "address on interface %d must be a string", (int) i);
            return CHIMERA_CFG_FATAL;
        }

        /* speed is the link speed in Gbps; the SMB server scales it by
         * 10^9 for the 64-bit LinkSpeed field.  1000000 is a sanity cap,
         * far inside that field, that refuses a value typed in bps
         * rather than advertising it. */
        speed = json_is_integer(speed_json) ? json_integer_value(speed_json) : 0;

        if (speed < 1 || speed > 1000000) {
            chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                               "speed on interface %d must be an integer in Gbps, 1..1000000",
                               (int) i);
            return CHIMERA_CFG_FATAL;
        }

        /* The configuration reference used to give speed in Mbps (10000 for
         * 10 GbE).  Such a value passes the cap above and advertises 1000
         * times the link rate, so flag it without refusing the
         * configuration. */
        if (speed > 1600) {
            chimera_server_info(
                "SMB Multichannel: interface %d speed %lld Gbps is above any current link rate; speed is in Gbps, not Mbps",
                (int) i, (long long) speed);
        }

        if ((rdma_json && !json_is_boolean(rdma_json)) ||
            (rss_json && !json_is_boolean(rss_json))) {
            chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                               "rss and rdma on interface %d must be booleans", (int) i);
            return CHIMERA_CFG_FATAL;
        }

        memset(&smb_nic_info[i], 0, sizeof(smb_nic_info[i]));
        strncpy(smb_nic_info[i].address, name, sizeof(smb_nic_info[i].address) - 1);
        smb_nic_info[i].speed = speed;
        smb_nic_info[i].rdma  = json_is_true(rdma_json);
        smb_nic_info[i].rss   = json_is_true(rss_json);
    }

    chimera_server_config_set_smb_nic_info(ctx->server_config,
                                           (int) json_array_size(value), smb_nic_info);
    return result;
} /* parse_smb_multichannel */

static enum chimera_cfg_result
parse_s3_anon(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    static const struct chimera_cfg_param anon_params[] = {
        CHIMERA_CFG_U32("uid", NULL, 0, UINT32_MAX),
        CHIMERA_CFG_U32("gid", NULL, 0, UINT32_MAX),
        CHIMERA_CFG_END
    };
    enum chimera_cfg_result               result;

    json_t *anon_uid, *anon_gid;

    if (!json_is_object(value)) {
        chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                           "expected an object, got %s", chimera_cfg_type_name(value));
        return CHIMERA_CFG_INVALID;
    }

    result = chimera_cfg_walk(ctx, anon_params, value, path);

    /* The walk checked type and range; a value it rejected is not an
     * in-range integer, so the default stands in for it. */
    anon_uid = json_object_get(value, "uid");
    anon_gid = json_object_get(value, "gid");

    chimera_server_config_set_s3_anon_ids(
        ctx->server_config,
        json_is_integer(anon_uid) && json_integer_value(anon_uid) >= 0 &&
        json_integer_value(anon_uid) <= UINT32_MAX ?
        (uint32_t) json_integer_value(anon_uid) : CHIMERA_S3_ANON_UID,
        json_is_integer(anon_gid) && json_integer_value(anon_gid) >= 0 &&
        json_integer_value(anon_gid) <= UINT32_MAX ?
        (uint32_t) json_integer_value(anon_gid) : CHIMERA_S3_ANON_GID);

    return result;
} /* parse_s3_anon */

typedef void (*connection_placement_setter)(
    struct chimera_server_config *config,
    const char                   *name);

/* A connection placement policy, by libevpl name.  Anything but a known name
 * refuses to start.  The valid names come from libevpl, so a new policy there
 * needs no change here.  Precedence between the server and protocol values is
 * resolved by the config getters, so key order does not matter. */
static enum chimera_cfg_result
apply_connection_placement(
    struct chimera_cfg_ctx     *ctx,
    const char                 *path,
    json_t                     *value,
    connection_placement_setter setter)
{
    const char *name = json_string_value(value);
    const char *valid;
    char list[256] = "";
    size_t len     = 0;

    if (name && evpl_listener_placement_is_valid(name)) {
        setter(ctx->server_config, name);
        return CHIMERA_CFG_OK;
    }

    for (unsigned int i = 0; (valid = evpl_listener_placement_name(i)) && len < sizeof(list); i++) {
        len += snprintf(list + len, sizeof(list) - len, "%s\"%s\"", i ? ", " : "", valid);
    }

    char *text = json_dumps(value, JSON_ENCODE_ANY);

    chimera_cfg_report(ctx, CHIMERA_CFG_FATAL, path,
                       "invalid value %s (expected one of %s)", text ? text : "?", list);
    free(text);
    return CHIMERA_CFG_FATAL;
} /* apply_connection_placement */

static enum chimera_cfg_result
parse_server_connection_placement(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    return apply_connection_placement(ctx, path, value,
                                      chimera_server_config_set_connection_placement);
} /* parse_server_connection_placement */

static enum chimera_cfg_result
parse_nfs_connection_placement(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    return apply_connection_placement(ctx, path, value,
                                      chimera_server_config_set_nfs_connection_placement);
} /* parse_nfs_connection_placement */

static enum chimera_cfg_result
parse_smb_connection_placement(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    return apply_connection_placement(ctx, path, value,
                                      chimera_server_config_set_smb_connection_placement);
} /* parse_smb_connection_placement */

static enum chimera_cfg_result
parse_s3_connection_placement(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value)
{
    return apply_connection_placement(ctx, path, value,
                                      chimera_server_config_set_s3_connection_placement);
} /* parse_s3_connection_placement */

static const struct chimera_cfg_param nfs_auth_params[] = {
    CHIMERA_CFG_BOOL("kerberos_enabled",       chimera_server_config_set_nfs_kerberos_enabled),
    CHIMERA_CFG_STRING("kerberos_keytab",      chimera_server_config_set_nfs_kerberos_keytab),
    CHIMERA_CFG_U32("kerberos_context_idle_s", chimera_server_config_set_nfs_kerberos_context_idle_s,1,    UINT32_MAX),
    CHIMERA_CFG_U32("kerberos_context_max",    chimera_server_config_set_nfs_kerberos_context_max,   1,    UINT32_MAX),
    CHIMERA_CFG_CUSTOM("principal_map_only",   parse_nfs_principal_map_only),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param nfs3_params[] = {
    CHIMERA_CFG_CUSTOM("enabled",          parse_nfs3_enabled),
    CHIMERA_CFG_BOOL("drc",                chimera_server_config_set_nfs3_drc),
    CHIMERA_CFG_BOOL("drc_persist",        chimera_server_config_set_nfs3_drc_persist),
    CHIMERA_CFG_BOOL("nsm_persist",        chimera_server_config_set_nfs3_nsm_persist),
    CHIMERA_CFG_U32("nsm_monitor_expiry",  chimera_server_config_set_nfs3_nsm_monitor_expiry,         1,
                    INT32_MAX),
    CHIMERA_CFG_STRING("nsm_name",         chimera_server_config_set_nfs_nsm_name),
    CFG_INT("mount_port",                  chimera_server_config_set_nfs_mount_port),
    CFG_INT("lockmgr_port",                chimera_server_config_set_nfs_lockmgr_port),
    CHIMERA_CFG_BOOL("external_portmap",   chimera_server_config_set_external_portmap),
    CHIMERA_CFG_STRING("portmap_hostname", chimera_server_config_set_portmap_hostname),
    CFG_INT("portmap_port",                chimera_server_config_set_nfs_portmap_port),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param nfs4_pnfs_params[] = {
    CHIMERA_CFG_BOOL("enabled",        chimera_server_config_set_pnfs_enabled),
    CHIMERA_CFG_CUSTOM("data_servers", parse_pnfs_data_servers),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param nfs4_params[] = {
    CHIMERA_CFG_U32("lease_time",            chimera_server_config_set_nfs4_lease_time,                     1,
                    INT32_MAX),
    CHIMERA_CFG_U32("grace_time",            chimera_server_config_set_nfs4_grace_time,                     1,
                    INT32_MAX),
    CHIMERA_CFG_U32("courtesy_time",         chimera_server_config_set_nfs4_courtesy_time,                  1,
                    INT32_MAX),
    CHIMERA_CFG_BOOL("delegations",          chimera_server_config_set_nfs4_delegations),
    CFG_INT("session_slots",                 chimera_server_config_set_nfs4_session_slots),
    CHIMERA_CFG_BOOL("drc",                  chimera_server_config_set_nfs4_drc),
    CHIMERA_CFG_CUSTOM("clientid_allocator", parse_nfs4_clientid_allocator),
    CHIMERA_CFG_BLOCK("pnfs",                nfs4_pnfs_params),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param nfs_versions_params[] = {
    CHIMERA_CFG_BLOCK("3", nfs3_params),
    CHIMERA_CFG_BLOCK("4", nfs4_params),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param nfs_params[] = {
    CHIMERA_CFG_BOOL("enabled",                chimera_server_config_set_nfs_enabled),
    CFG_INT("port",                            chimera_server_config_set_nfs_port),
    CHIMERA_CFG_CUSTOM("server_scope",         parse_nfs_server_scope),
    CHIMERA_CFG_CUSTOM("owner_major",          parse_nfs_owner_major),
    CHIMERA_CFG_BOOL("fh_sign",                chimera_server_config_set_nfs_fh_sign),
    CHIMERA_CFG_STRING("fh_key",               chimera_server_config_set_nfs_fh_key),
    CHIMERA_CFG_INT("node_id",                 chimera_server_config_set_nfs4_node_id,                        1,
                    65534),
    CHIMERA_CFG_CUSTOM("max_exports",          parse_nfs_max_exports),
    CHIMERA_CFG_BOOL("data_server",            chimera_server_config_set_nfs_data_server),
    CHIMERA_CFG_BOOL("rdma",                   chimera_server_config_set_nfs_rdma),
    CHIMERA_CFG_STRING("rdma_hostname",        chimera_server_config_set_nfs_rdma_hostname),
    CFG_INT("rdma_port",                       chimera_server_config_set_nfs_rdma_port),
    CHIMERA_CFG_BLOCK("auth",                  nfs_auth_params),
    CHIMERA_CFG_BLOCK("versions",              nfs_versions_params),
    CHIMERA_CFG_CUSTOM("connection_placement", parse_nfs_connection_placement),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param smb_auth_params[] = {
    CHIMERA_CFG_BOOL("kerberos_enabled",            chimera_server_config_set_smb_kerberos_enabled),
    CHIMERA_CFG_STRING("kerberos_keytab",           chimera_server_config_set_smb_kerberos_keytab),
    CHIMERA_CFG_STRING("kerberos_realm",            chimera_server_config_set_smb_kerberos_realm),
    CHIMERA_CFG_BOOL("kerberos_anonymous_fallback", chimera_server_config_set_smb_kerberos_anonymous_fallback),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param smb_params[] = {
    CHIMERA_CFG_BOOL("enabled",                     chimera_server_config_set_smb_enabled),
    CFG_INT("port",                                 chimera_server_config_set_smb_port),
    CHIMERA_CFG_BOOL("compression",                 chimera_server_config_set_smb_compression),
    CHIMERA_CFG_BOOL("leases",                      chimera_server_config_set_smb_leases),
    CHIMERA_CFG_BOOL("oplocks",                     chimera_server_config_set_smb_oplocks),
    CHIMERA_CFG_BOOL("directory_leases",            chimera_server_config_set_smb_directory_leases),
    CHIMERA_CFG_BOOL("persistent_handles",          chimera_server_config_set_smb_persistent_handles),
    CHIMERA_CFG_BOOL("acl_inherited_canonicalize",  chimera_server_config_set_smb_acl_inherited_canonicalize),
    CHIMERA_CFG_BOOL("replay_pending_windows",      chimera_server_config_set_smb_replay_pending_windows),
    CHIMERA_CFG_CUSTOM("allow_anonymous_access",    parse_smb_allow_anonymous_access),
    CFG_INT("max_async_credits",                    chimera_server_config_set_smb2_max_async_credits),
    CHIMERA_CFG_U32("fs_physical_bytes_per_sector", chimera_server_config_set_smb_fs_physical_bytes_per_sector,
                    0,
                    UINT32_MAX),
    CHIMERA_CFG_U32("fs_sector_size_flags",         chimera_server_config_set_smb_fs_sector_size_flags,
                    0,
                    UINT32_MAX),
    CHIMERA_CFG_CUSTOM("min_dialect",               parse_smb_min_dialect),
    CHIMERA_CFG_CUSTOM("encryption",                parse_smb_encryption),
    CHIMERA_CFG_CUSTOM("encryption_ciphers",        parse_smb_encryption_ciphers),
    CHIMERA_CFG_CUSTOM("multichannel",              parse_smb_multichannel),
    CHIMERA_CFG_BLOCK("auth",                       smb_auth_params),
    CHIMERA_CFG_CUSTOM("connection_placement",      parse_smb_connection_placement),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param s3_params[] = {
    CHIMERA_CFG_BOOL("enabled",                chimera_server_config_set_s3_enabled),
    CFG_INT("port",                            chimera_server_config_set_s3_port),
    CHIMERA_CFG_STRING("bucket_root",          NULL),
    CHIMERA_CFG_CUSTOM("anon",                 parse_s3_anon),
    CHIMERA_CFG_CUSTOM("connection_placement", parse_s3_connection_placement),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param fuse_params[] = {
    CHIMERA_CFG_BOOL("enabled",  chimera_server_config_set_fuse_enabled),
    CHIMERA_CFG_BOOL("io_uring", chimera_server_config_set_fuse_io_uring),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param protocols_params[] = {
    CHIMERA_CFG_BLOCK("nfs",  nfs_params),
    CHIMERA_CFG_BLOCK("smb",  smb_params),
    CHIMERA_CFG_BLOCK("s3",   s3_params),
    CHIMERA_CFG_BLOCK("fuse", fuse_params),
    CHIMERA_CFG_END
};

static const struct chimera_cfg_param server_smb_auth_params[] = {
    CHIMERA_CFG_BOOL("winbind_enabled",  chimera_server_config_set_smb_winbind_enabled),
    CHIMERA_CFG_STRING("winbind_domain", chimera_server_config_set_smb_winbind_domain),
    CHIMERA_CFG_END
};

/* server.protocols is a strict block: an unknown key anywhere below it,
 * such as a misspelt "encryption", stops the daemon, since ignoring it would
 * leave that setting at a default weaker than the one written.  Elsewhere in
 * the server section an unknown key is only logged. */
static const struct chimera_cfg_param server_params[] = {
    CFG_INT("threads",                         chimera_server_config_set_core_threads),
    CFG_INT("max_open_files",                  chimera_server_config_set_max_open_files),
    CHIMERA_CFG_STRING("kv_module",            chimera_server_config_set_kv_module),
    CHIMERA_CFG_STRING("state_dir",            chimera_server_config_set_state_dir),
    CFG_INT("metrics_port",                    NULL),
    CHIMERA_CFG_STRING("metrics_hostname",     NULL),
    CFG_INT("rest_http_port",                  chimera_server_config_set_rest_http_port),
    CFG_INT("rest_https_port",                 NULL),
    CHIMERA_CFG_STRING("rest_hostname",        chimera_server_config_set_rest_hostname),
    CHIMERA_CFG_STRING("rest_ssl_cert",        NULL),
    CHIMERA_CFG_STRING("rest_ssl_key",         NULL),
    CHIMERA_CFG_BOOL("rest_auth_enabled",      chimera_server_config_set_rest_auth_enabled),
    CHIMERA_CFG_BOOL("rest_debug_fsops",       chimera_server_config_set_rest_debug_fsops),
    CHIMERA_CFG_BOOL("soft_fail_bad_req",      chimera_server_config_set_soft_fail_bad_req),
    CHIMERA_CFG_BOOL("named_streams",          chimera_server_config_set_smb_named_streams),
    CHIMERA_CFG_CUSTOM("vfs",                  parse_vfs_modules),
    CHIMERA_CFG_CUSTOM("connection_placement", parse_server_connection_placement),
    CHIMERA_CFG_BLOCK("smb_auth",              server_smb_auth_params),
    CHIMERA_CFG_STRICT_BLOCK("protocols",      protocols_params),
    CHIMERA_CFG_END
};

const struct chimera_cfg_param        chimera_daemon_export_params[] = {
    CHIMERA_CFG_ANY("path"),
    CHIMERA_CFG_ANY("export_id"),
    CHIMERA_CFG_ANY("access"),
    CHIMERA_CFG_ANY("squash"),
    CHIMERA_CFG_ANY("anonuid"),
    CHIMERA_CFG_ANY("anongid"),
    CHIMERA_CFG_ANY("sec"),
    CHIMERA_CFG_ANY("acceptor"),
    CHIMERA_CFG_END
};

const struct chimera_cfg_param        chimera_daemon_config_params[] = {
    CHIMERA_CFG_OBJECT("common"),
    CHIMERA_CFG_OBJECT("config"),
    CHIMERA_CFG_BLOCK("server",         server_params),
    CHIMERA_CFG_OBJECT("exports"),
    CHIMERA_CFG_OBJECT("shares"),
    CHIMERA_CFG_OBJECT("buckets"),
    CHIMERA_CFG_ARRAY("users"),
    CHIMERA_CFG_ARRAY("s3_access_keys"),
    CHIMERA_CFG_OBJECT("mounts"),
    CHIMERA_CFG_OBJECT("filesystems"),
    CHIMERA_CFG_OBJECT("fuse_mounts"),
    CHIMERA_CFG_END
};

/* With encryption supported -- any mode but off, or a share marked
 * encrypt_data -- a cipher list that allows no cipher refuses to start.  SMB
 * 3.0 and 3.0.2 have one cipher, AES-128-CCM (MS-SMB2 3.1.4.3); without it
 * they still connect, unencrypted, and "required" refuses their sessions,
 * which is logged. */
static enum chimera_cfg_result
check_smb_encryption_ciphers(struct chimera_cfg_ctx *ctx)
{
    int mode = chimera_server_config_get_smb_encryption(ctx->server_config);

    if (mode != CHIMERA_SMB_ENCRYPTION_OFF || config_any_share_encrypts(ctx->root)) {
        uint32_t allowed = chimera_server_config_get_smb_encryption_ciphers(ctx->server_config);

        if (allowed == 0) {
            chimera_cfg_report(ctx, CHIMERA_CFG_FATAL,
                               "server.protocols.smb.encryption_ciphers",
                               "allows no cipher: no SMB client can encrypt");
            return CHIMERA_CFG_FATAL;
        } else if (!(allowed & CHIMERA_SMB_CIPHER_AES_128_CCM)) {
            chimera_server_info("SMB 3.0 and 3.0.2 clients cannot encrypt: "
                                "server.protocols.smb.encryption_ciphers does not allow AES-128-CCM%s",
                                mode == CHIMERA_SMB_ENCRYPTION_REQUIRED ?
                                ", and encryption \"required\" refuses their sessions" : "");
        }
    }
    return CHIMERA_CFG_OK;
} /* check_smb_encryption_ciphers */

enum chimera_cfg_result
chimera_daemon_apply_config(struct chimera_cfg_ctx *ctx)
{
    enum chimera_cfg_result result = chimera_cfg_walk(ctx, chimera_daemon_config_params, ctx->root, "");
    enum chimera_cfg_result check  = check_smb_encryption_ciphers(ctx);

    return check > result ? check : result;
} /* chimera_daemon_apply_config */
