// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
// SPDX-License-Identifier: LGPL-2.1-only

#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdarg.h>
#include <string.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <strings.h>
#endif /* ifdef _WIN32 */

#include "daemon/daemon_params.h"

const char *
chimera_cfg_type_name(json_t *value)
{
    if (!value) {
        return "null";
    }

    switch (json_typeof(value)) {
        case JSON_OBJECT:
            return "an object";
        case JSON_ARRAY:
            return "an array";
        case JSON_STRING:
            return "a string";
        case JSON_INTEGER:
            return "an integer";
        case JSON_REAL:
            return "a real";
        case JSON_TRUE:
        case JSON_FALSE:
            return "a boolean";
        default:
            return "null";
    } /* switch */
} /* chimera_cfg_type_name */

void
chimera_cfg_child_path(
    char       *out,
    size_t      size,
    const char *parent,
    const char *key)
{
    if (size == 0) {
        return;
    }

    if (parent[0] == '\0') {
        snprintf(out, size, "%s", key);
    } else {
        snprintf(out, size, "%s.%s", parent, key);
    }
} /* chimera_cfg_child_path */

void
chimera_cfg_report(
    struct chimera_cfg_ctx *ctx,
    enum chimera_cfg_result severity,
    const char             *path,
    const char             *fmt,
    ...)
{
    char    text[512], line[CHIMERA_CFG_PATH_MAX + 512 + 16];
    va_list ap;

    va_start(ap, fmt);
    vsnprintf(text, sizeof(text), fmt, ap);
    va_end(ap);

    snprintf(line, sizeof(line), "config: %s: %s", path, text);

    if (severity != CHIMERA_CFG_OK) {
        ctx->invalid++;
    }
    if (severity == CHIMERA_CFG_FATAL) {
        ctx->fatal++;
    }

    ctx->report(ctx->report_arg, line);
} /* chimera_cfg_report */

static int
chimera_cfg_check_type(
    struct chimera_cfg_ctx *ctx,
    const char             *path,
    json_t                 *value,
    int                     ok,
    const char             *want)
{
    if (!ok) {
        chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                           "expected %s, got %s", want,
                           chimera_cfg_type_name(value));
    }
    return ok;
} /* chimera_cfg_check_type */

static enum chimera_cfg_result
chimera_cfg_apply(
    struct chimera_cfg_ctx         *ctx,
    const struct chimera_cfg_param *row,
    const char                     *path,
    json_t                         *value)
{
    long long n;

    switch (row->kind) {
        case CHIMERA_CFG_KIND_BOOL:
            if (!chimera_cfg_check_type(ctx, path, value, json_is_boolean(value), "a boolean")) {
                return CHIMERA_CFG_INVALID;
            }
            if (row->set_bool) {
                row->set_bool(ctx->server_config, json_is_true(value) ? 1 : 0);
            }
            return CHIMERA_CFG_OK;
        case CHIMERA_CFG_KIND_INT:
        case CHIMERA_CFG_KIND_U32:
        case CHIMERA_CFG_KIND_U64:
            if (!chimera_cfg_check_type(ctx, path, value, json_is_integer(value), "an integer")) {
                return CHIMERA_CFG_INVALID;
            }
            assert(row->kind == CHIMERA_CFG_KIND_INT ?
                   (row->min >= INT32_MIN && row->max <= INT32_MAX) :
                   row->kind == CHIMERA_CFG_KIND_U32 ?
                   (row->min >= 0 && row->max <= UINT32_MAX) :
                   (row->min >= 0));
            n = json_integer_value(value);
            if (n < row->min || n > row->max) {
                chimera_cfg_report(ctx, CHIMERA_CFG_INVALID, path,
                                   "%lld is out of range %lld..%lld",
                                   n, row->min, row->max);
                return CHIMERA_CFG_INVALID;
            }
            if (row->kind == CHIMERA_CFG_KIND_INT && row->set_int) {
                row->set_int(ctx->server_config, (int) n);
            } else if (row->kind == CHIMERA_CFG_KIND_U32 && row->set_u32) {
                row->set_u32(ctx->server_config, (uint32_t) n);
            } else if (row->kind == CHIMERA_CFG_KIND_U64 && row->set_u64) {
                row->set_u64(ctx->server_config, (uint64_t) n);
            }
            return CHIMERA_CFG_OK;
        case CHIMERA_CFG_KIND_STRING:
            if (!chimera_cfg_check_type(ctx, path, value, json_is_string(value), "a string")) {
                return CHIMERA_CFG_INVALID;
            }
            if (row->set_string) {
                row->set_string(ctx->server_config, json_string_value(value));
            }
            return CHIMERA_CFG_OK;
        case CHIMERA_CFG_KIND_OBJECT:
            return chimera_cfg_check_type(ctx, path, value, json_is_object(value), "an object")
                   ? CHIMERA_CFG_OK : CHIMERA_CFG_INVALID;
        case CHIMERA_CFG_KIND_ARRAY:
            return chimera_cfg_check_type(ctx, path, value, json_is_array(value), "an array")
                   ? CHIMERA_CFG_OK : CHIMERA_CFG_INVALID;
        case CHIMERA_CFG_KIND_ANY:
            return CHIMERA_CFG_OK;
        case CHIMERA_CFG_KIND_BLOCK:
        {
            enum chimera_cfg_result rc;
            int saved = ctx->unknown_fatal;

            assert(row->block);
            ctx->unknown_fatal |= row->unknown_fatal;
            rc                  = chimera_cfg_walk(ctx, row->block, value, path);
            ctx->unknown_fatal  = saved;
            return rc;
        }
        case CHIMERA_CFG_KIND_CUSTOM:
            assert(row->custom);
            return row->custom(ctx, path, value);
        default:
            return CHIMERA_CFG_OK;
    } /* switch */
} /* chimera_cfg_apply */

enum chimera_cfg_result
chimera_cfg_walk(
    struct chimera_cfg_ctx         *ctx,
    const struct chimera_cfg_param *table,
    json_t                         *object,
    const char                     *path)
{
    enum chimera_cfg_result         worst = CHIMERA_CFG_OK, rc;
    const struct chimera_cfg_param *row;
    const char *key;

    json_t *value;
    char child[CHIMERA_CFG_PATH_MAX];

    if (!chimera_cfg_check_type(ctx, path, object, json_is_object(object), "an object")) {
        return CHIMERA_CFG_INVALID;
    }

    json_object_foreach(object, key, value)
    {
        chimera_cfg_child_path(child, sizeof(child), path, key);

        for (row = table; row->kind != CHIMERA_CFG_KIND_END; row++) {
            if (strcmp(row->name, key) == 0) {
                break;
            }
        }

        if (row->kind == CHIMERA_CFG_KIND_END) {
            rc = ctx->unknown_fatal ? CHIMERA_CFG_FATAL : CHIMERA_CFG_INVALID;
            chimera_cfg_report(ctx, rc, child, "unknown parameter");
        } else {
            rc = chimera_cfg_apply(ctx, row, child, value);
        }

        if (rc > worst) {
            worst = rc;
        }
    }

    return worst;
} /* chimera_cfg_walk */
