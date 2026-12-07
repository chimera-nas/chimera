// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include <stddef.h>
#include <stdint.h>
#include <jansson.h>

#include "common/compiler.h"
#include "server/server.h"

/*
 * A table of configuration parameters and one generic walker over it.
 *
 * Each row names a key, the JSON type it takes, an optional range and the
 * server config setter to call.  The walker visits every key of a JSON
 * object, reports unknown, mistyped and out-of-range parameters, applies the
 * valid ones, and keeps going after a problem so one run reports them all.
 *
 * An unknown key is CHIMERA_CFG_INVALID, except at any depth inside the block
 * of a CHIMERA_CFG_STRICT_BLOCK row, where it is CHIMERA_CFG_FATAL: there a
 * misspelt key would leave a setting at a default weaker than the one
 * written.
 */

enum chimera_cfg_kind {
    CHIMERA_CFG_KIND_BOOL,
    CHIMERA_CFG_KIND_INT,
    CHIMERA_CFG_KIND_U32,
    CHIMERA_CFG_KIND_U64,
    CHIMERA_CFG_KIND_STRING,
    CHIMERA_CFG_KIND_OBJECT,
    CHIMERA_CFG_KIND_ARRAY,
    CHIMERA_CFG_KIND_ANY,
    CHIMERA_CFG_KIND_BLOCK,
    CHIMERA_CFG_KIND_CUSTOM,
    CHIMERA_CFG_KIND_END
};

enum chimera_cfg_result {
    CHIMERA_CFG_OK      = 0,
    CHIMERA_CFG_INVALID = 1,
    CHIMERA_CFG_FATAL   = 2
};

#define CHIMERA_CFG_PATH_MAX 256

struct chimera_cfg_ctx {
    struct chimera_server_config *server_config;
    json_t                       *root;        /* whole document */
    void                          (*report)(
        void       *arg,
        const char *message);
    void                         *report_arg;
    int                           invalid;     /* problems reported, fatal included */
    int                           fatal;       /* fatal problems reported */
    int                           unknown_fatal; /* inside a STRICT_BLOCK */
};

typedef enum chimera_cfg_result (*chimera_cfg_custom_fn)(
    struct chimera_cfg_ctx *ctx,
    const char *path,
    json_t *value);

/* One row.  Fields a kind does not use stay zero.
 *
 * A row's [min, max] must fit the type its setter takes, since the walker
 * casts the checked value to that type: INT within INT32_MIN..INT32_MAX,
 * U32 within 0..UINT32_MAX, and U64 within 0..INT64_MAX (the bounds are
 * long long, so a U64 row cannot reach above INT64_MAX). */
struct chimera_cfg_param {
    const char                     *name;
    enum chimera_cfg_kind           kind;
    long long                       min, max;     /* INT, U32, U64 */
    void                            (*set_bool)(
        struct chimera_server_config *,
        int);
    void                            (*set_int)(
        struct chimera_server_config *,
        int);
    void                            (*set_u32)(
        struct chimera_server_config *,
        uint32_t);
    void                            (*set_u64)(
        struct chimera_server_config *,
        uint64_t);
    void                            (*set_string)(
        struct chimera_server_config *,
        const char *);
    const struct chimera_cfg_param *block;
    int                             unknown_fatal; /* BLOCK: unknown keys below are fatal */
    chimera_cfg_custom_fn           custom;
};

/* Row macros.  A NULL setter makes a validate-only row (read elsewhere). */
#define CHIMERA_CFG_BOOL(n, setter) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_BOOL, .set_bool = (setter) }
#define CHIMERA_CFG_INT(n, setter, lo, hi) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_INT, .set_int = (setter), .min = (lo), .max = (hi) }
#define CHIMERA_CFG_U32(n, setter, lo, hi) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_U32, .set_u32 = (setter), .min = (lo), .max = (hi) }
#define CHIMERA_CFG_U64(n, setter, lo, hi) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_U64, .set_u64 = (setter), .min = (lo), .max = (hi) }
#define CHIMERA_CFG_STRING(n, setter) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_STRING, .set_string = (setter) }
#define CHIMERA_CFG_OBJECT(n) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_OBJECT }
#define CHIMERA_CFG_ARRAY(n) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_ARRAY }
#define CHIMERA_CFG_ANY(n) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_ANY }
#define CHIMERA_CFG_BLOCK(n, table) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_BLOCK, .block = (table) }
#define CHIMERA_CFG_STRICT_BLOCK(n, table) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_BLOCK, .block = (table), .unknown_fatal = 1 }
#define CHIMERA_CFG_CUSTOM(n, fn) \
        { .name = (n), .kind = CHIMERA_CFG_KIND_CUSTOM, .custom = (fn) }
#define CHIMERA_CFG_END \
        { .name = NULL, .kind = CHIMERA_CFG_KIND_END }

/* Walk every key of object against table.  path names object in messages
 * ("" for the document root).  Returns the worst result seen. */
enum chimera_cfg_result
chimera_cfg_walk(
    struct chimera_cfg_ctx         *ctx,
    const struct chimera_cfg_param *table,
    json_t                         *object,
    const char                     *path);

/* Report "config: <path>: <text>" through ctx->report and count it. */
void
chimera_cfg_report(
    struct chimera_cfg_ctx *ctx,
    enum chimera_cfg_result severity,
    const char             *path,
    const char             *fmt,
    ...) CHIMERA_PRINTF(4, 5);

/* out = key when parent is "", else parent.key; truncated to size. */
void
chimera_cfg_child_path(
    char       *out,
    size_t      size,
    const char *parent,
    const char *key);

/* "a boolean", "an integer", "a real", "a string", "an object", "an array"
 * or "null". */
const char *
chimera_cfg_type_name(
    json_t *value);
