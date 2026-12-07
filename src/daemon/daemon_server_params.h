// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include "daemon/daemon_params.h"

/* The daemon's parameter tables: the document root, and one "exports"
 * entry (whose values the daemon reads itself). */
extern const struct chimera_cfg_param chimera_daemon_config_params[];
extern const struct chimera_cfg_param chimera_daemon_export_params[];

/* Walk ctx->root against chimera_daemon_config_params and return the worst
 * result seen. */
enum chimera_cfg_result
chimera_daemon_apply_config(
    struct chimera_cfg_ctx *ctx);
