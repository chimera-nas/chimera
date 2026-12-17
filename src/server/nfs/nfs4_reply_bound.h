// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

#include <stdint.h>
#include "nfs_common.h"

/* Returned by nfs4_resop_table_len for an operation code with no entry. */
#define NFS4_RESOP_NO_ENTRY UINT32_MAX

/* The size table: an upper bound on the encoded successful result of an
 * operation that changes state, 0 for one that changes none, or
 * NFS4_RESOP_NO_ENTRY.  See nfs4_reply_bound.c for how each figure is derived. */
uint32_t nfs4_resop_table_len(
    uint32_t op);

/* Bytes the XDR generator's length leaves out of a result (fixed-size opaque
 * arrays), to add back so the measure is what the encoder writes. */
int nfs4_resop_unmeasured_bytes(
    const struct nfs_resop4 *resop);
