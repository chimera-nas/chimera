// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Type 1 / Version 0 (supervisor grant) of the "local" client ID allocator.
 *
 *   kwargs { version: 0, node_id: 1..1023, instance: 0..15,
 *            generation: 1..1048575 }
 *
 * The supervisor owns Node ID, Instance and Generation: it must hand out a
 * unique (Node ID, Instance) per running process and a strictly increasing,
 * durably recorded Generation on every start.  This file checks ranges only,
 * never advances Generation, and fails with ENOSPC once Sequence 0xFFFFFF has
 * been issued; it warns when 90% and 99% of the sequence space is used.
 */

#include <errno.h>
#include <stdbool.h>

#include "clientid_allocator_internal.h"
#include "clientid_format.h"
#include "clientid_local_priv.h"
#include "nfs_internal.h"

static int
clientid_local_version(const json_t *kwargs)
{
    uint64_t v;
    int      rc = clientid_local_get(kwargs, "version", true, 0, 3, &v);

    if (rc) {
        return rc;
    }
    if (v != 0) {
        chimera_nfs_error("clientid allocator: layout version %llu is reserved",
                          (unsigned long long) v);
        return ENOTSUP;
    }
    return 0;
} /* clientid_local_version */

int
clientid_local_type1_supported(const json_t *kwargs)
{
    static const char *const keys[] = { "version", "node_id", "instance", "generation", NULL };
    uint64_t                 v;
    int                      rc;

    rc = clientid_local_check_keys(kwargs, keys);
    if (!rc) {
        rc = clientid_local_version(kwargs);
    }
    if (!rc) {
        rc = clientid_local_get(kwargs, "node_id", true, CLIENTID_T1_NODE_MIN,
                                CLIENTID_T1_NODE_MAX, &v);
    }
    if (!rc) {
        rc = clientid_local_get(kwargs, "instance", true, 0,
                                CLIENTID_T1_INSTANCE_MAX, &v);
    }
    if (!rc) {
        rc = clientid_local_get(kwargs, "generation", true,
                                CLIENTID_T1_GENERATION_MIN,
                                CLIENTID_T1_GENERATION_MAX, &v);
    }
    return rc;
} /* clientid_local_type1_supported */

int
clientid_local_type1_init(
    struct clientid_local *l,
    const json_t          *kwargs)
{
    uint64_t node = 0, instance = 0, generation = 0;
    uint64_t span;
    int      rc;

    /* supported() has validated these; check again rather than read an
     * unset value if that ever changes. */
    rc = clientid_local_get(kwargs, "node_id", true, CLIENTID_T1_NODE_MIN,
                            CLIENTID_T1_NODE_MAX, &node);
    if (!rc) {
        rc = clientid_local_get(kwargs, "instance", true, 0,
                                CLIENTID_T1_INSTANCE_MAX, &instance);
    }
    if (!rc) {
        rc = clientid_local_get(kwargs, "generation", true,
                                CLIENTID_T1_GENERATION_MIN,
                                CLIENTID_T1_GENERATION_MAX, &generation);
    }
    if (rc) {
        return rc;
    }

    l->node           = (uint32_t) node;
    l->instance       = (uint32_t) instance;
    l->generation     = (uint32_t) generation;
    l->sequence_first = CLIENTID_T1_SEQUENCE_MIN;
    l->sequence_max   = CLIENTID_T1_SEQUENCE_MAX;
    l->sequence       = l->sequence_first;

    span        = (uint64_t) l->sequence_max - l->sequence_first + 1;
    l->warn90   = l->sequence_first + (uint32_t) (span * 90 / 100);
    l->warn99   = l->sequence_first + (uint32_t) (span * 99 / 100);
    l->warned90 = l->sequence >= l->warn90;
    l->warned99 = l->sequence >= l->warn99;

    chimera_nfs_info("NFSv4 client IDs: Type 1 (supervisor grant) node %u instance %u "
                     "generation %u; "
                     "uniqueness across restarts and nodes relies on the supervisor",
                     l->node, l->instance, l->generation);
    return 0;
} /* clientid_local_type1_init */

int
clientid_local_type1_mint(
    struct clientid_local *l,
    uint64_t              *id)
{
    uint32_t seq;
    bool     w90 = false, w99 = false, last = false;

    evpl_mutex_lock(&l->lock);
    if (l->exhausted) {
        evpl_mutex_unlock(&l->lock);
        return ENOSPC;
    }

    seq = l->sequence;
    if (seq == l->sequence_max) {
        l->exhausted = true;  /* last ID issued; Generation is never advanced */
        last         = true;
    } else {
        l->sequence++;
    }
    if (!l->warned90 && seq >= l->warn90) {
        l->warned90 = true;
        w90         = true;
    }
    if (!l->warned99 && seq >= l->warn99) {
        l->warned99 = true;
        w99         = true;
    }

    *id = clientid_type1_encode(l->node, l->instance, l->generation, seq);
    evpl_mutex_unlock(&l->lock);

    if (w90) {
        chimera_nfs_error("WARNING: 90%% of this run's NFSv4 client ID space (Type %u) "
                          "is used; new mounts will fail with NFS4ERR_SERVERFAULT once "
                          "it runs out, until Chimera restarts", l->type);
    }
    if (w99) {
        chimera_nfs_error("WARNING: 99%% of this run's NFSv4 client ID space (Type %u) "
                          "is used; restart Chimera soon", l->type);
    }
    if (last) {
        chimera_nfs_error("NFSv4 client ID space (Type %u) exhausted: new SETCLIENTID "
                          "and EXCHANGE_ID fail with NFS4ERR_SERVERFAULT until Chimera "
                          "restarts; existing clients are unaffected", l->type);
    }
    return 0;
} /* clientid_local_type1_mint */

uint64_t
clientid_local_type1_remaining(const struct clientid_local *l)
{
    return l->exhausted ? 0 : (uint64_t) l->sequence_max - l->sequence + 1;
} /* clientid_local_type1_remaining */
