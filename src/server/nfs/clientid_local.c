// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The "local" client ID allocator backend: in-memory, one per process.
 *
 * This file holds the state, the helpers every Type shares and the dispatch.
 * What a Type accepts and how it mints lives in its own file, with its rules
 * written at the top:
 *
 *   Type 1 (supervisor grant)  clientid_local_type1.c
 *   Type 2 (node + epoch)      clientid_local_type2.c
 *
 * Shared state is in clientid_local_priv.h.
 */

#include <errno.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

#include "common/misc.h"
#include "clientid_allocator_internal.h"
#include "clientid_format.h"
#include "clientid_local_priv.h"
#include "nfs_internal.h"

static const uint8_t clientid_local_types[] = { CLIENTID_TYPE_SUPERVISOR, CLIENTID_TYPE_NODE_EPOCH };

int
clientid_local_check_keys(
    const json_t      *kwargs,
    const char *const *allowed)
{
    const char *key;
    json_t     *value;

    json_object_foreach((json_t *) kwargs, key, value)
    {
        bool known = false;

        (void) value;
        for (int i = 0; allowed[i]; i++) {
            if (strcmp(key, allowed[i]) == 0) {
                known = true;
                break;
            }
        }
        if (!known) {
            chimera_nfs_error("clientid allocator: unknown key \"%s\" in \"kwargs\"", key);
            return EINVAL;
        }
    }
    return 0;
} /* clientid_local_check_keys */

int
clientid_local_get(
    const json_t *kwargs,
    const char   *key,
    bool          required,
    uint64_t      min,
    uint64_t      max,
    uint64_t     *out)
{
    json_t    *v = json_object_get(kwargs, key);
    json_int_t i;

    if (!v) {
        if (required) {
            chimera_nfs_error("clientid allocator: kwargs \"%s\" is required", key);
            return EINVAL;
        }
        return ENOENT;
    }
    if (!json_is_integer(v)) {
        chimera_nfs_error("clientid allocator: kwargs \"%s\" must be an integer", key);
        return EINVAL;
    }
    i = json_integer_value(v);
    if (i < 0 || (uint64_t) i < min || (uint64_t) i > max) {
        chimera_nfs_error("clientid allocator: kwargs \"%s\" = %lld is out of range "
                          "[%llu, %llu]", key, (long long) i,
                          (unsigned long long) min, (unsigned long long) max);
        return EINVAL;
    }
    *out = (uint64_t) i;
    return 0;
} /* clientid_local_get */

int
clientid_local_supported(
    uint8_t                  type,
    const json_t            *kwargs,
    clientid_epoch_source_fn epoch_source)
{
    switch (type) {
        case CLIENTID_TYPE_SUPERVISOR:
            return clientid_local_type1_supported(kwargs);
        case CLIENTID_TYPE_NODE_EPOCH:
            return clientid_local_type2_supported(kwargs, epoch_source);
        default:
            return ENOTSUP;
    } /* switch */
} /* clientid_local_supported */

int
clientid_local_create(
    uint8_t                  type,
    const json_t            *kwargs,
    clientid_epoch_source_fn epoch_source,
    void                    *epoch_source_private,
    struct clientid_local  **out)
{
    struct clientid_local *l;
    int                    rc;

    rc = clientid_local_supported(type, kwargs, epoch_source);
    if (rc) {
        return rc;
    }

    l = calloc(1, sizeof(*l));
    if (!l) {
        return ENOMEM;
    }
    l->type = type;

    switch (type) {
        case CLIENTID_TYPE_SUPERVISOR:
            rc = clientid_local_type1_init(l, kwargs);
            break;
        case CLIENTID_TYPE_NODE_EPOCH:
            rc = clientid_local_type2_init(l, kwargs, epoch_source, epoch_source_private);
            break;
        default:
            rc = ENOTSUP;
    } /* switch */

    if (rc) {
        free(l);
        return rc;
    }

    evpl_mutex_init(&l->lock, NULL);

    *out = l;
    return 0;
} /* clientid_local_create */

int
clientid_local_mint(
    struct clientid_local *l,
    uint64_t              *id)
{
    if (l->type == CLIENTID_TYPE_NODE_EPOCH) {
        return clientid_local_type2_mint(l, id);
    }
    return clientid_local_type1_mint(l, id);
} /* clientid_local_mint */

uint64_t
clientid_local_remaining(struct clientid_local *l)
{
    uint64_t r;

    evpl_mutex_lock(&l->lock);
    if (l->type == CLIENTID_TYPE_NODE_EPOCH) {
        r = clientid_local_type2_remaining(l);
    } else {
        r = clientid_local_type1_remaining(l);
    }
    evpl_mutex_unlock(&l->lock);
    return r;
} /* clientid_local_remaining */

int
clientid_local_set_next_sequence(
    struct clientid_local *l,
    uint32_t               sequence)
{
    evpl_mutex_lock(&l->lock);

    /* Each Type set its own upper bound; beyond it the encoder would spill
     * the value into the neighbouring field or wrap to 0. */
    if (sequence == 0 || sequence > l->sequence_max) {
        evpl_mutex_unlock(&l->lock);
        return EINVAL;
    }

    l->sequence  = sequence;
    l->exhausted = false;
    l->warned90  = false;
    l->warned99  = false;
    if (l->type == CLIENTID_TYPE_NODE_EPOCH) {
        clientid_local_type2_sequence_moved(l);
    }
    evpl_mutex_unlock(&l->lock);
    return 0;
} /* clientid_local_set_next_sequence */

void
clientid_local_destroy(struct clientid_local *l)
{
    if (!l) {
        return;
    }
    evpl_mutex_destroy(&l->lock);
    free(l);
} /* clientid_local_destroy */

/* ------------------------------------------------------------------ *
*  backend ops                                                       *
* ------------------------------------------------------------------ */

static int
clientid_local_ops_create(
    uint8_t                  type,
    const json_t            *kwargs,
    clientid_epoch_source_fn epoch_source,
    void                    *epoch_source_private,
    void                   **state)
{
    return clientid_local_create(type, kwargs, epoch_source, epoch_source_private,
                                 (struct clientid_local **) state);
} /* clientid_local_ops_create */

static void
clientid_local_ops_start(
    void                *state,
    struct clientid_req *req)
{
    uint64_t id = 0;
    int      rc = clientid_local_mint(state, &id);

    /* Completes on the submitting thread; the wrapper still defers the
     * caller's callback to the next pass of its loop. */
    clientid_allocator_complete(req, rc, id);
} /* clientid_local_ops_start */

static void
clientid_local_ops_destroy(void *state)
{
    clientid_local_destroy(state);
} /* clientid_local_ops_destroy */

const struct clientid_backend_ops clientid_local_ops = {
    .name         = "local",
    .types        = clientid_local_types,
    .ntypes       = (int) (sizeof(clientid_local_types) / sizeof(clientid_local_types[0])),
    .cross_thread = false,
    .secret_keys  = NULL,
    .supported    = clientid_local_supported,
    .create       = clientid_local_ops_create,
    .start        = clientid_local_ops_start,
    .destroy      = clientid_local_ops_destroy,
};
