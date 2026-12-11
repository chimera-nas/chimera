// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Type 2 (node + epoch) of the "local" client ID allocator.
 *
 *   kwargs { node_id: 1..4095, epoch: 1..2^40-1 (optional, tests only) }
 *
 * Node is fixed for the life of the allocator.  Epoch normally comes from the
 * caller's epoch_source (clientid_allocator.h): read once before the first
 * mint and again every time Sequence rolls past 255, and it must be strictly
 * greater than the epoch this run last used.  How each outcome of the source
 * is answered:
 *
 *   - EAGAIN, or an epoch not greater than the last one used: EAGAIN
 *     (NFS4ERR_DELAY), the client retries.  An epoch below the last one is
 *     logged as an error, once until the source moves forward again.
 *   - any other error, or success with epoch 0: EIO (NFS4ERR_SERVERFAULT), so
 *     a broken source fails mounts instead of leaving them retrying for ever.
 *     Logged once until the source answers again.
 *   - an epoch above 2^40-1: ENOSPC (it would be truncated into the Node
 *     field).  Logged once.
 *   - Sequence 255 issued in epoch 2^40-1: ENOSPC, for ever.  No newer epoch
 *     fits, so the source is not asked.
 *
 * kwargs "epoch" is a test-only substitute: with no epoch_source it supplies
 * one fixed epoch for the whole run (never re-read), the same shape as Type
 * 1's fixed Generation, and Sequence exhaustion is then permanent (ENOSPC),
 * because there is nothing to roll to.  Exactly one of epoch_source or kwargs
 * "epoch" must be given.
 */

#include <errno.h>
#include <stdbool.h>
#include <string.h>

#include "clientid_allocator_internal.h"
#include "clientid_format.h"
#include "clientid_local_priv.h"
#include "nfs_internal.h"

int
clientid_local_type2_supported(
    const json_t            *kwargs,
    clientid_epoch_source_fn epoch_source)
{
    static const char *const keys[] = { "node_id", "epoch", NULL };
    uint64_t                 v;
    int                      rc;
    bool                     has_epoch;

    rc = clientid_local_check_keys(kwargs, keys);
    if (rc) {
        return rc;
    }
    rc = clientid_local_get(kwargs, "node_id", true, CLIENTID_T2_NODE_MIN,
                            CLIENTID_T2_NODE_MAX, &v);
    if (rc) {
        return rc;
    }

    has_epoch = json_object_get(kwargs, "epoch") != NULL;
    if (epoch_source && has_epoch) {
        chimera_nfs_error("clientid allocator: type 2 takes an epoch_source or kwargs \"epoch\", not both");
        return EINVAL;
    }
    if (!epoch_source && !has_epoch) {
        chimera_nfs_error(
            "clientid allocator: type 2 needs an epoch_source or, for tests only, a fixed kwargs \"epoch\"");
        return EINVAL;
    }
    if (has_epoch) {
        return clientid_local_get(kwargs, "epoch", true, CLIENTID_T2_EPOCH_MIN,
                                  CLIENTID_T2_EPOCH_MAX, &v);
    }
    return 0;
} /* clientid_local_type2_supported */

int
clientid_local_type2_init(
    struct clientid_local   *l,
    const json_t            *kwargs,
    clientid_epoch_source_fn epoch_source,
    void                    *epoch_source_private)
{
    uint64_t node = 0, fixed_epoch = 0;
    int      rc;

    rc = clientid_local_get(kwargs, "node_id", true, CLIENTID_T2_NODE_MIN,
                            CLIENTID_T2_NODE_MAX, &node);
    if (!rc && epoch_source == NULL) {
        rc = clientid_local_get(kwargs, "epoch", true, CLIENTID_T2_EPOCH_MIN,
                                CLIENTID_T2_EPOCH_MAX, &fixed_epoch);
    }
    if (rc) {
        return rc;
    }

    l->node                 = (uint32_t) node;
    l->epoch_source         = epoch_source;
    l->epoch_source_private = epoch_source_private;
    l->fixed_epoch          = fixed_epoch;
    l->need_epoch           = true;
    l->sequence_first       = CLIENTID_T2_SEQUENCE_MIN;
    l->sequence_max         = CLIENTID_T2_SEQUENCE_MAX;
    l->sequence             = l->sequence_first;

    chimera_nfs_info("NFSv4 client IDs: Type 2 (node + epoch) node %u, epoch from %s; "
                     "uniqueness across restarts relies on the epoch never repeating",
                     l->node, epoch_source ? "epoch_source" : "a fixed test kwargs epoch");
    return 0;
} /* clientid_local_type2_init */

/* Node is fixed; Epoch is read lazily (on the first mint, and again every
 * time Sequence rolls past sequence_max) and Sequence restarts at
 * sequence_first in each epoch.  See the top of this file for how each
 * outcome of the epoch source is answered. */
int
clientid_local_type2_mint(
    struct clientid_local *l,
    uint64_t              *id)
{
    enum {
        LOG_NONE,
        LOG_BACKWARDS,
        LOG_RANGE,
        LOG_SOURCE_BUSY,
        LOG_SOURCE_FAILED,
        LOG_EXHAUSTED,
    }        log_what = LOG_NONE;
    uint32_t seq;
    int      rc  = 0;
    int      src = 0;
    uint64_t seen = 0, last = 0;

    evpl_mutex_lock(&l->lock);

    if (l->need_epoch) {
        uint64_t epoch = 0;

        if (l->epoch_source == NULL) {
            /* Fixed test epoch: usable exactly once, like Type 1's
             * never-advanced Generation. */
            if (l->epoch != 0) {
                rc = ENOSPC;
                goto out;
            }
            epoch = l->fixed_epoch;
        } else {
            if (l->epoch == CLIENTID_T2_EPOCH_MAX) {
                /* The last Sequence of the largest epoch has been issued and
                 * no newer epoch fits the field: permanent, whatever the
                 * source would say. */
                rc = ENOSPC;
                if (!l->warned_exhausted) {
                    l->warned_exhausted = true;
                    log_what            = LOG_EXHAUSTED;
                }
                goto out;
            }

            src = l->epoch_source(l->epoch_source_private, &epoch);

            if (src == EAGAIN) {
                /* Not ready yet: transient. */
                rc = EAGAIN;
                if (!l->warned_source_busy) {
                    l->warned_source_busy = true;
                    log_what              = LOG_SOURCE_BUSY;
                }
                goto out;
            }
            if (src != 0 || epoch == 0) {
                /* The source failed, or broke its contract by reporting
                * success with no epoch: not something a retry fixes. */
                rc = EIO;
                if (!l->warned_source_failed) {
                    l->warned_source_failed = true;
                    log_what                = LOG_SOURCE_FAILED;
                }
                goto out;
            }
            /* It answered: both messages may be logged again next time. */
            l->warned_source_busy   = false;
            l->warned_source_failed = false;

            if (epoch > CLIENTID_T2_EPOCH_MAX) {
                /* The encoder would truncate it into the Node field and
                 * alias an unrelated epoch.  The source is broken; it is
                 * not going to get better by retrying this ID. */
                rc = ENOSPC;
                if (!l->warned_range) {
                    l->warned_range = true;
                    log_what        = LOG_RANGE;
                    seen            = epoch;
                }
                goto out;
            }
            if (l->epoch != 0 && epoch <= l->epoch) {
                /* Must be strictly greater than the epoch this run already
                 * used: never wrap, never reuse (design rule 3).  Equal is
                 * the ordinary case of asking again within one tick;
                 * smaller means the source went backwards. */
                rc = EAGAIN;
                if (epoch < l->epoch && !l->warned_backwards) {
                    l->warned_backwards = true;
                    log_what            = LOG_BACKWARDS;
                    seen                = epoch;
                    last                = l->epoch;
                }
                goto out;
            }
            l->warned_backwards = false;
        }
        l->epoch      = epoch;
        l->sequence   = l->sequence_first;
        l->need_epoch = false;
    }

    seq = l->sequence;
    if (seq == l->sequence_max) {
        l->need_epoch = true;  /* next mint reads a (new) epoch first */
    } else {
        l->sequence++;
    }

    *id = clientid_type2_encode(l->node, l->epoch, seq);

 out:
    evpl_mutex_unlock(&l->lock);

    switch (log_what) {
        case LOG_BACKWARDS:
            chimera_nfs_error("NFSv4 client ID epoch source went backwards: %llu after %llu; "
                              "no new client IDs are issued until it passes %llu",
                              (unsigned long long) seen, (unsigned long long) last,
                              (unsigned long long) last);
            break;
        case LOG_RANGE:
            chimera_nfs_error("NFSv4 client ID epoch source returned %llu, which does not fit "
                              "the 40-bit Epoch field; new SETCLIENTID and EXCHANGE_ID fail "
                              "until it returns a smaller value",
                              (unsigned long long) seen);
            break;
        case LOG_SOURCE_BUSY:
            chimera_nfs_info("NFSv4 client ID epoch source is not ready; new SETCLIENTID and "
                             "EXCHANGE_ID are answered NFS4ERR_DELAY until it is");
            break;
        case LOG_SOURCE_FAILED:
            chimera_nfs_error("NFSv4 client ID epoch source failed (%s); new SETCLIENTID and "
                              "EXCHANGE_ID fail with NFS4ERR_SERVERFAULT until it answers again",
                              src ? strerror(src) : "reported success with epoch 0");
            break;
        case LOG_EXHAUSTED:
            chimera_nfs_error("NFSv4 client ID space is exhausted: Sequence 255 of the largest "
                              "Epoch (2^40-1) has been issued; new SETCLIENTID and EXCHANGE_ID "
                              "fail with NFS4ERR_SERVERFAULT for good");
            break;
        case LOG_NONE:
            break;
    } /* switch */
    return rc;
} /* clientid_local_type2_mint */

uint64_t
clientid_local_type2_remaining(const struct clientid_local *l)
{
    /* IDs left before the allocator must (re)read the epoch source; not a
     * measure of total namespace, which Type 2 practically never exhausts
     * (except the fixed test epoch, which never rolls). */
    return l->need_epoch ? 0 : (uint64_t) l->sequence_max - l->sequence + 1;
} /* clientid_local_type2_remaining */

void
clientid_local_type2_sequence_moved(struct clientid_local *l)
{
    if (l->epoch == 0) {
        /* No epoch established yet: the next mint must still read one,
         * regardless of the sequence the test hook set. */
        l->need_epoch = true;
    }
} /* clientid_local_type2_sequence_moved */
