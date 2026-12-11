// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/*
 * Private to the "local" client ID allocator backend.
 *
 * clientid_local.c owns the state, the helpers every Type shares and the
 * dispatch.  clientid_local_type1.c and clientid_local_type2.c each own what
 * is specific to one Type: the kwargs it accepts, how it initialises, how it
 * mints, and how much of its namespace is left.  Supporting another Type, or
 * changing how one of them runs out, means adding or editing one of those
 * files and one case in the dispatch.
 */

#include <stdbool.h>
#include <stdint.h>
#include <jansson.h>

#include "common/thread.h"
#include "clientid_allocator.h"

struct clientid_local {
    evpl_mutex_t             lock;
    uint8_t                  type;
    uint32_t                 node;
    uint32_t                 sequence; /* next to issue */
    uint32_t                 sequence_first;
    uint32_t                 sequence_max;

    /* Type 1 only. */
    uint32_t                 instance;
    uint32_t                 generation;
    uint32_t                 warn90;
    uint32_t                 warn99;
    bool                     warned90;
    bool                     warned99;
    bool                     exhausted;

    /* Type 2 only. */
    clientid_epoch_source_fn epoch_source;         /* NULL: fixed test epoch below */
    void                    *epoch_source_private;
    uint64_t                 fixed_epoch;          /* 0: use epoch_source instead */
    uint64_t                 epoch;                /* last epoch used; 0 = none yet */
    bool                     need_epoch;           /* next mint must (re)read first */
    bool                     warned_backwards;     /* logged until the source advances again */
    bool                     warned_range;         /* logged once per allocator */
    bool                     warned_source_busy;   /* "not ready" logged until the source answers */
    bool                     warned_source_failed; /* "failed" logged until the source answers */
    bool                     warned_exhausted;     /* logged once per allocator */
};

/* Shared kwargs helpers (clientid_local.c). */
int
clientid_local_check_keys(
    const json_t      *kwargs,
    const char *const *allowed);

/* Reads an integer kwarg in [min, max].  Returns 0, EINVAL (wrong type, out
 * of range, or missing and required) or ENOENT (missing and not required). */
int
clientid_local_get(
    const json_t *kwargs,
    const char   *key,
    bool          required,
    uint64_t      min,
    uint64_t      max,
    uint64_t     *out);

/* Type 1 (clientid_local_type1.c).  mint() takes the lock itself, because it
 * logs after releasing it. */
int
clientid_local_type1_supported(
    const json_t *kwargs);

int
clientid_local_type1_init(
    struct clientid_local *l,
    const json_t          *kwargs);

int
clientid_local_type1_mint(
    struct clientid_local *l,
    uint64_t              *id);

/* Called with the lock held. */
uint64_t
clientid_local_type1_remaining(
    const struct clientid_local *l);

/* Type 2 (clientid_local_type2.c). */
int
clientid_local_type2_supported(
    const json_t            *kwargs,
    clientid_epoch_source_fn epoch_source);

int
clientid_local_type2_init(
    struct clientid_local   *l,
    const json_t            *kwargs,
    clientid_epoch_source_fn epoch_source,
    void                    *epoch_source_private);

int
clientid_local_type2_mint(
    struct clientid_local *l,
    uint64_t              *id);

/* Called with the lock held. */
uint64_t
clientid_local_type2_remaining(
    const struct clientid_local *l);

/* Called with the lock held after the test hook moved the sequence. */
void
clientid_local_type2_sequence_moved(
    struct clientid_local *l);
