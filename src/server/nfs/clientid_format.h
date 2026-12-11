// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/*
 * NFSv4 client ID layout and the shared, read-only client ID codec.
 *
 * A client ID (clientid4) is an opaque 64-bit identity at ordinary call
 * sites: registry, session, state, recovery and reply-cache code store,
 * compare, hash, persist and restore the full value and never mask or shift
 * it.  When metadata is genuinely wanted (logs, diagnostics, observing
 * recovery) they may call clientid_decode().  A successful decode does not
 * authenticate an ID or prove where it came from, and its result must never
 * drive routing, ownership, restore/expire decisions, allocator counters or
 * stateid identity.  Decoding failure must never gate a lookup or a
 * hydration: IDs in older or unknown formats remain valid identities.
 *
 * The only globally defined field is Type, bits 63..60 of the host uint64_t
 * (the first nibble on the wire).  Each Type defines the other 60 bits.
 *
 * Type registry (a number is never reused, even after its Type is retired):
 *
 *   0      reserved, never emitted
 *   1      supervisor grant (proof of concept, not for production; the only
 *          Type minted)
 *   2      supervisor node + externally supplied monotonic epoch (the
 *          design's production Type)
 *   3..14  unassigned; assigned by a change to the allocator design doc
 *   15     reserved (possible future extension marker)
 *
 * Type 1 / Version 0:
 *
 *    63..60  59..58   57..48       47..44       43..24          23..0
 *   +-------+-------+------------+------------+---------------+-------------+
 *   |Type 1 | Ver 0 | Node ID 10 | Instance 4 | Generation 20 | Sequence 24 |
 *   +-------+-------+------------+------------+---------------+-------------+
 *                     1..1023      0..15        1..1048575      1..16777215
 *
 * The two-bit Version is Type-1-specific.  Generation 0 is reserved, so a
 * client ID minted before the allocator (node_id << 48 | counter) whose top
 * nibble happens to be 1 cannot equal a Type 1 ID while its counter is below
 * 2^24: Generation is bits 43..24, so it decodes as Generation 0.  With a
 * node_id in 0x1000..0x13FF and a counter of 2^24 or more it can decode as a
 * valid Type 1 ID; the commit-time collision check (nfs4_session.c) discards
 * a new ID equal to any client in the table.
 *
 * Type 2:
 *
 *    63..60   59..48      47..8         7..0
 *   +--------+-----------+-------------+---------+
 *   |Type 2  | Node 12   | Epoch 40    | Seq 8   |
 *   +--------+-----------+-------------+---------+
 *               1..4095    1..2^40-1     1..255
 *
 * Epoch is deliberately the same width as the module-supplied clock's own
 * native tick field, so the ID layer carries no independent wraparound
 * claim of its own: it wraps exactly when the epoch source's native field
 * wraps, whatever that turns out to be, rather than asserting a separate
 * "wide enough" bound that could silently drift from the clock's actual
 * definition.
 *
 * Node, Epoch and Sequence are each supplied by the module that configures
 * the allocator (a supervisor-assigned node identity and a monotonic epoch
 * from a module-supplied clock); the allocator itself only holds the
 * in-process Sequence counter.  A value of 0 in any field is reserved and
 * never minted: the allocator refuses to start without a nonzero Node, and
 * never mints while the epoch source reports 0 ("not ready").  Uniqueness
 * holds because Node separates minting hosts, Epoch separates runs of one
 * host (the epoch source never repeats or goes backwards within a process
 * lifetime), and Sequence separates allocations within one (Node, Epoch).
 */

#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#define CLIENTID_TYPE_SHIFT          60
#define CLIENTID_TYPE_RESERVED       0
#define CLIENTID_TYPE_SUPERVISOR     1
#define CLIENTID_TYPE_NODE_EPOCH     2

#define CLIENTID_T1_VERSION_SHIFT    58
#define CLIENTID_T1_VERSION_MASK     0x3u
#define CLIENTID_T1_NODE_SHIFT       48
#define CLIENTID_T1_INSTANCE_SHIFT   44
#define CLIENTID_T1_GENERATION_SHIFT 24
#define CLIENTID_T1_NODE_MIN         1u
#define CLIENTID_T1_NODE_MAX         0x3FFu
#define CLIENTID_T1_INSTANCE_MAX     0xFu
#define CLIENTID_T1_GENERATION_MIN   1u      /* 0 is reserved */
#define CLIENTID_T1_GENERATION_MAX   0xFFFFFu
#define CLIENTID_T1_SEQUENCE_MIN     1u
#define CLIENTID_T1_SEQUENCE_MAX     0xFFFFFFu

/* Type 2: Node 12 | Epoch 40 | Seq 8.  All three fields are 1-based; 0 in
 * any field is reserved and never minted. */
#define CLIENTID_T2_NODE_SHIFT       48
#define CLIENTID_T2_EPOCH_SHIFT      8
#define CLIENTID_T2_NODE_MIN         1u
#define CLIENTID_T2_NODE_MAX         0xFFFu          /* 4095 */
#define CLIENTID_T2_EPOCH_MIN        1ull
#define CLIENTID_T2_EPOCH_MAX        0xFFFFFFFFFFull /* 2^40 - 1 */
#define CLIENTID_T2_SEQUENCE_MIN     1u
#define CLIENTID_T2_SEQUENCE_MAX     0xFFu           /* 255 */

struct clientid_type1_v0_info {
    uint16_t node_id;     /* 1..1023: original minting host */
    uint8_t  instance;    /* 0..15: original server instance */
    uint32_t generation;  /* 20 bits: startup generation */
    uint32_t sequence;    /* 24 bits: allocation sequence */
};

struct clientid_type2_info {
    uint16_t node;        /* 1..4095: supervisor-assigned node identity */
    uint64_t epoch;       /* 40 bits: module-supplied monotonic epoch */
    uint16_t sequence;    /* 1..255: allocation sequence within the epoch */
};

struct clientid_decoded {
    uint8_t type;
    /* Version is interpreted only by the selected Type's decoder. */
    union {
        struct clientid_type1_v0_info type1_v0;
        struct clientid_type2_info    type2;
    } payload;
    uint8_t version;      /* Defined for a successfully decoded Type 1 ID. */
};

/* Pure and side-effect free.  0 = decoded; ENOTSUP = reserved or unknown
 * Type, or a Version the Type does not define; EINVAL = a value the
 * recognised format can never hold (Node ID 0, Generation 0, Sequence 0), or
 * a NULL `out`.  Always a positive errno. */
static inline int
clientid_decode(
    uint64_t                 clientid,
    struct clientid_decoded *out)
{
    struct clientid_type1_v0_info *t1;
    struct clientid_type2_info    *t2;

    if (!out) {
        return EINVAL;
    }

    out->type      = (uint8_t) (clientid >> CLIENTID_TYPE_SHIFT);
    out->version   = 0;
    t1             = &out->payload.type1_v0;
    t1->node_id    = 0;
    t1->instance   = 0;
    t1->generation = 0;
    t1->sequence   = 0;

    /* Dispatch on the Type bits only; each Type owns its Version field. */
    if (out->type == CLIENTID_TYPE_NODE_EPOCH) {
        t2           = &out->payload.type2;
        t2->node     = (uint16_t) ((clientid >> CLIENTID_T2_NODE_SHIFT) & CLIENTID_T2_NODE_MAX);
        t2->epoch    = (clientid >> CLIENTID_T2_EPOCH_SHIFT) & CLIENTID_T2_EPOCH_MAX;
        t2->sequence = (uint16_t) (clientid & CLIENTID_T2_SEQUENCE_MAX);

        if (t2->node < CLIENTID_T2_NODE_MIN ||
            t2->epoch < CLIENTID_T2_EPOCH_MIN ||
            t2->sequence < CLIENTID_T2_SEQUENCE_MIN) {
            return EINVAL;
        }
        return 0;
    }

    if (out->type != CLIENTID_TYPE_SUPERVISOR) {
        return ENOTSUP;
    }

    out->version = (uint8_t) ((clientid >> CLIENTID_T1_VERSION_SHIFT) & CLIENTID_T1_VERSION_MASK);
    if (out->version != 0) {
        return ENOTSUP;
    }

    t1->node_id    = (uint16_t) ((clientid >> CLIENTID_T1_NODE_SHIFT) & CLIENTID_T1_NODE_MAX);
    t1->instance   = (uint8_t) ((clientid >> CLIENTID_T1_INSTANCE_SHIFT) & CLIENTID_T1_INSTANCE_MAX);
    t1->generation = (uint32_t) ((clientid >> CLIENTID_T1_GENERATION_SHIFT) & CLIENTID_T1_GENERATION_MAX);
    t1->sequence   = (uint32_t) (clientid & CLIENTID_T1_SEQUENCE_MAX);

    if (t1->node_id < CLIENTID_T1_NODE_MIN ||
        t1->generation < CLIENTID_T1_GENERATION_MIN ||
        t1->sequence < CLIENTID_T1_SEQUENCE_MIN) {
        return EINVAL;
    }
    return 0;
} /* clientid_decode */

/* Human-readable form for logs and diagnostics.  Never branch on it. */
static inline int
clientid_format(
    uint64_t clientid,
    char    *buf,
    size_t   len)
{
    struct clientid_decoded d;
    int                     rc = clientid_decode(clientid, &d);

    switch (d.type) {
        case CLIENTID_TYPE_NODE_EPOCH:
            if (rc) {
                return snprintf(buf, len, "0x%016llx (Type 2, invalid fields)",
                                (unsigned long long) clientid);
            }
            return snprintf(buf, len, "0x%016llx (Type 2: node %u epoch %llu sequence %u)",
                            (unsigned long long) clientid, d.payload.type2.node,
                            (unsigned long long) d.payload.type2.epoch, d.payload.type2.sequence);
        case CLIENTID_TYPE_SUPERVISOR:
            if (rc == ENOTSUP) {
                return snprintf(buf, len, "0x%016llx (Type 1, not decodable here)",
                                (unsigned long long) clientid);
            }
            if (rc) {
                return snprintf(buf, len, "0x%016llx (Type 1, invalid fields; possibly a "
                                "pre-allocator ID)", (unsigned long long) clientid);
            }
            return snprintf(buf, len, "0x%016llx (Type 1 Version 0: node %u instance %u "
                            "generation %u sequence %u)", (unsigned long long) clientid,
                            d.payload.type1_v0.node_id, d.payload.type1_v0.instance,
                            d.payload.type1_v0.generation, d.payload.type1_v0.sequence);
        default:
            return snprintf(buf, len, "0x%016llx (Type %u, not decodable here)",
                            (unsigned long long) clientid, d.type);
    } /* switch */
} /* clientid_format */
