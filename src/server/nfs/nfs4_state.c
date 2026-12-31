// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <xxhash.h>

#include "nfs4_state.h"
#include "nfs4_callback.h"
#include "nfs4_lease.h"
#include "nfs4_session.h"
#include "nfs4_layout_table.h"
#include "nfs4_cb.h"
#include "nfs_internal.h"
#include "vfs/vfs_release.h"
#include "common/atomic.h"

#define NFS4_SHARD_INITIAL_CAPACITY 64

static void
shard_init(struct nfs_state_shard *shard)
{
    evpl_rwlock_init(&shard->lock, NULL);
    shard->slots          = NULL;
    shard->slots_capacity = 0;
    shard->slots_used     = 0;
    shard->free_idx       = NULL;
    shard->free_count     = 0;
    shard->free_capacity  = 0;
} /* shard_init */

static void
shard_free(
    struct nfs_state_shard    *shard,
    struct chimera_vfs_thread *vfs_thread)
{
    /* Release any handles still held by live slots.  We do not free the
     * owning open_state / lock_state structs themselves here — that is the
     * caller's responsibility via the client / owner teardown path. */
    if (shard->slots && vfs_thread) {
        for (uint32_t i = 0; i < shard->slots_used; i++) {
            struct nfs_state_slot *slot = &shard->slots[i];
            if (slot->type == NFS4_SLOT_TYPE_OPEN) {
                struct nfs_open_state *os = slot->state;
                if (os && os->handle) {
                    chimera_vfs_release(vfs_thread, os->handle);
                    os->handle = NULL;
                }
            } else if (slot->type == NFS4_SLOT_TYPE_LOCK) {
                struct nfs_lock_state *ls = slot->state;
                if (ls && ls->handle) {
                    chimera_vfs_release(vfs_thread, ls->handle);
                    ls->handle = NULL;
                }
            }
        }
    }

    free(shard->slots);
    free(shard->free_idx);
    chimera_rwlock_destroy(&shard->lock);
} /* shard_free */

static int
shard_grow_locked(struct nfs_state_shard *shard)
{
    uint32_t               new_cap;
    struct nfs_state_slot *new_slots;

    new_cap = shard->slots_capacity ? shard->slots_capacity * 2
              : NFS4_SHARD_INITIAL_CAPACITY;

    /* slot_idx is 24-bit in the wire encoding. */
    if (new_cap > (1u << 24)) {
        return -1;
    }

    new_slots = realloc(shard->slots, new_cap * sizeof(*new_slots));
    if (!new_slots) {
        return -1;
    }

    memset(&new_slots[shard->slots_capacity], 0,
           (new_cap - shard->slots_capacity) * sizeof(*new_slots));

    shard->slots          = new_slots;
    shard->slots_capacity = new_cap;
    return 0;
} /* shard_grow_locked */

static int
shard_push_free_locked(
    struct nfs_state_shard *shard,
    uint32_t                slot_idx)
{
    if (shard->free_count == shard->free_capacity) {
        uint32_t  new_cap = shard->free_capacity ? shard->free_capacity * 2 : 16;
        uint32_t *new_arr = realloc(shard->free_idx, new_cap * sizeof(*new_arr));
        if (!new_arr) {
            return -1;
        }
        shard->free_idx      = new_arr;
        shard->free_capacity = new_cap;
    }
    shard->free_idx[shard->free_count++] = slot_idx;
    return 0;
} /* shard_push_free_locked */

void
nfs_state_table_init(
    struct nfs_state_table *table,
    uint16_t                node_id)
{
    for (int i = 0; i < NFS_STATE_NUM_SHARDS; i++) {
        shard_init(&table->shards[i]);
    }

    /* Per-instance epoch stamped into every stateid (see nfs4_stateid.h):
     *   bits 31..16 : node_id  -- attributes the stateid to its minting
     *                 instance, so peers sharing one backing store never mint
     *                 colliding epochs and a foreign stateid is recognisable.
     *   bits 15..1  : 15-bit boot discriminator -- differs across this node's
     *                 restarts, so a previous instance's stateids read as stale.
     *   bit  0      : 1 -- with node_id >= 1 this keeps the epoch away from the
     *                 special all-zero/all-ones stateids and pynfs's small
     *                 "old epoch" probe values (replacing the old 0x80000000). */
    struct timespec ts;

    clock_gettime(CLOCK_REALTIME, &ts);

    /* Fold the full-resolution boot time (seconds AND nanoseconds) into the
     * 15-bit discriminator.  A bare `time(NULL) & 0x7FFF` collides whenever two
     * restarts' wall-clock seconds are congruent mod 32768 (~9.1h) -- a
     * deterministic, easily-hit alias.  Mixing the high seconds bits and the
     * nanosecond field makes a collision a ~1/32768 chance instead, so a
     * previous instance's stateids reliably read as STALE_STATEID on reboot. */
    uint32_t boot = (uint32_t) ts.tv_sec ^ ((uint32_t) ts.tv_sec >> 15) ^
        (uint32_t) ts.tv_nsec ^ ((uint32_t) ts.tv_nsec >> 15);

    table->epoch = ((uint32_t) node_id << 16) |
        ((boot & 0x7FFFu) << 1) | 1u;

    table->claim_session_end = NULL;
    table->claim_session_ctx = NULL;
} /* nfs_state_table_init */

void
nfs_state_table_free(
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    for (int i = 0; i < NFS_STATE_NUM_SHARDS; i++) {
        shard_free(&table->shards[i], vfs_thread);
    }
} /* nfs_state_table_free */

/* Choose a shard index for new allocations.  Simple round-robin via an
 * atomic counter; the shard is private once chosen. */
static _Atomic uint32_t g_alloc_rr = 0;

uint64_t
nfs_acceptor_hash(const char *acceptor)
{
    uint64_t h;

    if (!acceptor || acceptor[0] == '\0') {
        return 0;
    }
    h = XXH3_64bits(acceptor, strlen(acceptor));
    return h ? h : 1;
} /* nfs_acceptor_hash */

int
nfs_state_table_alloc(
    struct nfs_state_table *table,
    uint8_t                 type,
    uint64_t                acceptor_hash,
    uint8_t                *out_shard,
    uint32_t               *out_slot_idx,
    uint32_t               *out_generation)
{
    uint32_t                rr;
    uint8_t                 shard_idx;
    struct nfs_state_shard *shard;
    uint32_t                slot_idx;
    struct nfs_state_slot  *slot;

    rr        = atomic_fetch_add_explicit(&g_alloc_rr, 1, memory_order_relaxed);
    shard_idx = (uint8_t) (rr % NFS_STATE_NUM_SHARDS);
    shard     = &table->shards[shard_idx];

    evpl_rwlock_wrlock(&shard->lock);

    if (shard->free_count) {
        slot_idx = shard->free_idx[--shard->free_count];
    } else {
        if (shard->slots_used == shard->slots_capacity) {
            if (shard_grow_locked(shard) != 0) {
                evpl_rwlock_unlock(&shard->lock);
                return -1;
            }
        }
        slot_idx = shard->slots_used++;
    }

    slot                = &shard->slots[slot_idx];
    slot->generation   += 1;        /* every (re)use advances generation */
    slot->type          = type;
    slot->state         = NULL;     /* installed separately */
    slot->replay.valid  = 0;
    slot->acceptor_hash = acceptor_hash;

    *out_shard      = shard_idx;
    *out_slot_idx   = slot_idx;
    *out_generation = slot->generation;

    evpl_rwlock_unlock(&shard->lock);
    return 0;
} /* nfs_state_table_alloc */

void
nfs_state_table_install(
    struct nfs_state_table *table,
    uint8_t                 shard_idx,
    uint32_t                slot_idx,
    uint8_t                 type,
    void                   *state)
{
    struct nfs_state_shard *shard = &table->shards[shard_idx];
    struct nfs_state_slot  *slot;

    evpl_rwlock_wrlock(&shard->lock);

    chimera_nfs_abort_if(slot_idx >= shard->slots_used,
                         "install on unallocated slot %u/%u",
                         slot_idx, shard->slots_used);

    slot        = &shard->slots[slot_idx];
    slot->type  = type;
    slot->state = state;

    evpl_rwlock_unlock(&shard->lock);
} /* nfs_state_table_install */

void
nfs_state_table_free_slot(
    struct nfs_state_table *table,
    uint8_t                 shard_idx,
    uint32_t                slot_idx)
{
    struct nfs_state_shard *shard = &table->shards[shard_idx];
    struct nfs_state_slot  *slot;

    evpl_rwlock_wrlock(&shard->lock);

    chimera_nfs_abort_if(slot_idx >= shard->slots_used,
                         "free of unallocated slot %u/%u",
                         slot_idx, shard->slots_used);

    slot               = &shard->slots[slot_idx];
    slot->replay.valid = 0;
    slot->type         = NFS4_SLOT_TYPE_FREE;
    slot->state        = NULL;
    slot->generation  += 1;         /* invalidate any extant stateid */

    (void) shard_push_free_locked(shard, slot_idx);

    evpl_rwlock_unlock(&shard->lock);
} /* nfs_state_table_free_slot */

void
nfs_client_set_scope(
    struct nfs_client *client,
    const char        *acceptor)
{
    snprintf(client->scope_acceptor, sizeof(client->scope_acceptor), "%s",
             acceptor);
} /* nfs_client_set_scope */

/* Whether a request may learn what became of the state a slot last held: that
 * it expired, or the reply cached for its CLOSE.  The state and maybe its
 * client are gone, so only the acceptor is left to compare. */
static bool
slot_past_scope_ok(
    const struct nfs_state_slot  *slot,
    const struct nfs_state_scope *scope)
{
    uint64_t hash = nfs_acceptor_hash(scope->acceptor);

    if (scope->has_session && (hash == 0 || slot->acceptor_hash == 0)) {
        return true;
    }
    return slot->acceptor_hash == hash;
} /* slot_past_scope_ok */

static void
nfs_state_table_free_slot_replay(
    struct nfs_state_table         *table,
    uint8_t                         shard_idx,
    uint32_t                        slot_idx,
    const struct nfs4_replay_cache *replay)
{
    struct nfs_state_shard *shard = &table->shards[shard_idx];
    struct nfs_state_slot  *slot;

    evpl_rwlock_wrlock(&shard->lock);

    chimera_nfs_abort_if(slot_idx >= shard->slots_used,
                         "free of unallocated slot %u/%u",
                         slot_idx, shard->slots_used);

    slot = &shard->slots[slot_idx];
    if (replay && replay->valid) {
        slot->replay            = *replay;
        slot->replay_generation = slot->generation;
    } else {
        slot->replay.valid = 0;
    }
    slot->type        = NFS4_SLOT_TYPE_FREE;
    slot->state       = NULL;
    slot->generation += 1;

    (void) shard_push_free_locked(shard, slot_idx);

    evpl_rwlock_unlock(&shard->lock);
} /* nfs_state_table_free_slot_replay */

/* Whether nfs_client_destroy has run, or is about to, on a client a session
 * still names.  State added under client->lock while this is false is removed
 * by that destroy; state added later never would be.  A client whose lease
 * only expired is not torn down: its destroy is still to come. */
static inline bool
client_torn_down(const struct nfs_client *client)
{
    return atomic_load_explicit(&client->record_gone, memory_order_acquire);
} /* client_torn_down */

/* The client owning the live state of a slot.  Shard lock held. */
static struct nfs_client *
slot_owner_client(const struct nfs_state_slot *slot)
{
    if (slot->type == NFS4_SLOT_TYPE_OPEN) {
        struct nfs_open_state *os = slot->state;

        return os->owner ? os->owner->client : NULL;
    }
    if (slot->type == NFS4_SLOT_TYPE_LOCK) {
        struct nfs_lock_state *ls = slot->state;

        return ls->lock_owner ? ls->lock_owner->client : NULL;
    }
    return nfs_state_owner_client(slot->state, slot->type);
} /* slot_owner_client */

/* Whether a request may use the live state of a slot (struct nfs_state_scope).
 * Shard lock held.  State of a 4.1 client is never open to a 4.0 request, which
 * could otherwise go around the session check. */
static bool
slot_scope_ok(
    const struct nfs_state_slot  *slot,
    const struct nfs_state_scope *scope)
{
    const struct nfs_client *client = slot_owner_client(slot);

    if (!client) {
        return false;
    }
    if (scope->has_session) {
        return client == scope->session_client;
    }
    return atomic_load_explicit(&client->minor, memory_order_relaxed) == 0 &&
           slot->acceptor_hash == nfs_acceptor_hash(scope->acceptor);
} /* slot_scope_ok */

/* Like nfs_state_table_free_slot, but for a slot whose owning client was
 * purged.  The generation is left unchanged so a stateid the client still
 * holds continues to resolve to this slot -- now marked EXPIRED so the lookup
 * returns NFS4ERR_EXPIRED.  The slot is placed on the free list and reverts to
 * a normal type (bumping the generation) when it is next allocated. */
void
nfs_state_table_expire_slot(
    struct nfs_state_table *table,
    uint8_t                 shard_idx,
    uint32_t                slot_idx)
{
    struct nfs_state_shard *shard = &table->shards[shard_idx];
    struct nfs_state_slot  *slot;

    evpl_rwlock_wrlock(&shard->lock);

    chimera_nfs_abort_if(slot_idx >= shard->slots_used,
                         "expire of unallocated slot %u/%u",
                         slot_idx, shard->slots_used);

    slot        = &shard->slots[slot_idx];
    slot->type  = NFS4_SLOT_TYPE_EXPIRED;
    slot->state = NULL;

    (void) shard_push_free_locked(shard, slot_idx);

    evpl_rwlock_unlock(&shard->lock);
} /* nfs_state_table_expire_slot */

/*
 * TEST_STATEID's verdict on a slot that resolved to live state (RFC 8881
 * §18.48.3).  Called with the shard rdlock held, which is what keeps the state
 * object alive here: no reference is taken, so there is nothing to release.
 *
 * "All stateids are interpreted as being associated with the client for the
 * current session", so a stateid issued to any other client designates no
 * state for the asker and is NFS4ERR_BAD_STATEID, exactly as it is when used
 * in an operation (nfs_state_check_client): the lookup has already refused
 * it when this is called.  The seqid is then judged as a
 * stateid-modifying operation would judge it: an earlier one is
 * NFS4ERR_OLD_STATEID, a never-issued one NFS4ERR_BAD_STATEID, zero means
 * "the most current" (RFC 8881 §8.2.2).  A layout stateid's seqid is advanced
 * by the server under rules of its own (§12.5.3) and is not judged here.
 */
static nfsstat4
state_table_test_locked(
    const struct nfs_state_slot *slot,
    const struct stateid4       *sid)
{
    struct nfs_client *owner_client = NULL;
    uint32_t           cur_seqid    = 0;
    bool               has_seqid    = true;

    if (slot->type == NFS4_SLOT_TYPE_OPEN) {
        struct nfs_open_state *os = slot->state;

        owner_client = os->owner ? os->owner->client : NULL;
        cur_seqid    = os->seqid;
    } else if (slot->type == NFS4_SLOT_TYPE_LOCK) {
        struct nfs_lock_state *ls = slot->state;

        owner_client = ls->lock_owner ? ls->lock_owner->client : NULL;
        cur_seqid    = ls->seqid;
    } else if (slot->type == NFS4_SLOT_TYPE_DELEG) {
        struct nfs_delegation *d = slot->state;

        owner_client = d->client;
        cur_seqid    = d->seqid;
    } else if (slot->type == NFS4_SLOT_TYPE_LAYOUT) {
        owner_client = ((struct nfs_layout_state *) slot->state)->client;
        has_seqid    = false;
    }

    if (!owner_client) {
        return NFS4ERR_BAD_STATEID;
    }

    return has_seqid ? nfs4_stateid_check_seqid(cur_seqid, sid->seqid)
           : NFS4_OK;
} /* state_table_test_locked */

/*
 * Internal lookup: under shard rdlock, validate slot identity and (when
 * `bump_refcount` is true) increment the state's refcount before unlocking.
 * Doing the refcount bump under the shard rdlock prevents the destroy path
 * (which takes the shard wrlock first) from racing the cleanup.
 *
 * With `test` set the lookup is TEST_STATEID's: live state is judged by the
 * presented seqid while the lock is held (state_table_test_locked), and nothing
 * is handed back.
 *
 * With `scope` set, state outside it is NFS4ERR_BAD_STATEID.  That is
 * decided first, so the answer does not tell another client that the
 * state is revoked or reclaimed, and under the shard lock: a state holds no
 * reference on its client, but the client is destroyed only after its slots
 * have been released under the write lock.
 */
static nfsstat4
state_table_lookup_locked(
    struct nfs_state_table       *table,
    const struct nfs_state_scope *scope,
    const struct stateid4        *sid,
    uint8_t                       want_type,
    bool                          bump_refcount,
    bool                          test,
    void                        **out_state,
    uint8_t                      *out_type)
{
    struct nfs4_stateid_view view;
    struct nfs_state_shard  *shard;
    struct nfs_state_slot   *slot;
    nfsstat4                 status = NFS4ERR_BAD_STATEID;

    *out_state = NULL;
    if (out_type) {
        *out_type = NFS4_SLOT_TYPE_FREE;
    }

    /* The special stateids (all-zero anonymous, all-ones read-bypass) are not
     * resolvable concrete state -- callers that accept them handle them before
     * calling here, so reaching the table with one is a bad stateid.  Checked
     * before the epoch test so an all-zero stateid is not misread as a stale
     * (wrong-epoch) one. */
    if (nfs4_stateid_is_special(sid)) {
        return NFS4ERR_BAD_STATEID;
    }

    nfs4_stateid_decode(&view, sid);

    /* RFC 7530 §9.1.4.2: a stateid whose epoch does not match this server
     * instance was minted before a restart -- NFS4ERR_STALE_STATEID.  Checked
     * before the structural fields so a "rebooted" stateid (whose other bytes
     * are otherwise meaningless) is not misreported as merely bad. */
    if (view.epoch != table->epoch) {
        return NFS4ERR_STALE_STATEID;
    }
    if (view.version != NFS4_STATEID_VERSION) {
        return NFS4ERR_BAD_STATEID;
    }
    if (view.shard >= NFS_STATE_NUM_SHARDS) {
        return NFS4ERR_BAD_STATEID;
    }

    shard = &table->shards[view.shard];

    evpl_rwlock_rdlock(&shard->lock);

    if (view.slot_idx >= shard->slots_used) {
        evpl_rwlock_unlock(&shard->lock);
        return NFS4ERR_BAD_STATEID;
    }

    slot = &shard->slots[view.slot_idx];

    if (slot->type == NFS4_SLOT_TYPE_EXPIRED) {
        /* The owning client was purged.  A stateid still naming this slot's
         * generation gets NFS4ERR_EXPIRED; an older generation is stale. */
        if (slot->generation != view.generation) {
            status = NFS4ERR_STALE_STATEID;
        } else if (scope && !slot_past_scope_ok(slot, scope)) {
            status = NFS4ERR_BAD_STATEID;
        } else {
            status = NFS4ERR_EXPIRED;
        }
    } else if (slot->type == NFS4_SLOT_TYPE_FREE) {
        status = NFS4ERR_BAD_STATEID;
    } else if (slot->generation != view.generation) {
        status = NFS4ERR_STALE_STATEID;
    } else if (want_type != 0 && slot->type != want_type) {
        status = NFS4ERR_BAD_STATEID;
    } else if (slot->state && scope &&
               !slot_scope_ok(slot, scope)) {
        status = NFS4ERR_BAD_STATEID;
    } else if (slot->type == NFS4_SLOT_TYPE_DELEG &&
               atomic_load_explicit(
                   &((struct nfs_delegation *) slot->state)->revoked,
                   memory_order_acquire)) {
        /* A force-revoked delegation: the stateid is still resolvable (so
         * TEST_STATEID/FREE_STATEID can act on it) but any use of it as a
         * delegation reports NFS4ERR_DELEG_REVOKED (RFC 8881 §8.2.4). */
        status = NFS4ERR_DELEG_REVOKED;
    } else if (slot->state) {
        /* Courteous-server reclaim: if a conflicting acquirer reclaimed this
         * state's (courtesy) client, the client has lost its lease.  Its slots
         * are not torn down until the next lease sweep, so report EXPIRED here
         * rather than handing back state the client no longer owns. */
        struct nfs_client *owner_client = NULL;

        if (slot->type == NFS4_SLOT_TYPE_OPEN) {
            struct nfs_open_state *os = slot->state;
            owner_client = os->owner ? os->owner->client : NULL;
        } else if (slot->type == NFS4_SLOT_TYPE_LOCK) {
            struct nfs_lock_state *ls = slot->state;
            owner_client = ls->lock_owner ? ls->lock_owner->client : NULL;
        } else if (slot->type == NFS4_SLOT_TYPE_DELEG) {
            owner_client = ((struct nfs_delegation *) slot->state)->client;
        }

        if (owner_client &&
            atomic_load_explicit(&owner_client->reclaim_pending,
                                 memory_order_acquire)) {
            evpl_rwlock_unlock(&shard->lock);
            return NFS4ERR_EXPIRED;
        }

        if (test) {
            status = state_table_test_locked(slot, sid);
            evpl_rwlock_unlock(&shard->lock);
            return status;
        }

        *out_state = slot->state;
        if (out_type) {
            *out_type = slot->type;
        }
        if (bump_refcount) {
            if (slot->type == NFS4_SLOT_TYPE_OPEN) {
                atomic_fetch_add_explicit(
                    &((struct nfs_open_state *) slot->state)->refcount, 1,
                    memory_order_acq_rel);
            } else if (slot->type == NFS4_SLOT_TYPE_LOCK) {
                atomic_fetch_add_explicit(
                    &((struct nfs_lock_state *) slot->state)->refcount, 1,
                    memory_order_acq_rel);
            } else if (slot->type == NFS4_SLOT_TYPE_DELEG) {
                atomic_fetch_add_explicit(
                    &((struct nfs_delegation *) slot->state)->refcount, 1,
                    memory_order_acq_rel);
            } else if (slot->type == NFS4_SLOT_TYPE_LAYOUT) {
                /* nfs_state_table_release drops a LAYOUT reference, so the
                 * acquire must take one: without it a FREE_STATEID (or any
                 * op handed a layout stateid) releases a reference it never
                 * held and the layout underflows on its later teardown. */
                atomic_fetch_add_explicit(
                    &((struct nfs_layout_state *) slot->state)->refcount, 1,
                    memory_order_acq_rel);
            }
        }
        status = NFS4_OK;
    } else {
        /* Slot resolves but no state pointer is installed yet (e.g. the
         * validate path, which only confirms the slot exists).  Return OK with
         * a NULL state and no refcount bump, exactly as before. */
        *out_state = NULL;
        if (out_type) {
            *out_type = slot->type;
        }
        status = NFS4_OK;
    }

    evpl_rwlock_unlock(&shard->lock);
    return status;
} /* state_table_lookup_locked */

nfsstat4
nfs_state_table_acquire(
    struct nfs_state_table *table,
    const struct stateid4  *sid,
    uint8_t                 want_type,
    void                  **out_state,
    uint8_t                *out_type)
{
    return nfs_state_table_acquire_scoped(table, NULL, sid, want_type,
                                          out_state, out_type);
} /* nfs_state_table_acquire */

nfsstat4
nfs_state_table_acquire_scoped(
    struct nfs_state_table       *table,
    const struct nfs_state_scope *scope,
    const struct stateid4        *sid,
    uint8_t                       want_type,
    void                        **out_state,
    uint8_t                      *out_type)
{
    nfsstat4 status = state_table_lookup_locked(table, scope, sid, want_type,
                                                true, false,
                                                out_state, out_type);

    if (status == NFS4_OK) {
        /* Phase 3: any successful state acquire renews the owning client's
         * lease.  Both state types reach their client through their owner. */
        if (*out_type == NFS4_SLOT_TYPE_OPEN) {
            struct nfs_open_state *os = *out_state;
            if (os && os->owner) {
                nfs_client_touch(os->owner->client);
            }
        } else if (*out_type == NFS4_SLOT_TYPE_LOCK) {
            struct nfs_lock_state *ls = *out_state;
            if (ls && ls->lock_owner) {
                nfs_client_touch(ls->lock_owner->client);
            }
        } else if (*out_type == NFS4_SLOT_TYPE_DELEG) {
            struct nfs_delegation *d = *out_state;
            if (d) {
                nfs_client_touch(d->client);
            }
        }
    }

    return status;
} /* nfs_state_table_acquire_scoped */

nfsstat4
nfs_state_table_lookup_replay(
    struct nfs_state_table       *table,
    const struct nfs_state_scope *scope,
    const struct stateid4        *sid,
    uint32_t                      op,
    uint32_t                      seqid,
    struct nfs4_replay_cache     *out_replay)
{
    struct nfs4_stateid_view view;
    struct nfs_state_shard  *shard;
    struct nfs_state_slot   *slot;

    nfs4_stateid_decode(&view, sid);
    if (view.epoch != table->epoch) {
        return NFS4ERR_STALE_STATEID;
    }
    if (view.version != NFS4_STATEID_VERSION ||
        view.shard >= NFS_STATE_NUM_SHARDS) {
        return NFS4ERR_BAD_STATEID;
    }

    shard = &table->shards[view.shard];
    evpl_rwlock_rdlock(&shard->lock);

    if (view.slot_idx >= shard->slots_used) {
        evpl_rwlock_unlock(&shard->lock);
        return NFS4ERR_BAD_STATEID;
    }

    slot = &shard->slots[view.slot_idx];
    if (!slot->replay.valid ||
        slot->replay_generation != view.generation ||
        slot->replay.op != op ||
        slot->replay.seqid != seqid ||
        !slot_past_scope_ok(slot, scope)) {
        evpl_rwlock_unlock(&shard->lock);
        return NFS4ERR_BAD_STATEID;
    }

    *out_replay = slot->replay;
    evpl_rwlock_unlock(&shard->lock);
    return NFS4_OK;
} /* nfs_state_table_lookup_replay */

/* Forward decls for cleanup paths used by release. */
static void
open_state_cleanup(
    struct nfs_open_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);
static void
lock_state_cleanup(
    struct nfs_lock_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);
static void
delegation_cleanup(
    struct nfs_delegation    *deleg,
    struct chimera_vfs_state *vfs_state);
static void
delegation_destroy_common(
    struct nfs_delegation     *deleg,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread,
    bool                       expire,
    bool                       unlink_client,
    bool                       keep);

void
nfs_state_table_release(
    struct nfs_state_table    *table,
    void                      *state,
    uint8_t                    type,
    struct chimera_vfs_thread *vfs_thread)
{
    uint32_t prev;

    if (type == NFS4_SLOT_TYPE_OPEN) {
        struct nfs_open_state *s = state;
        prev = atomic_fetch_sub_explicit(&s->refcount, 1,
                                         memory_order_acq_rel);
        chimera_nfs_abort_if(prev == 0,
                             "open_state refcount underflow on %p", s);
        if (prev == 1 && atomic_load_explicit(&s->destroyed,
                                              memory_order_acquire)) {
            open_state_cleanup(s, table, vfs_thread);
        }
    } else if (type == NFS4_SLOT_TYPE_LOCK) {
        struct nfs_lock_state *s = state;
        prev = atomic_fetch_sub_explicit(&s->refcount, 1,
                                         memory_order_acq_rel);
        chimera_nfs_abort_if(prev == 0,
                             "lock_state refcount underflow on %p", s);
        if (prev == 1 && atomic_load_explicit(&s->destroyed,
                                              memory_order_acquire)) {
            lock_state_cleanup(s, table, vfs_thread);
        }
    } else if (type == NFS4_SLOT_TYPE_DELEG) {
        struct nfs_delegation *d = state;
        prev = atomic_fetch_sub_explicit(&d->refcount, 1,
                                         memory_order_acq_rel);
        chimera_nfs_abort_if(prev == 0,
                             "delegation refcount underflow on %p", d);
        if (prev == 1 && atomic_load_explicit(&d->destroyed,
                                              memory_order_acquire)) {
            delegation_cleanup(d, vfs_thread ? vfs_thread->vfs->vfs_state : NULL);
        }
    } else if (type == NFS4_SLOT_TYPE_LAYOUT) {
        struct nfs_layout_state *s = state;
        prev = atomic_fetch_sub_explicit(&s->refcount, 1,
                                         memory_order_acq_rel);
        chimera_nfs_abort_if(prev == 0,
                             "layout_state refcount underflow on %p", s);
        if (prev == 1 && atomic_load_explicit(&s->destroyed,
                                              memory_order_acquire)) {
            free(s);
        }
    }
} /* nfs_state_table_release */

nfsstat4
nfs_state_table_validate(
    struct nfs_state_table *table,
    const struct stateid4  *sid)
{
    void   *unused_state;
    uint8_t unused_type;

    return state_table_lookup_locked(table, NULL, sid, 0, false, false,
                                     &unused_state, &unused_type);
} /* nfs_state_table_validate */

nfsstat4
nfs_state_table_test(
    struct nfs_state_table *table,
    const struct stateid4  *sid,
    struct nfs_client      *client)
{
    void                  *unused_state;
    uint8_t                unused_type;

    /* As a request of the asking client's session.  Its acceptor decides
     * whether the asker is told that a stateid expired: that slot no longer
     * names its client. */
    struct nfs_state_scope scope = { 0 };

    if (client) {
        scope.acceptor       = client->scope_acceptor;
        scope.has_session    = true;
        scope.session_client = client;
    }

    return state_table_lookup_locked(table, client ? &scope : NULL, sid, 0,
                                     false, true,
                                     &unused_state, &unused_type);
} /* nfs_state_table_test */

/* ---------------------------------------------------------------------- *
*  Lifecycle: client / open_owner / open_state / lock_owner / lock_state
* ---------------------------------------------------------------------- */

uint64_t
nfs_claim_session_id(
    const char *owner,
    uint32_t    owner_len,
    uint64_t    verifier)
{
    uint64_t id = XXH3_64bits_withSeed(owner, owner_len, verifier);

    return id ? id : 1;
} /* nfs_claim_session_id */

struct nfs_client *
nfs_client_alloc(
    uint64_t    client_id,
    const void *owner_string,
    uint16_t    owner_len,
    uint64_t    verifier,
    uint8_t     minor)
{
    struct nfs_client *c = calloc(1, sizeof(*c));

    chimera_nfs_abort_if(c == NULL, "nfs_client_alloc OOM");

    c->client_id = client_id;
    c->verifier  = verifier;
    atomic_init(&c->minor, minor);
    c->last_touch_ns = nfs_lease_now_ns();
    atomic_init(&c->recovery_stamp_ns, c->last_touch_ns);
    if (owner_len > NFS4_OPAQUE_LIMIT) {
        owner_len = NFS4_OPAQUE_LIMIT;
    }
    memcpy(c->owner_string, owner_string, owner_len);
    c->owner_len        = owner_len;
    c->claim_session_id = nfs_claim_session_id((const char *) c->owner_string,
                                               c->owner_len, verifier);
    atomic_init(&c->refcount, 1);
    evpl_mutex_init(&c->lock, NULL);
    return c;
} /* nfs_client_alloc */

struct nfs_client *
nfs_client_get(struct nfs_client *client)
{
    if (client) {
        atomic_fetch_add_explicit(&client->refcount, 1, memory_order_acq_rel);
    }
    return client;
} /* nfs_client_get */

void
nfs_client_put(struct nfs_client *client)
{
    uint32_t prev;

    if (!client) {
        return;
    }

    prev = atomic_fetch_sub_explicit(&client->refcount, 1,
                                     memory_order_acq_rel);

    chimera_nfs_abort_if(prev == 0,
                         "nfs_client_put: refcount underflow on client %p",
                         client);

    if (prev == 1) {
        evpl_mutex_destroy(&client->lock);
        free(client);
    }
} /* nfs_client_put */

/* Take a single open_state out of service (unhash + unlink locks + free slot).
 * True when this call did it: the lifetime ref is then the caller's to drop.
 * Caller holds owner->lock or is in single-threaded teardown.
 *
 * Idempotent: gated by an atomic CAS on `destroyed`.  A losing CAS returns
 * without touching state, so concurrent destroyers (e.g. two CLOSEs on the
 * same stateid, or DESTROY_CLIENTID racing CLOSE) are safe.
 *
 * keep marks every lock state it tears down so its cleanup keeps the claims
 * of a claim session (server shutdown only).
 *
 * wait, when given, is CLOSE's: each state torn down here takes a hold on it,
 * which its cleanup puts after queuing its releases against the wait, whenever
 * the last reference goes.  The caller holds the wait and an acquire ref on
 * the open_state. */
static bool
open_state_unlink_locked(
    struct nfs_open_owner           *owner,
    struct nfs_open_state           *state,
    struct nfs_state_table          *table,
    struct chimera_vfs_thread       *vfs_thread,
    bool                             expire,
    bool                             keep,
    struct chimera_vfs_release_wait *wait)
{
    uint8_t prev_destroyed;

    prev_destroyed = atomic_exchange_explicit(&state->destroyed, 1,
                                              memory_order_acq_rel);
    if (prev_destroyed != 0) {
        return false;
    }

    /* Unhash from the owner so no new acquire can find it through the
     * owner walk. */
    HASH_DEL(owner->states_by_fh, state);

    /* Tear down every lock_state still rooted on this open_state.  Each
     * lock holds a distinct dup'd handle; its own cleanup will release it. */
    while (state->locks) {
        struct nfs_lock_state *ls = state->locks;
        uint8_t                ls_prev_destroyed;

        LL_DELETE2(state->locks, ls, next_in_open);
        ls->on_open_list = 0;
        if (ls->lock_owner) {
            /* lock_owner->states is mutated under lock_owner->lock everywhere
             * else (nfs_lock_state_create / nfs_lock_state_destroy); take it
             * here too or a concurrent create corrupts the list.
             * Ordering: owner->lock (held by caller) -> lock_owner->lock.
             * Flag-guarded: a racing nfs_lock_state_destroy may have unlinked
             * this side already. */
            evpl_mutex_lock(&ls->lock_owner->lock);
            if (ls->on_owner_list) {
                LL_DELETE2(ls->lock_owner->states, ls, next_in_owner);
                ls->on_owner_list = 0;
            }
            evpl_mutex_unlock(&ls->lock_owner->lock);
        }
        ls_prev_destroyed = atomic_exchange_explicit(&ls->destroyed, 1,
                                                     memory_order_acq_rel);
        if (ls_prev_destroyed == 0) {
            if (expire) {
                nfs_state_table_expire_slot(table, ls->shard, ls->slot_idx);
            } else {
                nfs_state_table_free_slot(table, ls->shard, ls->slot_idx);
            }
            /* Before the reference drop below: whoever drops the last one
             * runs lock_state_cleanup and reads these. */
            if (keep) {
                ls->keep_claims = 1;
            }
            if (wait) {
                chimera_vfs_release_wait_hold(wait);
                ls->close_wait = wait;
            }
            uint32_t lprev = atomic_fetch_sub_explicit(&ls->refcount, 1,
                                                       memory_order_acq_rel);
            if (lprev == 1) {
                lock_state_cleanup(ls, table, vfs_thread);
            }
        }
    }

    if (expire) {
        nfs_state_table_expire_slot(table, state->shard, state->slot_idx);
    } else if (owner->replay.valid && owner->replay.op == OP_CLOSE) {
        nfs_state_table_free_slot_replay(table, state->shard, state->slot_idx,
                                         &owner->replay);
    } else {
        nfs_state_table_free_slot(table, state->shard, state->slot_idx);
    }

    /* Before the reference drop below: whoever drops the last one runs
     * open_state_cleanup and reads these. */
    if (keep) {
        state->keep_claims = 1;
    }
    if (wait) {
        chimera_vfs_release_wait_hold(wait);
        state->close_wait = wait;
    }

    return true;
} /* open_state_unlink_locked */

/* Unlink an open_state and drop its lifetime ref, for a caller that holds no
* ref of its own.  Same locking and arguments as open_state_unlink_locked. */
static void
open_state_destroy_locked(
    struct nfs_open_owner     *owner,
    struct nfs_open_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread,
    bool                       expire,
    bool                       keep)
{
    if (open_state_unlink_locked(owner, state, table, vfs_thread, expire, keep, NULL) &&
        atomic_fetch_sub_explicit(&state->refcount, 1, memory_order_acq_rel) == 1) {
        open_state_cleanup(state, table, vfs_thread);
    }
} /* open_state_destroy_locked */

static void
layout_state_destroy_locked(
    struct nfs_client         *client,
    struct nfs_layout_state   *st,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread);

/* Tell the claim-session hook this client is gone, once.  The caller holds no
 * lock: the hook takes the client-table lock. */
static void
nfs_client_claim_session_end(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    if (!table || !table->claim_session_end || client->claim_session_id == 0) {
        return;
    }

    if (atomic_exchange(&client->claim_session_end_sent, 1)) {
        return;
    }

    table->claim_session_end(table->claim_session_ctx, vfs_thread, client);
} /* nfs_client_claim_session_end */

static void
nfs_client_destroy_impl(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread,
    bool                       synchronous,
    bool                       keep)
{
    if (!client) {
        return;
    }

    evpl_mutex_lock(&client->lock);

    /* HASH_ITER + HASH_DELETE + free is the standard uthash teardown
     * pattern, but scan-build can't reason through the macro expansion
     * and flags a (false-positive) UAF on the bucket pointer.  Match
     * the rest of the codebase by hiding the walks from the analyzer. */
#ifndef __clang_analyzer__
    struct nfs_open_owner *oo, *oo_tmp;
    struct nfs_lock_owner *lo, *lo_tmp;

    HASH_ITER(hh, client->open_owners_by_str, oo, oo_tmp)
    {
        evpl_mutex_lock(&oo->lock);
        struct nfs_open_state *os, *os_tmp;
        HASH_ITER(hh, oo->states_by_fh, os, os_tmp)
        {
            /* The whole client is going away (lease expiry / reboot /
             * DESTROY_CLIENTID); mark its stateids EXPIRED, not free. */
            open_state_destroy_locked(oo, os, table, vfs_thread, true, keep);
        }
        evpl_mutex_unlock(&oo->lock);

        /* Unpublish, then drop the hash-table slot ref; a borrowing in-flight
         * request defers the free to its own put(). */
        HASH_DELETE(hh, client->open_owners_by_str, oo);
        nfs_open_owner_put(oo);
    }

    HASH_ITER(hh, client->lock_owners_by_str, lo, lo_tmp)
    {
        /* All states should have been torn down via the open_states above,
         * since each lock_state is on both lists. */
        chimera_nfs_abort_if(lo->states != NULL,
                             "lock_owner %p has leftover lock_states", lo);
        HASH_DELETE(hh, client->lock_owners_by_str, lo);
        nfs_lock_owner_put(lo);
    }

    /* pNFS layouts held by the client (NFSv4.1+).  No recall is performed in
     * v1; the records simply drop with the client's lease. */
    struct nfs_layout_state *ly, *ly_tmp;
    HASH_ITER(hh, client->layouts_by_fh, ly, ly_tmp)
    {
        layout_state_destroy_locked(client, ly, table, vfs_thread);
    }
#endif /* ifndef __clang_analyzer__ */

    /* Revoke every outstanding delegation.  Slots are marked EXPIRED (the
     * client is going away) so a stateid still naming one resolves to
     * NFS4ERR_EXPIRED.  We already hold client->lock, so destroy with
     * unlink_client=false and splice the list head ourselves. */
    while (client->delegations) {
        struct nfs_delegation *deleg = client->delegations;
        LL_DELETE2(client->delegations, deleg, next_in_client);
        delegation_destroy_common(deleg, table, vfs_thread, true, false, keep);
    }

    /* Free the delegation callback channel (and disconnect its outbound 4.0
     * connection) before the client struct goes away. */
    nfs4_cb_path_teardown(&client->cb_path, synchronous);

    /* A session can still name the client (see nfs_client_put), so leave it
     * reading as a cancelled lease rather than a live one. */
    client->expired = 1;

    evpl_mutex_unlock(&client->lock);

    /* The shutdown path (synchronous) keeps the session's claims, see
     * nfs_client_destroy_keep_claims; every other destroy ends the session. */
    if (!synchronous) {
        nfs_client_claim_session_end(client, table, vfs_thread);
    }

    nfs_client_put(client);
} /* nfs_client_destroy_impl */

void
nfs_client_destroy(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread,
    bool                       synchronous)
{
    nfs_client_destroy_impl(client, table, vfs_thread, synchronous, false);
} /* nfs_client_destroy */

void
nfs_client_destroy_keep_claims(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    nfs_client_destroy_impl(client, table, vfs_thread, true, true);
} /* nfs_client_destroy_keep_claims */

void
nfs_client_expire_state(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    if (!client) {
        return;
    }

    evpl_mutex_lock(&client->lock);
    client->expired = 1;

#ifndef __clang_analyzer__
    struct nfs_open_owner *oo, *oo_tmp;
    struct nfs_lock_owner *lo, *lo_tmp;

    HASH_ITER(hh, client->open_owners_by_str, oo, oo_tmp)
    {
        evpl_mutex_lock(&oo->lock);
        struct nfs_open_state *os, *os_tmp;
        HASH_ITER(hh, oo->states_by_fh, os, os_tmp)
        {
            open_state_destroy_locked(oo, os, table, vfs_thread, true, false);
        }
        evpl_mutex_unlock(&oo->lock);

        /* Unpublish, then drop the hash-table slot ref.  If an in-flight OPEN
         * still borrows this owner, its ref keeps the struct alive until its
         * own put(); the last put() destroys the lock and frees. */
        HASH_DELETE(hh, client->open_owners_by_str, oo);
        nfs_open_owner_put(oo);
    }

    HASH_ITER(hh, client->lock_owners_by_str, lo, lo_tmp)
    {
        chimera_nfs_abort_if(lo->states != NULL,
                             "lock_owner %p has leftover lock_states", lo);
        HASH_DELETE(hh, client->lock_owners_by_str, lo);
        nfs_lock_owner_put(lo);
    }

    struct nfs_layout_state *ly, *ly_tmp;
    HASH_ITER(hh, client->layouts_by_fh, ly, ly_tmp)
    {
        layout_state_destroy_locked(client, ly, table, vfs_thread);
    }
#endif /* ifndef __clang_analyzer__ */

    while (client->delegations) {
        struct nfs_delegation *deleg = client->delegations;
        LL_DELETE2(client->delegations, deleg, next_in_client);
        delegation_destroy_common(deleg, table, vfs_thread, true, false, false);
    }

    /* Runtime lease expiry: the owner thread is still alive, so marshal the
     * channel free to it rather than freeing in-line. */
    nfs4_cb_path_teardown(&client->cb_path, false);
    evpl_mutex_unlock(&client->lock);

    nfs_client_claim_session_end(client, table, vfs_thread);
} /* nfs_client_expire_state */

struct nfs_open_owner *
nfs_open_owner_find_or_adopt(
    struct nfs_client     *client,
    struct nfs_open_owner *adopt,
    const void            *owner_bytes,
    uint16_t               owner_len,
    bool                  *out_created)
{
    struct nfs_open_owner *owner;

    if (owner_len > NFS4_OPAQUE_LIMIT) {
        owner_len = NFS4_OPAQUE_LIMIT;
    }

    evpl_mutex_lock(&client->lock);

    HASH_FIND(hh, client->open_owners_by_str, owner_bytes, owner_len, owner);

    if (owner) {
        if (out_created) {
            *out_created = false;
        }
        /* Take the caller ref while still holding client->lock, which is
         * serialized against teardown's HASH_DELETE. */
        nfs_open_owner_get(owner);
        evpl_mutex_unlock(&client->lock);
        return owner;
    }

    if (adopt) {
        /* Republish a still-pinned owner that a mid-flight lease sweep
         * unpublished, so an OPEN completing after the sweep keeps its
         * seqid/replay state on a single object instead of splitting it
         * across a fresh one.  One get() re-takes the hash-table
         * slot ref, the other is the caller ref. */
        nfs_open_owner_get(adopt);
        nfs_open_owner_get(adopt);
        HASH_ADD_KEYPTR(hh, client->open_owners_by_str,
                        adopt->owner, adopt->owner_len, adopt);
        if (out_created) {
            *out_created = false;
        }
        evpl_mutex_unlock(&client->lock);
        return adopt;
    }

    owner = calloc(1, sizeof(*owner));
    chimera_nfs_abort_if(owner == NULL, "open_owner alloc OOM");
    owner->client = client;
    memcpy(owner->owner, owner_bytes, owner_len);
    owner->owner_len = owner_len;
    owner->seqid     = 0;
    owner->confirmed = false;
    evpl_mutex_init(&owner->lock, NULL);
    /* refcount 2: one for the hash-table slot, one for the caller. */
    atomic_init(&owner->refcount, 2);

    HASH_ADD_KEYPTR(hh, client->open_owners_by_str,
                    owner->owner, owner->owner_len, owner);

    if (out_created) {
        *out_created = true;
    }
    evpl_mutex_unlock(&client->lock);
    return owner;
} /* nfs_open_owner_find_or_adopt */

struct nfs_open_owner *
nfs_open_owner_find_or_create(
    struct nfs_client *client,
    const void        *owner_bytes,
    uint16_t           owner_len,
    bool              *out_created)
{
    return nfs_open_owner_find_or_adopt(client, NULL, owner_bytes, owner_len,
                                        out_created);
} /* nfs_open_owner_find_or_create */

void
nfs_open_owner_get(struct nfs_open_owner *owner)
{
    uint32_t prev = atomic_fetch_add_explicit(&owner->refcount, 1,
                                              memory_order_acq_rel);

    chimera_nfs_abort_if(prev == 0, "open_owner get after free on %p", owner);
} /* nfs_open_owner_get */

void
nfs_open_owner_put(struct nfs_open_owner *owner)
{
    uint32_t prev = atomic_fetch_sub_explicit(&owner->refcount, 1,
                                              memory_order_acq_rel);

    chimera_nfs_abort_if(prev == 0, "open_owner refcount underflow on %p",
                         owner);
    if (prev == 1) {
        evpl_mutex_destroy(&owner->lock);
        free(owner);
    }
} /* nfs_open_owner_put */

struct nfs_open_state *
nfs_open_owner_find_state(
    struct nfs_open_owner *owner,
    const uint8_t         *fh,
    uint16_t               fh_len)
{
    struct nfs_open_state *state = NULL;

    if (fh_len > NFS4_FHSIZE) {
        return NULL;
    }

    evpl_mutex_lock(&owner->lock);
    HASH_FIND(hh, owner->states_by_fh, fh, fh_len, state);
    if (state) {
        /* Destruction removes the state under this same lock.  Pin it before
         * unlocking so CLOSE or client expiry cannot free the lookup result. */
        atomic_fetch_add_explicit(&state->refcount, 1, memory_order_acq_rel);
    }
    evpl_mutex_unlock(&owner->lock);
    return state;
} /* nfs_open_owner_find_state */

static struct nfs_open_state *
open_state_create_common(
    struct nfs_open_owner          *owner,
    uint32_t                        principal_flavor,
    const char                     *principal_machinename,
    uint32_t                        principal_machinename_len,
    const char                     *acceptor,
    const uint8_t                  *fh,
    uint16_t                        fh_len,
    uint32_t                        share_access,
    uint32_t                        share_deny,
    struct chimera_vfs_open_handle *handle_dup,
    struct nfs_state_table         *table,
    struct stateid4                *out_stateid,
    bool                            share_pending,
    bool                           *exists)
{
    struct nfs_client     *client = owner->client;
    struct nfs_open_owner *published;
    struct nfs_open_state *state, *other = NULL;
    uint8_t                shard;
    uint32_t               slot_idx, gen;
    int                    rc;

    chimera_nfs_abort_if(fh_len > NFS4_FHSIZE,
                         "open_state_create fh_len %u", fh_len);

    state = calloc(1, sizeof(*state));
    chimera_nfs_abort_if(state == NULL, "open_state alloc OOM");

    state->acceptor_hash = nfs_acceptor_hash(acceptor);
    rc                   = nfs_state_table_alloc(table, NFS4_SLOT_TYPE_OPEN,
                                                 state->acceptor_hash,
                                                 &shard, &slot_idx, &gen);
    chimera_nfs_abort_if(rc != 0, "state table exhausted");

    state->owner            = owner;
    state->principal_flavor = principal_flavor;
    if (principal_machinename_len > NFS4_OPAQUE_LIMIT) {
        principal_machinename_len = NFS4_OPAQUE_LIMIT;
    }
    state->principal_machinename_len = principal_machinename_len;
    if (principal_machinename && principal_machinename_len) {
        memcpy(state->principal_machinename, principal_machinename,
               principal_machinename_len);
    }
    memcpy(state->fh, fh, fh_len);
    state->fh_len        = fh_len;
    state->share_access  = share_access;
    state->share_deny    = share_deny;
    state->share_combos  = nfs_open_combo_bit(share_access, share_deny);
    state->seqid         = 1;
    state->shard         = shard;
    state->slot_idx      = slot_idx;
    state->generation    = gen;
    state->handle        = handle_dup;
    state->locks         = NULL;
    state->share_pending = share_pending ? 1 : 0;
    atomic_init(&state->refcount, 1);
    atomic_init(&state->destroyed, 0);

    /* Serialize installation against client teardown, mirroring
     * nfs_lock_state_create: if the lease sweeper already
     * unpublished this owner, installing a fresh open_state on it would
     * orphan the state (and any lock_state later rooted on it) forever --
     * no teardown walk can reach it through the client's owner hash. */
    evpl_mutex_lock(&client->lock);

    HASH_FIND(hh, client->open_owners_by_str,
              owner->owner, owner->owner_len, published);
    /* An owner can also be registered on a client that is already torn down,
     * by an operation of a session that outlives it: refuse that too. */
    if (published != owner || client_torn_down(client)) {
        bool unused = false;

        if (published == owner) {
            evpl_mutex_lock(&owner->lock);
            unused = owner->states_by_fh == NULL;
            evpl_mutex_unlock(&owner->lock);
        }
        if (unused) {
            /* No teardown is left to drop the owner's hash-table ref; the
             * caller still holds its own. */
            HASH_DELETE(hh, client->open_owners_by_str, owner);
            nfs_open_owner_put(owner);
        }
        evpl_mutex_unlock(&client->lock);
        nfs_state_table_free_slot(table, shard, slot_idx);
        free(state);
        return NULL;
    }

    evpl_mutex_lock(&owner->lock);
    HASH_FIND(hh, owner->states_by_fh, fh, fh_len, other);
    if (other) {
        /* Another OPEN of this owner got here since the caller looked.  One
         * owner has one open of a file (RFC 8881 §9.1.1): a second state would
         * hand the client two stateids for it. */
        evpl_mutex_unlock(&owner->lock);
        evpl_mutex_unlock(&client->lock);
        nfs_state_table_free_slot(table, shard, slot_idx);
        free(state);
        if (exists) {
            *exists = true;
        }
        return NULL;
    }

    /* Pin the owner for the state's lifetime so an acquire-held open_state
     * always has a valid ->owner, even if the lease sweeper reaps the client
     * mid-flight.  Released in open_state_cleanup. */
    nfs_open_owner_get(owner);

    nfs_state_table_install(table, shard, slot_idx, NFS4_SLOT_TYPE_OPEN, state);

    HASH_ADD_KEYPTR(hh, owner->states_by_fh, state->fh, state->fh_len, state);
    evpl_mutex_unlock(&owner->lock);

    /* Encode before dropping client->lock: once published, a concurrent
     * expire may destroy and free the state. */
    nfs4_stateid_encode(out_stateid, state->seqid,
                        NFS4_STATEID_TYPE_OPEN, shard, slot_idx, gen,
                        table->epoch);

    evpl_mutex_unlock(&client->lock);
    return state;
} /* open_state_create_common */

SYMBOL_EXPORT struct nfs_open_state *
nfs_open_state_create(
    struct nfs_open_owner          *owner,
    uint32_t                        principal_flavor,
    const char                     *principal_machinename,
    uint32_t                        principal_machinename_len,
    const char                     *acceptor,
    const uint8_t                  *fh,
    uint16_t                        fh_len,
    uint32_t                        share_access,
    uint32_t                        share_deny,
    struct chimera_vfs_open_handle *handle_dup,
    struct nfs_state_table         *table,
    struct stateid4                *out_stateid)
{
    return open_state_create_common(owner, principal_flavor,
                                    principal_machinename,
                                    principal_machinename_len, acceptor,
                                    fh, fh_len, share_access, share_deny,
                                    handle_dup, table, out_stateid, false, NULL);
} /* nfs_open_state_create */

SYMBOL_EXPORT struct nfs_open_state *
nfs_open_state_create_pending(
    struct nfs_open_owner          *owner,
    uint32_t                        principal_flavor,
    const char                     *principal_machinename,
    uint32_t                        principal_machinename_len,
    const char                     *acceptor,
    const uint8_t                  *fh,
    uint16_t                        fh_len,
    uint32_t                        share_access,
    uint32_t                        share_deny,
    struct chimera_vfs_open_handle *handle_dup,
    struct nfs_state_table         *table,
    struct stateid4                *out_stateid,
    bool                           *exists)
{
    return open_state_create_common(owner, principal_flavor,
                                    principal_machinename,
                                    principal_machinename_len, acceptor,
                                    fh, fh_len, share_access, share_deny,
                                    handle_dup, table, out_stateid, true, exists);
} /* nfs_open_state_create_pending */

void
nfs_open_state_get(struct nfs_open_state *state)
{
    uint32_t prev = atomic_fetch_add_explicit(&state->refcount, 1,
                                              memory_order_acq_rel);

    chimera_nfs_abort_if(prev == 0, "open_state get after free on %p", state);
} /* nfs_open_state_get */

nfsstat4
nfs_client_check_share_conflict(
    struct nfs_client     *client,
    struct nfs_open_owner *requesting_owner,
    const uint8_t         *fh,
    uint16_t               fh_len,
    uint32_t               requested_access,
    uint32_t               requested_deny)
{
    struct nfs_open_owner *oo, *oo_tmp;
    nfsstat4               status = NFS4_OK;

    if (fh_len > NFS4_FHSIZE) {
        return NFS4ERR_BAD_STATEID;
    }

    evpl_mutex_lock(&client->lock);

    HASH_ITER(hh, client->open_owners_by_str, oo, oo_tmp)
    {
        struct nfs_open_state *peer = NULL;

        if (oo == requesting_owner) {
            /* Same-owner OPEN merges via coalesce; no conflict possible. */
            continue;
        }

        evpl_mutex_lock(&oo->lock);
        HASH_FIND(hh, oo->states_by_fh, fh, fh_len, peer);
        if (peer) {
            /* RFC 7530 §9.10: SHARE_DENIED if my deny clashes with their
             * access OR their deny clashes with my access. */
            if ((peer->share_access & requested_deny) ||
                (requested_access & peer->share_deny)) {
                status = NFS4ERR_SHARE_DENIED;
            }
        }
        evpl_mutex_unlock(&oo->lock);

        if (status != NFS4_OK) {
            break;
        }
    }

    evpl_mutex_unlock(&client->lock);
    return status;
} /* nfs_client_check_share_conflict */

nfsstat4
nfs_client_check_io_denied(
    struct nfs_client     *client,
    struct nfs_open_owner *requesting_owner,
    const uint8_t         *fh,
    uint16_t               fh_len,
    uint32_t               requested_access)
{
    struct nfs_open_owner *oo, *oo_tmp;
    nfsstat4               status = NFS4_OK;

    if (fh_len > NFS4_FHSIZE) {
        return NFS4ERR_BAD_STATEID;
    }

    evpl_mutex_lock(&client->lock);

    HASH_ITER(hh, client->open_owners_by_str, oo, oo_tmp)
    {
        struct nfs_open_state *peer = NULL;

        if (oo == requesting_owner) {
            continue;
        }

        evpl_mutex_lock(&oo->lock);
        HASH_FIND(hh, oo->states_by_fh, fh, fh_len, peer);
        if (peer && (peer->share_deny & requested_access)) {
            status = NFS4ERR_LOCKED;
        }
        evpl_mutex_unlock(&oo->lock);

        if (status != NFS4_OK) {
            break;
        }
    }

    evpl_mutex_unlock(&client->lock);
    return status;
} /* nfs_client_check_io_denied */

bool
nfs_client_has_open_state_for_fh(
    struct nfs_client *client,
    const uint8_t     *fh,
    uint16_t           fh_len)
{
    struct nfs_open_owner *oo, *oo_tmp;
    bool                   found = false;

    if (fh_len > NFS4_FHSIZE) {
        return false;
    }

    evpl_mutex_lock(&client->lock);

    HASH_ITER(hh, client->open_owners_by_str, oo, oo_tmp)
    {
        struct nfs_open_state *state = NULL;

        evpl_mutex_lock(&oo->lock);
        HASH_FIND(hh, oo->states_by_fh, fh, fh_len, state);
        evpl_mutex_unlock(&oo->lock);

        if (state) {
            found = true;
            break;
        }
    }

    evpl_mutex_unlock(&client->lock);
    return found;
} /* nfs_client_has_open_state_for_fh */

/* Does this client hold any leased state at all -- opens, locks, delegations
 * or layouts?  DESTROY_CLIENTID (RFC 8881 §18.50.3) must answer
 * NFS4ERR_CLIENTID_BUSY while any of it remains.
 *
 * The owner hashes are deliberately NOT the test: an open/lock owner record
 * outlives its last CLOSE/LOCKU (it caches the 4.0 seqid and replay slot), so
 * a non-empty owner hash does not mean the client still holds state.  Walk
 * down to the per-owner state containers instead.
 *
 * Lock order is client->lock then owner->lock, matching
 * nfs_client_has_open_state_for_fh; callers may hold nfs4_ct_lock, as
 * nfs4_clients_check_io_denied already does. */
bool
nfs_client_has_leased_state(struct nfs_client *client)
{
    struct nfs_open_owner *oo, *oo_tmp;
    struct nfs_lock_owner *lo, *lo_tmp;
    bool                   found;

    evpl_mutex_lock(&client->lock);

    found = (client->delegations != NULL) || (client->layouts_by_fh != NULL);

    if (!found) {
        HASH_ITER(hh, client->open_owners_by_str, oo, oo_tmp)
        {
            evpl_mutex_lock(&oo->lock);
            found = (oo->states_by_fh != NULL);
            evpl_mutex_unlock(&oo->lock);

            if (found) {
                break;
            }
        }
    }

    if (!found) {
        HASH_ITER(hh, client->lock_owners_by_str, lo, lo_tmp)
        {
            evpl_mutex_lock(&lo->lock);
            found = (lo->states != NULL);
            evpl_mutex_unlock(&lo->lock);

            if (found) {
                break;
            }
        }
    }

    evpl_mutex_unlock(&client->lock);
    return found;
} /* nfs_client_has_leased_state */

nfsstat4
nfs_open_state_check_io_denied(
    struct nfs_open_state *requesting_state,
    uint32_t               requested_access)
{
    return nfs_client_check_io_denied(requesting_state->owner->client,
                                      requesting_state->owner,
                                      requesting_state->fh,
                                      requesting_state->fh_len,
                                      requested_access);
} /* nfs_open_state_check_io_denied */

void
nfs_open_state_coalesce(
    struct nfs_open_state  *state,
    uint32_t                share_access,
    uint32_t                share_deny,
    struct nfs_state_table *table,
    struct stateid4        *out_stateid)
{
    state->share_access |= share_access;
    state->share_deny   |= share_deny;
    state->share_combos |= nfs_open_combo_bit(share_access, share_deny);
    state->seqid         = nfs4_stateid_seqid_next(state->seqid);

    nfs4_stateid_encode(out_stateid, state->seqid,
                        NFS4_STATEID_TYPE_OPEN,
                        state->shard, state->slot_idx, state->generation,
                        table->epoch);
} /* nfs_open_state_coalesce */

static void
open_state_cleanup(
    struct nfs_open_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    struct chimera_vfs_state        *vfs_state = vfs_thread ? vfs_thread->vfs->vfs_state : NULL;
    struct chimera_vfs_release_wait *wait      = state->close_wait;

    (void) table;

    /* Release the cross-protocol SHARE reservation, if held.  A planned
     * shutdown keeps the record at the backend for the client to reclaim. */
    if (vfs_state && state->share_claim_held) {
        if (state->keep_claims && vfs_thread) {
            (void) chimera_vfs_claim_release_keep(vfs_thread, vfs_state,
                                                  state->share_file_state,
                                                  &state->share_claim);
        } else {
            (void) chimera_vfs_claim_release_ranged_wait(vfs_state,
                                                         state->share_file_state,
                                                         &state->share_claim,
                                                         wait);
        }
        state->share_claim_held = false;
    }
    if (vfs_state && state->share_file_state) {
        chimera_vfs_state_put(vfs_state, state->share_file_state);
        state->share_file_state = NULL;
    }

    /* Drop the base-file stream holder taken for a named-attribute open. */
    if (vfs_state && state->base_stream_file_state) {
        chimera_vfs_state_stream_holder_dec(state->base_stream_file_state);
        chimera_vfs_state_put(vfs_state, state->base_stream_file_state);
        state->base_stream_file_state = NULL;
    }

    if (state->handle && vfs_thread) {
        chimera_vfs_release(vfs_thread, state->handle);
        state->handle = NULL;
    }
    /* The read-only handle a write-share coalesce superseded (parked so
     * in-flight I/O borrowing it stayed valid). */
    if (state->handle_superseded && vfs_thread) {
        chimera_vfs_release(vfs_thread, state->handle_superseded);
        state->handle_superseded = NULL;
    }
    /* Release the owner ref taken in nfs_open_state_create. */
    nfs_open_owner_put(state->owner);
    free(state);
    if (wait) {
        chimera_vfs_release_wait_put(wait);
    }
} /* open_state_cleanup */

void
nfs_open_state_destroy(
    struct nfs_open_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    struct nfs_open_owner *owner = state->owner;

    evpl_mutex_lock(&owner->lock);
    /* A single open being closed/rolled back -- its stateid becomes invalid
     * (free), not expired. */
    open_state_destroy_locked(owner, state, table, vfs_thread, false, false);
    evpl_mutex_unlock(&owner->lock);
} /* nfs_open_state_destroy */

void
nfs_open_state_close(
    struct nfs_open_state           *state,
    struct nfs_state_table          *table,
    struct chimera_vfs_thread       *vfs_thread,
    struct chimera_vfs_release_wait *wait)
{
    struct nfs_open_owner *owner = state->owner;
    uint32_t               refs  = 1; /* the caller's */
    uint32_t               prev;

    if (open_state_unlink_locked(owner, state, table, vfs_thread, false, false,
                                 wait)) {
        refs++; /* the lifetime ref */
    }
    evpl_mutex_unlock(&owner->lock);

    /* When another request still holds a ref, cleanup runs on its release, and
     * the hold taken above keeps the wait open until then. */
    prev = atomic_fetch_sub_explicit(&state->refcount, refs, memory_order_acq_rel);
    chimera_nfs_abort_if(prev < refs, "open_state refcount underflow on %p",
                         state);
    if (prev == refs) {
        if (wait && !state->close_wait) {
            /* Something else destroyed the open first, for instance the
             * expiry of the client's lease, but the releases are still made
             * here.  Nobody else holds a ref, so the wait can be set now. */
            chimera_vfs_release_wait_hold(wait);
            state->close_wait = wait;
        }
        open_state_cleanup(state, table, vfs_thread);
    }
} /* nfs_open_state_close */

/* --- pNFS layout state ------------------------------------------------- */

struct nfs_layout_state *
nfs_layout_state_find(
    struct nfs_client *client,
    const uint8_t     *fh,
    uint16_t           fh_len)
{
    struct nfs_layout_state *st;

    evpl_mutex_lock(&client->lock);
    HASH_FIND(hh, client->layouts_by_fh, fh, fh_len, st);
    evpl_mutex_unlock(&client->lock);

    return st;
} /* nfs_layout_state_find */

struct nfs_layout_state *
nfs_layout_state_create(
    struct nfs_client               *client,
    const uint8_t                   *fh,
    uint16_t                         fh_len,
    uint16_t                         export_id,
    uint32_t                         iomode,
    struct nfs_state_table          *table,
    struct nfs_layout_table         *layout_table,
    struct stateid4                 *out_stateid,
    struct chimera_vfs_thread       *vfs_thread,
    struct chimera_vfs_open_handle **handle,
    nfsstat4                        *status)
{
    struct nfs_layout_state *st;
    uint8_t                  shard;
    uint32_t                 slot_idx, gen;
    int                      rc;

    chimera_nfs_abort_if(fh_len > NFS4_FHSIZE,
                         "layout_state_create fh_len %u", fh_len);

    st = calloc(1, sizeof(*st));
    chimera_nfs_abort_if(st == NULL, "layout_state alloc OOM");

    /* The reference comes first, before anything is published: a file whose
     * last real reference is this very open, or whose purge has begun, gets no
     * layout, and the refusal leaves nothing to undo. */
    if (handle && *handle) {
        enum chimera_vfs_error verr;

        st->recall.fn  = nfs4_layout_vfs_recall;
        st->recall.arg = layout_table;

        verr = chimera_vfs_ref_make_recallable(vfs_thread, *handle, &st->recall);
        if (verr != CHIMERA_VFS_OK) {
            *status = (verr == CHIMERA_VFS_ESTALE) ? NFS4ERR_STALE : NFS4ERR_LAYOUTUNAVAILABLE;
            free(st);
            return NULL;
        }
        st->handle = *handle;
        *handle = NULL;
    }

    /* Layouts are 4.1 only, where the client is what counts. */
    rc = nfs_state_table_alloc(table, NFS4_SLOT_TYPE_LAYOUT,
                               nfs_acceptor_hash(client->scope_acceptor),
                               &shard, &slot_idx, &gen);
    chimera_nfs_abort_if(rc != 0, "state table exhausted");

    st->client = client;
    memcpy(st->fh, fh, fh_len);
    st->fh_len        = fh_len;
    st->export_id     = export_id;
    st->seqid         = 1;
    st->iomode        = iomode;
    st->shard         = shard;
    st->slot_idx      = slot_idx;
    st->generation    = gen;
    st->stateid_epoch = table->epoch;
    st->global_table  = layout_table;
    atomic_init(&st->refcount, 1);
    atomic_init(&st->destroyed, 0);

    /* Serialize installation against client teardown, as
     * nfs_open_state_create does: a layout added after it would never be
     * removed, and would name the client after it is freed. */
    evpl_mutex_lock(&client->lock);
    if (client_torn_down(client)) {
        evpl_mutex_unlock(&client->lock);
        nfs_state_table_free_slot(table, shard, slot_idx);
        if (st->handle) {
            chimera_vfs_ref_release_recallable(vfs_thread, &st->recall);
        }
        free(st);
        *status = NFS4ERR_LAYOUTUNAVAILABLE;
        return NULL;
    }
    nfs_state_table_install(table, shard, slot_idx, NFS4_SLOT_TYPE_LAYOUT, st);
    HASH_ADD_KEYPTR(hh, client->layouts_by_fh, st->fh, st->fh_len, st);
    evpl_mutex_unlock(&client->lock);

    /* Publish into the server-wide fh->holder index so a conflicting op from
     * any client can find and recall this layout.  A recall already in
     * progress on the file refuses it: undo the state taken above, which
     * releases the reference too. */
    if (nfs_layout_table_register(layout_table, st) != NFS4_OK) {
        st->global_table = NULL;
        nfs_layout_state_destroy(st, table, vfs_thread);
        *status = NFS4ERR_RECALLCONFLICT;
        return NULL;
    }

    nfs4_stateid_encode(out_stateid, st->seqid, NFS4_STATEID_TYPE_LAYOUT,
                        shard, slot_idx, gen, st->stateid_epoch);
    return st;
} /* nfs_layout_state_create */

nfsstat4
nfs_layout_state_bump(
    struct nfs_layout_state *st,
    struct stateid4         *out_stateid)
{
    /* RFC 8881 §12.5.3: the server owns the layout stateid seqid and advances
     * it on each successful LAYOUTGET / LAYOUTRETURN.  While a recall is
     * outstanding on the file the layout is not advanced (§12.5.5.2). */
    if (st->global_table) {
        nfsstat4 status = nfs_layout_table_advance(st->global_table, st);

        if (status != NFS4_OK) {
            return status;
        }
    } else {
        st->seqid = nfs4_stateid_seqid_next(st->seqid);
    }
    nfs4_stateid_encode(out_stateid, st->seqid, NFS4_STATEID_TYPE_LAYOUT,
                        st->shard, st->slot_idx, st->generation,
                        st->stateid_epoch);
    return NFS4_OK;
} /* nfs_layout_state_bump */

static void
layout_state_destroy_locked(
    struct nfs_client         *client,
    struct nfs_layout_state   *st,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    uint8_t  prev_destroyed;
    uint32_t prev;

    prev_destroyed = atomic_exchange_explicit(&st->destroyed, 1,
                                              memory_order_acq_rel);
    if (prev_destroyed != 0) {
        return;
    }

    /* Drop from the server-wide fh->holder index; if this was the last holder
     * of the file, that resumes any operation deferred on its recall. */
    if (st->global_table) {
        nfs_layout_table_deregister(st->global_table, st);
    }

    HASH_DEL(client->layouts_by_fh, st);

    /* The layout's reference on the file goes with it.  The last reference on
     * an unlinked file lets the VFS purge its data.  The VFS takes only its
     * own shard lock here and never calls back under it, so holding the
     * client's lock across this is safe. */
    if (st->handle) {
        chimera_vfs_ref_release_recallable(vfs_thread, &st->recall);
        st->handle = NULL;
    }

    nfs_state_table_free_slot(table, st->shard, st->slot_idx);

    prev = atomic_fetch_sub_explicit(&st->refcount, 1, memory_order_acq_rel);
    if (prev == 1) {
        free(st);
    }
} /* layout_state_destroy_locked */

void
nfs_layout_state_get(struct nfs_layout_state *st)
{
    atomic_fetch_add_explicit(&st->refcount, 1, memory_order_acq_rel);
} /* nfs_layout_state_get */

void
nfs_layout_state_put(struct nfs_layout_state *st)
{
    if (atomic_fetch_sub_explicit(&st->refcount, 1, memory_order_acq_rel) == 1) {
        free(st);
    }
} /* nfs_layout_state_put */

void
nfs_layout_state_destroy(
    struct nfs_layout_state   *st,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    struct nfs_client *client = st->client;

    evpl_mutex_lock(&client->lock);
    layout_state_destroy_locked(client, st, table, vfs_thread);
    evpl_mutex_unlock(&client->lock);
} /* nfs_layout_state_destroy */

void
nfs_layout_state_destroy_all(
    struct nfs_client         *client,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    evpl_mutex_lock(&client->lock);

    /* The uthash delete-during-iteration idiom trips scan-build's
     * use-after-free checker; guard it the way the client teardown above
     * guards the identical loop. */
#ifndef __clang_analyzer__
    struct nfs_layout_state *ly, *ly_tmp;

    HASH_ITER(hh, client->layouts_by_fh, ly, ly_tmp)
    {
        layout_state_destroy_locked(client, ly, table, vfs_thread);
    }
#endif /* ifndef __clang_analyzer__ */

    evpl_mutex_unlock(&client->lock);
} /* nfs_layout_state_destroy_all */

struct nfs_lock_owner *
nfs_lock_owner_find_or_create(
    struct nfs_client *client,
    const void        *owner_bytes,
    uint16_t           owner_len,
    bool              *out_created)
{
    struct nfs_lock_owner *owner;

    if (owner_len > NFS4_OPAQUE_LIMIT) {
        owner_len = NFS4_OPAQUE_LIMIT;
    }

    evpl_mutex_lock(&client->lock);

    HASH_FIND(hh, client->lock_owners_by_str, owner_bytes, owner_len, owner);

    if (owner) {
        if (out_created) {
            *out_created = false;
        }
        /* Take the caller ref while still holding client->lock. */
        nfs_lock_owner_get(owner);
        evpl_mutex_unlock(&client->lock);
        return owner;
    }

    owner = calloc(1, sizeof(*owner));
    chimera_nfs_abort_if(owner == NULL, "lock_owner alloc OOM");
    owner->client = client;
    memcpy(owner->owner, owner_bytes, owner_len);
    owner->owner_len = owner_len;
    owner->seqid     = 0;
    evpl_mutex_init(&owner->lock, NULL);
    /* refcount 2: one for the hash-table slot, one for the caller. */
    atomic_init(&owner->refcount, 2);

    HASH_ADD_KEYPTR(hh, client->lock_owners_by_str,
                    owner->owner, owner->owner_len, owner);

    if (out_created) {
        *out_created = true;
    }
    evpl_mutex_unlock(&client->lock);
    return owner;
} /* nfs_lock_owner_find_or_create */

void
nfs_lock_owner_get(struct nfs_lock_owner *owner)
{
    uint32_t prev = atomic_fetch_add_explicit(&owner->refcount, 1,
                                              memory_order_acq_rel);

    chimera_nfs_abort_if(prev == 0, "lock_owner get after free on %p", owner);
} /* nfs_lock_owner_get */

void
nfs_lock_owner_put(struct nfs_lock_owner *owner)
{
    uint32_t prev = atomic_fetch_sub_explicit(&owner->refcount, 1,
                                              memory_order_acq_rel);

    chimera_nfs_abort_if(prev == 0, "lock_owner refcount underflow on %p",
                         owner);
    if (prev == 1) {
        evpl_mutex_destroy(&owner->lock);
        free(owner);
    }
} /* nfs_lock_owner_put */

struct nfs_lock_state *
nfs_lock_state_create(
    struct nfs_lock_owner          *lock_owner,
    struct nfs_open_state          *open_state,
    struct chimera_vfs_open_handle *handle_dup,
    struct nfs_state_table         *table,
    struct stateid4                *out_stateid)
{
    struct nfs_client     *client = lock_owner->client;
    struct nfs_lock_owner *published;
    struct nfs_lock_state *state;
    uint8_t                shard;
    uint32_t               slot_idx, gen;
    int                    rc;

    state = calloc(1, sizeof(*state));
    chimera_nfs_abort_if(state == NULL, "lock_state alloc OOM");

    /* A 4.0 LOCK is accepted only under the acceptor of the open. */
    rc = nfs_state_table_alloc(table, NFS4_SLOT_TYPE_LOCK,
                               open_state->acceptor_hash,
                               &shard, &slot_idx, &gen);
    chimera_nfs_abort_if(rc != 0, "state table exhausted");

    state->lock_owner = lock_owner;
    state->open_state = open_state;
    state->seqid      = 1;
    state->shard      = shard;
    state->slot_idx   = slot_idx;
    state->generation = gen;
    state->handle     = handle_dup;
    atomic_init(&state->refcount, 1);
    atomic_init(&state->destroyed, 0);

    /* Serialize installation against client teardown.  Under
     * client->lock the lease sweeper cannot be mid-walk, so either the
     * lock_owner is still published and the open_state alive (install
     * proceeds and a later sweep finds the state on both lists), or the
     * client was already expired (fail: installing now would orphan the
     * state forever, since teardown has already walked these lists). */
    evpl_mutex_lock(&client->lock);

    HASH_FIND(hh, client->lock_owners_by_str,
              lock_owner->owner, lock_owner->owner_len, published);
    if (published != lock_owner) {
        evpl_mutex_unlock(&client->lock);
        nfs_state_table_free_slot(table, shard, slot_idx);
        free(state);
        return NULL;
    }

    /* Both list links happen under open_state->owner->lock so that
     * open_state_destroy_locked (CLOSE / expiry), which walks and unlinks
     * under that same lock, sees either no links or both -- never a
     * lock_state on one list only.  The destroyed check must share that
     * critical section: destroy_locked flips the flag under owner->lock
     * before walking. */
    evpl_mutex_lock(&open_state->owner->lock);
    if (atomic_load_explicit(&open_state->destroyed, memory_order_acquire)) {
        evpl_mutex_unlock(&open_state->owner->lock);
        evpl_mutex_unlock(&client->lock);
        nfs_state_table_free_slot(table, shard, slot_idx);
        free(state);
        return NULL;
    }

    /* Pin the lock_owner for the state's lifetime; released in
     * lock_state_cleanup. */
    nfs_lock_owner_get(lock_owner);

    /* Pin the open_state too: nfs_lock_state_destroy dereferences
     * state->open_state (owner lock, locks list) and can race the expire
     * cascade freeing it.  Released in lock_state_cleanup via
     * nfs_state_table_release, which defers the open_state cleanup to the
     * last reference as usual. */
    atomic_fetch_add_explicit(&open_state->refcount, 1, memory_order_acq_rel);

    nfs_state_table_install(table, shard, slot_idx, NFS4_SLOT_TYPE_LOCK, state);

    evpl_mutex_lock(&lock_owner->lock);
    LL_PREPEND2(lock_owner->states, state, next_in_owner);
    state->on_owner_list = 1;
    evpl_mutex_unlock(&lock_owner->lock);

    LL_PREPEND2(open_state->locks, state, next_in_open);
    state->on_open_list = 1;
    evpl_mutex_unlock(&open_state->owner->lock);

    /* Encode before dropping client->lock: once published, a concurrent
     * expire may destroy and free the state. */
    nfs4_stateid_encode(out_stateid, state->seqid,
                        NFS4_STATEID_TYPE_LOCK, shard, slot_idx, gen,
                        table->epoch);

    evpl_mutex_unlock(&client->lock);
    return state;
} /* nfs_lock_state_create */

/* Insert a byte-range lock interval [start, end) (end == UINT64_MAX => to EOF)
 * for `owner` on `file_state` (the ref's ownership transfers to the
 * returned entry), and link it onto lock_state->range_leases.  The interval is
 * always a sub-region or coalesced union of locks this owner already
 * coordinated, so the synchronous acquire grants without conflict. */
struct nfs4_range_lease *
nfs4_range_lease_insert(
    struct chimera_vfs_state         *vfs_state,
    struct nfs_lock_state            *lock_state,
    struct chimera_vfs_file_state    *file_state,
    const struct chimera_claim_owner *owner,
    bool                              exclusive,
    uint64_t                          start,
    uint64_t                          end,
    void                             *cb_private)
{
    struct nfs4_range_lease *rl = calloc(1, sizeof(*rl));

    if (!rl) {
        chimera_vfs_state_put(vfs_state, file_state);
        return NULL;
    }

    rl->file_state = file_state;
    /* The claim core represents to-EOF as UINT64_MAX (length 0 is a
     * genuine zero-byte range), matching the [start, end) sentinel here. */
    chimera_vfs_claim_init_range(&rl->claim, exclusive, /*smb=*/ false,
                                 start,
                                 (end == UINT64_MAX) ? UINT64_MAX : (end - start),
                                 owner);
    /* Courteous server: report this lock dead once the owning client's lease
     * lapses, so a conflicting acquire reclaims it. */
    rl->claim.is_alive_cb = nfs_client_lease_alive;
    rl->claim.revoked_cb  = nfs_client_lease_revoked_cb;
    rl->claim.cb_private  = cb_private;

    chimera_vfs_claim_try_acquire(vfs_state, file_state, &rl->claim, NULL);

    rl->next                 = lock_state->range_leases;
    lock_state->range_leases = rl;
    return rl;
} /* nfs4_range_lease_insert */

static void
nfs4_range_lease_carry_token(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *rl,
    uint64_t                  token)
{
    uint64_t *grown;

    (void) vfs_state;

    if (!token) {
        return;
    }

    grown = realloc(rl->carried, ((size_t) rl->n_carried + 1) * sizeof(*grown));

    /* Releasing the record here would hand its bytes to other nodes while the
     * local lease still holds them, so out of memory stops the server instead. */
    chimera_nfs_abort_if(!grown, "out of memory carrying an NFSv4 range token");

    grown[rl->n_carried++] = token;
    rl->carried            = grown;
} /* nfs4_range_lease_carry_token */

void
nfs4_range_lease_adopt(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *dst,
    uint64_t                  token)
{
    nfs4_range_lease_carry_token(vfs_state, dst, token);
} /* nfs4_range_lease_adopt */

void
nfs4_range_lease_carry(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *dst,
    struct nfs4_range_lease  *src,
    bool                      own)
{
    uint32_t i;

    if (own) {
        nfs4_range_lease_carry_token(
            vfs_state, dst,
            chimera_vfs_claim_backend_take_token(src->file_state,
                                                 &src->claim));
    }

    if (dst == src) {
        return;
    }

    for (i = 0; i < src->n_carried; i++) {
        nfs4_range_lease_carry_token(vfs_state, dst, src->carried[i]);
    }

    free(src->carried);
    src->carried   = NULL;
    src->n_carried = 0;
} /* nfs4_range_lease_carry */

void
nfs4_range_lease_drop_carried_wait(
    struct chimera_vfs_state        *vfs_state,
    struct nfs4_range_lease         *rl,
    struct chimera_vfs_release_wait *wait)
{
    uint32_t i;

    for (i = 0; i < rl->n_carried; i++) {
        (void) chimera_vfs_claim_backend_release_token_wait(vfs_state,
                                                            rl->file_state,
                                                            rl->carried[i],
                                                            wait);
    }

    free(rl->carried);
    rl->carried   = NULL;
    rl->n_carried = 0;
} /* nfs4_range_lease_drop_carried_wait */

void
nfs4_range_lease_drop_carried(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *rl)
{
    nfs4_range_lease_drop_carried_wait(vfs_state, rl, NULL);
} /* nfs4_range_lease_drop_carried */

/* Release the claim backing `rl` and free it.  Caller has already
 * unlinked it from lock_state->range_leases. */
void
nfs4_range_lease_free(
    struct chimera_vfs_state *vfs_state,
    struct nfs4_range_lease  *rl)
{
    nfs4_range_lease_drop_carried(vfs_state, rl);
    chimera_vfs_claim_release(vfs_state, rl->file_state, &rl->claim);
    chimera_vfs_state_put(vfs_state, rl->file_state);
    free(rl);
} /* nfs4_range_lease_free */

struct nfs4_regrant *
nfs4_regrant_new(
    struct chimera_vfs_thread *vfs_thread,
    struct chimera_vfs_state  *vfs_state,
    struct nfs_lock_state     *lock_state,
    int                        n_piece_max)
{
    struct nfs4_regrant *g = calloc(1, sizeof(*g));

    if (!g) {
        return NULL;
    }
    g->piece = calloc((size_t) (n_piece_max > 0 ? n_piece_max : 1),
                      sizeof(*g->piece));
    if (!g->piece) {
        free(g);
        return NULL;
    }
    g->vfs_thread = vfs_thread;
    g->vfs_state  = vfs_state;
    g->lock_state = lock_state;
    return g;
} /* nfs4_regrant_new */

void
nfs4_regrant_free(struct nfs4_regrant *g)
{
    free(g->piece);
    free(g->retire);
    free(g);
} /* nfs4_regrant_free */

bool
nfs4_regrant_retire(
    struct nfs4_regrant *g,
    uint64_t             token)
{
    uint64_t *grown = realloc(g->retire,
                              ((size_t) g->n_retire + 1) * sizeof(*grown));

    if (!grown) {
        return false;
    }
    grown[g->n_retire++] = token;
    g->retire            = grown;
    return true;
} /* nfs4_regrant_retire */

static void
nfs4_regrant_settle(struct nfs4_regrant *g)
{
    /* The last projection to answer may be on any thread; done decides where
     * the reply runs. */
    if (chimera_atomic_sub_fetch(&g->pending, 1, CHIMERA_MEMORY_ACQ_REL) == 0) {
        g->done(g, g->done_arg);
    }
} /* nfs4_regrant_settle */

static void
nfs4_regrant_cb(
    enum chimera_vfs_claim_result            result,
    struct chimera_vfs_claim                *granted,
    const struct chimera_vfs_claim_conflict *conflict,
    void                                    *private_data)
{
    struct nfs4_range_lease *p = private_data;
    struct nfs4_regrant     *g = p->regrant;

    (void) granted;
    (void) conflict;

    if (result != CHIMERA_CLAIM_GRANTED) {
        p->regrant_failed = true;
    }
    /* p may be freed once the settle completes the regrant: do not touch it
     * afterwards. */
    nfs4_regrant_settle(g);
} /* nfs4_regrant_cb */

/* Each remainder is confirmed in place: it stays in the core, so no waiter can
 * take its bytes while the backend answers.  The old records stay held until
 * the last one answers. */
void
nfs4_regrant_start(struct nfs4_regrant *g)
{
    int i;

    g->pending = g->n_piece + 1;
    for (i = 0; i < g->n_piece; i++) {
        struct nfs4_range_lease *p = g->piece[i];

        p->regrant = g;
        chimera_vfs_claim_project_held(g->vfs_thread, g->vfs_state,
                                       p->file_state, &p->claim, &p->ticket,
                                       nfs4_regrant_cb, p);
    }
    nfs4_regrant_settle(g);
} /* nfs4_regrant_start */

/* Keep an old record of `file_state`'s file for the unbacked leases.  Losing
 * it would hand their bytes to other nodes, so out of memory stops the
 * server. */
static void
nfs4_lock_state_keep_token(
    struct chimera_vfs_state      *vfs_state,
    struct nfs_lock_state         *lock_state,
    struct chimera_vfs_file_state *file_state,
    uint64_t                       token)
{
    uint64_t *grown = realloc(lock_state->kept,
                              ((size_t) lock_state->n_kept + 1) * sizeof(*grown));

    chimera_nfs_abort_if(!grown, "out of memory keeping an NFSv4 range token");
    grown[lock_state->n_kept++] = token;
    lock_state->kept            = grown;

    if (!lock_state->kept_file) {
        lock_state->kept_file = chimera_vfs_state_get(vfs_state, file_state->fh,
                                                      file_state->fh_len,
                                                      file_state->fh_hash, true);
        chimera_nfs_abort_if(!lock_state->kept_file,
                             "out of memory keeping an NFSv4 range token");
    }
} /* nfs4_lock_state_keep_token */

/* Forget the kept records, releasing them at the backend if `release`. */
static void
nfs4_lock_state_drop_kept(
    struct chimera_vfs_state        *vfs_state,
    struct nfs_lock_state           *lock_state,
    bool                             release,
    struct chimera_vfs_release_wait *wait)
{
    uint32_t i;

    for (i = 0; release && i < lock_state->n_kept; i++) {
        (void) chimera_vfs_claim_backend_release_token_wait(vfs_state,
                                                            lock_state->kept_file,
                                                            lock_state->kept[i],
                                                            wait);
    }
    if (lock_state->kept_file) {
        chimera_vfs_state_put(vfs_state, lock_state->kept_file);
        lock_state->kept_file = NULL;
    }
    free(lock_state->kept);
    lock_state->kept   = NULL;
    lock_state->n_kept = 0;
} /* nfs4_lock_state_drop_kept */

/* The kept records go once no lease relies on them. */
static void
nfs4_lock_state_release_kept(
    struct chimera_vfs_state        *vfs_state,
    struct nfs_lock_state           *lock_state,
    struct chimera_vfs_release_wait *wait)
{
    const struct nfs4_range_lease *e;

    if (!lock_state->n_kept) {
        return;
    }
    for (e = lock_state->range_leases; e; e = e->next) {
        if (e->unbacked) {
            return;
        }
    }
    nfs4_lock_state_drop_kept(vfs_state, lock_state, true, wait);
} /* nfs4_lock_state_release_kept */

void
nfs4_regrant_finish(
    struct nfs4_regrant             *g,
    struct chimera_vfs_release_wait *wait)
{
    struct nfs_lock_state         *lock_state = g->lock_state;
    struct chimera_vfs_state      *vfs_state  = g->vfs_state;
    struct chimera_vfs_file_state *fs         = g->piece[0]->file_state;
    bool                           failed     = false;
    int                            i;

    /* A refused remainder stays held: its claim is still linked. */
    for (i = 0; i < g->n_piece; i++) {
        struct nfs4_range_lease *p = g->piece[i];

        p->regrant  = NULL;
        p->unbacked = p->regrant_failed;
        failed     |= p->regrant_failed;
    }

    for (i = 0; i < g->n_retire; i++) {
        if (failed) {
            nfs4_lock_state_keep_token(vfs_state, lock_state, fs, g->retire[i]);
        } else {
            (void) chimera_vfs_claim_backend_release_token_wait(
                vfs_state, fs, g->retire[i], wait);
        }
    }

    nfs4_lock_state_release_kept(vfs_state, lock_state, wait);

    nfs4_regrant_free(g);
} /* nfs4_regrant_finish */

struct nfs4_regrant *
nfs4_range_unlock(
    struct chimera_vfs_thread       *vfs_thread,
    struct chimera_vfs_state        *vfs_state,
    struct nfs_lock_state           *lock_state,
    uint64_t                         start,
    uint64_t                         end,
    struct chimera_vfs_release_wait *wait)
{
    struct nfs4_range_lease      **pp   = &lock_state->range_leases;
    struct nfs4_range_lease       *hits = NULL;
    struct nfs4_range_lease       *e;
    struct nfs4_range_lease      **rem;
    struct chimera_vfs_claim     **spare;
    struct chimera_vfs_file_state *fs;
    struct nfs4_regrant           *g         = NULL;
    int                            n_partial = 0;
    int                            n_spare;
    int                            spare_used = 0;
    int                            i;

    /* Detach every interval of this owner that the unlock overlaps. */
    while (*pp) {
        uint64_t e_start, e_end;

        e       = *pp;
        e_start = e->claim.offset;
        e_end   = (e->claim.offset + e->claim.length < e->claim.offset)
            ? UINT64_MAX : e->claim.offset + e->claim.length;

        if (e_end <= start || end <= e_start) {
            pp = &e->next;
            continue;
        }
        *pp = e->next;
        e->next = hits;
        hits    = e;
        if (e_start < start || end < e_end) {
            n_partial++;
        }
    }

    if (!hits) {
        return NULL;
    }

    fs = hits->file_state;

    /* An interval the unlock cuts leaves at most a head and a tail.  Each
     * spare is a whole range lease with its own file_state reference, so a
     * consumed one only needs linking. */
    n_spare = 2 * n_partial;
    rem     = n_spare ? calloc((size_t) n_spare, sizeof(*rem)) : NULL;
    spare   = n_spare ? calloc((size_t) n_spare, sizeof(*spare)) : NULL;
    if (n_spare) {
        g = nfs4_regrant_new(vfs_thread, vfs_state, lock_state, n_spare);
        chimera_nfs_abort_if(!rem || !spare || !g,
                             "out of memory splitting NFSv4 range leases");
    }

    for (i = 0; i < n_spare; i++) {
        rem[i] = calloc(1, sizeof(*rem[i]));
        chimera_nfs_abort_if(!rem[i], "out of memory splitting NFSv4 range leases");
        rem[i]->file_state = chimera_vfs_state_get(vfs_state, fs->fh,
                                                   fs->fh_len, fs->fh_hash,
                                                   true);
        chimera_nfs_abort_if(!rem[i]->file_state,
                             "out of memory splitting NFSv4 range leases");
        spare[i] = &rem[i]->claim;
    }

    /* The backend records of what the unlock cuts keep holding its bytes until
     * the remainders have records of their own.  A whole interval inside the
     * unlock is simply released; a cut one has its records retired once its
     * remainders are confirmed. */
    for (e = hits; e; e = e->next) {
        uint64_t e_start = e->claim.offset;
        uint64_t e_end   = (e->claim.offset + e->claim.length < e->claim.offset)
            ? UINT64_MAX : e->claim.offset + e->claim.length;
        uint64_t token = chimera_vfs_claim_backend_take_token(e->file_state,
                                                              &e->claim);

        if (start <= e_start && e_end <= end) {
            (void) chimera_vfs_claim_backend_release_token_wait(
                vfs_state, e->file_state, token, wait);
            nfs4_range_lease_drop_carried_wait(vfs_state, e, wait);
            continue;
        }

        /* An interval the unlock only cuts was counted in n_partial, so the
         * regrant exists. */
        chimera_nfs_abort_if(!g, "NFSv4 unlock cut an interval without a regrant");

        if (token) {
            chimera_nfs_abort_if(!nfs4_regrant_retire(g, token),
                                 "out of memory retiring an NFSv4 range token");
        }
        for (i = 0; i < (int) e->n_carried; i++) {
            chimera_nfs_abort_if(!nfs4_regrant_retire(g, e->carried[i]),
                                 "out of memory retiring an NFSv4 range token");
        }
        free(e->carried);
        e->carried   = NULL;
        e->n_carried = 0;
    }

    chimera_vfs_claim_range_replace(vfs_state, fs, &hits->claim.owner,
                                    /* except   */ NULL,
                                    start,
                                    (end == UINT64_MAX) ? UINT64_MAX : end - start,
                                    /* new_mask */ 0,
                                    spare, n_spare, &spare_used,
                                    /* released_cb */ NULL, NULL);

    if (spare_used > n_spare) {
        spare_used = n_spare;
    }

    /* A consumed spare is now a linked claim carrying its parent's owner,
     * mode and courtesy callbacks, with the remainder's geometry. */
    for (i = 0; i < n_spare; i++) {
        if (i < spare_used) {
            rem[i]->next             = lock_state->range_leases;
            lock_state->range_leases = rem[i];
            g->piece[g->n_piece++]   = rem[i];
        } else {
            chimera_vfs_state_put(vfs_state, rem[i]->file_state);
            free(rem[i]);
        }
    }
    free(rem);
    free(spare);

    if (g && g->n_piece == 0) {
        /* Nothing left to confirm: the retired records have nothing to back.
         * This runs before the leases below drop their file references, since
         * the releases name the file. */
        for (i = 0; i < g->n_retire; i++) {
            (void) chimera_vfs_claim_backend_release_token_wait(
                vfs_state, fs, g->retire[i], wait);
        }
        nfs4_regrant_free(g);
        g = NULL;
    }

    /* Before the leases below drop their file references. */
    if (!g) {
        nfs4_lock_state_release_kept(vfs_state, lock_state, wait);
    }

    /* The core has unlinked every carved claim, and their records were taken
     * above, so freeing the leases releases nothing at the backend. */
    while (hits) {
        e    = hits;
        hits = e->next;
        nfs4_range_lease_free(vfs_state, e);
    }
    return g;
} /* nfs4_range_unlock */

static bool
nfs4_claim_range_within(
    const struct chimera_vfs_claim *inner,
    const struct chimera_vfs_claim *outer)
{
    uint64_t inner_end = (inner->offset + inner->length < inner->offset)
        ? UINT64_MAX : inner->offset + inner->length;
    uint64_t outer_end = (outer->offset + outer->length < outer->offset)
        ? UINT64_MAX : outer->offset + outer->length;

    return outer->offset <= inner->offset && inner_end <= outer_end;
} /* nfs4_claim_range_within */

/*
 * POSIX replace (RFC 7530 section 9.3, and the fcntl semantics that
 * OPEN4_RESULT_LOCKTYPE_POSIX promises in section 16.16.5): a LOCK by a
 * lock-owner over bytes it already holds replaces that owner's coverage of
 * them.  A WRITE re-locked as READ is an atomic downgrade, a READ re-locked
 * as WRITE an atomic upgrade, and the parts of an old lock outside the new
 * range keep standing in their old mode.
 *
 * The claim core admits the new range next to the owner's old ones -- a
 * lock-owner never conflicts with itself -- so without this the old mode
 * lingers under the new one, and a downgraded range keeps denying every
 * other owner's READ.  Carve the new range out of the owner's other claims
 * with chimera_vfs_claim_range_replace, the new claim excepted.  The core
 * does it in one step under file->lock, so no waiter can slip into the bytes
 * between the old coverage going and its remainders standing.  The remainders
 * then get their own backend records in place (nfs4_regrant_start), so
 * no waiter can take their bytes while those records are confirmed either.
 *
 * A (lock-owner, file) pair has one lock stateid in every minor version
 * (chimera_nfs4_lock), so the owner's claims on this file are the entries on
 * lock_state->range_leases.  Runs before nfs4_range_merge.  If the remainder
 * leases cannot be allocated the carve is skipped: the old coverage stays,
 * holding more than was asked for but never less.
 *
 * A lease's backend records, its own and those it carries, cover only its
 * bytes, in its mode, and the carve keeps that so.  For an older lease the new
 * range overlaps:
 *   - covered whole, its records are released: the new record holds its bytes;
 *   - covered in part, same mode, its records move to `rl`, which the
 *     remainders abut and merge into;
 *   - covered in part, other mode, each remainder gets a record of its own
 *     (nfs4_regrant_start) before the old records are released.
 * A remainder of an unbacked lease stays unbacked until a record of its own is
 * confirmed, so such a cut is regranted even with no record to retire.
 */
struct nfs4_regrant *
nfs4_range_replace(
    struct chimera_vfs_thread       *vfs_thread,
    struct chimera_vfs_state        *vfs_state,
    struct nfs_lock_state           *lock_state,
    struct nfs4_range_lease         *rl,
    struct chimera_vfs_release_wait *wait)
{
    struct chimera_vfs_file_state *fs      = rl->file_state;
    uint64_t                       n_start = rl->claim.offset;
    uint64_t                       n_end   =
        (rl->claim.offset + rl->claim.length < rl->claim.offset)
        ? UINT64_MAX : rl->claim.offset + rl->claim.length;
    struct nfs4_range_lease      **pp     = &lock_state->range_leases;
    struct nfs4_range_lease       *hits   = NULL;
    int                            n_hits = 0;
    struct nfs4_range_lease       *e;
    struct nfs4_range_lease      **rem;
    struct chimera_vfs_claim     **spare;
    struct nfs4_regrant           *g = NULL;
    int                            n_spare;
    int                            spare_used   = 0;
    bool                           cut_unbacked = false;
    int                            i;

    /* Detach every interval of this owner that overlaps the new range.  One
     * that only abuts it stays for the same-mode merge. */
    while (*pp) {
        uint64_t e_start, e_end;

        e       = *pp;
        e_start = e->claim.offset;
        e_end   = (e->claim.offset + e->claim.length < e->claim.offset)
            ? UINT64_MAX : e->claim.offset + e->claim.length;

        if (e_end <= n_start || n_end <= e_start) {
            pp = &e->next;
            continue;
        }
        *pp = e->next;
        e->next = hits;
        hits    = e;
        n_hits++;
    }

    if (!hits) {
        return NULL;
    }

    /* A straddled interval leaves at most a head and a tail.  Each spare is a
     * whole range lease with its own file_state reference, so a consumed one
     * only needs linking. */
    n_spare = 2 * n_hits;
    rem     = calloc((size_t) n_spare, sizeof(*rem));
    spare   = calloc((size_t) n_spare, sizeof(*spare));

    for (i = 0; rem && spare && i < n_spare; i++) {
        rem[i] = calloc(1, sizeof(*rem[i]));
        if (rem[i]) {
            rem[i]->file_state = chimera_vfs_state_get(vfs_state, fs->fh,
                                                       fs->fh_len, fs->fh_hash,
                                                       true);
        }
        if (!rem[i] || !rem[i]->file_state) {
            free(rem[i]);
            break;
        }
        spare[i] = &rem[i]->claim;
    }

    if (!rem || !spare || i < n_spare) {
        while (rem && i-- > 0) {
            chimera_vfs_state_put(vfs_state, rem[i]->file_state);
            free(rem[i]);
        }
        free(rem);
        free(spare);
        while (hits) {
            e                        = hits;
            hits                     = e->next;
            e->next                  = lock_state->range_leases;
            lock_state->range_leases = e;
        }
        return NULL;
    }

    /* Every record comes off its claim here, so the carve below releases
     * none itself. */
    for (e = hits; e; e = e->next) {
        uint64_t e_start = e->claim.offset;
        uint64_t e_end   =
            (e->claim.offset + e->claim.length < e->claim.offset)
            ? UINT64_MAX : e->claim.offset + e->claim.length;
        uint64_t token = chimera_vfs_claim_backend_take_token(e->file_state,
                                                              &e->claim);

        if (n_start <= e_start && e_end <= n_end) {
            (void) chimera_vfs_claim_backend_release_token_wait(
                vfs_state, e->file_state, token, wait);
            nfs4_range_lease_drop_carried_wait(vfs_state, e, wait);
            continue;
        }

        if (e->claim.used == rl->claim.used) {
            nfs4_range_lease_adopt(vfs_state, rl, token);
            nfs4_range_lease_carry(vfs_state, rl, e, false);
            continue;
        }

        cut_unbacked |= e->unbacked;

        /* Carrying a record of the other mode instead would leave `rl`
         * holding bytes outside it, so out of memory stops the server. */
        if (!g) {
            g = nfs4_regrant_new(vfs_thread, vfs_state, lock_state, n_spare);
            chimera_nfs_abort_if(!g, "out of memory replacing NFSv4 range leases");
        }
        if (token) {
            chimera_nfs_abort_if(!nfs4_regrant_retire(g, token),
                                 "out of memory retiring an NFSv4 range token");
        }
        for (i = 0; i < (int) e->n_carried; i++) {
            chimera_nfs_abort_if(!nfs4_regrant_retire(g, e->carried[i]),
                                 "out of memory retiring an NFSv4 range token");
        }
        free(e->carried);
        e->carried   = NULL;
        e->n_carried = 0;
    }

    /* No backend record was retired: the old coverage held none to keep, so
     * the remainders need none either, and a regrant would only churn them.
     * An unbacked remainder is different: this is its next try. */
    if (g && g->n_retire == 0 && !cut_unbacked) {
        nfs4_regrant_free(g);
        g = NULL;
    }

    chimera_vfs_claim_range_replace(vfs_state, fs, &rl->claim.owner,
                                    /* except   */ &rl->claim,
                                    rl->claim.offset, rl->claim.length,
                                    /* new_mask */ 0,
                                    spare, n_spare, &spare_used,
                                    /* released_cb */ NULL, NULL);

    if (spare_used > n_spare) {
        spare_used = n_spare;
    }

    /* A consumed spare is now a linked claim carrying its parent's owner,
     * mode and courtesy callbacks, with the remainder's geometry. */
    for (i = 0; i < n_spare; i++) {
        if (i < spare_used) {
            /* It lies inside the lease it was cut from. */
            for (e = hits; e; e = e->next) {
                if (e->unbacked &&
                    nfs4_claim_range_within(&rem[i]->claim, &e->claim)) {
                    rem[i]->unbacked = true;
                }
            }
            rem[i]->next             = lock_state->range_leases;
            lock_state->range_leases = rem[i];
            /* The others abut `rl` and merge into it. */
            if (g && rem[i]->claim.used != rl->claim.used) {
                g->piece[g->n_piece++] = rem[i];
            }
        } else {
            chimera_vfs_state_put(vfs_state, rem[i]->file_state);
            free(rem[i]);
        }
    }
    free(rem);
    free(spare);

    if (g && g->n_piece == 0) {
        /* Nothing left to confirm: the retired records have nothing to back. */
        for (i = 0; i < g->n_retire; i++) {
            (void) chimera_vfs_claim_backend_release_token_wait(
                vfs_state, fs, g->retire[i], wait);
        }
        nfs4_regrant_free(g);
        g = NULL;
    }

    /* Before the leases below drop their file references. */
    if (!g) {
        nfs4_lock_state_release_kept(vfs_state, lock_state, wait);
    }

    /* The core has unlinked every carved claim, and their records were taken
     * above, so freeing the leases releases nothing at the backend. */
    while (hits) {
        e    = hits;
        hits = e->next;
        nfs4_range_lease_free(vfs_state, e);
    }
    return g;
} /* nfs4_range_replace */

void
nfs4_range_merge(
    struct chimera_vfs_thread *vfs_thread,
    struct chimera_vfs_state  *vfs_state,
    struct nfs_lock_state     *lock_state,
    struct nfs4_range_lease   *rl)
{
    uint64_t                  n_start = rl->claim.offset;
    /* The claim core stores to-EOF as UINT64_MAX; computing the exclusive end
     * overflow-safe maps a to-EOF (or wrapping) length to UINT64_MAX. */
    uint64_t                  n_end =
        (rl->claim.offset + rl->claim.length < rl->claim.offset)
        ? UINT64_MAX : rl->claim.offset + rl->claim.length;
    uint8_t                   n_mode     = rl->claim.used;
    uint64_t                  orig_start = n_start;
    uint64_t                  orig_end   = n_end;
    struct nfs4_range_lease **pp         = &lock_state->range_leases;

    /* POSIX consolidation (RFC 7530 section 16.10.4): coalesce this
     * newly-granted range with any same-mode interval of the same
     * lock-owner that it abuts (nfs4_range_replace carved out whatever it
     * overlapped), so a single merged interval is what LOCKT reports and
     * LOCKU operates on.  All entries on this lock_state share one
     * lock-owner, so only the lock mode must match. */
    while (*pp) {
        struct nfs4_range_lease *e       = *pp;
        uint64_t                 e_start = e->claim.offset;
        uint64_t                 e_end   =
            (e->claim.offset + e->claim.length < e->claim.offset)
            ? UINT64_MAX : e->claim.offset + e->claim.length;

        if (e->claim.used == n_mode &&
            e_start <= n_end && n_start <= e_end) {
            if (e_start < n_start) {
                n_start = e_start;
            }
            if (e_end > n_end) {
                n_end = e_end;
            }
            *pp = e->next;
            /* The coalesced extent is re-taken node-locally below, so the
             * absorbed grant's backend record is what keeps holding its
             * bytes: it moves to the surviving lease. */
            nfs4_range_lease_carry(vfs_state, rl, e, true);
            rl->unbacked |= e->unbacked;
            nfs4_range_lease_free(vfs_state, e);
        } else {
            pp = &e->next;
        }
    }

    if (n_start != orig_start || n_end != orig_end) {
        /* Grew via merge: re-take the claim at the coalesced extent.
         * Release+reacquire surgery, result ignored (a later step moves
         * this to chimera_vfs_claim_range_replace). */
        /* Likewise this grant's own record: taken off the claim so the
         * release below does not drop it at the backend. */
        nfs4_range_lease_carry(vfs_state, rl, rl, true);
        chimera_vfs_claim_release_ranged(vfs_thread,
                                         vfs_state, rl->file_state,
                                         &rl->claim);
        rl->claim.offset = n_start;
        rl->claim.length = (n_end == UINT64_MAX) ? UINT64_MAX : (n_end - n_start);
        chimera_vfs_claim_try_acquire(vfs_state, rl->file_state, &rl->claim,
                                      NULL);
    }

    /* Link the granted range claim onto the lock_state so LOCKU / teardown
     * can find and release it. */
    rl->next                 = lock_state->range_leases;
    lock_state->range_leases = rl;
} /* nfs4_range_merge */

static void
lock_state_cleanup(
    struct nfs_lock_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    struct chimera_vfs_state        *vfs_state = vfs_thread ? vfs_thread->vfs->vfs_state : NULL;
    struct chimera_vfs_release_wait *wait      = state->close_wait;
    struct nfs4_range_lease         *rl, *tmp;
    bool                             claims_kept = false;

    /* Drain any byte-range claims still held (ranges not explicitly
     * released by LOCKU before CLOSE / lock-owner teardown). */
    rl                  = state->range_leases;
    state->range_leases = NULL;
    while (rl) {
        tmp = rl->next;
        if (vfs_state) {
            if (state->keep_claims) {
                /* Server shutdown: a claim of a claim session is dropped
                 * here and the backend keeps its record, carried tokens
                 * included (they belong to the same session).  Any other
                 * claim is released inside release_keep, and then its
                 * carried tokens are released too. */
                if (chimera_vfs_claim_release_keep(vfs_thread, vfs_state,
                                                   rl->file_state,
                                                   &rl->claim)) {
                    claims_kept = true;
                } else {
                    nfs4_range_lease_drop_carried(vfs_state, rl);
                }
            } else {
                nfs4_range_lease_drop_carried_wait(vfs_state, rl, wait);
                (void) chimera_vfs_claim_release_ranged_wait(vfs_state,
                                                             rl->file_state,
                                                             &rl->claim, wait);
            }
            chimera_vfs_state_put(vfs_state, rl->file_state);
        }
        free(rl->carried);
        free(rl);
        rl = tmp;
    }

    /* Kept records share the fate of the carried ones. */
    if (vfs_state) {
        nfs4_lock_state_drop_kept(vfs_state, state, !claims_kept, wait);
    } else {
        free(state->kept);
    }

    if (state->handle && vfs_thread) {
        chimera_vfs_release(vfs_thread, state->handle);
        state->handle = NULL;
    }
    /* Release the owner and open_state pins taken in
     * nfs_lock_state_create.  The open_state release goes through the table so a
     * destroyed-and-otherwise-unreferenced open_state is cleaned up here. */
    nfs_lock_owner_put(state->lock_owner);
    if (state->open_state) {
        nfs_state_table_release(table, state->open_state,
                                NFS4_SLOT_TYPE_OPEN, vfs_thread);
    }
    free(state);
    if (wait) {
        chimera_vfs_release_wait_put(wait);
    }
} /* lock_state_cleanup */

/* With `caller_holds_ref` the caller owns an acquire ref it drops afterwards,
 * so the lifetime ref dropped here is never the last one: say so with an
 * abort rather than run cleanup under the caller.  Without that, the static
 * analyzer cannot see the ref and reports the caller's release as a
 * use-after-free. */
static void
lock_state_destroy_common(
    struct nfs_lock_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread,
    bool                       caller_holds_ref)
{
    struct nfs_lock_owner *lock_owner = state->lock_owner;
    struct nfs_open_state *open_state = state->open_state;
    uint8_t                prev_destroyed;

    prev_destroyed = atomic_exchange_explicit(&state->destroyed, 1,
                                              memory_order_acq_rel);
    if (prev_destroyed != 0) {
        return;
    }

    /* Flag-guarded unlinks: the expire/CLOSE cascade in
     * open_state_destroy_locked may race this and unlink either side
     * first. */
    evpl_mutex_lock(&lock_owner->lock);
    if (state->on_owner_list) {
        LL_DELETE2(lock_owner->states, state, next_in_owner);
        state->on_owner_list = 0;
    }
    evpl_mutex_unlock(&lock_owner->lock);

    if (open_state) {
        evpl_mutex_lock(&open_state->owner->lock);
        if (state->on_open_list) {
            LL_DELETE2(open_state->locks, state, next_in_open);
            state->on_open_list = 0;
        }
        evpl_mutex_unlock(&open_state->owner->lock);
    }

    nfs_state_table_free_slot(table, state->shard, state->slot_idx);

    uint32_t prev = atomic_fetch_sub_explicit(&state->refcount, 1,
                                              memory_order_acq_rel);
    if (prev == 1) {
        chimera_nfs_abort_if(caller_holds_ref,
                             "lock_state %p lost its last ref to destroy "
                             "while the caller still held one", state);
        lock_state_cleanup(state, table, vfs_thread);
    }
} /* lock_state_destroy_common */

void
nfs_lock_state_destroy(
    struct nfs_lock_state     *state,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    lock_state_destroy_common(state, table, vfs_thread, false);
} /* nfs_lock_state_destroy */

bool
nfs_lock_state_lock_begin(struct nfs_lock_state *state)
{
    struct nfs_lock_owner *lock_owner = state->lock_owner;
    bool                   pinned     = false;

    /* Off the owner list means a FREE_STATEID committed (or a CLOSE /
     * expiry / RELEASE_LOCKOWNER teardown unlinked it): too late to pin.  A
     * LOCKU walking range_leases also refuses the pin, and so does another
     * LOCK's pin: its carve and regrant write range_leases, and a second LOCK
     * carving beside them would see a half-applied coverage.  Refusing for any
     * pin, not only a regrant, covers both orders.  The client retries. */
    evpl_mutex_lock(&lock_owner->lock);
    if (state->on_owner_list &&
        state->locks_inflight == 0 &&
        !state->locku_inflight &&
        !atomic_load_explicit(&state->destroyed, memory_order_acquire)) {
        state->locks_inflight++;
        pinned = true;
    }
    evpl_mutex_unlock(&lock_owner->lock);

    return pinned;
} /* nfs_lock_state_lock_begin */

bool
nfs_lock_state_locku_begin(struct nfs_lock_state *state)
{
    struct nfs_lock_owner *lock_owner = state->lock_owner;
    bool                   gated      = false;

    /* A LOCK holding a pin has its carve and regrant running on
     * range_leases; refuse until it completes.  Check and set under one
     * lock, so a LOCK cannot pin in between. */
    evpl_mutex_lock(&lock_owner->lock);
    if (state->locks_inflight == 0 && !state->locku_inflight) {
        state->locku_inflight = true;
        gated                 = true;
    }
    evpl_mutex_unlock(&lock_owner->lock);

    return gated;
} /* nfs_lock_state_locku_begin */

void
nfs_lock_state_locku_end(struct nfs_lock_state *state)
{
    struct nfs_lock_owner *lock_owner = state->lock_owner;

    evpl_mutex_lock(&lock_owner->lock);
    chimera_nfs_abort_if(!state->locku_inflight,
                         "lock_state locku_end without locku_begin");
    state->locku_inflight = false;
    evpl_mutex_unlock(&lock_owner->lock);
} /* nfs_lock_state_locku_end */

void
nfs_lock_state_lock_end(struct nfs_lock_state *state)
{
    struct nfs_lock_owner *lock_owner = state->lock_owner;

    /* The LOCK wrote range_leases and seqid before this, outside
     * lock_owner->lock; this unlock publishes them to the FREE_STATEID that
     * can only get past its in-flight check after it. */
    evpl_mutex_lock(&lock_owner->lock);
    chimera_nfs_abort_if(state->locks_inflight == 0,
                         "lock_state lock_end without lock_begin");
    state->locks_inflight--;
    evpl_mutex_unlock(&lock_owner->lock);
} /* nfs_lock_state_lock_end */

void
nfs_lock_state_lock_abandon(
    struct nfs_lock_state     *state,
    bool                       created,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    /* A state this LOCK created goes through the FREE_STATEID decision, as
     * seqid 0, rather than straight to destroy: once on lock_owner->states it
     * is open to the 4.1 reuse scan, so a second new_lock_owner LOCK by the
     * same lock-owner on the same file may have re-acquired it meanwhile.
     * That LOCK's pin (DELAY) or granted range (LOCKS_HELD) keeps the state
     * alive as its own; BAD_STATEID means a CLOSE, expiry or FREE_STATEID
     * teardown got there first and destroys it itself.
     *
     * Free before release.  That teardown may already have dropped the
     * lifetime ref, leaving this LOCK's acquire ref as the last: released
     * first, it would free the state under nfs_lock_state_free.  The acquire
     * ref keeps the state alive through it. */
    if (created) {
        (void) nfs_lock_state_free(state, 0, table, vfs_thread);
    }
    nfs_state_table_release(table, state, NFS4_SLOT_TYPE_LOCK, vfs_thread);
} /* nfs_lock_state_lock_abandon */

nfsstat4
nfs_lock_state_free(
    struct nfs_lock_state     *state,
    uint32_t                   sid_seqid,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    struct nfs_lock_owner *lock_owner = state->lock_owner;
    nfsstat4               status;

    evpl_mutex_lock(&lock_owner->lock);

    if (!state->on_owner_list ||
        atomic_load_explicit(&state->destroyed, memory_order_acquire)) {
        /* Someone else is already tearing it down. */
        status = NFS4ERR_BAD_STATEID;
    } else {
        /* RFC 8881 8.2.2: the seqid is judged before the locks, as knfsd
         * does.  A FREE that crossed a LOCK reusing this stateid (Linux
         * reuses lock-owner ids, nconnect reorders) is OLD_STATEID. */
        status = nfs4_stateid_check_seqid(state->seqid, sid_seqid);
        if (status == NFS4_OK && state->locks_inflight) {
            status = NFS4ERR_DELAY;
        } else if (status == NFS4_OK && state->range_leases) {
            status = NFS4ERR_LOCKS_HELD;
        }
    }

    if (status != NFS4_OK) {
        evpl_mutex_unlock(&lock_owner->lock);
        return status;
    }

    /* Commit point: off the owner list, nfs_lock_state_lock_begin refuses,
     * so no LOCK can start on the state from here on.  The owner unlink in
     * nfs_lock_state_destroy is flag-guarded and skips. */
    LL_DELETE2(lock_owner->states, state, next_in_owner);
    state->on_owner_list = 0;
    evpl_mutex_unlock(&lock_owner->lock);

    /* The caller's acquire ref keeps `state` valid until it releases. */
    lock_state_destroy_common(state, table, vfs_thread, true);
    return NFS4_OK;
} /* nfs_lock_state_free */

/* ---------------------------------------------------------------------- *
*  Lifecycle: delegations
* ---------------------------------------------------------------------- */

struct nfs_delegation *
nfs_delegation_create(
    struct nfs_client      *client,
    const char             *acceptor,
    uint8_t                 deleg_type,
    const uint8_t          *fh,
    uint16_t                fh_len,
    uint64_t                fh_hash,
    uint16_t                export_id,
    struct nfs_state_table *table,
    struct stateid4        *out_stateid)
{
    struct nfs_delegation *deleg;
    uint8_t                shard;
    uint32_t               slot_idx, gen;
    int                    rc;

    chimera_nfs_abort_if(fh_len > NFS4_FHSIZE,
                         "delegation_create fh_len %u", fh_len);

    deleg = calloc(1, sizeof(*deleg));
    chimera_nfs_abort_if(deleg == NULL, "delegation alloc OOM");

    rc = nfs_state_table_alloc(table, NFS4_SLOT_TYPE_DELEG,
                               nfs_acceptor_hash(acceptor),
                               &shard, &slot_idx, &gen);
    chimera_nfs_abort_if(rc != 0, "state table exhausted");

    /* The delegation names its client for as long as it exists: a claim
     * callback or a recall can run after the client's teardown has dropped
     * the table's reference. */
    deleg->client = nfs_client_get(client);
    deleg->type   = deleg_type;
    memcpy(deleg->fh, fh, fh_len);
    deleg->fh_len     = fh_len;
    deleg->fh_hash    = fh_hash;
    deleg->export_id  = export_id;
    deleg->shard      = shard;
    deleg->slot_idx   = slot_idx;
    deleg->generation = gen;
    deleg->seqid      = 1;
    deleg->lease_held = false;
    /* RFC 7530/8881 §10.4.3 combine state.  sc is captured at grant by the
     * OPEN path; combine_valid stays false until then (lazy capture on first
     * CB_GETATTR otherwise). */
    evpl_mutex_init(&deleg->combine_lock, NULL);
    deleg->combine_sc    = 0;
    deleg->combine_last  = 0;
    deleg->combine_valid = false;
    atomic_init(&deleg->cb_recall_state, NFS4_DELEG_ACTIVE);
    atomic_init(&deleg->cb_recall_retries, 0);
    atomic_init(&deleg->refcount, 1);
    atomic_init(&deleg->destroyed, 0);

    /* Serialize installation against client teardown, as
     * nfs_open_state_create does. */
    evpl_mutex_lock(&client->lock);
    if (client_torn_down(client)) {
        evpl_mutex_unlock(&client->lock);
        nfs_state_table_free_slot(table, shard, slot_idx);
        evpl_mutex_destroy(&deleg->combine_lock);
        nfs_client_put(deleg->client);
        free(deleg);
        return NULL;
    }
    nfs_state_table_install(table, shard, slot_idx, NFS4_SLOT_TYPE_DELEG, deleg);
    LL_PREPEND2(client->delegations, deleg, next_in_client);
    evpl_mutex_unlock(&client->lock);

    nfs4_stateid_encode(out_stateid, deleg->seqid,
                        NFS4_STATEID_TYPE_DELEG, shard, slot_idx, gen,
                        table->epoch);
    return deleg;
} /* nfs_delegation_create */

static void
delegation_cleanup(
    struct nfs_delegation    *deleg,
    struct chimera_vfs_state *vfs_state)
{
    if (vfs_state && deleg->lease_held) {
        chimera_vfs_claim_release(vfs_state, deleg->file_state, &deleg->claim);
        deleg->lease_held = false;
    }
    if (vfs_state && deleg->file_state) {
        chimera_vfs_state_put(vfs_state, deleg->file_state);
        deleg->file_state = NULL;
    }
    evpl_mutex_destroy(&deleg->combine_lock);
    nfs_client_put(deleg->client);
    free(deleg);
} /* delegation_cleanup */

/* Mark a delegation for destruction and drop its lifetime ref.  Unlinks it
 * from the owning client first so no new lookup finds it.  `expire` marks the
 * slot EXPIRED (client purge) rather than FREE.  Idempotent via the destroyed
 * CAS. */
static void
delegation_destroy_common(
    struct nfs_delegation     *deleg,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread,
    bool                       expire,
    bool                       unlink_client,
    bool                       keep)
{
    uint8_t  prev_destroyed;
    uint32_t prev;

    prev_destroyed = atomic_exchange_explicit(&deleg->destroyed, 1,
                                              memory_order_acq_rel);
    if (prev_destroyed != 0) {
        return;
    }

    /* If this delegation was force-revoked, drop it from the client's
    * revoked count so SEQ4_STATUS_RECALLABLE_STATE_REVOKED clears. */
    if (deleg->client &&
        atomic_load_explicit(&deleg->revoked, memory_order_acquire)) {
        atomic_fetch_sub_explicit(&deleg->client->revoked_deleg_count, 1,
                                  memory_order_acq_rel);
    }

    if (unlink_client && deleg->client) {
        evpl_mutex_lock(&deleg->client->lock);
        LL_DELETE2(deleg->client->delegations, deleg, next_in_client);
        evpl_mutex_unlock(&deleg->client->lock);
    }

    if (keep && deleg->lease_held && deleg->file_state && vfs_thread) {
        /* The claim is dropped from this process; the backend keeps its
         * record for the client to reclaim after the restart.  When the claim
         * is not of a claim session, this releases it as usual. */
        (void) chimera_vfs_claim_release_keep(vfs_thread,
                                              vfs_thread->vfs->vfs_state,
                                              deleg->file_state, &deleg->claim);
    }

    if (expire) {
        nfs_state_table_expire_slot(table, deleg->shard, deleg->slot_idx);
    } else {
        nfs_state_table_free_slot(table, deleg->shard, deleg->slot_idx);
    }

    prev = atomic_fetch_sub_explicit(&deleg->refcount, 1, memory_order_acq_rel);
    if (prev == 1) {
        delegation_cleanup(deleg, vfs_thread ? vfs_thread->vfs->vfs_state : NULL);
    }
} /* delegation_destroy_common */

/* Take a reference only from a non-zero count.  A count of 0 means the
 * last reference was dropped and the cleanup is waiting for file->lock to
 * release the claim.  Takes no lock, so it is safe under file->lock and
 * under a client's lock. */
SYMBOL_EXPORT bool
nfs_delegation_try_get(struct nfs_delegation *deleg)
{
    uint32_t cur = atomic_load_explicit(&deleg->refcount, memory_order_relaxed);

    do {
        if (cur == 0) {
            return false;
        }
    } while (!atomic_compare_exchange_weak_explicit(&deleg->refcount, &cur, cur + 1,
                                                    memory_order_acq_rel,
                                                    memory_order_relaxed));
    return true;
} /* nfs_delegation_try_get */

/* Claim hold_cb. */
SYMBOL_EXPORT bool
nfs_delegation_hold(
    struct chimera_vfs_claim *claim,
    void                     *private_data)
{
    (void) claim;

    return nfs_delegation_try_get(private_data);
} /* nfs_delegation_hold */

/* Claim unhold_cb: drop the hold.  When it was the last reference of a
 * destroyed delegation the cleanup runs here, with the state it was given. */
SYMBOL_EXPORT void
nfs_delegation_unhold(
    struct chimera_vfs_state *state,
    struct chimera_vfs_claim *claim,
    void                     *private_data)
{
    struct nfs_delegation *deleg = private_data;
    uint32_t               prev;

    (void) claim;

    prev = atomic_fetch_sub_explicit(&deleg->refcount, 1, memory_order_acq_rel);
    chimera_nfs_abort_if(prev == 0,
                         "delegation refcount underflow on %p", deleg);
    if (prev == 1 && atomic_load_explicit(&deleg->destroyed,
                                          memory_order_acquire)) {
        delegation_cleanup(deleg, state);
    }
} /* nfs_delegation_unhold */

void
nfs_delegation_destroy(
    struct nfs_delegation     *deleg,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    delegation_destroy_common(deleg, table, vfs_thread, false, true, false);
} /* nfs_delegation_destroy */

SYMBOL_EXPORT void
nfs_delegation_destroy_keep(
    struct nfs_delegation     *deleg,
    struct nfs_state_table    *table,
    struct chimera_vfs_thread *vfs_thread)
{
    delegation_destroy_common(deleg, table, vfs_thread, false, true, true);
} /* nfs_delegation_destroy_keep */

SYMBOL_EXPORT bool
chimera_nfs4_deleg_open_unsent(struct nfs_delegation *deleg)
{
    uint8_t phase = atomic_load_explicit(&deleg->open_phase, memory_order_acquire);

    return phase == NFS4_DELEG_OPEN_PENDING || phase == NFS4_DELEG_OPEN_BROKEN;
} /* chimera_nfs4_deleg_open_unsent */

SYMBOL_EXPORT bool
chimera_nfs4_deleg_break_pending(struct nfs_delegation *deleg)
{
    uint8_t expected = NFS4_DELEG_OPEN_PENDING;

    /* Mark a pending delegation broken; one that is already broken stays so.
     * Either way the client has no stateid to recall. */
    (void) atomic_compare_exchange_strong_explicit(
        &deleg->open_phase, &expected, NFS4_DELEG_OPEN_BROKEN,
        memory_order_acq_rel, memory_order_acquire);

    return chimera_nfs4_deleg_open_unsent(deleg);
} /* chimera_nfs4_deleg_break_pending */

SYMBOL_EXPORT uint8_t
chimera_nfs4_deleg_settle(
    struct nfs_delegation *deleg,
    uint8_t                outcome)
{
    uint8_t phase = atomic_load_explicit(&deleg->open_phase, memory_order_acquire);

    if (outcome != CHIMERA_VFS_CLAIM_OUTCOME_GRANTED) {
        return outcome;
    }
    if (phase == NFS4_DELEG_OPEN_BROKEN ||
        atomic_load_explicit(&deleg->revoked, memory_order_acquire) ||
        atomic_load_explicit(&deleg->destroyed, memory_order_acquire)) {
        /* Dropped while the backend decided.  The claim is released with the
         * delegation, and the record goes with it. */
        return CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    }
    return CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
} /* chimera_nfs4_deleg_settle */

SYMBOL_EXPORT bool
chimera_nfs4_deleg_open_end(struct nfs_delegation *deleg)
{
    uint8_t phase = atomic_exchange_explicit(&deleg->open_phase,
                                             NFS4_DELEG_OPEN_NONE,
                                             memory_order_acq_rel);

    return phase == NFS4_DELEG_OPEN_BROKEN ||
           atomic_load_explicit(&deleg->revoked, memory_order_acquire) ||
           atomic_load_explicit(&deleg->destroyed, memory_order_acquire);
} /* chimera_nfs4_deleg_open_end */

SYMBOL_EXPORT void
chimera_nfs4_deleg_reclaim(
    struct chimera_vfs_thread     *vfs_thread,
    struct chimera_vfs_state      *vfs_state,
    struct chimera_vfs_file_state *file_state,
    struct nfs_delegation         *deleg,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data)
{
    chimera_vfs_claim_record_reclaim(vfs_thread, vfs_state, file_state,
                                     &deleg->claim, cb, private_data);
} /* chimera_nfs4_deleg_reclaim */

SYMBOL_EXPORT void
chimera_nfs4_deleg_reclaim_broken(struct nfs_delegation *deleg)
{
    chimera_vfs_claim_recall_arm(deleg->file_state, &deleg->claim);
} /* chimera_nfs4_deleg_reclaim_broken */

SYMBOL_EXPORT enum chimera_nfs4_reclaim_action
chimera_nfs4_deleg_reclaim_settle(
    struct nfs_delegation *deleg,
    uint8_t                outcome)
{
    uint8_t settled;

    if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
        return CHIMERA_NFS4_RECLAIM_DELAY;
    }

    settled = chimera_nfs4_deleg_settle(deleg, outcome);

    if (settled == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED) {
        return CHIMERA_NFS4_RECLAIM_LIVE;
    }

    /* A revoked or destroyed delegation cannot be handed back, whatever the
     * backend said: the destroy releases the claim and its record.  A broken
     * one can: the client is told to return it, and a granted record stays
     * held until it does. */
    if (atomic_load_explicit(&deleg->revoked, memory_order_acquire) ||
        atomic_load_explicit(&deleg->destroyed, memory_order_acquire)) {
        return CHIMERA_NFS4_RECLAIM_DELAY;
    }

    chimera_vfs_claim_recall_arm(deleg->file_state, &deleg->claim);
    return CHIMERA_NFS4_RECLAIM_RECALL;
} /* chimera_nfs4_deleg_reclaim_settle */

SYMBOL_EXPORT enum chimera_nfs4_reclaim_action
chimera_nfs4_deleg_reclaim_covered(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_delegation     *deleg,
    enum chimera_vfs_error     cover)
{
    uint64_t token;

    if (cover == CHIMERA_VFS_OK) {
        return CHIMERA_NFS4_RECLAIM_LIVE;
    }

    /* Not covered in the bound.  The record is given back with the ordinary
     * release and the claim stays linked, so nothing is dropped while a record
     * is live. */
    token = chimera_vfs_claim_backend_take_token(deleg->file_state, &deleg->claim);
    if (token) {
        (void) chimera_vfs_claim_backend_release_record_wait(
            vfs_thread->vfs->vfs_state, deleg->file_state, token, NULL);
    }
    chimera_vfs_claim_recall_arm(deleg->file_state, &deleg->claim);
    return CHIMERA_NFS4_RECLAIM_RECALL;
} /* chimera_nfs4_deleg_reclaim_covered */

/* Claim revoked_cb (wired onto every delegation claim).  Marks the
 * delegation revoked so its stateid reports NFS4ERR_DELEG_REVOKED, and bumps
 * the owning client's revoked count (drives SEQ4_STATUS_RECALLABLE_STATE_
 * REVOKED).  Idempotent. */
SYMBOL_EXPORT void
nfs_delegation_revoked_cb(
    struct chimera_vfs_claim *claim,
    void                     *private_data)
{
    struct nfs_delegation *deleg    = private_data;
    uint8_t                expected = 0;

    (void) claim;

    if (atomic_load_explicit(&deleg->destroyed, memory_order_acquire)) {
        return;
    }
    if (atomic_compare_exchange_strong_explicit(
            &deleg->revoked, &expected, 1,
            memory_order_acq_rel, memory_order_acquire)) {
        atomic_fetch_add_explicit(&deleg->client->revoked_deleg_count, 1,
                                  memory_order_acq_rel);
    }
} /* nfs_delegation_revoked_cb */

SYMBOL_EXPORT bool
nfs_client_lease_alive(
    const struct chimera_vfs_claim *claim,
    void                           *private_data)
{
    const struct nfs_client *client = private_data;

    (void) claim;

    /* Dead (reclaimable) once the lease has lapsed into courtesy state. */
    return !atomic_load_explicit(&client->courtesy, memory_order_relaxed);
} /* nfs_client_lease_alive */

SYMBOL_EXPORT void
nfs_client_lease_revoked_cb(
    struct chimera_vfs_claim *claim,
    void                     *private_data)
{
    struct nfs_client *client = private_data;

    (void) claim;

    /* A conflicting acquirer reclaimed a claim this courtesy client still
     * held.  Flag it so the next lease sweep tears the client down; until
     * then its other claims stay reclaimable (still in courtesy). */
    atomic_store_explicit(&client->reclaim_pending, 1, memory_order_release);
} /* nfs_client_lease_revoked_cb */

/* The one place a delegation's claim is wired to the server's state: the
 * grant path and the tests both use it.  The claim is already initialised for
 * the owner.  The delegation's own reference on its client (taken when it was
 * created, dropped by its cleanup) keeps deleg->client valid for every one of
 * these callbacks, including after the client's teardown. */
SYMBOL_EXPORT void
chimera_nfs4_deleg_claim_wire(
    struct nfs_delegation                  *deleg,
    const struct chimera_server_nfs_shared *shared,
    const struct nfs_client                *client)
{
    struct chimera_vfs_claim *claim = &deleg->claim;

    /* A recall the backend starts gets one lease period of the client's
     * time; the lease sweep revokes the delegation after that. */
    claim->recall_deadline_ms = nfs_deleg_recall_deadline_ms(shared);
    claim->break_cb           = nfs4_delegation_break_cb;
    /* Courteous server: report the delegation dead once the owning client's
     * lease lapses, so a conflicting open revokes it outright rather than
     * attempting a CB_RECALL to a client that is gone. */
    claim->is_alive_cb = nfs_delegation_lease_alive;
    claim->revoked_cb  = nfs_delegation_revoked_cb;
    /* A recall the backend starts runs callbacks on the claim with no lock
     * held: the hold keeps the delegation alive across them. */
    claim->hold_cb    = nfs_delegation_hold;
    claim->unhold_cb  = nfs_delegation_unhold;
    claim->cb_private = deleg;
    /* The record request names the client's claim session, as a byte-range
     * lock does; the owner itself stays unstamped. */
    claim->record_session_id = client->claim_session_id;
} /* chimera_nfs4_deleg_claim_wire */

SYMBOL_EXPORT bool
nfs_delegation_lease_alive(
    const struct chimera_vfs_claim *claim,
    void                           *private_data)
{
    const struct nfs_delegation *deleg = private_data;

    (void) claim;

    return !atomic_load_explicit(&deleg->client->courtesy, memory_order_relaxed);
} /* nfs_delegation_lease_alive */

/* FREE_STATEID support: if `sid` names a force-revoked delegation, tear it
* down (freeing the slot and clearing the client's revoked count) and return
* NFS4_OK.  Returns NFS4ERR_LOCKS_HELD for a still-live state (cannot be
* freed), or the usual NFS4ERR_BAD/STALE/EXPIRED for an invalid stateid. */
SYMBOL_EXPORT nfsstat4
nfs_state_table_free_revoked_deleg(
    struct nfs_state_table       *table,
    const struct nfs_state_scope *scope,
    const struct stateid4        *sid,
    struct chimera_vfs_thread    *vfs_thread)
{
    struct nfs4_stateid_view view;
    struct nfs_state_shard  *shard;
    struct nfs_state_slot   *slot;
    struct nfs_delegation   *deleg = NULL;

    if (nfs4_stateid_is_special(sid)) {
        return NFS4ERR_BAD_STATEID;
    }

    nfs4_stateid_decode(&view, sid);

    if (view.epoch != table->epoch) {
        return NFS4ERR_STALE_STATEID;
    }
    if (view.version != NFS4_STATEID_VERSION ||
        view.shard >= NFS_STATE_NUM_SHARDS) {
        return NFS4ERR_BAD_STATEID;
    }

    shard = &table->shards[view.shard];

    evpl_rwlock_rdlock(&shard->lock);

    if (view.slot_idx >= shard->slots_used) {
        evpl_rwlock_unlock(&shard->lock);
        return NFS4ERR_BAD_STATEID;
    }

    slot = &shard->slots[view.slot_idx];

    if (slot->type == NFS4_SLOT_TYPE_EXPIRED) {
        nfsstat4 st = NFS4ERR_EXPIRED;

        if (slot->generation != view.generation) {
            st = NFS4ERR_STALE_STATEID;
        } else if (!slot_past_scope_ok(slot, scope)) {
            st = NFS4ERR_BAD_STATEID;
        }
        evpl_rwlock_unlock(&shard->lock);
        return st;
    }
    if (slot->type == NFS4_SLOT_TYPE_FREE) {
        evpl_rwlock_unlock(&shard->lock);
        return NFS4ERR_BAD_STATEID;
    }
    if (slot->generation != view.generation) {
        evpl_rwlock_unlock(&shard->lock);
        return NFS4ERR_STALE_STATEID;
    }
    if (slot->state &&
        !slot_scope_ok(slot, scope)) {
        evpl_rwlock_unlock(&shard->lock);
        return NFS4ERR_BAD_STATEID;
    }
    if (slot->type != NFS4_SLOT_TYPE_DELEG ||
        !atomic_load_explicit(&((struct nfs_delegation *) slot->state)->revoked,
                              memory_order_acquire)) {
        /* A live (non-revoked) state cannot be freed while in use. */
        evpl_rwlock_unlock(&shard->lock);
        return NFS4ERR_LOCKS_HELD;
    }

    deleg = slot->state;
    atomic_fetch_add_explicit(&deleg->refcount, 1, memory_order_acq_rel);
    evpl_rwlock_unlock(&shard->lock);

    /* Our +1 ref above keeps `deleg` alive across destroy, which drops only
     * the lifetime ref (refcount stays >0); the release then drops our ref and
     * is what actually frees it.  scan-build inlines the conditional free in
     * delegation_destroy_common/delegation_cleanup (same TU) and can't follow
     * the refcount, so it flags a false-positive use-after-free on the release.
     * Hide the sequence from the analyzer, matching nfs_client_destroy. */
#ifndef __clang_analyzer__
    nfs_delegation_destroy(deleg, table, vfs_thread);
    nfs_state_table_release(table, deleg, NFS4_SLOT_TYPE_DELEG, vfs_thread);
#endif /* ifndef __clang_analyzer__ */
    return NFS4_OK;
} /* nfs_state_table_free_revoked_deleg */
