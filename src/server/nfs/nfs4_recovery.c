// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <stdatomic.h>
#include "evpl/evpl.h"
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "nfs4_recovery.h"
#include "nfs4_lease.h"
#include "nfs4_state.h"
#include "nfs4_session.h"
#include "nfs4_drc.h"
#include "nfs_common.h"
#include "nfs_internal.h"
#include "nfs_kv_keys.h"
#include "vfs/vfs.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_procs.h"

/* Record magics (little-endian first word of each value blob). */
#define NFS_RECOVERY_RECORD_MAGIC_V1 0x3152464Eu /* "NFR1": no renewal stamp */
#define NFS_RECOVERY_RECORD_MAGIC_V2 0x3252464Eu /* "NFR2": no owning node */
#define NFS_RECOVERY_RECORD_MAGIC    0x3352464Eu /* "NFR3" */
#define NFS_RECOVERY_EPOCH_MAGIC     0x31504645u /* "EPF1" */

/* Recovery value (NFR3): magic(4) boot_id(8) verifier(8) client_id_hint(8)
 * last_renew_ns(8) owner_node(2) owner_len(2) + owner bytes.  NFR2 has no
 * owner_node; NFR1 has neither owner_node nor last_renew_ns. */
#define NFS_RECOVERY_V1_HDR_LEN      30u
#define NFS_RECOVERY_V2_HDR_LEN      38u
#define NFS_RECOVERY_VALUE_HDR_LEN   40u
#define NFS_RECOVERY_VALUE_MAX       (NFS_RECOVERY_VALUE_HDR_LEN + NFS4_OPAQUE_LIMIT)
/* Epoch value: magic(4) boot_id(8) written_at_ns(8, CLOCK_REALTIME). */
#define NFS_RECOVERY_EPOCH_VALUE_LEN 20u

struct nfs_recovery_imported_peer {
    uint16_t       node;
    uint64_t       boot_id;
    bool           prior_only; /* only its earlier boots' records were loaded */
    UT_hash_handle hh;
};

static uint64_t
nfs_recovery_wall_now_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t) ts.tv_sec * 1000000000ULL + (uint64_t) ts.tv_nsec;
} /* nfs_recovery_wall_now_ns */

/*
 * Generate a fresh, monotonic boot_id from CLOCK_REALTIME.  The cold-start
 * loader bumps strictly past any persisted epoch (see nfs_recovery_epoch_cb).
 */
static uint64_t
nfs_recovery_fresh_boot_id(void)
{
    return nfs_recovery_wall_now_ns();
} /* nfs_recovery_fresh_boot_id */

/* The client's last_touch_ns is CLOCK_MONOTONIC, meaningless to the next boot;
 * carry it as CLOCK_REALTIME.  Never 0: 0 marks a record with no stamp. */
static uint64_t
nfs_recovery_last_renew_wall_ns(const struct nfs_client *c)
{
    uint64_t now_mono = nfs_lease_now_ns();
    uint64_t now_wall = nfs_recovery_wall_now_ns();
    uint64_t age;

    if (c->last_touch_ns == 0 || c->last_touch_ns >= now_mono) {
        return now_wall;
    }
    age = now_mono - c->last_touch_ns;
    return age < now_wall ? now_wall - age : 1;
} /* nfs_recovery_last_renew_wall_ns */

/* ------------------------------------------------------------------ *
*  (de)serialization                                                 *
* ------------------------------------------------------------------ */

static uint32_t
nfs_recovery_encode(
    uint8_t    *buf,
    uint32_t    buf_size,
    uint64_t    boot_id,
    uint64_t    verifier,
    uint64_t    client_id,
    uint64_t    last_renew_ns,
    uint16_t    owner_node,
    const void *owner,
    uint16_t    owner_len)
{
    uint32_t p = 0;

    if (buf_size < NFS_RECOVERY_VALUE_HDR_LEN + owner_len) {
        return 0;
    }

    nfs_kv_put_le32(buf, &p, NFS_RECOVERY_RECORD_MAGIC);
    nfs_kv_put_le64(buf, &p, boot_id);
    nfs_kv_put_le64(buf, &p, verifier);
    nfs_kv_put_le64(buf, &p, client_id);
    nfs_kv_put_le64(buf, &p, last_renew_ns);
    buf[p]     = owner_node & 0xff;
    buf[p + 1] = (owner_node >> 8) & 0xff;
    p         += 2;
    buf[p]     = owner_len & 0xff;
    buf[p + 1] = (owner_len >> 8) & 0xff;
    p         += 2;
    memcpy(buf + p, owner, owner_len);
    p += owner_len;

    return p;
} /* nfs_recovery_encode */

uint32_t
nfs_recovery_serialize(
    uint8_t                 *buf,
    uint32_t                 buf_size,
    const struct nfs_client *c,
    uint16_t                 owner_node,
    uint64_t                 boot_id)
{
    return nfs_recovery_encode(buf, buf_size, boot_id, c->verifier,
                               c->client_id, nfs_recovery_last_renew_wall_ns(c),
                               owner_node, c->owner_string, c->owner_len);
} /* nfs_recovery_serialize */

int
nfs_recovery_deserialize(
    const uint8_t              *buf,
    uint32_t                    len,
    struct nfs_recovery_record *out,
    uint16_t                    legacy_owner)
{
    uint32_t p = 4;
    uint32_t magic;
    uint32_t hdr_len;
    uint16_t owner_len;

    if (len < 4) {
        return -1;
    }
    magic = nfs_kv_le32(buf);
    if (magic == NFS_RECOVERY_RECORD_MAGIC) {
        hdr_len = NFS_RECOVERY_VALUE_HDR_LEN;
    } else if (magic == NFS_RECOVERY_RECORD_MAGIC_V2) {
        hdr_len = NFS_RECOVERY_V2_HDR_LEN;
    } else if (magic == NFS_RECOVERY_RECORD_MAGIC_V1) {
        hdr_len = NFS_RECOVERY_V1_HDR_LEN;
    } else {
        return -1;
    }
    if (len < hdr_len) {
        return -1;
    }

    out->boot_id        = nfs_kv_le64(buf + p);
    p                  += 8;
    out->verifier       = nfs_kv_le64(buf + p);
    p                  += 8;
    out->client_id_hint = nfs_kv_le64(buf + p);
    p                  += 8;
    if (magic != NFS_RECOVERY_RECORD_MAGIC_V1) {
        out->last_renew_ns = nfs_kv_le64(buf + p);
        p                 += 8;
    } else {
        out->last_renew_ns = 0;
    }
    if (magic == NFS_RECOVERY_RECORD_MAGIC) {
        out->owner_node = (uint16_t) buf[p] | ((uint16_t) buf[p + 1] << 8);
        p              += 2;
    } else {
        out->owner_node = legacy_owner;
    }
    owner_len = (uint16_t) buf[p] | ((uint16_t) buf[p + 1] << 8);
    p        += 2;

    if (owner_len > NFS4_OPAQUE_LIMIT || p + owner_len > len) {
        return -1;
    }
    out->owner_len = owner_len;
    memcpy(out->owner_string, buf + p, owner_len);
    out->reclaimed = false;
    out->returned  = false;
    out->done_sent = false;

    return 0;
} /* nfs_recovery_deserialize */

uint32_t
nfs_recovery_epoch_serialize(
    uint8_t *buf,
    uint64_t boot_id)
{
    uint32_t p = 0;

    nfs_kv_put_le32(buf, &p, NFS_RECOVERY_EPOCH_MAGIC);
    nfs_kv_put_le64(buf, &p, boot_id);
    nfs_kv_put_le64(buf, &p, nfs_recovery_fresh_boot_id());
    return p;
} /* nfs_recovery_epoch_serialize */

int
nfs_recovery_epoch_deserialize(
    const uint8_t *buf,
    uint32_t       len,
    uint64_t      *out_boot_id,
    uint64_t      *out_written_ns)
{
    if (len < NFS_RECOVERY_EPOCH_VALUE_LEN ||
        nfs_kv_le32(buf) != NFS_RECOVERY_EPOCH_MAGIC) {
        return -1;
    }
    *out_boot_id = nfs_kv_le64(buf + 4);
    if (out_written_ns) {
        *out_written_ns = nfs_kv_le64(buf + 12);
    }
    return 0;
} /* nfs_recovery_epoch_deserialize */

/* ------------------------------------------------------------------ *
*  init / teardown                                                   *
* ------------------------------------------------------------------ */

int
nfs_recovery_load(
    struct nfs_recovery *rec,
    struct chimera_vfs  *vfs,
    uint16_t             node_id,
    uint32_t             lease_time_s,
    uint32_t             grace_time_s,
    bool                 nfs4_drc)
{
    const char *kvname;

    evpl_mutex_init(&rec->lock, NULL);
    rec->to_reclaim           = NULL;
    rec->pending_reclaim      = 0;
    rec->current_boot_id      = nfs_recovery_fresh_boot_id();
    rec->grace_end_ns         = 0;
    rec->in_grace             = false;
    rec->claims_lost_until_ns = 0;
    rec->vfs                  = vfs;
    rec->node_id              = node_id;
    rec->grace_time_s         = grace_time_s;
    rec->lease_time_s         = lease_time_s;
    rec->stale_purged         = 0;
    rec->unreclaimed_purged   = 0;
    rec->store_errors         = 0;
    rec->prev_alive_ns        = 0;
    rec->failover_imported    = 0;
    rec->imports_in_flight    = 0;
    rec->imported_peers       = NULL;
    rec->peer_watch           = NULL;
    rec->pending              = NULL;
    atomic_store(&rec->next_peer_poll_ns, 0);
    atomic_store(&rec->next_owner_check_ns, 0);
    atomic_store(&rec->write_errors, 0);
    atomic_store(&rec->next_write_error_log_ns, 0);
    atomic_store(&rec->next_reclaim_conflict_log_ns, 0);
    atomic_store(&rec->next_heartbeat_ns, 0);
    rec->nfs4_drc = nfs4_drc;
    atomic_store(&rec->load_state, NFS_REC_LOAD_IDLE);

    kvname                    = (vfs && vfs->kv_module) ? vfs->kv_module->name : "";
    rec->persistence_disabled = (strcmp(kvname, "memkv") == 0);

    if (rec->persistence_disabled) {
        chimera_nfs_info(
            "NFSv4 recovery: KV backend '%s' is non-persistent; client "
            "reclaim%s will not survive a server restart",
            kvname, nfs4_drc ? " and the reply cache" : "");
    }

    return 0;
} /* nfs_recovery_load */

void
nfs_recovery_free(struct nfs_recovery *rec)
{
#ifndef __clang_analyzer__
    struct nfs_recovery_record        *r, *tmp;
    struct nfs_recovery_imported_peer *p, *ptmp;
    struct nfs_recovery_peer_watch    *w, *wtmp;
    struct nfs_recovery_pending       *d, *dtmp;

    evpl_mutex_lock(&rec->lock);
    HASH_ITER(hh, rec->to_reclaim, r, tmp)
    {
        HASH_DEL(rec->to_reclaim, r);
        free(r);
    }
    HASH_ITER(hh, rec->imported_peers, p, ptmp)
    {
        HASH_DEL(rec->imported_peers, p);
        free(p);
    }
    HASH_ITER(hh, rec->peer_watch, w, wtmp)
    {
        HASH_DEL(rec->peer_watch, w);
        free(w);
    }
    HASH_ITER(hh, rec->pending, d, dtmp)
    {
        HASH_DEL(rec->pending, d);
        free(d);
    }
    rec->pending_reclaim = 0;
    evpl_mutex_unlock(&rec->lock);
    evpl_mutex_destroy(&rec->lock);
#endif /* ifndef __clang_analyzer__ */
} /* nfs_recovery_free */

/* ------------------------------------------------------------------ *
*  KV write context + grace window                                   *
* ------------------------------------------------------------------ */

struct nfs_recovery_kv_ctx {
    struct nfs_recovery *rec;
    const char          *what;
    uint8_t              key[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t             key_len;
    uint8_t              value[NFS_RECOVERY_VALUE_MAX];
    uint32_t             value_len;
};

static uint64_t
nfs_recovery_refresh_interval_ns(
    const struct nfs_recovery *rec);

/* Logged at most once per refresh interval.  Peers take this node's clients
 * over once its heartbeat has not changed for one lease, even while it keeps
 * serving them, so a failing store must be visible. */
static void
nfs_recovery_note_write_error(
    struct nfs_recovery *rec,
    const char          *what,
    int                  error)
{
    uint32_t n    = atomic_fetch_add(&rec->write_errors, 1) + 1;
    uint64_t now  = nfs_lease_now_ns();
    uint64_t next = atomic_load(&rec->next_write_error_log_ns);

    if (now >= next &&
        atomic_compare_exchange_strong(
            &rec->next_write_error_log_ns, &next,
            now + nfs_recovery_refresh_interval_ns(rec))) {
        chimera_nfs_error("NFSv4 recovery: %s write failed (error %d), %u "
                          "failed write(s) so far; peers take this node's "
                          "clients over once its heartbeat stops for one "
                          "lease", what, error, n);
    }
} /* nfs_recovery_note_write_error */

/* A backend's retry to a reclaim turned into NFS4ERR_RECLAIM_CONFLICT.  Logged
 * at most once per refresh interval, like a write error. */
static void
nfs_recovery_note_reclaim_conflict(
    struct nfs_recovery     *rec,
    const struct nfs_client *client,
    uint64_t                 age_ns,
    uint32_t                 window_s)
{
    uint64_t now  = nfs_lease_now_ns();
    uint64_t next = atomic_load(&rec->next_reclaim_conflict_log_ns);

    if (now >= next &&
        atomic_compare_exchange_strong(
            &rec->next_reclaim_conflict_log_ns, &next,
            now + nfs_recovery_refresh_interval_ns(rec))) {
        chimera_nfs_info("NFSv4 recovery: reclaim by client %llx still told "
                         "to retry %llu s after it entered the recovery set "
                         "(window %u s): answered NFS4ERR_RECLAIM_CONFLICT",
                         (unsigned long long) client->client_id,
                         (unsigned long long) (age_ns / 1000000000ULL),
                         window_s);
    }
} /* nfs_recovery_note_reclaim_conflict */

static void
nfs_recovery_kv_done(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_kv_ctx *ctx = private_data;

    if (error_code != CHIMERA_VFS_OK) {
        nfs_recovery_note_write_error(ctx->rec, ctx->what, error_code);
    }
    free(ctx);
} /* nfs_recovery_kv_done */

/* The key of node `node`'s record of `owner`: its 0x0B key, or for a record
 * read from the legacy fleet-wide band, the 0x0A key. */
static uint32_t
nfs_recovery_record_key(
    uint8_t    *buf,
    const void *owner,
    uint16_t    owner_len,
    uint16_t    node,
    bool        legacy)
{
    return legacy ? nfs_kv_client_key(buf, owner, owner_len) :
           nfs_kv_client_node_key(buf, owner, owner_len, node);
} /* nfs_recovery_record_key */

/* Delete `expected`'s record of an owner only while it still names that node
 * (and, given `boot_id`, still that boot), so a node never removes a record
 * the node wrote again after a restart, nor -- on the legacy band -- one a
 * peer has taken over.
 * Read-then-delete is not atomic: should the node rewrite the record between
 * the two, its write is lost -- until it re-persists the client, which it
 * does every half lease while the client is live (nfs_recovery_persist_due). */
struct nfs_recovery_cond_delete {
    struct chimera_vfs_thread *vfs_thread;
    uint16_t                   expected;
    bool                       check_boot;
    uint64_t                   boot_id;
    uint8_t                    key[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t                   key_len;
    void                       (*done)(
        void *arg);
    void                      *arg;
};

static void
nfs_recovery_cond_delete_finish(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_cond_delete *c = private_data;

    (void) error_code;
    if (c->done) {
        c->done(c->arg);
    }
    free(c);
} /* nfs_recovery_cond_delete_finish */

static void
nfs_recovery_cond_delete_get_cb(
    enum chimera_vfs_error error_code,
    const void            *value,
    uint32_t               value_len,
    void                  *private_data)
{
    struct nfs_recovery_cond_delete *c = private_data;
    struct nfs_recovery_record       r;

    if (error_code == CHIMERA_VFS_OK && value &&
        nfs_recovery_deserialize(value, value_len, &r, c->expected) == 0 &&
        r.owner_node == c->expected &&
        (!c->check_boot || r.boot_id == c->boot_id)) {
        chimera_vfs_delete_key(c->vfs_thread, c->key, c->key_len,
                               nfs_recovery_cond_delete_finish, c);
        return;
    }
    nfs_recovery_cond_delete_finish(CHIMERA_VFS_OK, c);
} /* nfs_recovery_cond_delete_get_cb */

static void
nfs_recovery_delete_if_owner(
    struct chimera_vfs_thread *vfs_thread,
    const void                *owner,
    uint16_t                   owner_len,
    uint16_t                   expected,
    bool                       legacy,
    const uint64_t            *boot_id,
    void (                    *done )(
        void *arg),
    void                      *arg)
{
    struct nfs_recovery_cond_delete *c = malloc(sizeof(*c));

    if (!c) {
        if (done) {
            done(arg);
        }
        return;
    }
    c->vfs_thread = vfs_thread;
    c->expected   = expected;
    c->check_boot = boot_id != NULL;
    c->boot_id    = boot_id ? *boot_id : 0;
    c->key_len    = nfs_recovery_record_key(c->key, owner, owner_len, expected,
                                            legacy);
    c->done = done;
    c->arg  = arg;
    chimera_vfs_get_key(vfs_thread, c->key, c->key_len,
                        nfs_recovery_cond_delete_get_cb, c);
} /* nfs_recovery_delete_if_owner */

/* Caller holds rec->lock.  Closes the window and retires the to_reclaim set.
 * A record that was neither reclaimed nor re-established belongs to a client
 * that did not come back: RFC 8881 section 8.4.3 lets the server drop it, and
 * dropping it is what keeps the next reboot from waiting on it again.  With
 * vfs_thread NULL (tests, and the all-reclaimed exit where nothing is owed)
 * only the in-memory set is retired. */
static void
nfs_recovery_close_grace_locked(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread,
    const char                *reason)
{
    uint32_t                    purged = 0;

    rec->in_grace     = false;
    rec->grace_end_ns = 0;
    chimera_vfs_claim_set_grace(rec->vfs ? rec->vfs->vfs_state : NULL, false);

#ifndef __clang_analyzer__
    struct nfs_recovery_record *r, *tmp;

    HASH_ITER(hh, rec->to_reclaim, r, tmp)
    {
        bool unclaimed = !r->reclaimed && !r->returned;

        if (r->returned && !r->done_sent && rec->vfs && rec->vfs->vfs_state) {
            /* The client came back to this node but did not finish reclaiming
             * through RECLAIM_COMPLETE (a 4.0 client has none).  Whatever the
             * backend kept for the session the record names and was not
             * reclaimed is dropped.  A client that did not come back, and an
             * imported record, are left to the keep time, as lock state is:
             * the notice names a session, not a node, so sending it for a
             * client still reclaiming elsewhere would drop state kept for it. */
            chimera_vfs_claim_backend_reclaim_done(
                rec->vfs->vfs_state,
                nfs_claim_session_id(r->owner_string, r->owner_len, r->verifier));
            r->done_sent = true;
        }

        /* A client that neither reclaimed nor came back loses its record.  An
         * imported record is the dead peer's: it goes either way, as a client
         * that came back is this node's now and has a record of its own here.
         * The owner and boot checks keep this from deleting a record the peer
         * has written again since restarting. */
        if (vfs_thread && (unclaimed || r->owner_node != rec->node_id)) {
            nfs_recovery_delete_if_owner(vfs_thread, r->owner_string,
                                         r->owner_len, r->owner_node,
                                         r->legacy, &r->boot_id, NULL, NULL);
        }
        if (unclaimed) {
            purged++;
        }
        HASH_DEL(rec->to_reclaim, r);
        free(r);
    }
#endif /* ifndef __clang_analyzer__ */

    rec->pending_reclaim     = 0;
    rec->unreclaimed_purged += purged;

    chimera_nfs_info(
        "NFSv4 recovery: grace window closed (%s): %u unreclaimed client "
        "record(s) purged", reason, purged);
} /* nfs_recovery_close_grace_locked */


void
nfs_recovery_begin_grace(
    struct nfs_recovery *rec,
    uint32_t             grace_time_s)
{
    evpl_mutex_lock(&rec->lock);
    if (rec->to_reclaim == NULL) {
        /* No clients to reclaim -- skip the grace window entirely so
         * normal traffic is accepted immediately. */
        rec->in_grace     = false;
        rec->grace_end_ns = 0;
    } else {
        rec->in_grace     = true;
        rec->grace_end_ns = nfs_lease_now_ns() +
            (uint64_t) grace_time_s * 1000000000ULL;
        chimera_vfs_claim_set_grace(rec->vfs ? rec->vfs->vfs_state : NULL, true);
    }
    evpl_mutex_unlock(&rec->lock);
} /* nfs_recovery_begin_grace */

void
nfs_recovery_end_grace(struct nfs_recovery *rec)
{
    evpl_mutex_lock(&rec->lock);
    if (rec->in_grace) {
        nfs_recovery_close_grace_locked(rec, NULL, "forced");
    }
    evpl_mutex_unlock(&rec->lock);
} /* nfs_recovery_end_grace */

uint32_t
nfs_recovery_session_keep_ms(
    const struct nfs_recovery *rec,
    uint32_t                   grace_time_s)
{
    return rec->persistence_disabled ? 0 : grace_time_s * 1000;
} /* nfs_recovery_session_keep_ms */

/* ------------------------------------------------------------------ *
*  persist / forget (fire-and-forget KV writes)                      *
* ------------------------------------------------------------------ */

void
nfs_recovery_persist(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    struct nfs_client         *client)
{
    struct nfs_recovery_kv_ctx *ctx;

    if (!client) {
        return;
    }
    /* Whatever the backend, a client that persists again has come back. */
    nfs_recovery_note_returned(rec, client);
    if (rec->persistence_disabled) {
        return;
    }

    ctx          = malloc(sizeof(*ctx));
    ctx->rec     = rec;
    ctx->what    = "client record";
    ctx->key_len = nfs_kv_client_node_key(ctx->key, client->owner_string,
                                          client->owner_len, rec->node_id);
    /* This node's own record of the client, from this boot of it: other nodes'
     * records of the same client are left alone, and a peer can tell when
     * this node has restarted since. */
    ctx->value_len = nfs_recovery_serialize(ctx->value, sizeof(ctx->value),
                                            client, rec->node_id,
                                            rec->current_boot_id);
    if (ctx->value_len == 0) {
        free(ctx);
        return;
    }

    atomic_store_explicit(&client->recovery_stamp_ns, nfs_lease_now_ns(),
                          memory_order_relaxed);
    chimera_vfs_put_key(vfs_thread, ctx->key, ctx->key_len,
                        ctx->value, ctx->value_len,
                        nfs_recovery_kv_done, ctx);
} /* nfs_recovery_persist */

void
nfs_recovery_forget(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    const void                *owner,
    uint16_t                   owner_len)
{
    struct nfs_recovery_record *r;
    struct nfs_recovery_record  imported     = { 0 };
    bool                        has_imported = false;

    /* Drop any matching in-memory reclaim record so a destroyed client stops
     * being reclaim-eligible (and the grace window can end). */
    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, owner, owner_len, r);
    if (r) {
        HASH_DEL(rec->to_reclaim, r);
        if (!r->reclaimed && rec->pending_reclaim) {
            rec->pending_reclaim--;
        }
        if (r->owner_node != rec->node_id) {
            imported.owner_node = r->owner_node;
            imported.legacy     = r->legacy;
            imported.boot_id    = r->boot_id;
            has_imported        = true;
        }
        free(r);
    }
    evpl_mutex_unlock(&rec->lock);

    if (rec->persistence_disabled) {
        return;
    }

    nfs_recovery_delete_if_owner(vfs_thread, owner, owner_len, rec->node_id,
                                 false, NULL, NULL, NULL);
    /* A client imported from a failed peer is this node's: the peer's record
     * of it goes too. */
    if (has_imported) {
        nfs_recovery_delete_if_owner(vfs_thread, owner, owner_len,
                                     imported.owner_node, imported.legacy,
                                     &imported.boot_id, NULL, NULL);
    }
} /* nfs_recovery_forget */

/* ------------------------------------------------------------------ *
*  refresh cadence                                                    *
* ------------------------------------------------------------------ */

static uint64_t
nfs_recovery_refresh_interval_ns(const struct nfs_recovery *rec)
{
    uint64_t half = (uint64_t) rec->lease_time_s * 1000000000ULL / 2;

    return half ? half : 1000000000ULL;
} /* nfs_recovery_refresh_interval_ns */

bool
nfs_recovery_persist_due(
    const struct nfs_recovery *rec,
    const struct nfs_client   *client,
    uint64_t                   now_ns)
{
    uint64_t stamp;

    /* A courtesy client's stamp is its old last_touch, so a rewrite adds
     * nothing; it would only keep reclaiming the record from a node the client
     * has moved to, for as long as courtesy lasts. */
    if (rec->persistence_disabled || !client->confirmed || client->expired ||
        atomic_load_explicit(&client->courtesy, memory_order_relaxed)) {
        return false;
    }
    stamp = atomic_load_explicit(&client->recovery_stamp_ns,
                                 memory_order_relaxed);
    return now_ns > stamp &&
           now_ns - stamp >= nfs_recovery_refresh_interval_ns(rec);
} /* nfs_recovery_persist_due */

bool
nfs_recovery_heartbeat_due(
    struct nfs_recovery *rec,
    uint64_t             now_ns)
{
    uint64_t next = atomic_load_explicit(&rec->next_heartbeat_ns,
                                         memory_order_relaxed);

    if (rec->persistence_disabled || now_ns < next) {
        return false;
    }
    return atomic_compare_exchange_strong(
        &rec->next_heartbeat_ns, &next,
        now_ns + nfs_recovery_refresh_interval_ns(rec));
} /* nfs_recovery_heartbeat_due */

void
nfs_recovery_heartbeat(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread)
{
    struct nfs_recovery_kv_ctx *ctx;

    if (!nfs_recovery_heartbeat_due(rec, nfs_lease_now_ns())) {
        return;
    }
    if (nfs_recovery_loading(rec)) {
        return; /* current_boot_id is not final until the load is READY */
    }

    ctx            = malloc(sizeof(*ctx));
    ctx->rec       = rec;
    ctx->what      = "heartbeat";
    ctx->key_len   = nfs_kv_epoch_key(ctx->key, rec->node_id);
    ctx->value_len = nfs_recovery_epoch_serialize(ctx->value,
                                                  rec->current_boot_id);
    chimera_vfs_put_key(vfs_thread, ctx->key, ctx->key_len,
                        ctx->value, ctx->value_len,
                        nfs_recovery_kv_done, ctx);
} /* nfs_recovery_heartbeat */

/* ------------------------------------------------------------------ *
*  cold-start load (synchronous, before the NFS listeners start)      *
* ------------------------------------------------------------------ */

/* A record the loader acts on once its scan is over (the band being iterated
 * must not be mutated mid-scan). */
struct nfs_recovery_load_item {
    struct nfs_recovery_record rec;
    uint8_t                    action;
};

enum {
    NFS_REC_ITEM_DROP_FLEET    = 0, /* stale record (0x0B, or 0x0A when legacy):
                                     * delete if still ours */
    NFS_REC_ITEM_DROP_LEGACY   = 1, /* 0x01 record not to be carried: delete */
    NFS_REC_ITEM_MIGRATE       = 2, /* 0x01 record: rewrite as 0x0B, delete */
    NFS_REC_ITEM_MIGRATE_FLEET = 3, /* own 0x0A record: rewrite as 0x0B, delete */
};

/* An owner a peer holds on the 0x0A band, as the cold start saw it. */
struct nfs_recovery_owner_seen {
    char           owner[NFS4_OPAQUE_LIMIT];
    uint16_t       owner_len;
    UT_hash_handle hh;
};

struct nfs_recovery_load_ctx {
    struct nfs_recovery            *rec;
    struct chimera_vfs_thread      *vfs_thread;
    /* The async KV layer does NOT copy keys, so every key handed to it must
     * outlive the call -- these live in this heap ctx, not on the stack. */
    uint8_t                         ekey[CHIMERA_KV_PREFIX_LEN];
    uint8_t                         fstart[CHIMERA_KV_HDR_LEN]; /* 0x0B */
    uint8_t                         lstart[CHIMERA_KV_HDR_LEN]; /* 0x0A */
    uint8_t                         start[CHIMERA_KV_PREFIX_LEN];
    /* Owners a peer had taken over on the 0x0A band: this node's 0x01 record
     * of one of them is not carried. */
    struct nfs_recovery_owner_seen *peer_owned;
    int                             outstanding;  /* KV writes not yet completed */
    bool                            scan_done;
    uint64_t                        last_alive_ns; /* previous instance's last epoch write */
    struct nfs_recovery_load_item  *items;
    uint32_t                        nitems;
    uint32_t                        items_cap;
    uint32_t                        nstale;
    uint32_t                        nmigrated;
};

void
nfs_recovery_note_store_error(
    struct nfs_recovery *rec,
    const char          *what,
    int                  error)
{
    rec->store_errors++;
    chimera_nfs_error(
        "NFSv4 recovery: cold-start %s failed (error %d); clients owed a "
        "reclaim may be refused", what, error);
} /* nfs_recovery_note_store_error */

bool
nfs_recovery_record_stale(
    const struct nfs_recovery        *rec,
    const struct nfs_recovery_record *r,
    uint64_t                          last_alive_ns)
{
    uint64_t lease_ns = (uint64_t) rec->lease_time_s * 1000000000ULL;
    uint64_t bound_ns = lease_ns + lease_ns / 2;

    if (r->last_renew_ns == 0 || last_alive_ns == 0) {
        return false;
    }
    return last_alive_ns > r->last_renew_ns &&
           last_alive_ns - r->last_renew_ns > bound_ns;
} /* nfs_recovery_record_stale */

/* One KV write issued by the loader.  Unlike nfs_recovery_kv_done it reports
 * back to the load ctx: the private vfs_thread that drives the load must not
 * be torn down while a write it issued is still in flight. */
struct nfs_recovery_load_op {
    struct nfs_recovery_load_ctx *load;
    struct nfs_recovery_kv_ctx    kv;
};

static void
nfs_recovery_load_op_done(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_load_op *op = private_data;

    /* An epoch write, or a delete (of a key that may already be gone). */
    if (error_code != CHIMERA_VFS_OK && error_code != CHIMERA_VFS_ENOENT) {
        nfs_recovery_note_write_error(op->load->rec, "cold-start", error_code);
    }
    op->load->outstanding--;
    free(op);
} /* nfs_recovery_load_op_done */

static void
nfs_recovery_load_cond_done(void *arg)
{
    struct nfs_recovery_load_ctx *ctx = arg;

    ctx->outstanding--;
} /* nfs_recovery_load_cond_done */

/* A record moving to this node's 0x0B band, from the 0x01 band or the 0x0A
 * band.  Its old key is deleted only once the new record is known to exist,
 * so a failed write or a crash in between leaves it for the next boot to
 * migrate again. */
struct nfs_recovery_migrate_op {
    struct nfs_recovery_load_ctx     *load;
    const struct nfs_recovery_record *r;
    bool                              from_fleet; /* 0x0A, not 0x01 */
    struct nfs_recovery_kv_ctx        kv;
};

static void
nfs_recovery_delete_legacy(
    struct nfs_recovery_load_ctx     *ctx,
    const struct nfs_recovery_record *r)
{
    struct nfs_recovery_load_op *op = malloc(sizeof(*op));

    op->load       = ctx;
    op->kv.key_len = nfs_kv_recovery_key(op->kv.key, ctx->rec->node_id,
                                         (const uint8_t *) r->owner_string,
                                         r->owner_len);
    ctx->outstanding++;
    chimera_vfs_delete_key(ctx->vfs_thread, op->kv.key, op->kv.key_len,
                           nfs_recovery_load_op_done, op);
} /* nfs_recovery_delete_legacy */

static void
nfs_recovery_migrate_put_cb(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_migrate_op *op  = private_data;
    struct nfs_recovery_load_ctx   *ctx = op->load;
    struct nfs_recovery            *rec = ctx->rec;

    /* EEXIST: this node already has a 0x0B record of the owner, which the
     * scan loaded -- a migration cut short.  Either way only the old copy is
     * left to delete. */
    if (error_code == CHIMERA_VFS_OK || error_code == CHIMERA_VFS_EEXIST) {
        if (error_code == CHIMERA_VFS_OK) {
            ctx->nmigrated++;
        }
        if (op->from_fleet) {
            ctx->outstanding++;
            nfs_recovery_delete_if_owner(ctx->vfs_thread, op->r->owner_string,
                                         op->r->owner_len, rec->node_id, true,
                                         &op->r->boot_id,
                                         nfs_recovery_load_cond_done, ctx);
        } else {
            nfs_recovery_delete_legacy(ctx, op->r);
        }
    } else {
        nfs_recovery_note_store_error(rec, "legacy record migration",
                                      error_code);
    }
    ctx->outstanding--;
    free(op);
} /* nfs_recovery_migrate_put_cb */

static void
nfs_recovery_load_defer(
    struct nfs_recovery_load_ctx     *ctx,
    const struct nfs_recovery_record *r,
    uint8_t                           action)
{
    if (ctx->nitems == ctx->items_cap) {
        ctx->items_cap = ctx->items_cap ? ctx->items_cap * 2 : 8;
        ctx->items     = realloc(ctx->items,
                                 ctx->items_cap * sizeof(*ctx->items));
        chimera_nfs_abort_if(ctx->items == NULL,
                             "recovery load item list realloc failed");
    }
    memcpy(&ctx->items[ctx->nitems].rec, r, sizeof(*r));
    ctx->items[ctx->nitems].action = action;
    ctx->nitems++;
} /* nfs_recovery_load_defer */

/* Add a loaded record to to_reclaim unless the owner is already there.  Takes
 * ownership of r; returns false (and frees r) on a duplicate.  With
 * `import` (a failover import), a newer generation of the owner's record (its
 * node restarted and wrote it again) replaces the entry and is owed a reclaim
 * afresh, and an entry already there takes the import's time as its latest
 * entry either way. */
static bool
nfs_recovery_add_loaded(
    struct nfs_recovery        *rec,
    struct nfs_recovery_record *r,
    bool                        import)
{
    struct nfs_recovery_record *existing;
    bool                        replaced = false;
    uint64_t                    now;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, r->owner_string, r->owner_len, existing);
    if (existing) {
        if (import &&
            (existing->owner_node != r->owner_node ||
             existing->boot_id != r->boot_id) &&
            r->last_renew_ns > existing->last_renew_ns) {
            if (existing->reclaimed) {
                rec->pending_reclaim++;
            }
            existing->owner_node     = r->owner_node;
            existing->boot_id        = r->boot_id;
            existing->verifier       = r->verifier;
            existing->client_id_hint = r->client_id_hint;
            existing->last_renew_ns  = r->last_renew_ns;
            existing->legacy         = r->legacy;
            existing->reclaimed      = false;
            existing->returned       = false;
            existing->done_sent      = false;
            replaced                 = true;
        }
        /* An import is a new entry, newer record or not: the client is now
         * also waiting on a node that stopped after its first entry. */
        if (import) {
            now = nfs_lease_now_ns();
            if (now > existing->entered_ns) {
                existing->entered_ns = now;
            }
        }
        evpl_mutex_unlock(&rec->lock);
        free(r);
        return replaced;
    }
    r->entered_ns = nfs_lease_now_ns();
    HASH_ADD_KEYPTR(hh, rec->to_reclaim, r->owner_string, r->owner_len, r);
    rec->pending_reclaim++;
    evpl_mutex_unlock(&rec->lock);
    return true;
} /* nfs_recovery_add_loaded */

static void
nfs_recovery_finalize_load(
    struct nfs_recovery *rec,
    uint32_t             migrated)
{
    uint32_t loaded;
    bool     in_grace;

    /* Open the window only when somebody is owed a reclaim (the same rule
     * nfs_recovery_begin_grace applies at shared init, when the set is
     * necessarily empty). */
    nfs_recovery_begin_grace(rec, rec->grace_time_s);

    evpl_mutex_lock(&rec->lock);
    loaded   = HASH_COUNT(rec->to_reclaim);
    in_grace = rec->in_grace;
    evpl_mutex_unlock(&rec->lock);

    /* Assertable marker for cross-reboot tests + operational visibility.  The
     * "cold-start load complete: <n>" head is parsed by the KVM reboot test,
     * and the text through "grace <state>" by the pynfs cold-restart test. */
    chimera_nfs_info(
        "NFSv4 recovery: cold-start load complete: %u client record(s) "
        "reloaded, %u stale record(s) purged, grace %s, %u legacy record(s) "
        "migrated (boot_id %lu)%s",
        loaded, rec->stale_purged, in_grace ? "active" : "skipped", migrated,
        (unsigned long) rec->current_boot_id,
        rec->store_errors ? " -- WITH STORE ERRORS, see above" : "");

    /* The epoch was just written; the first heartbeat is due one interval on. */
    atomic_store(&rec->next_heartbeat_ns,
                 nfs_lease_now_ns() + nfs_recovery_refresh_interval_ns(rec));

    atomic_store_explicit(&rec->load_state, NFS_REC_LOAD_READY,
                          memory_order_release);
} /* nfs_recovery_finalize_load */

static int
nfs_recovery_scan_cb(
    const void *key,
    uint32_t    key_len,
    const void *value,
    uint32_t    value_len,
    void       *private_data)
{
    struct nfs_recovery_load_ctx *ctx = private_data;
    struct nfs_recovery          *rec = ctx->rec;
    struct nfs_recovery_record   *r;

    /* Keys are returned in order; stop once we leave the per-client-and-node
     * band (the 3-byte type header). */
    if (key_len < CHIMERA_KV_HDR_LEN ||
        memcmp(key, ctx->fstart, CHIMERA_KV_HDR_LEN) != 0) {
        return 1;
    }

    r = calloc(1, sizeof(*r));
    if (nfs_recovery_deserialize(value, value_len, r, rec->node_id) != 0 ||
        r->owner_node != rec->node_id) {
        /* Corrupt, or a peer's record: a live peer serves the client, and a
         * dead peer's is imported when it fails over
         * (nfs_recovery_import_peer). */
        free(r);
        return 0;
    }

    if (nfs_recovery_record_stale(rec, r, ctx->last_alive_ns)) {
        /* Lease lapsed before the crash: not owed a reclaim.  Deleting during
         * the scan would mutate the band being iterated, so delete once the
         * scan has completed. */
        nfs_recovery_load_defer(ctx, r, NFS_REC_ITEM_DROP_FLEET);
        ctx->nstale++;
        free(r);
        return 0;
    }

    nfs_recovery_add_loaded(rec, r, false);
    return 0;
} /* nfs_recovery_scan_cb */

/* The fleet-wide 0x0A band written by older builds: load this node's records
 * as before and move them to its 0x0B band.  A peer's are left for the peer
 * to move at its next start, or for a failover import to read; the owners a
 * peer holds there are noted for the 0x01 scan. */
static int
nfs_recovery_fleet_scan_cb(
    const void *key,
    uint32_t    key_len,
    const void *value,
    uint32_t    value_len,
    void       *private_data)
{
    struct nfs_recovery_load_ctx   *ctx = private_data;
    struct nfs_recovery            *rec = ctx->rec;
    struct nfs_recovery_record     *r;
    struct nfs_recovery_owner_seen *seen;

    if (key_len < CHIMERA_KV_HDR_LEN ||
        memcmp(key, ctx->lstart, CHIMERA_KV_HDR_LEN) != 0) {
        return 1;
    }

    r = calloc(1, sizeof(*r));
    if (nfs_recovery_deserialize(value, value_len, r, rec->node_id) != 0) {
        free(r);
        return 0;
    }
    r->legacy = true;

    if (r->owner_node != rec->node_id) {
        seen = calloc(1, sizeof(*seen));
        if (seen) {
            seen->owner_len = r->owner_len;
            memcpy(seen->owner, r->owner_string, r->owner_len);
            HASH_ADD(hh, ctx->peer_owned, owner, seen->owner_len, seen);
        }
        free(r);
        return 0;
    }

    if (nfs_recovery_record_stale(rec, r, ctx->last_alive_ns)) {
        nfs_recovery_load_defer(ctx, r, NFS_REC_ITEM_DROP_FLEET);
        ctx->nstale++;
        free(r);
        return 0;
    }

    /* Defer before handing r to the set (which may free it).  An owner that
     * already has a 0x0B record -- a migration cut short -- only needs its old
     * copy deleted. */
    nfs_recovery_load_defer(ctx, r, NFS_REC_ITEM_MIGRATE_FLEET);
    if (!nfs_recovery_add_loaded(rec, r, false)) {
        ctx->items[ctx->nitems - 1].action = NFS_REC_ITEM_DROP_FLEET;
    }
    return 0;
} /* nfs_recovery_fleet_scan_cb */

/* The legacy per-node band (CHIMERA_KV_TYPE_NFS4_RECOVERY) written by older
 * builds: load this node's records as before and move them to its 0x0B band,
 * so a later failover can find them. */
static int
nfs_recovery_legacy_scan_cb(
    const void *key,
    uint32_t    key_len,
    const void *value,
    uint32_t    value_len,
    void       *private_data)
{
    struct nfs_recovery_load_ctx   *ctx = private_data;
    struct nfs_recovery            *rec = ctx->rec;
    struct nfs_recovery_record     *r;

    if (key_len < CHIMERA_KV_PREFIX_LEN ||
        memcmp(key, ctx->start, CHIMERA_KV_PREFIX_LEN) != 0) {
        return 1;
    }

    struct nfs_recovery_owner_seen *seen;

    r = calloc(1, sizeof(*r));
    if (nfs_recovery_deserialize(value, value_len, r, rec->node_id) != 0) {
        free(r);
        return 0;
    }
    r->owner_node = rec->node_id;

    if (nfs_recovery_record_stale(rec, r, ctx->last_alive_ns)) {
        nfs_recovery_load_defer(ctx, r, NFS_REC_ITEM_DROP_LEGACY);
        ctx->nstale++;
        free(r);
        return 0;
    }

    /* A peer took the client over on the 0x0A band while this node was down
     * or still on an older build: it is not owed a reclaim here. */
    HASH_FIND(hh, ctx->peer_owned, r->owner_string, r->owner_len, seen);
    if (seen) {
        nfs_recovery_load_defer(ctx, r, NFS_REC_ITEM_DROP_LEGACY);
        free(r);
        return 0;
    }

    /* Defer before handing r to the set (which may free it).  A legacy record
     * whose owner already has a fleet record -- a migration cut short -- only
     * needs its legacy copy deleted. */
    nfs_recovery_load_defer(ctx, r, NFS_REC_ITEM_MIGRATE);
    if (!nfs_recovery_add_loaded(rec, r, false)) {
        ctx->items[ctx->nitems - 1].action = NFS_REC_ITEM_DROP_LEGACY;
    }
    return 0;
} /* nfs_recovery_legacy_scan_cb */

static void
nfs_recovery_legacy_scan_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_load_ctx *ctx = private_data;
    struct nfs_recovery          *rec = ctx->rec;

    if (error_code != CHIMERA_VFS_OK) {
        nfs_recovery_note_store_error(rec, "legacy record scan", error_code);
    }

    /* Both scans are over, so the bands can be mutated. */
    for (uint32_t i = 0; i < ctx->nitems; i++) {
        struct nfs_recovery_record     *r = &ctx->items[i].rec;
        struct nfs_recovery_migrate_op *op;

        if (ctx->items[i].action == NFS_REC_ITEM_DROP_FLEET) {
            ctx->outstanding++;
            nfs_recovery_delete_if_owner(ctx->vfs_thread, r->owner_string,
                                         r->owner_len, rec->node_id, r->legacy,
                                         &r->boot_id,
                                         nfs_recovery_load_cond_done, ctx);
            continue;
        }

        if (ctx->items[i].action == NFS_REC_ITEM_MIGRATE ||
            ctx->items[i].action == NFS_REC_ITEM_MIGRATE_FLEET) {
            /* Never over this node's own 0x0B record, which the scan has
             * loaded and which is the newer of the two. */
            op             = malloc(sizeof(*op));
            op->load       = ctx;
            op->r          = r;
            op->from_fleet = ctx->items[i].action == NFS_REC_ITEM_MIGRATE_FLEET;
            op->kv.key_len = nfs_kv_client_node_key(op->kv.key, r->owner_string,
                                                    r->owner_len, rec->node_id);
            op->kv.value_len = nfs_recovery_encode(
                op->kv.value, sizeof(op->kv.value), r->boot_id, r->verifier,
                r->client_id_hint, r->last_renew_ns, rec->node_id,
                r->owner_string, r->owner_len);
            ctx->outstanding++;
            chimera_vfs_put_key_if_absent(ctx->vfs_thread, op->kv.key,
                                          op->kv.key_len, op->kv.value,
                                          op->kv.value_len,
                                          nfs_recovery_migrate_put_cb, op);
            continue;
        }

        nfs_recovery_delete_legacy(ctx, r);
    }
    rec->stale_purged = ctx->nstale;

    /* The confirmed-client identity set is loaded, so EXCHANGE_ID can resolve a
     * returning owner to its original clientid.  4.1 sessions + reply slots are
     * NOT bulk-reloaded here -- they are keyed by sessionid (not node) and
     * reconstructed lazily, the first time a client presents an unknown
     * sessionid to this node (nfs4_drc_session_hydrate), which also covers a
     * client that failed over from a peer. */
    ctx->scan_done = true;
} /* nfs_recovery_legacy_scan_complete */

static void
nfs_recovery_fleet_scan_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_load_ctx *ctx = private_data;
    struct nfs_recovery          *rec = ctx->rec;

    if (error_code != CHIMERA_VFS_OK) {
        nfs_recovery_note_store_error(rec, "fleet record scan", error_code);
    }

    nfs_kv_node_prefix(ctx->start, CHIMERA_KV_TYPE_NFS4_RECOVERY, rec->node_id);
    chimera_vfs_search_keys(ctx->vfs_thread,
                            ctx->start, CHIMERA_KV_PREFIX_LEN,
                            NULL, 0, 0,
                            nfs_recovery_legacy_scan_cb,
                            nfs_recovery_legacy_scan_complete,
                            ctx);
} /* nfs_recovery_fleet_scan_complete */

static void
nfs_recovery_scan_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_load_ctx *ctx = private_data;
    struct nfs_recovery          *rec = ctx->rec;

    if (error_code != CHIMERA_VFS_OK) {
        /* An empty band completes with OK and no callbacks; anything else
         * means records may be missing from to_reclaim. */
        nfs_recovery_note_store_error(rec, "record scan", error_code);
    }

    /* The 0x0A band older builds wrote, before the 0x01 band: a peer that
     * holds an owner there has taken it over from this node's 0x01 record. */
    nfs_kv_type_prefix(ctx->lstart, CHIMERA_KV_TYPE_NFS4_CLIENT);
    chimera_vfs_search_keys(ctx->vfs_thread,
                            ctx->lstart, CHIMERA_KV_HDR_LEN,
                            NULL, 0, 0,
                            nfs_recovery_fleet_scan_cb,
                            nfs_recovery_fleet_scan_complete,
                            ctx);
} /* nfs_recovery_scan_complete */

static void
nfs_recovery_epoch_cb(
    enum chimera_vfs_error error_code,
    const void            *value,
    uint32_t               value_len,
    void                  *private_data)
{
    struct nfs_recovery_load_ctx *ctx  = private_data;
    struct nfs_recovery          *rec  = ctx->rec;
    uint64_t                      prev = 0;
    uint64_t                      now;
    struct nfs_recovery_load_op  *op;

    now = nfs_recovery_fresh_boot_id();
    if (error_code == CHIMERA_VFS_OK && value &&
        nfs_recovery_epoch_deserialize(value, value_len, &prev,
                                       &ctx->last_alive_ns) == 0) {
        /* Bump strictly past the prior boot epoch. */
        rec->current_boot_id = (prev >= now) ? prev + 1 : now;
    } else {
        if (error_code != CHIMERA_VFS_OK && error_code != CHIMERA_VFS_ENOENT) {
            /* A store that has never been written answers ENOENT; anything
             * else is a read that failed, and the boot epoch will not be
             * strictly ordered after the previous one. */
            nfs_recovery_note_store_error(rec, "epoch read", error_code);
        }
        rec->current_boot_id = now;
        ctx->last_alive_ns   = 0; /* no heartbeat on record: keep everything */
    }
    rec->prev_alive_ns = ctx->last_alive_ns;

    /* Write the new epoch so the next restart bumps again. */
    op               = malloc(sizeof(*op));
    op->load         = ctx;
    op->kv.key_len   = nfs_kv_epoch_key(op->kv.key, rec->node_id);
    op->kv.value_len = nfs_recovery_epoch_serialize(op->kv.value,
                                                    rec->current_boot_id);
    ctx->outstanding++;
    chimera_vfs_put_key(ctx->vfs_thread, op->kv.key, op->kv.key_len,
                        op->kv.value, op->kv.value_len,
                        nfs_recovery_load_op_done, op);

    /* Scan the per-client-and-node band with no end key (flags 0): the KV
     * search returns key-ordered results on every backend, so
     * nfs_recovery_scan_cb stops when the type header changes.  The owning
     * node in each value keeps a node from reloading a peer's records.  The
     * older 0x0A and 0x01 bands are scanned next (nfs_recovery_scan_complete). */
    nfs_kv_type_prefix(ctx->fstart, CHIMERA_KV_TYPE_NFS4_CLIENT_NODE);
    chimera_vfs_search_keys(ctx->vfs_thread,
                            ctx->fstart, CHIMERA_KV_HDR_LEN,
                            NULL, 0, 0,
                            nfs_recovery_scan_cb,
                            nfs_recovery_scan_complete,
                            ctx);
} /* nfs_recovery_epoch_cb */

void
nfs_recovery_cold_start(struct nfs_recovery *rec)
{
    struct evpl                  *evpl;
    struct nfs_recovery_load_ctx *ctx;
    uint32_t                      ekey_len;
    int                           expected = NFS_REC_LOAD_IDLE;

    if (!atomic_compare_exchange_strong(&rec->load_state, &expected,
                                        NFS_REC_LOAD_RUNNING)) {
        return; /* already loaded */
    }

    if (rec->persistence_disabled) {
        /* Nothing survives a restart on this backend; nfs_recovery_load
         * already said so. */
        atomic_store_explicit(&rec->load_state, NFS_REC_LOAD_READY,
                              memory_order_release);
        return;
    }
    if (rec->vfs == NULL) {
        /* Unit-test harness: persistence on, no store to read. */
        nfs_recovery_finalize_load(rec, 0);
        return;
    }

    chimera_nfs_info(
        "NFSv4 recovery: reloading persisted client records from KV backend "
        "'%s' before accepting connections", rec->vfs->kv_module->name);

    evpl            = evpl_create(NULL);
    ctx             = calloc(1, sizeof(*ctx));
    ctx->rec        = rec;
    ctx->vfs_thread = chimera_vfs_thread_init(evpl, rec->vfs);

    ekey_len = nfs_kv_epoch_key(ctx->ekey, rec->node_id);
    chimera_vfs_get_key(ctx->vfs_thread, ctx->ekey, ekey_len,
                        nfs_recovery_epoch_cb, ctx);

    /* Same drive loop as chimera_server_create_share(): the KV operations run
     * on the delegation pool and complete on this private loop.  A backend
     * that never answers holds the server here, exactly as an unanswered
     * mount would -- serving NFSv4 without knowing who may reclaim is worse. */
    while (!ctx->scan_done || ctx->outstanding > 0) {
        evpl_continue(evpl);
    }

    nfs_recovery_finalize_load(rec, ctx->nmigrated);

    chimera_vfs_thread_destroy(ctx->vfs_thread);
    evpl_destroy(evpl);
#ifndef __clang_analyzer__
    {
        struct nfs_recovery_owner_seen *seen, *stmp;

        HASH_ITER(hh, ctx->peer_owned, seen, stmp)
        {
            HASH_DEL(ctx->peer_owned, seen);
            free(seen);
        }
    }
#endif /* ifndef __clang_analyzer__ */
    free(ctx->items);
    free(ctx);
} /* nfs_recovery_cold_start */

/* ------------------------------------------------------------------ *
*  OPEN gate + reclaim bookkeeping                                   *
* ------------------------------------------------------------------ */

bool
nfs_recovery_loading(struct nfs_recovery *rec)
{
    if (rec->persistence_disabled) {
        return false;
    }
    return atomic_load_explicit(&rec->load_state, memory_order_acquire) !=
           NFS_REC_LOAD_READY;
} /* nfs_recovery_loading */

uint64_t
nfs_recovery_prev_alive_s(const struct nfs_recovery *rec)
{
    return rec->prev_alive_ns / 1000000000ULL;
} /* nfs_recovery_prev_alive_s */

/* The grace window as a request sees it: open, or the cold-start load still
 * in flight (acts as open, so a reclaim that races its record load is not
 * refused).  *load_ready, if given, says whether the load has settled. */
static bool
nfs_recovery_window_open(
    struct nfs_recovery *rec,
    bool                *load_ready)
{
    bool in_grace;
    bool ready;
    int  ls;

    ls = atomic_load_explicit(&rec->load_state, memory_order_acquire);

    evpl_mutex_lock(&rec->lock);
    in_grace = rec->in_grace;
    evpl_mutex_unlock(&rec->lock);

    ready = rec->persistence_disabled || ls == NFS_REC_LOAD_READY;
    if (load_ready) {
        *load_ready = ready;
    }
    return in_grace || !ready;
} /* nfs_recovery_window_open */

void
nfs_recovery_claims_lost(
    struct nfs_recovery *rec,
    uint64_t             reported_ns)
{
    uint64_t now = nfs_lease_now_ns();
    uint64_t end = reported_ns + (uint64_t) rec->grace_time_s * 1000000000ULL;
    bool     was_open;
    bool     moved;

    evpl_mutex_lock(&rec->lock);
    was_open = rec->claims_lost_until_ns > now;
    moved    = end > now && rec->claims_lost_until_ns < end;
    if (moved) {
        rec->claims_lost_until_ns = end;
    }
    evpl_mutex_unlock(&rec->lock);

    if (moved) {
        chimera_nfs_info("NFSv4 recovery: backend claims may be lost; "
                         "non-reclaim LOCK and LOCKT get NFS4ERR_GRACE for %llus (%s)",
                         (unsigned long long) ((end - now) / 1000000000ULL),
                         was_open ? "extended" : "opened");
    }
} /* nfs_recovery_claims_lost */

/* Whether the claims-lost window (nfs_recovery_claims_lost) is open. */
static bool
nfs_recovery_claims_lost_open(struct nfs_recovery *rec)
{
    uint64_t now = nfs_lease_now_ns();
    bool     open;

    evpl_mutex_lock(&rec->lock);
    open = now < rec->claims_lost_until_ns;
    evpl_mutex_unlock(&rec->lock);
    return open;
} /* nfs_recovery_claims_lost_open */

nfsstat4
nfs_recovery_op_check(
    struct nfs_recovery     *rec,
    const struct nfs_client *client,
    enum nfs_recovery_op     op,
    bool                     is_reclaim,
    bool                     session_backend)
{
    bool load_ready;
    bool in_grace = nfs_recovery_window_open(rec, &load_ready);

    /* Whether this client failed over from another node is not decided yet
     * (nfs_recovery_check_owner): a reclaim refused now could have been owed,
     * so the client retries it. */
    if (is_reclaim && client &&
        nfs_recovery_owner_pending(rec, client->owner_string, client->owner_len)) {
        return NFS4ERR_DELAY;
    }

    /* A backend may have dropped ranges it kept for clients that have not
     * reclaimed yet, wherever they reclaim: a lock served now could take one
     * of them, in grace or not, whatever the file's backend. */
    if (!is_reclaim &&
        (op == NFS_RECOVERY_OP_LOCK || op == NFS_RECOVERY_OP_LOCKT) &&
        nfs_recovery_claims_lost_open(rec)) {
        return NFS4ERR_GRACE;
    }

    /* RFC 7530 §9.6.2: during grace a non-reclaim request is served only if
     * it cannot conflict with an impending reclaim.  A session backend holds
     * byte-range conflicts across nodes, so it answers LOCK and LOCKT itself
     * (a conflict there is NFS4ERR_GRACE, nfs_recovery_conflict_is_grace),
     * and its locks are advisory, so I/O conflicts with no reclaim.  Every
     * OPEN is refused: share reservations conflict both ways, so an open
     * served now, with or without deny bits, could conflict with a reclaim
     * OPEN not made yet. */
    if (in_grace && !is_reclaim) {
        if (session_backend && op != NFS_RECOVERY_OP_OPEN) {
            return NFS4_OK;
        }
        return NFS4ERR_GRACE;
    }
    if (!in_grace && is_reclaim) {
        return NFS4ERR_NO_GRACE;
    }

    /* RFC 7530 §9.6.3.1: a CLAIM_PREVIOUS reclaim is only valid for state this
     * client actually held before the server restart.  The to_reclaim set is
     * the authoritative list of clients with persisted pre-reboot state; a
     * reclaim from a client absent from it is bogus and MUST be rejected with
     * NFS4ERR_RECLAIM_BAD rather than silently fabricating share state.
     *
     * Only enforced once the cold-start load is READY (to_reclaim fully
     * populated) -- while the load is still in flight a reclaim that races its
     * record load must not be refused (nfs_recovery_window_open treats the
     * load as in grace, and this leg is skipped until it has completed).
     * When persistence is disabled to_reclaim is empty and in_grace is never
     * set, so this leg is unreachable on the default memkv backend. */
    if (in_grace && is_reclaim && load_ready && client) {
        struct nfs_recovery_record *r;
        bool                        reclaimed;

        evpl_mutex_lock(&rec->lock);
        HASH_FIND(hh, rec->to_reclaim, client->owner_string,
                  client->owner_len, r);
        reclaimed = r && r->reclaimed;
        evpl_mutex_unlock(&rec->lock);

        if (!r) {
            return NFS4ERR_RECLAIM_BAD;
        }

        /* RFC 8881 §18.51.3: once this client has declared reclaim complete
         * the server MUST NOT let it reclaim any more state, even though the
         * server-wide grace window is still open because some *other* client
         * has not finished.  Grace is a per-client obligation that this client
         * has already retired. */
        if (reclaimed) {
            return NFS4ERR_NO_GRACE;
        }
    }

    return NFS4_OK;
} /* nfs_recovery_op_check */

bool
nfs_recovery_in_grace(struct nfs_recovery *rec)
{
    return nfs_recovery_window_open(rec, NULL);
} /* nfs_recovery_in_grace */

bool
nfs_recovery_conflict_is_grace(
    struct nfs_recovery *rec,
    bool                 session_backend)
{
    return (session_backend && nfs_recovery_in_grace(rec)) ||
           nfs_recovery_claims_lost_open(rec);
} /* nfs_recovery_conflict_is_grace */

bool
nfs_recovery_reclaim_window_passed(
    struct nfs_recovery     *rec,
    const struct nfs_client *client,
    uint32_t                 window_s)
{
    struct nfs_recovery_record *r;
    uint64_t                    age_ns = 0;
    bool                        passed = false;

    if (!window_s || !client) {
        return false;
    }

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, client->owner_string, client->owner_len, r);
    if (r) {
        age_ns = nfs_lease_now_ns() - r->entered_ns;
        passed = age_ns >= (uint64_t) window_s * 1000000000ULL;
    }
    evpl_mutex_unlock(&rec->lock);

    if (passed) {
        nfs_recovery_note_reclaim_conflict(rec, client, age_ns, window_s);
    }
    return passed;
} /* nfs_recovery_reclaim_window_passed */

/* Caller holds rec->lock.  Marks r reclaimed; for a record imported from a
 * failed peer, fills *peer with what identifies the peer's record of the
 * client, which the caller deletes once the lock is dropped. */
static bool
nfs_recovery_mark_reclaimed_locked(
    struct nfs_recovery        *rec,
    struct nfs_recovery_record *r,
    struct nfs_recovery_record *peer)
{
    bool imported = r->owner_node != rec->node_id;

    r->reclaimed = true;
    if (rec->pending_reclaim) {
        rec->pending_reclaim--;
    }
    if (imported) {
        peer->owner_node = r->owner_node;
        peer->legacy     = r->legacy;
        peer->boot_id    = r->boot_id;
        peer->owner_len  = r->owner_len;
        memcpy(peer->owner_string, r->owner_string, r->owner_len);
    }
    return imported;
} /* nfs_recovery_mark_reclaimed_locked */

void
nfs_recovery_reclaim_complete(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread,
    const struct nfs_client   *client)
{
    struct nfs_recovery_record  *r;
    struct nfs_recovery_record   peer;
    struct nfs_recovery_pending *d;
    bool                         loading;
    bool                         imported = false;
    uint64_t                     old_id   = 0;
    uint64_t                     done_id  = 0;

    if (!client) {
        return;
    }

    /* Same guard as in nfs_recovery_sweep_once: while a load is in flight,
     * pending_reclaim counts only the clients streamed in so far, so a zero
     * count does not mean everyone has reclaimed.  The load completes in
     * nfs_server_start before any listener exists, so no request can reach
     * this path mid-load today; the guard defends against a future caller
     * that serves before the load.  Retire the record either way, but honour
     * the zero count only once the load is READY. */
    loading = nfs_recovery_loading(rec);

    evpl_mutex_lock(&rec->lock);
    /* Its failover is still being decided: should its record be imported
     * afterwards, it has already finished reclaiming (nfs_recovery_check_owner
     * marks it then). */
    HASH_FIND(hh, rec->pending, client->owner_string, client->owner_len, d);
    if (d) {
        d->rc_seen = true;
    }
    HASH_FIND(hh, rec->to_reclaim, client->owner_string, client->owner_len, r);
    if (r && !r->reclaimed) {
        imported = nfs_recovery_mark_reclaimed_locked(rec, r, &peer);
        /* A client that came back with a new verifier has a new claim session;
         * the one the record names is over once the client is done reclaiming. */
        if (r->verifier != client->verifier) {
            old_id = nfs_claim_session_id(r->owner_string, r->owner_len,
                                          r->verifier);
        }
        r->done_sent = true;
        if (r->verifier == client->verifier) {
            done_id = client->claim_session_id;
        }
        if (rec->pending_reclaim == 0 && !loading && !rec->imports_in_flight) {
            nfs_recovery_close_grace_locked(rec, NULL, "all clients reclaimed");
        }
    }
    evpl_mutex_unlock(&rec->lock);

    if (old_id && old_id != client->claim_session_id &&
        rec->vfs && rec->vfs->vfs_state) {
        chimera_vfs_claim_backend_session_end(rec->vfs->vfs_state, old_id);
    }
    if (done_id && rec->vfs && rec->vfs->vfs_state) {
        chimera_vfs_claim_backend_reclaim_done(rec->vfs->vfs_state, done_id);
    }
    /* The client is this node's now: the failed peer's record of it goes,
     * while it still names the boot that was imported. */
    if (imported && vfs_thread && !rec->persistence_disabled) {
        nfs_recovery_delete_if_owner(vfs_thread, peer.owner_string,
                                     peer.owner_len, peer.owner_node,
                                     peer.legacy, &peer.boot_id, NULL, NULL);
    }
} /* nfs_recovery_reclaim_complete */

/* An imported client still owed a reclaim, whose record is re-read to see
 * whether another node has taken it over. */
struct nfs_recovery_owner_check {
    struct nfs_recovery             *rec;
    struct nfs_recovery_owner_check *next;
    uint16_t                         expected; /* the peer it was imported from */
    bool                             legacy;   /* the peer's record is on 0x0A */
    uint64_t                         boot_id;  /* the boot that wrote it */
    uint16_t                         owner_len;
    uint8_t                          owner[NFS4_OPAQUE_LIMIT];
    uint8_t                          key[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t                         key_len;
};

/* Claims the current owner-check slot; true for one caller per interval. */
static bool
nfs_recovery_owner_check_due(
    struct nfs_recovery *rec,
    uint64_t             now)
{
    uint64_t next = atomic_load(&rec->next_owner_check_ns);

    return !rec->persistence_disabled && now >= next &&
           atomic_compare_exchange_strong(
        &rec->next_owner_check_ns, &next,
        now + nfs_recovery_refresh_interval_ns(rec));
} /* nfs_recovery_owner_check_due */

/* Caller holds rec->lock. */
static struct nfs_recovery_owner_check *
nfs_recovery_owner_checks_locked(struct nfs_recovery *rec)
{
    struct nfs_recovery_owner_check *list = NULL;

#ifndef __clang_analyzer__
    struct nfs_recovery_owner_check *c;
    struct nfs_recovery_record      *r, *tmp;

    HASH_ITER(hh, rec->to_reclaim, r, tmp)
    {
        if (r->reclaimed || r->owner_node == rec->node_id) {
            continue;
        }
        c = malloc(sizeof(*c));
        if (!c) {
            break;
        }
        c->rec       = rec;
        c->expected  = r->owner_node;
        c->legacy    = r->legacy;
        c->boot_id   = r->boot_id;
        c->owner_len = r->owner_len;
        memcpy(c->owner, r->owner_string, r->owner_len);
        c->key_len = nfs_recovery_record_key(c->key, c->owner, c->owner_len,
                                             c->expected, c->legacy);
        c->next = list;
        list    = c;
    }
#endif /* ifndef __clang_analyzer__ */
    return list;
} /* nfs_recovery_owner_checks_locked */

/* The failed peer's record of the client gone, or rewritten, means it was
 * settled elsewhere: another survivor it reclaimed on deleted it, or the peer
 * restarted and the client went back to it.  On the legacy band, a record
 * owned by a third node means the same.  The client is owed nothing here, and
 * without this, with several survivors, the window would only ever close at
 * its deadline.  A read that fails proves nothing. */
static void
nfs_recovery_owner_check_cb(
    enum chimera_vfs_error error_code,
    const void            *value,
    uint32_t               value_len,
    void                  *private_data)
{
    struct nfs_recovery_owner_check *c   = private_data;
    struct nfs_recovery             *rec = c->rec;
    struct nfs_recovery_record       stored, *r;
    bool                             settled = false;

    if (error_code == CHIMERA_VFS_ENOENT ||
        (error_code == CHIMERA_VFS_OK && !value)) {
        settled = true;
    } else if (error_code == CHIMERA_VFS_OK &&
               nfs_recovery_deserialize(value, value_len, &stored, 0) == 0) {
        settled = c->legacy ?
            (stored.owner_node != c->expected && stored.owner_node != rec->node_id) :
            stored.boot_id != c->boot_id;
    }

    if (settled) {
        evpl_mutex_lock(&rec->lock);
        HASH_FIND(hh, rec->to_reclaim, c->owner, c->owner_len, r);
        if (r && !r->reclaimed && r->owner_node == c->expected) {
            r->reclaimed = true;
            if (rec->pending_reclaim) {
                rec->pending_reclaim--;
            }
            if (rec->in_grace && rec->pending_reclaim == 0 &&
                !rec->imports_in_flight && !nfs_recovery_loading(rec)) {
                nfs_recovery_close_grace_locked(
                    rec, NULL, "remaining clients reclaimed on other nodes");
            }
        }
        evpl_mutex_unlock(&rec->lock);
    }
    free(c);
} /* nfs_recovery_owner_check_cb */

void
nfs_recovery_sweep_once(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread)
{
    struct nfs_recovery_owner_check *checks = NULL, *c;
    uint64_t                         now;
    bool                             loading;

    /* While a load is in flight, pending_reclaim counts only the clients
     * streamed in so far; a tick reading that zero as "every client has
     * reclaimed" would close a window that had not started, and the
     * CLAIM_PREVIOUS arriving once the records do load would be refused
     * NFS4ERR_NO_GRACE.  The load completes in nfs_server_start before any
     * listener exists, so today no tick can land mid-load; the guard defends
     * against a future caller that serves before the load.  While loading,
     * only the grace_end_ns deadline may end the window.  load_state is read
     * outside rec->lock exactly as nfs_recovery_op_check reads it: it is
     * atomic, and the helper answers false when persistence is disabled
     * (memkv), where in_grace is never set anyway. */
    loading = nfs_recovery_loading(rec);

    /* The peers that returning clients wait on. */
    if (vfs_thread && !loading) {
        nfs_recovery_peer_poll(rec, vfs_thread);
    }

    evpl_mutex_lock(&rec->lock);
    if (!rec->in_grace || rec->imports_in_flight) {
        /* An import scan's records must not be purged before it reopens
         * or extends the window. */
        evpl_mutex_unlock(&rec->lock);
        return;
    }
    now = nfs_lease_now_ns();
    if (now >= rec->grace_end_ns) {
        nfs_recovery_close_grace_locked(rec, vfs_thread, "deadline");
    } else if (rec->pending_reclaim == 0 && !loading) {
        nfs_recovery_close_grace_locked(rec, NULL, "all clients reclaimed");
    } else if (vfs_thread && nfs_recovery_owner_check_due(rec, now)) {
        checks = nfs_recovery_owner_checks_locked(rec);
    }
    evpl_mutex_unlock(&rec->lock);

    while (checks) {
        c      = checks;
        checks = c->next;
        chimera_vfs_get_key(vfs_thread, c->key, c->key_len,
                            nfs_recovery_owner_check_cb, c);
    }
} /* nfs_recovery_sweep_once */

void
nfs_recovery_note_returned(
    struct nfs_recovery     *rec,
    const struct nfs_client *client)
{
    struct nfs_recovery_record *r;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, client->owner_string, client->owner_len, r);
    if (r) {
        r->returned = true;
    }
    evpl_mutex_unlock(&rec->lock);
} /* nfs_recovery_note_returned */

/* ------------------------------------------------------------------ *
*  failover: owner lookup + import of a dead peer's records           *
* ------------------------------------------------------------------ */

/* Every node's record of one owner: its 0x0B records, found by the owner
 * prefix, then its 0x0A record.  Past NFS_RECOVERY_OWNER_RECS_MAX the rest are
 * not returned. */

struct nfs_recovery_owner_rec {
    uint16_t node;
    uint64_t boot_id;
    uint64_t last_renew_ns;
};

struct nfs_recovery_owner_scan {
    struct chimera_vfs_thread    *vfs_thread;
    uint8_t                       prefix[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t                      prefix_len;
    uint8_t                       lkey[CHIMERA_KV_NFS_KEY_MAX];
    struct nfs_recovery_owner_rec recs[NFS_RECOVERY_OWNER_RECS_MAX];
    uint32_t                      nrecs;
    bool                          corrupt; /* a record that does not decode */
    int                           error;   /* a read that failed; 0 if none */
    void                          (*done)(
        struct nfs_recovery_owner_scan *scan,
        void                           *arg);
    void                         *arg;
};

static void
nfs_recovery_owner_scan_add(
    struct nfs_recovery_owner_scan *scan,
    const void                     *value,
    uint32_t                        value_len)
{
    struct nfs_recovery_record r;

    if (nfs_recovery_deserialize(value, value_len, &r, 0) != 0) {
        scan->corrupt = true;
        return;
    }
    if (scan->nrecs == NFS_RECOVERY_OWNER_RECS_MAX) {
        return;
    }
    scan->recs[scan->nrecs].node          = r.owner_node;
    scan->recs[scan->nrecs].boot_id       = r.boot_id;
    scan->recs[scan->nrecs].last_renew_ns = r.last_renew_ns;
    scan->nrecs++;
} /* nfs_recovery_owner_scan_add */

static int
nfs_recovery_owner_scan_cb(
    const void *key,
    uint32_t    key_len,
    const void *value,
    uint32_t    value_len,
    void       *private_data)
{
    struct nfs_recovery_owner_scan *scan = private_data;

    /* The owner prefix carries the owner's length, so only this owner's keys
     * (prefix + a 2-byte node) match it. */
    if (key_len != scan->prefix_len + CHIMERA_KV_NODE_LEN ||
        memcmp(key, scan->prefix, scan->prefix_len) != 0) {
        return 1;
    }
    nfs_recovery_owner_scan_add(scan, value, value_len);
    return 0;
} /* nfs_recovery_owner_scan_cb */

static void
nfs_recovery_owner_scan_legacy_cb(
    enum chimera_vfs_error error_code,
    const void            *value,
    uint32_t               value_len,
    void                  *private_data)
{
    struct nfs_recovery_owner_scan *scan = private_data;

    if (error_code == CHIMERA_VFS_OK && value) {
        nfs_recovery_owner_scan_add(scan, value, value_len);
    } else if (error_code != CHIMERA_VFS_OK && error_code != CHIMERA_VFS_ENOENT) {
        scan->error = error_code;
    }
    scan->done(scan, scan->arg);
} /* nfs_recovery_owner_scan_legacy_cb */

static void
nfs_recovery_owner_scan_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_owner_scan *scan = private_data;
    uint32_t                        lkey_len;

    if (error_code != CHIMERA_VFS_OK) {
        scan->error = error_code;
        scan->done(scan, scan->arg);
        return;
    }
    lkey_len = nfs_kv_client_key(scan->lkey,
                                 scan->prefix + CHIMERA_KV_HDR_LEN + 2,
                                 scan->prefix_len - CHIMERA_KV_HDR_LEN - 2);
    chimera_vfs_get_key(scan->vfs_thread, scan->lkey, lkey_len,
                        nfs_recovery_owner_scan_legacy_cb, scan);
} /* nfs_recovery_owner_scan_complete */

/* Reads every node's record of `owner`; done owns the scan and frees it.
 * Returns false, having called nothing, when out of memory. */
static bool
nfs_recovery_owner_scan(
    struct chimera_vfs_thread *vfs_thread,
    const void                *owner,
    uint16_t                   owner_len,
    void (                    *done )(
        struct nfs_recovery_owner_scan *scan,
        void                           *arg),
    void                      *arg)
{
    struct nfs_recovery_owner_scan *scan = calloc(1, sizeof(*scan));

    if (!scan) {
        return false;
    }
    scan->vfs_thread = vfs_thread;
    scan->done       = done;
    scan->arg        = arg;
    scan->prefix_len = nfs_kv_client_owner_prefix(scan->prefix, owner, owner_len);
    chimera_vfs_search_keys(vfs_thread, scan->prefix, scan->prefix_len,
                            NULL, 0, 0,
                            nfs_recovery_owner_scan_cb,
                            nfs_recovery_owner_scan_complete, scan);
    return true;
} /* nfs_recovery_owner_scan */

struct nfs_recovery_lookup_ctx {
    void  (*done)(
        enum nfs_recovery_owner result,
        uint16_t                node,
        uint64_t                boot_id,
        void                   *arg);
    void *arg;
};

static void
nfs_recovery_lookup_scanned(
    struct nfs_recovery_owner_scan *scan,
    void                           *arg)
{
    struct nfs_recovery_lookup_ctx *ctx  = arg;
    struct nfs_recovery_owner_rec  *best = NULL;
    uint32_t                        i;

    if (scan->error || scan->corrupt) {
        chimera_nfs_error("NFSv4 recovery: cannot read a client's recovery "
                          "record (error %d)", scan->error);
        ctx->done(NFS_RECOVERY_OWNER_ERROR, 0, 0, ctx->arg);
    } else {
        for (i = 0; i < scan->nrecs; i++) {
            if (!best || scan->recs[i].last_renew_ns > best->last_renew_ns) {
                best = &scan->recs[i];
            }
        }
        if (best) {
            ctx->done(NFS_RECOVERY_OWNER_FOUND, best->node, best->boot_id,
                      ctx->arg);
        } else {
            ctx->done(NFS_RECOVERY_OWNER_ABSENT, 0, 0, ctx->arg);
        }
    }
    free(scan);
    free(ctx);
} /* nfs_recovery_lookup_scanned */

void
nfs_recovery_lookup_owner(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    const void                *owner,
    uint16_t                   owner_len,
    void (                    *done )(
        enum nfs_recovery_owner result,
        uint16_t                node,
        uint64_t                boot_id,
        void                   *arg),
    void                      *arg)
{
    struct nfs_recovery_lookup_ctx *ctx;

    if (rec->persistence_disabled) {
        done(NFS_RECOVERY_OWNER_ABSENT, 0, 0, arg);
        return;
    }

    ctx = malloc(sizeof(*ctx));
    if (!ctx) {
        done(NFS_RECOVERY_OWNER_ERROR, 0, 0, arg);
        return;
    }
    ctx->done = done;
    ctx->arg  = arg;
    if (!nfs_recovery_owner_scan(vfs_thread, owner, owner_len,
                                 nfs_recovery_lookup_scanned, ctx)) {
        free(ctx);
        done(NFS_RECOVERY_OWNER_ERROR, 0, 0, arg);
    }
} /* nfs_recovery_lookup_owner */

struct nfs_recovery_import_ctx {
    struct nfs_recovery       *rec;
    struct chimera_vfs_thread *vfs_thread;
    uint16_t                   peer;
    uint8_t                    owner[NFS4_OPAQUE_LIMIT];
    uint16_t                   owner_len;
    uint8_t                    ekey[CHIMERA_KV_PREFIX_LEN];
    uint8_t                    fstart[CHIMERA_KV_HDR_LEN];
    bool                       legacy_pass; /* scanning 0x0A, after 0x0B */
    uint64_t                   peer_alive_ns;
    uint64_t                   peer_boot_id;
    uint64_t                   record_boot_id;
    uint64_t                   decision_since_ns;
    bool                       prior_only; /* peer restarted: its earlier boots */
    uint32_t                   imported;
    void                       (*done)(
        enum nfs_recovery_failover result,
        void                      *arg);
    void                      *arg;
};

/* Caller holds rec->lock.  A prior-boots-only import does not cover a later
 * death of that same boot. */
static bool
nfs_recovery_peer_imported(
    const struct nfs_recovery *rec,
    uint16_t                   peer,
    uint64_t                   boot_id,
    bool                       prior_only)
{
    struct nfs_recovery_imported_peer *p;

    HASH_FIND(hh, rec->imported_peers, &peer, sizeof(peer), p);
    return p && p->boot_id == boot_id && (prior_only || !p->prior_only);
} /* nfs_recovery_peer_imported */

/* Caller holds rec->lock. */
static void
nfs_recovery_note_peer_imported(
    struct nfs_recovery *rec,
    uint16_t             peer,
    uint64_t             boot_id,
    bool                 prior_only)
{
    struct nfs_recovery_imported_peer *p;

    HASH_FIND(hh, rec->imported_peers, &peer, sizeof(peer), p);
    if (!p) {
        p = calloc(1, sizeof(*p));
        if (!p) {
            return; /* uncached: the peer's next failover just rescans */
        }
        p->node = peer;
        HASH_ADD(hh, rec->imported_peers, node, sizeof(p->node), p);
    }
    if (p->boot_id != boot_id || p->prior_only) {
        p->boot_id    = boot_id;
        p->prior_only = prior_only;
    }
} /* nfs_recovery_note_peer_imported */

/* The client is owed a reclaim here: its record is in the open window's set
 * and it has not yet sent RECLAIM_COMPLETE. */
static void
nfs_recovery_import_finish(struct nfs_recovery_import_ctx *ctx)
{
    struct nfs_recovery        *rec = ctx->rec;
    struct nfs_recovery_record *r;
    bool                        owed;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, ctx->owner, ctx->owner_len, r);
    owed = rec->in_grace && r && !r->reclaimed;
    evpl_mutex_unlock(&rec->lock);

    ctx->done(owed ? NFS_RECOVERY_FAILOVER : NFS_RECOVERY_NOT_FAILOVER,
              ctx->arg);
    free(ctx);
} /* nfs_recovery_import_finish */

static int
nfs_recovery_import_scan_cb(
    const void *key,
    uint32_t    key_len,
    const void *value,
    uint32_t    value_len,
    void       *private_data)
{
    struct nfs_recovery_import_ctx *ctx = private_data;
    struct nfs_recovery_record     *r;

    if (key_len < CHIMERA_KV_HDR_LEN ||
        memcmp(key, ctx->fstart, CHIMERA_KV_HDR_LEN) != 0) {
        return 1;
    }

    /* A record from one of the peer's earlier boots is never judged stale,
     * even once its latest boot has died too: that boot's last heartbeat is
     * not known here (the epoch record is the latest boot's), and the latest
     * boot's own cold start has already purged its stale records.  Judged
     * against the latest heartbeat, every one of them would look stale after
     * a restart that took over 1.5 leases. */
    r         = calloc(1, sizeof(*r));
    r->legacy = ctx->legacy_pass;
    if (nfs_recovery_deserialize(value, value_len, r, 0) != 0 ||
        r->owner_node != ctx->peer ||
        (ctx->prior_only && r->boot_id == ctx->peer_boot_id) ||
        (!ctx->prior_only && r->boot_id == ctx->peer_boot_id &&
         nfs_recovery_record_stale(ctx->rec, r, ctx->peer_alive_ns))) {
        free(r);
        return 0;
    }

    /* The record keeps owner_node = peer: should the window close before the
    * client returns, the purge deletes it only if the peer still owns it. */
    if (nfs_recovery_add_loaded(ctx->rec, r, true)) {
        ctx->imported++;
    }
    return 0;
} /* nfs_recovery_import_scan_cb */

static void
nfs_recovery_import_scan_complete(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct nfs_recovery_import_ctx *ctx = private_data;
    struct nfs_recovery            *rec = ctx->rec;
    uint64_t                        end;

    /* The peer's 0x0B records are in; its 0x0A records, written by an older
     * build it has not restarted on since, come next. */
    if (error_code == CHIMERA_VFS_OK && !ctx->legacy_pass) {
        ctx->legacy_pass = true;
        nfs_kv_type_prefix(ctx->fstart, CHIMERA_KV_TYPE_NFS4_CLIENT);
        chimera_vfs_search_keys(ctx->vfs_thread,
                                ctx->fstart, CHIMERA_KV_HDR_LEN,
                                NULL, 0, 0,
                                nfs_recovery_import_scan_cb,
                                nfs_recovery_import_scan_complete, ctx);
        return;
    }

    evpl_mutex_lock(&rec->lock);
    rec->imports_in_flight--;
    /* A failed scan may have loaded only some of the peer's clients: leave it
     * unmarked so the next of its clients to fail over scans again. */
    if (error_code == CHIMERA_VFS_OK) {
        nfs_recovery_note_peer_imported(rec, ctx->peer, ctx->peer_boot_id,
                                        ctx->prior_only);
    }
    rec->failover_imported += ctx->imported;
    if (ctx->imported) {
        /* Hold the window open long enough for the peer's clients, counted
         * from now: the scan may have taken a while. */
        end = nfs_lease_now_ns() + (uint64_t) rec->grace_time_s * 1000000000ULL;
        if (rec->grace_end_ns < end) {
            rec->grace_end_ns = end;
        }
    }
    /* The window was opened before the scan.  With no import left in flight
     * and nobody owed a reclaim -- an empty or failed scan -- it has nothing
     * to protect. */
    if (rec->in_grace && rec->imports_in_flight == 0 &&
        rec->pending_reclaim == 0) {
        nfs_recovery_close_grace_locked(rec, NULL, "failover import settled");
    }
    evpl_mutex_unlock(&rec->lock);

    if (error_code != CHIMERA_VFS_OK) {
        chimera_nfs_error("NFSv4 recovery: scan for node %u's client records "
                          "failed (error %d) after importing %u; will retry",
                          ctx->peer, error_code, ctx->imported);
        ctx->done(NFS_RECOVERY_STORE_ERROR, ctx->arg);
        free(ctx);
        return;
    }
    chimera_nfs_info("NFSv4 recovery: node %u %s; imported %u client "
                     "record(s) for failover", ctx->peer,
                     ctx->prior_only ? "has restarted" : "is down",
                     ctx->imported);

    nfs_recovery_import_finish(ctx);
} /* nfs_recovery_import_scan_complete */

enum nfs_recovery_beat {
    NFS_RECOVERY_BEAT_PENDING, /* first read, or not unchanged for long enough */
    NFS_RECOVERY_BEAT_MOVED,   /* changed since the previous read              */
    NFS_RECOVERY_BEAT_STOPPED, /* unchanged for one lease                      */
};

/* Caller holds rec->lock.  Records this read of `peer`'s heartbeat.  Time is
 * this node's monotonic clock alone; the peer's written_at is only compared
 * with its own earlier values, so clock skew between nodes cannot make a live
 * peer look dead.  The peer rewrites it every half lease, so a lease without a
 * change means at least one missed beat.  On MOVED, *baseline_ns is the read
 * the change is measured from, however long ago it was: the peer wrote after
 * it.  That read is shared by every decision, so it proves the peer alive only
 * for a decision that began before it (nfs_recovery_beat_alive): an earlier
 * baseline could precede the peer's final beat. */
static enum nfs_recovery_beat
nfs_recovery_watch_peer(
    struct nfs_recovery *rec,
    uint16_t             peer,
    uint64_t             boot_id,
    uint64_t             written_at,
    uint64_t            *baseline_ns)
{
    struct nfs_recovery_peer_watch *w;
    enum nfs_recovery_beat          beat = NFS_RECOVERY_BEAT_PENDING;
    uint64_t now, bound;

    now   = nfs_lease_now_ns();
    bound = 2 * nfs_recovery_refresh_interval_ns(rec);

    HASH_FIND(hh, rec->peer_watch, &peer, sizeof(peer), w);
    if (!w) {
        w = calloc(1, sizeof(*w));
        if (!w) {
            return NFS_RECOVERY_BEAT_PENDING;
        }
        w->node = peer;
        HASH_ADD(hh, rec->peer_watch, node, sizeof(w->node), w);
    }
    if (w->checked_ns == 0) {
        /* The first read: a node that has just died looks the same. */
    } else if (w->boot_id == boot_id && w->written_at == written_at) {
        w->checked_ns = now;
        return now - w->since_ns >= bound ? NFS_RECOVERY_BEAT_STOPPED :
               NFS_RECOVERY_BEAT_PENDING;
    } else if (w->boot_id == boot_id && written_at < w->written_at) {
        return NFS_RECOVERY_BEAT_PENDING; /* a read that completed out of order */
    } else {
        *baseline_ns = w->checked_ns;
        beat         = NFS_RECOVERY_BEAT_MOVED;
    }
    w->boot_id    = boot_id;
    w->written_at = written_at;
    w->since_ns   = now;
    w->checked_ns = now;
    return beat;
} /* nfs_recovery_watch_peer */

/* The peer wrote since a read made after a decision began at since_ns: it is
 * alive now.  Strictly after: the clock is coarse enough for a tie. */
static bool
nfs_recovery_beat_alive(
    enum nfs_recovery_beat beat,
    uint64_t               baseline_ns,
    uint64_t               since_ns)
{
    return beat == NFS_RECOVERY_BEAT_MOVED && baseline_ns > since_ns;
} /* nfs_recovery_beat_alive */

/* The peer is dead, or restarted (prior_only): open the window and load its
 * records into to_reclaim, unless that boot of it is already imported.  The
 * window is held open from before the first record loads, so nothing is
 * granted that a reclaim would conflict with; the scan's completion settles
 * it and calls ctx->done. */
static void
nfs_recovery_import_start(struct nfs_recovery_import_ctx *ctx)
{
    struct nfs_recovery *rec = ctx->rec;
    uint64_t             end;

    evpl_mutex_lock(&rec->lock);
    if (nfs_recovery_peer_imported(rec, ctx->peer, ctx->peer_boot_id,
                                   ctx->prior_only)) {
        /* Proven dead again, and this boot's records are already in the set. */
        evpl_mutex_unlock(&rec->lock);
        nfs_recovery_import_finish(ctx);
        return;
    }
    rec->imports_in_flight++;
    end = nfs_lease_now_ns() + (uint64_t) rec->grace_time_s * 1000000000ULL;
    if (!rec->in_grace || rec->grace_end_ns < end) {
        rec->grace_end_ns = end;
    }
    rec->in_grace = true;
    chimera_vfs_claim_set_grace(rec->vfs ? rec->vfs->vfs_state : NULL, true);
    evpl_mutex_unlock(&rec->lock);

    nfs_kv_type_prefix(ctx->fstart, CHIMERA_KV_TYPE_NFS4_CLIENT_NODE);
    chimera_vfs_search_keys(ctx->vfs_thread,
                            ctx->fstart, CHIMERA_KV_HDR_LEN,
                            NULL, 0, 0,
                            nfs_recovery_import_scan_cb,
                            nfs_recovery_import_scan_complete, ctx);
} /* nfs_recovery_import_start */

static void
nfs_recovery_import_epoch_cb(
    enum chimera_vfs_error error_code,
    const void            *value,
    uint32_t               value_len,
    void                  *private_data)
{
    struct nfs_recovery_import_ctx *ctx      = private_data;
    struct nfs_recovery            *rec      = ctx->rec;
    enum nfs_recovery_failover      result   = NFS_RECOVERY_NOT_FAILOVER;
    uint64_t                        baseline = 0;
    enum nfs_recovery_beat          beat;

    /* A peer with no epoch on record never completed a start with persistence
     * on, so nothing defends its records.  A read that fails, or a record that
     * does not decode, proves neither. */
    ctx->peer_alive_ns = 0;
    ctx->peer_boot_id  = 0;
    if (error_code == CHIMERA_VFS_OK && value) {
        if (nfs_recovery_epoch_deserialize(value, value_len, &ctx->peer_boot_id,
                                           &ctx->peer_alive_ns) != 0) {
            result = NFS_RECOVERY_STORE_ERROR;
        } else {
            evpl_mutex_lock(&rec->lock);
            beat = nfs_recovery_watch_peer(rec, ctx->peer, ctx->peer_boot_id,
                                           ctx->peer_alive_ns, &baseline);
            evpl_mutex_unlock(&rec->lock);
            if (ctx->record_boot_id &&
                ctx->record_boot_id != ctx->peer_boot_id) {
                /* A later boot than the one that wrote the client's record:
                 * the state that boot held is gone.  Its own clients stay
                 * the peer's unless it has stopped too. */
                ctx->prior_only = beat != NFS_RECOVERY_BEAT_STOPPED;
            } else if (beat != NFS_RECOVERY_BEAT_STOPPED) {
                ctx->done(nfs_recovery_beat_alive(beat, baseline,
                                                  ctx->decision_since_ns) ?
                          NFS_RECOVERY_NOT_FAILOVER :
                          NFS_RECOVERY_LIVENESS_PENDING, ctx->arg);
                free(ctx);
                return;
            }
        }
    } else if (error_code != CHIMERA_VFS_ENOENT) {
        result = NFS_RECOVERY_STORE_ERROR;
    }

    if (result == NFS_RECOVERY_STORE_ERROR) {
        chimera_nfs_error("NFSv4 recovery: cannot read node %u's epoch record "
                          "(error %d); not treating it as down",
                          ctx->peer, error_code);
        ctx->done(result, ctx->arg);
        free(ctx);
        return;
    }

    nfs_recovery_import_start(ctx);
} /* nfs_recovery_import_epoch_cb */

void
nfs_recovery_import_peer(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    uint16_t                   peer,
    const void                *owner,
    uint16_t                   owner_len,
    uint64_t                   record_boot_id,
    uint64_t                   decision_since_ns,
    void (                    *done )(
        enum nfs_recovery_failover result,
        void                      *arg),
    void                      *arg)
{
    struct nfs_recovery_import_ctx *ctx;
    uint32_t                        ekey_len;

    if (peer == rec->node_id || rec->persistence_disabled ||
        owner_len > NFS4_OPAQUE_LIMIT) {
        done(NFS_RECOVERY_NOT_FAILOVER, arg);
        return;
    }

    ctx = calloc(1, sizeof(*ctx));
    if (!ctx) {
        done(NFS_RECOVERY_STORE_ERROR, arg);
        return;
    }
    ctx->rec               = rec;
    ctx->vfs_thread        = vfs_thread;
    ctx->peer              = peer;
    ctx->record_boot_id    = record_boot_id;
    ctx->decision_since_ns = decision_since_ns;
    ctx->owner_len         = owner_len;
    memcpy(ctx->owner, owner, owner_len);
    ctx->done = done;
    ctx->arg  = arg;

    ekey_len = nfs_kv_epoch_key(ctx->ekey, peer);
    chimera_vfs_get_key(vfs_thread, ctx->ekey, ekey_len,
                        nfs_recovery_import_epoch_cb, ctx);
} /* nfs_recovery_import_peer */

/* ------------------------------------------------------------------ *
*  check at registration: did a new client fail over from a peer?     *
* ------------------------------------------------------------------ */

/* An owner scan for a pending client, at its registration or, after a failed
 * one, at a poll. */
struct nfs_recovery_check_ctx {
    struct nfs_recovery           *rec;
    struct chimera_vfs_thread     *vfs_thread;
    struct nfs_recovery_check_ctx *next;
    uint8_t                        owner[NFS4_OPAQUE_LIMIT];
    uint16_t                       owner_len;
};

bool
nfs_recovery_owner_pending(
    struct nfs_recovery *rec,
    const void          *owner,
    uint16_t             owner_len)
{
    struct nfs_recovery_pending *d;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->pending, owner, owner_len, d);
    evpl_mutex_unlock(&rec->lock);
    return d != NULL;
} /* nfs_recovery_owner_pending */

/* Caller holds rec->lock.  Adds a client waiting on `peer`'s watch; a watch
 * that gains its first waiter is polled at the next sweep, not an interval
 * later.  False when out of memory. */
static bool
nfs_recovery_wait_on_locked(
    struct nfs_recovery *rec,
    uint16_t             peer)
{
    struct nfs_recovery_peer_watch *w;

    HASH_FIND(hh, rec->peer_watch, &peer, sizeof(peer), w);
    if (!w) {
        w = calloc(1, sizeof(*w));
        if (!w) {
            return false;
        }
        w->node = peer;
        HASH_ADD(hh, rec->peer_watch, node, sizeof(w->node), w);
    }
    if (w->waiters++ == 0) {
        atomic_store(&rec->next_peer_poll_ns, 0);
    }
    return true;
} /* nfs_recovery_wait_on_locked */

/* Caller holds rec->lock. */
static void
nfs_recovery_unwait_locked(
    struct nfs_recovery *rec,
    uint16_t             peer)
{
    struct nfs_recovery_peer_watch *w;

    HASH_FIND(hh, rec->peer_watch, &peer, sizeof(peer), w);
    if (w && w->waiters) {
        w->waiters--;
    }
} /* nfs_recovery_unwait_locked */

/* Caller holds rec->lock.  Stops d waiting on any of its peers. */
static void
nfs_recovery_unwait_all_locked(
    struct nfs_recovery         *rec,
    struct nfs_recovery_pending *d)
{
    uint32_t i;

    for (i = 0; i < d->npeers; i++) {
        if (!d->peers[i].settled) {
            nfs_recovery_unwait_locked(rec, d->peers[i].node);
        }
    }
    d->npeers = 0;
} /* nfs_recovery_unwait_all_locked */

/* Caller holds rec->lock.  Settles d's wait on peers[i]; once every one of
* its peers is settled, d leaves the pending set for *decided, which the
* caller passes to nfs_recovery_pending_finish once the lock is dropped. */
static void
nfs_recovery_settle_locked(
    struct nfs_recovery          *rec,
    struct nfs_recovery_pending  *d,
    uint32_t                      i,
    struct nfs_recovery_pending **decided)
{
    uint32_t j;

    d->peers[i].settled = true;
    nfs_recovery_unwait_locked(rec, d->peers[i].node);
    for (j = 0; j < d->npeers; j++) {
        if (!d->peers[j].settled) {
            return;
        }
    }
    HASH_DEL(rec->pending, d);
    d->next  = *decided;
    *decided = d;
} /* nfs_recovery_settle_locked */

/* Ends the decision of every entry on `decided`, which have left the pending
 * set.  A client that sent RECLAIM_COMPLETE meanwhile reclaimed nothing it is
 * owed here, so an imported record of it is settled. */
static void
nfs_recovery_pending_finish(
    struct nfs_recovery         *rec,
    struct chimera_vfs_thread   *vfs_thread,
    struct nfs_recovery_pending *decided,
    bool                         give_up)
{
    struct nfs_recovery_pending *d;
    struct nfs_recovery_record  *r;
    struct nfs_recovery_record   peer;
    bool                         imported;

    while (decided) {
        d        = decided;
        decided  = d->next;
        imported = false;

        evpl_mutex_lock(&rec->lock);
        HASH_FIND(hh, rec->to_reclaim, d->owner, d->owner_len, r);
        if (d->rc_seen && r && !r->reclaimed) {
            imported = nfs_recovery_mark_reclaimed_locked(rec, r, &peer);
            if (rec->in_grace && rec->pending_reclaim == 0 &&
                !rec->imports_in_flight) {
                nfs_recovery_close_grace_locked(rec, NULL,
                                                "all clients reclaimed");
            }
        }
        evpl_mutex_unlock(&rec->lock);

        if (imported) {
            nfs_recovery_delete_if_owner(vfs_thread, peer.owner_string,
                                         peer.owner_len, peer.owner_node,
                                         peer.legacy, &peer.boot_id, NULL, NULL);
        }
        if (give_up) {
            chimera_nfs_error("NFSv4 recovery: could not decide within two "
                              "leases whether a returning client's previous "
                              "node is down; treating it as not failed over");
        }
        free(d);
    }
} /* nfs_recovery_pending_finish */

/* The owner scan is in: the client waits on the watch of each other node
 * holding a record of it, or, if there is none, is decided at once.  A scan
 * that failed is retried at the next poll. */
static void
nfs_recovery_check_scanned(
    struct nfs_recovery_owner_scan *scan,
    void                           *arg)
{
    struct nfs_recovery_check_ctx *ctx = arg;
    struct nfs_recovery           *rec = ctx->rec;
    struct nfs_recovery_pending   *decided = NULL, *d;
    uint32_t                       i;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->pending, ctx->owner, ctx->owner_len, d);
    if (d && d->scanning) {
        d->scanning    = false;
        d->scan_failed = scan->error || scan->corrupt;
        for (i = 0; !d->scan_failed && i < scan->nrecs; i++) {
            if (scan->recs[i].node == rec->node_id) {
                continue;
            }
            if (!nfs_recovery_wait_on_locked(rec, scan->recs[i].node)) {
                nfs_recovery_unwait_all_locked(rec, d);
                d->scan_failed = true;
                break;
            }
            d->peers[d->npeers].node    = scan->recs[i].node;
            d->peers[d->npeers].boot_id = scan->recs[i].boot_id;
            d->peers[d->npeers].settled = false;
            d->npeers++;
        }
        if (!d->scan_failed && d->npeers == 0) {
            HASH_DEL(rec->pending, d);
            d->next = NULL;
            decided = d;
        }
    }
    evpl_mutex_unlock(&rec->lock);

    nfs_recovery_pending_finish(rec, ctx->vfs_thread, decided, false);
    free(scan);
    free(ctx);
} /* nfs_recovery_check_scanned */

/* Runs the owner scan of a pending client, which the caller has marked
 * scanning; ctx is consumed. */
static void
nfs_recovery_check_scan(struct nfs_recovery_check_ctx *ctx)
{
    struct nfs_recovery         *rec = ctx->rec;
    struct nfs_recovery_pending *d;

    if (nfs_recovery_owner_scan(ctx->vfs_thread, ctx->owner, ctx->owner_len,
                                nfs_recovery_check_scanned, ctx)) {
        return;
    }

    /* Out of memory: the next poll retries. */
    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->pending, ctx->owner, ctx->owner_len, d);
    if (d && d->scanning) {
        d->scanning    = false;
        d->scan_failed = true;
    }
    evpl_mutex_unlock(&rec->lock);
    free(ctx);
} /* nfs_recovery_check_scan */

static struct nfs_recovery_check_ctx *
nfs_recovery_check_ctx_alloc(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread,
    const void                *owner,
    uint16_t                   owner_len)
{
    struct nfs_recovery_check_ctx *ctx = calloc(1, sizeof(*ctx));

    if (ctx) {
        ctx->rec        = rec;
        ctx->vfs_thread = vfs_thread;
        ctx->owner_len  = owner_len;
        memcpy(ctx->owner, owner, owner_len);
    }
    return ctx;
} /* nfs_recovery_check_ctx_alloc */

void
nfs_recovery_check_owner(
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_recovery       *rec,
    const void                *owner,
    uint16_t                   owner_len)
{
    struct nfs_recovery_check_ctx *ctx;
    struct nfs_recovery_pending   *d;
    struct nfs_recovery_record    *r;

    if (rec->persistence_disabled || owner_len == 0 ||
        owner_len > NFS4_OPAQUE_LIMIT || nfs_recovery_loading(rec)) {
        return;
    }

    ctx = nfs_recovery_check_ctx_alloc(rec, vfs_thread, owner, owner_len);
    if (!ctx) {
        return;
    }

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, owner, owner_len, r);
    HASH_FIND(hh, rec->pending, owner, owner_len, d);
    if (r || d) {
        /* Already owed a reclaim here, or already being decided. */
        evpl_mutex_unlock(&rec->lock);
        free(ctx);
        return;
    }
    d = calloc(1, sizeof(*d));
    if (!d) {
        evpl_mutex_unlock(&rec->lock);
        free(ctx);
        return;
    }
    d->owner_len = owner_len;
    memcpy(d->owner, owner, owner_len);
    d->since_ns = nfs_lease_now_ns();
    d->scanning = true;
    HASH_ADD(hh, rec->pending, owner, d->owner_len, d);
    evpl_mutex_unlock(&rec->lock);

    nfs_recovery_check_scan(ctx);
} /* nfs_recovery_check_owner */

/* ------------------------------------------------------------------ *
*  the peer poll                                                      *
* ------------------------------------------------------------------ */

/* One poll's read of a watched peer's epoch, and the import it may start. */
struct nfs_recovery_poll {
    struct nfs_recovery       *rec;
    struct chimera_vfs_thread *vfs_thread;
    struct nfs_recovery_poll  *next;
    uint16_t                   node;
    uint64_t                   boot_id;    /* the boot the epoch names */
    bool                       prior_only; /* the import is of earlier boots */
    uint8_t                    key[CHIMERA_KV_PREFIX_LEN];
    uint32_t                   key_len;
};

/* Claims the current poll slot; true for one caller per interval. */
static bool
nfs_recovery_peer_poll_due(
    struct nfs_recovery *rec,
    uint64_t             now_ns)
{
    uint64_t next = atomic_load_explicit(&rec->next_peer_poll_ns,
                                         memory_order_relaxed);

    if (rec->persistence_disabled || now_ns < next) {
        return false;
    }
    return atomic_compare_exchange_strong(
        &rec->next_peer_poll_ns, &next,
        now_ns + NFS_RECOVERY_PEER_POLL_S * 1000000000ULL);
} /* nfs_recovery_peer_poll_due */

/* The import a poll started is done: the clients it covers are settled.  A
 * failed scan leaves them waiting, and the next poll imports again. */
static void
nfs_recovery_poll_import_done(
    enum nfs_recovery_failover result,
    void                      *arg)
{
    struct nfs_recovery_poll       *p       = arg;
    struct nfs_recovery            *rec     = p->rec;
    struct nfs_recovery_pending    *decided = NULL;
    struct nfs_recovery_peer_watch *w;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->peer_watch, &p->node, sizeof(p->node), w);
    if (w) {
        w->importing = false;
    }
#ifndef __clang_analyzer__
    struct nfs_recovery_pending    *d, *tmp;
    uint32_t                        i;

    HASH_ITER(hh, rec->pending, d, tmp)
    {
        for (i = 0; result != NFS_RECOVERY_STORE_ERROR && i < d->npeers; i++) {
            if (!d->peers[i].settled && d->peers[i].node == p->node &&
                (!p->prior_only ||
                 (d->peers[i].boot_id && d->peers[i].boot_id != p->boot_id))) {
                nfs_recovery_settle_locked(rec, d, i, &decided);
            }
        }
    }
#endif /* ifndef __clang_analyzer__ */
    evpl_mutex_unlock(&rec->lock);

    nfs_recovery_pending_finish(rec, p->vfs_thread, decided, false);
    free(p);
} /* nfs_recovery_poll_import_done */

/* One read of a watched peer's epoch decides every client waiting on it:
 *   - a later boot than the one that wrote a client's record: the peer
 *     restarted, and its records of earlier boots are imported;
 *   - unchanged for one lease, or no epoch at all: the peer is dead, and all
 *     its records are imported;
 *   - changed since a read made after a client began waiting: the peer is
 *     alive, and that client is settled as not failed over;
 *   - otherwise the client waits for the next poll.
 * An import covers every client of the peer, so at most one runs per peer. */
static void
nfs_recovery_poll_cb(
    enum chimera_vfs_error error_code,
    const void            *value,
    uint32_t               value_len,
    void                  *private_data)
{
    struct nfs_recovery_poll       *p       = private_data;
    struct nfs_recovery            *rec     = p->rec;
    struct nfs_recovery_pending    *decided = NULL;
    struct nfs_recovery_peer_watch *w;
    struct nfs_recovery_import_ctx *ictx = NULL;
    enum nfs_recovery_beat          beat = NFS_RECOVERY_BEAT_STOPPED;
    uint64_t                        written = 0, baseline = 0;
    bool                            have_epoch, readable;
    bool                            import_all = false, import_prior = false;

    /* A peer with no epoch on record never completed a start with persistence
     * on, so nothing defends its records.  A read that fails, or a record that
     * does not decode, proves neither: its clients go on waiting. */
    p->boot_id = 0;
    have_epoch = error_code == CHIMERA_VFS_OK && value;
    readable   = have_epoch ?
        nfs_recovery_epoch_deserialize(value, value_len, &p->boot_id,
                                       &written) == 0 :
        error_code == CHIMERA_VFS_ENOENT;
    if (!readable) {
        chimera_nfs_error("NFSv4 recovery: cannot read node %u's epoch record "
                          "(error %d); not treating it as down",
                          p->node, error_code);
        free(p);
        return;
    }

    evpl_mutex_lock(&rec->lock);
    if (have_epoch) {
        beat = nfs_recovery_watch_peer(rec, p->node, p->boot_id, written,
                                       &baseline);
    }
#ifndef __clang_analyzer__
    struct nfs_recovery_pending *d, *tmp;
    uint32_t                     i;

    HASH_ITER(hh, rec->pending, d, tmp)
    {
        for (i = 0; i < d->npeers; i++) {
            if (d->peers[i].settled || d->peers[i].node != p->node) {
                continue;
            }
            if (beat == NFS_RECOVERY_BEAT_STOPPED) {
                import_all = true;
            } else if (d->peers[i].boot_id && d->peers[i].boot_id != p->boot_id) {
                import_prior = true;
            } else if (nfs_recovery_beat_alive(beat, baseline, d->since_ns)) {
                nfs_recovery_settle_locked(rec, d, i, &decided);
            }
        }
    }
#else  /* ifndef __clang_analyzer__ */
    /* The walk above is elided under the analyzer (uthash macro false
     * positive); keep its inputs from tripping dead-store diagnostics. */
    (void) beat;
    (void) baseline;
#endif /* ifndef __clang_analyzer__ */
    HASH_FIND(hh, rec->peer_watch, &p->node, sizeof(p->node), w);
    if ((import_all || import_prior) && w && !w->importing) {
        ictx = calloc(1, sizeof(*ictx));
        if (ictx) {
            w->importing = true;
        }
    }
    evpl_mutex_unlock(&rec->lock);

    nfs_recovery_pending_finish(rec, p->vfs_thread, decided, false);

    if (!ictx) {
        free(p);
        return;
    }
    p->prior_only       = !import_all;
    ictx->rec           = rec;
    ictx->vfs_thread    = p->vfs_thread;
    ictx->peer          = p->node;
    ictx->peer_boot_id  = p->boot_id;
    ictx->peer_alive_ns = written;
    ictx->prior_only    = p->prior_only;
    ictx->done          = nfs_recovery_poll_import_done;
    ictx->arg           = p;
    nfs_recovery_import_start(ictx);
} /* nfs_recovery_poll_cb */

void
nfs_recovery_peer_poll(
    struct nfs_recovery       *rec,
    struct chimera_vfs_thread *vfs_thread)
{
    struct nfs_recovery_pending   *gone = NULL;
    struct nfs_recovery_check_ctx *rescan = NULL, *c;
    struct nfs_recovery_poll      *reads  = NULL, *p;
    uint64_t                       now  = nfs_lease_now_ns();
    uint64_t                       wait =
        2ULL * rec->lease_time_s * 1000000000ULL;

    if (!nfs_recovery_peer_poll_due(rec, now)) {
        return;
    }

    evpl_mutex_lock(&rec->lock);
#ifndef __clang_analyzer__
    struct nfs_recovery_pending    *d, *dtmp;
    struct nfs_recovery_peer_watch *w, *wtmp;

    HASH_ITER(hh, rec->pending, d, dtmp)
    {
        if (now - d->since_ns >= wait) {
            /* Undecided for two leases: served as not failed over. */
            nfs_recovery_unwait_all_locked(rec, d);
            HASH_DEL(rec->pending, d);
            d->next = gone;
            gone    = d;
        } else if (d->scan_failed) {
            c = nfs_recovery_check_ctx_alloc(rec, vfs_thread, d->owner,
                                             d->owner_len);
            if (c) {
                d->scan_failed = false;
                d->scanning    = true;
                c->next        = rescan;
                rescan         = c;
            }
        }
    }
    HASH_ITER(hh, rec->peer_watch, w, wtmp)
    {
        if (!w->waiters || w->importing) {
            continue;
        }
        p = calloc(1, sizeof(*p));
        if (!p) {
            break;
        }
        p->rec        = rec;
        p->vfs_thread = vfs_thread;
        p->node       = w->node;
        p->key_len    = nfs_kv_epoch_key(p->key, w->node);
        p->next       = reads;
        reads         = p;
    }
#else  /* ifndef __clang_analyzer__ */
    /* The walks above are elided under the analyzer (uthash macro false
     * positive); keep their inputs from tripping dead-store diagnostics. */
    (void) wait;
#endif /* ifndef __clang_analyzer__ */
    evpl_mutex_unlock(&rec->lock);

    nfs_recovery_pending_finish(rec, vfs_thread, gone, true);
    while (rescan) {
        c      = rescan;
        rescan = c->next;
        nfs_recovery_check_scan(c);
    }
    while (reads) {
        p     = reads;
        reads = p->next;
        chimera_vfs_get_key(vfs_thread, p->key, p->key_len,
                            nfs_recovery_poll_cb, p);
    }
} /* nfs_recovery_peer_poll */
