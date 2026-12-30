// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/platform.h"
#include "common/thread.h"
#include <stdio.h>
#include <string.h>
#include <time.h>
#include "common/misc.h"
#include "common/ratelimit.h"
#include "common/uuid.h"
#include <xxhash.h>
#include "prometheus-c.h"
#include "nfs4_session.h"
#include "nfs4_session_internal.h"
#include "clientid_allocator.h"
#include "clientid_format.h"
#include "nfs4_state.h"
#include "nfs4_callback.h"
#include "nfs4_drc.h"
#include "nfs4_drc_test_hooks.h"
#include "nfs4_assoc_test_gate.h"
#include "nfs4_lease.h"
#include "nfs_drc_reply.h"
#include "nfs_internal.h"
#include "nfs_nlm_state.h"
#include "nfs_common.h"
#include "vfs/vfs.h"
#include "vfs/vfs_claim.h"
#include "vfs/sdk/vfs_utils.h"

/* An in-flight SETCLIENTID / EXCHANGE_ID waiting for the client ID allocator
 * (see nfs4_client_reg_begin). */
/* Bytes of r_netid / r_addr kept to recognise an identical retransmission
 * (RFC 5665 forms are far shorter).  Longer strings are accepted, as on main:
 * the full length and this prefix are compared. */
#define NFS4_REG_STR_MAX 128

struct nfs4_pending_exchange {
    UT_hash_handle         hh;
    uint8_t                owner[NFS4_OPAQUE_LIMIT];
    int                    owner_len;
    uint64_t               token;
    enum nfs4_reg_kind     kind;
    uint64_t               verifier;
    uint32_t               princ_flavor;
    uint32_t               princ_uid;
    uint32_t               princ_gid;
    uint8_t                princ_mach[NFS4_OPAQUE_LIMIT];
    int                    princ_mach_len;
    /* The RPCSEC_GSS acceptor, so a record made when the allocator answers
     * carries it (see nfs4_reg_principal). */
    char                   princ_acceptor[EVPL_RPC2_GSS_PRINCIPAL_MAX];
    uint8_t                minorversion;
    bool                   update;
    uint32_t               eia_flags;
    uint32_t               spa_how;
    uint32_t               cb_program;
    uint32_t               cb_ident;
    char                   cb_netid[NFS4_REG_STR_MAX];
    int                    cb_netid_len;
    char                   cb_addr[NFS4_REG_STR_MAX];
    int                    cb_addr_len;
    int                    collisions;
    int                    nwaiters;
    struct nfs4_reg_waiter waiters[1 + NFS4_REG_MAX_WAITERS];
};
#include "evpl/evpl_rpc2.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_claim.h"

/* Bump a replay-cache counter on the shared struct.  Safe when the
 * thread/shared are not set up (e.g. in the unit test). */
static inline void
nfs4_replay_metric_inc(
    struct nfs_request *req,
    struct prometheus_counter_instance *(*field)(
        struct nfs4_replay_metrics *))
{
    struct nfs4_replay_metrics         *rm;
    struct prometheus_counter_instance *inst;

    if (!req || !req->thread || !req->thread->shared) {
        return;
    }
    rm   = &req->thread->shared->replay_metrics;
    inst = field(rm);
    if (inst) {
        prometheus_counter_increment(inst);
    }
} /* nfs4_replay_metric_inc */

/* Adjust the replay-cache bytes gauge.  Safe when not set up. */
static inline void
nfs4_replay_bytes_delta(
    struct nfs_request *req,
    int64_t             delta)
{
    struct prometheus_gauge_instance *g;

    if (!req || !req->thread || !req->thread->shared) {
        return;
    }
    g = req->thread->shared->replay_metrics.bytes_in_use;
    if (g) {
        prometheus_gauge_add(g, delta);
    }
} /* nfs4_replay_bytes_delta */

static struct prometheus_counter_instance *
replay_field_hit(struct nfs4_replay_metrics *rm)
{
    return rm->hit;
} /* replay_field_hit */
static struct prometheus_counter_instance *
replay_field_seq_misordered(struct nfs4_replay_metrics *rm)
{
    return rm->seq_misordered;
} /* replay_field_seq_misordered */
static struct prometheus_counter_instance *
replay_field_bad_slot(struct nfs4_replay_metrics *rm)
{
    return rm->bad_slot;
} /* replay_field_bad_slot */
static struct prometheus_counter_instance *
replay_field_retry_uncached(struct nfs4_replay_metrics *rm)
{
    return rm->retry_uncached;
} /* replay_field_retry_uncached */
static struct prometheus_counter_instance *
replay_field_demoted(struct nfs4_replay_metrics *rm)
{
    return rm->demoted;
} /* replay_field_demoted */

/* A reply the client asked to have cached is not: say why, once in a while, and
 * count it.  Without this a retransmit just gets NFS4ERR_RETRY_UNCACHED_REP and
 * nothing says the reply was never kept. */
static void
nfs4_replay_note_demoted(
    struct nfs_request *req,
    const char         *why,
    uint64_t            len,
    uint64_t            limit)
{
    static struct chimera_ratelimit demoted_log;
    uint64_t                        suppressed;

    nfs4_replay_metric_inc(req, replay_field_demoted);

    if (chimera_ratelimit_allow(&demoted_log, 10ULL * 1000000000ULL,
                                &suppressed)) {
        const uint8_t *sid = req->replay_session ?
            req->replay_session->nfs4_session_id : NULL;

        chimera_nfs_error("NFS4.1 reply cache: a reply of %llu bytes was not "
                          "cached (%s, limit %llu); a retransmit will be "
                          "answered NFS4ERR_RETRY_UNCACHED_REP (session "
                          "%02x%02x%02x%02x slot %u, %llu more like this "
                          "suppressed)",
                          (unsigned long long) len, why,
                          (unsigned long long) limit,
                          sid ? sid[0] : 0, sid ? sid[1] : 0,
                          sid ? sid[2] : 0, sid ? sid[3] : 0,
                          req->replay_slot_id,
                          (unsigned long long) suppressed);
    }
} /* nfs4_replay_note_demoted */

/* Stamp the per-boot part of setclientid_confirm verifiers.  The boot epoch is
 * nanoseconds of wall clock (or strictly past the previous boot's, when the KV
 * store is persistent), so fold all of it rather than keep the slowly-moving
 * high bits.  Client IDs themselves come from the client ID allocator. */
static void
nfs4_client_table_stamp_boot(
    struct nfs4_client_table *table,
    uint64_t                  boot_id)
{
    table->nfs4_ct_confirm_boot = (uint32_t) (boot_id ^ (boot_id >> 32));
} /* nfs4_client_table_stamp_boot */

void
nfs4_client_table_init(struct nfs4_client_table *table)
{
    struct timespec ts;

    table->nfs4_ct_clients_by_owner = NULL;
    table->nfs4_ct_clients_by_id    = NULL;
    table->nfs4_ct_sessions         = NULL;
    table->nfs4_ct_pending          = NULL;
    table->nfs4_ct_pending_token    = 0;
    table->nfs4_ct_reclaim          = NULL;
    table->nfs4_ct_retiring         = NULL;
    for (int i = 0; i < NFS4_SESSION_NSTATES; i++) {
        atomic_init(&table->nfs4_ct_state_count[i], 0);
    }

    /* RFC 7530 §16.33.5: setclientid_confirm verifiers must be "extremely
     * unlikely to ever be regenerated" -- across restarts too.  A per-boot
     * high half (provisional here, from the clock; final in
     * nfs4_client_table_set_boot) and a random starting low half keep this
     * boot's values apart from every earlier boot's. */
    clock_gettime(CLOCK_REALTIME, &ts);
    nfs4_client_table_stamp_boot(table,
                                 (uint64_t) ts.tv_sec * 1000000000ULL +
                                 (uint64_t) ts.tv_nsec);
    table->nfs4_ct_next_confirm = chimera_rand64() & NFS4_CONFIRM_SEQ_MASK;

    evpl_mutex_init(&table->nfs4_ct_lock, NULL);
} /* nfs4_client_table_init */

/* Shutdown check for one session about to lose the table's reference (the
 * server threads are gone, so nothing else moves its counts).  Abort on an
 * admission leak (admitted work that never finished).  Any other reference
 * still held is some other holder's leak: report it with the count and carry
 * on, so a stop does not crash on it.  The debug check that every reference is
 * classified and the table's is still held applies here as at any retire. */
static void
nfs4_session_shutdown_check(struct nfs4_session *session)
{
    uint32_t admitted = atomic_load(&session->admitted);
    uint32_t refs     = atomic_load(&session->refcount);

    nfs4_session_refs_check(session, "nfs4_client_table_free");

    chimera_nfs_abort_if(admitted != 0,
                         "nfs4_client_table_free: session %p still has %u "
                         "admitted compound(s) at shutdown (a missed unadmit "
                         "or back-out)", (void *) session, admitted);

    if (refs > 1) {
        chimera_nfs_error("nfs4_client_table_free: session %p still holds %u "
                          "reference(s) besides the table's at shutdown",
                          (void *) session, refs - 1);
    }
} /* nfs4_session_shutdown_check */

void
nfs4_client_table_set_boot(
    struct nfs4_client_table *table,
    uint64_t                  boot_id)
{
    evpl_mutex_lock(&table->nfs4_ct_lock);
    nfs4_client_table_stamp_boot(table, boot_id);
    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_table_set_boot */

void
nfs4_client_table_free(struct nfs4_client_table *table)
{

#ifndef __clang_analyzer__

    struct nfs4_client  *cur, *tmp;
    struct nfs4_session *sess, *sesstmp;


    /* HASH_DEL blows clangs mind so we disable this block under analyzer */

    /* A client record is always present in the by-id table but only
     * *optionally* in the by-owner table: an unconfirmed SETCLIENTID reboot
     * record (nfs4_client_new_locked with add_to_owner=false) and a superseded
     * record both live in by-id only.  Unhashing every by-id record from
     * by-owner would therefore HASH_DELETE records that were never added there,
     * corrupting the by-owner table (NULL-head deref / SEGV).  Drain by-owner
     * with its own iterator first -- freeing nothing -- then free every record
     * via the by-id table. */
    HASH_ITER(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
              cur, tmp)
    {
        HASH_DELETE(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
                    cur);
    }

    HASH_ITER(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id, cur, tmp)
    {
        HASH_DELETE(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id, cur);
        free(cur);
    }

    HASH_ITER(nfs4_session_hh, table->nfs4_ct_sessions, sess, sesstmp)
    {
        HASH_DELETE(nfs4_session_hh, table->nfs4_ct_sessions, sess);
        nfs4_session_retire(sess);
        nfs4_session_shutdown_check(sess);
        /* Drop the table's ref.  By this point in shutdown evpl_destroy()
         * has already drained all conns and fired NOTIFY_DISCONNECTED for
         * each, so normally no other reference is left and the session is
         * freed here. */
        nfs4_session_put_for(sess, NFS4_REF_TABLE);
    }

    /* Retired sessions that never got their cleanup run (no sweep or destroy
     * came after them): the server threads are gone, so the KV deletion is
     * skipped, and so are their connections, so they have no associations
     * left to detach; only the table's reference is dropped. */
    {
        struct nfs4_session *list = nfs4_client_take_reclaimable_locked(table);

        for (sess = list; sess; sess = sess->nfs4_session_reclaim_next) {
            nfs4_session_shutdown_check(sess);
        }
        nfs4_session_reclaim_run(NULL, list);
    }

    /* A session still waiting for admitted work to finish is an admission
     * leak: nothing is running any more to unadmit it. */
    chimera_nfs_abort_if(table->nfs4_ct_retiring != NULL,
                         "nfs4_client_table_free: session %p still has %u "
                         "admitted compound(s) at shutdown (a missed unadmit "
                         "or back-out)", (void *) table->nfs4_ct_retiring,
                         atomic_load(&table->nfs4_ct_retiring->admitted));

    {
        struct nfs4_pending_exchange *p, *ptmp;

        /* Registrations still waiting for the allocator at teardown are
         * abandoned: their requests die with their connections. */
        HASH_ITER(hh, table->nfs4_ct_pending, p, ptmp)
        {
            HASH_DEL(table->nfs4_ct_pending, p);
            free(p);
        }
    }
#endif /* ifndef __clang_analyzer__ */

} /* nfs4_client_table_free */

uint64_t
nfs4_client_register(
    struct nfs4_client_table *table,
    uint64_t                  clientid,
    const void               *owner,
    int                       owner_len,
    uint64_t                  verifier,
    uint32_t                  proto,
    const char               *nii_domain,
    const char               *nii_name)
{
    struct nfs4_client *client;
    uint64_t            id;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
              owner, owner_len, client);

    if (client) {
        if (verifier != client->nfs4_client_verifier) {
            /* XXX handle this */
            chimera_nfs_info("Client has a new verifier!");
        }
    } else {
        client = calloc(1, sizeof(*client));

        client->nfs4_client_id = clientid;

        memcpy(client->nfs4_client_owner, owner, owner_len);
        client->nfs4_client_owner_len = owner_len;
        client->nfs4_client_verifier  = verifier;
        client->nfs4_client_refcnt    = 1;

        /* Bring up the unified state hierarchy in lockstep with the
         * registration record.  minor is encoded as proto/40 today
         * (4.0 only path uses different proto values); pass 0 here and
         * let Phase 4 thread the real minor through. */
        client->unified = nfs_client_alloc(client->nfs4_client_id,
                                           owner, owner_len, verifier, 0);

        if (nii_domain) {
            snprintf(client->nfs4_client_domain,
                     sizeof(client->nfs4_client_domain), "%s", nii_domain);
        } else {
            strncpy(client->nfs4_client_domain, "unidentified",
                    NFS4_OPAQUE_LIMIT);
        }

        if (nii_name) {
            snprintf(client->nfs4_client_name,
                     sizeof(client->nfs4_client_name),
                     "%s", nii_name);
        } else {
            strncpy(client->nfs4_client_name, "unidentified", NFS4_OPAQUE_LIMIT)
            ;
        }


        HASH_ADD(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
                 nfs4_client_owner, client->nfs4_client_owner_len, client);
        client->nfs4_client_in_owner_table = 1;
        HASH_ADD(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
                 nfs4_client_id, sizeof(client->nfs4_client_id), client);

        chimera_nfs_info("NFS4 Registered new client 0x%016llx (%s %s)",
                         (unsigned long long) client->nfs4_client_id,
                         client->nfs4_client_domain,
                         client->nfs4_client_name);
    }

    id = client->nfs4_client_id;

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return id;
} /* nfs4_client_register */

static inline int
nfs4_acceptor_eq(
    const char *a,
    const char *b)
{
    return strcmp(a ? a : "", b ? b : "") == 0;
} /* nfs4_acceptor_eq */

/* Whether an owner sent without an acceptor reads as a scoped key.  Accepted,
 * it would name the record of a client under that acceptor. */
static int
nfs4_owner_is_scoped_key(
    const uint8_t *owner,
    uint32_t       owner_len)
{
    uint32_t alen;

    if (owner_len < 4 || owner[owner_len - 2] != 0xA5 ||
        owner[owner_len - 1] != 0xC3) {
        return 0;
    }
    alen = ((uint32_t) owner[owner_len - 4] << 8) | owner[owner_len - 3];
    return alen > 0 && alen < EVPL_RPC2_GSS_PRINCIPAL_MAX &&
           alen <= owner_len - 4;
} /* nfs4_owner_is_scoped_key */

/* Under an acceptor the key is the owner plus the acceptor and a 4-byte
 * trailer, and it must fit NFS4_OPAQUE_LIMIT (1024) bytes like any owner, so
 * an owner longer than 1024 - (acceptor length + 4) bytes cannot be scoped.
 * Its SETCLIENTID or EXCHANGE_ID is refused with NFS4ERR_INVAL rather than
 * stored under a truncated key that another client's owner could match. */
int
nfs4_client_owner_scope(
    uint8_t    *out,
    uint32_t   *out_len,
    const void *owner,
    uint32_t    owner_len,
    const char *acceptor)
{
    size_t alen = acceptor ? strlen(acceptor) : 0;

    if (alen == 0) {
        if (owner_len > NFS4_OPAQUE_LIMIT ||
            nfs4_owner_is_scoped_key(owner, owner_len)) {
            return -1;
        }
        memcpy(out, owner, owner_len);
        *out_len = owner_len;
        return 0;
    }

    if (alen >= EVPL_RPC2_GSS_PRINCIPAL_MAX ||
        (size_t) owner_len + alen + 4 > NFS4_OPAQUE_LIMIT) {
        return -1;
    }

    memcpy(out, owner, owner_len);
    memcpy(out + owner_len, acceptor, alen);
    out[owner_len + alen]     = (uint8_t) (alen >> 8);
    out[owner_len + alen + 1] = (uint8_t) alen;
    out[owner_len + alen + 2] = 0xA5;
    out[owner_len + alen + 3] = 0xC3;
    *out_len                  = (uint32_t) (owner_len + alen + 4);
    return 0;
} /* nfs4_client_owner_scope */

SYMBOL_EXPORT int
nfs4_client_acceptor_ok(
    const struct nfs4_client *c,
    const char               *acceptor)
{
    return !c || nfs_acceptor_may_manage(c->nfs4_client_acceptor, acceptor);
} /* nfs4_client_acceptor_ok */

static int
nfs4_principal_matches(
    const struct nfs4_client           *c,
    const struct nfs4_client_principal *p)
{
    if (!nfs4_acceptor_eq(c->nfs4_client_acceptor, p->acceptor)) {
        return 0;
    }

    if (c->nfs4_client_princ_flavor != p->flavor ||
        c->nfs4_client_princ_uid != p->uid ||
        c->nfs4_client_princ_gid != p->gid ||
        c->nfs4_client_princ_mach_len != p->machinename_len) {
        return 0;
    }
    return p->machinename_len == 0 ||
           memcmp(c->nfs4_client_princ_mach, p->machinename,
                  p->machinename_len) == 0;
} /* nfs4_principal_matches */

/*
 * SP4_MACH_CRED enforcement (RFC 8881 §2.10.8.3): a state-management operation
 * on a client that negotiated SP4_MACH_CRED must be issued with the same
 * (machine) credential that established the client at EXCHANGE_ID.  Returns 1
 * if the operation is permitted (client absent, or SP4_NONE, or the principal
 * matches), 0 if it must be rejected with NFS4ERR_WRONG_CRED.  SP4_SSV is never
 * negotiated (EXCHANGE_ID declines it -- see nfs4_set_state_protect), so the
 * only modes a client record can carry here are SP4_NONE and SP4_MACH_CRED.
 */
SYMBOL_EXPORT int
nfs4_client_mach_cred_ok(
    const struct nfs4_client           *c,
    const struct nfs4_client_principal *p)
{
    if (!c || c->nfs4_client_sp_how != SP4_MACH_CRED) {
        return 1;
    }
    return nfs4_principal_matches(c, p);
} /* nfs4_client_mach_cred_ok */

bool
nfs4_session_mach_cred_enforced(
    struct nfs4_client_table  *table,
    const struct nfs4_session *session)
{
    struct nfs4_client *c;
    bool                enforced;

    evpl_mutex_lock(&table->nfs4_ct_lock);
    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &session->nfs4_session_clientid,
              sizeof(session->nfs4_session_clientid), c);
    enforced = c && c->nfs4_client_sp_how == SP4_MACH_CRED;
    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return enforced;
} /* nfs4_session_mach_cred_enforced */

bool
nfs4_session_mach_cred_ok(
    struct nfs4_client_table           *table,
    const struct nfs4_session          *session,
    const struct nfs4_client_principal *p)
{
    struct nfs4_client *c;
    bool                ok;

    evpl_mutex_lock(&table->nfs4_ct_lock);
    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &session->nfs4_session_clientid,
              sizeof(session->nfs4_session_clientid), c);
    ok = nfs4_client_mach_cred_ok(c, p);
    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return ok;
} /* nfs4_session_mach_cred_ok */

SYMBOL_EXPORT enum nfs4_acceptor_check
nfs4_clientid_acceptor_check(
    struct nfs4_client_table *table,
    uint64_t                  clientid,
    const char               *acceptor)
{
    struct nfs4_client      *c;
    enum nfs4_acceptor_check rc;

    evpl_mutex_lock(&table->nfs4_ct_lock);
    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &clientid, sizeof(clientid), c);
    if (!c) {
        rc = NFS4_ACCEPTOR_NO_CLIENT;
    } else if (nfs_acceptor_may_use(c->nfs4_client_acceptor, acceptor)) {
        rc = NFS4_ACCEPTOR_OK;
    } else {
        rc = NFS4_ACCEPTOR_WRONG;
    }
    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return rc;
} /* nfs4_clientid_acceptor_check */

enum nfs4_acceptor_check
nfs4_session_acceptor_check(
    const struct nfs4_session *session,
    const char                *acceptor)
{
    const struct nfs_client *client = session->client_unified;

    if (!client || atomic_load_explicit(&client->record_gone,
                                        memory_order_acquire)) {
        return NFS4_ACCEPTOR_NO_CLIENT;
    }
    return nfs_acceptor_may_use(client->scope_acceptor, acceptor) ?
           NFS4_ACCEPTOR_OK : NFS4_ACCEPTOR_WRONG;
} /* nfs4_session_acceptor_check */

bool
nfs4_session_may_manage(
    const struct nfs4_session *session,
    const char                *acceptor)
{
    const struct nfs_client *client = session->client_unified;

    return !client || atomic_load_explicit(&client->record_gone,
                                           memory_order_acquire) ||
           nfs_acceptor_may_manage(client->scope_acceptor, acceptor);
} /* nfs4_session_may_manage */

/* Caller must hold table->nfs4_ct_lock.  Add a client to the by-owner table
 * unless it is already there. */
static inline void
nfs4_client_hash_owner_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c)
{
    if (c->nfs4_client_in_owner_table) {
        return;
    }

    HASH_ADD(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
             nfs4_client_owner, c->nfs4_client_owner_len, c);
    c->nfs4_client_in_owner_table = 1;
} /* nfs4_client_hash_owner_locked */

/* Caller must hold table->nfs4_ct_lock.  Creates a fresh (unconfirmed)
* client record under `clientid` (from the client ID allocator), brings up
* its unified state hierarchy, and inserts it into both hash tables. */
static struct nfs4_client *
nfs4_client_new_locked(
    struct nfs4_client_table           *table,
    uint64_t                            clientid,
    const void                         *owner,
    int                                 owner_len,
    uint64_t                            verifier,
    const struct nfs4_client_principal *p,
    uint8_t                             minorversion,
    bool                                add_to_owner)
{
    struct nfs4_client *c = calloc(1, sizeof(*c));

    c->nfs4_client_id            = clientid;
    c->nfs4_client_owner_len     = owner_len;
    c->nfs4_client_verifier      = verifier;
    c->nfs4_client_refcnt        = 1;
    c->nfs4_client_confirmed     = 0;
    c->nfs4_client_supersedes_id = 0;
    memcpy(c->nfs4_client_owner, owner, owner_len);

    c->nfs4_client_princ_flavor   = p->flavor;
    c->nfs4_client_princ_uid      = p->uid;
    c->nfs4_client_princ_gid      = p->gid;
    c->nfs4_client_princ_mach_len = p->machinename_len > NFS4_OPAQUE_LIMIT ?
        NFS4_OPAQUE_LIMIT : p->machinename_len;
    if (c->nfs4_client_princ_mach_len) {
        memcpy(c->nfs4_client_princ_mach, p->machinename,
               c->nfs4_client_princ_mach_len);
    }
    snprintf(c->nfs4_client_acceptor, sizeof(c->nfs4_client_acceptor), "%s",
             p->acceptor ? p->acceptor : "");

    strncpy(c->nfs4_client_domain, "unidentified", NFS4_OPAQUE_LIMIT);
    strncpy(c->nfs4_client_name, "unidentified", NFS4_OPAQUE_LIMIT);

    c->unified = nfs_client_alloc(c->nfs4_client_id, owner, owner_len,
                                  verifier, minorversion);
    nfs_client_set_scope(c->unified, c->nfs4_client_acceptor);

    /* A by-id-only record (add_to_owner=false) is an unconfirmed superseding
     * (reboot) record -- SETCLIENTID or EXCHANGE_ID -- that coexists with a
     * still-confirmed record holding the by-owner slot; it joins the
     * by-owner table when it is confirmed. */
    if (add_to_owner) {
        nfs4_client_hash_owner_locked(table, c);
    }
    HASH_ADD(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
             nfs4_client_id, sizeof(c->nfs4_client_id), c);

    return c;
} /* nfs4_client_new_locked */

/* Caller must hold table->nfs4_ct_lock.  Returns true if the client was
 * removed from the by-owner table. */
static inline bool
nfs4_client_unhash_owner_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c)
{
    if (!c->nfs4_client_in_owner_table) {
        return false;
    }

    HASH_DELETE(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner, c);
    c->nfs4_client_in_owner_table = 0;
    return true;
} /* nfs4_client_unhash_owner_locked */

/* Caller must hold table->nfs4_ct_lock.  Clear the client's reference to its
 * pending superseding registration and return that record, if it still
 * exists. */
static inline struct nfs4_client *
nfs4_client_take_pending_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c)
{
    struct nfs4_client *pending    = NULL;
    uint64_t            pending_id = c->nfs4_client_scid_pending_id;

    if (!pending_id) {
        return NULL;
    }

    c->nfs4_client_scid_pending_id = 0;
    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &pending_id, sizeof(pending_id), pending);
    return pending;
} /* nfs4_client_take_pending_locked */

/* Take the state client out of a record that is going away.  Sessions may keep
 * the client alive; the flag tells them the record is gone. */
static struct nfs_client *
nfs4_client_detach_unified(struct nfs4_client *c)
{
    struct nfs_client *unified = c->unified;

    if (unified) {
        atomic_store_explicit(&unified->record_gone, 1, memory_order_release);
        c->unified = NULL;
    }
    return unified;
} /* nfs4_client_detach_unified */

/* Caller must hold table->nfs4_ct_lock.  Unhashes a record from the tables
 * it is actually a member of and frees the bookkeeping struct, returning its
 * unified state hierarchy for the caller to tear down once the lock is
 * dropped.  A by-id-only record (an in-flight superseding registration) is
 * also unlinked from its confirmed record's pending pointer. */
static struct nfs_client *
nfs4_client_remove_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c)
{
    struct nfs_client *unified = nfs4_client_detach_unified(c);

    if (!nfs4_client_unhash_owner_locked(table, c)) {
        /* If a confirmed record for this owner names us as its in-flight
         * superseding registration, clear the reference. */
        struct nfs4_client *owner_rec;

        HASH_FIND(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
                  c->nfs4_client_owner, c->nfs4_client_owner_len, owner_rec);
        if (owner_rec &&
            owner_rec->nfs4_client_scid_pending_id == c->nfs4_client_id) {
            owner_rec->nfs4_client_scid_pending_id = 0;
        }
    }
    HASH_DELETE(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id, c);
    free(c);
    return unified;
} /* nfs4_client_remove_locked */

static struct nfs_client *
nfs4_client_remove_byid_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c);

struct nfs4_session *
nfs4_client_take_reclaimable_locked(struct nfs4_client_table *table)
{
    struct nfs4_session *list = table->nfs4_ct_reclaim;

    table->nfs4_ct_reclaim = NULL;
    return list;
} /* nfs4_client_take_reclaimable_locked */

static void
nfs4_session_retire_locked(
    struct nfs4_client_table *table,
    struct nfs4_session      *session);

/* Caller must hold table->nfs4_ct_lock.  Retire the client's sessions (see
 * nfs4_session_retire_locked).  With include_implicit false, implicit v4.0
 * sessions stay.  A persistent session's KV records are deleted by its
 * cleanup: the client is gone, so a hydrate must not rebuild it. */
static void
nfs4_client_remove_sessions_locked(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    bool                      include_implicit)
{
    struct nfs4_session *s, *tmp;

    HASH_ITER(nfs4_session_hh, table->nfs4_ct_sessions, s, tmp)
    {
        if (s->nfs4_session_clientid != client_id ||
            (!include_implicit && s->nfs4_session_implicit)) {
            continue;
        }

        nfs4_session_retire_locked(table, s);
    }
} /* nfs4_client_remove_sessions_locked */

/* Caller must hold table->nfs4_ct_lock. */
static int
nfs4_client_has_session_locked(
    struct nfs4_client_table *table,
    uint64_t                  client_id)
{
    struct nfs4_session *s, *tmp;

    HASH_ITER(nfs4_session_hh, table->nfs4_ct_sessions, s, tmp)
    {
        if (s->nfs4_session_clientid == client_id) {
            return 1;
        }
    }
    return 0;
} /* nfs4_client_has_session_locked */

/* Caller holds table->nfs4_ct_lock.  RFC 8881 §18.35.4.  Every branch that
 * needs a fresh client ID checks for `candidate` before changing anything, so
 * a call without one leaves the table as it found it (apart from fencing a
 * record whose lease is already cancelled, which is idempotent and always
 * correct) and reports need_id. */
static void
nfs4_client_exchange_id_locked(
    struct nfs4_client_table           *table,
    const void                         *owner,
    int                                 owner_len,
    uint64_t                            verifier,
    const struct nfs4_client_principal *principal,
    bool                                update,
    uint8_t                             minorversion,
    uint64_t                            candidate,
    struct nfs4_exchange_id_result     *out)
{
    struct nfs4_client *existing, *nc, *pending;

    out->status           = NFS4_OK;
    out->clientid         = 0;
    out->confirmed        = 0;
    out->sequenceid       = 1;
    out->destroy_unified  = NULL;
    out->destroy_unified2 = NULL;
    out->need_id          = false;

    HASH_FIND(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
              owner, owner_len, existing);

    if (existing && nfs4_client_needs_fence(existing)) {
        /* A confirmed record whose lease was cancelled matches nothing: its
         * state is gone, so case 2 must not hand its clientid back. */
        nfs4_client_fence_locked(table, existing);
        HASH_FIND(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
                  owner, owner_len, existing);
    }

    if (update) {
        /* EXCHGID4_FLAG_UPD_CONFIRMED_REC_A: an update targets an existing
         * *confirmed* record (RFC 8881 §18.35.4 cases 6/8/9).  Never mints. */
        if (!existing || !existing->nfs4_client_confirmed) {
            out->status = NFS4ERR_NOENT;
        } else if (!nfs4_principal_matches(existing, principal)) {
            out->status = NFS4ERR_PERM;
        } else if (existing->nfs4_client_verifier != verifier) {
            out->status = NFS4ERR_NOT_SAME;
        } else {
            out->clientid   = existing->nfs4_client_id;
            out->confirmed  = 1;
            out->sequenceid = existing->nfs4_client_cs_seqid + 1;
        }
        return;
    }

    if (!existing) {
        /* Case 1: brand-new owner. */
        if (!candidate) {
            goto need_id;
        }
        nc = nfs4_client_new_locked(table, candidate, owner, owner_len,
                                    verifier, principal, minorversion, true);
        out->clientid = nc->nfs4_client_id;
        return;
    }

    if (!existing->nfs4_client_confirmed) {
        /* Case 4: an unconfirmed record is always replaced -- the client
         * never proved ownership of its clientid, so a fresh one is issued. */
        if (!candidate) {
            goto need_id;
        }
        out->destroy_unified = nfs4_client_remove_locked(table, existing);
        nc                   = nfs4_client_new_locked(table, candidate, owner, owner_len,
                                                      verifier, principal, minorversion, true);
        out->clientid = nc->nfs4_client_id;
        return;
    }

    /* Confirmed record below.  It keeps the by-owner slot (and stays fully
     * usable) throughout; a reboot registration lives in the by-id table
     * only, referenced via scid_pending_id, until CREATE_SESSION confirms
     * it (RFC 8881 §18.35.4; same structure as the 4.0 SETCLIENTID path). */
    if (nfs4_principal_matches(existing, principal)) {
        if (existing->nfs4_client_verifier == verifier) {
            /* Case 2: identical owner+verifier+principal -- return the same
             * confirmed clientid with CONFIRMED_R, leaving every record
             * (including an in-flight superseding one) intact: case 2
             * mandates no state disturbance.  The client's next
             * CREATE_SESSION must follow the last one it sent, or it is
             * taken for a retransmit and answered with the old session. */
            out->clientid   = existing->nfs4_client_id;
            out->confirmed  = 1;
            out->sequenceid = existing->nfs4_client_cs_seqid + 1;
            return;
        }

        /* Case 5: same principal, new boot verifier -- the client rebooted.
         * Any earlier in-flight superseding record is replaced; the fresh
         * unconfirmed record is by-id-only and the confirmed record (and
         * its sessions) stay live until CREATE_SESSION confirms the new
         * one. */
        if (!candidate) {
            goto need_id;
        }
        pending = nfs4_client_take_pending_locked(table, existing);
        if (pending) {
            out->destroy_unified =
                nfs4_client_remove_byid_locked(table, pending);
        }
        nc = nfs4_client_new_locked(table, candidate, owner, owner_len, verifier,
                                    principal, minorversion, false);
        nc->nfs4_client_supersedes_id         = existing->nfs4_client_id;
        existing->nfs4_client_scid_pending_id = nc->nfs4_client_id;
        out->clientid                         = nc->nfs4_client_id;
        return;
    }

    /* Confirmed record owned by a different principal (RFC 8881 §18.35.4
     * case 3).  If the old client still holds session state this is a
     * collision (CLID_INUSE); otherwise the stale record -- and any
     * in-flight superseding record it carries -- is replaced. */
    if (nfs4_client_has_session_locked(table, existing->nfs4_client_id)) {
        out->status = NFS4ERR_CLID_INUSE;
        return;
    }

    if (!candidate) {
        goto need_id;
    }
    pending = nfs4_client_take_pending_locked(table, existing);
    if (pending) {
        out->destroy_unified2 =
            nfs4_client_remove_byid_locked(table, pending);
    }
    out->destroy_unified = nfs4_client_remove_locked(table, existing);
    nc                   = nfs4_client_new_locked(table, candidate, owner, owner_len,
                                                  verifier, principal, minorversion, true);
    out->clientid = nc->nfs4_client_id;
    return;

 need_id:
    out->status  = NFS4ERR_DELAY;
    out->need_id = true;
} /* nfs4_client_exchange_id_locked */

void
nfs4_client_exchange_id(
    struct nfs4_client_table           *table,
    const void                         *owner,
    int                                 owner_len,
    uint64_t                            verifier,
    const struct nfs4_client_principal *principal,
    bool                                update,
    uint8_t                             minorversion,
    uint64_t                            candidate,
    struct nfs4_exchange_id_result     *out)
{
    evpl_mutex_lock(&table->nfs4_ct_lock);
    nfs4_client_exchange_id_locked(table, owner, owner_len, verifier, principal,
                                   update, minorversion, candidate, out);
    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_exchange_id */

/* Caller holds the table lock.  Remove a record that lives in the by-id table
 * only (an in-flight superseding SETCLIENTID record), returning its unified
 * hierarchy for teardown outside the lock. */
static struct nfs_client *
nfs4_client_remove_byid_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c)
{
    struct nfs_client *unified = nfs4_client_detach_unified(c);

    HASH_DELETE(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id, c);
    free(c);
    return unified;
} /* nfs4_client_remove_byid_locked */

/* Caller holds the table lock.  Stamp a fresh, unique setclientid_confirm
 * verifier onto a record and mark a confirm pending.  The high half is this
 * boot's, so a confirm retransmitted from before a restart never matches a
 * record of the new boot (RFC 7530 §16.33.5). */
static void
nfs4_scid_set_confirm(
    struct nfs4_client_table *table,
    struct nfs4_client       *c)
{
    uint64_t v = ((uint64_t) table->nfs4_ct_confirm_boot << 32) |
        (table->nfs4_ct_next_confirm++ & NFS4_CONFIRM_SEQ_MASK);

    memcpy(c->nfs4_client_scid_confirm, &v, NFS4_VERIFIER_SIZE);
    c->nfs4_client_scid_confirm_valid = 1;
} /* nfs4_scid_set_confirm */

/* Does the client hold any open/lock-owner state?  Used for the SETCLIENTID
 * CLID_INUSE rule (RFC 7530 §16.33.5). */
static int
nfs4_client_has_state(const struct nfs4_client *c)
{
    return c->unified &&
           (c->unified->open_owners_by_str != NULL ||
            c->unified->lock_owners_by_str != NULL);
} /* nfs4_client_has_state */

/* Does the client hold any *leased* state?  DESTROY_CLIENTID (RFC 8881
 * §18.50.3) must refuse while any opens, locks, delegations or layouts remain,
 * which is a wider set than nfs4_client_has_state() tests -- that one serves
 * the SETCLIENTID CLID_INUSE rule (RFC 7530 §16.33.5) and deliberately looks
 * only at open/lock owners, which is the right test there.
 *
 * The owner hashes are not usable as the leased-state test: an owner record
 * outlives its last CLOSE/LOCKU (it caches the 4.0 seqid and replay slot), so
 * testing them reports BUSY for a client that has already released everything.
 * nfs_client_has_leased_state walks down to the actual state containers. */
static int
nfs4_client_has_leased_state(const struct nfs4_client *c)
{
    return c->unified && nfs_client_has_leased_state(c->unified);
} /* nfs4_client_has_leased_state */

bool
nfs4_client_needs_fence(const struct nfs4_client *c)
{
    return c->nfs4_client_confirmed && c->unified &&
           nfs_client_lease_cancelled(c->unified);
} /* nfs4_client_needs_fence */

/* Caller holds the table lock.  RFC 7530 §9.6.3.2: once a client's lease is
 * cancelled its clientid answers NFS4ERR_EXPIRED, and the client must use
 * SETCLIENTID + SETCLIENTID_CONFIRM "in order to establish a new clientid";
 * an NFSv4.1 client likewise starts over with EXCHANGE_ID + CREATE_SESSION.
 * Leaving the record in the by-owner table handed the dead clientid back to a
 * client that re-registered with the same verifier: v4.0 SETCLIENTID took the
 * callback-update branch, v4.1 EXCHANGE_ID took case 2 and answered
 * CONFIRMED_R ("no state was lost"), and CREATE_SESSION then revived the
 * record.  Either way the client could never open again.  Fencing:
 *
 *   - unhashes the record from the by-owner table, so the next SETCLIENTID or
 *     EXCHANGE_ID for the owner matches nothing and mints a fresh clientid;
 *   - keeps it in the by-id table as a tombstone, so the old clientid still
 *     answers NFS4ERR_EXPIRED until the lease sweep retires it;
 *   - invalidates its confirm verifier, so a retransmitted
 *     SETCLIENTID_CONFIRM that misses the reply cache cannot report success;
 *   - hands the by-owner slot to a reboot registration that was waiting to
 *     supersede this record, which otherwise would HASH_ADD itself next to a
 *     newer record for the same owner when it is confirmed;
 *   - destroys the record's v4.1 sessions, so the client's next SEQUENCE
 *     fails with NFS4ERR_BADSESSION, and a CREATE_SESSION on the old
 *     clientid is NFS4ERR_STALE_CLIENTID (nfs4_client_create_session_classify)
 *     rather than a revival.  Implicit v4.0 sessions stay until the tombstone
 *     is retired: they are how the old clientid still resolves.
 *
 * Idempotent: the lease sweep calls it when it reaps a confirmed client, and
 * SETCLIENTID, SETCLIENTID_CONFIRM, EXCHANGE_ID and CREATE_SESSION call it
 * when they find a confirmed record whose lease is already cancelled; the
 * first of them does the work. */
void
nfs4_client_fence_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c)
{
    struct nfs4_client *pending, *holder;
    uint64_t            now_ns;

    if (c->nfs4_client_fenced_ns) {
        return;
    }

    now_ns                   = nfs_lease_now_ns();
    c->nfs4_client_fenced_ns = now_ns ? now_ns : 1;

    nfs4_client_unhash_owner_locked(table, c);

    c->nfs4_client_scid_confirm_valid = 0;
    c->nfs4_client_scid_cb_valid      = 0;

    pending = nfs4_client_take_pending_locked(table, c);
    if (pending && pending->nfs4_client_supersedes_id == c->nfs4_client_id) {
        pending->nfs4_client_supersedes_id = 0;

        HASH_FIND(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
                  pending->nfs4_client_owner,
                  pending->nfs4_client_owner_len, holder);
        if (!holder) {
            nfs4_client_hash_owner_locked(table, pending);
        }
    }

    nfs4_client_remove_sessions_locked(table, c->nfs4_client_id, false);

    chimera_nfs_info("NFS4 Client 0x%016llx lease cancelled; it must register a new "
                     "clientid", (unsigned long long) c->nfs4_client_id);
} /* nfs4_client_fence_locked */

/* Caller holds the table lock.  Drop a fenced record's tombstone once it has
 * been held long enough: destroy the implicit sessions that still name it,
 * then unhash and free the record.  From here on its clientid answers
 * NFS4ERR_STALE_CLIENTID.  The state hierarchy is returned for
 * nfs_client_destroy outside the lock. */
struct nfs_client *
nfs4_client_retire_locked(
    struct nfs4_client_table *table,
    struct nfs4_client       *c)
{
    nfs4_client_remove_sessions_locked(table, c->nfs4_client_id, true);

    return nfs4_client_remove_locked(table, c);
} /* nfs4_client_retire_locked */

/* Caller holds table->nfs4_ct_lock.  RFC 7530 §16.33.5.  As for
 * nfs4_client_exchange_id_locked, a branch that needs a fresh client ID checks
 * for `candidate` before changing anything. */
static void
nfs4_client_setclientid_locked(
    struct nfs4_client_table           *table,
    const void                         *owner,
    int                                 owner_len,
    uint64_t                            verifier,
    const struct nfs4_client_principal *principal,
    uint8_t                             minorversion,
    uint64_t                            candidate,
    struct nfs4_setclientid_result     *out)
{
    struct nfs4_client *existing, *nc, *pending;

    out->status          = NFS4_OK;
    out->clientid        = 0;
    out->destroy_unified = NULL;
    out->need_id         = false;
    memset(out->confirm, 0, NFS4_VERIFIER_SIZE);

    HASH_FIND(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
              owner, owner_len, existing);

    if (existing && nfs4_client_needs_fence(existing)) {
        /* The confirmed record's lease was cancelled: whatever the verifier,
         * the client gets a new clientid (RFC 7530 §9.6.3.2).  Fencing frees
         * the by-owner slot or hands it to a pending reboot registration;
         * carry on with whatever now holds it. */
        nfs4_client_fence_locked(table, existing);
        HASH_FIND(nfs4_client_hh_by_owner, table->nfs4_ct_clients_by_owner,
                  owner, owner_len, existing);
    }

    if (!existing) {
        /* No record for this owner: create an unconfirmed one. */
        if (!candidate) {
            goto need_id;
        }
        nc = nfs4_client_new_locked(table, candidate, owner, owner_len, verifier,
                                    principal, minorversion, true);
        nfs4_scid_set_confirm(table, nc);
        out->clientid = nc->nfs4_client_id;
        memcpy(out->confirm, nc->nfs4_client_scid_confirm, NFS4_VERIFIER_SIZE);
        return;
    }

    if (!existing->nfs4_client_confirmed) {
        /* The by-owner record is itself unconfirmed (no confirmed record for
         * this owner yet) -- RFC 7530 §16.33.5: any unconfirmed record is
         * replaced by a fresh one with a new clientid. */
        if (!candidate) {
            goto need_id;
        }
        out->destroy_unified = nfs4_client_remove_locked(table, existing);
        nc                   = nfs4_client_new_locked(table, candidate, owner, owner_len,
                                                      verifier, principal,
                                                      minorversion, true);
        nfs4_scid_set_confirm(table, nc);
        out->clientid = nc->nfs4_client_id;
        memcpy(out->confirm, nc->nfs4_client_scid_confirm, NFS4_VERIFIER_SIZE);
        return;
    }

    /* A confirmed record exists for this owner. */

    /* Different principal while the confirmed client still holds state is a
     * collision (RFC 7530 §16.33.5 -- NFS4ERR_CLID_INUSE). */
    if (!nfs4_principal_matches(existing, principal) &&
        nfs4_client_has_state(existing)) {
        out->status = NFS4ERR_CLID_INUSE;
        return;
    }

    /* Only a different verifier (client reboot) or a different principal with
     * no state issues a new clientid; check before touching anything. */
    if (!(nfs4_principal_matches(existing, principal) &&
          existing->nfs4_client_verifier == verifier) && !candidate) {
        goto need_id;
    }

    /* A new SETCLIENTID supersedes any earlier in-flight unconfirmed record
     * for this owner (RFC 7530 §16.33.5 cases 4c/4d/4e). */
    pending = nfs4_client_take_pending_locked(table, existing);
    if (pending) {
        out->destroy_unified = nfs4_client_remove_byid_locked(table, pending);
    }

    if (nfs4_principal_matches(existing, principal) &&
        existing->nfs4_client_verifier == verifier) {
        /* Same verifier + principal: a callback-info update of the confirmed
         * record.  Same clientid, a fresh confirm verifier; the confirmed
         * record stays usable until (if ever) the update is confirmed.  It may
         * have been registered with EXCHANGE_ID; from here on its state is
         * also open to NFSv4.0 requests, which know no session. */
        if (existing->unified) {
            atomic_store_explicit(&existing->unified->minor, 0,
                                  memory_order_relaxed);
        }
        nfs4_scid_set_confirm(table, existing);
        out->clientid = existing->nfs4_client_id;
        memcpy(out->confirm, existing->nfs4_client_scid_confirm,
               NFS4_VERIFIER_SIZE);
        return;
    }

    /* Different verifier (client reboot) or different principal with no state:
     * issue a new clientid via a superseding unconfirmed record kept in the
     * by-id table only.  The confirmed record remains live and usable until
     * this one is confirmed. */
    nc = nfs4_client_new_locked(table, candidate, owner, owner_len, verifier,
                                principal, minorversion, false);
    nc->nfs4_client_supersedes_id = existing->nfs4_client_id;
    nfs4_scid_set_confirm(table, nc);
    existing->nfs4_client_scid_pending_id = nc->nfs4_client_id;
    out->clientid                         = nc->nfs4_client_id;
    memcpy(out->confirm, nc->nfs4_client_scid_confirm, NFS4_VERIFIER_SIZE);
    return;

 need_id:
    out->status  = NFS4ERR_DELAY;
    out->need_id = true;
} /* nfs4_client_setclientid_locked */

void
nfs4_client_setclientid(
    struct nfs4_client_table           *table,
    const void                         *owner,
    int                                 owner_len,
    uint64_t                            verifier,
    const struct nfs4_client_principal *principal,
    uint8_t                             minorversion,
    uint64_t                            candidate,
    struct nfs4_setclientid_result     *out)
{
    evpl_mutex_lock(&table->nfs4_ct_lock);
    nfs4_client_setclientid_locked(table, owner, owner_len, verifier, principal,
                                   minorversion, candidate, out);
    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_setclientid */

/* ------------------------------------------------------------------ *
*  asynchronous registration                                         *
* ------------------------------------------------------------------ */


SYMBOL_EXPORT nfsstat4
nfs4_clientid_alloc_status_to_nfs(int status)
{
    return clientid_allocator_status_is_transient(status) ?
           NFS4ERR_DELAY : NFS4ERR_SERVERFAULT;
} /* nfs4_clientid_alloc_status_to_nfs */

static inline int
nfs4_reg_str_kept(int len)
{
    return len > NFS4_REG_STR_MAX ? NFS4_REG_STR_MAX : len;
} /* nfs4_reg_str_kept */

/* Does `a` describe exactly the request the reservation was made for?  Only
 * then may it be coalesced; a request that differs in any argument that
 * affects the outcome is a different attempt. */
static bool
nfs4_reg_identical(
    const struct nfs4_pending_exchange *p,
    const struct nfs4_reg_args         *a)
{
    int mach_len = a->principal.machinename_len > NFS4_OPAQUE_LIMIT ?
        NFS4_OPAQUE_LIMIT : a->principal.machinename_len;

    if (p->kind != a->kind || p->verifier != a->verifier ||
        p->minorversion != a->minorversion ||
        p->princ_flavor != a->principal.flavor ||
        p->princ_uid != a->principal.uid || p->princ_gid != a->principal.gid ||
        p->princ_mach_len != mach_len ||
        (mach_len && memcmp(p->princ_mach, a->principal.machinename, mach_len))) {
        return false;
    }
    if (a->kind == NFS4_REG_EXCHANGE_ID) {
        return p->update == a->update && p->eia_flags == a->eia_flags &&
               p->spa_how == a->spa_how;
    }
    return p->cb_program == a->cb_program && p->cb_ident == a->cb_ident &&
           p->cb_netid_len == a->cb_netid_len && p->cb_addr_len == a->cb_addr_len &&
           memcmp(p->cb_netid, a->cb_netid, nfs4_reg_str_kept(a->cb_netid_len)) == 0 &&
           memcmp(p->cb_addr, a->cb_addr, nfs4_reg_str_kept(a->cb_addr_len)) == 0;
} /* nfs4_reg_identical */

static void
nfs4_reg_principal(
    const struct nfs4_pending_exchange *p,
    struct nfs4_client_principal       *out)
{
    out->flavor          = p->princ_flavor;
    out->uid             = p->princ_uid;
    out->gid             = p->princ_gid;
    out->machinename     = (const char *) p->princ_mach;
    out->machinename_len = p->princ_mach_len;
    out->acceptor        = p->princ_acceptor;
} /* nfs4_reg_principal */

/* Caller holds the table lock.  Classify the reservation's request with
 * `candidate` (0 = none available). */
static void
nfs4_reg_classify_locked(
    struct nfs4_client_table           *table,
    const struct nfs4_pending_exchange *p,
    uint64_t                            candidate,
    struct nfs4_reg_outcome            *out)
{
    struct nfs4_client_principal principal;

    nfs4_reg_principal(p, &principal);
    if (p->kind == NFS4_REG_SETCLIENTID) {
        nfs4_client_setclientid_locked(table, p->owner, p->owner_len, p->verifier,
                                       &principal, p->minorversion, candidate,
                                       &out->scid);
    } else {
        nfs4_client_exchange_id_locked(table, p->owner, p->owner_len, p->verifier,
                                       &principal, p->update, p->minorversion,
                                       candidate, &out->eid);
    }
} /* nfs4_reg_classify_locked */

static void
nfs4_reg_set_status(
    enum nfs4_reg_kind       kind,
    struct nfs4_reg_outcome *out,
    nfsstat4                 status)
{
    if (kind == NFS4_REG_SETCLIENTID) {
        memset(&out->scid, 0, sizeof(out->scid));
        out->scid.status = status;
    } else {
        memset(&out->eid, 0, sizeof(out->eid));
        out->eid.status = status;
    }
} /* nfs4_reg_set_status */

SYMBOL_EXPORT enum nfs4_reg_begin
nfs4_client_reg_begin(
    struct nfs4_client_table     *table,
    const struct nfs4_reg_args   *a,
    const struct nfs4_reg_waiter *self,
    struct nfs4_reg_outcome      *out,
    uint64_t                     *token)
{
    struct nfs4_pending_exchange *p;
    enum nfs4_reg_begin           rc = NFS4_REG_DONE;
    bool need_id;

    memset(out, 0, sizeof(*out));

    if (a->owner_len < 0 || a->owner_len > NFS4_OPAQUE_LIMIT ||
        a->cb_netid_len < 0 || a->cb_addr_len < 0) {
        nfs4_reg_set_status(a->kind, out, NFS4ERR_INVAL);
        return NFS4_REG_DONE;
    }

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(hh, table->nfs4_ct_pending, a->owner, a->owner_len, p);
    if (p) {
        if (nfs4_reg_identical(p, a) && p->nwaiters < 1 + NFS4_REG_MAX_WAITERS) {
            /* Same request again while the first is still being served
             * (a retransmission, possibly over a new connection): answer it
             * with the original's result. */
            p->waiters[p->nwaiters++] = *self;
            rc                        = NFS4_REG_WAITING;
        } else {
            nfs4_reg_set_status(a->kind, out, NFS4ERR_DELAY);
        }
        evpl_mutex_unlock(&table->nfs4_ct_lock);
        return rc;
    }

    if (a->kind == NFS4_REG_SETCLIENTID) {
        nfs4_client_setclientid_locked(table, a->owner, a->owner_len, a->verifier,
                                       &a->principal, a->minorversion, 0, &out->scid);
        need_id = out->scid.need_id;
    } else {
        nfs4_client_exchange_id_locked(table, a->owner, a->owner_len, a->verifier,
                                       &a->principal, a->update, a->minorversion, 0,
                                       &out->eid);
        need_id = out->eid.need_id;
    }

    if (need_id) {
        p = calloc(1, sizeof(*p));
        if (!p) {
            nfs4_reg_set_status(a->kind, out, NFS4ERR_DELAY);
            evpl_mutex_unlock(&table->nfs4_ct_lock);
            return NFS4_REG_DONE;
        }
        memcpy(p->owner, a->owner, a->owner_len);
        p->owner_len      = a->owner_len;
        p->token          = ++table->nfs4_ct_pending_token;
        p->kind           = a->kind;
        p->verifier       = a->verifier;
        p->princ_flavor   = a->principal.flavor;
        p->princ_uid      = a->principal.uid;
        p->princ_gid      = a->principal.gid;
        p->princ_mach_len = a->principal.machinename_len > NFS4_OPAQUE_LIMIT ?
            NFS4_OPAQUE_LIMIT : a->principal.machinename_len;
        if (p->princ_mach_len) {
            memcpy(p->princ_mach, a->principal.machinename, p->princ_mach_len);
        }
        snprintf(p->princ_acceptor, sizeof(p->princ_acceptor), "%s",
                 a->principal.acceptor ? a->principal.acceptor : "");
        p->minorversion = a->minorversion;
        p->update       = a->update;
        p->eia_flags    = a->eia_flags;
        p->spa_how      = a->spa_how;
        p->cb_program   = a->cb_program;
        p->cb_ident     = a->cb_ident;
        p->cb_netid_len = a->cb_netid_len;
        p->cb_addr_len  = a->cb_addr_len;
        if (a->cb_netid_len) {
            memcpy(p->cb_netid, a->cb_netid, nfs4_reg_str_kept(a->cb_netid_len));
        }
        if (a->cb_addr_len) {
            memcpy(p->cb_addr, a->cb_addr, nfs4_reg_str_kept(a->cb_addr_len));
        }
        p->waiters[0] = *self;
        p->nwaiters   = 1;
        HASH_ADD(hh, table->nfs4_ct_pending, owner, p->owner_len, p);
        *token = p->token;
        rc     = NFS4_REG_ALLOCATE;
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return rc;
} /* nfs4_client_reg_begin */

SYMBOL_EXPORT enum nfs4_reg_commit
nfs4_client_reg_commit(
    struct nfs4_client_table *table,
    const void               *owner,
    int                       owner_len,
    uint64_t                  token,
    int                       alloc_status,
    uint64_t                  candidate,
    struct nfs4_reg_outcome  *out)
{
    struct nfs4_pending_exchange *p;
    struct nfs4_client           *dup;
    enum nfs4_reg_commit          rc = NFS4_REG_COMMITTED;
    bool need_id;
    char idbuf[160];

    memset(out, 0, sizeof(*out));

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(hh, table->nfs4_ct_pending, owner, owner_len, p);
    if (!p || p->token != token) {
        evpl_mutex_unlock(&table->nfs4_ct_lock);
        return NFS4_REG_STALE;
    }

    /* Classify again first, without a candidate (which changes nothing but
     * the idempotent fence): the client may have been confirmed, fenced or
     * superseded while the allocation was in flight.  If the request no
     * longer needs a fresh ID it is answered from that classification and
     * any candidate is simply abandoned, whatever the allocator said. */
    nfs4_reg_classify_locked(table, p, 0, out);
    need_id = p->kind == NFS4_REG_SETCLIENTID ? out->scid.need_id : out->eid.need_id;
    if (!need_id) {
        goto out_unlock;
    }

    if (alloc_status) {
        nfs4_reg_set_status(p->kind, out, nfs4_clientid_alloc_status_to_nfs(alloc_status));
        goto out_unlock;
    }

    /* Opacity-preserving collision check: compare the whole ID with every
     * client this node knows, never decode it.  A hit means an allocator bug
     * or an older-format ID that happens to be equal; discard it (never
     * reuse) and try another. */
    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &candidate, sizeof(candidate), dup);
    if (dup) {
        clientid_format(candidate, idbuf, sizeof(idbuf));
        chimera_nfs_error("NFS4 client ID allocator returned %s, which is already in "
                          "use; discarding it (attempt %d of %d)", idbuf,
                          p->collisions + 1, NFS4_REG_MAX_COLLISIONS);
        if (++p->collisions < NFS4_REG_MAX_COLLISIONS) {
            rc = NFS4_REG_RETRY;
            memset(out, 0, sizeof(*out));
        } else {
            nfs4_reg_set_status(p->kind, out, NFS4ERR_SERVERFAULT);
        }
        goto out_unlock;
    }

    /* Commit: the same classification, now with the checked candidate. */
    memset(out, 0, sizeof(*out));
    nfs4_reg_classify_locked(table, p, candidate, out);

 out_unlock:
    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return rc;
} /* nfs4_client_reg_commit */

SYMBOL_EXPORT int
nfs4_client_reg_finish(
    struct nfs4_client_table *table,
    const void               *owner,
    int                       owner_len,
    uint64_t                  token,
    struct nfs4_reg_waiter   *waiters,
    int                       max_waiters)
{
    struct nfs4_pending_exchange *p;
    int                           n = 0;

    evpl_mutex_lock(&table->nfs4_ct_lock);
    HASH_FIND(hh, table->nfs4_ct_pending, owner, owner_len, p);
    if (p && p->token == token) {
        HASH_DEL(table->nfs4_ct_pending, p);
        n = p->nwaiters < max_waiters ? p->nwaiters : max_waiters;
        memcpy(waiters, p->waiters, n * sizeof(*waiters));
        free(p);
    }
    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return n;
} /* nfs4_client_reg_finish */

nfsstat4
nfs4_client_setclientid_confirm(
    struct nfs4_client_table           *table,
    uint64_t                            clientid,
    const uint8_t                      *confirm,
    const struct nfs4_client_principal *principal,
    struct nfs_client                 **destroy_unified)
{
    struct nfs4_client *r, *old;
    nfsstat4            status;

    *destroy_unified = NULL;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &clientid, sizeof(clientid), r);

    if (!r) {
        status = NFS4ERR_STALE_CLIENTID;
        goto out_unlock;
    }

    if (r->unified && nfs_client_lease_cancelled(r->unified)) {
        /* Nothing to confirm on a record whose lease is gone: neither a
         * retransmitted confirm of a fenced client nor a late confirm of a
         * reaped unconfirmed one may report success. */
        if (r->nfs4_client_confirmed) {
            nfs4_client_fence_locked(table, r);
        }
        status = NFS4ERR_STALE_CLIENTID;
        goto out_unlock;
    }

    if (!r->nfs4_client_scid_confirm_valid ||
        memcmp(confirm, r->nfs4_client_scid_confirm, NFS4_VERIFIER_SIZE) != 0) {
        /* The (clientid, verifier) pair does not name a record awaiting
         * confirmation.  SETCLIENTID_CONFIRM's error set (RFC 7530 §13 / §16.34.5)
         * specifies NFS4ERR_STALE_CLIENTID here; NFS4ERR_STALE_STATEID is only
         * valid for stateid operations. */
        status = NFS4ERR_STALE_CLIENTID;
        goto out_unlock;
    }

    /* RFC 7530 §16.34.5: in every case where the confirm names an existing
     * record, "if the principals of the records do not match that of the
     * SETCLIENTID_CONFIRM, the server returns NFS4ERR_CLID_INUSE".  Without
     * it a principal that learns the {clientid, confirm verifier} pair --
     * the confirm verifiers being a monotonic counter -- can confirm, and on
     * a reboot record supersede, a client it did not create. */
    if (!nfs4_principal_matches(r, principal)) {
        status = NFS4ERR_CLID_INUSE;
        goto out_unlock;
    }

    if (!r->nfs4_client_confirmed) {
        /* Promote the unconfirmed record.  If it superseded a confirmed one
         * (client reboot), tear that record and its sessions down now and move
         * this record into the by-owner table. */
        if (r->nfs4_client_supersedes_id) {
            uint64_t oldid = r->nfs4_client_supersedes_id;

            r->nfs4_client_supersedes_id = 0;

            HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
                      &oldid, sizeof(oldid), old);
            if (old) {
                nfs4_client_remove_sessions_locked(table, oldid, true);

                old->nfs4_client_scid_pending_id = 0;
                nfs4_client_unhash_owner_locked(table, old);
                HASH_DELETE(nfs4_client_hh_by_id,
                            table->nfs4_ct_clients_by_id, old);
                *destroy_unified = nfs4_client_detach_unified(old);
                free(old);
            }

            nfs4_client_hash_owner_locked(table, r);
        }
        r->nfs4_client_confirmed = 1;
    }

    /* The confirm verifier stays valid so a retransmitted SETCLIENTID_CONFIRM
     * with the same {clientid, verifier} is idempotent (NFS4_OK); a later
     * SETCLIENTID overwrites it. */
    status = NFS4_OK;

 out_unlock:
    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return status;
} /* nfs4_client_setclientid_confirm */

void
nfs4_client_create_session_classify(
    struct nfs4_client_table           *table,
    uint64_t                            client_id,
    uint32_t                            csa_sequence,
    const struct nfs4_client_principal *principal,
    struct nfs4_cs_classify            *out)
{
    struct nfs4_client *c;

    memset(out, 0, sizeof(*out));

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c && c->unified && !c->nfs4_client_confirmed &&
        (c->unified->expired ||
         atomic_load_explicit(&c->unified->courtesy, memory_order_acquire))) {
        out->action = NFS4_CS_ERROR;
        out->status = NFS4ERR_STALE_CLIENTID;
        goto out_unlock;
    }

    if (c && nfs4_client_needs_fence(c)) {
        /* A confirmed clientid whose lease was cancelled is not revived: its
         * state is gone and the client must EXCHANGE_ID for a new one. */
        nfs4_client_fence_locked(table, c);
        out->action = NFS4_CS_ERROR;
        out->status = NFS4ERR_STALE_CLIENTID;
        goto out_unlock;
    }

    if (c && c->unified) {
        /* CREATE_SESSION is client liveness on a clientid the server still
         * holds: renew so the window to the client's first SEQUENCE cannot
         * trip the sweep, which also resumes a courtesy client. */
        nfs_client_touch(c->unified);
    }

    if (!c) {
        out->action = NFS4_CS_ERROR;
        out->status = NFS4ERR_STALE_CLIENTID;
    } else if (csa_sequence == c->nfs4_client_cs_seqid) {
        /* Retransmit of the last request, or -- before any request -- the
         * contrived (eir_sequenceid - 1) value (RFC 8881 §18.36.4). */
        if (c->nfs4_client_cs_have_reply) {
            out->action   = NFS4_CS_REPLAY;
            out->status   = c->nfs4_client_cs_reply_status;
            out->sequence = c->nfs4_client_cs_reply_sequence;
            out->flags    = c->nfs4_client_cs_reply_flags;
            out->fore     = c->nfs4_client_cs_reply_fore;
            out->back     = c->nfs4_client_cs_reply_back;
            memcpy(out->sessionid, c->nfs4_client_cs_reply_sessionid,
                   NFS4_SESSIONID_SIZE);
        } else {
            out->action = NFS4_CS_ERROR;
            out->status = NFS4ERR_SEQ_MISORDERED;
        }
    } else if (csa_sequence == c->nfs4_client_cs_seqid + 1) {
        out->action       = NFS4_CS_NEW;
        out->confirmed    = c->nfs4_client_confirmed;
        out->principal_ok = nfs4_principal_matches(c, principal);
    } else {
        out->action = NFS4_CS_ERROR;
        out->status = NFS4ERR_SEQ_MISORDERED;
    }

 out_unlock:
    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_create_session_classify */

void
nfs4_client_create_session_cache(
    struct nfs4_client_table    *table,
    uint64_t                     client_id,
    uint32_t                     csa_sequence,
    nfsstat4                     status,
    const uint8_t               *sessionid,
    uint32_t                     sequence,
    uint32_t                     flags,
    const struct channel_attrs4 *fore,
    const struct channel_attrs4 *back)
{
    struct nfs4_client *c;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c) {
        c->nfs4_client_cs_seqid        = csa_sequence;
        c->nfs4_client_cs_have_reply   = 1;
        c->nfs4_client_cs_reply_status = status;

        if (status == NFS4_OK) {
            memcpy(c->nfs4_client_cs_reply_sessionid, sessionid,
                   NFS4_SESSIONID_SIZE);
            c->nfs4_client_cs_reply_sequence = sequence;
            c->nfs4_client_cs_reply_flags    = flags;
            c->nfs4_client_cs_reply_fore     = *fore;
            c->nfs4_client_cs_reply_back     = *back;
            /* Drop the borrowed ca_rdma_ird pointers; see header. */
            c->nfs4_client_cs_reply_fore.num_ca_rdma_ird = 0;
            c->nfs4_client_cs_reply_fore.ca_rdma_ird     = NULL;
            c->nfs4_client_cs_reply_back.num_ca_rdma_ird = 0;
            c->nfs4_client_cs_reply_back.ca_rdma_ird     = NULL;
        }
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_create_session_cache */

bool
nfs4_client_mark_reclaim_complete(
    struct nfs4_client_table *table,
    uint64_t                  client_id)
{
    struct nfs4_client *c;
    bool                already = false;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c) {
        already                         = c->nfs4_client_reclaim_complete;
        c->nfs4_client_reclaim_complete = 1;
        if (c->unified) {
            atomic_store(&c->unified->reclaim_needed, false);
        }
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return already;
} /* nfs4_client_mark_reclaim_complete */

bool
nfs4_client_reclaim_complete(
    struct nfs4_client_table *table,
    uint64_t                  client_id)
{
    struct nfs4_client *c;
    bool                complete = false;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c) {
        complete = c->nfs4_client_reclaim_complete;
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return complete;
} /* nfs4_client_reclaim_complete */

bool
nfs4_client_needs_reclaim_complete(
    struct nfs4_client_table *table,
    uint64_t                  client_id)
{
    struct nfs4_client *c;
    bool                needs = true;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c) {
        needs = !c->nfs4_client_reclaim_complete && !c->nfs4_client_recovered;
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return needs;
} /* nfs4_client_needs_reclaim_complete */

void
nfs4_client_mark_failover(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    bool                      recovered)
{
    struct nfs4_client *c;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c && !c->nfs4_client_failover_marked) {
        c->nfs4_client_failover_marked  = 1;
        c->nfs4_client_reclaim_complete = 0;
        c->nfs4_client_recovered        = recovered;
        if (c->unified) {
            atomic_store(&c->unified->reclaim_needed, true);
        }
    } else if (c && recovered) {
        c->nfs4_client_recovered = 1;
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_mark_failover */

nfsstat4
nfs4_client_destroy_clientid(
    struct nfs4_client_table  *table,
    struct nfs_state_table    *state_table,
    struct chimera_vfs_thread *vfs_thread,
    uint64_t                   client_id)
{
    struct nfs4_client *c;
    struct nfs_client  *unified;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (!c) {
        evpl_mutex_unlock(&table->nfs4_ct_lock);
        return NFS4ERR_STALE_CLIENTID;
    }

    /* RFC 8881 §18.50.3: a client that still owns sessions cannot be
     * destroyed -- the client must DESTROY_SESSION them first. */
    if (nfs4_client_has_session_locked(table, client_id)) {
        evpl_mutex_unlock(&table->nfs4_ct_lock);
        return NFS4ERR_CLIENTID_BUSY;
    }

    /* Sessions are only half the rule: §18.50.3 makes CLIENTID_BUSY a MUST
     * while opens, locks, delegations, layouts and/or wants remain on the
     * clientid's unexpired lease, not merely while sessions do.  Destroying
     * the record here would tear that leased state down underneath its
     * holder, which is exactly what the error exists to prevent -- a client
     * that DESTROY_SESSIONs and then DESTROY_CLIENTIDs must be refused while
     * it still holds opens. */
    if (nfs4_client_has_leased_state(c)) {
        evpl_mutex_unlock(&table->nfs4_ct_lock);
        return NFS4ERR_CLIENTID_BUSY;
    }

    unified = nfs4_client_remove_locked(table, c);

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    if (unified) {
        nfs_client_destroy(unified, state_table, vfs_thread, false);
    }

    return NFS4_OK;
} /* nfs4_client_destroy_clientid */

bool
nfs4_client_confirm(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    struct nfs_client       **destroy_unified)
{
    struct nfs4_client *c, *old;

    *destroy_unified = NULL;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (!c) {
        evpl_mutex_unlock(&table->nfs4_ct_lock);
        return false;
    }

    c->nfs4_client_confirmed = 1;

    if (c->unified) {
        /* CREATE_SESSION is the 4.1+ confirmation, so the client's recovery
         * record is refreshed from here on, as for SETCLIENTID_CONFIRM. */
        c->unified->confirmed = 1;
    }

    if (c->nfs4_client_supersedes_id) {
        uint64_t oldid = c->nfs4_client_supersedes_id;

        c->nfs4_client_supersedes_id = 0;

        HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
                  &oldid, sizeof(oldid), old);

        if (old) {
            /* Tear down the superseded client's sessions so a stale-session
             * reference returns NFS4ERR_BADSESSION. */
            nfs4_client_remove_sessions_locked(table, oldid, true);

            /* The superseded confirmed record held the by-owner slot until
             * this confirmation; unhash it everywhere and hand its state
             * out for teardown. */
            old->nfs4_client_scid_pending_id = 0;
            nfs4_client_unhash_owner_locked(table, old);
            HASH_DELETE(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
                        old);
            *destroy_unified = nfs4_client_detach_unified(old);
            free(old);
        }
    }

    /* A promoted superseding record takes over the by-owner slot. */
    nfs4_client_hash_owner_locked(table, c);

    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return true;
} /* nfs4_client_confirm */

/* Cross-client aggregation of the per-client share-reservation checks in
 * nfs4_state.c: share reservations constrain EVERY accessor of a file, not
 * just other owners of one client (RFC 7530 §9.10 / RFC 8881 §9.7).  The
 * table lock orders before per-client locks; nothing acquires the table
 * lock while holding a client lock (nfs_client_destroy runs outside it by
 * design). */
SYMBOL_EXPORT nfsstat4
nfs4_clients_check_io_denied(
    struct nfs4_client_table *table,
    const uint8_t            *fh,
    uint16_t                  fh_len,
    uint32_t                  requested_access)
{
    struct nfs4_client *c, *tmp;
    nfsstat4            status = NFS4_OK;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_ITER(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id, c, tmp)
    {
        if (!c->unified) {
            continue;
        }
        status = nfs_client_check_io_denied(c->unified, NULL, fh, fh_len,
                                            requested_access);
        if (status != NFS4_OK) {
            break;
        }
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return status;
} /* nfs4_clients_check_io_denied */

static void
nfs4_share_test_done(
    uint8_t outcome,
    void   *private_data)
{
    struct nfs_request       *req       = private_data;
    struct chimera_vfs_state *vfs_state = req->thread->vfs->vfs_state;
    nfsstat4                  status;
    nfs4_share_test_resume_t  resume;

    if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED) {
        status = NFS4_OK;
    } else if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
        status = NFS4ERR_DELAY;
    } else {
        status = NFS4ERR_LOCKED;
    }
    if (req->share_test_file) {
        chimera_vfs_state_put(vfs_state, req->share_test_file);
        req->share_test_file = NULL;
    }
    resume                 = req->share_test_resume;
    req->share_test_resume = NULL;
    resume(req, status);
} /* nfs4_share_test_done */

SYMBOL_EXPORT void
nfs4_clients_check_io_share_test(
    struct nfs_request      *req,
    const uint8_t           *fh,
    uint16_t                 fh_len,
    uint32_t                 requested_access,
    nfs4_share_test_resume_t resume,
    void                    *resume_private)
{
    struct chimera_vfs_state      *vfs_state = req->thread->vfs->vfs_state;
    struct chimera_vfs_file_state *file_state;
    uint8_t                        access = 0;

    if (requested_access & OPEN4_SHARE_ACCESS_READ) {
        access |= CHIMERA_CLAIM_R;
    }
    if (requested_access & OPEN4_SHARE_ACCESS_WRITE) {
        access |= CHIMERA_CLAIM_W;
    }

    file_state = chimera_vfs_state_get(vfs_state, fh, fh_len,
                                       chimera_vfs_hash(fh, fh_len),
                                       chimera_vfs_claim_share_capable(vfs_state));
    if (!file_state) {
        if (chimera_vfs_claim_share_capable(vfs_state)) {
            /* Could not stand up the file state the backend test needs. */
            resume(req, NFS4ERR_DELAY);
        } else {
            /* Nothing is held on this file: no share conflict. */
            resume(req, NFS4_OK);
        }
        return;
    }

    req->share_test_resume  = resume;
    req->share_test_private = resume_private;
    req->share_test_file    = file_state;
    chimera_vfs_claim_share_test(req->thread->vfs_thread, vfs_state,
                                 file_state, access, 0,
                                 nfs4_share_test_done, req);
} /* nfs4_clients_check_io_share_test */

/* Cross-client analogue of nfs_client_has_open_state_for_fh: true if ANY
 * client holds this file open.  A removed-but-open file keeps its filehandle
 * valid until the last CLOSE regardless of which client opened it (RFC 7530
 * §16.26.5), so PUTFH must consult every client's open state, not just the one
 * bound to the querying connection. */
SYMBOL_EXPORT bool
nfs4_clients_have_open_state(
    struct nfs4_client_table *table,
    const uint8_t            *fh,
    uint16_t                  fh_len)
{
    struct nfs4_client *c, *tmp;
    bool                found = false;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_ITER(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id, c, tmp)
    {
        if (!c->unified) {
            continue;
        }
        if (nfs_client_has_open_state_for_fh(c->unified, fh, fh_len)) {
            found = true;
            break;
        }
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return found;
} /* nfs4_clients_have_open_state */

/* Recover the byte-string of an NFSv4 lock-owner from the (clientid,
 * owner-hash) pair the VFS range-lease layer stores.  The lease layer
 * keeps only XXH3_64bits(owner) (see nfs4_proc_lock's lease acquisition),
 * so a LOCK/LOCKT NFS4ERR_DENIED reply reconstructs the conflicting
 * lock_owner4 by scanning the owning client's lock owners for a matching
 * hash (RFC 7530 §16.10.5 / §16.11.5 require the holder's owner in the
 * denied structure).  Returns true and fills out_owner/out_len on a hit.
 * A non-NFSv4 (SMB/NLM) conflict has no NFSv4 lock-owner and returns
 * false; the caller leaves the owner empty. */
SYMBOL_EXPORT bool
nfs4_client_lookup_lock_owner(
    struct nfs4_client_table *table,
    uint64_t                  clientid,
    uint64_t                  owner_hash,
    uint8_t                  *out_owner,
    uint32_t                  out_cap,
    uint32_t                 *out_len)
{
    struct nfs4_client    *c;
    struct nfs_lock_owner *lo, *lo_tmp;
    bool                   found = false;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &clientid, sizeof(clientid), c);

    if (c && c->unified) {
        struct nfs_client *uc = c->unified;

        evpl_mutex_lock(&uc->lock);
        HASH_ITER(hh, uc->lock_owners_by_str, lo, lo_tmp)
        {
            if (XXH3_64bits(lo->owner, lo->owner_len) == owner_hash) {
                uint32_t n = lo->owner_len < out_cap ? lo->owner_len : out_cap;
                memcpy(out_owner, lo->owner, n);
                *out_len = n;
                found    = true;
                break;
            }
        }
        evpl_mutex_unlock(&uc->lock);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
    return found;
} /* nfs4_client_lookup_lock_owner */

void
nfs4_fill_denied_owner(
    struct nfs4_client_table                *table,
    const struct chimera_vfs_claim_conflict *conflict,
    struct state_owner4                     *denied_owner,
    struct xdr_dbuf                         *dbuf)
{
    uint8_t  owner_buf[NFS4_OPAQUE_LIMIT];
    uint32_t owner_len = 0;

    denied_owner->clientid   = 0;
    denied_owner->owner.len  = 0;
    denied_owner->owner.data = NULL;

    if (!conflict) {
        return;
    }

    /* The clientid is directly recoverable; for an NFSv4 holder the owner
     * byte-string is reconstructed from its hash. */
    denied_owner->clientid = conflict->owner.client_key;

    if (conflict->owner.proto == CHIMERA_CLAIM_PROTO_NFSV4 &&
        nfs4_client_lookup_lock_owner(table,
                                      conflict->owner.client_key,
                                      conflict->owner.owner_lo,
                                      owner_buf, sizeof(owner_buf),
                                      &owner_len) &&
        owner_len > 0) {
        void *copy = xdr_dbuf_alloc_space(owner_len, dbuf);

        if (copy) {
            memcpy(copy, owner_buf, owner_len);
            denied_owner->owner.data = copy;
            denied_owner->owner.len  = owner_len;
        }
    }
} /* nfs4_fill_denied_owner */

void
nfs4_client_unregister(
    struct nfs4_client_table  *table,
    struct nfs_state_table    *state_table,
    struct chimera_vfs_thread *vfs_thread,
    uint64_t                   client_id)
{
    struct nfs4_client *client;
    struct nfs_client  *unified = NULL;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), client);

    if (client) {
        chimera_nfs_info("NFS4 Unregistered client 0x%016llx", (unsigned long long) client_id);
        unified = nfs4_client_remove_locked(table, client);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    /* Tear down the unified state hierarchy outside the table lock so
     * nfs_client_destroy can take per-client / per-owner locks without
     * inversion against the table lock.  RFC 8881 §18.50.4 requires that
     * the client have no remaining state at DESTROY_CLIENTID time -- if
     * any survived, this releases their slots + dup'd VFS handles. */
    if (unified) {
        nfs_client_destroy(unified, state_table, vfs_thread, false);
    }
} /* nfs4_client_unregister */

struct nfs4_session *
nfs4_create_session(
    struct nfs4_client_table    *table,
    uint64_t                     client_id,
    uint32_t                     implicit,
    uint32_t                     replay_max_slots,
    uint32_t                     replay_maxresp_cached,
    const struct channel_attrs4 *fore_attrs,
    const struct channel_attrs4 *back_attrs,
    const uint8_t               *restore_sessionid,
    bool                         persist)
{
    struct nfs4_client  *client  = NULL;
    struct nfs4_session *session = NULL;
    char                 session_id_str[80];

    /* Everything below depends only on the arguments, so build the session
     * before taking the table lock: the lock is contended by every SEQUENCE
     * lookup and should cover no more than the client lookup and the hash
     * insert (in particular not the getrandom syscall behind the session id).
     * If the client turns out to be gone the unhashed session is discarded. */
    session = calloc(1, sizeof(*session));
    if (!session) {
        return NULL;
    }

    session->magic = NFS4_SESSION_MAGIC;
    evpl_mutex_init(&session->nfs4_session_assoc_lock, NULL);
    /* refcount: 1 for the hash table (class TABLE), 1 for the caller (CALLER) (so the session
     * cannot be destroyed by another thread before the caller binds it
     * to a conn). */
    atomic_init(&session->refcount, 2);
#ifndef NDEBUG
    session->refs_by_kind[NFS4_REF_TABLE]  = 1;
    session->refs_by_kind[NFS4_REF_CALLER] = 1;
#endif /* ifndef NDEBUG */
    atomic_init(&session->state, NFS4_SESSION_ACTIVE);
    atomic_init(&session->admitted, 0);
    atomic_init(&session->nfs4_session_cb_seq, 1);

    /* Lazy hydrate reconstructs a session with its original id so a
     * persistent client's retransmit on the old sessionid still resolves
     * (see nfs4_drc_session_hydrate); the live path mints a fresh one. */
    if (restore_sessionid) {
        memcpy(session->nfs4_session_id, restore_sessionid,
               NFS4_SESSIONID_SIZE);
    } else {
        chimera_nfs_abort_if(chimera_uuid_generate(session->nfs4_session_id),
                             "Unable to generate NFS session identifier");
    }

    session->nfs4_session_implicit = implicit;
    session->nfs4_session_clientid = client_id;
    /* Set before the session is hashed: a restored session id is already
     * known to the client, so a retransmit on another connection can find
     * the session the moment it is inserted and must see the flag. */
    session->nfs4_session_persist = persist;

    /* NFS4.1 SEQUENCE replay cache slot table.  Implicit (NFS4.0)
     * sessions get zero slots -- v4.0 uses per-owner replay caches in
     * nfs_open_owner / nfs_lock_owner instead. */
    session->replay_max_slots      = implicit ? 0 : replay_max_slots;
    session->replay_maxresp_cached = replay_maxresp_cached;
    atomic_init(&session->replay_bytes_in_use, 0);
    session->replay_slots = NULL;

    if (session->replay_max_slots) {
        session->replay_slots = calloc(session->replay_max_slots,
                                       sizeof(*session->replay_slots));
        if (!session->replay_slots) {
            evpl_mutex_destroy(&session->nfs4_session_assoc_lock);
            free(session);
            return NULL;
        }
        /* The slot table of a session rebuilt from the KV store
         * (nfs4_drc_reconstruct_session) has no seqids.  RFC 8881 section
         * 2.10.6.5 requires a persisted session to keep its slot table, and
         * the reply scan only fills the slots that have a record, so the rest
         * must take the client's seqid when it arrives rather than demand 1. */
        if (restore_sessionid) {
            for (uint32_t i = 0; i < session->replay_max_slots; i++) {
                atomic_init(&session->replay_slots[i].state_word,
                            nfs4_slot_word(0, NFS4_SLOT_RESYNC));
            }
        }
    }
    /* A restored session's reply scan has not run yet; the HYDRATING state
     * holds its RESYNC slots off until nfs4_session_hydrate_done.  Set before
     * the session is hashed, like the persist flag above. */
    if (restore_sessionid) {
        atomic_store_explicit(&session->state, NFS4_SESSION_HYDRATING,
                              memory_order_relaxed);
    }

    if (fore_attrs) {
        session->nfs4_session_fore_attrs = *fore_attrs;
        if (fore_attrs->num_ca_rdma_ird) {
            session->nfs4_session_fore_attrs_rdma_ird    = fore_attrs->ca_rdma_ird[0];
            session->nfs4_session_fore_attrs.ca_rdma_ird = &session->nfs4_session_fore_attrs_rdma_ird;
        }
    }

    if (back_attrs) {
        session->nfs4_session_back_attrs = *back_attrs;
        if (back_attrs->num_ca_rdma_ird) {
            session->nfs4_session_back_attrs_rdma_ird    = back_attrs->ca_rdma_ird[0];
            session->nfs4_session_back_attrs.ca_rdma_ird = &session->nfs4_session_back_attrs_rdma_ird;
        }
    }

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), client);

    if (!client) {
        goto out;
    }

    session->client_unified = nfs_client_get(client->unified);

    session->nfs4_session_table = table;
    HASH_ADD(nfs4_session_hh, table->nfs4_ct_sessions,
             nfs4_session_id, NFS4_SESSIONID_SIZE, session);
    atomic_fetch_add_explicit(
        &table->nfs4_ct_state_count[atomic_load_explicit(&session->state,
                                                         memory_order_relaxed)],
        1, memory_order_relaxed);

 out:
    evpl_mutex_unlock(&table->nfs4_ct_lock);
    if (!client) {
        free(session->replay_slots);
        evpl_mutex_destroy(&session->nfs4_session_assoc_lock);
        free(session);
        return NULL;
    }

    chimera_uuid_unparse(session->nfs4_session_id, session_id_str);

    chimera_nfs_info("NFS4 Created new session %s for client 0x%016llx",
                     session_id_str, (unsigned long long) client_id);

    return session;

} /* nfs4_create_session */

void
nfs4_session_hydrate_done(struct nfs4_session *session)
{
    /* Pairs with the state load in the RESYNC branch of
     * nfs4_replay_slot_acquire: every slot word the scan stored happens before
     * this transition, so a request that reads the state past HYDRATING then
     * finds those slots installed (its CAS from RESYNC fails and it
     * re-reads).  A session retired meanwhile stays retired. */
    nfs4_session_set_active(session);
} /* nfs4_session_hydrate_done */

struct nfs4_session *
nfs4_session_lookup(
    struct nfs4_client_table *table,
    const void               *sessionid)
{
    struct nfs4_session *session = NULL;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_session_hh, table->nfs4_ct_sessions,
              sessionid, NFS4_SESSIONID_SIZE, session);

    if (session) {
        /* take a +1 ref for the caller while holding the table lock so a
         * concurrent nfs4_destroy_session cannot race the free. */
        nfs4_session_get_for(session, NFS4_REF_CALLER);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return session;
} /* nfs4_session_lookup */

struct nfs4_session *
nfs4_session_find_by_clientid(
    struct nfs4_client_table *table,
    uint64_t                  client_id)
{
    struct nfs4_session *session = NULL;
    struct nfs4_session *cur, *tmp;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_ITER(nfs4_session_hh, table->nfs4_ct_sessions, cur, tmp)
    {
        if (cur->nfs4_session_clientid == client_id) {
            session = cur;
            break;
        }
    }

    if (session) {
        /* take a +1 ref for the caller while holding the table lock. */
        nfs4_session_get_for(session, NFS4_REF_CALLER);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return session;
} /* nfs4_session_find_by_clientid */

void
nfs4_destroy_session(
    struct nfs4_client_table *table,
    const void               *session_id)
{
    struct nfs4_session *session = NULL;
    char                 session_id_str[80];

    chimera_uuid_unparse(session_id, session_id_str);

    chimera_nfs_info("NFS4 Destroying session %s", session_id_str);

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_session_hh, table->nfs4_ct_sessions, session_id,
              NFS4_SESSIONID_SIZE, session);

    if (session) {
        nfs4_session_retire_locked(table, session);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    /* Nothing more here: the table's ref is dropped by the session's cleanup
     * (here via the reclaim list when nothing was admitted, else by the last
     * unadmit).  The session is freed only when the last conn that still
     * caches it in private_data and the last request that holds it have also
     * dropped their refs. */
} /* nfs4_destroy_session */

/* Destroy the unified client of every record in the table, synchronously.
 * This is the server-shutdown teardown: the range claims of a claim session
 * are kept in the VFS backend. */
void
nfs4_client_table_destroy_unified(
    struct nfs4_client_table  *table,
    struct nfs_state_table    *state_table,
    struct chimera_vfs_thread *vfs_thread)
{
#ifndef __clang_analyzer__
    struct nfs4_client *cur, *tmp;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_ITER(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id, cur, tmp)
    {
        if (cur->unified) {
            nfs_client_destroy_keep_claims(nfs4_client_detach_unified(cur),
                                           state_table, vfs_thread);
        }
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
#endif /* ifndef __clang_analyzer__ */
} /* nfs4_client_table_destroy_unified */

/* True when another unexpired client record carries the claim session id.
 * The caller holds table->nfs4_ct_lock. */
static bool
nfs4_claim_session_live_locked(
    struct nfs4_client_table *table,
    uint64_t                  session_id,
    const struct nfs_client  *skip)
{
    bool                live = false;

#ifndef __clang_analyzer__
    struct nfs4_client *cur, *tmp;

    HASH_ITER(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id, cur, tmp)
    {
        struct nfs_client *c = cur->unified;

        if (!c || c == skip || c->claim_session_id != session_id) {
            continue;
        }

        evpl_mutex_lock(&c->lock);
        live = !c->expired;
        evpl_mutex_unlock(&c->lock);

        if (live) {
            break;
        }
    }
#endif /* ifndef __clang_analyzer__ */

    return live;
} /* nfs4_claim_session_live_locked */

bool
nfs4_client_table_claim_session_live(
    struct nfs4_client_table *table,
    uint64_t                  session_id,
    const struct nfs_client  *skip)
{
    bool live;

    evpl_mutex_lock(&table->nfs4_ct_lock);
    live = nfs4_claim_session_live_locked(table, session_id, skip);
    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return live;
} /* nfs4_client_table_claim_session_live */

void
nfs4_claim_session_end(
    void                      *ctx,
    struct chimera_vfs_thread *vfs_thread,
    struct nfs_client         *client)
{
    struct nfs4_client_table *table = ctx;

    if (!vfs_thread || !table) {
        return;
    }

    /* The check and the enqueue happen under the table lock.  A client that
     * reconnects with the same owner and verifier is added to the table
     * under the same lock, so either the check sees it and the end is
     * skipped, or its claims are queued behind the end.  Queueing only
     * appends to the work list, so the lock is not held across the backend. */
    evpl_mutex_lock(&table->nfs4_ct_lock);

    if (!nfs4_claim_session_live_locked(table, client->claim_session_id,
                                        client)) {
        chimera_vfs_claim_backend_session_end(vfs_thread->vfs->vfs_state,
                                              client->claim_session_id);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_claim_session_end */

#ifndef NDEBUG

/* Debug build only: the per-class counts move under refs_lock together with
 * refcount, so nfs4_session_refs_check (which takes the same lock) always sees
 * a state in which every get and put is either entirely done or not started.
 * Without the lock the two atomics could be read between a get's two stores,
 * and equality could only be asserted off by the number of in-flight calls.
 * Lock order: table lock, then refs_lock; refs_lock is never held while taking
 * any other lock. */
static inline void
nfs4_session_refs_lock(struct nfs4_session *session)
{
    while (atomic_exchange_explicit(&session->refs_lock, 1,
                                    memory_order_acquire)) {
    }
} /* nfs4_session_refs_lock */

static inline void
nfs4_session_refs_unlock(struct nfs4_session *session)
{
    atomic_store_explicit(&session->refs_lock, 0, memory_order_release);
} /* nfs4_session_refs_unlock */

static int64_t
nfs4_session_refs_sum(const struct nfs4_session *session)
{
    int64_t sum = 0;
    int     k;

    for (k = 0; k < NFS4_REF_NKINDS; k++) {
        sum += session->refs_by_kind[k];
    }
    return sum;
} /* nfs4_session_refs_sum */

/* What is asserted, and why that much:
 *
 *   refcount == sum of the class counts           (exact, not off-by-N)
 *   class TABLE == 1
 *
 * Both hold at any instant outside refs_lock, for any thread, so the callers
 * (retire_locked entry, the RECLAIMABLE cleanup) need no quiescence.  The
 * TABLE count is 1 from create until the reclaim cleanup (or shutdown) puts it,
 * and both callers run before that put.
 *
 * NOT asserted: any other class's count (they legitimately vary with load), and
 * that a leaked ref is ever dropped -- a get and put that are both skipped
 * leave refcount and the counts equal; that is a leak, found by LeakSanitizer
 * or by the session never being freed, not by this check. */
void
nfs4_session_refs_check(
    const struct nfs4_session *session,
    const char                *where)
{
    struct nfs4_session *s = (struct nfs4_session *) session;
    uint32_t             rc;
    int64_t              sum;
    int32_t              table;

    nfs4_session_refs_lock(s);
    rc    = atomic_load_explicit(&s->refcount, memory_order_acquire);
    sum   = nfs4_session_refs_sum(s);
    table = s->refs_by_kind[NFS4_REF_TABLE];
    nfs4_session_refs_unlock(s);

    chimera_nfs_abort_if((int64_t) rc != sum,
                         "%s: session %p refcount %u != sum of holder classes "
                         "%lld (table %d assoc %d assoc_queue %d req_session %d "
                         "req_replay %d req_admitted %d caller %d cb_chan %d "
                         "rc_ctx %d reply_hold %d): an unclassified or misclassified "
                         "get/put", where, (void *) s, rc, (long long) sum,
                         s->refs_by_kind[NFS4_REF_TABLE],
                         s->refs_by_kind[NFS4_REF_ASSOC],
                         s->refs_by_kind[NFS4_REF_ASSOC_QUEUE],
                         s->refs_by_kind[NFS4_REF_REQ_SESSION],
                         s->refs_by_kind[NFS4_REF_REQ_REPLAY],
                         s->refs_by_kind[NFS4_REF_REQ_ADMITTED],
                         s->refs_by_kind[NFS4_REF_CALLER],
                         s->refs_by_kind[NFS4_REF_CB_CHAN],
                         s->refs_by_kind[NFS4_REF_RC_CTX],
                         s->refs_by_kind[NFS4_REF_REPLY_HOLD]);
    chimera_nfs_abort_if(table != 1,
                         "%s: session %p table refs %d, expected 1",
                         where, (void *) s, table);
} /* nfs4_session_refs_check */

#endif /* ifndef NDEBUG */

void
nfs4_session_get_for(
    struct nfs4_session       *session,
    enum nfs4_session_ref_kind kind)
{
#ifndef NDEBUG
    chimera_nfs_abort_if((unsigned) kind >= NFS4_REF_NKINDS,
                         "nfs4_session_get_for: bad ref kind %d", (int) kind);
    nfs4_session_refs_lock(session);
    session->refs_by_kind[kind]++;
#else  /* ifndef NDEBUG */
    (void) kind;
#endif /* ifndef NDEBUG */
    atomic_fetch_add_explicit(&session->refcount, 1, memory_order_acq_rel);
#ifndef NDEBUG
    nfs4_session_refs_unlock(session);
#endif /* ifndef NDEBUG */
} /* nfs4_session_get_for */

void
nfs4_session_put_for(
    struct nfs4_session       *session,
    enum nfs4_session_ref_kind kind)
{
    uint32_t prev;

#ifndef NDEBUG
    chimera_nfs_abort_if((unsigned) kind >= NFS4_REF_NKINDS,
                         "nfs4_session_put_for: bad ref kind %d", (int) kind);
    nfs4_session_refs_lock(session);
    chimera_nfs_abort_if(session->refs_by_kind[kind] <= 0,
                         "nfs4_session_put_for: session %p holds no ref of "
                         "class %d (misclassified put)", (void *) session,
                         (int) kind);
    session->refs_by_kind[kind]--;
#else  /* ifndef NDEBUG */
    (void) kind;
#endif /* ifndef NDEBUG */

    prev = atomic_fetch_sub_explicit(&session->refcount, 1,
                                     memory_order_acq_rel);

    chimera_nfs_abort_if(prev == 0,
                         "nfs4_session_put: refcount underflow on session %p",
                         session);

#ifndef NDEBUG
    /* The free point: asserted exactly here because nothing else can reach
     * the session now.  The last put leaves no class holding a ref. */
    chimera_nfs_abort_if(prev == 1 && nfs4_session_refs_sum(session) != 0,
                         "nfs4_session_put_for: session %p freed with %lld "
                         "classified ref(s) outstanding", (void *) session,
                         (long long) nfs4_session_refs_sum(session));
    nfs4_session_refs_unlock(session);
#endif /* ifndef NDEBUG */

    if (prev == 1) {
        /* Last ref -- safe to tear down. */
        if (session->replay_slots) {
            uint32_t i;
            for (i = 0; i < session->replay_max_slots; i++) {
                free(session->replay_slots[i].cached_buf);
            }
            free(session->replay_slots);
            session->replay_slots = NULL;
        }
        nfs_client_put(session->client_unified);
        if (session->nfs4_session_table) {
            atomic_fetch_sub_explicit(
                &session->nfs4_session_table->nfs4_ct_state_count[
                    atomic_load_explicit(&session->state,
                                         memory_order_relaxed)],
                1, memory_order_relaxed);
        }
        chimera_nfs_abort_if(session->nfs4_session_assocs,
                             "nfs4_session_put_for: session %p freed with "
                             "associations still linked", (void *) session);
        evpl_mutex_destroy(&session->nfs4_session_assoc_lock);
        session->magic = 0;
        free(session);
    }
} /* nfs4_session_put_for */

void
nfs4_request_set_session(
    struct nfs_request  *req,
    struct nfs4_session *session)
{
    struct nfs4_session *old = req->session;

    if (session == old) {
        return;
    }

    /* Get before put so a session is never briefly unreferenced. */
    if (session) {
        nfs4_session_get_for(session, NFS4_REF_REQ_SESSION);
    }

    req->session = session;

    if (old) {
        nfs4_session_put_for(old, NFS4_REF_REQ_SESSION);
    }

    chimera_nfs_abort_if(session && atomic_load_explicit(&session->refcount,
                                                         memory_order_relaxed) < 1,
                         "nfs4_request_set_session: session %p has no refs",
                         session);
} /* nfs4_request_set_session */

/* Session cleanup: runs once per session, outside every lock, after which no
 * compound is admitted and none can be (admitted == 0 and state is past
 * RETIRING).  The thread that wins the RETIRING->RECLAIMABLE CAS decides who
 * runs it: the last unadmit (or back-out) runs it directly; a retirer that wins
 * only parks the session on nfs4_ct_reclaim, and the cleanup then runs on
 * whichever thread drains that list (DESTROY_SESSION, the lease sweep, or
 * shutdown with a NULL thread).  It does three things:
 *
 *   1. Deletes a persistent session's KV record and reply entries.  Only
 *      writes issued before the retire can still be in flight, because
 *      nfs4_session_may_cache refuses new ones once the session leaves ACTIVE;
 *      the delete is issued after them, but those writes are asynchronous, so
 *      one may still land after the delete and leaves an orphaned reply key in
 *      the store.
 *   2. Detaches the session's associations (nfs4_session_assoc_detach_all):
 *      each leaves the session's list here and its connection's list on the
 *      thread that owns the connection.  This is retirement's part of the
 *      association registry; doing it here, rather than at the RETIRING switch,
 *      keeps it out of the table lock, and nothing is lost by the wait: no
 *      association can be added once the session is RETIRING (the
 *      retired-session guard).  If one of them was a back channel the client's
 *      callback path is marked down when it rode this session.
 *   3. Drops the table's reference.  The cleanup holds that reference until
 *      now, so the session cannot be freed under it.
 *
 * thread is the calling server thread; NULL only for unit tests and shutdown,
 * where there is no VFS thread to use, and 1 is skipped.  At shutdown the
 * connections are gone already, so 2 finds nothing. */
static void
nfs4_session_reclaim_cleanup(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *session)
{
    bool had_back = false;

    /* RECLAIMABLE: the table's reference is still held and no admission can
     * add one; see nfs4_session_refs_check for what is compared. */
    nfs4_session_refs_check(session, "nfs4_session_reclaim_cleanup");

    if (thread) {
        struct chimera_server_nfs_shared *shared = thread->shared;

        if (session->nfs4_session_persist && shared->nfs4_recovery.nfs4_drc) {
            nfs4_drc_forget_session(thread->vfs_thread,
                                    session->nfs4_session_id);
        }
    }

    (void) nfs4_session_assoc_detach_all(session, &had_back);
    if (had_back) {
        nfs4_cb_backchannel_lost(session);
    }

    nfs4_session_put_for(session, NFS4_REF_TABLE);
} /* nfs4_session_reclaim_cleanup */

void
nfs4_session_reclaim_run(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *list)
{
    while (list) {
        struct nfs4_session *s = list;

        list                         = s->nfs4_session_reclaim_next;
        s->nfs4_session_reclaim_next = NULL;
        nfs4_session_reclaim_cleanup(thread, s);
    }
} /* nfs4_session_reclaim_run */

/* Bookkeeping for a state move that this thread just made (per-state counts). */
static void
nfs4_session_state_moved(
    struct nfs4_session *session,
    uint32_t             from,
    uint32_t             to)
{
    struct nfs4_client_table *table = session->nfs4_session_table;

    if (!table) {
        return;
    }

    atomic_fetch_sub_explicit(&table->nfs4_ct_state_count[from], 1,
                              memory_order_relaxed);
    atomic_fetch_add_explicit(&table->nfs4_ct_state_count[to], 1,
                              memory_order_relaxed);
} /* nfs4_session_state_moved */

bool
nfs4_session_edge_legal(
    uint32_t from,
    uint32_t to)
{
    return (from == NFS4_SESSION_HYDRATING && to == NFS4_SESSION_ACTIVE) ||
           (from == NFS4_SESSION_HYDRATING && to == NFS4_SESSION_RETIRING) ||
           (from == NFS4_SESSION_ACTIVE && to == NFS4_SESSION_RETIRING) ||
           (from == NFS4_SESSION_RETIRING && to == NFS4_SESSION_RECLAIMABLE);
} /* nfs4_session_edge_legal */

bool
nfs4_session_transition(
    struct nfs4_session *session,
    uint32_t             to)
{
    uint32_t cur = atomic_load_explicit(&session->state, memory_order_seq_cst);

    for (;;) {
        if (cur >= to) {
            /* Already there or beyond: a repeat is a no-op. */
            return false;
        }
        chimera_nfs_abort_if(!nfs4_session_edge_legal(cur, to),
                             "nfs4 session illegal state edge %u->%u",
                             cur, to);
        if (atomic_compare_exchange_strong_explicit(&session->state, &cur, to,
                                                    memory_order_seq_cst,
                                                    memory_order_seq_cst)) {
            nfs4_session_state_moved(session, cur, to);
            return true;
        }
    }
} /* nfs4_session_transition */

void
nfs4_session_set_active(struct nfs4_session *session)
{
    nfs4_session_transition(session, NFS4_SESSION_ACTIVE);
} /* nfs4_session_set_active */

bool
nfs4_session_retire(struct nfs4_session *session)
{
    return nfs4_session_transition(session, NFS4_SESSION_RETIRING);
} /* nfs4_session_retire */

bool
nfs4_session_set_reclaimable(struct nfs4_session *session)
{
    return nfs4_session_transition(session, NFS4_SESSION_RECLAIMABLE);
} /* nfs4_session_set_reclaimable */

/* Caller holds table->nfs4_ct_lock. */
static void
nfs4_session_retiring_link_locked(
    struct nfs4_client_table *table,
    struct nfs4_session      *session)
{
    session->nfs4_session_retiring_prev = NULL;
    session->nfs4_session_retiring_next = table->nfs4_ct_retiring;
    if (table->nfs4_ct_retiring) {
        table->nfs4_ct_retiring->nfs4_session_retiring_prev = session;
    }
    table->nfs4_ct_retiring                 = session;
    session->nfs4_session_retiring_listed   = true;
    session->nfs4_session_retiring_since_ns = nfs_lease_now_ns();
    session->nfs4_session_retiring_warned   = false;
} /* nfs4_session_retiring_link_locked */

/* Caller holds table->nfs4_ct_lock.  No-op if not linked. */
static void
nfs4_session_retiring_unlink_locked(
    struct nfs4_client_table *table,
    struct nfs4_session      *session)
{
    if (!session->nfs4_session_retiring_listed) {
        return;
    }
    if (session->nfs4_session_retiring_prev) {
        session->nfs4_session_retiring_prev->nfs4_session_retiring_next =
            session->nfs4_session_retiring_next;
    } else {
        table->nfs4_ct_retiring = session->nfs4_session_retiring_next;
    }
    if (session->nfs4_session_retiring_next) {
        session->nfs4_session_retiring_next->nfs4_session_retiring_prev =
            session->nfs4_session_retiring_prev;
    }
    session->nfs4_session_retiring_prev   = NULL;
    session->nfs4_session_retiring_next   = NULL;
    session->nfs4_session_retiring_listed = false;
} /* nfs4_session_retiring_unlink_locked */

/* The one table of state names: the state report reads the name, the by-state
 * gauge the label (lower case, like every other metric label). */
static const struct {
    const char *name;
    const char *label;
} nfs4_session_state_names[NFS4_SESSION_NSTATES] = {
    [NFS4_SESSION_HYDRATING] =   {
        "HYDRATING", "hydrating"
    },
    [NFS4_SESSION_ACTIVE] =      {
        "ACTIVE", "active"
    },
    [NFS4_SESSION_RETIRING] =    {
        "RETIRING", "retiring"
    },
    [NFS4_SESSION_RECLAIMABLE] = {
        "RECLAIMABLE", "reclaimable"
    },
};

const char *
nfs4_session_state_name(uint32_t state)
{
    if (state >= NFS4_SESSION_NSTATES) {
        return "UNKNOWN";
    }
    return nfs4_session_state_names[state].name;
} /* nfs4_session_state_name */

const char *
nfs4_session_state_label(uint32_t state)
{
    if (state >= NFS4_SESSION_NSTATES) {
        return "unknown";
    }
    return nfs4_session_state_names[state].label;
} /* nfs4_session_state_label */

int
nfs4_session_retiring_stuck_check_locked(
    struct nfs4_client_table *table,
    uint64_t                  now_ns,
    uint64_t                  limit_ns)
{
    struct nfs4_session *cur;
    int                  n = 0;

    for (cur = table->nfs4_ct_retiring; cur;
         cur = cur->nfs4_session_retiring_next) {
        if (!cur->nfs4_session_retiring_warned &&
            now_ns > cur->nfs4_session_retiring_since_ns &&
            now_ns - cur->nfs4_session_retiring_since_ns > limit_ns) {
            char id[80];

            cur->nfs4_session_retiring_warned = true;
            chimera_uuid_unparse(cur->nfs4_session_id, id);
            chimera_nfs_error("NFS4 session %s has been RETIRING for %llu s "
                              "with %u admitted compound(s): it pins its "
                              "records and the table's reference until they "
                              "finish", id,
                              (unsigned long long) ((now_ns -
                                                     cur->nfs4_session_retiring_since_ns) /
                                                    1000000000ULL),
                              atomic_load_explicit(&cur->admitted,
                                                   memory_order_relaxed));
            n++;
        }
    }

    return n;
} /* nfs4_session_retiring_stuck_check_locked */

bool
nfs4_session_is_draining(
    struct nfs4_client_table *table,
    const uint8_t            *sessionid)
{
    struct nfs4_session *cur;
    bool                 found = false;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    for (cur = table->nfs4_ct_retiring; cur && !found;
         cur = cur->nfs4_session_retiring_next) {
        found = memcmp(cur->nfs4_session_id, sessionid,
                       NFS4_SESSIONID_SIZE) == 0;
    }

    for (cur = table->nfs4_ct_reclaim; cur && !found;
         cur = cur->nfs4_session_reclaim_next) {
        found = memcmp(cur->nfs4_session_id, sessionid,
                       NFS4_SESSIONID_SIZE) == 0;
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return found;
} /* nfs4_session_is_draining */

int
nfs4_session_report_lookup(
    struct nfs4_client_table *table,
    const uint8_t            *sessionid,
    const char              **state,
    uint32_t                 *admitted)
{
    struct nfs4_session *session = NULL, *cur;
    int                  rc = -1;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_session_hh, table->nfs4_ct_sessions,
              sessionid, NFS4_SESSIONID_SIZE, session);

    if (!session) {
        for (cur = table->nfs4_ct_retiring; cur;
             cur = cur->nfs4_session_retiring_next) {
            if (memcmp(cur->nfs4_session_id, sessionid,
                       NFS4_SESSIONID_SIZE) == 0) {
                session = cur;
                break;
            }
        }
    }

    if (session) {
        *state    = nfs4_session_state_name(nfs4_session_state(session));
        *admitted = atomic_load_explicit(&session->admitted,
                                         memory_order_relaxed);
        rc = 0;
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return rc;
} /* nfs4_session_report_lookup */

/* The session's lock held.  Associations in the list by direction. */
static void
nfs4_session_assoc_counts_locked(
    struct nfs4_session *session,
    uint32_t            *fore,
    uint32_t            *back,
    uint32_t            *both)
{
    struct nfs4_assoc *a;

    *fore = *back = *both = 0;

    for (a = session->nfs4_session_assocs; a; a = a->sess_next) {
        switch (a->dir) {
            case NFS4_ASSOC_FORE:
                (*fore)++;
                break;
            case NFS4_ASSOC_BACK:
                (*back)++;
                break;
            default:
                (*both)++;
                break;
        } /* switch */
    }
} /* nfs4_session_assoc_counts_locked */

int
nfs4_session_report_assocs(
    struct nfs4_client_table *table,
    const uint8_t            *sessionid,
    uint32_t                 *fore,
    uint32_t                 *back,
    uint32_t                 *both,
    uint32_t                 *conn_sessions,
    uint32_t                  max,
    uint32_t                 *nconn)
{
    struct nfs4_session *session = NULL, *cur;
    struct nfs4_assoc   *a;
    uint32_t             n = 0;

    *fore = *back = *both = 0;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_session_hh, table->nfs4_ct_sessions,
              sessionid, NFS4_SESSIONID_SIZE, session);

    if (!session) {
        for (cur = table->nfs4_ct_retiring; cur;
             cur = cur->nfs4_session_retiring_next) {
            if (memcmp(cur->nfs4_session_id, sessionid,
                       NFS4_SESSIONID_SIZE) == 0) {
                session = cur;
                break;
            }
        }
    }

    if (session) {
        nfs4_session_get_for(session, NFS4_REF_CALLER);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);

    if (!session) {
        *nconn = 0;
        return -1;
    }

    /* The session's lock alone: with it held every association on the list
     * has a live connection registry, whose `live` count is atomic. */
    evpl_mutex_lock(&session->nfs4_session_assoc_lock);
    nfs4_session_assoc_counts_locked(session, fore, back, both);
    for (a = session->nfs4_session_assocs; a; a = a->sess_next) {
        if (n < max) {
            conn_sessions[n] = atomic_load_explicit(&a->ca->live,
                                                    memory_order_relaxed);
        }
        n++;
    }
    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);

    nfs4_session_put_for(session, NFS4_REF_CALLER);

    *nconn = n;
    return 0;
} /* nfs4_session_report_assocs */

/* The admitted count has just reached zero.  If the session is RETIRING, move
 * it to RECLAIMABLE; the winner of the CAS owns the cleanup.  seq_cst load
 * pairs with the retirer's seq_cst CAS (see nfs4_session.h).  Runs on a
 * request or SEQUENCE thread, never under the table lock. */
static void
nfs4_session_admitted_zero(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *session)
{
    if (nfs4_session_state(session) == NFS4_SESSION_RETIRING &&
        nfs4_session_set_reclaimable(session)) {
        struct nfs4_client_table *table = session->nfs4_session_table;

        /* Off the retiring list before the cleanup drops the table's
         * reference.  The retirer holds the table lock from its state switch
         * to its link, so the link is there to find. */
        if (table) {
            evpl_mutex_lock(&table->nfs4_ct_lock);
            nfs4_session_retiring_unlink_locked(table, session);
            evpl_mutex_unlock(&table->nfs4_ct_lock);
        }

        nfs4_session_reclaim_cleanup(thread, session);
    }
} /* nfs4_session_admitted_zero */

/* Caller holds table->nfs4_ct_lock.  Retirement (DESTROY_SESSION, lease expiry,
 * client fence, supersede, reap).  Under the lock this only: unhashes, moves
 * the state to RETIRING (CAS: a second retire of the same session cannot get
 * here, it is no longer hashed), and, when nothing is admitted, moves it on to
 * RECLAIMABLE and parks it on the reclaim list for its cleanup.  Nothing that
 * can block runs here, and nothing waits for admitted work: with work admitted
 * the last unadmit moves it and cleans up.
 *
 * Retire/last-unadmit race: the state CAS comes first, then the seq_cst read of
 * admitted.  Either that read sees the admitted compound (the unadmit will see
 * RETIRING and own the move) or it sees zero.  If both this thread and a
 * concurrent unadmit/back-out reach the RECLAIMABLE CAS, exactly one wins; the
 * winner here parks the session, the winner there runs the cleanup directly.
 * The table's reference travels with whichever one wins. */
static void
nfs4_session_retire_locked(
    struct nfs4_client_table *table,
    struct nfs4_session      *session)
{
    uint32_t admitted;
    uint8_t  session_id[NFS4_SESSIONID_SIZE];

    /* The session is still hashed, so the table's ref is held; the check takes
     * the session's get/put lock, so it is exact against concurrent request,
     * conn and callback gets and puts (see nfs4_session_refs_check). */
    nfs4_session_refs_check(session, "nfs4_session_retire_locked");

    /* Copy the id first: once admitted is read as nonzero the table reference
     * belongs to whichever thread reaches zero and frees the session, and this
     * thread may hold no reference of its own.  Linking it below is still
     * safe: whoever reaches zero must take the table lock, which this thread
     * holds, to unlink before it drops the table reference. */
    memcpy(session_id, session->nfs4_session_id, sizeof(session_id));

    chimera_nfs_abort_if(!table->nfs4_ct_sessions,
                         "nfs4_session_retire_locked: session %p is hashed "
                         "but the session table is empty", session);

    HASH_DELETE(nfs4_session_hh, table->nfs4_ct_sessions, session);

    chimera_nfs_abort_if(!nfs4_session_retire(session),
                         "nfs4_session_retire_locked: hashed session %p "
                         "was already retired", session);

    admitted = atomic_load_explicit(&session->admitted, memory_order_seq_cst);

    if (admitted > 0) {
        char session_id_str[80];

        nfs4_session_retiring_link_locked(table, session);

        chimera_uuid_unparse(session_id, session_id_str);
        chimera_nfs_info("NFS4 Retiring session %s with %u admitted compounds",
                         session_id_str, admitted);
        return;
    }

    if (nfs4_session_set_reclaimable(session)) {
        nfs4_session_retiring_unlink_locked(table, session);
        session->nfs4_session_reclaim_next = table->nfs4_ct_reclaim;
        table->nfs4_ct_reclaim             = session;
    }
} /* nfs4_session_retire_locked */

nfsstat4
nfs4_session_admit(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *session)
{
    uint32_t state;

    /* Increment first, then look at state: see the contract in nfs4_session.h.
     * Swapping these two (check, then increment) lets a retire slip between
     * them. */
    atomic_fetch_add_explicit(&session->admitted, 1, memory_order_seq_cst);
    state = atomic_load_explicit(&session->state, memory_order_seq_cst);

    if (state == NFS4_SESSION_ACTIVE) {
        return NFS4_OK;
    }

    /* Back out.  This may be the decrement that brings a RETIRING session to
     * zero admitted work, in which case it owns the RECLAIMABLE move. */
    if (atomic_fetch_sub_explicit(&session->admitted, 1,
                                  memory_order_seq_cst) == 1) {
        nfs4_session_admitted_zero(thread, session);
    }

    return state == NFS4_SESSION_HYDRATING ? NFS4ERR_DELAY : NFS4ERR_BADSESSION;
} /* nfs4_session_admit */

void
nfs4_session_unadmit(
    struct chimera_server_nfs_thread *thread,
    struct nfs4_session              *session)
{
    uint32_t prev;

    prev = atomic_fetch_sub_explicit(&session->admitted, 1,
                                     memory_order_seq_cst);
    chimera_nfs_abort_if(prev == 0,
                         "nfs4_session_unadmit: admitted underflow on %p",
                         session);

    if (prev == 1) {
        nfs4_session_admitted_zero(thread, session);
    }
} /* nfs4_session_unadmit */

nfsstat4
nfs4_request_admit(
    struct nfs_request  *req,
    struct nfs4_session *session)
{
    nfsstat4 status;

    chimera_nfs_abort_if(req->admitted_session,
                         "nfs4_request_admit: request already admitted");

    status = nfs4_session_admit(req->thread, session);

    if (status == NFS4_OK) {
        /* The request's own reference keeps the session valid until the
         * matching unadmit, which runs before this reference is dropped. */
        nfs4_session_get_for(session, NFS4_REF_REQ_ADMITTED);
        req->admitted_session = session;
    }

    return status;
} /* nfs4_request_admit */

void
nfs4_request_release_sessions(struct nfs_request *req)
{
    struct nfs4_session              *session        = req->session;
    struct nfs4_session              *replay_session = req->replay_session;
    struct nfs4_session              *admitted       = req->admitted_session;
    struct chimera_server_nfs_thread *thread         = req->thread;

    req->session          = NULL;
    req->replay_session   = NULL;
    req->admitted_session = NULL;

    /* Unadmit first, while the references (the request's own on the admitted
     * session included) are still held.  This is the single point every
     * request exit reaches (normal completion, early frees, replay from the
     * cache, shutdown release of a parked compound), so each admission is
     * undone exactly once.  Runs on the request's connection thread; the
     * count it drops may reach zero here, which is the last-unadmit path of
     * a RETIRING session. */
    if (admitted) {
        nfs4_session_unadmit(thread, admitted);
        nfs4_session_put_for(admitted, NFS4_REF_REQ_ADMITTED);
    }

    if (session) {
        nfs4_session_put_for(session, NFS4_REF_REQ_SESSION);
    }

    if (replay_session) {
        nfs4_session_put_for(replay_session, NFS4_REF_REQ_REPLAY);
    }
} /* nfs4_request_release_sessions */

void
nfs4_session_assert_conn_thread(
    const struct chimera_server_nfs_thread *thread,
    const struct evpl_rpc2_conn            *conn,
    const char                             *where)
{
    chimera_nfs_abort_if(conn->thread != thread->rpc2_thread,
                         "%s: conn %p belongs to rpc2 thread %p, called on %p",
                         where, conn, conn->thread, thread->rpc2_thread);
} /* nfs4_session_assert_conn_thread */

/*
 * Association registry.  See struct nfs4_assoc in nfs4_session.h for the
 * ownership and locking rules.
 */

enum nfs4_assoc_dir
nfs4_assoc_dir_from_bcts(uint32_t bcts_dir)
{
    switch (bcts_dir) {
        case CDFC4_FORE:
            return NFS4_ASSOC_FORE;
        case CDFC4_BACK:
            return NFS4_ASSOC_BACK;
        case CDFC4_FORE_OR_BOTH:
        case CDFC4_BACK_OR_BOTH:
            return NFS4_ASSOC_BOTH;
        default:
            return NFS4_ASSOC_DIR_INVALID;
    } /* switch */
} /* nfs4_assoc_dir_from_bcts */

enum nfs4_assoc_dir
nfs4_assoc_dir_for_bind(
    enum nfs4_assoc_dir cur,
    uint32_t            bcts_dir)
{
    if (cur == NFS4_ASSOC_DIR_INVALID) {
        return nfs4_assoc_dir_from_bcts(bcts_dir);
    }

    switch (bcts_dir) {
        case CDFC4_FORE:
            return cur == NFS4_ASSOC_FORE ? NFS4_ASSOC_FORE
                                          : NFS4_ASSOC_DIR_INVALID;
        case CDFC4_BACK:
            return cur == NFS4_ASSOC_BACK ? NFS4_ASSOC_BACK
                                          : NFS4_ASSOC_DIR_INVALID;
        case CDFC4_FORE_OR_BOTH:
            return (cur & NFS4_ASSOC_FORE) ? NFS4_ASSOC_BOTH
                                           : NFS4_ASSOC_DIR_INVALID;
        case CDFC4_BACK_OR_BOTH:
            return (cur & NFS4_ASSOC_BACK) ? cur : NFS4_ASSOC_DIR_INVALID;
        default:
            return NFS4_ASSOC_DIR_INVALID;
    } /* switch */
} /* nfs4_assoc_dir_for_bind */

void
nfs4_conn_assocs_init(struct nfs4_conn_assocs *ca)
{
    memset(ca, 0, sizeof(*ca));
    ca->magic = NFS4_SESSION_MAGIC;
} /* nfs4_conn_assocs_init */

static struct nfs4_conn_assocs nfs4_conn_assocs_closed_registry = {
    .magic   = NFS4_SESSION_MAGIC,
    .closing = true,
};

struct nfs4_conn_assocs *
nfs4_conn_assocs_closed(void)
{
    return &nfs4_conn_assocs_closed_registry;
} /* nfs4_conn_assocs_closed */

bool
nfs4_conn_assocs_is_closed(const struct nfs4_conn_assocs *ca)
{
    return ca == &nfs4_conn_assocs_closed_registry;
} /* nfs4_conn_assocs_is_closed */

struct nfs4_conn_assocs *
nfs4_conn_assocs_get(
    const struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn                  *conn)
{
    void    *priv;
    uint32_t magic = 0;

    nfs4_session_assert_conn_thread(thread, conn, "nfs4_conn_assocs_get");

    priv = evpl_rpc2_conn_get_private_data(conn);

    if (!priv) {
        return NULL;
    }

    /* The slot is shared with NLM and the 4.0 callback client; the magic at
     * offset 0 tells the users apart. */
    memcpy(&magic, priv, sizeof(magic));

    return magic == NFS4_SESSION_MAGIC ? priv : NULL;
} /* nfs4_conn_assocs_get */

enum nfs4_assoc_bind_result
nfs4_conn_bind(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_session              *session,
    enum nfs4_assoc_dir               dir)
{
    struct nfs4_conn_assocs    *ca;
    enum nfs4_assoc_bind_result rc;

    nfs4_session_assert_conn_thread(thread, conn, "nfs4_conn_bind");

    /* libevpl keeps a connection that disconnected with requests still
     * executing until the last of them ends; the notify has run by then. */
    if (conn->state != EVPL_RPC2_CONN_OPEN) {
        return NFS4_ASSOC_BIND_CONN_CLOSING;
    }

    ca = nfs4_conn_assocs_get(thread, conn);

    if (!ca) {
        /* NLM and NFS4 should never share a conn (different ports). */
        chimera_nfs_abort_if(evpl_rpc2_conn_get_private_data(conn),
                             "nfs4_conn_bind: conn %p private data already in "
                             "use by another protocol", conn);

        ca = malloc(sizeof(*ca));
        if (!ca) {
            return NFS4_ASSOC_BIND_NOMEM;
        }
        nfs4_conn_assocs_init(ca);
        evpl_rpc2_conn_set_private_data(conn, ca);
    }

    rc = nfs4_assoc_bind(thread, conn, ca, session, dir);

    /* A compound that names no session starts on the last session bound for
     * the fore channel, so a back-channel-only binding does not displace it. */
    if (rc == NFS4_ASSOC_BIND_OK && (dir & NFS4_ASSOC_FORE)) {
        ca->cur = nfs4_assoc_find(ca, session);
    }

    return rc;
} /* nfs4_conn_bind */

enum nfs4_assoc_dir
nfs4_conn_assoc_dir(
    const struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn                  *conn,
    const struct nfs4_session              *session)
{
    struct nfs4_conn_assocs *ca = nfs4_conn_assocs_get(thread, conn);
    struct nfs4_assoc       *a  = ca ? nfs4_assoc_find(ca, session) : NULL;

    return a ? (enum nfs4_assoc_dir) a->dir : NFS4_ASSOC_DIR_INVALID;
} /* nfs4_conn_assoc_dir */

struct nfs4_session *
nfs4_conn_current_session(
    const struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn                  *conn)
{
    struct nfs4_conn_assocs *ca = nfs4_conn_assocs_get(thread, conn);

    if (!ca || !ca->cur || !nfs4_session_is_live(ca->cur->session)) {
        return NULL;
    }

    return ca->cur->session;
} /* nfs4_conn_current_session */

nfsstat4
nfs4_assoc_bind_status(enum nfs4_assoc_bind_result rc)
{
    switch (rc) {
        case NFS4_ASSOC_BIND_OK:
            return NFS4_OK;
        case NFS4_ASSOC_BIND_SESSION_RETIRED:
            return NFS4ERR_BADSESSION;
        case NFS4_ASSOC_BIND_CONN_CLOSING:
            return NFS4ERR_DELAY;
        case NFS4_ASSOC_BIND_BAD_DIR:
            return NFS4ERR_INVAL;
        default:
            return NFS4ERR_SERVERFAULT;
    } /* switch */
} /* nfs4_assoc_bind_status */

static inline bool
nfs4_assoc_is_back(const struct nfs4_assoc *a)
{
    return (a->dir & NFS4_ASSOC_BACK) != 0;
} /* nfs4_assoc_is_back */

/* Session lock held.  a's direction now counts as BACK or BOTH: keep the
 * lock-free back count (nfs4_session_has_back) in step with the list. */
static inline void
nfs4_assoc_back_gained_locked(struct nfs4_session *session)
{
    atomic_fetch_add_explicit(&session->nfs4_session_back_count, 1,
                              memory_order_relaxed);
    atomic_store_explicit(&session->nfs4_session_back_ever, true,
                          memory_order_relaxed);
} /* nfs4_assoc_back_gained_locked */

/* Session lock held. */
static void
nfs4_assoc_sess_link_locked(
    struct nfs4_session *session,
    struct nfs4_assoc   *a)
{
    if (nfs4_assoc_is_back(a)) {
        nfs4_assoc_back_gained_locked(session);
    }
    a->sess_prev = NULL;
    a->sess_next = session->nfs4_session_assocs;
    if (a->sess_next) {
        a->sess_next->sess_prev = a;
    }
    session->nfs4_session_assocs = a;
} /* nfs4_assoc_sess_link_locked */

/* Session lock held; a must be on the session's list. */
static void
nfs4_assoc_sess_unlink_locked(
    struct nfs4_session *session,
    struct nfs4_assoc   *a)
{
    if (nfs4_assoc_is_back(a)) {
        atomic_fetch_sub_explicit(&session->nfs4_session_back_count, 1,
                                  memory_order_relaxed);
    }
    if (a->sess_prev) {
        a->sess_prev->sess_next = a->sess_next;
    } else {
        session->nfs4_session_assocs = a->sess_next;
    }
    if (a->sess_next) {
        a->sess_next->sess_prev = a->sess_prev;
    }
    a->sess_next = NULL;
    a->sess_prev = NULL;
} /* nfs4_assoc_sess_unlink_locked */

/* Owner thread only. */
static void
nfs4_assoc_conn_link(
    struct nfs4_conn_assocs *ca,
    struct nfs4_assoc       *a)
{
    a->conn_prev = NULL;
    a->conn_next = ca->head;
    if (a->conn_next) {
        a->conn_next->conn_prev = a;
    }
    ca->head = a;
    ca->count++;
} /* nfs4_assoc_conn_link */

/* Owner thread only. */
static void
nfs4_assoc_conn_unlink(
    struct nfs4_conn_assocs *ca,
    struct nfs4_assoc       *a)
{
    /* The head has no previous entry; test that, not conn_prev, so the list
     * head never keeps pointing at `a` once it is unlinked. */
    if (ca->head == a) {
        ca->head = a->conn_next;
    } else {
        a->conn_prev->conn_next = a->conn_next;
    }
    if (a->conn_next) {
        a->conn_next->conn_prev = a->conn_prev;
    }
    a->conn_next = NULL;
    a->conn_prev = NULL;
    ca->count--;
} /* nfs4_assoc_conn_unlink */

struct nfs4_assoc *
nfs4_assoc_find(
    const struct nfs4_conn_assocs *ca,
    const struct nfs4_session     *session)
{
    struct nfs4_assoc *a;

    for (a = ca->head; a; a = a->conn_next) {
        if (a->session == session) {
            return a;
        }
    }
    return NULL;
} /* nfs4_assoc_find */

enum nfs4_assoc_bind_result
nfs4_assoc_bind(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_conn_assocs          *ca,
    struct nfs4_session              *session,
    enum nfs4_assoc_dir               dir)
{
    struct nfs4_assoc          *a, *fresh = NULL;
    enum nfs4_assoc_bind_result rc = NFS4_ASSOC_BIND_OK;

    nfs4_session_assert_conn_thread(thread, conn, "nfs4_assoc_bind");

    if (dir != NFS4_ASSOC_FORE && dir != NFS4_ASSOC_BACK &&
        dir != NFS4_ASSOC_BOTH) {
        return NFS4_ASSOC_BIND_BAD_DIR;
    }

    /* The closing-connection guard: a connection in its disconnect walk takes
     * no new association. */
    if (ca->closing) {
        return NFS4_ASSOC_BIND_CONN_CLOSING;
    }

    a = nfs4_assoc_find(ca, session);

    if (!a) {
        fresh = calloc(1, sizeof(*fresh));
        if (!fresh) {
            return NFS4_ASSOC_BIND_NOMEM;
        }
    }

    evpl_mutex_lock(&session->nfs4_session_assoc_lock);

    /* The retired-session guard: retirement detaches the session's list under
     * this lock after the state change, so a bind that links here either is
     * detached by it or sees the session retired. */
    if (nfs4_session_is_retired(session)) {
        rc = NFS4_ASSOC_BIND_SESSION_RETIRED;
    } else if (a) {
        uint8_t nd = a->dir | dir;

        /* A queued association is off the session's list only because the
         * session is retired, which the check above has refused. */
        chimera_nfs_abort_if(a->queued, "nfs4_assoc_bind: widening queued "
                             "association %p", (void *) a);

        /* A bind that asks for the back channel makes this association the
         * session's newest back channel, also when it already is one: a
         * client that binds the back channel again on a connection is moving
         * its callbacks there (say a newer back channel stopped answering
         * while it is still open), as a rebind always did.  Only the count
         * of back channels follows a new BACK direction.  A FORE bind
         * (SEQUENCE's implicit one included) leaves the stamp alone. */
        if (dir & NFS4_ASSOC_BACK) {
            if (!nfs4_assoc_is_back(a)) {
                nfs4_assoc_back_gained_locked(session);
            }
            a->back_stamp = ++session->nfs4_session_back_seq;
        }
        a->dir = nd;
    } else {
        fresh->conn    = conn;
        fresh->ca      = ca;
        fresh->owner   = thread;
        fresh->session = session;
        fresh->dir     = dir;
        if (dir & NFS4_ASSOC_BACK) {
            fresh->back_stamp = ++session->nfs4_session_back_seq;
        }
        nfs4_session_get_for(session, NFS4_REF_ASSOC);
        atomic_fetch_add_explicit(&ca->live, 1, memory_order_relaxed);
        nfs4_assoc_sess_link_locked(session, fresh);
    }

    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);

    if (rc != NFS4_ASSOC_BIND_OK) {
        free(fresh);
    } else if (fresh) {
        nfs4_assoc_conn_link(ca, fresh);
    }

    return rc;
} /* nfs4_assoc_bind */

/* Owner thread only.  Remove a (off the session's list, and off the thread's
 * queue when it was queued) from the connection's list, free it and drop its
 * reference.  `queued` is stable here: only retirement sets it, under the
 * session's lock, and only while a is on the session's list, which it is not
 * any more. */
static void
nfs4_assoc_conn_free(
    struct nfs4_conn_assocs *ca,
    struct nfs4_assoc       *a)
{
    struct nfs4_session       *session = a->session;
    enum nfs4_session_ref_kind kind    =
        a->queued ? NFS4_REF_ASSOC_QUEUE : NFS4_REF_ASSOC;

    chimera_nfs_abort_if(a->rq_linked, "nfs4_assoc_conn_free: association %p "
                         "still queued for removal", (void *) a);
    if (ca->cur == a) {
        ca->cur = NULL;
    }
    nfs4_assoc_conn_unlink(ca, a);
    /* A queued association left `live` when retirement queued it. */
    if (!a->queued) {
        atomic_fetch_sub_explicit(&ca->live, 1, memory_order_relaxed);
    }
    free(a);
    nfs4_session_put_for(session, kind);
} /* nfs4_assoc_conn_free */

/* owner->cb_recall_lock held. */
static void
nfs4_assoc_queue_unlink_locked(
    struct chimera_server_nfs_thread *owner,
    struct nfs4_assoc                *a)
{
    if (a->rq_prev) {
        a->rq_prev->rq_next = a->rq_next;
    } else {
        owner->cb_assoc_queue = a->rq_next;
    }
    if (a->rq_next) {
        a->rq_next->rq_prev = a->rq_prev;
    }
    a->rq_next   = NULL;
    a->rq_prev   = NULL;
    a->rq_linked = false;
} /* nfs4_assoc_queue_unlink_locked */

#ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS
SYMBOL_EXPORT struct chimera_nfs4_assoc_test_gate chimera_nfs4_assoc_test_gate;
#endif /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */

void
nfs4_assoc_conn_remove(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_conn_assocs          *ca,
    struct nfs4_assoc                *assoc,
    void (                           *lost )(struct nfs4_session *,
                                             void *),
    void                             *arg)
{
    struct nfs4_session *session = assoc->session;
    bool                 was_back = false, last_back = false, queued;

    nfs4_session_assert_conn_thread(thread, conn, "nfs4_assoc_conn_remove");

    evpl_mutex_lock(&session->nfs4_session_assoc_lock);
    queued = assoc->queued;
    if (!queued) {
        struct nfs4_assoc *o;

        was_back = nfs4_assoc_is_back(assoc);
        nfs4_assoc_sess_unlink_locked(session, assoc);
        if (was_back) {
            last_back = true;
            for (o = session->nfs4_session_assocs; o; o = o->sess_next) {
                if (nfs4_assoc_is_back(o)) {
                    last_back = false;
                    break;
                }
            }
        }
    }
    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);

#ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS
    if (last_back) {
        chimera_nfs4_assoc_test_window_fn window = atomic_load_explicit(
            &chimera_nfs4_assoc_test_gate.window, memory_order_acquire);

        if (window) {
            window(session);
        }
    }
#endif /* ifdef CHIMERA_NFS4_ASSOC_TEST_SEAMS */

    /* A back channel bound since the check above cancels the call. */
    if (last_back) {
        struct nfs4_assoc *o;

        evpl_mutex_lock(&session->nfs4_session_assoc_lock);
        for (o = session->nfs4_session_assocs; o; o = o->sess_next) {
            if (nfs4_assoc_is_back(o)) {
                last_back = false;
                break;
            }
        }
        evpl_mutex_unlock(&session->nfs4_session_assoc_lock);
    }

    if (last_back && lost) {
        lost(session, arg);
    }

    /* The queued-removal cancel: retirement queued this association's removal
     * to this thread and it has not run (it would have freed the association).
     * Take it off the queue so it never does.  Retirement sets `queued` and
     * links the entry in one hold of the session's lock, under which `queued`
     * was read above, so the entry is there. */
    if (queued) {
        chimera_nfs_abort_if(assoc->owner != thread,
                             "nfs4_assoc_conn_remove: association %p owned by "
                             "%p, removed on %p", (void *) assoc,
                             (void *) assoc->owner, (void *) thread);
        evpl_mutex_lock(&thread->cb_recall_lock);
        chimera_nfs_abort_if(!assoc->rq_linked, "nfs4_assoc_conn_remove: "
                             "queued association %p is not on the queue",
                             (void *) assoc);
        nfs4_assoc_queue_unlink_locked(thread, assoc);
        evpl_mutex_unlock(&thread->cb_recall_lock);
    }

    nfs4_assoc_conn_free(ca, assoc);
} /* nfs4_assoc_conn_remove */

void
nfs4_assoc_conn_close(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_conn_assocs          *ca,
    void (                           *lost )(struct nfs4_session *,
                                             void *),
    void                             *arg)
{
    nfs4_session_assert_conn_thread(thread, conn, "nfs4_assoc_conn_close");

    ca->closing = true;

    while (ca->head) {
        nfs4_assoc_conn_remove(thread, conn, ca, ca->head, lost, arg);
    }
} /* nfs4_assoc_conn_close */

/*
 * Session lock held; `a` has just left the session's list.  Queue its removal
 * to the thread that owns its connection.  The owner is used only while it is
 * listed in shared->cb_threads (the thread-unlist protocol of the callback
 * queues); it always is here, because a thread unlists itself only after its
 * connections' disconnect walks, and `a` is still on its connection's list.
 */
static void
nfs4_assoc_queue_locked(struct nfs4_assoc *a)
{
    struct chimera_server_nfs_thread *owner  = a->owner;
    struct chimera_server_nfs_shared *shared = owner->shared;
    struct chimera_server_nfs_thread *t;

    evpl_mutex_lock(&shared->cb_threads_lock);
    for (t = shared->cb_threads; t && t != owner; t = t->cb_threads_next) {
    }
    chimera_nfs_abort_if(!t, "nfs4_assoc_queue_locked: association %p's "
                         "owner thread %p is gone", (void *) a, (void *) owner);

    evpl_mutex_lock(&owner->cb_recall_lock);
    chimera_nfs_abort_if(a->rq_linked, "nfs4_assoc_queue_locked: association "
                         "%p queued twice", (void *) a);
    a->rq_prev = NULL;
    a->rq_next = owner->cb_assoc_queue;
    if (a->rq_next) {
        a->rq_next->rq_prev = a;
    }
    owner->cb_assoc_queue = a;
    a->rq_linked          = true;
    evpl_mutex_unlock(&owner->cb_recall_lock);

    evpl_ring_doorbell(&owner->cb_doorbell);
    evpl_mutex_unlock(&shared->cb_threads_lock);
} /* nfs4_assoc_queue_locked */

uint32_t
nfs4_session_assoc_detach_all(
    struct nfs4_session *session,
    bool                *had_back)
{
    struct nfs4_assoc *a;
    uint32_t           n    = 0;
    bool               back = false;

    chimera_nfs_abort_if(!nfs4_session_is_retired(session),
                         "nfs4_session_assoc_detach_all: session %p not retired",
                         (void *) session);

    evpl_mutex_lock(&session->nfs4_session_assoc_lock);
    while ((a = session->nfs4_session_assocs) != NULL) {
        nfs4_assoc_sess_unlink_locked(session, a);
        back     |= nfs4_assoc_is_back(a);
        a->queued = true;
        atomic_fetch_sub_explicit(&a->ca->live, 1, memory_order_relaxed);
        /* The queued removal owns the reference now.  Not the last one: the
         * get comes first. */
        nfs4_session_get_for(session, NFS4_REF_ASSOC_QUEUE);
        nfs4_session_put_for(session, NFS4_REF_ASSOC);
        nfs4_assoc_queue_locked(a);
        n++;
    }
    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);

    if (had_back) {
        *had_back = back;
    }
    return n;
} /* nfs4_session_assoc_detach_all */

uint32_t
nfs4_assoc_drain_queue(struct chimera_server_nfs_thread *thread)
{
    struct nfs4_assoc *a;
    uint32_t           n = 0;

    if (NFS4_ASSOC_TEST_HOLD()) {
        return 0;
    }

    for (;;) {
        /* One at a time: freeing one can run arbitrary release code on this
         * thread, and the disconnect walk must be able to take any entry not
         * yet popped. */
        evpl_mutex_lock(&thread->cb_recall_lock);
        a = thread->cb_assoc_queue;
        if (a) {
            nfs4_assoc_queue_unlink_locked(thread, a);
        }
        evpl_mutex_unlock(&thread->cb_recall_lock);

        if (!a) {
            break;
        }

        chimera_nfs_abort_if(a->owner != thread || !a->queued,
                             "nfs4_assoc_drain_queue: association %p owner %p "
                             "queued %d on thread %p", (void *) a,
                             (void *) a->owner, a->queued, (void *) thread);
        /* Still on its connection's list (the walk would have unqueued it),
         * so a->ca is that connection's live registry. */
        nfs4_assoc_conn_free(a->ca, a);
        n++;
    }

    return n;
} /* nfs4_assoc_drain_queue */

bool
nfs4_session_assoc_select_back(
    struct nfs4_session   *session,
    struct nfs4_assoc_sel *sel)
{
    struct nfs4_assoc *a, *best = NULL;

    evpl_mutex_lock(&session->nfs4_session_assoc_lock);
    for (a = session->nfs4_session_assocs; a; a = a->sess_next) {
        if (nfs4_assoc_is_back(a) &&
            (!best || a->back_stamp > best->back_stamp)) {
            best = a;
        }
    }
    if (best) {
        /* The connection is alive while the association is on the session's
         * list and the lock is held. */
        sel->conn       = best->conn;
        sel->owner      = best->conn->thread;
        sel->nfs_thread = best->owner;
        sel->back_stamp = best->back_stamp;
    }
    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);

    return best != NULL;
} /* nfs4_session_assoc_select_back */

bool
nfs4_assoc_still_selected(
    struct chimera_server_nfs_thread *thread,
    struct evpl_rpc2_conn            *conn,
    struct nfs4_conn_assocs          *ca,
    struct nfs4_session              *session,
    uint64_t                          back_stamp)
{
    struct nfs4_assoc *a;
    bool               ok;

    nfs4_session_assert_conn_thread(thread, conn, "nfs4_assoc_still_selected");

    a = nfs4_assoc_find(ca, session);

    if (!a) {
        return false;
    }

    evpl_mutex_lock(&session->nfs4_session_assoc_lock);
    ok = !a->queued && nfs4_assoc_is_back(a) && a->back_stamp == back_stamp;
    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);

    return ok;
} /* nfs4_assoc_still_selected */

bool
nfs4_session_has_back(struct nfs4_session *session)
{
    return atomic_load_explicit(&session->nfs4_session_back_count,
                                memory_order_relaxed) != 0;
} /* nfs4_session_has_back */

bool
nfs4_session_has_back_locked(struct nfs4_session *session)
{
    struct nfs4_assoc *a;
    uint32_t           n = 0;

    evpl_mutex_lock(&session->nfs4_session_assoc_lock);
    for (a = session->nfs4_session_assocs; a; a = a->sess_next) {
        n += nfs4_assoc_is_back(a);
    }
    chimera_nfs_abort_if(n != atomic_load_explicit(
                             &session->nfs4_session_back_count,
                             memory_order_relaxed),
                         "nfs4_session_has_back_locked: session %p has %u back "
                         "associations, counted %u", (void *) session, n,
                         atomic_load_explicit(&session->nfs4_session_back_count,
                                              memory_order_relaxed));
    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);

    return n != 0;
} /* nfs4_session_has_back_locked */

bool
nfs4_session_back_ever(struct nfs4_session *session)
{
    return atomic_load_explicit(&session->nfs4_session_back_ever,
                                memory_order_relaxed);
} /* nfs4_session_back_ever */

void
nfs4_session_note_back_ever(struct nfs4_session *session)
{
    /* Under the lock, as every other write of the latch. */
    evpl_mutex_lock(&session->nfs4_session_assoc_lock);
    atomic_store_explicit(&session->nfs4_session_back_ever, true,
                          memory_order_relaxed);
    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);
} /* nfs4_session_note_back_ever */

void
nfs4_session_assoc_counts(
    struct nfs4_session *session,
    uint32_t            *fore,
    uint32_t            *back,
    uint32_t            *both)
{
    evpl_mutex_lock(&session->nfs4_session_assoc_lock);
    nfs4_session_assoc_counts_locked(session, fore, back, both);
    evpl_mutex_unlock(&session->nfs4_session_assoc_lock);
} /* nfs4_session_assoc_counts */

/*
 * Reply-capture callback invoked from inside evpl_rpc2_send_reply, just
 * before the encoded reply iovecs are queued onto the wire (and the
 * request -- including the encoding's dbuf -- is freed).  We have one
 * chance to copy the bytes out for later replay.
 *
 * private_data is the struct nfs_request whose SEQUENCE handler armed
 * the capture (only when sa_cachethis was set and the slot is in
 * IN_PROGRESS for this request).
 *
 * If the reply exceeds the per-slot or per-session byte cap, the
 * capture is silently demoted: cached_buf stays NULL and finalize will
 * transition the slot to COMPLETED instead of CACHED.  A future retry
 * will then return NFS4ERR_RETRY_UNCACHED_REP, which RFC 5661 2.10.6.1
 * explicitly permits (the server may override sa_cachethis).
 */
/*
 * Copy the reply into the slot's cache buffer, reserving against the per-slot
 * and per-session caps.  Returns true if stored; false demotes the slot to
 * COMPLETED (over a cap, or the allocation failed) and leaves nothing behind.
 * Shared by the capture hook and the persistent-session hold path, so both
 * store the same bytes under the same accounting.
 */
static bool
nfs4_replay_store_reply(
    struct nfs_request      *req,
    const struct evpl_iovec *iov,
    int                      niov,
    int                      total_length,
    uint32_t                 body_offset)
{
    struct nfs4_session     *session = req->replay_session;
    struct nfs4_replay_slot *slot    = req->replay_slot;
    uint8_t                 *buf;
    uint32_t                 rpc_len;
    size_t                   total;
    size_t                   cur;

    if (!slot || !session || total_length <= (int) body_offset) {
        return false;
    }

    /* Store the RPC reply, not the whole outgoing message: body_offset bytes of
     * transport framing are rebuilt for the retransmit anyway, and keeping them
     * made a reply captured over RDMA unparseable on replay -- which
     * nfs4_send_cached_reply's caller turns into a fatal abort. */
    rpc_len = (uint32_t) total_length - body_offset;
    total   = rpc_len;

    if (rpc_len > session->replay_maxresp_cached) {
        nfs4_replay_note_demoted(req, "over the cached-reply size", rpc_len,
                                 session->replay_maxresp_cached);
        return false;
    }

    /* Reserve against the per-session byte cap with a CAS loop -- no lock.
     * The slot is IN_PROGRESS for this (owning) thread, so no other thread
     * touches slot->cached_buf concurrently; only the session-wide counter is
     * shared. */
    cur = atomic_load_explicit(&session->replay_bytes_in_use, memory_order_relaxed);
    do {
        if (cur + total > NFS4_MAX_REPLY_CACHE_BYTES) {
            nfs4_replay_note_demoted(req, "over the per-session byte budget",
                                     rpc_len, NFS4_MAX_REPLY_CACHE_BYTES);
            return false;  /* demote: over the per-session cap */
        }
    } while (!atomic_compare_exchange_weak_explicit(
                 &session->replay_bytes_in_use, &cur, cur + total,
                 memory_order_relaxed, memory_order_relaxed));

    buf = malloc(rpc_len);
    if (!buf) {
        atomic_fetch_sub_explicit(&session->replay_bytes_in_use, total,
                                  memory_order_relaxed);
        nfs4_replay_note_demoted(req, "allocation failed", rpc_len, 0);
        return false;
    }

    /* Concatenate iovecs into a single contiguous buffer.  Loses
     * zerocopy on replay; acceptable since cachethis=true is rare for
     * iovec-heavy ops (READ/READLINK) and replay is rare in general. */
    if (nfs_drc_copy_rpc_reply(iov, niov, body_offset, buf, rpc_len) != rpc_len) {
        free(buf);
        atomic_fetch_sub_explicit(&session->replay_bytes_in_use, total,
                                  memory_order_relaxed);
        return false;
    }

    /* Same thread runs finalize (or the hold path's publish) next, which
     * release-publishes these via the state_word store -- a later reader that
     * observes CACHED sees them. */
    slot->cached_buf = buf;
    slot->cached_len = rpc_len;

    nfs4_replay_bytes_delta(req, rpc_len);
    return true;
} /* nfs4_replay_store_reply */

static void
nfs4_replay_capture_reply(
    const struct evpl_iovec *iov,
    int                      niov,
    int                      total_length,
    uint32_t                 body_offset,
    void                    *private_data)
{
    (void) nfs4_replay_store_reply(private_data, iov, niov, total_length,
                                   body_offset);
} /* nfs4_replay_capture_reply */

/*
 * Install the capture callback on the encoding so it fires from inside
 * the next send_reply call.  Caller has won the slot transition and set
 * req->replay_slot. */
static inline void
nfs4_replay_arm_capture(struct nfs_request *req)
{
    if (req->encoding) {
        req->encoding->reply_capture_cb      = nfs4_replay_capture_reply;
        req->encoding->reply_capture_private = req;
    }
} /* nfs4_replay_arm_capture */

/*
 * The size above which this request's reply will not be cached, or 0 when the
 * request's reply is not being captured (the SEQUENCE did not ask for it, the
 * slot is not owned by this request, or the session sets no limit).
 *
 * req->replay_slot alone cannot say: it is also set for a request that did not
 * set sa_cachethis.  The armed capture callback is what records that the
 * reply is to be cached, so ask for that.
 */
uint32_t
nfs4_replay_capture_limit(const struct nfs_request *req)
{
    if (!req->replay_slot || !req->replay_session || !req->encoding ||
        req->encoding->reply_capture_cb != nfs4_replay_capture_reply ||
        req->encoding->reply_capture_private != req) {
        return 0;
    }

    return req->replay_session->replay_maxresp_cached;
} /* nfs4_replay_capture_limit */

/*
 * A 64-bit FNV-1a over the identity a request was made under.
 *
 * The fields are the ones chimera_nfs4_compound already decodes onto the
 * request: the auth flavor, the AUTH_SYS uid/gid and machine name, or the
 * RPCSEC_GSS principal (which arrives in the same machinename slot).  Not the
 * raw credential bytes -- the AUTH_SYS stamp is free to differ between a call
 * and its own retransmission, so folding it in would make every retry look
 * false.
 */
static uint64_t
nfs4_replay_fold(
    uint64_t    h,
    const void *data,
    uint32_t    len)
{
    const uint8_t *p = data;
    uint32_t       i;

    for (i = 0; i < len; i++) {
        h ^= p[i];
        h *= 1099511628211ULL;   /* FNV-1a prime */
    }
    return h;
} /* nfs4_replay_fold */

/*
 * A 64-bit FNV-1a over the identity a request was made under.
 *
 * The fields are the ones chimera_nfs4_compound already decodes onto the
 * request: the auth flavor, the AUTH_SYS uid/gid and machine name, or the
 * RPCSEC_GSS principal (which arrives in the same machinename slot).  Not the
 * raw credential bytes -- the AUTH_SYS stamp is free to differ between a call
 * and its own retransmission, so folding it in would make every retry look
 * false.
 */
uint64_t
nfs4_replay_principal_digest(const struct nfs_request *req)
{
    uint64_t h = 1469598103934665603ULL;   /* FNV-1a offset basis */

    h = nfs4_replay_fold(h, &req->principal_flavor,
                         sizeof(req->principal_flavor));
    h = nfs4_replay_fold(h, &req->principal_uid, sizeof(req->principal_uid));
    h = nfs4_replay_fold(h, &req->principal_gid, sizeof(req->principal_gid));
    if (req->principal_machinename && req->principal_machinename_len) {
        h = nfs4_replay_fold(h, req->principal_machinename,
                             req->principal_machinename_len);
    }
    return h;
} /* nfs4_replay_principal_digest */

/* The request owns its own reference on the session whose slot it holds, so
 * the slot's session outlives the request even if req->session moves on
 * (CREATE_SESSION mid-compound) or the session is destroyed.  Dropped in
 * nfs4_request_release_sessions. */
static void
nfs4_replay_take_session(
    struct nfs_request  *req,
    struct nfs4_session *session)
{
    struct nfs4_session *old = req->replay_session;

    nfs4_session_get_for(session, NFS4_REF_REQ_REPLAY);
    req->replay_session = session;

    if (old) {
        nfs4_session_put_for(old, NFS4_REF_REQ_REPLAY);
    }
} /* nfs4_replay_take_session */

nfsstat4
nfs4_replay_slot_acquire(
    struct nfs4_session *session,
    uint32_t             slotid,
    uint32_t             seqid,
    bool                 cachethis,
    struct nfs_request  *req,
    bool                *out_is_replay)
{
    struct nfs4_replay_slot *slot;
    nfsstat4                 status      = NFS4_OK;
    uint32_t                 freed_bytes = 0;
    bool                     count_retry = true;

    *out_is_replay = false;

    if (slotid >= session->replay_max_slots) {
        nfs4_replay_metric_inc(req, replay_field_bad_slot);
        return NFS4ERR_BADSLOT;
    }

    slot = &session->replay_slots[slotid];

    /* Lock-free state machine.  Distinct slots never collide; the CAS only
     * ever actually contends on a same-slot retransmit racing the original
     * (possibly on another connection).  Losers re-read and observe
     * IN_PROGRESS: a retransmit of the same seqid is answered NFS4ERR_DELAY
     * and any other seqid NFS4ERR_SEQ_MISORDERED (see the IN_PROGRESS branch
     * below). */
    for ( ;; ) {
        uint64_t             cur = atomic_load_explicit(&slot->state_word,
                                                        memory_order_acquire);
        enum nfs4_slot_state state = (enum nfs4_slot_state) (cur & NFS4_SLOT_STATE_MASK);
        uint32_t             cseq  = (uint32_t) (cur >> NFS4_SLOT_SEQID_SHIFT);

        if (state == NFS4_SLOT_UNUSED) {
            /* First-ever use.  RFC 5661 sets csr_sequence = 1 at
             * CREATE_SESSION; the client's first SEQUENCE on a slot must
             * therefore use seqid = 1. */
            if (seqid != 1) {
                status = NFS4ERR_SEQ_MISORDERED;
                break;
            }
            if (!atomic_compare_exchange_weak_explicit(
                    &slot->state_word, &cur,
                    nfs4_slot_word(seqid, NFS4_SLOT_IN_PROGRESS),
                    memory_order_acq_rel, memory_order_acquire)) {
                continue;  /* lost the race; re-read and re-evaluate */
            }
            req->replay_slot = slot;
            nfs4_replay_take_session(req, session);
            req->replay_slot_id     = slotid;
            req->replay_action      = NFS4_REPLAY_ACTION_NEW;
            slot->in_progress_since = nfs4_slot_now();
            slot->last_stuck_report = 0;
            slot->principal         = nfs4_replay_principal_digest(req);
            if (cachethis) {
                nfs4_replay_arm_capture(req);
            }
            break;
        } else if (state == NFS4_SLOT_CACHED || state == NFS4_SLOT_COMPLETED) {
            /* A held reply (nfs4_replay_hold_reply) is published CACHED while
             * its record write is outstanding, but the client has not been
             * given the reply and it is not durable yet: answering a retransmit
             * from memory would show it first.  A retransmit is answered DELAY,
             * as for IN_PROGRESS.  A seqid+1 is answered DELAY too, where
             * IN_PROGRESS answers SEQ_MISORDERED: the client has moved on, but
             * the held reply is still this slot's and its bytes may not be
             * freed yet.  It is a new request, not a retry, so it is not
             * counted in retry_uncached.  The
             * flag is cleared (release) only after the held send has copied
             * cached_buf, and this acquire pairs with it; an advance is held
             * off too, so the free below cannot overlap that copy. */
            if ((seqid == cseq || seqid == (uint32_t) (cseq + 1)) &&
                atomic_load_explicit(&slot->persist_pending,
                                     memory_order_acquire)) {
                status      = NFS4ERR_DELAY;
                count_retry = (seqid == cseq);
                break;
            }
            if (seqid == (uint32_t) (cseq + 1)) {
                /* Normal advance. */
                if (!atomic_compare_exchange_weak_explicit(
                        &slot->state_word, &cur,
                        nfs4_slot_word(seqid, NFS4_SLOT_IN_PROGRESS),
                        memory_order_acq_rel, memory_order_acquire)) {
                    continue;
                }
                /* We won the transition; reclaim any prior cached reply -- the
                 * client acknowledged it by moving on.  Only the CAS winner
                 * reaches here, so the free is unraced. */
                if (state == NFS4_SLOT_CACHED && slot->cached_buf) {
                    freed_bytes = slot->cached_len;
                    free(slot->cached_buf);
                    slot->cached_buf = NULL;
                    slot->cached_len = 0;
                    atomic_fetch_sub_explicit(&session->replay_bytes_in_use,
                                              freed_bytes, memory_order_relaxed);
                }
                /* The client acknowledged the prior seqid by advancing;
                 * drop its persisted reply so the KV store keeps at most
                 * one entry per slot (the in-memory invariant).  A demoted
                 * slot is COMPLETED but may still have one. */
                if (slot->persisted) {
                    slot->persisted = false;
                    if (session->nfs4_session_persist && req->thread) {
                        nfs4_drc_delete_reply(req->thread->vfs_thread,
                                              session->nfs4_session_id,
                                              slotid, cseq);
                    }
                }
                req->replay_slot = slot;
                nfs4_replay_take_session(req, session);
                req->replay_slot_id     = slotid;
                req->replay_action      = NFS4_REPLAY_ACTION_NEW;
                slot->in_progress_since = nfs4_slot_now();
                slot->last_stuck_report = 0;
                slot->principal         = nfs4_replay_principal_digest(req);
                if (cachethis) {
                    nfs4_replay_arm_capture(req);
                }
            } else if (seqid == cseq) {
                /*
                 * A retry.  Before anything else, is it the same user?
                 *
                 * RFC 8881 Section 2.10.6.1.3.1: a retry that "uses a
                 * different principal in the RPC request's credential field
                 * that translates to a different user" is a false retry, and
                 * "if the replier determines the users are different between
                 * the original request and a retry, then the replier MUST
                 * return NFS4ERR_SEQ_FALSE_RETRY".  Answering it from the
                 * cache instead hands one user another user's reply and
                 * silently drops the operation the second one asked for.
                 *
                 * The MUST is conditioned on the replier DETERMINING that the
                 * users differ, and there is one slot that cannot: one
                 * reconstructed from the KV store after a restart
                 * (nfs4_drc_repopulate_slot), whose principal was never
                 * persisted and reads as zero.  Erroring there would answer
                 * the rightful owner NFS4ERR_SEQ_FALSE_RETRY on the first
                 * retransmit after every failover, which is the case the
                 * persistence exists to serve.  Persisting the digest with
                 * the reply would close the gap and is a change to the record
                 * format.
                 */
                if (slot->principal &&
                    slot->principal != nfs4_replay_principal_digest(req)) {
                    status = NFS4ERR_SEQ_FALSE_RETRY;
                    break;
                }
                /* Retransmit.  A CACHED slot always has a live cached_buf
                 * (finalize promotes to CACHED only when bytes were captured),
                 * so claim it CACHED -> IN_PROGRESS with the *same* CAS the
                 * advance path uses to win the right to free that buffer.
                 * Winning here excludes a concurrent advance (seqid+1) on
                 * another connection from freeing cached_buf out from under the
                 * replay read in nfs4_send_cached_reply -- the use-after-free
                 * the old lock-free reader path allowed.  The compound
                 * dispatcher restores the slot to CACHED via
                 * nfs4_replay_slot_replay_done once the bytes are on the wire.
                 * Reading cached_buf only after the CAS also keeps that plain
                 * field free of a concurrent free/read data race. */
                if (state == NFS4_SLOT_CACHED) {
                    if (!atomic_compare_exchange_weak_explicit(
                            &slot->state_word, &cur,
                            nfs4_slot_word(cseq, NFS4_SLOT_IN_PROGRESS),
                            memory_order_acq_rel, memory_order_acquire)) {
                        continue;  /* lost the race; re-read and re-evaluate */
                    }
                    req->replay_slot = slot;
                    nfs4_replay_take_session(req, session);
                    req->replay_slot_id     = slotid;
                    req->replay_action      = NFS4_REPLAY_ACTION_FROM_CACHE;
                    *out_is_replay          = true;
                    slot->in_progress_since = nfs4_slot_now();
                    slot->last_stuck_report = 0;
                } else {
                    /* COMPLETED: original ran with cachethis=false (or was
                     * demoted for size).  We cannot replay the bytes. */
                    status = NFS4ERR_RETRY_UNCACHED_REP;
                }
            } else {
                status = NFS4ERR_SEQ_MISORDERED;
            }
            break;
        } else if (state == NFS4_SLOT_RESYNC) {
            /*
             * A slot of a session restored from the KV store that has no
             * reply record, so its seqid is unknown.  RFC 8881 section
             * 2.10.6.5 requires the replier to persist the slot table
             * including the sequence ID and cached reply of each slot; this
             * server persists only cached replies, so a slot without a record
             * has lost its seqid.  RESYNC is the recovery: adopt the client's.
             *
             * Answer this request as an uncached retry (section 2.10.6.1.3
             * describes what that answer means: the replier holds no reply
             * for it).  The Linux client reacts to
             * NFS4ERR_RETRY_UNCACHED_REP by resending at seqid+1 as a new
             * request.  That is safe for a request sent with cachethis false,
             * whose reply the client never asked to keep.  The resync waits
             * for the hydrate's reply scan (below), so after it the only
             * cachethis true request that reaches RESYNC is one whose reply
             * was sent but whose persist had not landed when the server died
             * (or whose record the scan could not read); it is re-executed at
             * seqid+1.  The slot ends COMPLETED at this seqid, so a
             * retransmit lands in the branches above and a later advance is
             * ordinary.  While the principal is recorded the slot reads
             * RESYNCING, which every other reader treats as in progress (the
             * catch-all branch below).
             */
            if (nfs4_session_is_hydrating(session)) {
                /* While the reply scan is still running, the record for this
                 * very request may still be on its way; answering DELAY (what
                 * the hydrate already answers at SEQUENCE while the session
                 * itself is being rebuilt) keeps a cached reply from being
                 * re-executed and its record from being dropped.  Cold path:
                 * only a request on a RESYNC slot pays the load. */
                status = NFS4ERR_DELAY;
                break;
            }
            if (!atomic_compare_exchange_weak_explicit(
                    &slot->state_word, &cur,
                    nfs4_slot_word(seqid, NFS4_SLOT_RESYNCING),
                    memory_order_acq_rel, memory_order_acquire)) {
                continue;  /* lost the race; re-read and re-evaluate */
            }
            slot->principal = nfs4_replay_principal_digest(req);
            atomic_store_explicit(&slot->state_word,
                                  nfs4_slot_word(seqid, NFS4_SLOT_COMPLETED),
                                  memory_order_release);
            chimera_nfs_debug("nfs4 session slot %u resynced to seqid %u "
                              "after a restore", slotid, seqid);
            status = NFS4ERR_RETRY_UNCACHED_REP;
            break;
        } else { /* NFS4_SLOT_IN_PROGRESS */
            /* Original compound is still running.  Whether seqid matches
             * (true retry) or not (client jumped ahead), we cannot
             * produce a reply yet.  Both paths return errors. */
            if (seqid == cseq) {
                /*
                 * RFC 8881 Section 2.10.6.2: "A retry might be sent while the
                 * original request is still in progress on the replier.  The
                 * replier SHOULD deal with the issue by returning NFS4ERR_DELAY
                 * as the reply to SEQUENCE or CB_SEQUENCE operation, but
                 * implementations MAY return NFS4ERR_MISORDERED."
                 *
                 * NFS4ERR_RETRY_UNCACHED_REP, which this used to answer, is
                 * neither -- and Section 2.10.6.1.3 forbids it outright as the
                 * result of a Sequence operation in the first position, which
                 * SEQUENCE always is.  It is also what made a wedged slot
                 * invisible: a client retries RETRY_UNCACHED_REP silently
                 * forever, where NFS4ERR_DELAY makes it back off and retry the
                 * way the protocol intends.
                 */
                status = NFS4ERR_DELAY;
                /* A retry landing on a slot that has been IN_PROGRESS for many
                 * seconds means the original compound is wedged server-side
                 * (observed as fsstress writeback hanging in CI with 14k
                 * errored WRITE RPCs and nothing in the server log).  Make the
                 * wedge visible, rate-limited per slot. */
                {
                    time_t now = nfs4_slot_now();

                    if (slot->in_progress_since &&
                        now - slot->in_progress_since >= 5 &&
                        now - slot->last_stuck_report >= 10) {
                        slot->last_stuck_report = now;
                        chimera_nfs_error(
                            "nfs4 session slot %u seqid %u stuck IN_PROGRESS "
                            "for %ld sec; replying NFS4ERR_DELAY "
                            "(original compound has not completed)",
                            slotid, seqid,
                            (long) (now - slot->in_progress_since));
                    }
                }
            } else {
                status = NFS4ERR_SEQ_MISORDERED;
            }
            break;
        }
    } /* for */

    /* Update metrics outside the hot path to avoid serializing the
     * shared prometheus counters on per-session traffic. */
    if (freed_bytes) {
        nfs4_replay_bytes_delta(req, -(int64_t) freed_bytes);
    }
    /* A replay is counted once its cached reply has been sent or has failed
     * to be (nfs4_replay_slot_replay_done / _replay_failed). */
    if (status == NFS4ERR_SEQ_MISORDERED) {
        nfs4_replay_metric_inc(req, replay_field_seq_misordered);
    } else if (count_retry && (status == NFS4ERR_RETRY_UNCACHED_REP ||
                               status == NFS4ERR_DELAY ||
                               status == NFS4ERR_SEQ_FALSE_RETRY)) {
        /* One counter for "a retry this slot could not replay", whichever of
         * the three the reason turned out to be. */
        nfs4_replay_metric_inc(req, replay_field_retry_uncached);
    }
    return status;
} /* nfs4_replay_slot_acquire */

void
nfs4_replay_slot_finalize(struct nfs_request *req)
{
    struct nfs4_session     *session = req->replay_session;
    struct nfs4_replay_slot *slot    = req->replay_slot;
    uint64_t                 cur;

    if (!slot || !session) {
        return;
    }

    /* NB: at this point req->encoding has already been freed inside
     * send_reply_NFSPROC4_COMPOUND -- do not dereference it. */

    /* Cache and persist only while the session is ACTIVE
     * (nfs4_session_may_cache).  A retired session is never replayed, and a
     * write now could land after its records are deleted. */
    if (!nfs4_session_may_cache(session)) {
        req->replay_slot = NULL;
        return;
    }

    /* Runs on the same thread that won the acquire; while IN_PROGRESS no other
     * thread writes the word (retransmits only read it and error out), so a
     * plain load + release store is sufficient.  The release pairs with the
     * acquire load in nfs4_replay_slot_acquire so a reader that observes CACHED
     * also observes cached_buf/cached_len written by the capture callback.
     * The seqid is unchanged -- it was set to the in-flight value at acquire. */
    cur = atomic_load_explicit(&slot->state_word, memory_order_relaxed);
    if ((cur & NFS4_SLOT_STATE_MASK) == NFS4_SLOT_IN_PROGRESS) {
        enum nfs4_slot_state new_state = slot->cached_buf ?
            NFS4_SLOT_CACHED : NFS4_SLOT_COMPLETED;
        uint32_t             fseqid = (uint32_t) (cur >> NFS4_SLOT_SEQID_SHIFT);

        /* Write-through the cached reply to the KV store for a persistent
         * session.  Write-only on the hot path: a copy of the bytes is handed
         * to an async put; the in-memory slot stays authoritative for
         * retransmit detection.  A returning client's hydrate reloads these
         * (nfs4_drc_session_hydrate).  nfs4_session_persist is only set when
         * server.protocols.nfs.versions.4.drc is enabled.  Done while the slot
         * is still IN_PROGRESS: once it is published, a seqid+1 may free the
         * bytes and reads `persisted`. */
        if (new_state == NFS4_SLOT_CACHED && session->nfs4_session_persist &&
            req->thread) {
            nfs4_drc_persist_reply(req->thread, session,
                                   req->replay_slot_id, fseqid,
                                   slot->cached_buf, slot->cached_len,
                                   NULL, NULL);
            slot->persisted = true;
        }

        atomic_store_explicit(&slot->state_word,
                              nfs4_slot_word(fseqid, new_state),
                              memory_order_release);
    }

    req->replay_slot = NULL;
} /* nfs4_replay_slot_finalize */

/*
 * Persistent-session reply hold.
 *
 * CREATE_SESSION4_FLAG_PERSIST promises that a cached reply survives a restart,
 * so a cachethis reply on such a session must not reach the client before its
 * record is durable.  The dispatcher encodes the reply itself, this stores it
 * in the slot, starts the record write with a completion, publishes the slot
 * CACHED, and keeps the request -- with its session references and admission --
 * until the write completes or NFS4_DRC_PERSIST_DEADLINE_MS passes.  Then the
 * stored bytes are sent through the cached-reply path and the request is freed.
 *
 * Completion: chimera_vfs_put_key delivers it on the thread that issued the put
 * (a backend on another thread is marshalled back through the VFS thread's
 * doorbell).  It is called inline when the write is refused before it is
 * dispatched (the argument check in nfs4_drc_persist_reply, the test hooks'
 * put_fail, the VFS finding no KV module or capability) and when a backend
 * finishes inside its dispatch; the hold copes with that, see in_start.
 *
 * Two references: the request side and the write's completion.  A completion
 * that comes first cancels the timer and sends.  A deadline that comes first
 * sends, takes a REPLY_HOLD session reference, and leaves the hold to the late
 * completion, which deletes the record if the slot has moved on.  The timer
 * itself holds no reference.
 */
struct nfs4_reply_hold {
    struct evpl_timer                 timer;
    struct chimera_server_nfs_thread *thread;
    struct nfs_request               *req;  /* NULL once sent or released */
    struct nfs4_replay_slot          *slot; /* alive while req holds the session */
    struct nfs4_session              *late_session; /* REPLY_HOLD ref, deadline only */
    struct nfs4_reply_hold           *prev, *next;
    uint64_t                          start_ns;
    int                               error;
    uint32_t                          slotid;
    uint32_t                          fseqid;
    int                               refs; /* the request side, the write's completion */
    bool                              in_start;
    bool                              done_inline;
    bool                              timer_armed;
};

static uint64_t
nfs4_hold_now_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t) ts.tv_sec * 1000000000ull + (uint64_t) ts.tv_nsec;
} /* nfs4_hold_now_ns */

static void
nfs4_hold_unref_n(
    struct nfs4_reply_hold *hold,
    int                     n)
{
    hold->refs -= n;
    if (hold->refs == 0) {
        free(hold);
    }
} /* nfs4_hold_unref_n */

static struct prometheus_counter_instance *
replay_field_persist_held(struct nfs4_replay_metrics *rm)
{
    return rm->persist_held;
} /* replay_field_persist_held */
static struct prometheus_counter_instance *
replay_field_persist_failed(struct nfs4_replay_metrics *rm)
{
    return rm->persist_failed;
} /* replay_field_persist_failed */
static struct prometheus_counter_instance *
replay_field_persist_deadline(struct nfs4_replay_metrics *rm)
{
    return rm->persist_deadline;
} /* replay_field_persist_deadline */

enum nfs4_hold_end {
    NFS4_HOLD_END_WRITE,    /* the write completed (ok or not) */
    NFS4_HOLD_END_DEADLINE, /* the deadline timer fired first */
};

/* Send the held reply and free the request; runs once per hold. */
static void
nfs4_hold_finish(
    struct nfs4_reply_hold *hold,
    enum nfs4_hold_end      how)
{
    struct chimera_server_nfs_thread *thread = hold->thread;
    struct nfs_request               *req    = hold->req;
    struct nfs4_replay_slot          *slot   = hold->slot;
    struct nfs4_replay_metrics       *rm     = &thread->shared->replay_metrics;
    int                               rc;

    if (hold->timer_armed) {
        evpl_remove_timer(thread->evpl, &hold->timer);
        hold->timer_armed = false;
    }
    if (how == NFS4_HOLD_END_DEADLINE) {
        /* The put is still outstanding.  Take a session reference now, while
         * the request still holds the slot's session, so the completion can
         * delete a record that lands after the client advanced; the hold stays
         * on the thread's list so thread destroy can drop that reference
         * before the thread (and its VFS thread) goes away. */
        hold->late_session = req->replay_session;
        nfs4_session_get_for(hold->late_session, NFS4_REF_REPLY_HOLD);
    } else {
        DL_DELETE2(thread->drc_reply_held, hold, prev, next);
    }

    if (rm->persist_wait_us) {
        prometheus_counter_add(rm->persist_wait_us,
                               (nfs4_hold_now_ns() - hold->start_ns) / 1000);
    }

    if (how == NFS4_HOLD_END_DEADLINE) {
        nfs4_replay_metric_inc(req, replay_field_persist_deadline);
        chimera_nfs_error("NFS4.1 DRC: persisting the reply for slot %u did "
                          "not complete in %u ms; sending it anyway (the "
                          "slot stays cached; persisted is left set so a late "
                          "record is deleted on advance)",
                          req->replay_slot_id, NFS4_DRC_PERSIST_DEADLINE_MS);
    } else if (hold->error != 0) {
        nfs4_replay_metric_inc(req, replay_field_persist_failed);
        chimera_nfs_error("NFS4.1 DRC: persisting the reply for slot %u "
                          "failed (error %d); sending it anyway (the "
                          "slot stays cached)",
                          req->replay_slot_id, hold->error);
    }

    /* While pending is set nothing else reads or writes the slot's `persisted`
     * or frees its bytes, so settle `persisted` first, send, and only then
     * release the flag.  The send copies cached_buf synchronously
     * (nfs_drc_send_cached_reply allocates an evpl iovec and memcpys into it),
     * so once it returns nothing reads the bytes again and a seqid+1 may free
     * them.  Clearing the flag earlier would let a retransmit replay and a
     * seqid+1 on another thread free cached_buf under the copy.
     *
     * `persisted` is cleared only when the put was never issued (a negative
     * error: refused or dropped before dispatch).  Any other result, a failure
     * included, may still have landed the record (a remote or timed-out put can
     * fail after it is stored), and on the deadline the put is still
     * outstanding; the record must stay counted so the advance path deletes it
     * (a delete of a key that never landed is ENOENT and harmless), else it
     * would survive to the next restart and hydrate the slot CACHED at the old
     * seqid. */
    if (hold->error < 0) {
        slot->persisted = false;
    }

    /* If the connection has closed, the send path drops the reply and the slot
     * stays CACHED: the client's retry on a new connection replays it. */
    rc = nfs_drc_send_cached_reply(thread, req->encoding,
                                   slot->cached_buf, slot->cached_len);
    chimera_nfs_abort_if(rc, "Failed to send held RPC2 reply");

    atomic_store_explicit(&slot->persist_pending, false, memory_order_release);

    nfs_request_free(thread, req);
    hold->req = NULL;
    /* The caller drops the request side's reference (nfs4_hold_unref_n): the
     * hold may be freed there and nothing touches it afterwards. */
} /* nfs4_hold_finish */

static void
nfs4_hold_write_done(
    int   error,
    void *private_data)
{
    struct nfs4_reply_hold *hold = private_data;

    hold->error = error;

    if (hold->in_start) {
        /* Inline, before the slot is published and the request is parked:
         * the starter finishes it. */
        hold->done_inline = true;
        nfs4_hold_unref_n(hold, 1);
    } else if (hold->req) {
        /* Drop this completion's reference and the request side's together. */
        nfs4_hold_finish(hold, NFS4_HOLD_END_WRITE);
        nfs4_hold_unref_n(hold, 2);
    } else {
        /* The deadline already sent the reply (or the thread is gone).  The
         * advance may have run before this put landed, in which case its
         * delete found nothing and the record would survive to the next
         * restart and pin the slot at the old seqid: delete it here, whatever
         * the put's result.  If the slot has not moved on, the advance
         * has yet to run and deletes it.  The slot is read through the session
         * reference taken at the deadline, never through hold->slot. */
        struct nfs4_session *session = hold->late_session;

        if (session) {
            struct chimera_server_nfs_thread *thread = hold->thread;
            uint64_t                          cur;

            DL_DELETE2(thread->drc_reply_held, hold, prev, next);
            hold->late_session = NULL;

            cur = atomic_load_explicit(
                &session->replay_slots[hold->slotid].state_word,
                memory_order_acquire);
            /* Whatever the error: a remote or timed-out put can fail after the
             * record landed, and deleting a key that is absent is ENOENT and
             * harmless.  A session that no longer caches (destroyed, or its
             * lease expired) is also deleted for: its slots never move on, and
             * the reclaim that dropped its records may have run before this
             * put landed. */
            if ((uint32_t) (cur >> NFS4_SLOT_SEQID_SHIFT) != hold->fseqid ||
                !nfs4_session_may_cache(session)) {
                nfs4_drc_delete_reply(thread->vfs_thread,
                                      session->nfs4_session_id,
                                      hold->slotid, hold->fseqid);
            }
            nfs4_session_put_for(session, NFS4_REF_REPLY_HOLD);
        }
        nfs4_hold_unref_n(hold, 1);
    }
} /* nfs4_hold_write_done */

static void
nfs4_hold_deadline(
    struct evpl       *evpl,
    struct evpl_timer *timer)
{
    struct nfs4_reply_hold *hold = container_of(timer, struct nfs4_reply_hold,
                                                timer);

    hold->timer_armed = false;
    nfs4_hold_finish(hold, NFS4_HOLD_END_DEADLINE);
    nfs4_hold_unref_n(hold, 1);
} /* nfs4_hold_deadline */

bool
nfs4_replay_hold_possible(struct nfs_request *req)
{
    struct nfs4_session *session = req->replay_session;

    /* Armed capture is the mark of a cachethis request whose slot this request
     * owns IN_PROGRESS; anything else keeps the ordinary path unchanged. */
    if (!req->replay_slot || !session || !req->thread || !req->encoding ||
        req->thread->drc_hold_closed ||
        req->encoding->reply_capture_cb != nfs4_replay_capture_reply ||
        !session->nfs4_session_persist ||
        !nfs4_session_may_cache(session)) {
        return false;
    }
    return true;
} /* nfs4_replay_hold_possible */

bool
nfs4_replay_hold_begin(
    struct nfs_request *req,
    int                 body_length)
{
    struct nfs4_session *session = req->replay_session;

    /* Decide now, before the dispatcher encodes inline, whether the reply will
     * be stored: nfs4_replay_store_reply applies the same two caps to the same
     * length (the stored bytes are the COMPOUND4res body).  A reply that would
     * be demoted must keep the generated send, which carries the RDMA write
     * chunk.  The session-wide cap is shared with other threads, so it can still
     * be crossed between this check and the store; that residue is the
     * dispatcher's in-hold fallback. */
    if (body_length <= 0 ||
        (uint32_t) body_length > session->replay_maxresp_cached ||
        atomic_load_explicit(&session->replay_bytes_in_use,
                             memory_order_relaxed) + (size_t) body_length >
        NFS4_MAX_REPLY_CACHE_BYTES) {
        /* The reply will not be stored, and the decision has to be binding:
         * with capture left armed, bytes freed by another thread before the
         * capture's CAS would let the generated send store the reply and
         * finalize persist it fire-and-forget, so it would go out before it is
         * durable.  Disarm it; the slot ends COMPLETED, the demotion the caps
         * already produce. */
        req->encoding->reply_capture_cb      = NULL;
        req->encoding->reply_capture_private = NULL;
        if (body_length > 0) {
            nfs4_replay_note_demoted(req,
                                     (uint32_t) body_length >
                                     session->replay_maxresp_cached ?
                                     "over the cached-reply size" :
                                     "over the per-session byte budget",
                                     (uint64_t) body_length,
                                     session->replay_maxresp_cached);
        }
        return false;
    }

    /* This path stores the reply itself; the send must not capture again. */
    req->encoding->reply_capture_cb      = NULL;
    req->encoding->reply_capture_private = NULL;
    return true;
} /* nfs4_replay_hold_begin */

bool
nfs4_replay_hold_reply(
    struct nfs_request *req,
    struct evpl_iovec  *msg_iov,
    int                 msg_niov,
    int                 length)
{
    struct chimera_server_nfs_thread *thread  = req->thread;
    struct nfs4_session              *session = req->replay_session;
    struct nfs4_replay_slot          *slot    = req->replay_slot;
    uint32_t                          reserve = req->encoding->program->reserve;
    struct nfs4_reply_hold           *hold;
    uint64_t                          cur;
    uint32_t                          fseqid;

    /* Test only (nfs4_drc_test_hooks.h); zero in production. */
    uint32_t                          decline = atomic_load_explicit(
        &chimera_nfs4_drc_test_hooks.hold_decline, memory_order_relaxed);

    if (decline == 2 ||
        !nfs4_replay_store_reply(req, msg_iov, msg_niov, length, reserve)) {
        return false;   /* demote: finalize publishes COMPLETED, send now */
    }

    /* The session may have been retired since the dispatcher looked: it then
     * neither caches nor persists.  Take the bytes back out so the accounting
     * stays balanced, and leave the slot IN_PROGRESS for finalize to skip, as
     * it does today. */
    if (decline == 1 || !nfs4_session_may_cache(session)) {
        nfs4_replay_bytes_delta(req, -(int64_t) slot->cached_len);
        atomic_fetch_sub_explicit(&session->replay_bytes_in_use,
                                  slot->cached_len, memory_order_relaxed);
        free(slot->cached_buf);
        slot->cached_buf = NULL;
        slot->cached_len = 0;
        return false;
    }

    hold = calloc(1, sizeof(*hold));
    chimera_nfs_abort_if(!hold, "reply hold: allocation failed");
    hold->thread   = thread;
    hold->req      = req;
    hold->slot     = slot;
    hold->slotid   = req->replay_slot_id;
    hold->refs     = 2;
    hold->in_start = true;
    hold->start_ns = nfs4_hold_now_ns();
    DL_APPEND2(thread->drc_reply_held, hold, prev, next);

    cur          = atomic_load_explicit(&slot->state_word, memory_order_relaxed);
    fseqid       = (uint32_t) (cur >> NFS4_SLOT_SEQID_SHIFT);
    hold->fseqid = fseqid;

    /* Same order as finalize: `persisted` and the pending mark first, then the
     * record write, then the publish.  Once CACHED is visible a seqid+1 could
     * free the bytes, but pending holds it off until the reply is sent. */
    slot->persisted = true;
    atomic_store_explicit(&slot->persist_pending, true, memory_order_relaxed);

    nfs4_drc_persist_reply(thread, session, req->replay_slot_id, fseqid,
                           slot->cached_buf, slot->cached_len,
                           nfs4_hold_write_done, hold);

    atomic_store_explicit(&slot->state_word,
                          nfs4_slot_word(fseqid, NFS4_SLOT_CACHED),
                          memory_order_release);
    req->replay_slot = NULL;  /* finalize's cleanup, done: it must not run again */

    /* The reply is the hold's from here on. */
    hold->in_start = false;
    nfs4_replay_metric_inc(req, replay_field_persist_held);

    /* The message was only needed to build the stored copy; the stored bytes
     * are what goes out. */
    evpl_iovecs_release(thread->evpl, msg_iov, msg_niov);

    if (hold->done_inline) {
        nfs4_hold_finish(hold, NFS4_HOLD_END_WRITE);
        nfs4_hold_unref_n(hold, 1);
    } else {
        /* Test only (nfs4_drc_test_hooks.h); zero in production. */
        uint32_t deadline_ms = atomic_load_explicit(
            &chimera_nfs4_drc_test_hooks.hold_deadline_ms,
            memory_order_relaxed);

        if (!deadline_ms) {
            deadline_ms = NFS4_DRC_PERSIST_DEADLINE_MS;
        }
        hold->timer_armed = true;
        evpl_add_oneshot_timer(thread->evpl, &hold->timer, nfs4_hold_deadline,
                               (uint64_t) deadline_ms * 1000);
    }
    return true;
} /* nfs4_replay_hold_reply */

void
nfs4_replay_hold_thread_destroy(struct chimera_server_nfs_thread *thread)
{
    struct nfs4_reply_hold *hold, *tmp;

    /* A cachethis compound that finishes in the request drain that follows
     * would create a hold after this teardown has run, and nothing would end
     * it before the thread goes: nfs4_replay_hold_begin refuses from here on. */
    thread->drc_hold_closed = true;

    DL_FOREACH_SAFE2(thread->drc_reply_held, hold, tmp, next)
    {
        struct nfs_request *req = hold->req;

        if (hold->timer_armed) {
            evpl_remove_timer(thread->evpl, &hold->timer);
            hold->timer_armed = false;
        }
        chimera_nfs_abort_if(!thread->drc_reply_held,
                             "held reply %p but the held list is empty",
                             (void *) hold);
        DL_DELETE2(thread->drc_reply_held, hold, prev, next);

        if (!req) {
            /* The deadline already sent the reply; the late-record delete
             * needs this thread, so give it up: drop the session reference and
             * leave the hold to its outstanding write, whose completion finds
             * neither a request nor a session and only frees it. */
            nfs4_session_put_for(hold->late_session, NFS4_REF_REPLY_HOLD);
            hold->late_session = NULL;
            continue;
        }

        atomic_store_explicit(&hold->slot->persist_pending, false,
                              memory_order_release);
        evpl_rpc2_discard_request(thread->evpl, req->encoding);
        nfs_request_free(thread, req);
        hold->req = NULL;
        /* Its write, if still outstanding, completes into a hold with no
         * request and only frees it. */
        nfs4_hold_unref_n(hold, 1);
    }
} /* nfs4_replay_hold_thread_destroy */

void
nfs4_replay_slot_replay_done(struct nfs_request *req)
{
    struct nfs4_replay_slot *slot = req->replay_slot;
    uint64_t                 cur;

    if (!slot) {
        return;
    }

    /* Release a slot claimed by the retransmit path (nfs4_replay_slot_acquire
     * moved it CACHED -> IN_PROGRESS to pin cached_buf across the replay send)
     * back to CACHED, preserving its seqid and cached buffer and re-publishing
     * them with a release store for the next reader.  The slot has been
     * IN_PROGRESS and owned by this request for the whole replay, so no other
     * thread has advanced the word -- a plain load of the seqid bits is safe. */
    cur = atomic_load_explicit(&slot->state_word, memory_order_relaxed);
    atomic_store_explicit(&slot->state_word,
                          nfs4_slot_word((uint32_t) (cur >> NFS4_SLOT_SEQID_SHIFT),
                                         NFS4_SLOT_CACHED),
                          memory_order_release);

    req->replay_slot = NULL;
    nfs4_replay_metric_inc(req, replay_field_hit);
} /* nfs4_replay_slot_replay_done */

nfsstat4
nfs4_replay_slot_replay_failed(struct nfs_request *req)
{
    struct nfs4_replay_slot *slot = req->replay_slot;
    struct nfs_resop4       *resop;
    uint64_t                 cur;
    uint32_t                 freed;

    req->replay_action = NFS4_REPLAY_ACTION_NONE;
    nfs4_replay_metric_inc(req, replay_field_retry_uncached);

    if (slot) {
        /* Same ownership as replay_done: this request holds the slot
         * IN_PROGRESS, so no other thread touches the buffer. */
        freed = slot->cached_len;
        free(slot->cached_buf);
        slot->cached_buf = NULL;
        slot->cached_len = 0;
        if (freed && req->replay_session) {
            atomic_fetch_sub_explicit(&req->replay_session->replay_bytes_in_use,
                                      freed, memory_order_relaxed);
            nfs4_replay_bytes_delta(req, -(int64_t) freed);
        }

        cur = atomic_load_explicit(&slot->state_word, memory_order_relaxed);
        atomic_store_explicit(&slot->state_word,
                              nfs4_slot_word((uint32_t) (cur >> NFS4_SLOT_SEQID_SHIFT),
                                             NFS4_SLOT_COMPLETED),
                              memory_order_release);
        req->replay_slot = NULL;
    }

    /* SEQUENCE keeps its success; the next op, if any, carries
     * NFS4ERR_RETRY_UNCACHED_REP (as in chimera_nfs4_sequence). */
    if (req->args_compound->num_argarray > 1) {
        resop = &req->res_compound.resarray[1];
        memset(resop, 0, sizeof(*resop));
        resop->resop                   = req->args_compound->argarray[1].argop;
        resop->opillegal.status        = NFS4ERR_RETRY_UNCACHED_REP;
        req->res_compound.num_resarray = 2;
        return NFS4ERR_RETRY_UNCACHED_REP;
    }

    req->res_compound.num_resarray = 1;
    return NFS4_OK;
} /* nfs4_replay_slot_replay_failed */

/*
 * Commit callback addressing onto a client's unified state record.  Re-setting
 * the path resets the probe state so the callback channel is re-validated
 * before any new delegation.  The caller holds the client table lock.
 *
 * The actual outbound channel (cb_path.cb_client) is established lazily by
 * the callback subsystem; here we only capture the addressing the client
 * supplied.
 */
static void
nfs4_cb_path_store(
    struct nfs_client *u,
    uint32_t           cb_program,
    uint32_t           cb_ident,
    uint8_t            minorversion,
    const char        *netid,
    int                netid_len,
    const char        *addr,
    int                addr_len)
{
    struct nfs4_cb_path *cb = &u->cb_path;

    if (addr_len >= (int) sizeof(cb->cb_addr)) {
        addr_len = sizeof(cb->cb_addr) - 1;
    }

    evpl_mutex_lock(&u->lock);

    cb->cb_program      = cb_program;
    cb->cb_ident        = cb_ident;
    cb->cb_minorversion = minorversion;

    /* NFSv4.0's SETCLIENTID carries no callback security parameters.  Linux's
     * callback authenticator accepts AUTH_NONE only for CB_NULL and rejects
     * CB_RECALL with AUTH_BADCRED, so a 4.0 callback goes out as root
     * AUTH_SYS, as nfsd's does.  4.1+ overwrites these from CREATE_SESSION or
     * BACKCHANNEL_CTL. */
    if (minorversion == 0) {
        cb->cb_sec_flavor = AUTH_SYS;
        cb->cb_sec_uid    = 0;
        cb->cb_sec_gid    = 0;
    }

    if (netid_len >= (int) sizeof(cb->cb_netid)) {
        netid_len = sizeof(cb->cb_netid) - 1;
    }
    if (netid_len > 0) {
        memcpy(cb->cb_netid, netid, netid_len);
    }
    cb->cb_netid[netid_len > 0 ? netid_len : 0] = '\0';

    if (addr_len > 0) {
        memcpy(cb->cb_addr, addr, addr_len);
    }
    cb->cb_addr[addr_len > 0 ? addr_len : 0] = '\0';

    /* New addressing: force re-probe before the next delegation grant. */
    atomic_store_explicit(&cb->cb_state, NFS4_CB_UNINIT, memory_order_relaxed);

    /* Any channel already on the path goes with it.  This used to be
     * conditional on the callback address having actually changed -- a channel
     * pointing at the OLD server must go, or a pending recall is delivered to
     * an address the client just abandoned (SETCLIENTID with the same
     * verifier, RFC 7530 16.33).  But the state reset above is unconditional,
     * so a re-registration that keeps the same address left a live channel on
     * a path marked UNINIT: the next probe wins the UNINIT->PROBING CAS and
     * nfs4_cb_channel_open overwrites cb->cb_client, and the channel it
     * replaced is unreachable from that moment -- leaked along with its
     * backchannel session reference and that session's cached replies.  A
     * client that re-runs CREATE_SESSION with unchanged addressing (which the
     * model corpus does routinely) leaked one channel per repeat.  The rebuild
     * is lazy either way, so tearing down unconditionally costs a re-probe on
     * the next delegation grant or LAYOUTGET, not correctness. */
    if (cb->cb_client) {
        nfs4_cb_path_teardown(cb, false);
    }

    evpl_mutex_unlock(&u->lock);
} /* nfs4_cb_path_store */

/*
 * Apply a callback path immediately.  Used by CREATE_SESSION (4.1, program
 * only -- the backchannel rides the fore conn), where the operation that
 * carries the addressing is itself the one that confirms the client.  The 4.0
 * SETCLIENTID path stages instead; see nfs4_client_stage_cb_path.
 */
void
nfs4_client_set_cb_path(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    uint32_t                  cb_program,
    uint32_t                  cb_ident,
    uint8_t                   minorversion,
    const char               *netid,
    int                       netid_len,
    const char               *addr,
    int                       addr_len)
{
    struct nfs4_client *c;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c && c->unified) {
        nfs4_cb_path_store(c->unified, cb_program, cb_ident, minorversion,
                           netid, netid_len, addr, addr_len);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_set_cb_path */

/*
 * Stage the callback path a 4.0 SETCLIENTID supplied.
 *
 * RFC 7530 §16.33.5: a callback/callback_ident update "is only confirmed if
 * followed up by a SETCLIENTID_CONFIRM", and §16.34.5 makes the confirm the
 * step that modifies "recorded and confirmed callback and callback_ident
 * information".  The RFC tolerates a stray SETCLIENTID carrying stale
 * callback info precisely because of that deferral, so the addressing is
 * parked on the client record here and only reaches the live unified record
 * in nfs4_client_commit_cb_path.
 */
void
nfs4_client_stage_cb_path(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    uint32_t                  cb_program,
    uint32_t                  cb_ident,
    const char               *netid,
    int                       netid_len,
    const char               *addr,
    int                       addr_len)
{
    struct nfs4_client *c;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c) {
        if (netid_len < 0) {
            netid_len = 0;
        }
        if (netid_len > (int) sizeof(c->nfs4_client_scid_cb_netid)) {
            netid_len = sizeof(c->nfs4_client_scid_cb_netid);
        }
        if (addr_len < 0) {
            addr_len = 0;
        }
        if (addr_len > (int) sizeof(c->nfs4_client_scid_cb_addr)) {
            addr_len = sizeof(c->nfs4_client_scid_cb_addr);
        }

        c->nfs4_client_scid_cb_program   = cb_program;
        c->nfs4_client_scid_cb_ident     = cb_ident;
        c->nfs4_client_scid_cb_netid_len = (uint32_t) netid_len;
        c->nfs4_client_scid_cb_addr_len  = (uint32_t) addr_len;
        if (netid_len) {
            memcpy(c->nfs4_client_scid_cb_netid, netid, netid_len);
        }
        if (addr_len) {
            memcpy(c->nfs4_client_scid_cb_addr, addr, addr_len);
        }
        c->nfs4_client_scid_cb_valid = 1;
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_stage_cb_path */

void
nfs4_client_commit_cb_path(
    struct nfs4_client_table *table,
    uint64_t                  client_id)
{
    struct nfs4_client *c;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (c && c->unified && c->nfs4_client_scid_cb_valid) {
        /* One-shot: a retransmitted SETCLIENTID_CONFIRM must not tear the
         * channel this one just authorised back down. */
        c->nfs4_client_scid_cb_valid = 0;
        nfs4_cb_path_store(c->unified,
                           c->nfs4_client_scid_cb_program,
                           c->nfs4_client_scid_cb_ident,
                           0,
                           c->nfs4_client_scid_cb_netid,
                           (int) c->nfs4_client_scid_cb_netid_len,
                           c->nfs4_client_scid_cb_addr,
                           (int) c->nfs4_client_scid_cb_addr_len);
    }

    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_commit_cb_path */

/*
 * Record the RPC auth flavor/credentials the client wants the server to use on
 * its callback channel (CREATE_SESSION csa_sec_parms / BACKCHANNEL_CTL).
 * flavor is an ONC RPC flavor (AUTH_NONE=0, AUTH_SYS=1); uid/gid apply only to
 * AUTH_SYS.  Optionally also updates the callback program number.
 */
void
nfs4_client_set_cb_sec(
    struct nfs4_client_table *table,
    uint64_t                  client_id,
    uint32_t                  cb_program,
    uint32_t                  flavor,
    uint32_t                  uid,
    uint32_t                  gid)
{
    struct nfs4_client *c;
    struct nfs_client  *u;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (!c || !c->unified) {
        evpl_mutex_unlock(&table->nfs4_ct_lock);
        return;
    }

    u = c->unified;

    evpl_mutex_lock(&u->lock);
    if (cb_program) {
        u->cb_path.cb_program = cb_program;
    }
    u->cb_path.cb_sec_flavor = flavor;
    u->cb_path.cb_sec_uid    = uid;
    u->cb_path.cb_sec_gid    = gid;
    evpl_mutex_unlock(&u->lock);

    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_set_cb_sec */

void
nfs4_client_note_backchannel(
    struct nfs4_client_table  *table,
    const struct nfs4_session *session,
    uint8_t                    minorversion)
{
    struct nfs4_client *c;
    struct nfs_client  *u;
    uint64_t            client_id = session->nfs4_session_clientid;

    evpl_mutex_lock(&table->nfs4_ct_lock);

    HASH_FIND(nfs4_client_hh_by_id, table->nfs4_ct_clients_by_id,
              &client_id, sizeof(client_id), c);

    if (!c || !c->unified) {
        evpl_mutex_unlock(&table->nfs4_ct_lock);
        return;
    }

    u = c->unified;

    /* nfs4_cb_channel_open picks the 4.0 transport (connect to cb_addr) or the
     * 4.1 one (the session's backchannel) by cb_minorversion.  A client record
     * starts at 0, and only SETCLIENTID_CONFIRM and CREATE_SESSION with
     * CONN_BACK_CHAN set it otherwise, so a backchannel bound later records
     * it here, together with the session's program and the callback security
     * its CREATE_SESSION or BACKCHANNEL_CTL asked for. */
    evpl_mutex_lock(&u->lock);
    u->cb_path.cb_minorversion = minorversion;
    if (session->nfs4_session_cb_program) {
        u->cb_path.cb_program = session->nfs4_session_cb_program;
    }
    u->cb_path.cb_sec_flavor = session->nfs4_session_cb_sec_flavor;
    u->cb_path.cb_sec_uid    = session->nfs4_session_cb_sec_uid;
    u->cb_path.cb_sec_gid    = session->nfs4_session_cb_sec_gid;
    evpl_mutex_unlock(&u->lock);

    evpl_mutex_unlock(&table->nfs4_ct_lock);
} /* nfs4_client_note_backchannel */
