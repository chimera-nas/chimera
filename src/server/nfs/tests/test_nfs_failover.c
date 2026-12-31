// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Fleet-wide client recovery records against a real (memkv) KV store shared
 * by several "nodes": each node reloads only the records it owns, migrates its
 * legacy per-node band, deletes only what it still owns, and imports a peer's
 * records only once that peer has stopped heartbeating.
 */

#include "common/thread.h"
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "common/logging.h"
#include "prometheus-c.h"
#include "evpl/evpl.h"
#include "vfs/vfs.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_internal.h"
#include "nfs_common.h"
#include "nfs4_session.h"
#include "nfs4_session_internal.h"
#include "nfs4_lease.h"
#include "nfs4_recovery.h"
#include "nfs4_drc.h"
#include "nfs4_procs.h"
#include "nfs_kv_keys.h"

#define CHECK(cond) do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

/* ------------------------------------------------------------------ *
*  counting the recovery code's KV reads                             *
* ------------------------------------------------------------------ */

/* The build renames the KV GET and SEARCH of every source in this binary to
 * the wrappers below (CMakeLists.txt).  This file's own helpers call the real
 * functions, so only the code under test is counted. */
#undef chimera_vfs_get_key
#undef chimera_vfs_search_keys

void
chimera_vfs_get_key(
    struct chimera_vfs_thread     *thread,
    const void                    *key,
    uint32_t                       key_len,
    chimera_vfs_get_key_callback_t callback,
    void                          *private_data);

void
chimera_vfs_search_keys(
    struct chimera_vfs_thread         *thread,
    const void                        *start_key,
    uint32_t                           start_key_len,
    const void                        *end_key,
    uint32_t                           end_key_len,
    uint32_t                           flags,
    chimera_vfs_search_keys_callback_t callback,
    chimera_vfs_search_keys_complete_t complete,
    void                              *private_data);

#define COUNTED_NODES 8

static uint32_t epoch_gets[COUNTED_NODES]; /* GETs of each node's 0x02 epoch */
static uint32_t owner_searches;            /* SEARCHes of one owner's 0x0B records */

/* While armed, the next SEARCH of the whole 0x0A band is held back instead of
 * issued.  It is the last KV request of an import, so the import stays in
 * flight until the test releases it.  The search's keys belong to the import's
 * context, which outlives it. */
static struct {
    bool                               armed;
    bool                               held;
    struct chimera_vfs_thread         *thread;
    const void                        *start_key;
    uint32_t                           start_key_len;
    const void                        *end_key;
    uint32_t                           end_key_len;
    uint32_t                           flags;
    chimera_vfs_search_keys_callback_t callback;
    chimera_vfs_search_keys_complete_t complete;
    void                              *private_data;
} import_hold;

static void
import_hold_arm(void)
{
    memset(&import_hold, 0, sizeof(import_hold));
    import_hold.armed = true;
} /* import_hold_arm */

/* Issues the held search; one not made yet will go straight through. */
static void
import_hold_release(void)
{
    import_hold.armed = false;
    if (import_hold.held) {
        import_hold.held = false;
        chimera_vfs_search_keys(import_hold.thread, import_hold.start_key,
                                import_hold.start_key_len, import_hold.end_key,
                                import_hold.end_key_len, import_hold.flags,
                                import_hold.callback, import_hold.complete,
                                import_hold.private_data);
    }
} /* import_hold_release */

void
test_counted_get_key(
    struct chimera_vfs_thread     *thread,
    const void                    *key,
    uint32_t                       key_len,
    chimera_vfs_get_key_callback_t callback,
    void                          *private_data)
{
    uint8_t  ekey[CHIMERA_KV_PREFIX_LEN];
    uint16_t node;

    for (node = 0; node < COUNTED_NODES; node++) {
        if (key_len == nfs_kv_epoch_key(ekey, node) &&
            memcmp(key, ekey, key_len) == 0) {
            epoch_gets[node]++;
        }
    }
    chimera_vfs_get_key(thread, key, key_len, callback, private_data);
} /* test_counted_get_key */

void
test_counted_search_keys(
    struct chimera_vfs_thread         *thread,
    const void                        *start_key,
    uint32_t                           start_key_len,
    const void                        *end_key,
    uint32_t                           end_key_len,
    uint32_t                           flags,
    chimera_vfs_search_keys_callback_t callback,
    chimera_vfs_search_keys_complete_t complete,
    void                              *private_data)
{
    uint8_t prefix[CHIMERA_KV_HDR_LEN];

    /* Longer than the bare type prefix: one owner's records, not a band. */
    nfs_kv_type_prefix(prefix, CHIMERA_KV_TYPE_NFS4_CLIENT_NODE);
    if (start_key_len > CHIMERA_KV_HDR_LEN &&
        memcmp(start_key, prefix, CHIMERA_KV_HDR_LEN) == 0) {
        owner_searches++;
    }

    nfs_kv_type_prefix(prefix, CHIMERA_KV_TYPE_NFS4_CLIENT);
    if (import_hold.armed && start_key_len == CHIMERA_KV_HDR_LEN &&
        memcmp(start_key, prefix, CHIMERA_KV_HDR_LEN) == 0) {
        import_hold.armed         = false;
        import_hold.held          = true;
        import_hold.thread        = thread;
        import_hold.start_key     = start_key;
        import_hold.start_key_len = start_key_len;
        import_hold.end_key       = end_key;
        import_hold.end_key_len   = end_key_len;
        import_hold.flags         = flags;
        import_hold.callback      = callback;
        import_hold.complete      = complete;
        import_hold.private_data  = private_data;
        return;
    }
    chimera_vfs_search_keys(thread, start_key, start_key_len, end_key,
                            end_key_len, flags, callback, complete,
                            private_data);
} /* test_counted_search_keys */

/* Referenced from nfs4_callback.c (linked in); unused here. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

/* ------------------------------------------------------------------ *
*  synchronous KV helpers over a private loop                        *
* ------------------------------------------------------------------ */

struct kv_env {
    struct prometheus_metrics *metrics;
    struct chimera_vfs        *vfs;
    struct evpl               *evpl;
    struct chimera_vfs_thread *vfs_thread;
};

struct kv_wait {
    bool     done;
    int      error;
    uint8_t  value[2048];
    uint32_t value_len;
};

/* async_threads > 0 posts each KV request to a delegation thread, so it
 * completes only when the caller's loop next runs. */
static void
kv_env_init_threads(
    struct kv_env *env,
    int            async_threads)
{
    struct chimera_vfs_module_cfg cfg;

    env->metrics = prometheus_metrics_create(NULL, NULL, 0);
    memset(&cfg, 0, sizeof(cfg));
    strncpy(cfg.module_name, "memkv", sizeof(cfg.module_name) - 1);
    env->vfs = chimera_vfs_init(1, async_threads, &cfg, 1, "memkv", 60, 1, 1, 0,
                                env->metrics);
    CHECK(env->vfs != NULL);
    env->evpl       = evpl_create(NULL);
    env->vfs_thread = chimera_vfs_thread_init(env->evpl, env->vfs);
} /* kv_env_init_threads */

static void
kv_env_init(struct kv_env *env)
{
    kv_env_init_threads(env, 0);
} /* kv_env_init */

static void
kv_env_destroy(struct kv_env *env)
{
    chimera_vfs_thread_destroy(env->vfs_thread);
    evpl_destroy(env->evpl);
    chimera_vfs_destroy(env->vfs);
    prometheus_metrics_destroy(env->metrics);
} /* kv_env_destroy */

static void
kv_wait_loop(
    struct kv_env  *env,
    struct kv_wait *w)
{
    while (!w->done) {
        evpl_continue(env->evpl);
    }
} /* kv_wait_loop */

static void
kv_op_done(
    enum chimera_vfs_error error_code,
    void                  *private_data)
{
    struct kv_wait *w = private_data;

    w->error = error_code;
    w->done  = true;
} /* kv_op_done */

static void
kv_get_done(
    enum chimera_vfs_error error_code,
    const void            *value,
    uint32_t               value_len,
    void                  *private_data)
{
    struct kv_wait *w = private_data;

    w->error     = error_code;
    w->value_len = 0;
    if (error_code == CHIMERA_VFS_OK && value && value_len <= sizeof(w->value)) {
        memcpy(w->value, value, value_len);
        w->value_len = value_len;
    }
    w->done = true;
} /* kv_get_done */

static void
kv_put(
    struct kv_env *env,
    const void    *key,
    uint32_t       key_len,
    const void    *value,
    uint32_t       value_len)
{
    struct kv_wait w = { 0 };

    chimera_vfs_put_key(env->vfs_thread, key, key_len, value, value_len,
                        kv_op_done, &w);
    kv_wait_loop(env, &w);
    CHECK(w.error == CHIMERA_VFS_OK);
} /* kv_put */

/* Returns the owning node of `owner`'s 0x0A (fleet-wide, legacy) record, or
 * -1 when there is none. */
static int
kv_fleet_owner(
    struct kv_env *env,
    const char    *owner)
{
    struct nfs_recovery_record r;
    struct kv_wait             w = { 0 };
    uint8_t                    key[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t                   key_len;

    key_len = nfs_kv_client_key(key, owner, strlen(owner));
    chimera_vfs_get_key(env->vfs_thread, key, key_len, kv_get_done, &w);
    kv_wait_loop(env, &w);
    if (w.error != CHIMERA_VFS_OK || w.value_len == 0) {
        return -1;
    }
    CHECK(nfs_recovery_deserialize(w.value, w.value_len, &r, 0) == 0);
    return r.owner_node;
} /* kv_fleet_owner */

/* The boot that wrote `node`'s 0x0B record of `owner`, or 0 when there is
 * none. */
static uint64_t
kv_client_boot(
    struct kv_env *env,
    const char    *owner,
    uint16_t       node)
{
    struct nfs_recovery_record r;
    struct kv_wait             w = { 0 };
    uint8_t                    key[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t                   key_len;

    key_len = nfs_kv_client_node_key(key, owner, strlen(owner), node);
    chimera_vfs_get_key(env->vfs_thread, key, key_len, kv_get_done, &w);
    kv_wait_loop(env, &w);
    if (w.error != CHIMERA_VFS_OK || w.value_len == 0) {
        return 0;
    }
    CHECK(nfs_recovery_deserialize(w.value, w.value_len, &r, 0) == 0);
    CHECK(r.owner_node == node);
    return r.boot_id;
} /* kv_client_boot */

static bool
kv_client_has(
    struct kv_env *env,
    const char    *owner,
    uint16_t       node)
{
    return kv_client_boot(env, owner, node) != 0;
} /* kv_client_has */

static void
kv_client_delete(
    struct kv_env *env,
    const char    *owner,
    uint16_t       node)
{
    struct kv_wait w = { 0 };
    uint8_t        key[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t       key_len;

    key_len = nfs_kv_client_node_key(key, owner, strlen(owner), node);
    chimera_vfs_delete_key(env->vfs_thread, key, key_len, kv_op_done, &w);
    kv_wait_loop(env, &w);
} /* kv_client_delete */

/* Fire-and-forget KV operations have no completion to wait on: run some KV
 * round-trips so that any issued before have landed. */
static void
settle(struct kv_env *env)
{
    for (int i = 0; i < 20; i++) {
        (void) kv_client_has(env, "nobody", 0);
    }
} /* settle */

/* Poll, in KV round-trips, until `node`'s record of `owner` is gone. */
static void
kv_wait_gone(
    struct kv_env *env,
    const char    *owner,
    uint16_t       node)
{
    int i;

    for (i = 0; i < 1000 && kv_client_has(env, owner, node); i++) {
    }
    CHECK(i < 1000);
    settle(env);
} /* kv_wait_gone */

static bool
kv_legacy_exists(
    struct kv_env *env,
    uint16_t       node,
    const char    *owner)
{
    struct kv_wait w = { 0 };
    uint8_t        key[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t       key_len;

    key_len = nfs_kv_recovery_key(key, node, (const uint8_t *) owner,
                                  strlen(owner));
    chimera_vfs_get_key(env->vfs_thread, key, key_len, kv_get_done, &w);
    kv_wait_loop(env, &w);
    return w.error == CHIMERA_VFS_OK && w.value_len > 0;
} /* kv_legacy_exists */

static void
seed_client_boot(
    struct kv_env *env,
    const char    *owner,
    uint16_t       owner_node,
    uint64_t       boot_id)
{
    struct nfs_client c;
    uint8_t           key[CHIMERA_KV_NFS_KEY_MAX];
    uint8_t           value[2048];
    uint32_t          key_len, value_len;

    memset(&c, 0, sizeof(c));
    c.client_id     = 0x100 + owner_node;
    c.verifier      = 0x77;
    c.owner_len     = strlen(owner);
    c.last_touch_ns = 0;
    memcpy(c.owner_string, owner, c.owner_len);

    key_len   = nfs_kv_client_node_key(key, owner, c.owner_len, owner_node);
    value_len = nfs_recovery_serialize(value, sizeof(value), &c, owner_node,
                                       boot_id);
    kv_put(env, key, key_len, value, value_len);
} /* seed_client_boot */

/* An NFR3 record on the fleet-wide 0x0A band, as the previous build wrote. */
static void
seed_fleet(
    struct kv_env *env,
    const char    *owner,
    uint16_t       owner_node)
{
    struct nfs_client c;
    uint8_t           key[CHIMERA_KV_NFS_KEY_MAX];
    uint8_t           value[2048];
    uint32_t          key_len, value_len;

    memset(&c, 0, sizeof(c));
    c.client_id = 0x100 + owner_node;
    c.verifier  = 0x77;
    c.owner_len = strlen(owner);
    memcpy(c.owner_string, owner, c.owner_len);

    key_len   = nfs_kv_client_key(key, owner, c.owner_len);
    value_len = nfs_recovery_serialize(value, sizeof(value), &c, owner_node, 5);
    kv_put(env, key, key_len, value, value_len);
} /* seed_fleet */

/* Written by the boot seed_epoch() reports. */
static void
seed_client(
    struct kv_env *env,
    const char    *owner,
    uint16_t       owner_node)
{
    seed_client_boot(env, owner, owner_node, 5);
} /* seed_client */

/* An NFR3 record whose client last renewed `renew_age_s` seconds ago. */
static void
seed_client_renewed(
    struct kv_env *env,
    const char    *owner,
    uint16_t       owner_node,
    uint64_t       boot_id,
    uint64_t       renew_age_s)
{
    struct timespec ts;
    uint8_t         key[CHIMERA_KV_NFS_KEY_MAX];
    uint8_t         value[256];
    uint32_t        key_len, p = 0;
    uint16_t        owner_len = strlen(owner);
    uint64_t        now;

    clock_gettime(CLOCK_REALTIME, &ts);
    now = (uint64_t) ts.tv_sec * 1000000000ULL + (uint64_t) ts.tv_nsec;

    nfs_kv_put_le32(value, &p, 0x3352464Eu); /* "NFR3" */
    nfs_kv_put_le64(value, &p, boot_id);
    nfs_kv_put_le64(value, &p, 0x77);
    nfs_kv_put_le64(value, &p, 0x100 + owner_node);
    nfs_kv_put_le64(value, &p, now - renew_age_s * 1000000000ULL);
    value[p++] = owner_node & 0xff;
    value[p++] = owner_node >> 8;
    value[p++] = owner_len & 0xff;
    value[p++] = owner_len >> 8;
    memcpy(value + p, owner, owner_len);
    p += owner_len;

    key_len = nfs_kv_client_node_key(key, owner, owner_len, owner_node);
    kv_put(env, key, key_len, value, p);
} /* seed_client_renewed */

/* An NFR2 value under the legacy per-node key, as an older build wrote it. */
static void
seed_legacy(
    struct kv_env *env,
    uint16_t       node,
    const char    *owner)
{
    uint8_t  key[CHIMERA_KV_NFS_KEY_MAX];
    uint8_t  value[256];
    uint32_t key_len, p = 0;
    uint16_t owner_len = strlen(owner);

    nfs_kv_put_le32(value, &p, 0x3252464Eu); /* "NFR2" */
    nfs_kv_put_le64(value, &p, 0x11);
    nfs_kv_put_le64(value, &p, 0x22);
    nfs_kv_put_le64(value, &p, 0x33);
    nfs_kv_put_le64(value, &p, 0);           /* unstamped: never stale */
    value[p++] = owner_len & 0xff;
    value[p++] = owner_len >> 8;
    memcpy(value + p, owner, owner_len);
    p += owner_len;

    key_len = nfs_kv_recovery_key(key, node, (const uint8_t *) owner, owner_len);
    kv_put(env, key, key_len, value, p);
} /* seed_legacy */

/* Write `node`'s epoch record with the given heartbeat. */
static void
seed_epoch_written(
    struct kv_env *env,
    uint16_t       node,
    uint64_t       boot_id,
    uint64_t       written_at)
{
    uint8_t  key[CHIMERA_KV_PREFIX_LEN];
    uint8_t  value[32];
    uint32_t key_len, p = 0;

    nfs_kv_put_le32(value, &p, 0x31504645u); /* "EPF1" */
    nfs_kv_put_le64(value, &p, boot_id);
    nfs_kv_put_le64(value, &p, written_at);
    key_len = nfs_kv_epoch_key(key, node);
    kv_put(env, key, key_len, value, p);
} /* seed_epoch_written */

/* Write `node`'s epoch record with a heartbeat `age_s` seconds old. */
static void
seed_epoch_boot(
    struct kv_env *env,
    uint16_t       node,
    uint64_t       age_s,
    uint64_t       boot_id)
{
    struct timespec ts;
    uint64_t        now;

    clock_gettime(CLOCK_REALTIME, &ts);
    now = (uint64_t) ts.tv_sec * 1000000000ULL + (uint64_t) ts.tv_nsec;
    seed_epoch_written(env, node, boot_id, now - age_s * 1000000000ULL);
} /* seed_epoch_boot */

static void
seed_epoch(
    struct kv_env *env,
    uint16_t       node,
    uint64_t       age_s)
{
    seed_epoch_boot(env, node, age_s, 5);
} /* seed_epoch */

static bool
in_reclaim_set(
    struct nfs_recovery *rec,
    const char          *owner,
    int                 *owner_node)
{
    struct nfs_recovery_record *r;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, owner, strlen(owner), r);
    if (r && owner_node) {
        *owner_node = r->owner_node;
    }
    evpl_mutex_unlock(&rec->lock);
    return r != NULL;
} /* in_reclaim_set */

/* Whether `owner` entered the recovery set within [after, before] on this
 * node's monotonic clock. */
static bool
entered_between(
    struct nfs_recovery *rec,
    const char          *owner,
    uint64_t             after,
    uint64_t             before)
{
    struct nfs_recovery_record *r;
    bool                        ok;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->to_reclaim, owner, strlen(owner), r);
    ok = r && r->entered_ns >= after && r->entered_ns <= before;
    evpl_mutex_unlock(&rec->lock);
    return ok;
} /* entered_between */

/* A node backed by the shared store (memkv is forced persistent), with a
 * lease of `lease_s`. */
static void
node_start_lease(
    struct nfs_recovery *rec,
    struct kv_env       *env,
    uint16_t             node,
    uint32_t             lease_s)
{
    CHECK(nfs_recovery_load(rec, env->vfs, node, lease_s, 180, true) == 0);
    rec->persistence_disabled = false;
    nfs_recovery_cold_start(rec);
    CHECK(!nfs_recovery_loading(rec));
} /* node_start_lease */

/* The 2 s lease keeps the monotonic history that age_watch and advance need
 * short. */
static void
node_start(
    struct nfs_recovery *rec,
    struct kv_env       *env,
    uint16_t             node)
{
    node_start_lease(rec, env, node, 2);
} /* node_start */

/* ------------------------------------------------------------------ *
*  tests                                                             *
* ------------------------------------------------------------------ */

/* Each node reloads exactly its own records out of the shared band, and moves
 * its records on the older 0x0A and 0x01 bands into it.  A client served by
 * two nodes has a record on each. */
static void
test_cold_start_filters_and_migrates(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    int                 owner_node = -1;
    uint64_t            t0, t1;

    kv_env_init(&env);
    seed_client(&env, "own_client", 1);
    seed_client(&env, "peer_client", 2);
    seed_client(&env, "two_nodes", 1);
    seed_client(&env, "two_nodes", 2);
    seed_fleet(&env, "fleet_client", 1);
    seed_fleet(&env, "peer_fleet_client", 2);
    seed_legacy(&env, 1, "legacy_client");
    seed_legacy(&env, 2, "peer_legacy_client");

    t0 = nfs_lease_now_ns();
    node_start(&rec, &env, 1);
    t1 = nfs_lease_now_ns();

    CHECK(in_reclaim_set(&rec, "own_client", &owner_node) && owner_node == 1);
    CHECK(entered_between(&rec, "own_client", t0, t1));
    CHECK(entered_between(&rec, "fleet_client", t0, t1));
    CHECK(entered_between(&rec, "legacy_client", t0, t1));
    CHECK(in_reclaim_set(&rec, "two_nodes", &owner_node) && owner_node == 1);
    CHECK(in_reclaim_set(&rec, "fleet_client", &owner_node) && owner_node == 1);
    CHECK(in_reclaim_set(&rec, "legacy_client", &owner_node) && owner_node == 1);
    CHECK(!in_reclaim_set(&rec, "peer_client", NULL));
    CHECK(!in_reclaim_set(&rec, "peer_fleet_client", NULL));
    CHECK(!in_reclaim_set(&rec, "peer_legacy_client", NULL));
    CHECK(rec.pending_reclaim == 4);
    CHECK(rec.in_grace);

    /* Migrated: this node's 0x0B record exists, the old keys are gone.  The
     * peer's records on every band are not this node's to touch. */
    CHECK(kv_client_has(&env, "fleet_client", 1));
    CHECK(kv_fleet_owner(&env, "fleet_client") == -1);
    CHECK(kv_client_has(&env, "legacy_client", 1));
    CHECK(!kv_legacy_exists(&env, 1, "legacy_client"));
    CHECK(kv_client_has(&env, "two_nodes", 2));
    CHECK(kv_fleet_owner(&env, "peer_fleet_client") == 2);
    CHECK(kv_legacy_exists(&env, 2, "peer_legacy_client"));

    nfs_recovery_free(&rec);

    /* The next boot finds the migrated records on the 0x0B band alone. */
    node_start(&rec, &env, 1);
    CHECK(in_reclaim_set(&rec, "legacy_client", NULL));
    CHECK(in_reclaim_set(&rec, "fleet_client", NULL));
    CHECK(rec.pending_reclaim == 4);
    nfs_recovery_free(&rec);

    kv_env_destroy(&env);
    printf("ok: cold_start_filters_and_migrates\n");
} /* test_cold_start_filters_and_migrates */

/* A node deletes only its own record of a client: another node's record of
 * the same client stays. */
static void
test_forget_only_owned(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init(&env);
    seed_client(&env, "mine", 1);
    seed_client(&env, "mine", 2);
    seed_client(&env, "elsewhere", 2);

    node_start(&rec, &env, 1);
    nfs_recovery_forget(env.vfs_thread, &rec, "elsewhere", 9);
    nfs_recovery_forget(env.vfs_thread, &rec, "mine", 4);

    kv_wait_gone(&env, "mine", 1);
    CHECK(kv_client_has(&env, "mine", 2));
    CHECK(kv_client_has(&env, "elsewhere", 2));
    CHECK(!in_reclaim_set(&rec, "mine", NULL));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: forget_only_owned\n");
} /* test_forget_only_owned */

/* A 0x01 record whose client a peer has since taken over on the 0x0A band
 * (it moved while this node was down or still on an older build) is not
 * carried, and is not owed a reclaim here. */
static void
test_migration_keeps_peer_record(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init(&env);
    seed_legacy(&env, 1, "moved_x");
    seed_fleet(&env, "moved_x", 2);
    seed_legacy(&env, 1, "stays_y");

    node_start(&rec, &env, 1);
    CHECK(!in_reclaim_set(&rec, "moved_x", NULL));
    CHECK(in_reclaim_set(&rec, "stays_y", NULL));
    CHECK(rec.pending_reclaim == 1);
    CHECK(kv_fleet_owner(&env, "moved_x") == 2);
    CHECK(!kv_client_has(&env, "moved_x", 1));
    CHECK(!kv_legacy_exists(&env, 1, "moved_x"));
    CHECK(kv_client_has(&env, "stays_y", 1));
    CHECK(!kv_legacy_exists(&env, 1, "stays_y"));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: migration_keeps_peer_record\n");
} /* test_migration_keeps_peer_record */

/* A courtesy client's record is not refreshed: its stamp would not move, and
 * the rewrite would take the record back from a node the client moved to. */
static void
test_courtesy_not_refreshed(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client   c;
    uint64_t            now = 1000ULL * 1000000000ULL;

    kv_env_init(&env);
    node_start(&rec, &env, 1);

    memset(&c, 0, sizeof(c));
    c.confirmed = 1;
    CHECK(nfs_recovery_persist_due(&rec, &c, now));
    atomic_store(&c.courtesy, 1);
    CHECK(!nfs_recovery_persist_due(&rec, &c, now));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: courtesy_not_refreshed\n");
} /* test_courtesy_not_refreshed */

struct import_wait {
    bool done;
    enum nfs_recovery_failover result;
};

static void
import_done(
    enum nfs_recovery_failover result,
    void                      *arg)
{
    struct import_wait *w = arg;

    w->result = result;
    w->done   = true;
} /* import_done */

/* `record_boot` is the boot that wrote owner's record (0 = unknown); the
 * decision began at `since` (0: before any read of the peer). */
static enum nfs_recovery_failover
import_since(
    struct kv_env       *env,
    struct nfs_recovery *rec,
    uint16_t             peer,
    const char          *owner,
    uint64_t             record_boot,
    uint64_t             since)
{
    struct import_wait w = { 0 };

    nfs_recovery_import_peer(env->vfs_thread, rec, peer, owner, strlen(owner),
                             record_boot, since, import_done, &w);
    while (!w.done) {
        evpl_continue(env->evpl);
    }
    return w.result;
} /* import_since */

static enum nfs_recovery_failover
import_boot(
    struct kv_env       *env,
    struct nfs_recovery *rec,
    uint16_t             peer,
    const char          *owner,
    uint64_t             record_boot)
{
    return import_since(env, rec, peer, owner, record_boot, 0);
} /* import_boot */

static enum nfs_recovery_failover
import(
    struct kv_env       *env,
    struct nfs_recovery *rec,
    uint16_t             peer,
    const char          *owner)
{
    return import_boot(env, rec, peer, owner, 0);
} /* import */

/* Backdate this node's first read of `node`'s current heartbeat by `ns`, as
 * if it had not changed for that long. */
static void
age_watch_by(
    struct nfs_recovery *rec,
    uint16_t             node,
    uint64_t             ns)
{
    struct nfs_recovery_peer_watch *w;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->peer_watch, &node, sizeof(node), w);
    CHECK(w != NULL);
    CHECK(w->since_ns > ns);
    w->since_ns -= ns;
    evpl_mutex_unlock(&rec->lock);
} /* age_watch_by */

/* The same by one lease: the heartbeat is then unchanged for long enough. */
static void
age_watch(
    struct nfs_recovery *rec,
    uint16_t             node)
{
    age_watch_by(rec, node, (uint64_t) rec->lease_time_s * 1000000000ULL);
} /* age_watch */

/* `node` has written a new heartbeat and then stopped: read it once (no
 * client of its is named, so nothing is imported), then age that read. */
static void
heartbeat_stopped(
    struct kv_env       *env,
    struct nfs_recovery *rec,
    uint16_t             node)
{
    CHECK(import(env, rec, node, "nobody") != NFS_RECOVERY_FAILOVER);
    age_watch(rec, node);
} /* heartbeat_stopped */

/* Run the sweeper's owner re-check now, and let its reads land. */
static void
owner_check(
    struct kv_env       *env,
    struct nfs_recovery *rec)
{
    atomic_store(&rec->next_owner_check_ns, 0);
    nfs_recovery_sweep_once(rec, env->vfs_thread);
    for (int i = 0; i < 10; i++) {
        (void) kv_client_has(env, "nobody", 0);
    }
} /* owner_check */

struct lookup_wait {
    bool     done;
    enum nfs_recovery_owner result;
    uint16_t node;
    uint64_t boot_id;
};

static void
lookup_done(
    enum nfs_recovery_owner result,
    uint16_t                node,
    uint64_t                boot_id,
    void                   *arg)
{
    struct lookup_wait *w = arg;

    w->result  = result;
    w->node    = node;
    w->boot_id = boot_id;
    w->done    = true;
} /* lookup_done */

static struct lookup_wait
lookup(
    struct kv_env       *env,
    struct nfs_recovery *rec,
    const char          *owner)
{
    struct lookup_wait w = { 0 };

    nfs_recovery_lookup_owner(env->vfs_thread, rec, owner, strlen(owner),
                              lookup_done, &w);
    while (!w.done) {
        evpl_continue(env->evpl);
    }
    return w;
} /* lookup */

/* A dead peer's clients are imported (once) and opened a window; a live
 * peer's are left alone.  Liveness is judged by this node's clock: the
 * heartbeats' own timestamps (an hour old for nodes 2 and 6) are only
 * compared for change. */
static void
test_import_only_dead_peer(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct lookup_wait  lw;
    int                 owner_node = -1;
    uint64_t            t0, t1;

    kv_env_init(&env);
    seed_client(&env, "dead_a", 2);
    seed_client(&env, "dead_b", 2);
    seed_client(&env, "dead_d", 2);
    seed_client(&env, "live_c", 3);
    seed_client(&env, "unknown_e", 5);
    seed_epoch(&env, 2, 3600);
    seed_epoch(&env, 3, 1);
    seed_epoch(&env, 6, 3600); /* node 6 owns no clients */
    {
        /* node 5's epoch record and one client record do not decode */
        uint8_t  key[CHIMERA_KV_NFS_KEY_MAX];
        uint32_t key_len = nfs_kv_epoch_key(key, 5);

        kv_put(&env, key, key_len, "garbage", 7);
        key_len = nfs_kv_client_node_key(key, "corrupt_f", 9, 5);
        kv_put(&env, key, key_len, "garbage", 7);
    }

    node_start(&rec, &env, 1);
    CHECK(!rec.in_grace);      /* nothing of its own to reclaim */

    /* An unreadable record is an error, not an absent one. */
    lw = lookup(&env, &rec, "dead_a");
    CHECK(lw.result == NFS_RECOVERY_OWNER_FOUND && lw.node == 2);
    CHECK(lw.boot_id == 5);
    CHECK(lookup(&env, &rec, "nobody").result == NFS_RECOVERY_OWNER_ABSENT);
    CHECK(lookup(&env, &rec, "corrupt_f").result == NFS_RECOVERY_OWNER_ERROR);

    /* First read: pending, as a node that has just died looks the same.  Still
     * pending while unchanged; alive once it moves.  Nothing imported, no
     * window. */
    CHECK(import(&env, &rec, 3, "live_c") == NFS_RECOVERY_LIVENESS_PENDING);
    CHECK(import(&env, &rec, 3, "live_c") == NFS_RECOVERY_LIVENESS_PENDING);
    seed_epoch(&env, 3, 0);
    CHECK(import(&env, &rec, 3, "live_c") == NFS_RECOVERY_NOT_FAILOVER);
    CHECK(!in_reclaim_set(&rec, "live_c", NULL));
    CHECK(!rec.in_grace);

    /* An hour-old heartbeat proves nothing on its own (the clocks may differ):
     * node 2 is pending until it has been seen unchanged for one lease. */
    CHECK(import(&env, &rec, 2, "dead_a") == NFS_RECOVERY_LIVENESS_PENDING);
    CHECK(!in_reclaim_set(&rec, "dead_a", NULL));

    /* Unreadable liveness is not proof of death: nothing imported, and the
     * peer is not cached as imported, so a later attempt checks again. */
    CHECK(import(&env, &rec, 5, "unknown_e") == NFS_RECOVERY_STORE_ERROR);
    CHECK(!in_reclaim_set(&rec, "unknown_e", NULL));
    CHECK(!rec.in_grace);
    CHECK(import(&env, &rec, 5, "unknown_e") == NFS_RECOVERY_STORE_ERROR);

    /* A dead peer with nothing to import: the window opened for the scan is
     * closed again once it settles. */
    heartbeat_stopped(&env, &rec, 6);
    CHECK(import(&env, &rec, 6, "nobody") == NFS_RECOVERY_NOT_FAILOVER);
    CHECK(rec.imports_in_flight == 0);
    CHECK(!rec.in_grace);

    /* Dead peer: all of its clients come in, still owned by it. */
    age_watch(&rec, 2);
    t0 = nfs_lease_now_ns();
    CHECK(import(&env, &rec, 2, "dead_a") == NFS_RECOVERY_FAILOVER);
    t1 = nfs_lease_now_ns();
    CHECK(in_reclaim_set(&rec, "dead_a", &owner_node) && owner_node == 2);
    CHECK(in_reclaim_set(&rec, "dead_b", NULL));
    CHECK(entered_between(&rec, "dead_a", t0, t1));
    CHECK(entered_between(&rec, "dead_b", t0, t1));
    CHECK(rec.failover_imported == 3);
    CHECK(rec.pending_reclaim == 3);
    CHECK(rec.in_grace);
    CHECK(nfs_recovery_op_check(&rec, NULL, NFS_RECOVERY_OP_OPEN, false, false) == NFS4ERR_GRACE);

    /* The second client of that peer skips the scan. */
    CHECK(import(&env, &rec, 2, "dead_b") == NFS_RECOVERY_FAILOVER);
    CHECK(rec.failover_imported == 3);

    /* Self is never a failover. */
    CHECK(import(&env, &rec, 1, "dead_a") == NFS_RECOVERY_NOT_FAILOVER);

    /* Once a client has reclaimed it is no longer owed one. */
    {
        struct nfs_client c;

        memset(&c, 0, sizeof(c));
        c.owner_len = 6;
        memcpy(c.owner_string, "dead_a", 6);
        nfs_recovery_reclaim_complete(&rec, NULL, &c);
    }
    CHECK(import(&env, &rec, 2, "dead_a") == NFS_RECOVERY_NOT_FAILOVER);

    /* Once the peer is back, its clients are its own again, imported or not:
     * this node has been reading its heartbeat, so a change proves it alive. */
    seed_epoch(&env, 2, 1);
    CHECK(import(&env, &rec, 2, "dead_d") == NFS_RECOVERY_NOT_FAILOVER);
    CHECK(in_reclaim_set(&rec, "dead_d", NULL));

    /* Closing the window deletes the dead peer's records of the clients it
     * imported, whether they came back (dead_a) or not (dead_d), but only
     * while they name the boot that was imported: node 2 has since written
     * dead_b again. */
    seed_client_boot(&env, "dead_b", 2, 6);
    evpl_mutex_lock(&rec.lock);
    rec.grace_end_ns = 0;
    evpl_mutex_unlock(&rec.lock);
    nfs_recovery_sweep_once(&rec, env.vfs_thread);
    CHECK(!rec.in_grace);
    kv_wait_gone(&env, "dead_d", 2);
    kv_wait_gone(&env, "dead_a", 2);
    CHECK(kv_client_boot(&env, "dead_b", 2) == 6);

    /* The peer restarts, serves a new client, and dies again: its new boot is
     * scanned, not skipped as already imported. */
    seed_client(&env, "dead_g", 2);
    seed_epoch_boot(&env, 2, 3600, 6);
    heartbeat_stopped(&env, &rec, 2);
    CHECK(import(&env, &rec, 2, "dead_g") == NFS_RECOVERY_FAILOVER);
    CHECK(in_reclaim_set(&rec, "dead_g", NULL));
    CHECK(rec.in_grace);

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: import_only_dead_peer\n");
} /* test_import_only_dead_peer */

/* A window opened by importing a dead peer's clients also opens the claim
 * layer's window, so a recall that starts during it is held; closing the
 * window closes both.  The flag is read straight from the claim state: the
 * test needs no exported reader. */
static void
test_import_raises_the_claim_grace_flag(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init(&env);
    seed_client(&env, "dead_a", 2);
    seed_epoch(&env, 2, 3600);
    node_start(&rec, &env, 1);
    CHECK(!atomic_load(&env.vfs->vfs_state->grace_open));

    CHECK(import(&env, &rec, 2, "dead_a") == NFS_RECOVERY_LIVENESS_PENDING);
    CHECK(!atomic_load(&env.vfs->vfs_state->grace_open));
    age_watch(&rec, 2);
    CHECK(import(&env, &rec, 2, "dead_a") == NFS_RECOVERY_FAILOVER);
    CHECK(rec.in_grace);
    CHECK(atomic_load(&env.vfs->vfs_state->grace_open));

    evpl_mutex_lock(&rec.lock);
    rec.grace_end_ns = 0;
    evpl_mutex_unlock(&rec.lock);
    nfs_recovery_sweep_once(&rec, env.vfs_thread);
    CHECK(!rec.in_grace);
    CHECK(!atomic_load(&env.vfs->vfs_state->grace_open));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: import_raises_the_claim_grace_flag\n");
} /* test_import_raises_the_claim_grace_flag */

/* A peer that restarted lost the state its earlier boot held: those clients
 * fail over, while the ones its running boot wrote are still its own.  The
 * earlier boot's client last renewed an hour ago, long before the restart;
 * it is still owed a reclaim, since that boot's last heartbeat is unknown. */
static void
test_restarted_peer(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client   c;
    uint64_t            t0, t1;

    kv_env_init(&env);
    seed_client_renewed(&env, "old_boot_a", 2, 5, 3600);
    seed_client_boot(&env, "new_boot_b", 2, 6);
    seed_client_boot(&env, "new_boot_c", 2, 6);
    seed_epoch_boot(&env, 2, 1, 6); /* node 2 is up again, on boot 6 */
    node_start(&rec, &env, 1);

    CHECK(import_boot(&env, &rec, 2, "new_boot_b", 6) ==
          NFS_RECOVERY_LIVENESS_PENDING);
    CHECK(import_boot(&env, &rec, 2, "old_boot_a", 5) ==
          NFS_RECOVERY_FAILOVER);
    CHECK(in_reclaim_set(&rec, "old_boot_a", NULL));
    CHECK(!in_reclaim_set(&rec, "new_boot_b", NULL));
    CHECK(rec.in_grace);

    /* Boot 6 then dies as well, its last beat left in place: its own clients
     * are still scanned. */
    heartbeat_stopped(&env, &rec, 2);
    CHECK(import_boot(&env, &rec, 2, "new_boot_b", 6) ==
          NFS_RECOVERY_FAILOVER);
    CHECK(in_reclaim_set(&rec, "new_boot_b", NULL));
    CHECK(in_reclaim_set(&rec, "new_boot_c", NULL));

    /* old_boot_a reclaims here, goes back to node 2's next boot, and that
    * boot dies: the newer record is a new obligation, not a duplicate. */
    memset(&c, 0, sizeof(c));
    c.owner_len = 10;
    memcpy(c.owner_string, "old_boot_a", 10);
    nfs_recovery_reclaim_complete(&rec, NULL, &c);
    seed_client_boot(&env, "old_boot_a", 2, 7);
    seed_epoch_boot(&env, 2, 3600, 7);
    heartbeat_stopped(&env, &rec, 2);
    t0 = nfs_lease_now_ns();
    CHECK(import_boot(&env, &rec, 2, "old_boot_a", 7) ==
          NFS_RECOVERY_FAILOVER);
    t1 = nfs_lease_now_ns();
    CHECK(entered_between(&rec, "old_boot_a", t0, t1));

    /* new_boot_b went back to node 2 as well (boot 8 rewrote its record):
     * closing the window purges new_boot_c, never reclaimed and unchanged, but
     * not the record a later boot wrote. */
    seed_client_boot(&env, "new_boot_b", 2, 8);
    evpl_mutex_lock(&rec.lock);
    rec.grace_end_ns = 0;
    evpl_mutex_unlock(&rec.lock);
    nfs_recovery_sweep_once(&rec, env.vfs_thread);
    CHECK(!rec.in_grace);
    kv_wait_gone(&env, "new_boot_c", 2);
    CHECK(kv_client_boot(&env, "new_boot_b", 2) == 8);

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: restarted_peer\n");
} /* test_restarted_peer */

/* The peer took far longer than one lease to restart, then died before its
 * earlier boot's client came back: that client is still owed a reclaim. */
static void
test_slow_restart_then_dead(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init(&env);
    seed_client_renewed(&env, "before_restart", 2, 5, 3600);
    seed_client_boot(&env, "after_restart", 2, 6);
    seed_epoch_boot(&env, 2, 1, 6);
    node_start(&rec, &env, 1);

    heartbeat_stopped(&env, &rec, 2);
    CHECK(import_boot(&env, &rec, 2, "after_restart", 6) ==
          NFS_RECOVERY_FAILOVER);
    CHECK(in_reclaim_set(&rec, "after_restart", NULL));
    CHECK(in_reclaim_set(&rec, "before_restart", NULL));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: slow_restart_then_dead\n");
} /* test_slow_restart_then_dead */

/* A client in the set from the cold start, found again by a dead peer's
 * import with an older record: the record is not replaced, but the client
 * entered again, after that peer stopped. */
static void
test_import_reenters_client(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    int                 owner_node = -1;
    uint64_t            t0, t1;

    kv_env_init(&env);
    seed_client_renewed(&env, "both", 1, 5, 10);
    seed_client_renewed(&env, "both", 2, 5, 3600);
    seed_epoch(&env, 2, 3600);

    t0 = nfs_lease_now_ns();
    node_start(&rec, &env, 1);
    t1 = nfs_lease_now_ns();
    CHECK(entered_between(&rec, "both", t0, t1));

    heartbeat_stopped(&env, &rec, 2);
    t0 = nfs_lease_now_ns();
    CHECK(import(&env, &rec, 2, "both") == NFS_RECOVERY_FAILOVER);
    t1 = nfs_lease_now_ns();
    CHECK(in_reclaim_set(&rec, "both", &owner_node) && owner_node == 1);
    CHECK(entered_between(&rec, "both", t0, t1));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: import_reenters_client\n");
} /* test_import_reenters_client */

/* With several survivors, a dead peer's clients split between them.  One
 * that reclaims on another survivor is owed nothing here: that survivor
 * deletes the dead peer's record of it, the sweeper sees it gone, and the
 * window closes before its deadline. */
static void
test_import_retires_moved_clients(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init(&env);
    seed_client(&env, "split_a", 2);
    seed_client(&env, "split_b", 2);
    seed_epoch(&env, 2, 3600);
    node_start(&rec, &env, 1);

    heartbeat_stopped(&env, &rec, 2);
    CHECK(import(&env, &rec, 2, "split_a") == NFS_RECOVERY_FAILOVER);
    CHECK(rec.pending_reclaim == 2);
    CHECK(rec.in_grace);

    /* Still the dead peer's: owed here. */
    owner_check(&env, &rec);
    CHECK(rec.pending_reclaim == 2);

    /* split_a reclaims on node 3, which deletes node 2's record of it;
     * split_b registers here too, which leaves node 2's record alone. */
    seed_client(&env, "split_a", 3);
    kv_client_delete(&env, "split_a", 2);
    seed_client(&env, "split_b", 1);
    owner_check(&env, &rec);
    CHECK(rec.pending_reclaim == 1);
    CHECK(rec.in_grace);

    /* split_b then reclaims on node 4: nobody is owed a reclaim here. */
    seed_client(&env, "split_b", 4);
    kv_client_delete(&env, "split_b", 2);
    owner_check(&env, &rec);
    CHECK(rec.pending_reclaim == 0);
    CHECK(!rec.in_grace);
    CHECK(kv_client_has(&env, "split_a", 3));
    CHECK(kv_client_has(&env, "split_b", 4));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: import_retires_moved_clients\n");
} /* test_import_retires_moved_clients */

/* ------------------------------------------------------------------ *
*  the check when a client registers (nfs_recovery_check_owner)      *
* ------------------------------------------------------------------ */

static struct nfs_client *
test_client(const char *owner)
{
    struct nfs_client *c = calloc(1, sizeof(*c));

    CHECK(c != NULL);
    c->owner_len = strlen(owner);
    memcpy(c->owner_string, owner, c->owner_len);
    return c;
} /* test_client */

/* Register `owner` here, and let its owner scan run.  The decision is then
 * dated a second earlier: a heartbeat read counts only when it is strictly
 * later than the decision began, and the monotonic clock is coarse enough for
 * the first read to tie with it. */
static void
check_owner(
    struct kv_env       *env,
    struct nfs_recovery *rec,
    const char          *owner)
{
    struct nfs_recovery_pending *d;

    nfs_recovery_check_owner(env->vfs_thread, rec, owner, strlen(owner));
    settle(env);
    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->pending, owner, strlen(owner), d);
    if (d) {
        d->since_ns -= 1000000000ULL;
    }
    evpl_mutex_unlock(&rec->lock);
} /* check_owner */

/* A lease sweep: the peer poll runs if it is due. */
static void
sweep(
    struct kv_env       *env,
    struct nfs_recovery *rec)
{
    nfs_recovery_sweep_once(rec, env->vfs_thread);
    settle(env);
} /* sweep */

/* A lease sweep with the peer poll due now. */
static void
poll_now(
    struct kv_env       *env,
    struct nfs_recovery *rec)
{
    atomic_store(&rec->next_peer_poll_ns, 0);
    sweep(env, rec);
} /* poll_now */

/* Move this node's clock `s` seconds on: every monotonic time it keeps for
 * the decision goes back by that much. */
static void
advance(
    struct nfs_recovery *rec,
    uint64_t             s)
{
    struct nfs_recovery_peer_watch *w, *wtmp;
    struct nfs_recovery_pending    *d, *dtmp;
    uint64_t                        ns = s * 1000000000ULL, next;

    evpl_mutex_lock(&rec->lock);
    HASH_ITER(hh, rec->peer_watch, w, wtmp)
    {
        if (w->checked_ns) {
            CHECK(w->since_ns > ns);
            w->since_ns   -= ns;
            w->checked_ns -= ns;
        }
    }
    HASH_ITER(hh, rec->pending, d, dtmp)
    {
        CHECK(d->since_ns > ns);
        d->since_ns -= ns;
    }
    next = atomic_load(&rec->next_peer_poll_ns);
    atomic_store(&rec->next_peer_poll_ns, next > ns ? next - ns : 0);
    evpl_mutex_unlock(&rec->lock);
} /* advance */

/* How many waiting clients `node`'s watch has; 0 when it has no watch. */
static uint32_t
peer_waiters(
    struct nfs_recovery *rec,
    uint16_t             node)
{
    struct nfs_recovery_peer_watch *w;
    uint32_t                        waiters;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->peer_watch, &node, sizeof(node), w);
    waiters = w ? w->waiters : 0;
    evpl_mutex_unlock(&rec->lock);
    return waiters;
} /* peer_waiters */

/* Whether a poll's import of `node` is in flight. */
static bool
peer_importing(
    struct nfs_recovery *rec,
    uint16_t             node)
{
    struct nfs_recovery_peer_watch *w;
    bool                            importing;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->peer_watch, &node, sizeof(node), w);
    importing = w && w->importing;
    evpl_mutex_unlock(&rec->lock);
    return importing;
} /* peer_importing */

/* Date the start of `owner`'s decision `ns` earlier. */
static void
backdate_pending(
    struct nfs_recovery *rec,
    const char          *owner,
    uint64_t             ns)
{
    struct nfs_recovery_pending *d;

    evpl_mutex_lock(&rec->lock);
    HASH_FIND(hh, rec->pending, owner, strlen(owner), d);
    CHECK(d != NULL);
    CHECK(d->since_ns > ns);
    d->since_ns -= ns;
    evpl_mutex_unlock(&rec->lock);
} /* backdate_pending */

/* No other node's record, or only this node's own: nothing to decide. */
static void
test_check_owner_no_peer_record(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client  *c = test_client("own_only");

    kv_env_init(&env);
    node_start(&rec, &env, 1);
    seed_client(&env, "own_only", 1);

    check_owner(&env, &rec, "brand_new");
    check_owner(&env, &rec, "own_only");
    CHECK(!nfs_recovery_owner_pending(&rec, "brand_new", 9));
    CHECK(!nfs_recovery_owner_pending(&rec, "own_only", 8));
    CHECK(!rec.in_grace);
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, true, false) == NFS4ERR_NO_GRACE);

    free(c);
    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: check_owner_no_peer_record\n");
} /* test_check_owner_no_peer_record */

/* The client also has a record on a live node (a second mount through it):
 * while undecided, only its reclaims wait; once a poll sees the node's
 * heartbeat move, it is decided, and that node's record is left alone. */
static void
test_check_owner_live_peer(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client  *c = test_client("two_mounts");

    kv_env_init(&env);
    seed_client(&env, "two_mounts", 2);
    seed_epoch(&env, 2, 1);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "two_mounts");
    sweep(&env, &rec);
    CHECK(nfs_recovery_owner_pending(&rec, "two_mounts", 10));
    CHECK(peer_waiters(&rec, 2) == 1);
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, true, false) == NFS4ERR_DELAY);
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, false, false) == NFS4_OK);
    CHECK(nfs_recovery_op_check(&rec, NULL, NFS_RECOVERY_OP_IO, false, false) == NFS4_OK);

    /* A registration while it is being decided starts nothing new. */
    check_owner(&env, &rec, "two_mounts");
    CHECK(nfs_recovery_owner_pending(&rec, "two_mounts", 10));
    CHECK(peer_waiters(&rec, 2) == 1);

    /* Node 2 writes its next heartbeat: alive. */
    seed_epoch(&env, 2, 0);
    poll_now(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "two_mounts", 10));
    CHECK(peer_waiters(&rec, 2) == 0);
    CHECK(!in_reclaim_set(&rec, "two_mounts", NULL));
    CHECK(!rec.in_grace);
    CHECK(kv_client_has(&env, "two_mounts", 2));
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, true, false) == NFS4ERR_NO_GRACE);

    free(c);
    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: check_owner_live_peer\n");
} /* test_check_owner_live_peer */

/* The client's node has died: once a poll finds its heartbeat unchanged for
 * one lease, every client of it is imported and the window opens; the client
 * reclaims, and its RECLAIM_COMPLETE deletes the dead node's record of it
 * only. */
static void
test_check_owner_dead_peer(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client  *c = test_client("failed_x");

    kv_env_init(&env);
    seed_client(&env, "failed_x", 2);
    seed_client(&env, "failed_y", 2);
    seed_epoch(&env, 2, 3600);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "failed_x");
    sweep(&env, &rec);
    CHECK(nfs_recovery_owner_pending(&rec, "failed_x", 8));
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, true, false) == NFS4ERR_DELAY);

    /* Unchanged for a second less than a lease: not yet dead. */
    age_watch_by(&rec, 2, (rec.lease_time_s - 1) * 1000000000ULL);
    poll_now(&env, &rec);
    CHECK(nfs_recovery_owner_pending(&rec, "failed_x", 8));
    CHECK(!in_reclaim_set(&rec, "failed_x", NULL));

    age_watch_by(&rec, 2, 1000000000ULL);
    poll_now(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "failed_x", 8));
    CHECK(peer_waiters(&rec, 2) == 0);
    CHECK(in_reclaim_set(&rec, "failed_x", NULL));
    CHECK(in_reclaim_set(&rec, "failed_y", NULL));
    CHECK(rec.in_grace);
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, true, false) == NFS4_OK);
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, false, false) == NFS4ERR_GRACE);

    nfs_recovery_reclaim_complete(&rec, env.vfs_thread, c);
    kv_wait_gone(&env, "failed_x", 2);
    CHECK(kv_client_has(&env, "failed_y", 2));
    CHECK(rec.pending_reclaim == 1);
    CHECK(rec.in_grace);

    free(c);
    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: check_owner_dead_peer\n");
} /* test_check_owner_dead_peer */

/* The record is from an earlier boot of a node that has restarted since: the
 * state it named is gone, so the first poll imports it without waiting a
 * lease. */
static void
test_check_owner_restarted_peer(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init(&env);
    seed_client_boot(&env, "old_boot", 2, 5);
    seed_epoch_boot(&env, 2, 1, 6);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "old_boot");
    CHECK(nfs_recovery_owner_pending(&rec, "old_boot", 8));
    sweep(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "old_boot", 8));
    CHECK(peer_waiters(&rec, 2) == 0);
    CHECK(in_reclaim_set(&rec, "old_boot", NULL));
    CHECK(rec.in_grace);

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: check_owner_restarted_peer\n");
} /* test_check_owner_restarted_peer */

/* A client that sends RECLAIM_COMPLETE before its failover is decided has
 * reclaimed nothing it would be owed: once its record is imported it is
 * settled at once, and the window does not wait for it. */
static void
test_check_owner_rc_while_pending(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client  *c = test_client("quick_rc");

    kv_env_init(&env);
    seed_client(&env, "quick_rc", 2);
    seed_epoch(&env, 2, 3600);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "quick_rc");
    sweep(&env, &rec);
    CHECK(nfs_recovery_owner_pending(&rec, "quick_rc", 8));
    nfs_recovery_reclaim_complete(&rec, env.vfs_thread, c);

    age_watch(&rec, 2);
    poll_now(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "quick_rc", 8));
    CHECK(rec.pending_reclaim == 0);
    CHECK(!rec.in_grace);
    kv_wait_gone(&env, "quick_rc", 2);

    free(c);
    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: check_owner_rc_while_pending\n");
} /* test_check_owner_rc_while_pending */

/* A peer whose liveness cannot be read is not treated as dead; after two
 * leases undecided, the client is served as not failed over. */
static void
test_check_owner_gives_up(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client  *c = test_client("unreadable");
    uint8_t             key[CHIMERA_KV_PREFIX_LEN];
    uint32_t            key_len;

    kv_env_init(&env);
    seed_client(&env, "unreadable", 2);
    key_len = nfs_kv_epoch_key(key, 2);
    kv_put(&env, key, key_len, "garbage", 7);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "unreadable");
    sweep(&env, &rec);
    poll_now(&env, &rec);
    CHECK(nfs_recovery_owner_pending(&rec, "unreadable", 10));
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, true, false) == NFS4ERR_DELAY);

    /* A second short of two leases (check_owner already dated it a second
     * earlier): still waiting. */
    backdate_pending(&rec, "unreadable",
                     (2ULL * rec.lease_time_s - 2) * 1000000000ULL);
    poll_now(&env, &rec);
    CHECK(nfs_recovery_owner_pending(&rec, "unreadable", 10));

    backdate_pending(&rec, "unreadable", 1000000000ULL);
    poll_now(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "unreadable", 10));
    CHECK(peer_waiters(&rec, 2) == 0);
    CHECK(!in_reclaim_set(&rec, "unreadable", NULL));
    CHECK(!rec.in_grace);
    CHECK(kv_client_has(&env, "unreadable", 2));

    free(c);
    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: check_owner_gives_up\n");
} /* test_check_owner_gives_up */

/* A dead peer's client still on the 0x0A band (the peer never restarted on a
 * build that moves it) is imported too, and its RECLAIM_COMPLETE deletes that
 * 0x0A record. */
static void
test_check_owner_legacy_record(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client  *c = test_client("old_build");

    kv_env_init(&env);
    seed_fleet(&env, "old_build", 2);
    seed_epoch(&env, 2, 3600);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "old_build");
    sweep(&env, &rec);
    age_watch(&rec, 2);
    poll_now(&env, &rec);
    CHECK(in_reclaim_set(&rec, "old_build", NULL));
    CHECK(rec.in_grace);

    nfs_recovery_reclaim_complete(&rec, env.vfs_thread, c);
    settle(&env);
    CHECK(kv_fleet_owner(&env, "old_build") == -1);
    CHECK(!rec.in_grace);

    free(c);
    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: check_owner_legacy_record\n");
} /* test_check_owner_legacy_record */

/* The read a heartbeat change is measured from is shared by every client
 * waiting on the peer, so one made before a client began waiting cannot prove
 * the peer alive for it: the peer may have written its final beat in
 * between. */
static void
test_first_read_cannot_prove_alive(void)
{
    struct kv_env                   env;
    struct nfs_recovery             rec;
    struct nfs_recovery_peer_watch *w;
    uint16_t                        peer = 2;
    uint64_t                        since_b, last_beat;

    kv_env_init(&env);
    seed_client(&env, "client_a", 2);
    seed_client(&env, "client_b", 2);
    seed_epoch(&env, 2, 1);
    node_start(&rec, &env, 1);

    /* client_a waits on node 2, and a poll reads it while it is alive. */
    check_owner(&env, &rec, "client_a");
    sweep(&env, &rec);
    CHECK(nfs_recovery_owner_pending(&rec, "client_a", 8));

    /* Node 2 writes one more beat and crashes; client_b begins waiting.  The
     * next poll proves node 2 alive for client_a only. */
    seed_epoch(&env, 2, 0);
    nfs_recovery_check_owner(env.vfs_thread, &rec, "client_b", 8);
    settle(&env);
    poll_now(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "client_a", 8));
    CHECK(nfs_recovery_owner_pending(&rec, "client_b", 8));
    CHECK(peer_waiters(&rec, 2) == 1);
    CHECK(!in_reclaim_set(&rec, "client_b", NULL));

    /* A read that completes out of order (here a session rebuild's) does not
     * rewind the watch. */
    HASH_FIND(hh, rec.peer_watch, &peer, sizeof(peer), w);
    CHECK(w != NULL);
    last_beat = w->written_at;
    since_b   = nfs_lease_now_ns();
    seed_epoch(&env, 2, 5);
    CHECK(import_since(&env, &rec, 2, "client_b", 5, since_b) ==
          NFS_RECOVERY_LIVENESS_PENDING);
    CHECK(w->written_at == last_beat);
    seed_epoch_written(&env, 2, 5, last_beat);

    /* The final beat then stays unchanged for one lease. */
    age_watch(&rec, 2);
    poll_now(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "client_b", 8));
    CHECK(in_reclaim_set(&rec, "client_b", NULL));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: first_read_cannot_prove_alive\n");
} /* test_first_read_cannot_prove_alive */

/* A registration whose owner scan cannot read the client's records waits on
 * no peer; the next poll scans again. */
static void
test_check_owner_rescan_after_error(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    uint8_t             key[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t            key_len;

    kv_env_init(&env);
    key_len = nfs_kv_client_node_key(key, "rescanned", 9, 2);
    kv_put(&env, key, key_len, "garbage", 7);
    seed_epoch(&env, 2, 1);
    node_start(&rec, &env, 1);

    owner_searches = 0;
    check_owner(&env, &rec, "rescanned");
    CHECK(owner_searches == 1);
    CHECK(nfs_recovery_owner_pending(&rec, "rescanned", 9));
    CHECK(peer_waiters(&rec, 2) == 0);

    /* Still unreadable: scanned again, still waiting on nobody. */
    poll_now(&env, &rec);
    CHECK(owner_searches == 2);
    CHECK(peer_waiters(&rec, 2) == 0);

    /* Readable now: the client waits on node 2, and the scan is not
     * repeated. */
    seed_client(&env, "rescanned", 2);
    poll_now(&env, &rec);
    CHECK(owner_searches == 3);
    CHECK(peer_waiters(&rec, 2) == 1);
    poll_now(&env, &rec);
    CHECK(owner_searches == 3);
    CHECK(nfs_recovery_owner_pending(&rec, "rescanned", 9));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: check_owner_rescan_after_error\n");
} /* test_check_owner_rescan_after_error */

/* However many clients wait on a peer, a poll reads its epoch once, and each
 * client's records were searched once, at its registration. */
static void
test_poll_one_get_per_peer(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    char                owner[32];
    int                 i;

    kv_env_init(&env);
    for (i = 0; i < 50; i++) {
        snprintf(owner, sizeof(owner), "many_%02d", i);
        seed_client(&env, owner, 1);
    }
    seed_epoch(&env, 1, 1);
    node_start(&rec, &env, 2);

    owner_searches = 0;
    epoch_gets[1]  = 0;
    for (i = 0; i < 50; i++) {
        snprintf(owner, sizeof(owner), "many_%02d", i);
        check_owner(&env, &rec, owner);
        CHECK(nfs_recovery_owner_pending(&rec, owner, strlen(owner)));
    }
    CHECK(owner_searches == 50);
    CHECK(epoch_gets[1] == 0);
    CHECK(peer_waiters(&rec, 1) == 50);

    /* The first sweep polls at once; the next ones wait for the interval. */
    sweep(&env, &rec);
    CHECK(epoch_gets[1] == 1);
    sweep(&env, &rec);
    sweep(&env, &rec);
    CHECK(epoch_gets[1] == 1);
    poll_now(&env, &rec);
    CHECK(epoch_gets[1] == 2);
    CHECK(owner_searches == 50);
    CHECK(peer_waiters(&rec, 1) == 50);

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: poll_one_get_per_peer\n");
} /* test_poll_one_get_per_peer */

/* A peer whose heartbeat stops is decided dead one lease after this node first
 * read it, give or take one poll interval: sweeping once a second from the
 * client's registration, its clients are imported after at least one lease and
 * before one lease, one poll and one sweep.  The lease spans more than two
 * polls (at 0, 5, 10 and 15 s), so a bound shorter or longer than one lease
 * lands on another poll. */
static void
test_poll_dead_after_one_lease(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    uint64_t            t;

    kv_env_init(&env);
    seed_client(&env, "slow_dead", 1);
    seed_client(&env, "slow_dead_other", 1);
    seed_epoch(&env, 1, 1);
    node_start_lease(&rec, &env, 2, 12);

    check_owner(&env, &rec, "slow_dead");
    for (t = 0; t < 40; t++) {
        sweep(&env, &rec);
        if (in_reclaim_set(&rec, "slow_dead", NULL)) {
            break;
        }
        CHECK(nfs_recovery_owner_pending(&rec, "slow_dead", 9));
        advance(&rec, 1);
    }
    CHECK(t >= 12);
    CHECK(t < 12 + NFS_RECOVERY_PEER_POLL_S + 1);
    CHECK(in_reclaim_set(&rec, "slow_dead_other", NULL));
    CHECK(!nfs_recovery_owner_pending(&rec, "slow_dead", 9));
    CHECK(peer_waiters(&rec, 1) == 0);
    CHECK(rec.in_grace);

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: poll_dead_after_one_lease\n");
} /* test_poll_dead_after_one_lease */

/* One read that finds the peer's heartbeat moved settles every client waiting
 * on it as not failed over, and the peer is not read again. */
static void
test_poll_alive_settles_all_waiters(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    char                owner[32];
    int                 i;

    kv_env_init(&env);
    for (i = 0; i < 10; i++) {
        snprintf(owner, sizeof(owner), "alive_%02d", i);
        seed_client(&env, owner, 1);
    }
    seed_epoch(&env, 1, 1);
    node_start(&rec, &env, 2);

    for (i = 0; i < 10; i++) {
        snprintf(owner, sizeof(owner), "alive_%02d", i);
        check_owner(&env, &rec, owner);
    }
    sweep(&env, &rec);
    CHECK(peer_waiters(&rec, 1) == 10);

    seed_epoch(&env, 1, 0);
    poll_now(&env, &rec);
    for (i = 0; i < 10; i++) {
        snprintf(owner, sizeof(owner), "alive_%02d", i);
        CHECK(!nfs_recovery_owner_pending(&rec, owner, strlen(owner)));
        CHECK(!in_reclaim_set(&rec, owner, NULL));
        CHECK(kv_client_has(&env, owner, 1));
    }
    CHECK(peer_waiters(&rec, 1) == 0);
    CHECK(rec.failover_imported == 0);
    CHECK(!rec.in_grace);

    epoch_gets[1] = 0;
    poll_now(&env, &rec);
    CHECK(epoch_gets[1] == 0);

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: poll_alive_settles_all_waiters\n");
} /* test_poll_alive_settles_all_waiters */

/* With a lease shorter than the poll interval, a live peer is still proven
 * alive: its heartbeat changed against a read made after the client began
 * waiting, however long before this read that was. */
static void
test_poll_alive_short_lease(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init(&env);
    seed_client(&env, "short_lease", 1);
    seed_epoch(&env, 1, 1);
    node_start_lease(&rec, &env, 2, 4);

    check_owner(&env, &rec, "short_lease");
    sweep(&env, &rec);
    CHECK(nfs_recovery_owner_pending(&rec, "short_lease", 11));

    seed_epoch(&env, 1, 0);
    advance(&rec, NFS_RECOVERY_PEER_POLL_S);
    sweep(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "short_lease", 11));
    CHECK(!in_reclaim_set(&rec, "short_lease", NULL));
    CHECK(peer_waiters(&rec, 1) == 0);
    CHECK(!rec.in_grace);

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: poll_alive_short_lease\n");
} /* test_poll_alive_short_lease */

/* A client with records on two nodes waits until both are decided: node 2
 * proven alive settles one wait, and the client stays pending until node 3 is
 * found dead. */
static void
test_poll_two_peers(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    struct nfs_client  *c = test_client("two_peers");

    kv_env_init(&env);
    seed_client(&env, "two_peers", 2);
    seed_client(&env, "two_peers", 3);
    seed_epoch(&env, 2, 1);
    seed_epoch(&env, 3, 1);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "two_peers");
    sweep(&env, &rec);
    CHECK(peer_waiters(&rec, 2) == 1);
    CHECK(peer_waiters(&rec, 3) == 1);

    seed_epoch(&env, 2, 0);
    poll_now(&env, &rec);
    CHECK(peer_waiters(&rec, 2) == 0);
    CHECK(peer_waiters(&rec, 3) == 1);
    CHECK(nfs_recovery_owner_pending(&rec, "two_peers", 9));
    CHECK(nfs_recovery_op_check(&rec, c, NFS_RECOVERY_OP_OPEN, true, false) == NFS4ERR_DELAY);

    age_watch(&rec, 3);
    poll_now(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "two_peers", 9));
    CHECK(peer_waiters(&rec, 3) == 0);
    CHECK(in_reclaim_set(&rec, "two_peers", NULL));
    CHECK(rec.in_grace);

    free(c);
    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: poll_two_peers\n");
} /* test_poll_two_peers */

/* While a poll's import of a dead peer is in flight, a poll does not read the
 * peer again, and the import's completion also settles a client that began
 * waiting on the peer meanwhile.  KV requests complete in order (one
 * delegation thread) and only when the loop runs, but one pass of the loop may
 * complete several: the import's last search is held back until joins_late
 * waits, or both could happen in one pass and the wait below never end. */
static void
test_poll_during_import(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;
    uint32_t            gets;
    int                 i;

    kv_env_init_threads(&env, 1);
    seed_client(&env, "first_in", 2);
    seed_client(&env, "joins_late", 2);
    seed_epoch(&env, 2, 1);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "first_in");
    sweep(&env, &rec);
    age_watch(&rec, 2);

    /* The poll's read is queued, then joins_late's owner scan behind it: the
     * read decides the import before joins_late waits on the peer. */
    import_hold_arm();
    atomic_store(&rec.next_peer_poll_ns, 0);
    nfs_recovery_sweep_once(&rec, env.vfs_thread);
    nfs_recovery_check_owner(env.vfs_thread, &rec, "joins_late", 10);
    for (i = 0; i < 100000 && !peer_importing(&rec, 2); i++) {
        evpl_continue(env.evpl);
    }
    CHECK(peer_importing(&rec, 2));

    gets = epoch_gets[2];
    atomic_store(&rec.next_peer_poll_ns, 0);
    nfs_recovery_sweep_once(&rec, env.vfs_thread);
    CHECK(epoch_gets[2] == gets);

    /* joins_late begins waiting while the import is still in flight. */
    for (i = 0; i < 100000 && peer_waiters(&rec, 2) < 2; i++) {
        evpl_continue(env.evpl);
    }
    CHECK(peer_waiters(&rec, 2) == 2);
    CHECK(peer_importing(&rec, 2));

    import_hold_release();
    settle(&env);
    CHECK(!peer_importing(&rec, 2));
    CHECK(!nfs_recovery_owner_pending(&rec, "first_in", 8));
    CHECK(!nfs_recovery_owner_pending(&rec, "joins_late", 10));
    CHECK(peer_waiters(&rec, 2) == 0);
    CHECK(in_reclaim_set(&rec, "first_in", NULL));
    CHECK(in_reclaim_set(&rec, "joins_late", NULL));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: poll_during_import\n");
} /* test_poll_during_import */

/* A restarted peer's import of its earlier boots settles the clients whose
 * records those boots wrote; a client whose record its running boot wrote
 * goes on waiting until the peer is decided alive or dead. */
static void
test_poll_restarted_mixed(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init(&env);
    seed_client_boot(&env, "earlier_boot", 2, 5);
    seed_client_boot(&env, "current_boot", 2, 6);
    seed_epoch_boot(&env, 2, 1, 6);
    node_start(&rec, &env, 1);

    check_owner(&env, &rec, "earlier_boot");
    check_owner(&env, &rec, "current_boot");
    CHECK(peer_waiters(&rec, 2) == 2);
    sweep(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "earlier_boot", 12));
    CHECK(in_reclaim_set(&rec, "earlier_boot", NULL));
    CHECK(nfs_recovery_owner_pending(&rec, "current_boot", 12));
    CHECK(!in_reclaim_set(&rec, "current_boot", NULL));
    CHECK(peer_waiters(&rec, 2) == 1);

    seed_epoch_boot(&env, 2, 0, 6);
    poll_now(&env, &rec);
    CHECK(!nfs_recovery_owner_pending(&rec, "current_boot", 12));
    CHECK(!in_reclaim_set(&rec, "current_boot", NULL));
    CHECK(peer_waiters(&rec, 2) == 0);

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: poll_restarted_mixed\n");
} /* test_poll_restarted_mixed */

/* A client given up on while its owner scan is still in flight: the scan's
 * late result is ignored, and nothing waits on the peer it names. */
static void
test_give_up_during_scan(void)
{
    struct kv_env       env;
    struct nfs_recovery rec;

    kv_env_init_threads(&env, 1);
    seed_client(&env, "slow_scan", 2);
    seed_epoch(&env, 2, 1);
    node_start(&rec, &env, 1);

    nfs_recovery_check_owner(env.vfs_thread, &rec, "slow_scan", 9);
    CHECK(nfs_recovery_owner_pending(&rec, "slow_scan", 9));
    backdate_pending(&rec, "slow_scan", 2ULL * rec.lease_time_s * 1000000000ULL);
    atomic_store(&rec.next_peer_poll_ns, 0);
    nfs_recovery_sweep_once(&rec, env.vfs_thread);
    CHECK(!nfs_recovery_owner_pending(&rec, "slow_scan", 9));

    settle(&env);
    CHECK(!nfs_recovery_owner_pending(&rec, "slow_scan", 9));
    CHECK(peer_waiters(&rec, 2) == 0);
    CHECK(!in_reclaim_set(&rec, "slow_scan", NULL));

    nfs_recovery_free(&rec);
    kv_env_destroy(&env);
    printf("ok: give_up_during_scan\n");
} /* test_give_up_during_scan */

struct rc_wait {
    bool done;
    bool ok;
};

static void
rc_done(
    bool  ok,
    void *arg)
{
    struct rc_wait *w = arg;

    w->ok   = ok;
    w->done = true;
} /* rc_done */

static bool
persist_rc(
    struct kv_env       *env,
    struct nfs4_session *session)
{
    struct rc_wait w = { 0 };

    nfs4_drc_persist_reclaim_complete(env->vfs_thread, session, rc_done, &w);
    while (!w.done) {
        evpl_continue(env->evpl);
    }
    return w.ok;
} /* persist_rc */

/* The RECLAIM_COMPLETE bit is written to the session record; no record (or a
 * corrupt one) leaves nothing to mark. */
static void
test_reclaim_complete_persisted(void)
{
    struct kv_env                  env;
    struct nfs4_drc_session_record srec, out;
    struct kv_wait                 w = { 0 };
    struct nfs4_session           *session;
    uint8_t                        key[CHIMERA_KV_SESSION_KEY_LEN];
    uint8_t                        val[512];
    uint32_t                       key_len, val_len;

    kv_env_init(&env);
    session = calloc(1, sizeof(*session));
    CHECK(session);
    atomic_init(&session->state, NFS4_SESSION_ACTIVE);
    atomic_init(&session->refcount, 1);
    memset(session->nfs4_session_id, 0x3C, NFS4_SESSIONID_SIZE);
    memset(&srec, 0, sizeof(srec));
    srec.clientid  = 42;
    srec.owner_len = 5;
    memcpy(srec.owner, "owner", 5);
    key_len = nfs_kv_session_key(key, session->nfs4_session_id);
    val_len = nfs4_drc_session_serialize(val, sizeof(val), &srec);
    kv_put(&env, key, key_len, val, val_len);

    CHECK(persist_rc(&env, session));
    chimera_vfs_get_key(env.vfs_thread, key, key_len, kv_get_done, &w);
    kv_wait_loop(&env, &w);
    CHECK(nfs4_drc_session_deserialize(w.value, w.value_len, &out) == 0);
    CHECK(out.flags & NFS4_DRC_SESSION_RECLAIM_COMPLETE);
    CHECK(out.clientid == 42);

    /* Already set, absent, or corrupt: nothing to write, still ok. */
    CHECK(persist_rc(&env, session));
    memset(session->nfs4_session_id, 0x3D, NFS4_SESSIONID_SIZE);
    CHECK(persist_rc(&env, session));
    key_len = nfs_kv_session_key(key, session->nfs4_session_id);
    kv_put(&env, key, key_len, "garbage", 7);
    CHECK(persist_rc(&env, session));

    /* Destroyed while the bit was being written: the record is not left. */
    memset(session->nfs4_session_id, 0x3E, NFS4_SESSIONID_SIZE);
    key_len = nfs_kv_session_key(key, session->nfs4_session_id);
    kv_put(&env, key, key_len, val, val_len);
    nfs4_session_retire(session);
    CHECK(persist_rc(&env, session));
    memset(&w, 0, sizeof(w));
    chimera_vfs_get_key(env.vfs_thread, key, key_len, kv_get_done, &w);
    kv_wait_loop(&env, &w);
    CHECK(w.error == CHIMERA_VFS_ENOENT || w.value_len == 0);

    /* Every write took and returned its own reference. */
    CHECK(atomic_load(&session->refcount) == 1);
    free(session);
    kv_env_destroy(&env);
    printf("ok: reclaim_complete_persisted\n");
} /* test_reclaim_complete_persisted */

#ifndef _WIN32
/* The handler under test reads its connection's session through
 * evpl_rpc2_conn_get_private_data, which these tests stand in for by defining
 * it here.  A DLL import cannot be redefined, so they are not built where
 * libevpl is a DLL. */

/* ------------------------------------------------------------------ *
*  destroying a session whose hydrate is in flight                   *
* ------------------------------------------------------------------ */

/* The connection DESTROY_SESSION arrives on is associated with one session,
 * which the handler finds through the connection's association registry in its
 * private data.  There is no RPC transport here, so the registry is answered
 * from this pointer. */
static struct nfs4_session *bound_session;
/* A second session the connection is associated with (compared by address,
 * never dereferenced), for the handler's own target: destroying a session
 * needs the connection associated with that very session. */
static struct nfs4_session *bound_target;
static nfsstat4             compound_status;

void *
evpl_rpc2_conn_get_private_data(struct evpl_rpc2_conn *conn)
{
    static struct nfs4_conn_assocs ca;
    static struct nfs4_assoc       assoc, assoc_target;

    (void) conn;

    if (!bound_session) {
        return NULL;
    }

    nfs4_conn_assocs_init(&ca);
    assoc.session = bound_session;
    ca.head       = &assoc;
    ca.count      = 1;
    if (bound_target) {
        assoc_target.session   = bound_target;
        assoc.conn_next        = &assoc_target;
        assoc_target.conn_prev = &assoc;
        ca.count               = 2;
    } else {
        assoc.conn_next = NULL;
    }
    return &ca;
} /* evpl_rpc2_conn_get_private_data */

/* The handler's reply path; the status is all the tests look at. */
void
chimera_nfs4_compound_process(
    struct nfs_request *req,
    nfsstat4            status)
{
    (void) req;
    compound_status = status;
} /* chimera_nfs4_compound_process */

struct hydrate_fix {
    struct kv_env                     env;
    struct chimera_server_nfs_shared *shared;
    struct chimera_server_nfs_thread *thread;
    uint8_t                           target[NFS4_SESSIONID_SIZE];
    uint8_t                           peer[NFS4_SESSIONID_SIZE];
    uint8_t                           skey[CHIMERA_KV_SESSION_KEY_LEN];
    uint8_t                           rkey[CHIMERA_KV_REPLY_KEY_LEN];
};

static bool
kv_has(
    struct kv_env *env,
    const void    *key,
    uint32_t       key_len)
{
    struct kv_wait w = { 0 };

    chimera_vfs_get_key(env->vfs_thread, key, key_len, kv_get_done, &w);
    kv_wait_loop(env, &w);
    return w.error == CHIMERA_VFS_OK && w.value_len > 0;
} /* kv_has */

/* Fire-and-forget deletes have no completion: poll until the key is gone. */
static bool
kv_gone_eventually(
    struct kv_env *env,
    const void    *key,
    uint32_t       key_len)
{
    int i;

    for (i = 0; i < 1000; i++) {
        if (!kv_has(env, key, key_len)) {
            return true;
        }
    }
    return false;
} /* kv_gone_eventually */

/* Persist two sessions of one client, as an earlier instance of the server
 * would have left them, and a cached reply for the first; then start this
 * instance with an empty session table. */
static void
hydrate_fix_init(struct hydrate_fix *f)
{
    struct nfs4_client_table       old;
    struct nfs4_session           *s1, *s2;
    struct nfs4_drc_session_record srec;
    struct nfs4_client            *c;
    static const uint8_t           owner[] = "co_owner_destroy_hydrate";
    uint8_t                        buf[4096];
    uint32_t                       len;
    uint64_t                       clientid;

    memset(f, 0, sizeof(*f));
    kv_env_init_threads(&f->env, 1);

    nfs4_client_table_init(&old);
    /* A type 1, version 0 client ID: node 1, generation 1, sequence 1. */
    clientid = nfs4_client_register(&old, (1ULL << 60) | (1ULL << 48) |
                                    (1ULL << 24) | 1ULL,
                                    owner, (int) sizeof(owner) - 1,
                                    0x7777ULL, 41, NULL, NULL);
    evpl_mutex_lock(&old.nfs4_ct_lock);
    HASH_FIND(nfs4_client_hh_by_id, old.nfs4_ct_clients_by_id,
              &clientid, sizeof(clientid), c);
    CHECK(c != NULL);
    c->nfs4_client_confirmed = 1;
    evpl_mutex_unlock(&old.nfs4_ct_lock);

    s1 = nfs4_create_session(&old, clientid, 0, 8, 4096, NULL, NULL, NULL,
                             true);
    s2 = nfs4_create_session(&old, clientid, 0, 8, 4096, NULL, NULL, NULL,
                             true);
    CHECK(s1 && s2);
    memcpy(f->target, s1->nfs4_session_id, NFS4_SESSIONID_SIZE);
    memcpy(f->peer, s2->nfs4_session_id, NFS4_SESSIONID_SIZE);

    memset(&srec, 0, sizeof(srec));
    srec.clientid              = clientid;
    srec.verifier              = 0x7777ULL;
    srec.princ_flavor          = 1;
    srec.replay_max_slots      = s1->replay_max_slots;
    srec.replay_maxresp_cached = s1->replay_maxresp_cached;
    srec.owner_len             = sizeof(owner) - 1;
    memcpy(srec.owner, owner, srec.owner_len);

    len = nfs4_drc_session_serialize(buf, sizeof(buf), &srec);
    CHECK(len > 0);
    {
        uint8_t  k[CHIMERA_KV_SESSION_KEY_LEN];
        uint32_t kl = nfs_kv_session_key(k, f->peer);

        kv_put(&f->env, k, kl, buf, len);
        kl = nfs_kv_session_key(f->skey, f->target);
        kv_put(&f->env, f->skey, kl, buf, len);
    }
    len = nfs4_drc_reply_serialize(buf, sizeof(buf), 5, "CACHED-REPLY", 12);
    CHECK(len > 0);
    kv_put(&f->env, f->rkey,
           nfs_kv_reply_key(f->rkey, f->target, 1, 5), buf, len);

    nfs4_session_put_for(s1, NFS4_REF_CALLER);
    nfs4_session_put_for(s2, NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&old, NULL, NULL);
    nfs4_client_table_free(&old);

    /* --- this instance --- */
    f->shared = calloc(1, sizeof(*f->shared));
    f->thread = calloc(1, sizeof(*f->thread));
    CHECK(f->shared && f->thread);
    f->thread->shared         = f->shared;
    f->thread->evpl           = f->env.evpl;
    f->thread->vfs_thread     = f->env.vfs_thread;
    f->shared->nfs4_max_slots = NFS4_MAX_REPLY_CACHE_SLOTS;
    nfs4_client_table_init(&f->shared->nfs4_shared_clients);
    nfs4_drc_hydra_init(f->shared);
    node_start(&f->shared->nfs4_recovery, &f->env, 1);
} /* hydrate_fix_init */

static void
hydrate_fix_destroy(struct hydrate_fix *f)
{
    if (bound_session) {
        nfs4_session_put_for(bound_session, NFS4_REF_CALLER);
        bound_session = NULL;
    }
    nfs4_client_table_destroy_unified(&f->shared->nfs4_shared_clients, NULL,
                                      NULL);
    nfs4_client_table_free(&f->shared->nfs4_shared_clients);
    nfs4_drc_hydra_destroy(f->shared);
    nfs_recovery_free(&f->shared->nfs4_recovery);
    free(f->thread);
    free(f->shared);
    kv_env_destroy(&f->env);
} /* hydrate_fix_destroy */

/* Run the loop until no hydrate is in flight. */
static void
hydrate_settle(struct hydrate_fix *f)
{
    int i;

    for (i = 0; i < 100000 &&
         atomic_load(&f->shared->nfs4_drc_hydrating) != 0; i++) {
        evpl_continue(f->env.evpl);
    }
    CHECK(atomic_load(&f->shared->nfs4_drc_hydrating) == 0);
} /* hydrate_settle */

/* What a SEQUENCE for the session would be answered. */
static nfsstat4
sequence_probe(
    struct hydrate_fix *f,
    const uint8_t      *sessionid)
{
    struct nfs4_session *session;
    nfsstat4             status;

    session = nfs4_session_lookup(&f->shared->nfs4_shared_clients, sessionid);
    if (!session) {
        return nfs4_drc_session_hydrate(f->thread, sessionid) ==
               NFS4_DRC_HYDRATE_ABSENT ? NFS4ERR_BADSESSION : NFS4ERR_DELAY;
    }
    status = nfs4_session_admit(NULL, session);
    if (status == NFS4_OK) {
        nfs4_session_unadmit(NULL, session);
    }
    nfs4_session_put_for(session, NFS4_REF_CALLER);
    return status;
} /* sequence_probe */

/* Bring the peer session in, and bind the connection to it. */
static void
hydrate_peer(struct hydrate_fix *f)
{
    CHECK(nfs4_drc_session_hydrate(f->thread, f->peer) ==
          NFS4_DRC_HYDRATE_INFLIGHT);
    hydrate_settle(f);
    bound_session = nfs4_session_lookup(&f->shared->nfs4_shared_clients,
                                        f->peer);
    CHECK(bound_session != NULL);
    CHECK(!nfs4_session_is_hydrating(bound_session));
} /* hydrate_peer */

/* DESTROY_SESSION for `sessionid`, through the real handler, over the
 * connection bound to the peer session. */
static nfsstat4
destroy_session_op(
    struct hydrate_fix *f,
    const uint8_t      *sessionid)
{
    struct nfs_request   *req   = calloc(1, sizeof(*req));
    struct nfs_argop4    *argop = calloc(1, sizeof(*argop));
    struct nfs_resop4    *resop = calloc(1, sizeof(*resop));
    struct COMPOUND4args  args;
    struct evpl_rpc2_conn conn;
    nfsstat4              status;

    CHECK(req && argop && resop);
    /* The handler asserts it runs on the connection's thread. */
    memset(&conn, 0, sizeof(conn));
    conn.thread = f->thread->rpc2_thread;
    memset(&args, 0, sizeof(args));
    args.num_argarray              = 1;
    args.argarray                  = argop;
    req->args_compound             = &args;
    req->res_compound.resarray     = resop;
    req->res_compound.num_resarray = 1;
    req->thread                    = f->thread;
    req->conn                      = &conn;
    req->index                     = 0;
    argop->argop                   = OP_DESTROY_SESSION;
    memcpy(argop->opdestroy_session.dsa_sessionid, sessionid,
           NFS4_SESSIONID_SIZE);

    /* Associate the connection with the session being destroyed, if it exists
     * (the address is only compared). */
    bound_target = nfs4_session_lookup(&f->shared->nfs4_shared_clients,
                                       sessionid);
    if (bound_target) {
        nfs4_session_put_for(bound_target, NFS4_REF_CALLER);
    }

    compound_status = NFS4ERR_SERVERFAULT;
    chimera_nfs4_destroy_session(f->thread, req, argop, resop);
    bound_target = NULL;
    status       = resop->opdestroy_session.dsr_status;
    CHECK(compound_status == status || status == NFS4_OK);

    free(resop);
    free(argop);
    free(req);
    return status;
} /* destroy_session_op */

/* A session another of the client's sessions destroys while its own hydrate is
 * still looking for its record is not in the table to be found.  Answering
 * BADSESSION would let the hydrate rebuild it, so the destroy is answered
 * DELAY; once the hydrate has published the session the retry destroys it. */
static void
test_destroy_during_hydrate_before_rebuild(void)
{
    struct hydrate_fix f;
    nfsstat4           first, retry, seq_status;

    hydrate_fix_init(&f);
    hydrate_peer(&f);

    CHECK(nfs4_drc_session_hydrate(f.thread, f.target) ==
          NFS4_DRC_HYDRATE_INFLIGHT);
    CHECK(nfs4_session_lookup(&f.shared->nfs4_shared_clients, f.target) ==
          NULL);

    first = destroy_session_op(&f, f.target);
    CHECK(first == NFS4ERR_DELAY);
    CHECK(nfs4_session_lookup(&f.shared->nfs4_shared_clients, f.target) ==
          NULL);

    hydrate_settle(&f);
    CHECK(sequence_probe(&f, f.target) == NFS4_OK);

    retry      = destroy_session_op(&f, f.target);
    seq_status = sequence_probe(&f, f.target);
    fprintf(stderr, "destroy_during_hydrate_before_rebuild: DESTROY_SESSION "
            "-> %d then %d, later SEQUENCE -> %d\n", (int) first,
            (int) retry, (int) seq_status);

    CHECK(retry == NFS4_OK);
    CHECK(seq_status == NFS4ERR_BADSESSION);
    CHECK(kv_gone_eventually(&f.env, f.skey, sizeof(f.skey)));
    CHECK(kv_gone_eventually(&f.env, f.rkey, sizeof(f.rkey)));

    hydrate_fix_destroy(&f);
    printf("ok: destroy_during_hydrate_before_rebuild\n");
} /* test_destroy_during_hydrate_before_rebuild */

/* The same once the session has been rebuilt and is only waiting for its
 * reply records: the destroy retires it, and the hydrate finishing does not
 * revive it. */
static void
test_destroy_during_hydrate_after_rebuild(void)
{
    struct hydrate_fix   f;
    struct nfs4_session *session;
    nfsstat4             destroy_status, seq_status;
    int                  i;

    hydrate_fix_init(&f);
    hydrate_peer(&f);

    CHECK(nfs4_drc_session_hydrate(f.thread, f.target) ==
          NFS4_DRC_HYDRATE_INFLIGHT);

    /* Step the loop until the rebuilt session appears: its reply scan is then
     * the only part of the hydrate left, and it cannot finish before the loop
     * runs again. */
    for (i = 0; i < 100000; i++) {
        session = nfs4_session_lookup(&f.shared->nfs4_shared_clients,
                                      f.target);
        if (session) {
            break;
        }
        evpl_continue(f.env.evpl);
    }
    CHECK(session != NULL);
    CHECK(nfs4_session_is_hydrating(session));
    nfs4_session_put_for(session, NFS4_REF_CALLER);

    destroy_status = destroy_session_op(&f, f.target);
    CHECK(destroy_status == NFS4_OK);
    hydrate_settle(&f);
    seq_status = sequence_probe(&f, f.target);
    fprintf(stderr, "destroy_during_hydrate_after_rebuild: DESTROY_SESSION "
            "-> %d, later SEQUENCE -> %d\n", (int) destroy_status,
            (int) seq_status);

    CHECK(seq_status == NFS4ERR_BADSESSION);
    CHECK(kv_gone_eventually(&f.env, f.skey, sizeof(f.skey)));
    CHECK(kv_gone_eventually(&f.env, f.rkey, sizeof(f.rkey)));

    hydrate_fix_destroy(&f);
    printf("ok: destroy_during_hydrate_after_rebuild\n");
} /* test_destroy_during_hydrate_after_rebuild */
#endif /* ifndef _WIN32 */

/* With an argument, run only the destroy-during-hydrate test it names. */
int
main(
    int   argc,
    char *argv[])
{
    chimera_log_init();

#ifndef _WIN32
    if (argc > 1) {
        if (strcmp(argv[1], "before_rebuild") == 0) {
            test_destroy_during_hydrate_before_rebuild();
        } else if (strcmp(argv[1], "after_rebuild") == 0) {
            test_destroy_during_hydrate_after_rebuild();
        } else {
            fprintf(stderr, "unknown test %s\n", argv[1]);
            return 2;
        }
        return 0;
    }
#else  /* ifndef _WIN32 */
    (void) argc;
    (void) argv;
#endif /* ifndef _WIN32 */

    test_cold_start_filters_and_migrates();
    test_forget_only_owned();
    test_migration_keeps_peer_record();
    test_courtesy_not_refreshed();
    test_import_only_dead_peer();
    test_import_raises_the_claim_grace_flag();
    test_restarted_peer();
    test_slow_restart_then_dead();
    test_import_reenters_client();
    test_first_read_cannot_prove_alive();
    test_import_retires_moved_clients();
    test_check_owner_no_peer_record();
    test_check_owner_live_peer();
    test_check_owner_dead_peer();
    test_check_owner_restarted_peer();
    test_check_owner_rc_while_pending();
    test_check_owner_gives_up();
    test_check_owner_legacy_record();
    test_check_owner_rescan_after_error();
    test_poll_one_get_per_peer();
    test_poll_dead_after_one_lease();
    test_poll_alive_settles_all_waiters();
    test_poll_alive_short_lease();
    test_poll_two_peers();
    test_poll_during_import();
    test_poll_restarted_mixed();
    test_give_up_during_scan();
    test_reclaim_complete_persisted();
#ifndef _WIN32
    test_destroy_during_hydrate_before_rebuild();
    test_destroy_during_hydrate_after_rebuild();
#endif /* ifndef _WIN32 */
    return 0;
} /* main */
