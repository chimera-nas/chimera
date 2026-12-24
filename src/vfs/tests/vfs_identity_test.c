// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Identity resolver: a cache hit resolves synchronously (inline); a miss is
 * resolved off the event loop by a worker (default NSS handler) and delivered
 * back on the caller's evpl thread via the doorbell, populating the cache so a
 * subsequent lookup is synchronous; an unresolvable key completes with NULL.
 */

#include <stdio.h>
#include <string.h>
#ifdef _WIN32
#include "common/platform.h"
#else /* ifdef _WIN32 */
#include <unistd.h>
#include <pwd.h>
#include <grp.h>
#endif /* ifdef _WIN32 */
#undef NDEBUG
#include <assert.h>

#include "evpl/evpl.h"
#include "vfs/vfs.h"
#include "vfs/vfs_identity.h"
#include "vfs/vfs_user_cache.h"
#include "common/logging.h"
#include "prometheus-c.h"

#define TEST_PASS(name) fprintf(stderr, "  PASS: %s\n", name)

struct probe {
    int                              done;
    int                              inline_fired;
    int                              found;
    enum chimera_vfs_identity_status status;
    int                              is_group;
    uint32_t                         uid;
    uint32_t                         gid;
    char                             name[256];
    char                             sid[CHIMERA_VFS_SID_MAX_LEN];
};

static void
resolve_cb(
    enum chimera_vfs_identity_status          status,
    const struct chimera_vfs_identity_result *result,
    void                                     *private_data)
{
    struct probe *p = private_data;

    p->status = status;
    /* The result pointer is non-NULL exactly when the status is OK. */
    assert((result != NULL) == (status == CHIMERA_VFS_IDENTITY_OK));
    p->found = (result != NULL);
    if (result) {
        p->is_group = result->is_group;
        if (result->is_group) {
            p->gid = result->group.gid;
            snprintf(p->name, sizeof(p->name), "%s", result->group.groupname);
            snprintf(p->sid, sizeof(p->sid), "%s", result->group.sid);
        } else {
            p->uid = result->user.uid;
            snprintf(p->name, sizeof(p->name), "%s", result->user.username);
            snprintf(p->sid, sizeof(p->sid), "%s", result->user.sid);
        }
    }
    p->done = 1;
} /* resolve_cb */

/*
 * Stands in for the winbind handler: registered AFTER the built-in NSS one and,
 * unlike NSS, able to supply a real SID for a numeric key.  `private_data`
 * points at the one gid it claims to know, which the test picks to be a gid NSS
 * can ALSO resolve -- that overlap is the whole point, since first-wins would
 * hand the answer to NSS and lose the SID.
 */
#define TEST_WB_GID_SID "S-1-5-21-777-888-999-513"

static enum chimera_vfs_identity_status
sid_bearing_handler(
    enum chimera_vfs_identity_key       key,
    uint32_t                            id,
    const char                         *name,
    struct chimera_vfs_identity_result *out,
    void                               *private_data)
{
    uint32_t target = *(const uint32_t *) private_data;

    (void) name;

    if (key == CHIMERA_VFS_IDENTITY_BY_GID && id == target) {
        out->is_group  = 1;
        out->group.gid = id;
        snprintf(out->group.groupname, sizeof(out->group.groupname), "wbgroup");
        out->group.groupname_len = (int) strlen(out->group.groupname);
        snprintf(out->group.sid, sizeof(out->group.sid), TEST_WB_GID_SID);
        return CHIMERA_VFS_IDENTITY_OK;
    }

    /* Like winbind, answer only for gids; a SID or name is not ours to try. */
    if (key != CHIMERA_VFS_IDENTITY_BY_GID) {
        return CHIMERA_VFS_IDENTITY_PASS;
    }

    return CHIMERA_VFS_IDENTITY_NOT_FOUND;
} /* sid_bearing_handler */

/*
 * A scripted handler for the status-aggregation tests.  It answers only for
 * BY_UID of one id (PASS for everything else, so it never disturbs the other
 * sections), returning `status`; an OK carries a SID-less user, i.e. a
 * provisional answer.  `calls` counts how often it was consulted for its id.
 */
struct scripted {
    uint32_t    uid;
    const char *sid; /* when set, also answers BY_SID for this string */
    enum chimera_vfs_identity_status status;
    int         calls;
};

static enum chimera_vfs_identity_status
scripted_handler(
    enum chimera_vfs_identity_key       key,
    uint32_t                            id,
    const char                         *name,
    struct chimera_vfs_identity_result *out,
    void                               *private_data)
{
    struct scripted *sc = private_data;

    if (key == CHIMERA_VFS_IDENTITY_BY_SID && sc->sid && name &&
        strcmp(name, sc->sid) == 0) {
        sc->calls++;
        return sc->status == CHIMERA_VFS_IDENTITY_OK ?
               CHIMERA_VFS_IDENTITY_NOT_FOUND : sc->status;
    }

    if (key != CHIMERA_VFS_IDENTITY_BY_UID || id != sc->uid) {
        return CHIMERA_VFS_IDENTITY_PASS;
    }

    sc->calls++;

    if (sc->status == CHIMERA_VFS_IDENTITY_OK) {
        out->user.uid = id;
        out->user.gid = id;
        snprintf(out->user.username, sizeof(out->user.username), "scripted%u", id);
        out->user.username_len = (int) strlen(out->user.username);
    }

    return sc->status;
} /* scripted_handler */

/* Answers one uid, but only once the test opens the gate, so a job can be held
 * in flight across the destruction of the thread that issued it. */
struct gated {
    evpl_mutex_t lock;
    evpl_cond_t  cond;
    int          entered;
    int          open;
    uint32_t     uid;
};

static enum chimera_vfs_identity_status
gated_handler(
    enum chimera_vfs_identity_key       key,
    uint32_t                            id,
    const char                         *name,
    struct chimera_vfs_identity_result *out,
    void                               *private_data)
{
    struct gated *g = private_data;

    (void) name;

    if (key != CHIMERA_VFS_IDENTITY_BY_UID || id != g->uid) {
        return CHIMERA_VFS_IDENTITY_PASS;
    }

    evpl_mutex_lock(&g->lock);
    g->entered = 1;
    evpl_cond_broadcast(&g->cond);
    while (!g->open) {
        evpl_cond_wait(&g->cond, &g->lock);
    }
    evpl_mutex_unlock(&g->lock);

    out->user.uid = id;
    out->user.gid = id;
    snprintf(out->user.username, sizeof(out->user.username), "gated%u", id);
    out->user.username_len = (int) strlen(out->user.username);
    return CHIMERA_VFS_IDENTITY_OK;
} /* gated_handler */

#ifdef _WIN32
/* Windows has no NSS provider. Supply deterministic worker results so the
 * same async completion, caching, and SID-precedence checks still run. */
static enum chimera_vfs_identity_status
fixture_identity_handler(
    enum chimera_vfs_identity_key       key,
    uint32_t                            id,
    const char                         *name,
    struct chimera_vfs_identity_result *out,
    void                               *private_data)
{
    (void) private_data;
    if (key == CHIMERA_VFS_IDENTITY_BY_NAME && !strcmp(name, "root")) {
        out->user.uid = 0;
        out->user.gid = 0;
        snprintf(out->user.username, sizeof(out->user.username), "root");
        out->user.username_len = 4;
        return CHIMERA_VFS_IDENTITY_OK;
    }
    if (key == CHIMERA_VFS_IDENTITY_BY_GID && id <= 1) {
        out->is_group  = 1;
        out->group.gid = id;
        snprintf(out->group.groupname, sizeof(out->group.groupname), "group%u", id);
        out->group.groupname_len = (int) strlen(out->group.groupname);
        return CHIMERA_VFS_IDENTITY_OK;
    }
    /* Mirror the NSS handler: it answers only the uid, gid and name keys.  It
     * has no notion of a SID or of an account, so it passes on those, and a
     * lookup that only passing handlers saw reads as unavailable. */
    if (key == CHIMERA_VFS_IDENTITY_BY_UID ||
        key == CHIMERA_VFS_IDENTITY_BY_GID ||
        key == CHIMERA_VFS_IDENTITY_BY_NAME) {
        return CHIMERA_VFS_IDENTITY_NOT_FOUND;
    }
    return CHIMERA_VFS_IDENTITY_PASS;
} /* fixture_identity_handler */
#endif /* ifdef _WIN32 */

/*
 * Stands in for an account-resolving handler.  Answers the two account keys for
 * one account and scripts a NOT_FOUND, an UNAVAILABLE and a PASS for three
 * other SIDs; every other key is passed.  `account_calls` counts how often it
 * was consulted for an account key.
 */
static int account_calls;

static void
account_fill(struct chimera_vfs_identity_result *out)
{
    memset(&out->account, 0, sizeof(out->account));
    snprintf(out->account.sid, sizeof(out->account.sid), "S-1-5-21-9-9-9-1001");
    snprintf(out->account.domain, sizeof(out->account.domain), "WG9");
    snprintf(out->account.name, sizeof(out->account.name), "acct9");
    out->account.sid_type = 1;
} /* account_fill */

static enum chimera_vfs_identity_status
account_handler(
    enum chimera_vfs_identity_key       key,
    uint32_t                            id,
    const char                         *name,
    struct chimera_vfs_identity_result *out,
    void                               *private_data)
{
    (void) id;
    (void) private_data;

    if (key == CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT) {
        account_calls++;
        if (strcmp(name, "S-1-5-21-9-9-9-1001") == 0) {
            account_fill(out);
            return CHIMERA_VFS_IDENTITY_OK;
        }
        if (strcmp(name, "S-1-5-21-9-9-9-1999") == 0) {
            return CHIMERA_VFS_IDENTITY_NOT_FOUND;
        }
        if (strcmp(name, "S-1-5-21-9-9-9-1998") == 0) {
            return CHIMERA_VFS_IDENTITY_UNAVAILABLE;
        }
        return CHIMERA_VFS_IDENTITY_PASS;
    }

    if (key == CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT) {
        account_calls++;
        if (strcmp(name, "WG9\\acct9") == 0) {
            account_fill(out);
            return CHIMERA_VFS_IDENTITY_OK;
        }
        return CHIMERA_VFS_IDENTITY_NOT_FOUND;
    }

    return CHIMERA_VFS_IDENTITY_PASS;
} /* account_handler */

struct account_probe {
    int                                 done;
    int                                 inline_fired;
    enum chimera_vfs_identity_status status;
    struct chimera_vfs_identity_account account;
};

static void
account_cb(
    enum chimera_vfs_identity_status          status,
    const struct chimera_vfs_identity_result *result,
    void                                     *private_data)
{
    struct account_probe *ap = private_data;

    ap->status = status;
    assert((result != NULL) == (status == CHIMERA_VFS_IDENTITY_OK));
    if (result) {
        ap->account = result->account;
    }
    ap->done = 1;
} /* account_cb */

static void
account_resolve(
    struct chimera_vfs_thread    *thread,
    struct evpl                  *evpl,
    enum chimera_vfs_identity_key key,
    const char                   *name,
    struct account_probe         *ap)
{
    memset(ap, 0, sizeof(*ap));
    chimera_vfs_identity_resolve(thread, key, 0, name, account_cb, ap);
    ap->inline_fired = ap->done;
    while (!ap->done) {
        evpl_continue(evpl);
    }
} /* account_resolve */

/*
 * What an account answer would change in the user cache if the worker let it
 * in: it would add it as a user record whose user part is all zero (uid 0, an
 * empty name), first on uid 0's chain.  So count every user and group record,
 * and note which record uid 0 finds (the pointer is compared, never read).
 */
struct cache_shape {
    int                            users;
    int                            groups;
    const struct chimera_vfs_user *uid0;
    char                           uid0_name[256];
};

static void
cache_shape_get(
    struct chimera_vfs_user_cache *cache,
    struct cache_shape            *s)
{
    const struct chimera_vfs_user  *user;
    const struct chimera_vfs_group *group;
    int                             i;

    memset(s, 0, sizeof(*s));
    chimera_rcu_read_lock(&cache->rcu);
    for (i = 0; i < cache->num_buckets; i++) {
        for (user = chimera_rcu_deref(cache->name_buckets[i].head); user;
             user = chimera_rcu_deref(user->next_by_name)) {
            s->users++;
        }
        for (group = chimera_rcu_deref(cache->group_gid_buckets[i].head); group;
             group = chimera_rcu_deref(group->next_by_gid)) {
            s->groups++;
        }
    }
    s->uid0 = chimera_vfs_user_cache_lookup_by_uid(cache, 0);
    if (s->uid0) {
        snprintf(s->uid0_name, sizeof(s->uid0_name), "%s", s->uid0->username);
    }
    chimera_rcu_read_unlock(&cache->rcu);
} /* cache_shape_get */

int
main(
    int    argc,
    char **argv)
{
    struct chimera_vfs           *vfs;
    struct chimera_vfs_thread    *thread;
    struct evpl                  *evpl;
    struct chimera_vfs_module_cfg module_cfgs[2];
    struct prometheus_metrics    *metrics;
    struct probe                  p;

#ifndef _WIN32
    struct passwd                *root_pw;
    struct group                 *root_gr;
    uint32_t                      g;
#endif /* ifndef _WIN32 */
    uint32_t                      root_uid;
    const char                   *root_group_name;
    char                          sidbuf[CHIMERA_VFS_SID_MAX_LEN];
    uint32_t                      scratch_id;
    uint32_t                      wb_gid;
    struct scripted               sc_a, sc_b;
    struct gated                  gate;

    chimera_log_init();

    metrics = prometheus_metrics_create(NULL, NULL, 0);
    assert(metrics != NULL);

    memset(module_cfgs, 0, sizeof(module_cfgs));
    strncpy(module_cfgs[0].module_name, "memfs",
            sizeof(module_cfgs[0].module_name) - 1);
    strncpy(module_cfgs[1].module_name, "memkv",
            sizeof(module_cfgs[1].module_name) - 1);

    evpl = evpl_create(NULL);
    assert(evpl != NULL);

    vfs = chimera_vfs_init(0, 0, module_cfgs, 2, "memkv", 60, 1, 1, 0, metrics);
    assert(vfs != NULL);

    thread = chimera_vfs_thread_init(evpl, vfs);
    assert(thread != NULL);

#ifdef _WIN32
    chimera_vfs_identity_register_handler(vfs, fixture_identity_handler, NULL);
#endif /* ifdef _WIN32 */

    /* --- 1. cache hit resolves inline (synchronously) --- */
    chimera_vfs_add_user(vfs, "alice", NULL, NULL,
                         "S-1-5-21-111-222-333-1105",
                         4000, 4000, 0, NULL, 1);

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID, 4000,
                                 NULL, resolve_cb, &p);
    /* No evpl pump: a hit must have fired the callback already. */
    assert(p.done == 1);
    assert(p.found == 1);
    assert(p.uid == 4000);
    assert(strcmp(p.sid, "S-1-5-21-111-222-333-1105") == 0);
    TEST_PASS("cache hit resolves synchronously");

    /* Same identity reachable by its real SID (Stage-1 index + resolver). */
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_SID, 0,
                                 "S-1-5-21-111-222-333-1105", resolve_cb, &p);
    assert(p.done == 1 && p.found == 1 && p.uid == 4000);
    assert(p.status == CHIMERA_VFS_IDENTITY_OK);
    TEST_PASS("cache hit by SID resolves synchronously");

    /* --- 2. miss resolved off-loop by the NSS handler, then cached --- */
#ifdef _WIN32
    root_uid = 0;
#else  /* ifdef _WIN32 */
    root_pw = getpwnam("root");
    assert(root_pw != NULL); /* present on any host/container */
    root_uid = root_pw->pw_uid;
#endif /* ifdef _WIN32 */

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_NAME, 0,
                                 "root", resolve_cb, &p);
    /* A miss must NOT have completed inline; it is parked on a worker. */
    assert(p.done == 0);

    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.found == 1);
    assert(p.uid == root_uid);
    TEST_PASS("miss resolved asynchronously via identity worker");

    /* The worker populated the cache: the same identity is now a sync hit. */
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 root_uid, NULL, resolve_cb, &p);
    assert(p.done == 1 && p.found == 1 && p.uid == root_uid);
    TEST_PASS("resolved identity is cached for synchronous reuse");

    /* --- 3. BY_GID resolves to a GROUP record, not a user --- */
#ifdef _WIN32
    root_group_name = "group0";
#else  /* ifdef _WIN32 */
    root_gr = getgrgid(0);
    assert(root_gr != NULL); /* gid 0 exists on any host/container */
    root_group_name = root_gr->gr_name;
#endif /* ifdef _WIN32 */

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_GID, 0,
                                 NULL, resolve_cb, &p);
    /* A gid was never resolvable before, so this must park on a worker. */
    assert(p.done == 0);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.found == 1);
    assert(p.is_group == 1);
    assert(p.gid == 0);
    assert(strcmp(p.name, root_group_name) == 0);
    /* NSS supplies no SID, so the caller falls back to the algorithmic idmap. */
    assert(p.sid[0] == '\0');
    TEST_PASS("gid resolves asynchronously to a group record via provider");

    /* The worker populated the GROUP chains: now a synchronous hit. */
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_GID, 0,
                                 NULL, resolve_cb, &p);
    assert(p.done == 1 && p.found == 1 && p.is_group == 1 && p.gid == 0);
    TEST_PASS("resolved group is cached for synchronous reuse");

    /* A cached group must not be reachable as a user, and vice versa. */
    assert(chimera_vfs_identity_cached(vfs, CHIMERA_VFS_IDENTITY_BY_GID,
                                       0, NULL) == 1);
    assert(chimera_vfs_identity_gid_to_sid(vfs, 4000, sidbuf,
                                           sizeof(sidbuf)) < 0);
    assert(chimera_vfs_identity_sid_to_gid(vfs, "S-1-5-21-111-222-333-1105",
                                           &scratch_id) < 0);
    TEST_PASS("group and user chains stay disjoint");

    /* --- 4. a SID-bearing handler beats a SID-less one on a numeric key ---
     *
     * The field regression: NSS is registered first and, where
     * nsswitch routes group through winbind, it resolves the gid itself and
     * returns a name with no SID.  First-wins would stop there, cache the group
     * SID-less, and -- because the cache hit suppresses any further resolve --
     * pin the marshaller to the algorithmic S-1-5-88 SID permanently.  Pick a
     * gid NSS definitely CAN resolve, so the two handlers genuinely overlap. */
#ifdef _WIN32
    wb_gid = 1;
#else  /* ifdef _WIN32 */
    wb_gid = 0;
    for (g = 1; g < 100; g++) {
        if (getgrgid(g)) {
            wb_gid = g;
            break;
        }
    }
    assert(wb_gid != 0); /* some low non-root group exists on any host */
    assert(getgrgid(wb_gid) != NULL);
#endif /* ifdef _WIN32 */

    chimera_vfs_identity_register_handler(vfs, sid_bearing_handler, &wb_gid);

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_GID, wb_gid,
                                 NULL, resolve_cb, &p);
    assert(p.done == 0);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.found == 1);
    assert(p.is_group == 1);
    assert(p.gid == wb_gid);
    /* NSS answered too, but without a SID -- the SID-bearing answer must win. */
    assert(strcmp(p.sid, TEST_WB_GID_SID) == 0);
    TEST_PASS("a SID-bearing handler wins over an earlier SID-less one");

    /* And the SID actually reached the cache, so marshalling can find it. */
    assert(chimera_vfs_identity_gid_to_sid(vfs, wb_gid, sidbuf,
                                           sizeof(sidbuf)) > 0);
    assert(strcmp(sidbuf, TEST_WB_GID_SID) == 0);
    assert(chimera_vfs_identity_sid_to_gid(vfs, TEST_WB_GID_SID,
                                           &scratch_id) == 0);
    assert(scratch_id == wb_gid);
    TEST_PASS("the winning SID is what gid_to_sid returns");

    /* --- 5. unresolvable keys complete (async) with no identity --- */
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_SID, 0,
                                 "S-1-5-21-9-9-9-9", resolve_cb, &p);
    assert(p.done == 0); /* parked (no winbind handler registered) */
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.found == 0);
    /* NSS and the gid-only handler both PASS a SID: nothing could even try. */
    assert(p.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    TEST_PASS("all handlers passing aggregates to unavailable");
    TEST_PASS("unresolvable SID completes with no user");

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_GID,
                                 0x7ffffffe, NULL, resolve_cb, &p);
    assert(p.done == 0);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.found == 0);
    assert(p.status == CHIMERA_VFS_IDENTITY_NOT_FOUND);
    TEST_PASS("unresolvable gid completes with no group");

    /* --- 6. status aggregation across handlers --- */
    memset(&sc_a, 0, sizeof(sc_a));
    memset(&sc_b, 0, sizeof(sc_b));
    chimera_vfs_identity_register_handler(vfs, scripted_handler, &sc_a);
    chimera_vfs_identity_register_handler(vfs, scripted_handler, &sc_b);

    /* An authoritative negative: NSS and both scripted handlers say no. */
    sc_a.uid    = sc_b.uid = 0x7ffffff1;
    sc_a.status = sc_b.status = CHIMERA_VFS_IDENTITY_NOT_FOUND;
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff1, NULL, resolve_cb, &p);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_NOT_FOUND && p.found == 0);
    TEST_PASS("status not found is delivered");

    /* One infrastructure failure beats the others' negatives. */
    sc_a.uid    = sc_b.uid = 0x7ffffff2;
    sc_a.status = CHIMERA_VFS_IDENTITY_NOT_FOUND;
    sc_b.status = CHIMERA_VFS_IDENTITY_UNAVAILABLE;
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff2, NULL, resolve_cb, &p);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE && p.found == 0);
    TEST_PASS("status unavailable is delivered");

    /* A SID-less (provisional) answer is not trusted over an UNAVAILABLE
     * handler, and nothing is cached, so the next resolve asks both again. */
    sc_a.uid    = sc_b.uid = 0x7ffffff3;
    sc_a.status = CHIMERA_VFS_IDENTITY_OK;
    sc_b.status = CHIMERA_VFS_IDENTITY_UNAVAILABLE;
    sc_a.calls  = sc_b.calls = 0;
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff3, NULL, resolve_cb, &p);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE && p.found == 0);
    assert(sc_a.calls == 1 && sc_b.calls == 1);
    assert(chimera_vfs_identity_cached(vfs, CHIMERA_VFS_IDENTITY_BY_UID,
                                       0x7ffffff3, NULL) == 0);

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff3, NULL, resolve_cb, &p);
    assert(p.done == 0);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    assert(sc_a.calls == 2 && sc_b.calls == 2);
    TEST_PASS("provisional answer is blocked by an unavailable handler");

    /* With only a NOT_FOUND after it, the provisional answer stands and is
     * cached, so a second resolve consults no handler. */
    sc_a.uid    = sc_b.uid = 0x7ffffff4;
    sc_a.status = CHIMERA_VFS_IDENTITY_OK;
    sc_b.status = CHIMERA_VFS_IDENTITY_NOT_FOUND;
    sc_a.calls  = sc_b.calls = 0;
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff4, NULL, resolve_cb, &p);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_OK && p.found == 1);
    assert(p.uid == 0x7ffffff4 && p.sid[0] == '\0');
    assert(sc_a.calls == 1 && sc_b.calls == 1);

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff4, NULL, resolve_cb, &p);
    assert(p.done == 1 && p.status == CHIMERA_VFS_IDENTITY_OK);
    assert(sc_a.calls == 1 && sc_b.calls == 1);
    TEST_PASS("provisional answer stands over a not-found handler");

    /* An authoritative NOT_FOUND is cached: the second resolve completes
     * inline with NOT_FOUND and consults no handler. */
    sc_a.uid    = sc_b.uid = 0x7ffffff5;
    sc_a.status = sc_b.status = CHIMERA_VFS_IDENTITY_NOT_FOUND;
    sc_a.calls  = sc_b.calls = 0;
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff5, NULL, resolve_cb, &p);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_NOT_FOUND && p.found == 0);
    assert(sc_a.calls == 1 && sc_b.calls == 1);

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff5, NULL, resolve_cb, &p);
    assert(p.done == 1 && p.status == CHIMERA_VFS_IDENTITY_NOT_FOUND);
    assert(p.found == 0);
    assert(sc_a.calls == 1 && sc_b.calls == 1);
    TEST_PASS("negative_cached");

    /* The same through BY_SID, which keys the negative by the SID string. */
    sc_a.sid    = sc_b.sid = "S-1-5-21-1-2-3-4242";
    sc_a.uid    = sc_b.uid = 0;
    sc_a.status = sc_b.status = CHIMERA_VFS_IDENTITY_NOT_FOUND;
    sc_a.calls  = sc_b.calls = 0;
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_SID,
                                 0, sc_a.sid, resolve_cb, &p);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_NOT_FOUND && p.found == 0);
    assert(sc_a.calls == 1 && sc_b.calls == 1);

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_SID,
                                 0, sc_a.sid, resolve_cb, &p);
    assert(p.done == 1 && p.status == CHIMERA_VFS_IDENTITY_NOT_FOUND);
    assert(p.found == 0);
    assert(sc_a.calls == 1 && sc_b.calls == 1);
    sc_a.sid = sc_b.sid = NULL;
    TEST_PASS("negative_cached_by_sid");

    /* UNAVAILABLE is never cached: the second resolve asks the handler again. */
    sc_a.uid    = sc_b.uid = 0x7ffffff6;
    sc_a.status = sc_b.status = CHIMERA_VFS_IDENTITY_UNAVAILABLE;
    sc_a.calls  = sc_b.calls = 0;
    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff6, NULL, resolve_cb, &p);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    assert(sc_a.calls == 1);

    memset(&p, 0, sizeof(p));
    chimera_vfs_identity_resolve(thread, CHIMERA_VFS_IDENTITY_BY_UID,
                                 0x7ffffff6, NULL, resolve_cb, &p);
    assert(p.done == 0);
    while (!p.done) {
        evpl_continue(evpl);
    }
    assert(p.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    assert(sc_a.calls == 2);
    TEST_PASS("unavailable_not_cached");

    /* A warm outlives the thread it was issued from.  Destroy the thread
     * while the warm's handler is still running, then let it answer: the
     * worker must cache the answer without reaching for any thread (a
     * hand-back to the destroyed one is a use-after-free under ASan). */
    memset(&gate, 0, sizeof(gate));
    evpl_mutex_init(&gate.lock, NULL);
    evpl_cond_init(&gate.cond, NULL);
    gate.uid = 0x7fffffe0;
    chimera_vfs_identity_register_handler(vfs, gated_handler, &gate);

    assert(!chimera_vfs_identity_cached(vfs, CHIMERA_VFS_IDENTITY_BY_UID,
                                        gate.uid, NULL));
    chimera_vfs_identity_warm(vfs, CHIMERA_VFS_IDENTITY_BY_UID, gate.uid, NULL);

    evpl_mutex_lock(&gate.lock);
    while (!gate.entered) {
        evpl_cond_wait(&gate.cond, &gate.lock);
    }
    evpl_mutex_unlock(&gate.lock);

    chimera_vfs_thread_destroy(thread);

    evpl_mutex_lock(&gate.lock);
    gate.open = 1;
    evpl_cond_broadcast(&gate.cond);
    evpl_mutex_unlock(&gate.lock);

    thread = chimera_vfs_thread_init(evpl, vfs);
    assert(thread != NULL);
    for (int i = 0; i < 2000 &&
         !chimera_vfs_identity_cached(vfs, CHIMERA_VFS_IDENTITY_BY_UID,
                                      gate.uid, NULL); i++) {
        usleep(1000);
    }
    assert(chimera_vfs_identity_cached(vfs, CHIMERA_VFS_IDENTITY_BY_UID,
                                       gate.uid, NULL));
    TEST_PASS("warm_outlives_thread");

    /* --- account keys --- */
    {
        struct account_probe ap;
        struct cache_shape   shape0, shape1;
        int                  before;

        chimera_vfs_identity_register_handler(vfs, account_handler, NULL);

        cache_shape_get(vfs->vfs_user_cache, &shape0);

        account_resolve(thread, evpl, CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT,
                        "S-1-5-21-9-9-9-1001", &ap);
        assert(ap.status == CHIMERA_VFS_IDENTITY_OK);
        assert(strcmp(ap.account.domain, "WG9") == 0);
        assert(strcmp(ap.account.name, "acct9") == 0);
        assert(ap.account.sid_type == 1);
        assert(strcmp(ap.account.sid, "S-1-5-21-9-9-9-1001") == 0);

        account_resolve(thread, evpl, CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT,
                        "WG9\\acct9", &ap);
        assert(ap.status == CHIMERA_VFS_IDENTITY_OK);
        assert(strcmp(ap.account.domain, "WG9") == 0);
        assert(strcmp(ap.account.name, "acct9") == 0);
        assert(ap.account.sid_type == 1);
        assert(strcmp(ap.account.sid, "S-1-5-21-9-9-9-1001") == 0);
        TEST_PASS("account key resolves to the handler's account");

        assert(!chimera_vfs_identity_cached(vfs, CHIMERA_VFS_IDENTITY_BY_SID,
                                            0, "S-1-5-21-9-9-9-1001"));
        assert(!chimera_vfs_identity_cached(vfs, CHIMERA_VFS_IDENTITY_BY_NAME,
                                            0, "acct9"));
        assert(!chimera_vfs_identity_cached(vfs, CHIMERA_VFS_IDENTITY_BY_NAME,
                                            0, "WG9\\acct9"));
        /* The worker caches before it calls back, so both answers are in by
         * now if they got in at all. */
        cache_shape_get(vfs->vfs_user_cache, &shape1);
        if (shape1.users != shape0.users || shape1.groups != shape0.groups ||
            shape1.uid0 != shape0.uid0) {
            fprintf(stderr, "  user cache changed: %d -> %d users, %d -> %d "
                    "groups, uid 0 finds \"%s\" -> \"%s\"%s\n", shape0.users,
                    shape1.users, shape0.groups, shape1.groups,
                    shape0.uid0_name, shape1.uid0_name,
                    shape1.uid0 != shape0.uid0 ? " (another record)" : "");
        }
        assert(shape1.users == shape0.users);
        assert(shape1.groups == shape0.groups);
        assert(shape1.uid0 == shape0.uid0);
        assert(strcmp(shape1.uid0_name, shape0.uid0_name) == 0);
        TEST_PASS("account answer never enters the user or group cache");

        account_resolve(thread, evpl, CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT,
                        "S-1-5-21-9-9-9-1997", &ap);
        assert(ap.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE);
        TEST_PASS("nss and a passing handler leave an account key unavailable");

        before = account_calls;
        account_resolve(thread, evpl, CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT,
                        "S-1-5-21-9-9-9-1999", &ap);
        assert(ap.status == CHIMERA_VFS_IDENTITY_NOT_FOUND);
        assert(account_calls == before + 1);
        account_resolve(thread, evpl, CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT,
                        "S-1-5-21-9-9-9-1999", &ap);
        assert(ap.status == CHIMERA_VFS_IDENTITY_NOT_FOUND);
        assert(ap.inline_fired == 1);
        assert(account_calls == before + 1);
        TEST_PASS("account not-found is cached negatively");

        before = account_calls;
        account_resolve(thread, evpl, CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT,
                        "S-1-5-21-9-9-9-1998", &ap);
        assert(ap.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE);
        account_resolve(thread, evpl, CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT,
                        "S-1-5-21-9-9-9-1998", &ap);
        assert(ap.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE);
        assert(account_calls == before + 2);
        TEST_PASS("account unavailable is not cached");
    }

    chimera_vfs_thread_destroy(thread);
    chimera_vfs_destroy(vfs);
    evpl_mutex_destroy(&gate.lock);
    evpl_cond_destroy(&gate.cond);
    evpl_destroy(evpl);
    prometheus_metrics_destroy(metrics);

    fprintf(stderr, "All identity resolver tests passed!\n");
    return 0;
} /* main */
