// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Runtime principal map.
 *
 * Maps (acceptor, full Kerberos principal) to a UNIX identity.  Process-wide,
 * like the static map in nfs_gss.c and the keytab it accompanies.
 *
 * Readers are NFS request threads mapping a principal on every request; they
 * walk a bucket chain without a lock.  Writers (REST) serialize on a mutex,
 * publish a new entry with a release store, and retire a replaced or removed
 * entry after a grace period on the quiescence domain, the scheme exports use
 * (see chimera_nfs_remove_export): an entry is never changed after it is
 * published, so a reader sees either the old entry or the new one whole.
 *
 * The map lives in memory only: nothing persists it, and it is empty after a
 * restart.  Whoever loads it must load it again after each start, before
 * creating the exports whose users it maps, or the first requests on those
 * exports map as if the entries did not exist.  A typical start loads the
 * keys, then the map, then the exports.
 */

#include <errno.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/chimera_rcu.h"
#include "common/macros.h"
#include "evpl/evpl.h"
#include "vfs/sdk/vfs_cred.h"
#include "nfs.h"

#define CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS 4096

struct chimera_nfs_principal_map_entry {
    struct chimera_nfs_principal_map_entry *next;
    chimera_rcu_head                        rcu;
    uint64_t                                hash;
    uint32_t                                uid;
    uint32_t                                gid;
    uint32_t                                num_gids;
    uint32_t                                gids[CHIMERA_VFS_CRED_MAX_GIDS];
    char                                    acceptor[CHIMERA_NFS_ACCEPTOR_MAX];
    char                                    principal[CHIMERA_NFS_PRINCIPAL_MAX];
};

static struct chimera_nfs_principal_map_entry *
                    chimera_nfs_pmap[CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS];
static evpl_mutex_t chimera_nfs_pmap_lock = EVPL_MUTEX_INITIALIZER;
static atomic_int   chimera_nfs_pmap_only;

static uint64_t
chimera_nfs_pmap_hash(
    const char *acceptor,
    const char *principal)
{
    uint64_t             h = 0xcbf29ce484222325ULL;
    const unsigned char *p;

    for (p = (const unsigned char *) acceptor; *p; p++) {
        h = (h ^ *p) * 0x100000001b3ULL;
    }
    h = (h ^ 0) * 0x100000001b3ULL;
    for (p = (const unsigned char *) principal; *p; p++) {
        h = (h ^ *p) * 0x100000001b3ULL;
    }
    return h;
} /* chimera_nfs_pmap_hash */

static void
chimera_nfs_pmap_free_rcu(chimera_rcu_head *head)
{
    free(container_of(head, struct chimera_nfs_principal_map_entry, rcu));
} /* chimera_nfs_pmap_free_rcu */

static inline int
chimera_nfs_pmap_match(
    const struct chimera_nfs_principal_map_entry *e,
    uint64_t                                      h,
    const char                                   *acceptor,
    const char                                   *principal)
{
    return e->hash == h && strcmp(e->acceptor, acceptor) == 0 &&
           strcmp(e->principal, principal) == 0;
} /* chimera_nfs_pmap_match */

SYMBOL_EXPORT int
chimera_nfs_principal_map_lookup(
    const char              *acceptor,
    const char              *principal,
    struct chimera_vfs_cred *cred)
{
    const struct chimera_nfs_principal_map_entry *e;
    const char                                   *acc = acceptor ? acceptor : "";
    uint64_t                                      h;

    if (!principal || !principal[0]) {
        return 0;
    }

    h = chimera_nfs_pmap_hash(acc, principal);

    for (e = chimera_rcu_deref(chimera_nfs_pmap[h % CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS]);
         e; e = chimera_rcu_deref(e->next)) {
        if (chimera_nfs_pmap_match(e, h, acc, principal)) {
            chimera_vfs_cred_init_unix(cred, e->uid, e->gid, e->num_gids,
                                       e->num_gids ? e->gids : NULL);
            return 1;
        }
    }

    return 0;
} /* chimera_nfs_principal_map_lookup */

SYMBOL_EXPORT int
chimera_nfs_principal_map_upsert(
    const char     *acceptor,
    const char     *principal,
    uint32_t        uid,
    uint32_t        gid,
    uint32_t        num_gids,
    const uint32_t *gids)
{
    struct chimera_nfs_principal_map_entry  *n, *e, *old = NULL;
    struct chimera_nfs_principal_map_entry **pp;
    const char                              *acc = acceptor ? acceptor : "";
    uint32_t                                 i;

    if (!principal || !principal[0] ||
        strlen(principal) >= CHIMERA_NFS_PRINCIPAL_MAX ||
        strlen(acc) >= CHIMERA_NFS_ACCEPTOR_MAX ||
        num_gids > CHIMERA_VFS_CRED_MAX_GIDS ||
        (num_gids && !gids)) {
        return -EINVAL;
    }

    n = calloc(1, sizeof(*n));
    if (!n) {
        return -ENOMEM;
    }

    snprintf(n->acceptor, sizeof(n->acceptor), "%s", acc);
    snprintf(n->principal, sizeof(n->principal), "%s", principal);
    n->hash     = chimera_nfs_pmap_hash(n->acceptor, n->principal);
    n->uid      = uid;
    n->gid      = gid;
    n->num_gids = num_gids;
    for (i = 0; i < num_gids; i++) {
        n->gids[i] = gids[i];
    }

    evpl_mutex_lock(&chimera_nfs_pmap_lock);

    pp = &chimera_nfs_pmap[n->hash % CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS];
    for (e = *pp; e; pp = &e->next, e = *pp) {
        if (chimera_nfs_pmap_match(e, n->hash, n->acceptor, n->principal)) {
            old = e;
            break;
        }
    }

    if (old) {
        /* Replace in place: the new entry takes the old one's link, so a
         * reader on the chain sees one or the other, never neither. */
        n->next = old->next;
        chimera_rcu_assign(*pp, n);
    } else {
        n->next = chimera_nfs_pmap[n->hash % CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS];
        chimera_rcu_assign(chimera_nfs_pmap[n->hash %
                                            CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS], n);
    }

    evpl_mutex_unlock(&chimera_nfs_pmap_lock);

    if (old) {
        chimera_rcu_retire(&chimera_rcu_global, &old->rcu,
                           chimera_nfs_pmap_free_rcu);
    }

    return 0;
} /* chimera_nfs_principal_map_upsert */

SYMBOL_EXPORT int
chimera_nfs_principal_map_remove(
    const char *acceptor,
    const char *principal)
{
    struct chimera_nfs_principal_map_entry  *e;
    struct chimera_nfs_principal_map_entry **pp;
    const char                              *acc = acceptor ? acceptor : "";
    uint64_t                                 h;

    if (!principal || !principal[0]) {
        return -ENOENT;
    }

    h = chimera_nfs_pmap_hash(acc, principal);

    evpl_mutex_lock(&chimera_nfs_pmap_lock);

    pp = &chimera_nfs_pmap[h % CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS];
    for (e = *pp; e; pp = &e->next, e = *pp) {
        if (chimera_nfs_pmap_match(e, h, acc, principal)) {
            chimera_rcu_assign(*pp, e->next);
            break;
        }
    }

    evpl_mutex_unlock(&chimera_nfs_pmap_lock);

    if (!e) {
        return -ENOENT;
    }

    chimera_rcu_retire(&chimera_rcu_global, &e->rcu, chimera_nfs_pmap_free_rcu);
    return 0;
} /* chimera_nfs_principal_map_remove */

SYMBOL_EXPORT int
chimera_nfs_principal_map_iterate(
    chimera_nfs_principal_map_iter_cb cb,
    void                             *private_data)
{
    struct chimera_nfs_principal_map_entry     *e;
    struct chimera_nfs_principal_map_entry_info info;
    int                                         i, n = 0;

    evpl_mutex_lock(&chimera_nfs_pmap_lock);

    for (i = 0; i < CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS; i++) {
        for (e = chimera_nfs_pmap[i]; e; e = e->next) {
            info.acceptor  = e->acceptor;
            info.principal = e->principal;
            info.uid       = e->uid;
            info.gid       = e->gid;
            info.num_gids  = e->num_gids;
            info.gids      = e->gids;
            n++;
            if (cb && cb(&info, private_data)) {
                goto out;
            }
        }
    }

 out:
    evpl_mutex_unlock(&chimera_nfs_pmap_lock);
    return n;
} /* chimera_nfs_principal_map_iterate */

SYMBOL_EXPORT void
chimera_nfs_principal_map_clear(void)
{
    struct chimera_nfs_principal_map_entry *e, *next;
    int                                     i;

    evpl_mutex_lock(&chimera_nfs_pmap_lock);
    for (i = 0; i < CHIMERA_NFS_PRINCIPAL_MAP_BUCKETS; i++) {
        e = chimera_nfs_pmap[i];
        chimera_rcu_assign(chimera_nfs_pmap[i], NULL);
        for (; e; e = next) {
            next = e->next;
            chimera_rcu_retire(&chimera_rcu_global, &e->rcu,
                               chimera_nfs_pmap_free_rcu);
        }
    }
    evpl_mutex_unlock(&chimera_nfs_pmap_lock);
} /* chimera_nfs_principal_map_clear */

SYMBOL_EXPORT void
chimera_nfs_principal_map_set_only(int on)
{
    atomic_store(&chimera_nfs_pmap_only, on ? 1 : 0);
} /* chimera_nfs_principal_map_set_only */

SYMBOL_EXPORT int
chimera_nfs_principal_map_get_only(void)
{
    return atomic_load(&chimera_nfs_pmap_only);
} /* chimera_nfs_principal_map_get_only */
