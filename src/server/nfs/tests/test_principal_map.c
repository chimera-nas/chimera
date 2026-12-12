// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The runtime principal map and map-only mode.
 *
 * Entries are keyed by (acceptor, full principal), realm included; an entry
 * with no acceptor applies under any.  The table has no fixed size and may be
 * changed while lookups run.  In map-only mode the table is the only source:
 * an unmapped principal is anonymous, a principal with a slash is not root,
 * the password database is not read, and uid 0 comes only from an entry.
 */

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>

#include "common/chimera_rcu.h"
#include "evpl/evpl.h"
#include "vfs/sdk/vfs_cred.h"
#include "nfs.h"
#include "nfs_gss.h"

#define ACC_A "nfs/a.example@CORP.LOCAL"
#define ACC_B "nfs/b.example@CORP.LOCAL"

#define CHECK(cond) do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

static int
count_cb(
    const struct chimera_nfs_principal_map_entry_info *entry,
    void                                              *private_data)
{
    (void) entry;
    (*(int *) private_data)++;
    return 0;
} /* count_cb */

/* Stops the walk at the first entry. */
static int
stop_cb(
    const struct chimera_nfs_principal_map_entry_info *entry,
    void                                              *private_data)
{
    count_cb(entry, private_data);
    return 1;
} /* stop_cb */

static void
test_lookup_exact(void)
{
    struct chimera_vfs_cred cred;
    static const uint32_t   gids[2] = { 2000, 2001 };

    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "alice@CORP.LOCAL", 1105,
                                           1105, 2, gids) == 0);
    CHECK(chimera_nfs_principal_map_lookup(ACC_A, "alice@CORP.LOCAL", &cred));
    CHECK(cred.uid == 1105 && cred.gid == 1105 && cred.ngids == 2);
    CHECK(cred.gids[0] == 2000 && cred.gids[1] == 2001);
    CHECK(!chimera_nfs_principal_map_lookup(ACC_B, "alice@CORP.LOCAL", &cred));
    CHECK(!chimera_nfs_principal_map_lookup(ACC_A, "alice", &cred));
    CHECK(!chimera_nfs_principal_map_lookup(NULL, "alice@CORP.LOCAL", &cred));

    chimera_nfs_principal_map_clear();
    printf("ok: lookup_exact\n");
} /* test_lookup_exact */

static void
test_replace_and_remove(void)
{
    struct chimera_vfs_cred cred;
    int                     n = 0;

    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "bob@CORP.LOCAL", 1200, 1200,
                                           0, NULL) == 0);
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "bob@CORP.LOCAL", 1201, 1201,
                                           0, NULL) == 0);
    CHECK(chimera_nfs_principal_map_lookup(ACC_A, "bob@CORP.LOCAL", &cred));
    CHECK(cred.uid == 1201);
    CHECK(chimera_nfs_principal_map_iterate(count_cb, &n) == 1 && n == 1);
    CHECK(chimera_nfs_principal_map_remove(ACC_A, "bob@CORP.LOCAL") == 0);
    CHECK(chimera_nfs_principal_map_remove(ACC_A, "bob@CORP.LOCAL") == -ENOENT);
    CHECK(!chimera_nfs_principal_map_lookup(ACC_A, "bob@CORP.LOCAL", &cred));

    chimera_nfs_principal_map_clear();
    printf("ok: replace_and_remove\n");
} /* test_replace_and_remove */

static void
test_validation(void)
{
    struct chimera_vfs_cred cred;
    uint32_t                gids[CHIMERA_VFS_CRED_MAX_GIDS + 1] = { 0 };
    char                    longname[CHIMERA_NFS_PRINCIPAL_MAX + 8];
    int                     n = 0;

    memset(longname, 'x', sizeof(longname) - 1);
    longname[sizeof(longname) - 1] = '\0';

    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "", 1, 1, 0, NULL) == -EINVAL);
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, NULL, 1, 1, 0, NULL) == -EINVAL);
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, longname, 1, 1, 0, NULL) ==
          -EINVAL);
    CHECK(chimera_nfs_principal_map_upsert(longname, "x@R", 1, 1, 0, NULL) ==
          -EINVAL);
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "x@R", 1, 1,
                                           CHIMERA_VFS_CRED_MAX_GIDS + 1,
                                           gids) == -EINVAL);
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "x@R", 1, 1, 1, NULL) ==
          -EINVAL);
    CHECK(chimera_nfs_principal_map_iterate(count_cb, &n) == 0 && n == 0);

    /* No name matches nothing, even with an entry in the table. */
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "x@R", 1, 1, 0, NULL) == 0);
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "y@R", 2, 2, 0, NULL) == 0);
    CHECK(!chimera_nfs_principal_map_lookup(ACC_A, "", &cred));
    CHECK(!chimera_nfs_principal_map_lookup(ACC_A, NULL, &cred));
    CHECK(chimera_nfs_principal_map_remove(ACC_A, "") == -ENOENT);
    CHECK(chimera_nfs_principal_map_remove(ACC_A, NULL) == -ENOENT);

    /* A callback that returns non-zero ends the walk. */
    CHECK(chimera_nfs_principal_map_iterate(stop_cb, &n) == 1 && n == 1);
    CHECK(chimera_nfs_principal_map_iterate(NULL, NULL) == 2);

    chimera_nfs_principal_map_clear();
    printf("ok: validation\n");
} /* test_validation */

/* No fixed size: far beyond the static map's 64. */
static void
test_no_fixed_limit(void)
{
    struct chimera_vfs_cred cred;
    char                    name[64];
    int                     i, n = 0;

    for (i = 0; i < 10000; i++) {
        snprintf(name, sizeof(name), "user%d@CORP.LOCAL", i);
        CHECK(chimera_nfs_principal_map_upsert(ACC_A, name, 10000 + i,
                                               10000 + i, 0, NULL) == 0);
    }
    for (i = 0; i < 10000; i++) {
        snprintf(name, sizeof(name), "user%d@CORP.LOCAL", i);
        CHECK(chimera_nfs_principal_map_lookup(ACC_A, name, &cred));
        CHECK(cred.uid == (uint32_t) (10000 + i));
    }
    CHECK(chimera_nfs_principal_map_iterate(count_cb, &n) == 10000);

    chimera_nfs_principal_map_clear();
    printf("ok: no_fixed_limit\n");
} /* test_no_fixed_limit */

static void
test_map_principal_rules(void)
{
    struct chimera_vfs_cred cred;

    /* Mode off, empty table: today's rules. */
    chimera_nfs_principal_map_set_only(0);
    chimera_nfs_gss_map_principal("nfs/host@CORP.LOCAL", ACC_A, &cred);
    CHECK(cred.uid == 0);

    /* Same principal, two acceptors, two identities. */
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "carol@CORP.LOCAL", 1301,
                                           1301, 0, NULL) == 0);
    CHECK(chimera_nfs_principal_map_upsert(ACC_B, "carol@CORP.LOCAL", 1302,
                                           1302, 0, NULL) == 0);
    chimera_nfs_gss_map_principal("carol@CORP.LOCAL", ACC_A, &cred);
    CHECK(cred.uid == 1301);
    chimera_nfs_gss_map_principal("carol@CORP.LOCAL", ACC_B, &cred);
    CHECK(cred.uid == 1302);

    /* An entry without an acceptor applies under any. */
    CHECK(chimera_nfs_principal_map_upsert(NULL, "dave@CORP.LOCAL", 1400, 1400,
                                           0, NULL) == 0);
    chimera_nfs_gss_map_principal("dave@CORP.LOCAL", ACC_B, &cred);
    CHECK(cred.uid == 1400);

    /* Map-only: anonymous unless mapped; uid 0 only from an entry. */
    chimera_nfs_principal_map_set_only(1);
    CHECK(chimera_nfs_principal_map_get_only());
    chimera_nfs_gss_map_principal("nfs/host@CORP.LOCAL", ACC_A, &cred);
    CHECK(cred.uid == CHIMERA_VFS_ANON_UID && cred.gid == CHIMERA_VFS_ANON_GID);
    chimera_nfs_gss_map_principal("root@CORP.LOCAL", ACC_A, &cred);
    CHECK(cred.uid == CHIMERA_VFS_ANON_UID);
    chimera_nfs_gss_map_principal("carol", ACC_A, &cred);
    CHECK(cred.uid == CHIMERA_VFS_ANON_UID);  /* no realm strip either way */
    CHECK(chimera_nfs_principal_map_upsert(ACC_A, "admin@CORP.LOCAL", 0, 0, 0,
                                           NULL) == 0);
    chimera_nfs_gss_map_principal("admin@CORP.LOCAL", ACC_A, &cred);
    CHECK(cred.uid == 0);
    chimera_nfs_gss_map_principal("carol@CORP.LOCAL", ACC_A, &cred);
    CHECK(cred.uid == 1301);

    chimera_nfs_principal_map_set_only(0);
    chimera_nfs_principal_map_clear();
    printf("ok: map_principal_rules\n");
} /* test_map_principal_rules */

/* Map-only with no entry for the client machine.  Without the mode, an AD
 * computer account ("NAME$@REALM") is resolved through whatever local
 * accounts the host has (nsswitch with winbind or sssd gave a real uid), and
 * a "host/..." principal is root by the slash rule.  With the mode every one
 * is anonymous with no groups, because the password database is not read. */
static void
map_only_check_anon(
    const char *principal,
    const char *acceptor)
{
    struct chimera_vfs_cred cred;

    memset(&cred, 0xA5, sizeof(cred));
    chimera_nfs_gss_map_principal(principal, acceptor, &cred);
    CHECK(cred.uid == CHIMERA_VFS_ANON_UID);
    CHECK(cred.gid == CHIMERA_VFS_ANON_GID);
    CHECK(cred.ngids == 0);
} /* map_only_check_anon */

static void
test_map_only_unmapped_machines(void)
{
    static const char       acc_a[] =
        "nfs/nfs.a.example@COMPANYA.COM";
    static const char       acc_c[] =
        "nfs/nfs.c.example@COMPANYC.COM";
    static const char       host_a[] =
        "host/client1.eng.companya.com@COMPANYA.COM";
    struct chimera_vfs_cred cred;

    /* Mode off: the slash rule makes the machine root. */
    chimera_nfs_principal_map_set_only(0);
    chimera_nfs_gss_map_principal(host_a, acc_a, &cred);
    CHECK(cred.uid == 0);

    /* A mapped user under the same acceptor, so the table is not empty. */
    CHECK(chimera_nfs_principal_map_upsert(acc_a, "alice@COMPANYA.COM", 1105,
                                           1105, 0, NULL) == 0);

    chimera_nfs_principal_map_set_only(1);
    map_only_check_anon("nfsclient$@COMPANYC.COM", acc_c);
    map_only_check_anon("CLIENT1$@COMPANYA.COM", acc_a);
    map_only_check_anon(host_a, acc_a);
    map_only_check_anon("nfsclient$@COMPANYC.COM", NULL);
    map_only_check_anon(host_a, NULL);

    chimera_nfs_principal_map_set_only(0);
    chimera_nfs_principal_map_clear();
    printf("ok: map_only_unmapped_machines\n");
} /* test_map_only_unmapped_machines */

/* Readers look up while the writer replaces and removes; run under ASan, a
 * reader touching a freed entry fails the test. */
static atomic_int stop_readers;

static void *
reader(void *arg)
{
    struct chimera_vfs_cred cred;
    long                    hits = 0;

    (void) arg;
    chimera_rcu_register_thread();
    while (!atomic_load(&stop_readers)) {
        if (chimera_nfs_principal_map_lookup(ACC_A, "hot@CORP.LOCAL", &cred)) {
            CHECK(cred.uid >= 5000 && cred.uid < 6000);
            CHECK(cred.gid == cred.uid);
            hits++;
        }
        chimera_rcu_quiescent();
    }
    chimera_rcu_unregister_thread();
    return (void *) hits;
} /* reader */

static void
test_concurrent_update(void)
{
    evpl_native_thread_t threads[4];
    int                  i;

    atomic_store(&stop_readers, 0);
    for (i = 0; i < 4; i++) {
        CHECK(evpl_native_thread_create(&threads[i], NULL, reader, NULL) == 0);
    }

    for (i = 0; i < 20000; i++) {
        uint32_t id = 5000 + (uint32_t) (i % 1000);

        CHECK(chimera_nfs_principal_map_upsert(ACC_A, "hot@CORP.LOCAL", id, id,
                                               0, NULL) == 0);
        if (i % 7 == 0) {
            CHECK(chimera_nfs_principal_map_remove(ACC_A, "hot@CORP.LOCAL") == 0);
        }
    }

    atomic_store(&stop_readers, 1);
    for (i = 0; i < 4; i++) {
        CHECK(evpl_native_thread_join(threads[i], NULL) == 0);
    }

    chimera_nfs_principal_map_clear();
    chimera_rcu_barrier();
    printf("ok: concurrent_update\n");
} /* test_concurrent_update */

int
main(void)
{
    test_lookup_exact();
    test_replace_and_remove();
    test_validation();
    test_no_fixed_limit();
    test_map_principal_rules();
    test_map_only_unmapped_machines();
    test_concurrent_update();

    printf("PASS: principal map\n");
    return 0;
} /* main */
