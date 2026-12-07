// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Drives smb_wbclient_identity_handler() directly: the two account keys, and
 * the user and group keys for accounts winbind can name, ones it can only
 * still map from its caches after a deletion, ones of a trusted domain it
 * cannot reach, and ones it drops mid-lookup.
 * wbclient_stub.c, exported from this executable, answers in place of
 * libwbclient, the same interposition smb2_wire_probe_wbstub uses.
 */

#include <stdio.h>
#include <string.h>

#include "server/smb/smb_wbclient.h"
#include "wbclient_stub.h"

static int failures;

#define CHECK(cond, what) \
        do { \
            if (!(cond)) { \
                fprintf(stderr, "FAIL: %s (%s:%d)\n", what, __FILE__, __LINE__); \
                failures++; \
            } \
        } while (0)

static enum chimera_vfs_identity_status
lookup_id(
    enum chimera_vfs_identity_key       key,
    uint32_t                            id,
    const char                         *name,
    struct chimera_vfs_identity_result *out)
{
    memset(out, 0, sizeof(*out));
    return smb_wbclient_identity_handler(key, id, name, out, NULL);
} /* lookup_id */

static enum chimera_vfs_identity_status
lookup(
    enum chimera_vfs_identity_key       key,
    const char                         *name,
    struct chimera_vfs_identity_result *out)
{
    return lookup_id(key, 0, name, out);
} /* lookup */

/* wbcLookupSid + wbcLookupName calls the stub has answered so far. */
static unsigned
lookups(void)
{
    return __atomic_load_n(&wbstub_lookup_calls, __ATOMIC_RELAXED);
} /* lookups */

static void
expect_account(
    const char                   *what,
    enum chimera_vfs_identity_key key,
    const char                   *in,
    const char                   *sid,
    const char                   *domain,
    const char                   *name,
    uint32_t                      type)
{
    struct chimera_vfs_identity_result out;
    enum chimera_vfs_identity_status   rc = lookup(key, in, &out);

    if (rc != CHIMERA_VFS_IDENTITY_OK ||
        strcmp(out.account.sid, sid) != 0 ||
        strcmp(out.account.domain, domain) != 0 ||
        strcmp(out.account.name, name) != 0 ||
        out.account.sid_type != type) {
        fprintf(stderr,
                "FAIL: %s: rc %d, got {%s, %s, %s, %u}\n", what, (int) rc,
                out.account.sid, out.account.domain, out.account.name,
                out.account.sid_type);
        failures++;
    }
} /* expect_account */

static void
expect_status(
    const char                      *what,
    enum chimera_vfs_identity_key    key,
    uint32_t                         id,
    const char                      *in,
    enum chimera_vfs_identity_status want)
{
    struct chimera_vfs_identity_result out;
    enum chimera_vfs_identity_status   rc = lookup_id(key, id, in, &out);

    if (rc != want) {
        fprintf(stderr, "FAIL: %s: rc %d, want %d\n", what, (int) rc, (int) want);
        failures++;
    }
} /* expect_status */

/* The key must resolve to a user record with exactly these fields. */
static void
expect_user(
    const char                   *what,
    enum chimera_vfs_identity_key key,
    uint32_t                      id,
    const char                   *in,
    uint32_t                      uid,
    uint32_t                      gid,
    const char                   *sid,
    const char                   *username)
{
    struct chimera_vfs_identity_result out;
    enum chimera_vfs_identity_status   rc = lookup_id(key, id, in, &out);

    if (rc != CHIMERA_VFS_IDENTITY_OK || out.is_group ||
        out.user.uid != uid || out.user.gid != gid ||
        strcmp(out.user.sid, sid) != 0 ||
        strcmp(out.user.username, username) != 0 ||
        out.user.username_len != (int) strlen(username)) {
        fprintf(stderr,
                "FAIL: %s: rc %d, is_group %d, got {uid %u, gid %u, %s, '%s' "
                "len %d}\n", what, (int) rc, out.is_group, out.user.uid,
                out.user.gid, out.user.sid, out.user.username,
                out.user.username_len);
        failures++;
    }
} /* expect_user */

int
main(void)
{
    struct chimera_vfs_identity_result out;
    unsigned                           before;

    expect_account("sid to account: user", CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT,
                   WBSTUB_USER_SID, WBSTUB_USER_SID, "WBSTUB", "testuser1", 1);
    expect_account("sid to account: group", CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT,
                   WBSTUB_GROUP_SID, WBSTUB_GROUP_SID, "WBSTUB",
                   "Domain Users", 2);
    expect_status("sid to account: unknown is not found",
                  CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT, 0, "S-1-5-21-1-2-3-4242",
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    expect_status("sid to account: winbind down is unavailable",
                  CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT, 0, WBSTUB_DOWN_SID,
                  CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    expect_status("sid to account: a sid winbind names as deleted is not "
                  "found",
                  CHIMERA_VFS_IDENTITY_SID_TO_ACCOUNT, 0, WBSTUB_TOMB_SID,
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);

    expect_account("name to account: domain\\name",
                   CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT, "WBSTUB\\user1002",
                   "S-1-5-21-1-2-3-1002", "WBSTUB", "user1002", 1);
    CHECK(strcmp(wbstub_last_lookup_domain, "WBSTUB") == 0 &&
          strcmp(wbstub_last_lookup_name, "user1002") == 0,
          "the domain is split off before winbind sees it");
    expect_account("name to account: bare name",
                   CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT, "user1002",
                   "S-1-5-21-1-2-3-1002", "WBSTUB", "user1002", 1);
    expect_account("name to account: mixed case",
                   CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT, "wbstub\\USER1002",
                   "S-1-5-21-1-2-3-1002", "WBSTUB", "user1002", 1);
    expect_account("name to account: group",
                   CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT, "Domain Users",
                   WBSTUB_GROUP_SID, "WBSTUB", "Domain Users", 2);
    expect_status("name to account: unknown is not found",
                  CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT, 0, "WBSTUB\\nosuch",
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);

    /* Winbind named a SID for the name and then cannot name that SID: the
     * lookup did not finish, which says nothing about the name. */
    expect_status("name to account: a sid winbind cannot name back is "
                  "unavailable, not an unknown name",
                  CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT, 0,
                  "WBSTUB\\" WBSTUB_HALF_NAME,
                  CHIMERA_VFS_IDENTITY_UNAVAILABLE);

    /* For winbind's own domains a user answer comes only from an account
     * winbind names now; every user answer carries a name. */
    expect_user("by-sid: a live user with no passwd entry is named from "
                "winbind's lookup",
                CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_USER_SID,
                WBSTUB_UID, WBSTUB_UID, WBSTUB_USER_SID, "WBSTUB\\testuser1");
    expect_status("by-sid: a deleted user who logged on is not found",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_GONE_SID,
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    expect_status("by-sid: a deleted user who never logged on is not found",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_UNSEEN_SID,
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    expect_status("by-sid: an unknown sid is not found",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, "S-1-5-21-1-2-3-4242",
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    expect_status("by-sid: winbind down at the lookup is unavailable",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_DOWN_SID,
                  CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    expect_status("by-sid: winbind down at the passwd lookup is unavailable",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_PWDOWN_SID,
                  CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    /* Winbind names the SID, as a deleted account, while the idmap still
     * maps it. */
    expect_status("by-sid: a sid winbind names as deleted is not found",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_TOMB_SID,
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    /* Winbind answers the lookup and then stops answering: the idmap's
     * failure says nothing about the account. */
    __atomic_store_n(&wbstub_sid_to_uid_down, 1, __ATOMIC_RELEASE);
    expect_status("by-sid: winbind down at the idmap after a failed lookup "
                  "is unavailable",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_GONE_SID,
                  CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    __atomic_store_n(&wbstub_sid_to_uid_down, 0, __ATOMIC_RELEASE);

    expect_user("by-uid: a live user with no passwd entry is named from "
                "winbind's lookup",
                CHIMERA_VFS_IDENTITY_BY_UID, WBSTUB_UID, NULL,
                WBSTUB_UID, WBSTUB_UID, WBSTUB_USER_SID, "WBSTUB\\testuser1");
    expect_status("by-uid: a deleted user who never logged on is not found",
                  CHIMERA_VFS_IDENTITY_BY_UID, WBSTUB_UNSEEN_UID, NULL,
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    expect_status("by-uid: a user winbind names as deleted is not found",
                  CHIMERA_VFS_IDENTITY_BY_UID, WBSTUB_TOMB_UID, NULL,
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    /* By design: a deleted user's files keep showing its SID as the owner,
     * from winbind's idmap and netsamlogon caches, at no extra lookup. */
    before = lookups();
    expect_user("by-uid: a deleted user who logged on keeps its sid and "
                "passwd name",
                CHIMERA_VFS_IDENTITY_BY_UID, WBSTUB_GONE_UID, NULL,
                WBSTUB_GONE_UID, WBSTUB_GID, WBSTUB_GONE_SID,
                WBSTUB_GONE_PWNAME);
    CHECK(lookups() == before,
          "by-uid with a passwd entry makes no winbind lookup");

    /* Winbind looks up a trusted domain's SIDs through its own controller,
     * so a failed lookup there cannot tell a deleted account from a
     * controller nobody can reach, and pinging winbind's own controller says
     * nothing about it.  The SID resolves from the uid the idmap maps it to,
     * so a DENY naming a live user keeps applying to that user. */
    expect_user("by-sid: a trusted-domain user winbind cannot name resolves "
                "from its uid",
                CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_TRUST_SID,
                WBSTUB_TRUST_UID, WBSTUB_GID, WBSTUB_TRUST_SID,
                WBSTUB_TRUST_PWNAME);
    expect_user("by-sid: a trusted-domain user with no passwd entry is named "
                "by its sid",
                CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_TRUST_NOPW_SID,
                WBSTUB_TRUST_NOPW_UID, WBSTUB_TRUST_NOPW_UID,
                WBSTUB_TRUST_NOPW_SID, WBSTUB_TRUST_NOPW_SID);
    expect_user("by-uid: a trusted-domain user with no passwd entry is named "
                "by its sid",
                CHIMERA_VFS_IDENTITY_BY_UID, WBSTUB_TRUST_NOPW_UID, NULL,
                WBSTUB_TRUST_NOPW_UID, WBSTUB_TRUST_NOPW_UID,
                WBSTUB_TRUST_NOPW_SID, WBSTUB_TRUST_NOPW_SID);
    /* The host's own passdb answers for itself: no controller stands between
     * winbind and it. */
    expect_status("by-sid: a deleted account of the host's own passdb is not "
                  "found",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_LOCALGONE_SID,
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);

    /* libwbclient reports a domain controller winbind cannot reach exactly
     * like an account that does not exist.  For a SID the idmap still maps,
     * that answer stands only while the controller can be reached. */
    __atomic_store_n(&wbstub_dc_down, 1, __ATOMIC_RELEASE);
    expect_status("by-sid: a mapped sid winbind cannot name is unavailable "
                  "while its DC is unreachable",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_GONE_SID,
                  CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    expect_status("by-uid: a user winbind cannot name is unavailable while "
                  "its DC is unreachable",
                  CHIMERA_VFS_IDENTITY_BY_UID, WBSTUB_UNSEEN_UID, NULL,
                  CHIMERA_VFS_IDENTITY_UNAVAILABLE);
    expect_status("by-sid: an unmapped unknown sid stays not found while the "
                  "DC is unreachable",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, "S-1-5-21-1-2-3-4242",
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    expect_user("by-sid: a trusted-domain user still resolves from its uid "
                "while winbind's own DC is unreachable",
                CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_TRUST_SID,
                WBSTUB_TRUST_UID, WBSTUB_GID, WBSTUB_TRUST_SID,
                WBSTUB_TRUST_PWNAME);
    /* The ping goes to the SID's own domain: the host's passdb answers it
     * whether or not the joined domain's controller can be reached. */
    expect_status("by-sid: a deleted account of the host's own passdb is not "
                  "found while the joined domain's DC is unreachable",
                  CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_LOCALGONE_SID,
                  CHIMERA_VFS_IDENTITY_NOT_FOUND);
    __atomic_store_n(&wbstub_dc_down, 0, __ATOMIC_RELEASE);

    /* A failed lookup is taken as a deletion only for a domain winbind names
     * as its own.  When it can name none, a mapped SID resolves from its uid,
     * as a trusted domain's does. */
    __atomic_store_n(&wbstub_domain_info_down, 1, __ATOMIC_RELEASE);
    expect_user("by-sid: a mapped sid resolves from its uid while winbind "
                "cannot name its own domain",
                CHIMERA_VFS_IDENTITY_BY_SID, 0, WBSTUB_GONE_SID,
                WBSTUB_GONE_UID, WBSTUB_GID, WBSTUB_GONE_SID,
                WBSTUB_GONE_PWNAME);
    __atomic_store_n(&wbstub_domain_info_down, 0, __ATOMIC_RELEASE);

    before = lookups();
    expect_user("by-name: a user with no passwd entry keeps the caller's name",
                CHIMERA_VFS_IDENTITY_BY_NAME, 0, "testuser1",
                WBSTUB_UID, WBSTUB_UID, WBSTUB_USER_SID, "testuser1");
    CHECK(lookups() == before + 1, "by-name makes exactly one winbind lookup");

    CHECK(lookup(CHIMERA_VFS_IDENTITY_BY_SID, WBSTUB_GROUP_SID, &out) ==
          CHIMERA_VFS_IDENTITY_OK && out.is_group == 1 &&
          out.group.gid == WBSTUB_GID,
          "by-sid still yields a group record for a group sid");

    CHECK(wbstub_lookup_calls > 0, "the stub counted lookups");

    if (failures) {
        fprintf(stderr, "%d failure(s)\n", failures);
        return 1;
    }
    printf("wbstub_account_test: ok\n");
    return 0;
} /* main */
