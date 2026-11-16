// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */
#undef NDEBUG
#include <assert.h>

#include "vfs/vfs.h"
#include "vfs/sdk/vfs_acl.h"
#include "vfs/sdk/vfs_acl_serialize.h"
#include "vfs/sdk/vfs_sid.h"
#include "vfs/sdk/vfs_access.h"
#include "vfs/sdk/vfs_attrs.h"
#include "vfs/sdk/vfs_cred.h"

#define TEST_PASS(name) fprintf(stderr, "  PASS: %s\n", name)

#define ACL_BUF(name, n)                                              \
        uint8_t name ## _storage[sizeof(struct chimera_acl) +         \
                                 (n) * sizeof(struct chimera_ace)];   \
        struct chimera_acl *name = (struct chimera_acl *) name ## _storage

static struct chimera_vfs_cred
mkcred(
    uint32_t uid,
    uint32_t gid)
{
    struct chimera_vfs_cred c;

    chimera_vfs_cred_init_unix(&c, uid, gid, 0, NULL);
    return c;
} /* mkcred */

/*
 * mode -> ACL -> mode must round-trip exactly for all 512 permission patterns.
 */
static void
test_mode_roundtrip(void)
{
    for (uint32_t mode = 0; mode <= 0777; mode++) {
        ACL_BUF(acl, 8);
        int      n = chimera_acl_from_mode(mode, acl, 8);
        uint32_t out;

        assert(n >= 3);
        out = chimera_acl_to_mode(acl);
        assert(out == mode);
    }
    TEST_PASS("mode<->ACL round-trips for all 0..0777");
} /* test_mode_roundtrip */

/*
 * Cumulative-grant trap: mode 0604 (owner rw, group ---, other r).  The group
 * member must NOT inherit the EVERYONE@ read grant.
 */
static void
test_cumulative_deny(void)
{
    ACL_BUF(acl, 8);
    struct chimera_vfs_cred owner  = mkcred(1000, 2000);
    struct chimera_vfs_cred grpmbr = mkcred(1001, 2000);
    struct chimera_vfs_cred other  = mkcred(1002, 2002);
    uint32_t                g;

    chimera_acl_from_mode(0604, acl, 8);

    /* owner can read+write */
    g = chimera_acl_access_check(acl, 0604, 1000, 2000, &owner,
                                 CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA, 0);
    assert(g == (CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA));

    /* group member: owning group has no bits -> read must be denied even though
     * EVERYONE@ grants read */
    g = chimera_acl_access_check(acl, 0604, 1000, 2000, &grpmbr,
                                 CHIMERA_ACE_READ_DATA, 0);
    assert(g == 0);

    /* an unrelated user falls through to EVERYONE@ and may read */
    g = chimera_acl_access_check(acl, 0604, 1000, 2000, &other,
                                 CHIMERA_ACE_READ_DATA, 0);
    assert(g == CHIMERA_ACE_READ_DATA);

    TEST_PASS("cumulative-grant DENY prevents group over-grant (0604)");
} /* test_cumulative_deny */

/* NULL ACL falls back to mode-bit evaluation. */
static void
test_null_acl_modecheck(void)
{
    struct chimera_vfs_cred owner = mkcred(1000, 2000);
    struct chimera_vfs_cred other = mkcred(1002, 2002);
    uint32_t                g;

    g = chimera_acl_access_check(NULL, 0600, 1000, 2000, &owner,
                                 CHIMERA_ACE_WRITE_DATA, 0);
    assert(g == CHIMERA_ACE_WRITE_DATA);

    g = chimera_acl_access_check(NULL, 0600, 1000, 2000, &other,
                                 CHIMERA_ACE_READ_DATA, 0);
    assert(g == 0);

    TEST_PASS("NULL ACL falls back to mode bits");
} /* test_null_acl_modecheck */

/* Root bypasses ACL evaluation. */
static void
test_root_bypass(void)
{
    ACL_BUF(acl, 8);
    struct chimera_vfs_cred root = mkcred(0, 0);
    uint32_t                req  = CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA;
    uint32_t                g;

    chimera_acl_from_mode(0000, acl, 8);
    g = chimera_acl_access_check(acl, 0000, 1000, 2000, &root, req, 0);
    assert(g == req);

    TEST_PASS("root bypasses ACL");
} /* test_root_bypass */

/* An explicit DENY ACE before an ALLOW wins for the overlapping bits. */
static void
test_explicit_deny_precedence(void)
{
    ACL_BUF(acl, 4);
    struct chimera_vfs_cred user = mkcred(1500, 3000);
    uint32_t                g;

    acl->ctrl_flags = 0;
    acl->num_aces   = 2;

    acl->aces[0].type        = CHIMERA_ACE_DENIED;
    acl->aces[0].flags       = 0;
    acl->aces[0].access_mask = CHIMERA_ACE_WRITE_DATA;
    acl->aces[0].who.type    = CHIMERA_PRINCIPAL_USER;
    acl->aces[0].who.id      = 1500;

    acl->aces[1].type        = CHIMERA_ACE_ALLOWED;
    acl->aces[1].flags       = 0;
    acl->aces[1].access_mask = CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA;
    acl->aces[1].who.type    = CHIMERA_PRINCIPAL_USER;
    acl->aces[1].who.id      = 1500;

    g = chimera_acl_access_check(acl, 0, 1, 1, &user,
                                 CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA, 0);
    assert(g == CHIMERA_ACE_READ_DATA); /* write denied, read allowed */

    TEST_PASS("explicit ordered DENY beats later ALLOW");
} /* test_explicit_deny_precedence */

static void
set_ace(
    struct chimera_ace *ace,
    uint32_t            type,
    uint32_t            mask,
    uint32_t            who_type,
    uint64_t            who)
{
    memset(ace, 0, sizeof(*ace));
    ace->type        = type;
    ace->access_mask = mask;
    ace->who.type    = who_type;
    if (who_type == CHIMERA_PRINCIPAL_SPECIAL) {
        ace->who.special = who;
    } else {
        ace->who.id = who;
    }
} /* set_ace */

/* The masks an SMB client stores for a generic read or write ACE (smbcacls
 * "R" and "W"): FILE_GENERIC_READ and FILE_GENERIC_WRITE.  Both carry
 * READ_CONTROL. */
#define TEST_FILE_GENERIC_READ  0x00120089
#define TEST_FILE_GENERIC_WRITE 0x00120116

/*
 * MS-DTYP 2.5.3.2: the owner holds READ_CONTROL and WRITE_DAC before the DACL
 * is walked, so no DENY ACE removes them; an OWNER RIGHTS ACE withdraws them
 * (the owner then keeps READ_CONTROL only through the baseline, unless a DENY
 * removes it).  DELETE is not an owner right and stays deniable.
 */
static void
test_owner_rights_survive_deny(void)
{
    ACL_BUF(acl, 4);
    struct chimera_vfs_cred owner  = mkcred(1000, 2000);
    struct chimera_vfs_cred other  = mkcred(1500, 3000);
    uint32_t                rights = CHIMERA_ACE_READ_ACL | CHIMERA_ACE_WRITE_ACL;
    uint32_t                all    = CHIMERA_ACE_MASK_ALL;
    uint32_t                g;

    acl->ctrl_flags = 0;

    /* A generic-read deny against the owner, asked with the full mask as SMB
     * CREATE asks. */
    acl->num_aces = 2;
    set_ace(&acl->aces[0], CHIMERA_ACE_DENIED, TEST_FILE_GENERIC_READ,
            CHIMERA_PRINCIPAL_USER, 1000);
    set_ace(&acl->aces[1], CHIMERA_ACE_ALLOWED, all,
            CHIMERA_PRINCIPAL_SPECIAL, CHIMERA_WHO_EVERYONE);

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner, all, 0);
    assert(g == ((all & ~TEST_FILE_GENERIC_READ) | rights));   /* 0xf0176 */

    /* The same with a generic-write deny. */
    set_ace(&acl->aces[0], CHIMERA_ACE_DENIED, TEST_FILE_GENERIC_WRITE,
            CHIMERA_PRINCIPAL_USER, 1000);

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner, all, 0);
    assert(g == ((all & ~TEST_FILE_GENERIC_WRITE) | rights));  /* 0xf00e9 */

    /* The deny alone, with no ALLOW ACE: the owner keeps the owner rights and
     * the deniable implicit rights the deny leaves (DELETE, READ_ATTRIBUTES). */
    acl->num_aces = 1;

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner, all, 0);
    assert(g == (rights | CHIMERA_ACE_DELETE |
                 CHIMERA_ACE_READ_ATTRIBUTES));                   /* 0x70080 */

    acl->num_aces = 2;

    /* A deny of exactly the owner rights, through the OWNER@ special. */
    set_ace(&acl->aces[0], CHIMERA_ACE_DENIED, rights,
            CHIMERA_PRINCIPAL_SPECIAL, CHIMERA_WHO_OWNER);

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner, rights, 0);
    assert(g == rights);

    /* Another user under an EVERYONE@ deny of the rights keeps none of them. */
    set_ace(&acl->aces[0], CHIMERA_ACE_DENIED, rights,
            CHIMERA_PRINCIPAL_SPECIAL, CHIMERA_WHO_EVERYONE);

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &other, rights, 0);
    assert(g == 0);

    /* DELETE is not an owner right: a DENY of it holds against the owner. */
    set_ace(&acl->aces[0], CHIMERA_ACE_DENIED, CHIMERA_ACE_DELETE,
            CHIMERA_PRINCIPAL_USER, 1000);

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner,
                                 CHIMERA_ACE_DELETE, 0);
    assert(g == 0);

    /* An OWNER RIGHTS ACE withdraws the implicit rights, and the deny covers
     * the baseline READ_CONTROL, so it holds. */
    acl->num_aces = 3;
    set_ace(&acl->aces[0], CHIMERA_ACE_DENIED, rights,
            CHIMERA_PRINCIPAL_USER, 1000);
    set_ace(&acl->aces[1], CHIMERA_ACE_ALLOWED, CHIMERA_ACE_PERM_R,
            CHIMERA_PRINCIPAL_SPECIAL, CHIMERA_WHO_OWNER_RIGHTS);
    set_ace(&acl->aces[2], CHIMERA_ACE_ALLOWED, all,
            CHIMERA_PRINCIPAL_SPECIAL, CHIMERA_WHO_EVERYONE);

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner, rights, 0);
    assert(g == 0);

    TEST_PASS("owner keeps READ_CONTROL/WRITE_DAC under a DENY unless OWNER RIGHTS");
} /* test_owner_rights_survive_deny */

/* An INHERIT_ONLY OWNER RIGHTS ACE does not apply to the object it sits on, so
 * it leaves the owner rights in place there. */
static void
test_owner_rights_inherit_only(void)
{
    ACL_BUF(acl, 4);
    struct chimera_vfs_cred owner  = mkcred(1000, 2000);
    uint32_t                rights = CHIMERA_ACE_READ_ACL | CHIMERA_ACE_WRITE_ACL;
    uint32_t                g;

    acl->ctrl_flags = 0;
    acl->num_aces   = 3;
    set_ace(&acl->aces[0], CHIMERA_ACE_ALLOWED, CHIMERA_ACE_PERM_R,
            CHIMERA_PRINCIPAL_SPECIAL, CHIMERA_WHO_OWNER_RIGHTS);
    acl->aces[0].flags = CHIMERA_ACE_FLAG_FILE_INHERIT |
        CHIMERA_ACE_FLAG_DIR_INHERIT |
        CHIMERA_ACE_FLAG_INHERIT_ONLY;
    set_ace(&acl->aces[1], CHIMERA_ACE_DENIED, CHIMERA_ACE_WRITE_ACL,
            CHIMERA_PRINCIPAL_SPECIAL, CHIMERA_WHO_OWNER);
    set_ace(&acl->aces[2], CHIMERA_ACE_ALLOWED, CHIMERA_ACE_MASK_ALL,
            CHIMERA_PRINCIPAL_SPECIAL, CHIMERA_WHO_EVERYONE);

    /* The owner keeps WRITE_DAC on the directory despite the deny. */
    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner,
                                 CHIMERA_ACE_WRITE_ACL, 1);
    assert(g == CHIMERA_ACE_WRITE_ACL);

    /* And both owner rights under a deny of both. */
    set_ace(&acl->aces[1], CHIMERA_ACE_DENIED, rights,
            CHIMERA_PRINCIPAL_USER, 1000);

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner, rights, 1);
    assert(g == rights);

    /* Without INHERIT_ONLY the OWNER RIGHTS ACE applies, and the deny holds. */
    acl->aces[0].flags = 0;

    g = chimera_acl_access_check(acl, 0, 1000, 2000, &owner, rights, 1);
    assert(g == 0);

    TEST_PASS("an INHERIT_ONLY OWNER RIGHTS ACE leaves the owner rights in place");
} /* test_owner_rights_inherit_only */

/* chmod preserves named ACEs and regenerates special-who from the new mode. */
static void
test_chmod_preserves_named(void)
{
    ACL_BUF(in, 8);
    ACL_BUF(out, 16);
    struct chimera_vfs_cred named = mkcred(4000, 5000);
    int                     n;
    uint32_t                g;

    /* Build: named-user 4000 ALLOW write, then mode 0700 ACL. */
    in->ctrl_flags          = 0;
    in->aces[0].type        = CHIMERA_ACE_ALLOWED;
    in->aces[0].flags       = 0;
    in->aces[0].access_mask = CHIMERA_ACE_WRITE_DATA;
    in->aces[0].who.type    = CHIMERA_PRINCIPAL_USER;
    in->aces[0].who.id      = 4000;
    in->num_aces            = 1;

    n = chimera_acl_chmod(in, 0640, out, 16);
    assert(n > 1);

    /* named user still has its explicit write grant */
    g = chimera_acl_access_check(out, 0640, 1, 2, &named,
                                 CHIMERA_ACE_WRITE_DATA, 0);
    assert(g == CHIMERA_ACE_WRITE_DATA);

    /* and the new mode is reflected */
    assert(chimera_acl_to_mode(out) == 0640);

    TEST_PASS("chmod preserves named ACEs, regenerates special-who");
} /* test_chmod_preserves_named */

/*
 * Every entry chimera_acl_from_mode() emits, for every mode, is recognised as
 * mode-derived; an entry with any other mask, any flag or another principal is
 * not.
 */
static void
test_ace_is_from_mode(void)
{
    ACL_BUF(acl, 8);
    struct chimera_ace ace;

    for (uint32_t mode = 0; mode <= 0777; mode++) {
        int n = chimera_acl_from_mode(mode, acl, 8);

        assert(n >= 3);
        for (int i = 0; i < n; i++) {
            assert(chimera_ace_is_from_mode(&acl->aces[i]));
        }
    }

    /* 0604: OWNER@ allow rw, GROUP@ allow, GROUP@ deny r, EVERYONE@ allow r. */
    assert(chimera_acl_from_mode(0604, acl, 8) == 4);
    assert(acl->aces[2].type == CHIMERA_ACE_DENIED);

    /* A grant beyond the mode's: SYNCHRONIZE, as a Windows-written entry
     * carries it. */
    ace              = acl->aces[3];
    ace.access_mask |= CHIMERA_ACE_SYNCHRONIZE;
    assert(!chimera_ace_is_from_mode(&ace));

    /* Part of a permission class: WRITE_DATA without APPEND_DATA. */
    ace              = acl->aces[3];
    ace.access_mask |= CHIMERA_ACE_WRITE_DATA;
    assert(!chimera_ace_is_from_mode(&ace));

    /* The owner's extra rights on another principal, or missing on OWNER@. */
    ace              = acl->aces[3];
    ace.access_mask |= CHIMERA_ACE_WRITE_ATTRIBUTES;
    assert(!chimera_ace_is_from_mode(&ace));
    ace              = acl->aces[0];
    ace.access_mask &= ~CHIMERA_ACE_WRITE_OWNER;
    assert(!chimera_ace_is_from_mode(&ace));

    /* An inheritance flag. */
    ace       = acl->aces[3];
    ace.flags = CHIMERA_ACE_FLAG_FILE_INHERIT;
    assert(!chimera_ace_is_from_mode(&ace));

    /* A deny of anything but whole permission classes, an empty deny, and a
     * deny on EVERYONE@, which the mode never makes. */
    ace              = acl->aces[2];
    ace.access_mask |= CHIMERA_ACE_READ_ATTRIBUTES;
    assert(!chimera_ace_is_from_mode(&ace));
    ace.access_mask = 0;
    assert(!chimera_ace_is_from_mode(&ace));
    ace             = acl->aces[2];
    ace.who.special = CHIMERA_WHO_EVERYONE;
    assert(!chimera_ace_is_from_mode(&ace));

    /* A named user with a mode-shaped mask. */
    ace          = acl->aces[3];
    ace.who.type = CHIMERA_PRINCIPAL_USER;
    ace.who.id   = 1000;
    assert(!chimera_ace_is_from_mode(&ace));

    TEST_PASS("mode-derived entries are recognised by their shape");
} /* test_ace_is_from_mode */

/* Inheritance: a FILE_INHERIT ACE lands as an effective ACE on a new file. */
static void
test_inherit_file(void)
{
    ACL_BUF(parent, 4);
    ACL_BUF(child, 8);
    struct chimera_vfs_cred user = mkcred(7000, 8000);
    int                     n;
    uint32_t                g;

    /* Auto-inherited parent: the materialised child ACEs are marked INHERITED. */
    parent->ctrl_flags    = CHIMERA_ACL_CTRL_AUTO_INHERITED;
    parent->aces[0].type  = CHIMERA_ACE_ALLOWED;
    parent->aces[0].flags = CHIMERA_ACE_FLAG_FILE_INHERIT |
        CHIMERA_ACE_FLAG_DIR_INHERIT;
    parent->aces[0].access_mask = CHIMERA_ACE_READ_DATA;
    parent->aces[0].who.type    = CHIMERA_PRINCIPAL_USER;
    parent->aces[0].who.id      = 7000;
    parent->num_aces            = 1;

    n = chimera_acl_inherit(parent, 0 /* file */, 0644, child, 8);
    assert(n == 1);
    /* On a file the inheritance flags are stripped; INHERITED is set because the
     * parent DACL is in auto-inherit mode. */
    assert(!(child->aces[0].flags & CHIMERA_ACE_FLAG_INHERIT_MASK));
    assert(child->aces[0].flags & CHIMERA_ACE_FLAG_INHERITED);

    g = chimera_acl_access_check(child, 0, 1, 2, &user,
                                 CHIMERA_ACE_READ_DATA, 0);
    assert(g == CHIMERA_ACE_READ_DATA);

    TEST_PASS("FILE_INHERIT ACE becomes effective on a new file");
} /* test_inherit_file */

/* No inheritable ACEs -> inherit yields nothing (the caller seeds a default). */
static void
test_inherit_fallback(void)
{
    ACL_BUF(parent, 4);
    ACL_BUF(child, 8);
    int n;

    /* parent ACE is CONTAINER_INHERIT only; a new file inherits nothing. */
    parent->ctrl_flags          = 0;
    parent->aces[0].type        = CHIMERA_ACE_ALLOWED;
    parent->aces[0].flags       = CHIMERA_ACE_FLAG_DIR_INHERIT;
    parent->aces[0].access_mask = CHIMERA_ACE_READ_DATA;
    parent->aces[0].who.type    = CHIMERA_PRINCIPAL_SPECIAL;
    parent->aces[0].who.special = CHIMERA_WHO_EVERYONE;
    parent->num_aces            = 1;

    /* chimera_acl_inherit returns 0 when nothing is inheritable; the create
     * path is responsible for seeding a default ACL in that case. */
    n = chimera_acl_inherit(parent, 0 /* file */, 0640, child, 8);
    assert(n == 0);

    TEST_PASS("inherit yields no ACEs when nothing is inheritable");
} /* test_inherit_fallback */

/* Serialize -> deserialize must reproduce the ACL byte-for-byte.  Zero the
 * backing storage first: struct chimera_ace/chimera_principal carry interior
 * padding that field assignments don't write, so a raw memcmp would otherwise
 * compare uninitialised stack bytes (which differ under -O2). */
static void
test_serialize_roundtrip(void)
{
    ACL_BUF(acl, 8);
    ACL_BUF(back, 8);
    uint8_t buf[256];
    int     len, n;

    memset(acl_storage, 0, sizeof(acl_storage));
    memset(back_storage, 0, sizeof(back_storage));

    chimera_acl_from_mode(0751, acl, 8);
    acl->ctrl_flags = CHIMERA_ACL_CTRL_PROTECTED;

    len = chimera_acl_serialize(acl, buf, sizeof(buf));
    assert(len > 0);
    assert((size_t) len == chimera_acl_serialized_size(acl));

    n = chimera_acl_deserialize(buf, len, back, 8);
    assert(n == acl->num_aces);
    assert(back->ctrl_flags == acl->ctrl_flags);
    assert(memcmp(acl->aces, back->aces,
                  acl->num_aces * sizeof(struct chimera_ace)) == 0);

    /* too-small output buffer is rejected */
    assert(chimera_acl_deserialize(buf, len, back, 1) == -1);
    /* truncated input is rejected */
    assert(chimera_acl_deserialize(buf, 3, back, 8) == -1);

    /* v2: an ACE carrying a native SID round-trips byte-for-byte, and the
     * presence of any SID selects the version-2 encoding. */
    {
        struct chimera_sid sid;

        memset(acl_storage, 0, sizeof(acl_storage));
        memset(back_storage, 0, sizeof(back_storage));
        assert(chimera_sid_from_str(&sid, "S-1-5-21-7-8-9-1001") == 0);
        acl->num_aces            = 2;
        acl->ctrl_flags          = CHIMERA_ACL_CTRL_AUTO_INHERITED;
        acl->aces[0].type        = CHIMERA_ACE_ALLOWED;
        acl->aces[0].flags       = CHIMERA_ACE_FLAG_FILE_INHERIT;
        acl->aces[0].access_mask = CHIMERA_ACE_READ_DATA;
        acl->aces[0].who.type    = CHIMERA_PRINCIPAL_SID;
        acl->aces[0].who.sid     = sid;
        acl->aces[1].type        = CHIMERA_ACE_DENIED;
        acl->aces[1].flags       = 0;
        acl->aces[1].access_mask = CHIMERA_ACE_WRITE_DATA;
        acl->aces[1].who.type    = CHIMERA_PRINCIPAL_USER;
        acl->aces[1].who.id      = 4000;
        acl->aces[1].who.sid     = sid;

        len = chimera_acl_serialize(acl, buf, sizeof(buf));
        assert(len > 0);
        assert((size_t) len == chimera_acl_serialized_size(acl));
        assert(buf[0] == 2); /* version 2 because a SID is present */
        n = chimera_acl_deserialize(buf, len, back, 8);
        assert(n == 2);
        assert(back->ctrl_flags == acl->ctrl_flags);
        assert(memcmp(acl->aces, back->aces, 2 * sizeof(struct chimera_ace)) == 0);
        /* a truncated SID trailer is rejected */
        assert(chimera_acl_deserialize(buf, len - 1, back, 8) == -1);
    }

    /* v1 is still emitted when no ACE carries a SID, so an older binary
     * reading a volume written by this one sees what it always did. */
    memset(acl_storage, 0, sizeof(acl_storage));
    memset(back_storage, 0, sizeof(back_storage));
    chimera_acl_from_mode(0644, acl, 8);
    len = chimera_acl_serialize(acl, buf, sizeof(buf));
    assert(len > 0);
    assert(buf[0] == 1);
    assert((size_t) len == chimera_acl_serialized_size(acl));
    assert(chimera_acl_deserialize(buf, len, back, 8) == acl->num_aces);
    assert(memcmp(acl->aces, back->aces,
                  acl->num_aces * sizeof(struct chimera_ace)) == 0);

    /* A hand-built v1 blob (as persisted by pre-SID releases) decodes with
     * the SID absent on every ACE. */
    {
        static const uint8_t v1[] = {
            1,    /* version                              */
            0x01, 0x00, /* ctrl_flags = PROTECTED               */
            0x01, 0x00, /* num_aces = 1                         */
            0x00, 0x00, /* type = ALLOWED                       */
            0x00, 0x00, /* flags                                */
            0x01, 0x00, 0x00, 0x00, /* access_mask = READ_DATA              */
            0x00, /* principal type = USER                */
            0x00, /* special                              */
            0xe8, 0x03, 0x00, 0x00, /* id = 1000                            */
        };

        memset(back_storage, 0, sizeof(back_storage));
        n = chimera_acl_deserialize(v1, sizeof(v1), back, 8);
        assert(n == 1);
        assert(back->ctrl_flags == CHIMERA_ACL_CTRL_PROTECTED);
        assert(back->aces[0].who.type == CHIMERA_PRINCIPAL_USER);
        assert(back->aces[0].who.id == 1000);
        assert(!chimera_sid_present(&back->aces[0].who.sid));
    }

    TEST_PASS("serialize/deserialize round-trips, rejects bad input");
} /* test_serialize_roundtrip */

/* The central VFS gate: who must the engine enforce, and does it allow/deny. */
static void
test_gate(void)
{
    struct chimera_vfs_cred  owner = mkcred(1000, 2000);
    struct chimera_vfs_cred  other = mkcred(1002, 2002);
    struct chimera_vfs_cred  root  = mkcred(0, 0);
    struct chimera_vfs_cred  none;
    struct chimera_vfs_attrs attr;

    /* gate_needed: a backend that delegates DAC is never engine-enforced. */
    assert(chimera_vfs_gate_needed(CHIMERA_VFS_CAP_DELEGATES_DAC, &owner) == 0);
    /* nor are exempt credentials, even on an engine-authoritative backend. */
    chimera_vfs_cred_init_unix(&none, 0, 0, 0, NULL);
    none.flavor = CHIMERA_VFS_AUTH_NONE;
    assert(chimera_vfs_gate_needed(0, &none) == 0);
    assert(chimera_vfs_gate_needed(0, &root) == 0);
    /* a non-root identity on a non-delegating backend must be enforced. */
    assert(chimera_vfs_gate_needed(0, &owner) == 1);

    /* gate: an empty requirement is always allowed (no-op mutation). */
    memset(&attr, 0, sizeof(attr));
    attr.va_set_mask = CHIMERA_VFS_ATTR_MODE | CHIMERA_VFS_ATTR_UID | CHIMERA_VFS_ATTR_GID;
    attr.va_mode     = 0700;
    attr.va_uid      = 1000;
    attr.va_gid      = 2000;
    assert(chimera_vfs_gate(&attr, &owner, 0) == CHIMERA_VFS_OK);

    /* the owner holds WRITE_ACL implicitly (may rewrite the DACL / chmod) ... */
    assert(chimera_vfs_gate(&attr, &owner, CHIMERA_ACE_WRITE_ACL) == CHIMERA_VFS_OK);
    /* ... but NOT WRITE_OWNER without an explicit grant (no implicit chown). */
    assert(chimera_vfs_gate(&attr, &owner, CHIMERA_ACE_WRITE_OWNER) == CHIMERA_VFS_EACCES);
    /* a non-owner with no ACE gets neither. */
    assert(chimera_vfs_gate(&attr, &other, CHIMERA_ACE_WRITE_ACL) == CHIMERA_VFS_EACCES);

    TEST_PASS("gate: enforcement scoping + owner-implicit WRITE_ACL, not WRITE_OWNER");
} /* test_gate */

/*
 * gate_attrs_missing names exactly the attrs a gate evaluates: mode, uid and
 * gid always, plus the ACL for a backend whose ACL (not its mode) is
 * authoritative.  Anything else in the mask is irrelevant to it.
 */
static void
test_gate_attrs_missing(void)
{
    struct chimera_vfs_attrs attr;
    const uint64_t           stat3 = CHIMERA_VFS_ATTR_MODE |
        CHIMERA_VFS_ATTR_UID | CHIMERA_VFS_ATTR_GID;

    memset(&attr, 0, sizeof(attr));

    /* A mode-authoritative backend needs mode/uid/gid and nothing else. */
    attr.va_set_mask = stat3;
    assert(chimera_vfs_gate_attrs_missing(&attr, 0) == 0);

    /* An ACL-native backend must also return its ACL. */
    assert(chimera_vfs_gate_attrs_missing(&attr, CHIMERA_VFS_CAP_ACL_NATIVE) ==
           CHIMERA_VFS_ATTR_ACL);
    attr.va_set_mask |= CHIMERA_VFS_ATTR_ACL;
    assert(chimera_vfs_gate_attrs_missing(&attr, CHIMERA_VFS_CAP_ACL_NATIVE) == 0);

    /* Each of mode, uid and gid is reported on its own. */
    attr.va_set_mask = CHIMERA_VFS_ATTR_UID | CHIMERA_VFS_ATTR_GID;
    assert(chimera_vfs_gate_attrs_missing(&attr, 0) == CHIMERA_VFS_ATTR_MODE);
    attr.va_set_mask = CHIMERA_VFS_ATTR_MODE | CHIMERA_VFS_ATTR_GID;
    assert(chimera_vfs_gate_attrs_missing(&attr, 0) == CHIMERA_VFS_ATTR_UID);
    attr.va_set_mask = CHIMERA_VFS_ATTR_MODE | CHIMERA_VFS_ATTR_UID;
    assert(chimera_vfs_gate_attrs_missing(&attr, 0) == CHIMERA_VFS_ATTR_GID);

    /* An empty reply is missing everything the gate reads. */
    attr.va_set_mask = 0;
    assert(chimera_vfs_gate_attrs_missing(&attr, CHIMERA_VFS_CAP_ACL_NATIVE) ==
           (stat3 | CHIMERA_VFS_ATTR_ACL));

    /* Bits the gate does not read neither help nor hurt. */
    attr.va_set_mask = stat3 | CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_SIZE;
    assert(chimera_vfs_gate_attrs_missing(&attr, 0) == 0);

    /* A DAC-delegating backend gets no exemption here: whether a gate runs
     * at all is gate_needed's decision, not this helper's. */
    attr.va_set_mask = 0;
    assert(chimera_vfs_gate_attrs_missing(&attr, CHIMERA_VFS_CAP_DELEGATES_DAC) ==
           stat3);

    TEST_PASS("gate_attrs_missing: mode/uid/gid always, ACL only when native");
} /* test_gate_attrs_missing */

#define INIT_ATTR(a, m, u, g)                                            \
        do {                                                             \
            memset(&(a), 0, sizeof(a));                                  \
            (a).va_set_mask = CHIMERA_VFS_ATTR_MODE |                    \
                CHIMERA_VFS_ATTR_UID | CHIMERA_VFS_ATTR_GID;             \
            (a).va_mode = (m); (a).va_uid = (u); (a).va_gid = (g);       \
        } while (0)

/*
 * chimera_vfs_delete_allowed: NFSv4/Windows DELETE_CHILD-or-DELETE rule with
 * the POSIX sticky-bit owner restriction.  Covers the DELETE_CHILD synthesis
 * mode_access_check now performs on directories.
 */
static void
test_delete_allowed(void)
{
    struct chimera_vfs_cred  dirowner   = mkcred(1000, 2000);
    struct chimera_vfs_cred  childowner = mkcred(1001, 2001);
    struct chimera_vfs_cred  other      = mkcred(1002, 2002);
    struct chimera_vfs_cred  other2     = mkcred(1003, 2003);
    struct chimera_vfs_cred  root       = mkcred(0, 0);
    struct chimera_vfs_attrs parent, child;

    INIT_ATTR(child, S_IFREG | 0644, 1001, 2001);

    /* World-writable, non-sticky dir: write+execute on the dir => DELETE_CHILD
     * for anyone, so any caller may remove the child. */
    INIT_ATTR(parent, S_IFDIR | 0777, 1000, 2000);
    assert(chimera_vfs_delete_allowed(&parent, &child, &other) == 1);

    /* 0755 dir: only the dir owner has write (=> DELETE_CHILD).  A non-owner
     * who is also not the child's owner is denied.  The child's *owner* is
     * still allowed -- our canonical model is NFSv4/Windows, where the owner
     * holds DELETE implicitly even when the parent denies DELETE_CHILD. */
    INIT_ATTR(parent, S_IFDIR | 0755, 1000, 2000);
    assert(chimera_vfs_delete_allowed(&parent, &child, &dirowner)   == 1);
    assert(chimera_vfs_delete_allowed(&parent, &child, &other)      == 0);
    assert(chimera_vfs_delete_allowed(&parent, &child, &childowner) == 1);

    /* Sticky world-writable dir (/tmp-like 1777): DELETE_CHILD is granted to
     * all, but the sticky bit restricts removal to the child owner, the dir
     * owner, or root. */
    INIT_ATTR(parent, S_IFDIR | 01777, 1000, 2000);
    assert(chimera_vfs_delete_allowed(&parent, &child, &childowner) == 1);
    assert(chimera_vfs_delete_allowed(&parent, &child, &dirowner)   == 1);
    assert(chimera_vfs_delete_allowed(&parent, &child, &root)       == 1);
    assert(chimera_vfs_delete_allowed(&parent, &child, &other)      == 0);

    /* Per-file DELETE via an explicit child ACL: the parent denies DELETE_CHILD
    * to everyone but the dir owner (0700), yet an ACE on the child grants
    * DELETE to 'other' -- who may then remove it; another non-owner may not. */
    {
        ACL_BUF(cacl, 1);
        cacl->num_aces            = 1;
        cacl->ctrl_flags          = 0;
        cacl->aces[0].type        = CHIMERA_ACE_ALLOWED;
        cacl->aces[0].flags       = 0;
        cacl->aces[0].access_mask = CHIMERA_ACE_DELETE;
        cacl->aces[0].who.type    = CHIMERA_PRINCIPAL_USER;
        cacl->aces[0].who.special = 0;
        cacl->aces[0].who.id      = 1002;

        INIT_ATTR(parent, S_IFDIR | 0700, 1000, 2000);
        INIT_ATTR(child,  S_IFREG | 0644, 9999, 9999); /* owned by neither */
        child.va_set_mask |= CHIMERA_VFS_ATTR_ACL;
        child.va_acl       = cacl;

        assert(chimera_vfs_delete_allowed(&parent, &child, &other)  == 1);
        assert(chimera_vfs_delete_allowed(&parent, &child, &other2) == 0);
    }

    TEST_PASS("delete_allowed: DELETE_CHILD synthesis / per-file DELETE / sticky");
} /* test_delete_allowed */

/*
 * access_check must grant nothing to a non-exempt caller when mode, uid or
 * gid is missing: zeros read in their place evaluate the object as owned by
 * root:root, an over-grant (not a denial) for the real owner and for every
 * gid-0 member.
 */
static void
test_access_check_incomplete_attrs(void)
{
    struct chimera_vfs_cred  owner = mkcred(1000, 1000);
    struct chimera_vfs_cred  wheel = mkcred(3000, 0);
    struct chimera_vfs_cred  root  = mkcred(0, 0);
    struct chimera_vfs_cred  none  = mkcred(0, 0);
    struct chimera_vfs_attrs attr;
    const uint32_t           rw = CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA;

    none.flavor = CHIMERA_VFS_AUTH_NONE;

    /* Controls on complete attrs: POSIX picks the first matching class, so
     * the owner of a 0066 file and a non-member of a 0060 file get no data
     * access. */
    INIT_ATTR(attr, 0066, 1000, 1000);
    assert((chimera_vfs_access_check(&attr, &owner, rw) & rw) == 0);
    INIT_ATTR(attr, 0060, 1000, 1000);
    assert((chimera_vfs_access_check(&attr, &wheel, rw) & rw) == 0);

    /* uid withheld: the owner must not fall through to the group class. */
    INIT_ATTR(attr, 0066, 1000, 1000);
    attr.va_set_mask &= ~CHIMERA_VFS_ATTR_UID;
    assert(chimera_vfs_access_check(&attr, &owner, CHIMERA_ACE_MASK_ALL) == 0);

    /* gid withheld: a gid-0 caller must not inherit the group class. */
    INIT_ATTR(attr, 0060, 1000, 1000);
    attr.va_set_mask &= ~CHIMERA_VFS_ATTR_GID;
    assert(chimera_vfs_access_check(&attr, &wheel, CHIMERA_ACE_MASK_ALL) == 0);

    /* mode withheld: nothing at all, not even the baseline rights. */
    INIT_ATTR(attr, 0777, 1000, 1000);
    attr.va_set_mask &= ~CHIMERA_VFS_ATTR_MODE;
    assert(chimera_vfs_access_check(&attr, &owner, CHIMERA_ACE_MASK_ALL) == 0);

    /* Exempt credentials keep their unconditional answer. */
    attr.va_set_mask = 0;
    assert(chimera_vfs_access_check(&attr, &root, rw) == rw);
    assert(chimera_vfs_access_check(&attr, &none, rw) == rw);

    /* Complete attrs are unaffected. */
    INIT_ATTR(attr, 0600, 1000, 1000);
    assert((chimera_vfs_access_check(&attr, &owner, rw) & rw) == rw);

    TEST_PASS("access_check: incomplete attrs grant nothing; exempt creds unchanged");
} /* test_access_check_incomplete_attrs */

#undef INIT_ATTR

/*
 * A CHIMERA_PRINCIPAL_SID ACE is an opaque native SID with no known unix id:
 * it is stored and marshalled verbatim but matches no caller during access
 * evaluation, exactly like a departed-user SID does on NTFS.
 */
static void
test_sid_principal_never_matches(void)
{
    ACL_BUF(acl, 2);
    struct chimera_vfs_cred u = mkcred(1000, 2000);
    uint32_t                g;

    memset(acl_storage, 0, sizeof(acl_storage));
    acl->num_aces            = 1;
    acl->ctrl_flags          = 0;
    acl->aces[0].type        = CHIMERA_ACE_ALLOWED;
    acl->aces[0].flags       = 0;
    acl->aces[0].access_mask = CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA;
    acl->aces[0].who.type    = CHIMERA_PRINCIPAL_SID;
    assert(chimera_sid_from_str(&acl->aces[0].who.sid, "S-1-5-21-9-9-9-1234") == 0);

    /* Neither the caller nor the owner is granted data access by a SID-only
     * DACL; only the implicit metadata/owner rights ever apply. */
    g = chimera_acl_access_check(acl, 0, 4242, 4243, &u,
                                 CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA, 0);
    assert(g == 0);
    g = chimera_acl_access_raw(acl, 4242, 4243, &u, CHIMERA_ACE_READ_DATA);
    assert(g == 0);

    /* It does not bear on the POSIX mode projection either. */
    assert(chimera_acl_to_mode(acl) == 0);

    TEST_PASS("CHIMERA_PRINCIPAL_SID ACE matches no caller and no mode class");
} /* test_sid_principal_never_matches */

/*
 * chmod preserves a SID-bearing named ACE with its SID intact, and
 * inheritance carries the SID onto the child while CREATOR_* substitution
 * never leaks a SID onto the child's OWNER@/GROUP@ entry.
 */
static void
test_sid_survives_chmod_and_inherit(void)
{
    ACL_BUF(in, 4);
    ACL_BUF(out, 16);
    ACL_BUF(child, 8);
    struct chimera_sid sid;
    int                n;

    memset(in_storage, 0, sizeof(in_storage));
    memset(out_storage, 0, sizeof(out_storage));
    memset(child_storage, 0, sizeof(child_storage));
    assert(chimera_sid_from_str(&sid, "S-1-5-21-7-8-9-1001") == 0);

    /* Named user 4000 carrying its real SID, plus an inheritable CREATOR_OWNER
     * template that must never carry a SID onto the child. */
    in->ctrl_flags          = 0;
    in->aces[0].type        = CHIMERA_ACE_ALLOWED;
    in->aces[0].flags       = CHIMERA_ACE_FLAG_FILE_INHERIT;
    in->aces[0].access_mask = CHIMERA_ACE_WRITE_DATA;
    in->aces[0].who.type    = CHIMERA_PRINCIPAL_USER;
    in->aces[0].who.id      = 4000;
    in->aces[0].who.sid     = sid;
    in->aces[1].type        = CHIMERA_ACE_ALLOWED;
    in->aces[1].flags       = CHIMERA_ACE_FLAG_FILE_INHERIT;
    in->aces[1].access_mask = CHIMERA_ACE_READ_DATA;
    in->aces[1].who.type    = CHIMERA_PRINCIPAL_SPECIAL;
    in->aces[1].who.special = CHIMERA_WHO_CREATOR_OWNER;
    in->num_aces            = 2;

    n = chimera_acl_chmod(in, 0640, out, 16);
    assert(n > 1);
    assert(out->aces[0].who.type == CHIMERA_PRINCIPAL_USER);
    assert(out->aces[0].who.id == 4000);
    assert(chimera_sid_equal(&out->aces[0].who.sid, &sid));
    /* the regenerated special-who entries carry no SID */
    for (int i = 1; i < n; i++) {
        assert(!chimera_sid_present(&out->aces[i].who.sid));
    }

    n = chimera_acl_inherit(in, 0 /* file */, 0644, child, 8);
    assert(n == 2);
    assert(chimera_sid_equal(&child->aces[0].who.sid, &sid));
    assert(child->aces[1].who.type == CHIMERA_PRINCIPAL_SPECIAL);
    assert(child->aces[1].who.special == CHIMERA_WHO_OWNER);
    assert(!chimera_sid_present(&child->aces[1].who.sid));

    /* Even a template that (against the contract) carries a SID hands the
     * child a substituted OWNER@ whose SID is zero in every byte, not just in
     * its length: an ACE is compared by value. */
    memset(child_storage, 0, sizeof(child_storage));
    in->aces[1].who.sid = sid;
    n                   = chimera_acl_inherit(in, 0 /* file */, 0644, child, 8);
    assert(n == 2);
    assert(child->aces[1].who.special == CHIMERA_WHO_OWNER);
    {
        const uint8_t *b = (const uint8_t *) &child->aces[1].who.sid;

        for (unsigned i = 0; i < sizeof(child->aces[1].who.sid); i++) {
            assert(b[i] == 0);
        }
    }

    TEST_PASS("SID survives chmod and inherit; specials never carry one");
} /* test_sid_survives_chmod_and_inherit */

/*
 * A SID whose length is out of range is not a SID.  The serializer encodes it
 * as absent -- v1 when nothing else carries one, a zero-length trailer
 * otherwise -- rather than copying `len` bytes of whatever data[] holds.
 * That is the trust boundary: a producer that never initialised the struct,
 * or an out-of-tree module returning a bogus owner SID, must not be able to
 * put those bytes on disk or on the wire.
 */
static void
test_serialize_bogus_sid_len(void)
{
    ACL_BUF(acl, 8);
    ACL_BUF(back, 8);
    struct chimera_sid sid;
    uint8_t            buf[512];
    int                len, n;

    memset(acl_storage, 0, sizeof(acl_storage));
    memset(back_storage, 0, sizeof(back_storage));

    /* The only "SID" is bogus: v1, exactly as if none were present. */
    acl->num_aces            = 1;
    acl->ctrl_flags          = 0;
    acl->aces[0].type        = CHIMERA_ACE_ALLOWED;
    acl->aces[0].flags       = 0;
    acl->aces[0].access_mask = CHIMERA_ACE_READ_DATA;
    acl->aces[0].who.type    = CHIMERA_PRINCIPAL_USER;
    acl->aces[0].who.id      = 4000;
    acl->aces[0].who.sid.len = 200;
    memset(acl->aces[0].who.sid.data, 0xee, sizeof(acl->aces[0].who.sid.data));
    assert(!chimera_sid_present(&acl->aces[0].who.sid));

    assert(chimera_acl_serialized_size(acl) ==
           CHIMERA_ACL_SERIAL_HDR + CHIMERA_ACL_SERIAL_ACE);
    len = chimera_acl_serialize(acl, buf, sizeof(buf));
    assert(len == (int) chimera_acl_serialized_size(acl));
    assert(buf[0] == 1);
    n = chimera_acl_deserialize(buf, len, back, 8);
    assert(n == 1);
    assert(back->aces[0].who.type == CHIMERA_PRINCIPAL_USER);
    assert(back->aces[0].who.id == 4000);
    assert(!chimera_sid_present(&back->aces[0].who.sid));

    /* One real SID and one bogus: v2, and the bogus one gets a zero trailer
     * instead of 200 bytes of 0xee. */
    assert(chimera_sid_from_str(&sid, "S-1-5-21-7-8-9-1001") == 0);
    acl->num_aces        = 2;
    acl->aces[1]         = acl->aces[0];
    acl->aces[1].who.id  = 4001;
    acl->aces[1].who.sid = sid;
    assert(chimera_acl_serialized_size(acl) ==
           CHIMERA_ACL_SERIAL_HDR + 2 * CHIMERA_ACL_SERIAL_ACE + 1 + 1 + sid.len);
    len = chimera_acl_serialize(acl, buf, sizeof(buf));
    assert(len == (int) chimera_acl_serialized_size(acl));
    assert(buf[0] == 2);
    memset(back_storage, 0, sizeof(back_storage));
    n = chimera_acl_deserialize(buf, len, back, 8);
    assert(n == 2);
    assert(!chimera_sid_present(&back->aces[0].who.sid));
    assert(back->aces[0].who.id == 4000);
    assert(chimera_sid_equal(&back->aces[1].who.sid, &sid));

    TEST_PASS("an out-of-range SID length is encoded as absent");
} /* test_serialize_bogus_sid_len */


/*
 * Anonymous (SMB null-session) callers.  The credential is an ordinary
 * AUTH_ATTR identity (uid/gid 65534) marked with CHIMERA_VFS_CRED_FLAG_
 * ANONYMOUS.  It is never one of Authenticated Users, ANONYMOUS@ matches it,
 * and it stays in Everyone and the mode "other" class.
 */
static struct chimera_vfs_cred
mkanon(void)
{
    struct chimera_vfs_cred c;

    chimera_vfs_cred_init_attr(&c, 65534, 65534, 0, NULL);
    c.flags = CHIMERA_VFS_CRED_FLAG_ANONYMOUS;
    return c;
} /* mkanon */

static struct chimera_vfs_cred
mkattr(
    uint32_t uid,
    uint32_t gid)
{
    struct chimera_vfs_cred c;

    chimera_vfs_cred_init_attr(&c, uid, gid, 0, NULL);
    return c;
} /* mkattr */

/* A one- or two-ACE DACL on special principals. */
static void
set_special_ace(
    struct chimera_acl *acl,
    int                 i,
    uint32_t            type,
    uint32_t            special,
    uint32_t            mask)
{
    acl->aces[i].type        = type;
    acl->aces[i].flags       = 0;
    acl->aces[i].access_mask = mask;
    acl->aces[i].who.type    = CHIMERA_PRINCIPAL_SPECIAL;
    acl->aces[i].who.special = special;
} /* set_special_ace */

#define RW (CHIMERA_ACE_READ_DATA | CHIMERA_ACE_WRITE_DATA)

static void
test_anon_authenticated_never_matches(void)
{
    ACL_BUF(acl, 1);
    struct chimera_vfs_cred anon = mkanon();
    struct chimera_vfs_cred user = mkattr(2000, 2000);

    memset(acl_storage, 0, sizeof(acl_storage));
    acl->num_aces = 1;
    set_special_ace(acl, 0, CHIMERA_ACE_ALLOWED, CHIMERA_WHO_AUTHENTICATED, RW);

    assert(chimera_acl_access_check(acl, 0, 1000, 1000, &anon, RW, 0) == 0);
    assert(chimera_acl_access_check(acl, 0, 1000, 1000, &user, RW, 0) == RW);

    TEST_PASS("AUTHENTICATED@ never matches an anonymous caller");
} /* test_anon_authenticated_never_matches */

static void
test_anon_anonymous_ace_grants(void)
{
    ACL_BUF(acl, 1);
    struct chimera_vfs_cred anon = mkanon();
    struct chimera_vfs_cred user = mkattr(2000, 2000);

    memset(acl_storage, 0, sizeof(acl_storage));
    acl->num_aces = 1;
    set_special_ace(acl, 0, CHIMERA_ACE_ALLOWED, CHIMERA_WHO_ANONYMOUS, RW);

    assert(chimera_acl_access_check(acl, 0, 1000, 1000, &anon, RW, 0) == RW);
    assert(chimera_acl_access_check(acl, 0, 1000, 1000, &user, RW, 0) == 0);

    TEST_PASS("ANONYMOUS@ grants an anonymous caller and no one else");
} /* test_anon_anonymous_ace_grants */

static void
test_anon_deny_ace(void)
{
    ACL_BUF(acl, 2);
    struct chimera_vfs_cred anon = mkanon();
    struct chimera_vfs_cred user = mkattr(2000, 2000);

    memset(acl_storage, 0, sizeof(acl_storage));
    acl->num_aces = 2;
    set_special_ace(acl, 0, CHIMERA_ACE_DENIED, CHIMERA_WHO_ANONYMOUS,
                    CHIMERA_ACE_WRITE_DATA);
    set_special_ace(acl, 1, CHIMERA_ACE_ALLOWED, CHIMERA_WHO_EVERYONE, RW);

    assert(chimera_acl_access_check(acl, 0, 1000, 1000, &anon, RW, 0) ==
           CHIMERA_ACE_READ_DATA);
    assert(chimera_acl_access_check(acl, 0, 1000, 1000, &user, RW, 0) == RW);

    TEST_PASS("a DENY ANONYMOUS@ ACE restricts an anonymous caller");
} /* test_anon_deny_ace */

static void
test_anon_everyone(void)
{
    ACL_BUF(acl, 1);
    struct chimera_vfs_cred anon = mkanon();
    struct chimera_vfs_cred user = mkattr(2000, 2000);

    memset(acl_storage, 0, sizeof(acl_storage));
    acl->num_aces = 1;
    set_special_ace(acl, 0, CHIMERA_ACE_ALLOWED, CHIMERA_WHO_EVERYONE,
                    CHIMERA_ACE_READ_DATA);

    assert(chimera_acl_access_check(acl, 0, 1000, 1000, &anon,
                                    CHIMERA_ACE_READ_DATA, 0) ==
           CHIMERA_ACE_READ_DATA);
    assert(chimera_acl_access_check(acl, 0, 1000, 1000, &user,
                                    CHIMERA_ACE_READ_DATA, 0) ==
           CHIMERA_ACE_READ_DATA);

    TEST_PASS("EVERYONE@ includes an anonymous caller");
} /* test_anon_everyone */

/* The share-root shape: root-owned, 0777, reached only through "other". */
static void
check_anon_other_class(const struct chimera_acl *acl)
{
    struct chimera_vfs_cred anon = mkanon();
    struct chimera_vfs_cred user = mkattr(2000, 2000);
    uint32_t                want = CHIMERA_ACE_WRITE_DATA | CHIMERA_ACE_EXECUTE;
    uint32_t                mode = S_IFDIR | 0777;

    assert(chimera_acl_access_check(acl, mode, 0, 0, &anon, want, 1) == want);
    assert(chimera_acl_access_check(acl, mode, 0, 0, &user, want, 1) == want);
    assert(chimera_acl_access_check(acl, mode, 0, 0, &anon,
                                    CHIMERA_ACE_READ_ATTRIBUTES, 1) ==
           CHIMERA_ACE_READ_ATTRIBUTES);
} /* check_anon_other_class */

static void
test_anon_mode_other(void)
{
    check_anon_other_class(NULL);
    TEST_PASS("the mode 'other' class includes an anonymous caller");
} /* test_anon_mode_other */

static void
test_anon_mode_synth_acl(void)
{
    ACL_BUF(acl, 8);

    memset(acl_storage, 0, sizeof(acl_storage));
    assert(chimera_acl_from_mode(0777, acl, 8) >= 3);
    check_anon_other_class(acl);
    TEST_PASS("a mode-synthesised ACL treats an anonymous caller as the mode does");
} /* test_anon_mode_synth_acl */

static void
test_anon_owner_class(void)
{
    struct chimera_vfs_cred anon = mkanon();

    assert(chimera_acl_access_check(NULL, S_IFREG | 0600, 65534, 65534, &anon,
                                    RW, 0) == RW);
    TEST_PASS("an anonymous caller keeps the owner class of what it owns");
} /* test_anon_owner_class */

static void
test_cred_hash_anon_flags(void)
{
    struct chimera_vfs_cred real = mkattr(65534, 65534);
    struct chimera_vfs_cred anon = mkanon();
    struct chimera_vfs_cred over = mkattr(65534, 65534);
    struct chimera_vfs_cred squash;

    assert(chimera_vfs_cred_hash(&real) != chimera_vfs_cred_hash(&anon));

    over.flags = CHIMERA_VFS_CRED_FLAG_OWNER_OVERRIDE;
    assert(chimera_vfs_cred_hash(&over) == chimera_vfs_cred_hash(&real));

    /* A credential built on reused (or uninitialised stack) memory must not
     * inherit stray flag bits: an absent ANONYMOUS flag is the more
     * privileged state, so every constructor starts the flags clear. */
    memset(&squash, 0xff, sizeof(squash));
    chimera_vfs_cred_init_anonymous(&squash, 65534, 65534);
    assert(squash.flags == 0);

    TEST_PASS("the open-cache key separates anonymous callers; constructors clear flags");
} /* test_cred_hash_anon_flags */


int
main(
    int    argc,
    char **argv)
{
    test_mode_roundtrip();
    test_cumulative_deny();
    test_null_acl_modecheck();
    test_root_bypass();
    test_explicit_deny_precedence();
    test_owner_rights_survive_deny();
    test_owner_rights_inherit_only();
    test_chmod_preserves_named();
    test_ace_is_from_mode();
    test_inherit_file();
    test_inherit_fallback();
    test_serialize_roundtrip();
    test_gate();
    test_gate_attrs_missing();
    test_delete_allowed();
    test_sid_principal_never_matches();
    test_sid_survives_chmod_and_inherit();
    test_serialize_bogus_sid_len();
    test_access_check_incomplete_attrs();
    test_anon_authenticated_never_matches();
    test_anon_anonymous_ace_grants();
    test_anon_deny_ace();
    test_anon_everyone();
    test_anon_mode_other();
    test_anon_mode_synth_acl();
    test_anon_owner_class();
    test_cred_hash_anon_flags();

    fprintf(stderr, "All ACL engine tests passed\n");
    return 0;
} /* main */
