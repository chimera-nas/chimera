// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#pragma once

/* The accounts wbclient_stub.c answers for, shared with the wire probe that
 * logs on as two of them.  WBSTUB_USER and its password match the account
 * scripts/ad_test_wrapper.sh creates, so the probe's winbind profiles run
 * unchanged against either. */
#define WBSTUB_DOMAIN         "WBSTUB"
#define WBSTUB_DNS_DOMAIN     "wbstub.test"
#define WBSTUB_NETBIOS_NAME   "WBSTUBSRV"
#define WBSTUB_USER           "testuser1"
#define WBSTUB_PASSWORD       "Password1!"

/* Distinct from the wire probe's local account (uid/gid 1000) and from each
 * other.  A primary group SID that failed to map would leave the server with
 * gid = uid, and WB15 would read the group back as the uid's algorithmic SID
 * (S-1-5-88-2-20001) instead of WBSTUB_GROUP_SID. */
#define WBSTUB_UID            20001u
#define WBSTUB_GID            20513u
#define WBSTUB_USER_SID       "S-1-5-21-1-2-3-1001"
#define WBSTUB_GROUP_SID      "S-1-5-21-1-2-3-513"

/* wbcAuthenticateUserEx calls so far.  Zero after a WB run means the server
 * never reached the stub: its libwbclient calls bound to the real library. */
extern unsigned int wbstub_auth_calls;

#define WBSTUB_DOMAIN_SID     "S-1-5-21-1-2-3"
#define WBSTUB_GROUP_NAME     "Domain Users"

/* "user<rid>" for WBSTUB_POOL_FIRST_RID..WBSTUB_POOL_LAST_RID: accounts that
 * exist in the domain but never log on. */
#define WBSTUB_POOL_FIRST_RID 1002u
#define WBSTUB_POOL_LAST_RID  1099u

/* Lookups of this SID fail as if winbind were down. */
#define WBSTUB_DOWN_SID       "S-1-5-21-1-2-3-1500"

/* wbcLookupName resolves this name in WBSTUB_DOMAIN to WBSTUB_HALF_SID, and
 * wbcLookupSid then knows no such SID: a domain controller that stops
 * answering between the two calls of one name lookup. */
#define WBSTUB_HALF_NAME      "halfknown"
#define WBSTUB_HALF_SID       "S-1-5-21-1-2-3-1600"

/* Deleted after logging on: wbcLookupSid knows no such SID, but the idmap
 * cache still maps it to and from WBSTUB_GONE_UID and the netsamlogon cache
 * still answers wbcGetpwuid, as winbind does long after the deletion. */
#define WBSTUB_GONE_SID       "S-1-5-21-1-2-3-1700"
#define WBSTUB_GONE_UID       20700u
#define WBSTUB_GONE_PWNAME    "WBSTUB\\gone1"

/* Deleted without ever logging on: still mapped by the idmap cache, but
 * neither wbcLookupSid nor wbcGetpwuid answers for it. */
#define WBSTUB_UNSEEN_SID     "S-1-5-21-1-2-3-1701"
#define WBSTUB_UNSEEN_UID     20701u

/* A live user, mapped to WBSTUB_PWDOWN_UID, whose wbcGetpwuid fails as if
 * winbind stopped answering after naming and mapping the SID. */
#define WBSTUB_PWDOWN_SID     "S-1-5-21-1-2-3-1702"
#define WBSTUB_PWDOWN_UID     20702u
#define WBSTUB_PWDOWN_USER    "pwdown1"

/* While non-zero (atomic), wbcPingDc fails for the domain winbind is joined
 * to, as it does when winbind cannot reach that domain's controller.  So does
 * every lookup (wbcLookupSid, wbcLookupSids) naming a WBSTUB_DOMAIN_SID SID,
 * as with winbind's cache cold.  The host's own passdb still answers both. */
extern int          wbstub_dc_down;

/* While non-zero (atomic), wbcPingDc fails for the domain winbind is joined
 * to while its lookups still answer: winbind's cache answers for a domain
 * whose controller it cannot reach, a cached "no such account" included, but
 * never its ping. */
extern int          wbstub_dc_offline;

/* While non-zero (atomic), every lookup of a WBSTUB_LOCAL_SAM_SID SID fails,
 * as winbind's do when ldapsam cannot reach its LDAP server; wbcPingDc still
 * answers for the passdb, as Samba's does for an internal domain. */
extern int          wbstub_passdb_down;

/* wbcPingDc calls so far (atomic). */
extern unsigned int wbstub_ping_calls;

/* While non-zero (atomic), wbcSidToUid fails as if winbind had stopped
 * answering, after a lookup that it still answered. */
extern int          wbstub_sid_to_uid_down;

/* A deleted account winbind still names, as WBC_SID_NAME_DELETED, and the
 * idmap still maps to and from WBSTUB_TOMB_UID. */
#define WBSTUB_TOMB_SID        "S-1-5-21-1-2-3-1703"
#define WBSTUB_TOMB_UID        20703u
#define WBSTUB_TOMB_USER       "tomb1"

/* A domain WBSTUB_DOMAIN trusts, whose controller cannot be reached unless
 * wbstub_trust_up is set: until then wbcLookupSid names none of its SIDs,
 * while the idmap, which records whether each is a user or a group, still
 * maps its users.  WBSTUB_TRUST_USER can log on (its pass-through logon
 * happened before the outage, as far as the server can tell) and has a
 * passwd entry in the netsamlogon cache; WBSTUB_TRUST_NOPW_SID, named
 * WBSTUB_TRUST_NOPW_USER, has none. */
#define WBSTUB_TRUST_DOMAIN    "TRUSTED"
#define WBSTUB_TRUST_DOM_SID   "S-1-5-21-7-8-9"
#define WBSTUB_TRUST_USER      "trustuser1"
#define WBSTUB_TRUST_SID       "S-1-5-21-7-8-9-1100"
#define WBSTUB_TRUST_UID       20800u
#define WBSTUB_TRUST_PWNAME    "TRUSTED\\trustuser1"
#define WBSTUB_TRUST_NOPW_SID  "S-1-5-21-7-8-9-1101"
#define WBSTUB_TRUST_NOPW_UID  20801u
#define WBSTUB_TRUST_NOPW_USER "trustuser2"

/* A group of that trusted domain, named WBSTUB_TRUST_GRP_NAME: the idmap
 * maps it to WBSTUB_TRUST_GID. */
#define WBSTUB_TRUST_GROUP_SID "S-1-5-21-7-8-9-1200"
#define WBSTUB_TRUST_GID       20850u
#define WBSTUB_TRUST_GRP_NAME  "Contractors"

/* While non-zero (atomic), the trusted domain's controller can be reached:
 * wbcLookupSid names its accounts. */
extern int wbstub_trust_up;

/* A group deleted from WBSTUB_DOMAIN that the idmap still maps to
 * WBSTUB_GONEGROUP_GID; no lookup names it. */
#define WBSTUB_GONEGROUP_SID   "S-1-5-21-1-2-3-1750"
#define WBSTUB_GONEGROUP_GID   20750u

/* The host's own passdb, which winbind names after the host
 * (WBSTUB_NETBIOS_NAME) on a server that is not a domain controller: its
 * group of RID 513, which a member server's SAM calls "None", and an account
 * deleted from it that the idmap still maps. */
#define WBSTUB_LOCAL_SAM_SID   "S-1-5-21-4-5-6"
#define WBSTUB_LOCAL_NONE_SID  "S-1-5-21-4-5-6-513"
#define WBSTUB_LOCAL_NONE_NAME "None"
#define WBSTUB_LOCALGONE_SID   "S-1-5-21-4-5-6-1000"
#define WBSTUB_LOCALGONE_UID   20900u

/* While non-zero (atomic), wbcDomainInfo fails for every domain, as when
 * winbind cannot name its own domain at all. */
extern int           wbstub_domain_info_down;

/* wbcLookupSid + wbcLookupSids + wbcLookupName calls so far (atomic). */
extern unsigned int  wbstub_lookup_calls;

/* wbcLookupName calls so far that named no domain (atomic).  The stub
 * resolves such a name in WBSTUB_DOMAIN; a caller that must always qualify
 * the names it asks about keeps this at zero. */
extern unsigned int  wbstub_bare_name_calls;

/* The domain and name the last wbcLookupName on the calling thread was asked
 * for.  Thread-local: the resolver's workers call the stub concurrently, so
 * only a test that calls the handler itself, and reads these on that thread,
 * can rely on them. */
extern __thread char wbstub_last_lookup_domain[256];
extern __thread char wbstub_last_lookup_name[256];

/* WBSTUB_LOOKUP_DELAY_MS in the environment, read on every call, delays each
 * wbcLookupSid / wbcLookupSids / wbcLookupName by that many milliseconds. */

/* While non-zero (atomic), every wbcLookupSid / wbcLookupSids / wbcLookupName
 * waits, after it has been counted, until the test clears it: a lookup that
 * stays in flight for exactly as long as the test needs, with no timing
 * involved. */
extern int wbstub_hold;
