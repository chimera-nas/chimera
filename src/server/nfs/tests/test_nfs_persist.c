// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Cross-reboot persistence unit tests.
 *
 * These validate the on-stable-storage record formats and the cold-start
 * reconstruction path WITHOUT a live VFS / event loop, by serializing records
 * exactly as the persist path does, then "rebooting" (a fresh client table)
 * and feeding the bytes back through the same reconstruction code the cold
 * load uses.  The end-to-end test proves a session restored with its original
 * sessionid + a repopulated slot replays a retransmit as a cache hit -- the
 * essence of NFSv4.1 cross-reboot exactly-once semantics.
 */

#include "common/thread.h"
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "common/logging.h"
#include "nfs_common.h"
#include "nfs4_session.h"
#include "nfs4_lease.h"
#include "nfs4_recovery.h"
#include "nfs4_drc.h"
#include "nfs3_drc.h"
#include "nfs4_v40_drc.h"
#include "nfs_drc_reply.h"
#include "evpl/evpl.h"
#include "evpl/evpl_rpc2.h"
#include "evpl/evpl_rpc2_gss.h"
#include "nfs4_state.h"
#include "nfs_kv_keys.h"
#include "nfs4_callback.h"
#include <errno.h>
#include "clientid_allocator.h" /* ESHUTDOWN, absent from the Windows CRT */
#include "clientid_format.h"

/* Client IDs come from the allocator in the server; tests supply their own
 * Type 1 / Version 0 values (node, generation, sequence; instance 0). */
#define TEST_T1(node, gen, seq) \
        ((1ULL << 60) | ((uint64_t) (node) << 48) | ((uint64_t) (gen) << 24) | \
         (uint64_t) (seq))
static uint32_t test_next_clientid_seq = 100000;
#define TEST_CLIENTID() TEST_T1(1, 1, test_next_clientid_seq++)

#define CHECK(cond)     do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", \
                        __FILE__, __LINE__, #cond); \
                abort(); \
            } \
} while (0)

/* Referenced from nfs4_callback.c (linked in); unused here. */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request*req)
{
    (void) req;
} /* chimera_nfs4_open_resume_after_probe */

/* ------------------------------------------------------------------ *
*  Key encoding                                                      *
* ------------------------------------------------------------------ */

static void
test_key_encoding(void)
{
    const uint16_t node = 0x0102; /* distinct high/low bytes to check BE order */
    uint8_t        sid[NFS4_SESSIONID_SIZE];
    uint8_t        rkey[CHIMERA_KV_REPLY_KEY_LEN];
    uint8_t        skey[CHIMERA_KV_SESSION_KEY_LEN];
    uint8_t        ekey[CHIMERA_KV_PREFIX_LEN];
    uint8_t        ckey[CHIMERA_KV_NFS_KEY_MAX];
    uint8_t        pfx[CHIMERA_KV_NFS_KEY_MAX];
    uint32_t       klen;

    memset(sid, 0xAB, sizeof(sid));

    /* Every key starts with magic + version + type, disjoint from SMB's ASCII
     * "smbdh" band (byte 0 = 0xC4).  The 4.1 reply + session keys are CLIENT-
     * scoped: the tail begins with the sessionid, NO node_id, so the record
     * follows the client across a failover. */
    klen = nfs_kv_reply_key(rkey, sid, 7, 9);
    CHECK(klen == CHIMERA_KV_REPLY_KEY_LEN);
    CHECK(rkey[0] == CHIMERA_KV_MAGIC && rkey[1] == CHIMERA_KV_VERSION);
    CHECK(rkey[2] == CHIMERA_KV_TYPE_NFS4_REPLY);
    CHECK(memcmp(rkey + CHIMERA_KV_HDR_LEN, sid, NFS4_SESSIONID_SIZE) == 0);
    /* slotid + seqid encoded little-endian after the sessionid. */
    CHECK(nfs_kv_le32(rkey + CHIMERA_KV_HDR_LEN + NFS4_SESSIONID_SIZE) == 7);
    CHECK(nfs_kv_le32(rkey + CHIMERA_KV_HDR_LEN + NFS4_SESSIONID_SIZE + 4) == 9);

    klen = nfs_kv_session_key(skey, sid);
    CHECK(klen == CHIMERA_KV_SESSION_KEY_LEN);
    CHECK(skey[2] == CHIMERA_KV_TYPE_NFS4_SESSION);
    CHECK(memcmp(skey + CHIMERA_KV_HDR_LEN, sid, NFS4_SESSIONID_SIZE) == 0);

    klen = nfs_kv_epoch_key(ekey, node);
    CHECK(klen == CHIMERA_KV_PREFIX_LEN);
    CHECK(ekey[2] == CHIMERA_KV_TYPE_NFS4_EPOCH);

    klen = nfs_kv_recovery_key(ckey, node, (const uint8_t *) "owner", 5);
    CHECK(klen == CHIMERA_KV_PREFIX_LEN + 5);
    CHECK(ckey[2] == CHIMERA_KV_TYPE_NFS4_RECOVERY);
    CHECK(memcmp(ckey + CHIMERA_KV_PREFIX_LEN, "owner", 5) == 0);

    /* The 5-byte node prefix is exactly the head of a key of that type/node, so
     * a prefix scan selects one record type owned by one instance. */
    nfs_kv_node_prefix(pfx, CHIMERA_KV_TYPE_NFS4_RECOVERY, node);
    CHECK(memcmp(pfx, ckey, CHIMERA_KV_PREFIX_LEN) == 0);
    /* A different node yields a different prefix (and so a disjoint band). */
    nfs_kv_node_prefix(pfx, CHIMERA_KV_TYPE_NFS4_RECOVERY, node + 1);
    CHECK(memcmp(pfx, ckey, CHIMERA_KV_PREFIX_LEN) != 0);

    /* The client recovery key is fleet-wide: no node_id, so every node finds
     * a client's record under the same key. */
    klen = nfs_kv_client_key(ckey, "owner", 5);
    CHECK(klen == CHIMERA_KV_HDR_LEN + 5);
    CHECK(ckey[2] == CHIMERA_KV_TYPE_NFS4_CLIENT);
    CHECK(memcmp(ckey + CHIMERA_KV_HDR_LEN, "owner", 5) == 0);

    /* The per-client-and-node key: owner length, owner, then node.  The owner
     * prefix is its head, so a prefix scan finds every node's record of one
     * client, and the length keeps "owner" from matching "owner2". */
    klen = nfs_kv_client_node_key(ckey, "owner", 5, node);
    CHECK(klen == CHIMERA_KV_HDR_LEN + 2 + 5 + CHIMERA_KV_NODE_LEN);
    CHECK(ckey[2] == CHIMERA_KV_TYPE_NFS4_CLIENT_NODE);
    CHECK(ckey[3] == 0 && ckey[4] == 5);
    CHECK(memcmp(ckey + CHIMERA_KV_HDR_LEN + 2, "owner", 5) == 0);
    CHECK(ckey[klen - 2] == (uint8_t) (node >> 8) && ckey[klen - 1] == (uint8_t) node);
    nfs_kv_client_owner_prefix(pfx, "owner", 5);
    CHECK(memcmp(pfx, ckey, CHIMERA_KV_HDR_LEN + 2 + 5) == 0);
    nfs_kv_client_owner_prefix(pfx, "owner2", 6);
    CHECK(memcmp(pfx, ckey, CHIMERA_KV_HDR_LEN + 2) != 0);

    /* Type bytes are ordered recovery < epoch < session < reply. */
    CHECK(CHIMERA_KV_TYPE_NFS4_RECOVERY < CHIMERA_KV_TYPE_NFS4_EPOCH);
    CHECK(CHIMERA_KV_TYPE_NFS4_EPOCH < CHIMERA_KV_TYPE_NFS4_SESSION);
    CHECK(CHIMERA_KV_TYPE_NFS4_SESSION < CHIMERA_KV_TYPE_NFS4_REPLY);

    printf("ok: key_encoding\n");
} /* test_key_encoding */

/* ------------------------------------------------------------------ *
*  Record round-trips                                                *
* ------------------------------------------------------------------ */

static void
test_recovery_record_roundtrip(void)
{
    struct nfs_client          c;
    struct nfs_recovery_record out;
    uint8_t                    buf[2048];
    uint32_t                   len;

    memset(&c, 0, sizeof(c));
    c.client_id = 0x1122334455667788ULL;
    c.verifier  = 0xCAFEF00DDEADBEEFULL;
    c.boot_id   = 0x0102030405060708ULL;
    c.owner_len = 11;
    memcpy(c.owner_string, "client/abc1", 11);
    /* last_touch_ns is monotonic; the record carries it as wall-clock so the
     * next boot can compare it against the previous boot's heartbeat. */
    c.last_touch_ns = nfs_lease_now_ns() - 5ULL * 1000000000ULL;

    len = nfs_recovery_serialize(buf, sizeof(buf), &c, 0x0203, c.boot_id);
    CHECK(len > 0);

    CHECK(nfs_recovery_deserialize(buf, len, &out, 9) == 0);
    CHECK(out.owner_node == 0x0203);
    CHECK(out.client_id_hint == c.client_id);
    CHECK(out.verifier == c.verifier);
    CHECK(out.boot_id == c.boot_id);
    CHECK(out.owner_len == c.owner_len);
    CHECK(memcmp(out.owner_string, c.owner_string, c.owner_len) == 0);
    CHECK(!out.reclaimed);
    {
        struct timespec ts;
        uint64_t        wall;

        clock_gettime(CLOCK_REALTIME, &ts);
        wall = (uint64_t) ts.tv_sec * 1000000000ULL + (uint64_t) ts.tv_nsec;
        CHECK(out.last_renew_ns != 0);
        CHECK(out.last_renew_ns <= wall - 4ULL * 1000000000ULL);
        CHECK(out.last_renew_ns >= wall - 6ULL * 1000000000ULL);
    }

    /* A truncated / corrupt buffer is rejected, not misparsed. */
    CHECK(nfs_recovery_deserialize(buf, 4, &out, 0) != 0);
    CHECK(nfs_recovery_deserialize(buf, 39, &out, 0) != 0);
    buf[0] ^= 0xff;  /* break the magic */
    CHECK(nfs_recovery_deserialize(buf, len, &out, 0) != 0);

    printf("ok: recovery_record_roundtrip\n");
} /* test_recovery_record_roundtrip */

/* A record written by a build that predates the renewal stamp ("NFR1", 30-byte
* header) must still parse, with last_renew_ns == 0 marking it as unstamped. */
static void
test_recovery_record_legacy_v1(void)
{
    struct nfs_recovery_record out;
    uint8_t                    buf[64];
    uint32_t                   p = 0;

    nfs_kv_put_le32(buf, &p, 0x3152464Eu);        /* "NFR1" */
    nfs_kv_put_le64(buf, &p, 0x11ULL);            /* boot_id */
    nfs_kv_put_le64(buf, &p, 0x22ULL);            /* verifier */
    nfs_kv_put_le64(buf, &p, 0x33ULL);            /* client_id_hint */
    buf[p++] = 5;
    buf[p++] = 0;                                 /* owner_len = 5 */
    memcpy(buf + p, "owner", 5);
    p += 5;

    CHECK(nfs_recovery_deserialize(buf, p, &out, 7) == 0);
    CHECK(out.boot_id == 0x11ULL);
    CHECK(out.verifier == 0x22ULL);
    CHECK(out.client_id_hint == 0x33ULL);
    CHECK(out.last_renew_ns == 0);
    CHECK(out.owner_node == 7);
    CHECK(out.owner_len == 5);
    CHECK(memcmp(out.owner_string, "owner", 5) == 0);

    /* Truncated inside the v1 header is still rejected. */
    CHECK(nfs_recovery_deserialize(buf, 29, &out, 7) != 0);

    printf("ok: recovery_record_legacy_v1\n");
} /* test_recovery_record_legacy_v1 */

/* A record written before the owning node moved into the value ("NFR2",
 * 38-byte header, per-node key) parses with the caller's node as its owner. */
static void
test_recovery_record_legacy_v2(void)
{
    struct nfs_recovery_record out;
    uint8_t                    buf[64];
    uint32_t                   p = 0;

    nfs_kv_put_le32(buf, &p, 0x3252464Eu);        /* "NFR2" */
    nfs_kv_put_le64(buf, &p, 0x11ULL);            /* boot_id */
    nfs_kv_put_le64(buf, &p, 0x22ULL);            /* verifier */
    nfs_kv_put_le64(buf, &p, 0x33ULL);            /* client_id_hint */
    nfs_kv_put_le64(buf, &p, 0x44ULL);            /* last_renew_ns */
    buf[p++] = 5;
    buf[p++] = 0;                                 /* owner_len = 5 */
    memcpy(buf + p, "owner", 5);
    p += 5;

    CHECK(nfs_recovery_deserialize(buf, p, &out, 0x0102) == 0);
    CHECK(out.last_renew_ns == 0x44ULL);
    CHECK(out.owner_node == 0x0102);
    CHECK(out.owner_len == 5);
    CHECK(memcmp(out.owner_string, "owner", 5) == 0);
    CHECK(nfs_recovery_deserialize(buf, 37, &out, 0x0102) != 0);

    printf("ok: recovery_record_legacy_v2\n");
} /* test_recovery_record_legacy_v2 */

static void
test_epoch_record_roundtrip(void)
{
    uint8_t  buf[64];
    uint32_t len;
    uint64_t boot    = 0;
    uint64_t written = 0;

    len = nfs_recovery_epoch_serialize(buf, 0x0011223344556677ULL);
    CHECK(len > 0);
    CHECK(nfs_recovery_epoch_deserialize(buf, len, &boot, &written) == 0);
    CHECK(boot == 0x0011223344556677ULL);
    CHECK(written != 0);                                   /* the write time */
    CHECK(nfs_recovery_epoch_deserialize(buf, len, &boot, NULL) == 0);
    CHECK(nfs_recovery_epoch_deserialize(buf, 4, &boot, &written) != 0);

    printf("ok: epoch_record_roundtrip\n");
} /* test_epoch_record_roundtrip */

static void
fill_session_record(struct nfs4_drc_session_record*r)
{
    memset(r, 0, sizeof(*r));
    r->clientid                       = 0xAABBCCDD11223344ULL;
    r->verifier                       = 0x5566778899AABBCCULL;
    r->princ_flavor                   = 1;
    r->princ_uid                      = 1000;
    r->princ_gid                      = 1001;
    r->replay_max_slots               = 8;
    r->replay_maxresp_cached          = 4096;
    r->cb_program                     = 0x40000000;
    r->flags                          = 3;
    r->fore.ca_maxrequestsize         = 1048576;
    r->fore.ca_maxresponsesize        = 1048576;
    r->fore.ca_maxresponsesize_cached = 4096;
    r->fore.ca_maxoperations          = 8;
    r->fore.ca_maxrequests            = 8;
    r->back.ca_maxrequestsize         = 4096;
    r->back.ca_maxresponsesize        = 4096;
    r->back.ca_maxrequests            = 1;
    r->mach_len                       = 5;
    memcpy(r->mach, "node1", 5);
    r->owner_len = 9;
    memcpy(r->owner, "co_owner1", 9);
} /* fill_session_record */

static void
test_session_record_roundtrip(void)
{
    struct nfs4_drc_session_record in, out;
    uint8_t                        buf[4096];
    uint32_t                       len;

    fill_session_record(&in);

    len = nfs4_drc_session_serialize(buf, sizeof(buf), &in);
    CHECK(len > 0);
    CHECK(nfs4_drc_session_deserialize(buf, len, &out) == 0);

    CHECK(out.clientid == in.clientid);
    CHECK(out.verifier == in.verifier);
    CHECK(out.princ_flavor == in.princ_flavor);
    CHECK(out.princ_uid == in.princ_uid);
    CHECK(out.princ_gid == in.princ_gid);
    CHECK(out.replay_max_slots == in.replay_max_slots);
    CHECK(out.replay_maxresp_cached == in.replay_maxresp_cached);
    CHECK(out.cb_program == in.cb_program);
    CHECK(out.flags == in.flags);
    CHECK(out.fore.ca_maxrequests == in.fore.ca_maxrequests);
    CHECK(out.fore.ca_maxresponsesize_cached == in.fore.ca_maxresponsesize_cached);
    CHECK(out.back.ca_maxrequests == in.back.ca_maxrequests);
    CHECK(out.mach_len == in.mach_len);
    CHECK(memcmp(out.mach, in.mach, in.mach_len) == 0);
    CHECK(out.owner_len == in.owner_len);
    CHECK(memcmp(out.owner, in.owner, in.owner_len) == 0);

    /* Overflow + corruption are rejected. */
    CHECK(nfs4_drc_session_serialize(buf, 8, &in) == 0);
    buf[0] ^= 0xff;
    CHECK(nfs4_drc_session_deserialize(buf, len, &out) != 0);

    printf("ok: session_record_roundtrip\n");
} /* test_session_record_roundtrip */

static void
test_reply_record_roundtrip(void)
{
    uint8_t       buf[256];
    const uint8_t payload[] = { 0xde, 0xad, 0xbe, 0xef, 0x00, 0x42, 0x99 };
    uint32_t      len, seqid = 0;
    const uint8_t*data     = NULL;
    uint32_t      data_len = 0;

    len = nfs4_drc_reply_serialize(buf, sizeof(buf), 12345, payload,
                                   sizeof(payload));
    CHECK(len == 12 + sizeof(payload));
    CHECK(nfs4_drc_reply_parse(buf, len, &seqid, &data, &data_len) == 0);
    CHECK(seqid == 12345);
    CHECK(data_len == sizeof(payload));
    CHECK(memcmp(data, payload, sizeof(payload)) == 0);

    CHECK(nfs4_drc_reply_serialize(buf, 4, 1, payload, sizeof(payload)) == 0);
    CHECK(nfs4_drc_reply_parse(buf, 3, &seqid, &data, &data_len) != 0);

    printf("ok: reply_record_roundtrip\n");
} /* test_reply_record_roundtrip */

/* ------------------------------------------------------------------ *
*  End-to-end reconstruction (the cross-reboot proof)                *
* ------------------------------------------------------------------ */

static void
test_cross_reboot_replay(void)
{
    struct nfs4_client_table       table_a, table_b;
    struct nfs4_session           *session;
    struct nfs4_drc_session_record srec;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    uint8_t                        sbuf[4096];
    uint8_t                        rbuf[256];
    const uint8_t                  reply_bytes[] = "CACHED-MKDIR-OK-REPLY";
    const uint32_t                 SLOT = 2,SEQ = 5;
    uint32_t                       slen,rlen,pseqid,pdata_len;
    const uint8_t                 *pdata;
    struct nfs_request             req;
    bool                           is_replay = false;
    nfsstat4                       status;
    static const uint8_t           owner[] = "co_owner_reboot";
    uint64_t                       clientid;

    /* --- instance A: a live persistent session with one cached reply --- */
    nfs4_client_table_init(&table_a);
    clientid = nfs4_client_register(&table_a,TEST_CLIENTID(),owner,(int) sizeof(owner) - 1,
                                    0x1234ULL,40,NULL,NULL);
    session = nfs4_create_session(&table_a,clientid,0,8,4096,
                                  NULL,NULL,NULL,true);
    CHECK(session != NULL);
    memcpy(sessionid,session->nfs4_session_id,NFS4_SESSIONID_SIZE);

    /* Persist its metadata + the cached reply exactly as the write path does. */
    memset(&srec,0,sizeof(srec));
    srec.clientid              = session->client_unified->client_id;
    srec.verifier              = session->client_unified->verifier;
    srec.princ_flavor          = 1;
    srec.replay_max_slots      = session->replay_max_slots;
    srec.replay_maxresp_cached = session->replay_maxresp_cached;
    srec.fore                  = session->nfs4_session_fore_attrs;
    srec.back                  = session->nfs4_session_back_attrs;
    srec.cb_program            = 0x40000123;
    srec.owner_len             = sizeof(owner) - 1;
    memcpy(srec.owner,owner,srec.owner_len);

    slen = nfs4_drc_session_serialize(sbuf,sizeof(sbuf),&srec);
    CHECK(slen > 0);
    rlen = nfs4_drc_reply_serialize(rbuf,sizeof(rbuf),SEQ,reply_bytes,
                                    sizeof(reply_bytes));
    CHECK(rlen > 0);

    /* --- reboot: instance A's in-memory state is gone --- */
    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_a,NULL,NULL);
    nfs4_client_table_free(&table_a);

    /* --- instance B: cold-start reconstruction from the persisted bytes --- */
    nfs4_client_table_init(&table_b);

    CHECK(nfs4_drc_session_deserialize(sbuf,slen,&srec) == 0);
    nfs_client_put(nfs4_drc_reconstruct_session(&table_b,sessionid,&srec,
                                                0x9999ULL,
                                                NFS4_MAX_REPLY_CACHE_SLOTS));

    /* The session is back, under its ORIGINAL sessionid. */
    session = nfs4_session_lookup(&table_b, sessionid);
    CHECK(session != NULL);
    CHECK(memcmp(session->nfs4_session_id, sessionid, NFS4_SESSIONID_SIZE) == 0);
    CHECK(session->nfs4_session_clientid == srec.clientid);
    CHECK(session->nfs4_session_persist);
    /* With its callback program, which a backchannel the client binds to it
     * after the failover gives the client's callback path. */
    CHECK(session->nfs4_session_cb_program == 0x40000123);

    /* Every slot of the rebuilt session waits for either a reply record or
     * the client's own seqid; none demands seqid 1. */
    CHECK(nfs4_slot_state(&session->replay_slots[SLOT]) == NFS4_SLOT_RESYNC);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_RESYNC);

    /* Repopulate the slot from the persisted reply. */
    CHECK(nfs4_drc_reply_parse(rbuf,rlen,&pseqid,&pdata,&pdata_len) == 0);
    CHECK(nfs4_drc_repopulate_slot(session,SLOT,pseqid,pdata,pdata_len,NULL) ==
          NFS4_DRC_REPOPULATE_INSTALLED);
    CHECK(nfs4_slot_state(&session->replay_slots[SLOT]) == NFS4_SLOT_CACHED);
    nfs4_session_hydrate_done(session);

    /* The decisive check: a retransmit on {SLOT, SEQ} is served from cache,
     * i.e. cross-reboot exactly-once holds. */
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    status = nfs4_replay_slot_acquire(session,SLOT,SEQ,true,&req,
                                      &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(is_replay);
    CHECK(req.replay_action == NFS4_REPLAY_ACTION_FROM_CACHE);
    CHECK(session->replay_slots[SLOT].cached_len == sizeof(reply_bytes));
    CHECK(memcmp(session->replay_slots[SLOT].cached_buf,reply_bytes,
                 sizeof(reply_bytes)) == 0);

    nfs4_request_release_sessions(&req);
    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_b,NULL,NULL);
    nfs4_client_table_free(&table_b);

    printf("ok: cross_reboot_replay\n");
} /* test_cross_reboot_replay */

/*
 * Build a persistent session on instance A, "reboot", and rebuild it on
 * instance B from the persisted session record alone.  Initialises *table_b;
 * the caller owns the returned session's reference (nfs4_session_put) and the
 * table's teardown (nfs4_client_table_destroy_unified, then
 * nfs4_client_table_free).  No reply record is replayed and the reply scan is
 * not marked done: the session still has replay_hydrating set.
 */
static struct nfs4_session*
rebuild_session_after_reboot(struct nfs4_client_table*table_b)
{
    struct nfs4_client_table       table_a;
    struct nfs4_session           *session;
    struct nfs4_drc_session_record srec;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    uint8_t                        sbuf[4096];
    uint32_t                       slen;
    static const uint8_t           owner[] = "co_owner_resync";
    uint64_t                       clientid;

    nfs4_client_table_init(&table_a);
    clientid = nfs4_client_register(&table_a,TEST_CLIENTID(),owner,(int) sizeof(owner) - 1,
                                    0x1234ULL,40,NULL,NULL);
    session = nfs4_create_session(&table_a,clientid,0,8,4096,
                                  NULL,NULL,NULL,true);
    CHECK(session != NULL);
    memcpy(sessionid,session->nfs4_session_id,NFS4_SESSIONID_SIZE);

    memset(&srec,0,sizeof(srec));
    srec.clientid              = session->client_unified->client_id;
    srec.verifier              = session->client_unified->verifier;
    srec.princ_flavor          = 1;
    srec.replay_max_slots      = session->replay_max_slots;
    srec.replay_maxresp_cached = session->replay_maxresp_cached;
    srec.fore                  = session->nfs4_session_fore_attrs;
    srec.back                  = session->nfs4_session_back_attrs;
    srec.owner_len             = sizeof(owner) - 1;
    memcpy(srec.owner,owner,srec.owner_len);

    slen = nfs4_drc_session_serialize(sbuf,sizeof(sbuf),&srec);
    CHECK(slen > 0);

    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_a,NULL,NULL);
    nfs4_client_table_free(&table_a);

    nfs4_client_table_init(table_b);
    CHECK(nfs4_drc_session_deserialize(sbuf,slen,&srec) == 0);
    nfs_client_put(nfs4_drc_reconstruct_session(table_b,sessionid,&srec,
                                                0x9999ULL,
                                                NFS4_MAX_REPLY_CACHE_SLOTS));
    session = nfs4_session_lookup(table_b,sessionid);
    CHECK(session != NULL);
    return session;
} /* rebuild_session_after_reboot */

/*
 * The slot's last request before the restart was a WRITE, READ or GETATTR,
 * which the client does not ask to cache, so no reply record exists for it
 * and its seqid is unknown to the rebuilt session.  The client carries on at
 * its next seqid: the slot takes that seqid, answers the request as an
 * uncached retry, and the client's resend at the following seqid runs as a
 * new request.
 */
static void
test_cross_reboot_uncached_slot_resyncs(void)
{
    struct nfs4_client_table table_b;
    struct nfs4_session     *session;
    const uint32_t           SLOT = 3,NEXT = 31;
    struct nfs_request       req;
    bool                     is_replay = true;
    nfsstat4                 status;

    session = rebuild_session_after_reboot(&table_b);

    CHECK(nfs4_slot_state(&session->replay_slots[SLOT]) == NFS4_SLOT_RESYNC);

    /* The reply scan finishes without a record for the slot. */
    nfs4_session_hydrate_done(session);
    CHECK(nfs4_slot_state(&session->replay_slots[SLOT]) == NFS4_SLOT_RESYNC);

    /* The client's next request on the slot, at its own seqid. */
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    status = nfs4_replay_slot_acquire(session,SLOT,NEXT,false,&req,
                                      &is_replay);
    CHECK(status == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(!is_replay);
    CHECK(nfs4_slot_state(&session->replay_slots[SLOT]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[SLOT]) == NEXT);

    /* The client resends it as a new request at the next seqid. */
    nfs4_request_release_sessions(&req);
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    status = nfs4_replay_slot_acquire(session,SLOT,NEXT + 1,false,&req,
                                      &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(!is_replay);
    CHECK(req.replay_action == NFS4_REPLAY_ACTION_NEW);
    nfs4_replay_slot_finalize(&req);
    CHECK(nfs4_slot_state(&session->replay_slots[SLOT]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[SLOT]) == NEXT + 1);

    nfs4_request_release_sessions(&req);
    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_b,NULL,NULL);
    nfs4_client_table_free(&table_b);

    printf("ok: cross_reboot_uncached_slot_resyncs\n");
} /* test_cross_reboot_uncached_slot_resyncs */

/*
 * A retransmit of a cachethis=true request whose reply record is persisted
 * reaches the rebuilt session while the reply scan is still running.  The
 * record may not have been read yet, so the slot must neither resync to the
 * retransmit's seqid (the client would resend at seqid+1 and run the request
 * a second time) nor let the scan then drop the record as stale.  It answers
 * NFS4ERR_DELAY and stays in RESYNC; the scan installs the record, and the
 * client's retry after the scan replays it.
 */
static void
test_cross_reboot_retry_waits_for_reply_scan(void)
{
    struct nfs4_client_table table_b;
    struct nfs4_session     *session;
    const uint8_t            bytes[] = "CACHED-REMOVE-OK-REPLY";
    const uint32_t           SLOT = 1,SEQ = 12;
    struct nfs_request       req;
    bool                     is_replay = true;
    nfsstat4                 status;

    session = rebuild_session_after_reboot(&table_b);
    CHECK(nfs4_session_is_hydrating(session));
    CHECK(nfs4_session_state(session) == NFS4_SESSION_HYDRATING);

    /* Admission answers DELAY while the hydrate runs, and holds no count. */
    CHECK(nfs4_session_admit(NULL,session) == NFS4ERR_DELAY);
    CHECK(atomic_load(&session->admitted) == 0);

    /* The retransmit arrives before the scan has reached its record. */
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    status = nfs4_replay_slot_acquire(session,SLOT,SEQ,true,&req,
                                      &is_replay);
    CHECK(status == NFS4ERR_DELAY);
    CHECK(!is_replay);
    CHECK(req.replay_slot == NULL);
    CHECK(atomic_load(&session->replay_slots[SLOT].state_word) ==
          nfs4_slot_word(0,NFS4_SLOT_RESYNC));

    /* The scan installs the record, then finishes. */
    CHECK(nfs4_drc_repopulate_slot(session,SLOT,SEQ,bytes,sizeof(bytes),NULL) ==
          NFS4_DRC_REPOPULATE_INSTALLED);
    nfs4_session_hydrate_done(session);
    CHECK(!nfs4_session_is_hydrating(session));
    CHECK(nfs4_session_state(session) == NFS4_SESSION_ACTIVE);
    CHECK(nfs4_session_admit(NULL,session) == NFS4_OK);
    nfs4_session_unadmit(NULL,session);

    /* The client's retry of the same request replays the cached reply, with
     * the slot pinned IN_PROGRESS for the send. */
    nfs4_request_release_sessions(&req);
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    status = nfs4_replay_slot_acquire(session,SLOT,SEQ,true,&req,
                                      &is_replay);
    CHECK(status == NFS4_OK);
    CHECK(is_replay);
    CHECK(req.replay_action == NFS4_REPLAY_ACTION_FROM_CACHE);
    CHECK(req.replay_slot == &session->replay_slots[SLOT]);
    CHECK(atomic_load(&session->replay_slots[SLOT].state_word) ==
          nfs4_slot_word(SEQ,NFS4_SLOT_IN_PROGRESS));
    CHECK(session->replay_slots[SLOT].cached_len == sizeof(bytes));
    CHECK(memcmp(session->replay_slots[SLOT].cached_buf,bytes,
                 sizeof(bytes)) == 0);

    nfs4_replay_slot_replay_done(&req);
    CHECK(atomic_load(&session->replay_slots[SLOT].state_word) ==
          nfs4_slot_word(SEQ,NFS4_SLOT_CACHED));

    nfs4_request_release_sessions(&req);
    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_b,NULL,NULL);
    nfs4_client_table_free(&table_b);

    printf("ok: cross_reboot_retry_waits_for_reply_scan\n");
} /* test_cross_reboot_retry_waits_for_reply_scan */

/*
 * A session destroyed (or reaped) while its hydrate is still running is
 * RETIRING.  The hydrate finishing afterwards must not make it ACTIVE again:
 * it stays retired and admission keeps answering BADSESSION, not DELAY.
 */
static void
test_retire_during_hydrate_stays_retired(void)
{
    struct nfs4_client_table table_b;
    struct nfs4_session     *session;

    session = rebuild_session_after_reboot(&table_b);
    CHECK(nfs4_session_state(session) == NFS4_SESSION_HYDRATING);

    /* Retired while nothing is admitted: straight to RECLAIMABLE, parked for
     * its cleanup, which drops the table's reference. */
    nfs4_destroy_session(&table_b,session->nfs4_session_id);
    CHECK(nfs4_session_state(session) == NFS4_SESSION_RECLAIMABLE);
    CHECK(nfs4_session_admit(NULL,session) == NFS4ERR_BADSESSION);

    nfs4_session_hydrate_done(session);
    CHECK(nfs4_session_is_retired(session));
    CHECK(nfs4_session_state(session) != NFS4_SESSION_ACTIVE);
    CHECK(nfs4_session_admit(NULL,session) == NFS4ERR_BADSESSION);
    CHECK(atomic_load(&session->admitted) == 0);
    CHECK(atomic_load(&session->refcount) == 2);
    nfs4_session_reclaim_run(NULL,nfs4_client_take_reclaimable_locked(&table_b));
    CHECK(atomic_load(&session->refcount) == 1);

    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_b,NULL,NULL);
    nfs4_client_table_free(&table_b);

    printf("ok: retire_during_hydrate_stays_retired\n");
} /* test_retire_during_hydrate_stays_retired */

/*
 * Once the reply scan is over, nfs4_drc_repopulate_slot fills a slot only
 * while it is in RESYNC, and says what became of each record.  A slot a live
 * request has resynced carries the client's current seqid; installing an older
 * cached reply over it would answer the client's next request
 * NFS4ERR_SEQ_MISORDERED, so the record is stale, as is one for a slot already
 * filled at another seqid, one whose resync is in flight, or one past the slot
 * table.  A repeat of the record a slot holds, or one for a request at that
 * seqid still executing, is kept.  One too large for the session keeps its
 * seqid, uncached.
 */
static void
test_repopulate_only_fills_a_resync_slot(void)
{
    enum { TEST_BIG = 4097 };  /* > the session's replay_maxresp_cached */
    struct nfs4_client_table table_b;
    struct nfs4_session     *session;
    const uint8_t            bytes[] = "CACHED-REPLY";
    uint8_t                  big[TEST_BIG];
    struct nfs_request       req;
    bool                     is_replay;
    nfsstat4                 status;

    session = rebuild_session_after_reboot(&table_b);
    nfs4_session_hydrate_done(session);

    /* A live request resyncs slot 2 at seqid 7, then a record for the slot
     * is offered. */
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    status = nfs4_replay_slot_acquire(session,2,7,false,&req,&is_replay);
    CHECK(status == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(nfs4_drc_repopulate_slot(session,2,5,bytes,sizeof(bytes),NULL) ==
          NFS4_DRC_REPOPULATE_STALE);
    CHECK(nfs4_slot_state(&session->replay_slots[2]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[2]) == 7);
    CHECK(session->replay_slots[2].cached_buf == NULL);
    CHECK(session->replay_bytes_in_use == 0);

    /* A record for an untouched slot installs; a second one for the same
     * slot is ignored (one record per slot is the invariant). */
    CHECK(nfs4_drc_repopulate_slot(session,1,9,bytes,sizeof(bytes),NULL) ==
          NFS4_DRC_REPOPULATE_INSTALLED);
    CHECK(nfs4_slot_state(&session->replay_slots[1]) == NFS4_SLOT_CACHED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[1]) == 9);
    CHECK(session->replay_slots[1].cached_len == sizeof(bytes));
    CHECK(session->replay_bytes_in_use == sizeof(bytes));
    CHECK(nfs4_drc_repopulate_slot(session,1,10,bytes,sizeof(bytes),NULL) ==
          NFS4_DRC_REPOPULATE_STALE);
    CHECK(nfs4_slot_state(&session->replay_slots[1]) == NFS4_SLOT_CACHED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[1]) == 9);
    CHECK(session->replay_bytes_in_use == sizeof(bytes));

    /* A repeat of the installed record is the live slot's own: kept. */
    CHECK(nfs4_drc_repopulate_slot(session,1,9,bytes,sizeof(bytes),NULL) ==
          NFS4_DRC_REPOPULATE_KEPT);
    CHECK(nfs4_slot_state(&session->replay_slots[1]) == NFS4_SLOT_CACHED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[1]) == 9);
    CHECK(session->replay_bytes_in_use == sizeof(bytes));

    /* A record whose payload exceeds the session's cached-reply limit is not
     * installed, but its seqid is: a retransmit is an uncached retry. */
    memset(big,'b',sizeof(big));
    CHECK(nfs4_drc_repopulate_slot(session,0,4,big,sizeof(big),NULL) ==
          NFS4_DRC_REPOPULATE_UNCACHED);
    CHECK(nfs4_slot_state(&session->replay_slots[0]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[0]) == 4);
    CHECK(session->replay_slots[0].cached_buf == NULL);
    CHECK(session->replay_bytes_in_use == sizeof(bytes));

    /* A resync in flight is not the slot's own record: stale, untouched. */
    atomic_store(&session->replay_slots[4].state_word,
                 nfs4_slot_word(5,NFS4_SLOT_RESYNCING));
    CHECK(nfs4_drc_repopulate_slot(session,4,5,bytes,sizeof(bytes),NULL) ==
          NFS4_DRC_REPOPULATE_STALE);
    CHECK(atomic_load(&session->replay_slots[4].state_word) ==
          nfs4_slot_word(5,NFS4_SLOT_RESYNCING));
    CHECK(session->replay_bytes_in_use == sizeof(bytes));

    /* A new request at this seqid still executing: its record is kept. */
    atomic_store(&session->replay_slots[5].state_word,
                 nfs4_slot_word(6,NFS4_SLOT_IN_PROGRESS));
    CHECK(nfs4_drc_repopulate_slot(session,5,6,bytes,sizeof(bytes),NULL) ==
          NFS4_DRC_REPOPULATE_KEPT);
    CHECK(atomic_load(&session->replay_slots[5].state_word) ==
          nfs4_slot_word(6,NFS4_SLOT_IN_PROGRESS));
    CHECK(session->replay_slots[5].cached_buf == NULL);
    CHECK(session->replay_bytes_in_use == sizeof(bytes));

    /* A slot id past the table is dropped. */
    CHECK(nfs4_drc_repopulate_slot(session,session->replay_max_slots,4,
                                   bytes,sizeof(bytes),NULL) ==
          NFS4_DRC_REPOPULATE_STALE);

    nfs4_request_release_sessions(&req);
    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_b,NULL,NULL);
    nfs4_client_table_free(&table_b);

    printf("ok: repopulate_only_fills_a_resync_slot\n");
} /* test_repopulate_only_fills_a_resync_slot */

/*
 * A reply record read back from the KV store may come from a peer, another
 * build or a partial write.  An empty one must not be installed as CACHED,
 * though its seqid is, and a cached reply that cannot be re-sent must degrade
 * to an uncached retry instead of aborting the server.
 */
static void
test_unreplayable_hydrated_reply(void)
{
    struct nfs4_client_table table_b;
    struct nfs4_session     *session;
    struct nfs_request       req;
    struct COMPOUND4args     args;
    struct nfs_argop4        argops[2];
    struct nfs_resop4        resops[2];
    static const uint8_t     good[]    = "CACHED-RESULTS";
    const uint32_t           SEQ       = 7;
    bool                     is_replay = false;

    session = rebuild_session_after_reboot(&table_b);

    /* An empty record keeps its seqid, uncached, and stays in the store. */
    CHECK(nfs4_drc_repopulate_slot(session,1,SEQ,good,0,NULL) ==
          NFS4_DRC_REPOPULATE_UNCACHED);
    CHECK(nfs4_slot_state(&session->replay_slots[1]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[1]) == SEQ);
    CHECK(session->replay_slots[1].cached_buf == NULL);
    CHECK(session->replay_slots[1].persisted);

    /* A good record is installed; if its replay then fails, the slot drops
     * the bytes and the COMPOUND answers as an uncached retry. */
    CHECK(nfs4_drc_repopulate_slot(session,3,SEQ,good,sizeof(good),NULL) ==
          NFS4_DRC_REPOPULATE_INSTALLED);
    CHECK(nfs4_slot_state(&session->replay_slots[3]) == NFS4_SLOT_CACHED);
    CHECK(atomic_load(&session->replay_bytes_in_use) == sizeof(good));
    CHECK(session->replay_slots[3].persisted);
    nfs4_session_hydrate_done(session);

    memset(&req,0,sizeof(req));
    memset(&args,0,sizeof(args));
    memset(argops,0,sizeof(argops));
    memset(resops,0,sizeof(resops));
    argops[0].argop   = OP_SEQUENCE;
    argops[1].argop   = OP_GETATTR;
    args.argarray     = argops;
    args.num_argarray = 2;
    nfs4_request_set_session(&req,session);
    req.args_compound             = &args;
    req.res_compound.resarray     = resops;
    req.res_compound.num_resarray = 2;
    is_replay                     = false;
    CHECK(nfs4_replay_slot_acquire(session,3,SEQ,true,&req,&is_replay) == NFS4_OK);
    CHECK(is_replay);

    CHECK(nfs4_replay_slot_replay_failed(&req) == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(req.res_compound.num_resarray == 2);
    CHECK(resops[1].resop == OP_GETATTR);
    CHECK(resops[1].opillegal.status == NFS4ERR_RETRY_UNCACHED_REP);
    CHECK(req.replay_slot == NULL);
    CHECK(nfs4_slot_state(&session->replay_slots[3]) == NFS4_SLOT_COMPLETED);
    CHECK(session->replay_slots[3].cached_buf == NULL);
    CHECK(atomic_load(&session->replay_bytes_in_use) == 0);
    /* The demoted seqid's record stays until the client moves past it. */
    CHECK(session->replay_slots[3].persisted);

    /* The next retransmit is an uncached retry; seqid+1 still advances. */
    nfs4_request_release_sessions(&req);
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    CHECK(nfs4_replay_slot_acquire(session,3,SEQ,true,&req,&is_replay) ==
          NFS4ERR_RETRY_UNCACHED_REP);
    nfs4_request_release_sessions(&req);
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    CHECK(nfs4_replay_slot_acquire(session,3,SEQ + 1,false,&req,&is_replay) ==
          NFS4_OK);
    CHECK(!is_replay);
    CHECK(!session->replay_slots[3].persisted);
    nfs4_replay_slot_finalize(&req);

    /* The empty record's slot answers its retransmit the same way. */
    nfs4_request_release_sessions(&req);
    memset(&req,0,sizeof(req));
    nfs4_request_set_session(&req,session);
    CHECK(nfs4_replay_slot_acquire(session,1,SEQ,true,&req,&is_replay) ==
          NFS4ERR_RETRY_UNCACHED_REP);

    nfs4_request_release_sessions(&req);
    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_b,NULL,NULL);
    nfs4_client_table_free(&table_b);

    printf("ok: unreplayable_hydrated_reply\n");
} /* test_unreplayable_hydrated_reply */

/*
 * A session record read back from the KV store is as untrusted as its reply
 * records: a slot count beyond what CREATE_SESSION grants is cut to that cap
 * (here a configured 256, above the compiled-in default), one within it
 * survives with every slot usable, an oversized cached-reply size is bounded,
 * and a reply length that would wrap is refused.
 */
static void
test_untrusted_session_record_bounded(void)
{
    enum { CAP = 256 };
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec;
    struct nfs4_session           *session;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    uint8_t                        reply[16];
    uint32_t                       p = 0,seqid,data_len;
    const uint8_t                 *data;
    static const uint8_t           owner[]     = "co_owner_bounded";
    static const uint8_t           bytes[]     = "SLOT-100-REPLY";
    static const uint32_t          persisted[] = { 0xFFFFFFFFu,CAP };

    for (int i = 0; i < 2; i++) {
        memset(sessionid,0x5E + i,NFS4_SESSIONID_SIZE);
        memset(&srec,0,sizeof(srec));
        srec.clientid              = TEST_T1(1,1,77);
        srec.verifier              = 0x7777ULL;
        srec.princ_flavor          = 1;
        srec.replay_max_slots      = persisted[i];
        srec.replay_maxresp_cached = 0xFFFFFFFFu;
        srec.owner_len             = sizeof(owner) - 1;
        memcpy(srec.owner,owner,srec.owner_len);

        nfs4_client_table_init(&table);
        nfs_client_put(nfs4_drc_reconstruct_session(&table,sessionid,&srec,
                                                    0x9999ULL,CAP));
        session = nfs4_session_lookup(&table,sessionid);
        CHECK(session != NULL);
        CHECK(session->replay_max_slots == CAP);
        CHECK(session->replay_slots != NULL);
        CHECK(session->replay_maxresp_cached == NFS4_MAX_CACHED_RESPONSE_SIZE);
        CHECK(nfs4_drc_repopulate_slot(session,100,3,bytes,sizeof(bytes),
                                       NULL) == NFS4_DRC_REPOPULATE_INSTALLED);
        nfs4_session_hydrate_done(session);
        nfs4_session_put_for(session,NFS4_REF_CALLER);
        nfs4_client_table_destroy_unified(&table,NULL,NULL);
        nfs4_client_table_free(&table);
    }

    nfs_kv_put_le32(reply,&p,0x3250524Eu); /* "NRP2" */
    nfs_kv_put_le32(reply,&p,5);
    nfs_kv_put_le32(reply,&p,0xFFFFFFFFu);
    CHECK(nfs4_drc_reply_parse(reply,p,&seqid,&data,&data_len) == -1);

    printf("ok: untrusted_session_record_bounded\n");
} /* test_untrusted_session_record_bounded */

/*
 * A session rebuilt from a record whose CREATE_SESSION flags carry
 * CONN_BACK_CHAN had a back channel before the restart and has none now:
 * SEQUENCE reports CB_PATH_DOWN_SESSION for it (back_ever and no back
 * association, nfs4_proc_sequence.c).  A record without the flag is a
 * session that never asked for one, and is not told.  The record goes
 * through serialize and deserialize, as the cold load reads it.
 */
static void
test_restored_back_channel_reported_down(void)
{
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec;
    struct nfs4_session           *session;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    uint8_t                        sbuf[4096];
    uint32_t                       slen;
    static const uint8_t           owner[] = "co_owner_back_ever";

    static const uint32_t          case_flags[] = {
        0,
        CREATE_SESSION4_FLAG_CONN_BACK_CHAN,
        CREATE_SESSION4_FLAG_CONN_BACK_CHAN | CREATE_SESSION4_FLAG_PERSIST |
        NFS4_DRC_SESSION_RECLAIM_COMPLETE,
        CREATE_SESSION4_FLAG_PERSIST | NFS4_DRC_SESSION_RECLAIM_COMPLETE,
    };
    static const bool              case_back_ever[] = { false,true,true,false };

    for (unsigned i = 0; i < sizeof(case_flags) / sizeof(case_flags[0]); i++) {
        memset(sessionid,0x6A + i,NFS4_SESSIONID_SIZE);
        memset(&srec,0,sizeof(srec));
        srec.clientid              = TEST_T1(1,1,88 + i);
        srec.verifier              = 0x8888ULL;
        srec.princ_flavor          = 1;
        srec.replay_max_slots      = 8;
        srec.replay_maxresp_cached = 4096;
        srec.cb_program            = 0x40000000;
        srec.flags                 = case_flags[i];
        srec.owner_len             = sizeof(owner) - 1;
        memcpy(srec.owner,owner,srec.owner_len);
        slen = nfs4_drc_session_serialize(sbuf,sizeof(sbuf),&srec);
        CHECK(slen > 0);
        CHECK(nfs4_drc_session_deserialize(sbuf,slen,&srec) == 0);
        CHECK(srec.flags == case_flags[i]);

        nfs4_client_table_init(&table);
        nfs_client_put(nfs4_drc_reconstruct_session(&table,sessionid,&srec,
                                                    0x9999ULL,
                                                    NFS4_MAX_REPLY_CACHE_SLOTS));
        session = nfs4_session_lookup(&table,sessionid);
        CHECK(session != NULL);
        CHECK(nfs4_session_back_ever(session) == case_back_ever[i]);
        /* No connection is bound to the rebuilt session. */
        CHECK(!nfs4_session_has_back(session));
        nfs4_session_hydrate_done(session);
        nfs4_session_put_for(session,NFS4_REF_CALLER);
        nfs4_client_table_destroy_unified(&table,NULL,NULL);
        nfs4_client_table_free(&table);
    }

    printf("ok: restored_back_channel_reported_down\n");
} /* test_restored_back_channel_reported_down */

/*
 * The reply scan meets a slot's records in key order, not seqid order, and a
 * crash between persisting seqid+1 and deleting seqid leaves both.  While the
 * scan runs, each slot keeps its newest record, even one whose bytes were not
 * kept, and the record it replaces is handed back for deletion.
 */
static void
test_repopulate_keeps_newest_seqid(void)
{
    struct nfs4_client_table table_b;
    struct nfs4_session     *session;
    static const uint8_t     a[] = "REPLY-A";
    static const uint8_t     b[] = "REPLY-BB";
    int64_t                  superseded;

    session = rebuild_session_after_reboot(&table_b);

    /* A newer record whose bytes are not kept still pins its seqid against
     * an older valid one. */
    CHECK(nfs4_drc_repopulate_slot(session,1,256,a,0,&superseded) ==
          NFS4_DRC_REPOPULATE_UNCACHED);
    CHECK(superseded == -1);
    CHECK(nfs4_drc_repopulate_slot(session,1,255,a,sizeof(a),&superseded) ==
          NFS4_DRC_REPOPULATE_STALE);
    CHECK(superseded == -1);
    CHECK(nfs4_slot_state(&session->replay_slots[1]) == NFS4_SLOT_COMPLETED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[1]) == 256);

    /* A newer record replaces an older one, which is handed back; an older
     * one met afterwards is stale, and the installed one met again is kept. */
    CHECK(nfs4_drc_repopulate_slot(session,2,10,a,sizeof(a),&superseded) ==
          NFS4_DRC_REPOPULATE_INSTALLED);
    CHECK(nfs4_drc_repopulate_slot(session,2,11,b,sizeof(b),&superseded) ==
          NFS4_DRC_REPOPULATE_INSTALLED);
    CHECK(superseded == 10);
    CHECK(nfs4_drc_repopulate_slot(session,2,9,a,sizeof(a),&superseded) ==
          NFS4_DRC_REPOPULATE_STALE);
    CHECK(nfs4_drc_repopulate_slot(session,2,11,b,sizeof(b),&superseded) ==
          NFS4_DRC_REPOPULATE_KEPT);
    CHECK(superseded == -1);
    CHECK(nfs4_slot_state(&session->replay_slots[2]) == NFS4_SLOT_CACHED);
    CHECK(nfs4_slot_seqid(&session->replay_slots[2]) == 11);
    CHECK(session->replay_slots[2].cached_len == sizeof(b));
    CHECK(atomic_load(&session->replay_bytes_in_use) == sizeof(b));

    /* Wrap-aware: 1 follows 0xFFFFFFFF. */
    CHECK(nfs4_drc_repopulate_slot(session,3,0xFFFFFFFFu,a,sizeof(a),
                                   &superseded) ==
          NFS4_DRC_REPOPULATE_INSTALLED);
    CHECK(nfs4_drc_repopulate_slot(session,3,1,b,sizeof(b),&superseded) ==
          NFS4_DRC_REPOPULATE_INSTALLED);
    CHECK(superseded == 0xFFFFFFFFu);
    CHECK(nfs4_slot_seqid(&session->replay_slots[3]) == 1);
    CHECK(atomic_load(&session->replay_bytes_in_use) == 2 * sizeof(b));

    /* Once the scan is over, a slot that is not in RESYNC is the live one's. */
    nfs4_session_hydrate_done(session);
    CHECK(nfs4_drc_repopulate_slot(session,2,12,b,sizeof(b),&superseded) ==
          NFS4_DRC_REPOPULATE_STALE);
    CHECK(superseded == -1);
    CHECK(nfs4_slot_seqid(&session->replay_slots[2]) == 11);

    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_b,NULL,NULL);
    nfs4_client_table_free(&table_b);

    printf("ok: repopulate_keeps_newest_seqid\n");
} /* test_repopulate_keeps_newest_seqid */

/* ------------------------------------------------------------------ *
*  Hydrated session: the reclaim obligation                          *
* ------------------------------------------------------------------ */

/*
 * A client whose 4.1 session is rebuilt out of the KV store resumes it without
 * ever seeing NFS4ERR_BADSESSION, so it runs no EXCHANGE_ID and no
 * CREATE_SESSION and nothing in the protocol ever prompts it for a
 * RECLAIM_COMPLETE.  RFC 8881 section 18.51.3 attaches that obligation to
 * establishing a NEW client ID, which this client did not do, so the
 * reconstructed record must come back already carrying the mark.  Without it
 * the per-client gate in chimera_nfs4_open() refuses every non-reclaim OPEN
 * with NFS4ERR_GRACE for the life of the mount -- that gate has no deadline,
 * unlike the server-wide window.
 */
static void
test_cross_reboot_reclaim_complete(void)
{
    struct nfs4_client_table       table_a,table_b;
    struct nfs4_session           *session;
    struct nfs4_drc_session_record srec;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    uint8_t                        sbuf[4096];
    uint32_t                       slen;
    static const uint8_t           owner[] = "co_owner_hydrated";
    uint64_t                       clientid;

    /* --- instance A: a live 4.1 session that never sent RECLAIM_COMPLETE,
     * which is the ordinary state of a persisted record: the session is
     * written at CREATE_SESSION, before any RECLAIM_COMPLETE could arrive. */
    nfs4_client_table_init(&table_a);
    clientid = nfs4_client_register(&table_a,TEST_CLIENTID(),owner,(int) sizeof(owner) - 1,
                                    0x4321ULL,41,NULL,NULL);
    session = nfs4_create_session(&table_a,clientid,0,8,4096,
                                  NULL,NULL,NULL,true);
    CHECK(session != NULL);
    memcpy(sessionid,session->nfs4_session_id,NFS4_SESSIONID_SIZE);
    CHECK(!nfs4_client_reclaim_complete(&table_a,clientid));

    memset(&srec,0,sizeof(srec));
    srec.clientid              = session->client_unified->client_id;
    srec.verifier              = session->client_unified->verifier;
    srec.princ_flavor          = 1;
    srec.replay_max_slots      = session->replay_max_slots;
    srec.replay_maxresp_cached = session->replay_maxresp_cached;
    srec.fore                  = session->nfs4_session_fore_attrs;
    srec.back                  = session->nfs4_session_back_attrs;
    srec.owner_len             = sizeof(owner) - 1;
    memcpy(srec.owner,owner,srec.owner_len);

    slen = nfs4_drc_session_serialize(sbuf,sizeof(sbuf),&srec);
    CHECK(slen > 0);

    /* --- reboot --- */
    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_a,NULL,NULL);
    nfs4_client_table_free(&table_a);

    /* --- instance B: the lazy hydrate a SEQUENCE on the old sessionid runs */
    nfs4_client_table_init(&table_b);
    CHECK(nfs4_drc_session_deserialize(sbuf,slen,&srec) == 0);
    nfs_client_put(nfs4_drc_reconstruct_session(&table_b,sessionid,&srec,
                                                0x9999ULL,
                                                NFS4_MAX_REPLY_CACHE_SLOTS));

    session = nfs4_session_lookup(&table_b,sessionid);
    CHECK(session != NULL);

    /* The decisive check, asked of the clientid the OPEN gate actually uses:
     * chimera_nfs4_open() passes req->session->nfs4_session_clientid.  The
     * restored client is not held to a reclaim it has no way to learn it
     * owes. */
    CHECK(nfs4_client_reclaim_complete(&table_b,
                                       session->nfs4_session_clientid));

    nfs4_session_put_for(session,NFS4_REF_CALLER);
    nfs4_client_table_destroy_unified(&table_b,NULL,NULL);
    nfs4_client_table_free(&table_b);

    printf("ok: cross_reboot_reclaim_complete\n");
} /* test_cross_reboot_reclaim_complete */

/*
 * A client rebuilt after its node DIED is the exception to the test above: its
 * state's grace window is open on the new node, so it is asked to reclaim, and
 * the mark the rebuild set is cleared so its CLAIM_PREVIOUS gets through.
 * Whether its non-reclaim OPENs then wait for a RECLAIM_COMPLETE depends on
 * the evidence its session record carries.
 */
static void
test_failover_client_must_reclaim(void)
{
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec,out;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    uint8_t                        sbuf[4096];
    uint32_t                       slen;
    static const uint8_t           owner[] = "co_owner_failed_over";
    uint64_t                       clientid;
    struct nfs_client             *unified;
    struct nfs_client             *other;
    uint8_t                        sessionid2[NFS4_SESSIONID_SIZE];

    clientid = TEST_T1(2,1,9);
    memset(sessionid,0x6B,NFS4_SESSIONID_SIZE);

    memset(&srec,0,sizeof(srec));
    srec.clientid              = clientid;
    srec.verifier              = 0x7777ULL;
    srec.princ_flavor          = 1;
    srec.replay_max_slots      = 8;
    srec.replay_maxresp_cached = 4096;
    srec.flags                 = NFS4_DRC_SESSION_RECLAIM_COMPLETE;
    srec.owner_len             = sizeof(owner) - 1;
    memcpy(srec.owner,owner,srec.owner_len);

    /* The evidence bit survives the record round-trip. */
    slen = nfs4_drc_session_serialize(sbuf,sizeof(sbuf),&srec);
    CHECK(slen > 0);
    CHECK(nfs4_drc_session_deserialize(sbuf,slen,&out) == 0);
    CHECK(out.flags & NFS4_DRC_SESSION_RECLAIM_COMPLETE);

    /* No evidence: the client owes a RECLAIM_COMPLETE before non-reclaim
     * OPENs, and its first one is not COMPLETE_ALREADY. */
    nfs4_client_table_init(&table);
    unified = nfs4_drc_reconstruct_session(&table,sessionid,&srec,0x9999ULL,
                                           NFS4_MAX_REPLY_CACHE_SLOTS);
    CHECK(nfs4_client_reclaim_complete(&table,clientid));
    CHECK(!nfs4_client_needs_reclaim_complete(&table,clientid));
    CHECK(!atomic_load(&unified->reclaim_needed));

    nfs4_client_mark_failover(&table,clientid,false);
    CHECK(!nfs4_client_reclaim_complete(&table,clientid));
    CHECK(nfs4_client_needs_reclaim_complete(&table,clientid));

    /* Reclaim is client-wide: a second session rebuilt later, without a
     * failover of its own, shares the flag every SEQUENCE reports. */
    memset(sessionid2,0x6C,NFS4_SESSIONID_SIZE);
    other = nfs4_drc_reconstruct_session(&table,sessionid2,&srec,0x9999ULL,
                                         NFS4_MAX_REPLY_CACHE_SLOTS);
    CHECK(other == unified);
    nfs_client_put(other);
    CHECK(atomic_load(&unified->reclaim_needed));

    CHECK(!nfs4_client_mark_reclaim_complete(&table,clientid));
    CHECK(!atomic_load(&unified->reclaim_needed));
    CHECK(!nfs4_client_needs_reclaim_complete(&table,clientid));
    CHECK(nfs4_client_mark_reclaim_complete(&table,clientid));

    /* Another of its sessions, rebuilt with the same failover decision, does
     * not undo the completed reclaim. */
    nfs4_client_mark_failover(&table,clientid,false);
    CHECK(nfs4_client_reclaim_complete(&table,clientid));
    CHECK(!atomic_load(&unified->reclaim_needed));
    nfs_client_put(unified);

    /* Evidence: it may still reclaim, but its OPENs are not held back. */
    clientid       = TEST_T1(2,1,10);
    srec.clientid  = clientid;
    srec.owner[0] ^= 1;
    memset(sessionid2,0x6D,NFS4_SESSIONID_SIZE);
    other = nfs4_drc_reconstruct_session(&table,sessionid2,&srec,0x9999ULL,
                                         NFS4_MAX_REPLY_CACHE_SLOTS);
    CHECK(other != NULL);
    nfs_client_put(other);
    nfs4_client_mark_failover(&table,clientid,true);
    CHECK(!nfs4_client_reclaim_complete(&table,clientid));
    CHECK(!nfs4_client_needs_reclaim_complete(&table,clientid));

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: failover_client_must_reclaim\n");
} /* test_failover_client_must_reclaim */

/*
 * Guard rails for the test above, so it cannot pass for the wrong reason.
 *
 * 1. A client that really did establish a new client ID in this instance owes
 *    its RECLAIM_COMPLETE (RFC 8881 section 18.51.3) and a second global one
 *    is NFS4ERR_COMPLETE_ALREADY (section 18.51.4).
 * 2. Reconstructing a session whose client ALREADY exists in the table must
 *    not stamp that client: nfs4_drc_ensure_client returns early for it, so
 *    the mark cannot leak into the legitimate new-client-ID path.
 */
static void
test_reclaim_complete_not_granted_to_new_clients(void)
{
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    static const uint8_t           owner[] = "co_owner_fresh";
    uint64_t                       clientid;

    nfs4_client_table_init(&table);
    clientid = nfs4_client_register(&table,TEST_CLIENTID(),owner,(int) sizeof(owner) - 1,
                                    0x5555ULL,41,NULL,NULL);

    /* (1) a freshly established client owes its RECLAIM_COMPLETE */
    CHECK(!nfs4_client_reclaim_complete(&table,clientid));
    CHECK(!nfs4_client_mark_reclaim_complete(&table,clientid));
    CHECK(nfs4_client_reclaim_complete(&table,clientid));
    CHECK(nfs4_client_mark_reclaim_complete(&table,clientid));

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    /* (2) reconstruction must not stamp a client that is already present */
    nfs4_client_table_init(&table);
    clientid = nfs4_client_register(&table,TEST_CLIENTID(),owner,(int) sizeof(owner) - 1,
                                    0x5555ULL,41,NULL,NULL);
    /* Any sessionid this table does not know will do: production hydrates
     * only on a lookup miss, so the id must not already be live here. */
    memset(sessionid,0xA5,NFS4_SESSIONID_SIZE);

    memset(&srec,0,sizeof(srec));
    srec.clientid              = clientid;
    srec.verifier              = 0x5555ULL;
    srec.princ_flavor          = 1;
    srec.replay_max_slots      = 8;
    srec.replay_maxresp_cached = 4096;
    srec.owner_len             = sizeof(owner) - 1;
    memcpy(srec.owner,owner,srec.owner_len);

    nfs_client_put(nfs4_drc_reconstruct_session(&table,sessionid,&srec,
                                                0x9999ULL,
                                                NFS4_MAX_REPLY_CACHE_SLOTS));
    CHECK(!nfs4_client_reclaim_complete(&table,clientid));

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: reclaim_complete_not_granted_to_new_clients\n");
} /* test_reclaim_complete_not_granted_to_new_clients */

/* ------------------------------------------------------------------ *
*  Hydrated client: retiring it leaves the by-owner table            *
* ------------------------------------------------------------------ */

/*
 * A client record rebuilt out of the KV store is hashed by owner as well as by
 * id, and every path that retires a record decides from
 * nfs4_client_in_owner_table whether to unhash it by owner.  A hydrated
 * record that is not flagged is freed while still hashed by owner, and the
 * next record added for that owner links itself in through the freed memory:
 * the write lands in whatever the allocator has handed out there since.
 *
 * The retirement exercised is the one a returning client takes when it
 * reboots: EXCHANGE_ID with a new verifier registers a superseding record
 * (RFC 8881 section 18.35.4 case 5), and CREATE_SESSION confirms it, retiring
 * the hydrated one.
 */
static void
test_hydrated_client_leaves_owner_table(void)
{
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec;
    struct nfs4_client_principal   princ;
    struct nfs4_exchange_id_result eid;
    struct nfs4_client            *c;
    struct nfs_client             *destroy_unified;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    static const uint8_t           owner[] = "co_owner_hydrated_reboot";
    uint64_t                       hydrated_id;

    nfs4_client_table_init(&table);

    /* --- a returning client, hydrated from its persisted session --- */
    hydrated_id = TEST_T1(1,1,7);
    memset(sessionid,0x5A,NFS4_SESSIONID_SIZE);

    memset(&srec,0,sizeof(srec));
    srec.clientid              = hydrated_id;
    srec.verifier              = 0x1111ULL;
    srec.princ_flavor          = 1;
    srec.replay_max_slots      = 8;
    srec.replay_maxresp_cached = 4096;
    srec.owner_len             = sizeof(owner) - 1;
    memcpy(srec.owner,owner,srec.owner_len);

    nfs_client_put(nfs4_drc_reconstruct_session(&table,sessionid,&srec,
                                                0x9999ULL,
                                                NFS4_MAX_REPLY_CACHE_SLOTS));

    HASH_FIND(nfs4_client_hh_by_owner,table.nfs4_ct_clients_by_owner,
              owner,sizeof(owner) - 1,c);
    CHECK(c != NULL);
    CHECK(c->nfs4_client_id == hydrated_id);

    /* --- the client reboots: a superseding registration... --- */
    memset(&princ,0,sizeof(princ));
    princ.flavor = srec.princ_flavor;

    nfs4_client_exchange_id(&table,owner,(int) sizeof(owner) - 1,0x2222ULL,
                            &princ,false,1,TEST_CLIENTID(),&eid);
    CHECK(eid.status == NFS4_OK);
    CHECK(eid.clientid != hydrated_id);
    CHECK(!eid.confirmed);

    /* ...which CREATE_SESSION confirms, retiring the hydrated record. */
    CHECK(nfs4_client_confirm(&table,eid.clientid,&destroy_unified));
    CHECK(destroy_unified != NULL);
    nfs_client_destroy(destroy_unified,NULL,NULL,true);

    /* The decisive check: the superseding record is the only one left, in
     * both tables. */
    CHECK(HASH_CNT(nfs4_client_hh_by_id,table.nfs4_ct_clients_by_id) == 1);
    CHECK(HASH_CNT(nfs4_client_hh_by_owner,
                   table.nfs4_ct_clients_by_owner) == 1);

    HASH_FIND(nfs4_client_hh_by_owner,table.nfs4_ct_clients_by_owner,
              owner,sizeof(owner) - 1,c);
    CHECK(c != NULL);
    CHECK(c->nfs4_client_id == eid.clientid);

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: hydrated_client_leaves_owner_table\n");
} /* test_hydrated_client_leaves_owner_table */

/* ------------------------------------------------------------------ *
*  Cancelled lease: a persisted session must not bring it back       *
* ------------------------------------------------------------------ */

/* Register a confirmed client with one persistent session; returns the session
 * with the caller's reference and fills its persisted record. */
static struct nfs4_session*
make_persistent_session(
    struct nfs4_client_table      *table,
    const uint8_t                 *owner,
    uint16_t                       owner_len,
    struct nfs4_drc_session_record*srec)
{
    struct nfs4_session*session;
    struct nfs4_client *c;
    uint64_t            clientid;

    clientid = nfs4_client_register(table,TEST_CLIENTID(),owner,owner_len,0x7777ULL,41,
                                    NULL,NULL);

    evpl_mutex_lock(&table->nfs4_ct_lock);
    HASH_FIND(nfs4_client_hh_by_id,table->nfs4_ct_clients_by_id,
              &clientid,sizeof(clientid),c);
    CHECK(c != NULL);
    c->nfs4_client_confirmed = 1;
    evpl_mutex_unlock(&table->nfs4_ct_lock);

    session = nfs4_create_session(table,clientid,0,8,4096,NULL,NULL,NULL,true);
    CHECK(session != NULL);

    memset(srec,0,sizeof(*srec));
    srec->clientid              = clientid;
    srec->verifier              = 0x7777ULL;
    srec->princ_flavor          = 1;
    srec->replay_max_slots      = session->replay_max_slots;
    srec->replay_maxresp_cached = session->replay_maxresp_cached;
    srec->owner_len             = owner_len;
    memcpy(srec->owner,owner,owner_len);

    return session;
} /* make_persistent_session */

/* Cancel the client's lease and fence its record, as the lease sweep does when
 * it reaps a confirmed client. */
static struct nfs4_client*
cancel_and_fence(
    struct nfs4_client_table*table,
    uint64_t                 clientid)
{
    struct nfs4_client*c;

    evpl_mutex_lock(&table->nfs4_ct_lock);
    HASH_FIND(nfs4_client_hh_by_id,table->nfs4_ct_clients_by_id,
              &clientid,sizeof(clientid),c);
    CHECK(c != NULL);
    c->unified->expired = 1;
    nfs4_client_fence_locked(table,c);
    evpl_mutex_unlock(&table->nfs4_ct_lock);

    return c;
} /* cancel_and_fence */

/*
 * The fence takes a cancelled client's 4.1 sessions out of memory so the next
 * SEQUENCE gets NFS4ERR_BADSESSION and the client registers a new clientid.  A
 * persistent session is still in the KV store, and that SEQUENCE then misses
 * and hydrates it.  The fence must queue the session's KV records for deletion,
 * and the hydrate must refuse to rebuild a session on the tombstone: otherwise
 * SEQUENCE succeeds again while every OPEN answers NFS4ERR_EXPIRED.
 */
static void
test_hydrate_refuses_fenced_client(void)
{
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec;
    struct nfs4_session           *session;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    struct nfs4_session           *reclaim;
    static const uint8_t           owner[] = "co_owner_fenced";

    nfs4_client_table_init(&table);
    session = make_persistent_session(&table,owner,sizeof(owner) - 1,&srec);
    memcpy(sessionid,session->nfs4_session_id,NFS4_SESSIONID_SIZE);
    nfs4_session_put_for(session,NFS4_REF_CALLER);

    cancel_and_fence(&table,srec.clientid);

    /* The session left memory, and it is parked, RECLAIMABLE, for its cleanup
     * (which deletes the KV records and drops the table's reference). */
    CHECK(nfs4_session_lookup(&table,sessionid) == NULL);
    evpl_mutex_lock(&table.nfs4_ct_lock);
    reclaim = nfs4_client_take_reclaimable_locked(&table);
    evpl_mutex_unlock(&table.nfs4_ct_lock);
    CHECK(reclaim != NULL);
    CHECK(reclaim->nfs4_session_reclaim_next == NULL);
    CHECK(memcmp(reclaim->nfs4_session_id,sessionid,NFS4_SESSIONID_SIZE) == 0);
    CHECK(reclaim->nfs4_session_persist);
    CHECK(nfs4_session_state(reclaim) == NFS4_SESSION_RECLAIMABLE);
    nfs4_session_reclaim_run(NULL,reclaim);

    /* The decisive check: a hydrate that races the deletion is refused. */
    CHECK(nfs4_drc_reconstruct_session(&table,sessionid,&srec,0x9999ULL,
                                       NFS4_MAX_REPLY_CACHE_SLOTS) == NULL);
    CHECK(nfs4_session_lookup(&table,sessionid) == NULL);
    CHECK(HASH_CNT(nfs4_client_hh_by_id,table.nfs4_ct_clients_by_id) == 1);
    CHECK(HASH_CNT(nfs4_client_hh_by_owner,
                   table.nfs4_ct_clients_by_owner) == 0);

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: hydrate_refuses_fenced_client\n");
} /* test_hydrate_refuses_fenced_client */

/*
 * Once the tombstone is retired, or a reboot superseded the record, the old
 * clientid is unknown here while a newer record holds the owner.  Rebuilding
 * the old session would add a second record under that owner.
 */
static void
test_hydrate_refuses_held_owner(void)
{
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec;
    struct nfs4_client            *c;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    static const uint8_t           owner[] = "co_owner_held";
    uint64_t                       holder_id;

    nfs4_client_table_init(&table);
    holder_id = nfs4_client_register(&table,TEST_CLIENTID(),owner,(int) sizeof(owner) - 1,
                                     0x8888ULL,41,NULL,NULL);

    memset(sessionid,0x3C,NFS4_SESSIONID_SIZE);
    memset(&srec,0,sizeof(srec));
    srec.clientid              = TEST_T1(1,1,4242);
    srec.verifier              = 0x7777ULL;
    srec.princ_flavor          = 1;
    srec.replay_max_slots      = 8;
    srec.replay_maxresp_cached = 4096;
    srec.owner_len             = sizeof(owner) - 1;
    memcpy(srec.owner,owner,srec.owner_len);

    CHECK(nfs4_drc_reconstruct_session(&table,sessionid,&srec,0x9999ULL,
                                       NFS4_MAX_REPLY_CACHE_SLOTS) == NULL);
    CHECK(nfs4_session_lookup(&table,sessionid) == NULL);
    CHECK(HASH_CNT(nfs4_client_hh_by_id,table.nfs4_ct_clients_by_id) == 1);
    HASH_FIND(nfs4_client_hh_by_owner,table.nfs4_ct_clients_by_owner,
              owner,sizeof(owner) - 1,c);
    CHECK(c != NULL);
    CHECK(c->nfs4_client_id == holder_id);

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: hydrate_refuses_held_owner\n");
} /* test_hydrate_refuses_held_owner */

/*
 * A session that is retired but whose cleanup has not run still has its
 * records in the store.  The hydrate must not rebuild it from them (the
 * cleanup would later delete the rebuilt session's records), so it answers
 * ABSENT while the session is on the retiring or the reclaim list.
 */
static void
test_hydrate_absent_while_draining(void)
{
    struct chimera_server_nfs_shared*shared = calloc(1,sizeof(*shared));
    struct chimera_server_nfs_thread*thread = calloc(1,sizeof(*thread));
    struct nfs4_drc_session_record   srec;
    struct nfs4_session             *session,*reclaim;
    uint8_t                          sessionid[NFS4_SESSIONID_SIZE];
    static const uint8_t             owner[]  = "co_owner_draining";
    static const uint8_t             owner2[] = "co_owner_draining2";

    thread->shared                 = shared;
    shared->nfs4_recovery.nfs4_drc = true;
    nfs4_client_table_init(&shared->nfs4_shared_clients);

    session = make_persistent_session(&shared->nfs4_shared_clients,owner,
                                      sizeof(owner) - 1,&srec);
    memcpy(sessionid,session->nfs4_session_id,NFS4_SESSIONID_SIZE);
    nfs4_session_put_for(session,NFS4_REF_CALLER);

    CHECK(!nfs4_session_is_draining(&shared->nfs4_shared_clients,sessionid));

    /* Destroyed with nothing admitted: parked on the reclaim list. */
    nfs4_destroy_session(&shared->nfs4_shared_clients,sessionid);
    CHECK(nfs4_session_is_draining(&shared->nfs4_shared_clients,sessionid));
    CHECK(nfs4_drc_session_hydrate(thread,sessionid) ==
          NFS4_DRC_HYDRATE_ABSENT);

    evpl_mutex_lock(&shared->nfs4_shared_clients.nfs4_ct_lock);
    reclaim = nfs4_client_take_reclaimable_locked(&shared->nfs4_shared_clients);
    evpl_mutex_unlock(&shared->nfs4_shared_clients.nfs4_ct_lock);
    CHECK(reclaim != NULL);
    nfs4_session_reclaim_run(NULL,reclaim);
    CHECK(!nfs4_session_is_draining(&shared->nfs4_shared_clients,sessionid));

    /* Destroyed with a COMPOUND admitted: on the retiring list until the last
     * unadmit, which runs the cleanup. */
    session = make_persistent_session(&shared->nfs4_shared_clients,owner2,
                                      sizeof(owner2) - 1,&srec);
    memcpy(sessionid,session->nfs4_session_id,NFS4_SESSIONID_SIZE);
    CHECK(nfs4_session_admit(NULL,session) == NFS4_OK);
    nfs4_destroy_session(&shared->nfs4_shared_clients,sessionid);
    CHECK(nfs4_session_state(session) == NFS4_SESSION_RETIRING);
    CHECK(nfs4_session_is_draining(&shared->nfs4_shared_clients,sessionid));
    CHECK(nfs4_drc_session_hydrate(thread,sessionid) ==
          NFS4_DRC_HYDRATE_ABSENT);
    nfs4_session_unadmit(NULL,session);
    CHECK(nfs4_session_state(session) == NFS4_SESSION_RECLAIMABLE);
    CHECK(!nfs4_session_is_draining(&shared->nfs4_shared_clients,sessionid));
    nfs4_session_put_for(session,NFS4_REF_CALLER);

    nfs4_client_table_destroy_unified(&shared->nfs4_shared_clients,NULL,NULL);
    nfs4_client_table_free(&shared->nfs4_shared_clients);
    free(thread);
    free(shared);

    printf("ok: hydrate_absent_while_draining\n");
} /* test_hydrate_absent_while_draining */

/*
 * The sweep retires a tombstone one lease after the fence and frees its client,
 * while a request may still be running on a session that names it and read
 * the client after the table lock is dropped (RENEW does this through the
 * implicit v4.0 session, a 4.1 compound through its own).  The session's
 * reference must keep the client readable, and the client must read as
 * cancelled.  ASan reports a
 * use-after-free here if it does not.
 */
static void
test_retired_client_outlives_session(void)
{
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec;
    struct nfs4_session           *session;
    struct nfs4_client            *c;
    struct nfs_client             *uc;
    static const uint8_t           owner[] = "co_owner_retired";

    nfs4_client_table_init(&table);
    session = make_persistent_session(&table,owner,sizeof(owner) - 1,&srec);

    c = cancel_and_fence(&table,srec.clientid);

    evpl_mutex_lock(&table.nfs4_ct_lock);
    uc = nfs4_client_retire_locked(&table,c);
    evpl_mutex_unlock(&table.nfs4_ct_lock);
    CHECK(uc == session->client_unified);
    nfs_client_destroy(uc,NULL,NULL,true);

    /* The decisive check: still readable through the in-flight request's
     * session reference, and cancelled. */
    CHECK(session->client_unified->client_id == srec.clientid);
    CHECK(nfs_client_lease_cancelled(session->client_unified));

    nfs4_session_put_for(session,NFS4_REF_CALLER);

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: retired_client_outlives_session\n");
} /* test_retired_client_outlives_session */

/*
 * A client that comes back to a confirmed record (RFC 8881 18.35.4 case 2)
 * must be told the CREATE_SESSION sequence after the last one it sent.  Told
 * 1 again, its next CREATE_SESSION is taken for a retransmit of the first and
 * answered with the old session.
 */
static void
test_exchange_id_sequence_for_returning_client(void)
{
    struct nfs4_client_table       table;
    struct nfs4_client_principal   princ;
    struct nfs4_exchange_id_result eid;
    struct nfs4_cs_classify        cs;
    struct channel_attrs4          attrs;
    static const uint8_t           owner[]                  = "co_owner_returning";
    static const uint8_t           sid[NFS4_SESSIONID_SIZE] = { 1 };
    struct nfs_client             *superseded               = NULL;

    nfs4_client_table_init(&table);
    memset(&princ,0,sizeof(princ));
    memset(&attrs,0,sizeof(attrs));
    princ.flavor = 1;

    nfs4_client_exchange_id(&table,owner,(int) sizeof(owner) - 1,0x3333ULL,
                            &princ,false,1,TEST_CLIENTID(),&eid);
    CHECK(eid.status == NFS4_OK && !eid.confirmed);
    CHECK(eid.sequenceid == 1);

    nfs4_client_create_session_classify(&table,eid.clientid,1,&princ,&cs);
    CHECK(cs.action == NFS4_CS_NEW);
    CHECK(nfs4_client_confirm(&table,eid.clientid,&superseded));
    nfs4_client_create_session_cache(&table,eid.clientid,1,NFS4_OK,sid,1,
                                     0,&attrs,&attrs);

    /* Case 2: same owner, verifier and principal. */
    nfs4_client_exchange_id(&table,owner,(int) sizeof(owner) - 1,0x3333ULL,
                            &princ,false,1,TEST_CLIENTID(),&eid);
    CHECK(eid.status == NFS4_OK && eid.confirmed);
    CHECK(eid.sequenceid == 2);

    nfs4_client_create_session_classify(&table,eid.clientid,eid.sequenceid,
                                        &princ,&cs);
    CHECK(cs.action == NFS4_CS_NEW);

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: exchange_id_sequence_for_returning_client\n");
} /* test_exchange_id_sequence_for_returning_client */

/*
 * A cold-start loader that forced the grace window open before its async KV
 * reads have populated to_reclaim, so pending_reclaim is legitimately 0 while
 * the scan is in flight.  The 1 Hz sweep must not read that as "everybody
 * reclaimed" and close the window: a reclaim arriving after it would be
 * refused NFS4ERR_NO_GRACE and the client would lose its locks.
 */
static void
test_grace_survives_sweep_during_load(void)
{
    struct nfs_recovery rec;

    /* vfs == NULL leaves kv_module unset, so persistence stays enabled --
     * persistence_disabled keys off the module name being "memkv". */
    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);
    CHECK(!rec.persistence_disabled);

    /* Mimic such a loader: claim the load, then force the window open with the scan
     * still outstanding and nothing counted yet. */
    atomic_store(&rec.load_state,NFS_REC_LOAD_RUNNING);
    evpl_mutex_lock(&rec.lock);
    rec.in_grace     = true;
    rec.grace_end_ns = nfs_lease_now_ns() + 180ULL * 1000000000ULL;
    evpl_mutex_unlock(&rec.lock);
    CHECK(rec.pending_reclaim == 0);

    /* A sweep tick lands here.  The window must survive it. */
    nfs_recovery_sweep_once(&rec,NULL);
    CHECK(rec.in_grace);

    /* Once the scan has settled with nothing to reclaim, the same tick may
     * close the window -- that is the intended fast path, still reachable. */
    atomic_store(&rec.load_state,NFS_REC_LOAD_READY);
    nfs_recovery_sweep_once(&rec,NULL);
    CHECK(!rec.in_grace);

    nfs_recovery_free(&rec);

    /* The guard is scoped to the zero-count exit: the deadline still ends the
     * window while the load is in flight.  (That bounds rec->in_grace only;
     * nfs_recovery_op_check answers NFS4ERR_GRACE until the load is READY
     * regardless, so a load that never settles is an outage either way.) */
    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);
    atomic_store(&rec.load_state,NFS_REC_LOAD_RUNNING);
    evpl_mutex_lock(&rec.lock);
    rec.in_grace     = true;
    rec.grace_end_ns = 0;          /* deadline already in the past */
    evpl_mutex_unlock(&rec.lock);
    nfs_recovery_sweep_once(&rec,NULL);
    CHECK(!rec.in_grace);

    nfs_recovery_free(&rec);
    printf("ok: grace_survives_sweep_during_load\n");
} /* test_grace_survives_sweep_during_load */

/* Add a to_reclaim record the way nfs_recovery_scan_cb does when the KV scan
 * streams one in. */
static void
recovery_add_record(
    struct nfs_recovery*rec,
    const char         *owner)
{
    struct nfs_recovery_record*r = calloc(1,sizeof(*r));

    r->owner_len = (uint16_t) strlen(owner);
    memcpy(r->owner_string,owner,r->owner_len);

    evpl_mutex_lock(&rec->lock);
    HASH_ADD_KEYPTR(hh,rec->to_reclaim,r->owner_string,r->owner_len,r);
    rec->pending_reclaim++;
    evpl_mutex_unlock(&rec->lock);
} /* recovery_add_record */

/* The unified client record the recovery gates key on; only the owner
 * matters to them. */
static void
recovery_client(
    struct nfs_client*c,
    const char       *owner)
{
    memset(c,0,sizeof(*c));
    c->owner_len = (uint16_t) strlen(owner);
    memcpy(c->owner_string,owner,c->owner_len);
} /* recovery_client */

/*
 * The same zero-count hazard on the RECLAIM_COMPLETE path.  The NFS4ERR_DELAY
 * gates that would keep a client from getting this far during the load are
 * conditioned on server.protocols.nfs.versions.4.drc (default off), while the
 * load itself runs for any durable KV module: with the reply cache disabled a
 * client whose record has already streamed in can send its global
 * RECLAIM_COMPLETE while another client's record is still in flight.
 *
 * Asserted through nfs_recovery_op_check, i.e. as the second client's
 * CLAIM_PREVIOUS sees it, not through the in_grace flag alone; the populated
 * to_reclaim set also covers the positive sweep case (records loaded, READY,
 * one reclaim outstanding: the tick must not close) and the last-reclaim
 * transition that nfs_recovery_sweep_once alone with an empty set cannot.
 */
static void
test_grace_survives_reclaim_complete_during_load(void)
{
    struct nfs_recovery      rec;
    static struct nfs_client a,b,stranger;

    recovery_client(&a,"co_owner_a");
    recovery_client(&b,"co_owner_b");
    recovery_client(&stranger,"co_owner_never_persisted");

    /* nfs4_drc off: the configuration in which nothing delays the clients */
    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,false) == 0);
    CHECK(!rec.persistence_disabled);

    /* load claimed, window forced open, scan outstanding */
    atomic_store(&rec.load_state,NFS_REC_LOAD_RUNNING);
    evpl_mutex_lock(&rec.lock);
    rec.in_grace     = true;
    rec.grace_end_ns = nfs_lease_now_ns() + 180ULL * 1000000000ULL;
    evpl_mutex_unlock(&rec.lock);

    /* A reclaim that races its own record load is admitted, not refused. */
    CHECK(nfs_recovery_op_check(&rec,&b,NFS_RECOVERY_OP_OPEN,true,false) == NFS4_OK);

    /* A's record streams in; A re-establishes and, holding nothing worth
     * reclaiming, sends its global RECLAIM_COMPLETE at once.  B's record is
     * still in flight. */
    recovery_add_record(&rec,"co_owner_a");
    CHECK(rec.pending_reclaim == 1);
    nfs_recovery_reclaim_complete(&rec,NULL,&a);
    CHECK(rec.pending_reclaim == 0);
    CHECK(rec.in_grace);                 /* the window must survive that... */
    nfs_recovery_sweep_once(&rec,NULL);
    CHECK(rec.in_grace);                 /* ...and the next tick */

    /* B's record lands and the scan settles with B still owed its reclaim. */
    recovery_add_record(&rec,"co_owner_b");
    CHECK(rec.pending_reclaim == 1);
    atomic_store(&rec.load_state,NFS_REC_LOAD_READY);
    nfs_recovery_sweep_once(&rec,NULL);
    CHECK(rec.in_grace);

    /* What each client's OPEN sees while B is outstanding. */
    CHECK(nfs_recovery_op_check(&rec,&b,NFS_RECOVERY_OP_OPEN,true,false) == NFS4_OK);
    CHECK(nfs_recovery_op_check(&rec,&b,NFS_RECOVERY_OP_OPEN,false,false) == NFS4ERR_GRACE);
    CHECK(nfs_recovery_op_check(&rec,&a,NFS_RECOVERY_OP_OPEN,true,false) == NFS4ERR_NO_GRACE);
    CHECK(nfs_recovery_op_check(&rec,&stranger,NFS_RECOVERY_OP_OPEN,true,false) == NFS4ERR_RECLAIM_BAD);
    CHECK(nfs_recovery_op_check(&rec,NULL,NFS_RECOVERY_OP_IO,false,false) == NFS4ERR_GRACE);

    /* B finishes: the last outstanding reclaim closes the window at once. */
    nfs_recovery_reclaim_complete(&rec,NULL,&b);
    CHECK(rec.pending_reclaim == 0);
    CHECK(!rec.in_grace);
    CHECK(rec.unreclaimed_purged == 0);   /* everyone reclaimed: nothing to purge */
    CHECK(nfs_recovery_op_check(&rec,&b,NFS_RECOVERY_OP_OPEN,false,false) == NFS4_OK);
    CHECK(nfs_recovery_op_check(&rec,&b,NFS_RECOVERY_OP_OPEN,true,false) == NFS4ERR_NO_GRACE);
    CHECK(nfs_recovery_op_check(&rec,NULL,NFS_RECOVERY_OP_IO,false,false) == NFS4_OK);

    nfs_recovery_free(&rec);
    printf("ok: grace_survives_reclaim_complete_during_load\n");
} /* test_grace_survives_reclaim_complete_during_load */

/*
 * The cold-start load runs synchronously from nfs_server_start, before any
 * listener exists, so no request can observe RUNNING.  Without a VFS there is
 * nothing to read: the load must still settle to READY with the window
 * closed, and a second call must be a no-op.
 */
static void
test_cold_start_without_store_is_ready(void)
{
    struct nfs_recovery      rec;
    static struct nfs_client c;

    recovery_client(&c,"co_owner_cold");

    /* vfs == NULL: persistence stays enabled (only "memkv" disables it). */
    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);
    CHECK(!rec.persistence_disabled);
    CHECK(nfs_recovery_loading(&rec));          /* IDLE still counts as loading */

    nfs_recovery_cold_start(&rec);
    CHECK(!nfs_recovery_loading(&rec));
    CHECK(!rec.in_grace);
    CHECK(nfs_recovery_prev_alive_s(&rec) == 0);   /* no epoch read: unknown */
    CHECK(nfs_recovery_op_check(&rec,&c,NFS_RECOVERY_OP_OPEN,false,false) == NFS4_OK);
    CHECK(nfs_recovery_op_check(&rec,&c,NFS_RECOVERY_OP_OPEN,true,false) == NFS4ERR_NO_GRACE);
    CHECK(nfs_recovery_op_check(&rec,NULL,NFS_RECOVERY_OP_IO,false,false) == NFS4_OK);

    nfs_recovery_cold_start(&rec);              /* run-once */
    CHECK(!nfs_recovery_loading(&rec));
    CHECK(!rec.in_grace);

    nfs_recovery_free(&rec);
    printf("ok: cold_start_without_store_is_ready\n");
} /* test_cold_start_without_store_is_ready */

/*
 * The lease sweeper keeps each live client's stable-storage record fresh and
 * heartbeats the epoch record, both once per half lease.  The cadence
 * decisions are pure so they can be pinned here; the KV writes they drive are
 * exercised by the pynfs cold-restart leg.
 */
static void
test_persist_and_heartbeat_cadence(void)
{
    struct nfs_recovery      rec;
    static struct nfs_client c;
    const uint64_t           S   = 1000000000ULL;
    uint64_t                 now = nfs_lease_now_ns();

    recovery_client(&c,"co_owner_cadence");
    c.confirmed = 1;
    atomic_store(&c.recovery_stamp_ns,now);

    /* lease 90 s -> refresh and heartbeat every 45 s */
    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);

    CHECK(!nfs_recovery_persist_due(&rec,&c,now));
    CHECK(!nfs_recovery_persist_due(&rec,&c,now + 44 * S));
    CHECK(nfs_recovery_persist_due(&rec,&c,now + 45 * S));
    /* A reaped or unconfirmed client is never refreshed. */
    c.expired = 1;
    CHECK(!nfs_recovery_persist_due(&rec,&c,now + 100 * S));
    c.expired   = 0;
    c.confirmed = 0;
    CHECK(!nfs_recovery_persist_due(&rec,&c,now + 100 * S));
    c.confirmed = 1;

    /* Heartbeat: the first claim wins; the next is due one interval later. */
    CHECK(nfs_recovery_heartbeat_due(&rec,now));
    CHECK(!nfs_recovery_heartbeat_due(&rec,now));
    CHECK(!nfs_recovery_heartbeat_due(&rec,now + 44 * S));
    CHECK(nfs_recovery_heartbeat_due(&rec,now + 45 * S));
    CHECK(!nfs_recovery_heartbeat_due(&rec,now + 45 * S));

    /* Nothing is written for a non-persistent backend. */
    rec.persistence_disabled = true;
    CHECK(!nfs_recovery_persist_due(&rec,&c,now + 400 * S));
    CHECK(!nfs_recovery_heartbeat_due(&rec,now + 400 * S));
    nfs_recovery_free(&rec);

    /* A degenerate lease floors the interval at 1 s rather than every tick. */
    CHECK(nfs_recovery_load(&rec,NULL,1,0,180,true) == 0);
    atomic_store(&c.recovery_stamp_ns,now);
    CHECK(!nfs_recovery_persist_due(&rec,&c,now + S / 2));
    CHECK(nfs_recovery_persist_due(&rec,&c,now + S));
    nfs_recovery_free(&rec);

    printf("ok: persist_and_heartbeat_cadence\n");
} /* test_persist_and_heartbeat_cadence */

/*
 * An NFSv4.1 client is confirmed by CREATE_SESSION, not SETCLIENTID_CONFIRM.
 * Its stable-storage record must then be refreshed every half lease like a
 * 4.0 client's, or a restart more than 1.5 leases after EXCHANGE_ID purges it
 * as stale and the client cannot reclaim.
 */
static void
test_session_confirm_enables_record_refresh(void)
{
    struct nfs4_client_table       table;
    struct nfs4_client_principal   princ;
    struct nfs4_exchange_id_result eid;
    struct nfs4_client            *c;
    struct nfs_client             *destroy_unified = NULL;
    struct nfs_recovery            rec;
    static const uint8_t           owner[] = "co_owner_refresh_v41";
    const uint64_t                 S       = 1000000000ULL;
    uint64_t                       now     = nfs_lease_now_ns();

    nfs4_client_table_init(&table);
    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);

    memset(&princ,0,sizeof(princ));
    nfs4_client_exchange_id(&table,owner,(int) sizeof(owner) - 1,0x3333ULL,
                            &princ,false,1,TEST_CLIENTID(),&eid);
    CHECK(eid.status == NFS4_OK);

    HASH_FIND(nfs4_client_hh_by_id,table.nfs4_ct_clients_by_id,
              &eid.clientid,sizeof(eid.clientid),c);
    CHECK(c != NULL && c->unified != NULL);
    atomic_store(&c->unified->recovery_stamp_ns,now);

    /* Not confirmed yet: never refreshed. */
    CHECK(!nfs_recovery_persist_due(&rec,c->unified,now + 100 * S));

    CHECK(nfs4_client_confirm(&table,eid.clientid,&destroy_unified));
    CHECK(destroy_unified == NULL);

    /* Confirmed by CREATE_SESSION: refreshed every half lease. */
    CHECK(!nfs_recovery_persist_due(&rec,c->unified,now + 44 * S));
    CHECK(nfs_recovery_persist_due(&rec,c->unified,now + 45 * S));

    nfs_recovery_free(&rec);
    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: session_confirm_enables_record_refresh\n");
} /* test_session_confirm_enables_record_refresh */

/*
 * A reloaded record whose renewal stamp is more than 1.5 leases behind the
 * previous instance's last heartbeat belongs to a client whose lease had
 * lapsed before the crash; it must not open the grace window.  Anything
 * closer, anything unstamped, and anything from a store with no heartbeat
 * is kept: refusing a live client its reclaim loses locks, keeping a dead
 * one costs at most one grace window (and the grace-end purge drops it).
 */
static void
test_stale_record_classification(void)
{
    struct nfs_recovery        rec;
    struct nfs_recovery_record r;
    const uint64_t             S     = 1000000000ULL;
    const uint64_t             alive = 100000ULL * S;

    /* lease 90 s -> threshold 135 s */
    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);
    memset(&r,0,sizeof(r));

    r.last_renew_ns = 0;                       /* legacy NFR1: unknown, keep */
    CHECK(!nfs_recovery_record_stale(&rec,&r,alive));
    r.last_renew_ns = alive - 135 * S;         /* exactly at the bound: live */
    CHECK(!nfs_recovery_record_stale(&rec,&r,alive));
    r.last_renew_ns = alive - 135 * S - 1;     /* past it: lapsed before crash */
    CHECK(nfs_recovery_record_stale(&rec,&r,alive));
    r.last_renew_ns = alive - 3600 * S;
    CHECK(nfs_recovery_record_stale(&rec,&r,alive));
    r.last_renew_ns = alive + 5 * S;           /* clock stepped back: keep */
    CHECK(!nfs_recovery_record_stale(&rec,&r,alive));
    r.last_renew_ns = alive - 3600 * S;
    CHECK(!nfs_recovery_record_stale(&rec,&r,0)); /* no heartbeat on record */

    nfs_recovery_free(&rec);
    printf("ok: stale_record_classification\n");
} /* test_stale_record_classification */

/*
 * When the grace window closes on its deadline, a record that was neither
 * reclaimed nor re-established belongs to a client that did not come back.
 * RFC 8881 section 8.4.3 lets the server drop it, and dropping it is what
 * stops the next restart from waiting on it again.  A client that came back
 * (EXCHANGE_ID re-persisted its record) but has not yet sent RECLAIM_COMPLETE
 * keeps its record: it is live, its record is fresh.
 */
static void
test_grace_deadline_purges_unreclaimed_records(void)
{
    struct nfs_recovery      rec;
    static struct nfs_client a,b,c;

    recovery_client(&a,"co_owner_a");
    recovery_client(&b,"co_owner_b");
    recovery_client(&c,"co_owner_c");

    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);
    recovery_add_record(&rec,"co_owner_a");
    recovery_add_record(&rec,"co_owner_b");
    recovery_add_record(&rec,"co_owner_c");
    atomic_store(&rec.load_state,NFS_REC_LOAD_READY);
    nfs_recovery_begin_grace(&rec,180);
    CHECK(rec.in_grace);
    CHECK(rec.pending_reclaim == 3);

    nfs_recovery_reclaim_complete(&rec,NULL,&a);      /* a: reclaimed */
    nfs_recovery_note_returned(&rec,&b);       /* b: back, RECLAIM_COMPLETE pending */
    /* c never returns. */
    CHECK(rec.in_grace);
    CHECK(rec.pending_reclaim == 2);

    /* Deadline. */
    evpl_mutex_lock(&rec.lock);
    rec.grace_end_ns = 0;
    evpl_mutex_unlock(&rec.lock);
    nfs_recovery_sweep_once(&rec,NULL);

    CHECK(!rec.in_grace);
    CHECK(rec.unreclaimed_purged == 1);        /* only c */
    CHECK(HASH_COUNT(rec.to_reclaim) == 0);
    CHECK(rec.pending_reclaim == 0);
    CHECK(nfs_recovery_op_check(&rec,&c,NFS_RECOVERY_OP_OPEN,true,false) == NFS4ERR_NO_GRACE);
    CHECK(nfs_recovery_op_check(&rec,&c,NFS_RECOVERY_OP_OPEN,false,false) == NFS4_OK);
    CHECK(nfs_recovery_op_check(&rec,NULL,NFS_RECOVERY_OP_IO,false,false) == NFS4_OK);

    /* A second tick on a closed window is a no-op. */
    nfs_recovery_sweep_once(&rec,NULL);
    CHECK(rec.unreclaimed_purged == 1);

    nfs_recovery_free(&rec);
    printf("ok: grace_deadline_purges_unreclaimed_records\n");
} /* test_grace_deadline_purges_unreclaimed_records */

/* A peer import adds records while its scan runs; neither the deadline nor
 * the all-reclaimed exit may tear the window down under it. */
static void
test_grace_held_during_peer_import(void)
{
    struct nfs_recovery      rec;
    static struct nfs_client a;

    recovery_client(&a,"co_owner_import_a");

    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);
    recovery_add_record(&rec,"co_owner_import_a");
    atomic_store(&rec.load_state,NFS_REC_LOAD_READY);
    nfs_recovery_begin_grace(&rec,180);
    CHECK(rec.in_grace);

    rec.imports_in_flight = 1;

    nfs_recovery_reclaim_complete(&rec,NULL,&a);
    CHECK(rec.pending_reclaim == 0);
    CHECK(rec.in_grace);

    evpl_mutex_lock(&rec.lock);
    rec.grace_end_ns = 0;
    evpl_mutex_unlock(&rec.lock);
    nfs_recovery_sweep_once(&rec,NULL);
    CHECK(rec.in_grace);
    CHECK(HASH_COUNT(rec.to_reclaim) == 1);

    rec.imports_in_flight = 0;
    nfs_recovery_sweep_once(&rec,NULL);
    CHECK(!rec.in_grace);

    nfs_recovery_free(&rec);
    printf("ok: grace_held_during_peer_import\n");
} /* test_grace_held_during_peer_import */

/*
 * A KV read that fails during the cold start must not masquerade as "nothing
 * was persisted": the loader counts it so the completion line can say the
 * store failed and reclaim may be refused, instead of a quiet "grace
 * skipped".  A store that has never been written (not-found) is not an error.
 */
static void
test_cold_start_counts_store_errors(void)
{
    struct nfs_recovery rec;

    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);
    CHECK(rec.store_errors == 0);

    nfs_recovery_note_store_error(&rec,"epoch read",CHIMERA_VFS_EIO);
    CHECK(rec.store_errors == 1);
    nfs_recovery_note_store_error(&rec,"record scan",CHIMERA_VFS_EIO);
    CHECK(rec.store_errors == 2);

    /* A clean load (nothing to read) reports none. */
    nfs_recovery_cold_start(&rec);
    CHECK(!nfs_recovery_loading(&rec));
    nfs_recovery_free(&rec);

    CHECK(nfs_recovery_load(&rec,NULL,1,90,180,true) == 0);
    nfs_recovery_cold_start(&rec);
    CHECK(rec.store_errors == 0);
    nfs_recovery_free(&rec);

    printf("ok: cold_start_counts_store_errors\n");
} /* test_cold_start_counts_store_errors */

/* ------------------------------------------------------------------ *
*  NFSv3 DRC                                                          *
* ------------------------------------------------------------------ */

/* Build the keybuf the dispatch path would for a given client/xid/proc/body. */
static struct nfs3_drc_keybuf
nfs3_make_key(
    const char*addr,
    uint32_t   proc,
    uint32_t   xid,
    const void*body,
    uint32_t   body_len)
{
    struct nfs3_drc_keybuf k;

    memset(&k,0,sizeof(k));
    k.addr_len = (uint8_t) strlen(addr);
    memcpy(k.addr,addr,k.addr_len);
    k.proc  = proc;
    k.xid   = xid;
    k.cksum = nfs3_drc_checksum(body,body_len);
    return k;
} /* nfs3_make_key */

static void
test_nfs3_key_encoding(void)
{
    struct nfs3_drc_keybuf k = nfs3_make_key("10.1.2.3",9,0x11223344,
                                             "abc",3);
    uint8_t                buf[CHIMERA_KV_CONN_REPLY_KEY_MAX];
    uint32_t               klen,p;

    klen = nfs_kv_conn_reply_key(buf,CHIMERA_KV_TYPE_NFS3_REPLY,k.addr,k.addr_len,k.proc,k.xid,
                                 k.cksum);

    /* header (client-keyed: NO node prefix -- the record follows the client) */
    CHECK(buf[0] == CHIMERA_KV_MAGIC);
    CHECK(buf[1] == CHIMERA_KV_VERSION);
    CHECK(buf[2] == CHIMERA_KV_TYPE_NFS3_REPLY);
    /* addr_len + addr */
    p = CHIMERA_KV_HDR_LEN;
    CHECK(buf[p] == k.addr_len);
    p++;
    CHECK(memcmp(buf + p,"10.1.2.3",8) == 0);
    p += k.addr_len;
    /* proc, xid (LE32), cksum (LE64) */
    CHECK(nfs_kv_le32(buf + p) == 9); p          += 4;
    CHECK(nfs_kv_le32(buf + p) == 0x11223344); p += 4;
    CHECK(nfs_kv_le64(buf + p) == k.cksum); p    += 8;
    CHECK(klen == p);
    CHECK(klen <= CHIMERA_KV_CONN_REPLY_KEY_MAX);

    printf("ok: nfs3_key_encoding\n");
} /* test_nfs3_key_encoding */

static void
test_nfs3_checksum_and_cacheable(void)
{
    /* Deterministic + sensitive to content. */
    CHECK(nfs3_drc_checksum("hello",5) == nfs3_drc_checksum("hello",5));
    CHECK(nfs3_drc_checksum("hello",5) != nfs3_drc_checksum("hellp",5));
    CHECK(nfs3_drc_checksum("hello",5) != nfs3_drc_checksum("hell",4));

    /* Non-idempotent ops are cached; idempotent ones bypass. */
    CHECK(nfs3_drc_proc_cacheable(9));   /* MKDIR   */
    CHECK(nfs3_drc_proc_cacheable(8));   /* CREATE  */
    CHECK(nfs3_drc_proc_cacheable(12));  /* REMOVE  */
    CHECK(nfs3_drc_proc_cacheable(14));  /* RENAME  */
    CHECK(nfs3_drc_proc_cacheable(2));   /* SETATTR */
    CHECK(!nfs3_drc_proc_cacheable(0));  /* NULL    */
    CHECK(!nfs3_drc_proc_cacheable(1));  /* GETATTR */
    CHECK(!nfs3_drc_proc_cacheable(6));  /* READ    */
    CHECK(!nfs3_drc_proc_cacheable(7));  /* WRITE   */
    CHECK(!nfs3_drc_proc_cacheable(21)); /* COMMIT  */

    printf("ok: nfs3_checksum_and_cacheable\n");
} /* test_nfs3_checksum_and_cacheable */

/* One client principal under two acceptors is two identities: the same call
 * must not be answered from the other acceptor's cached reply.  A context with
 * no acceptor keeps the checksum it had before acceptors were folded in. */
static void
test_nfs3_checksum_cred_acceptor(void)
{
    struct evpl_rpc2_cred a,b;
    uint64_t              base = nfs3_drc_checksum("call",4);

    memset(&a,0,sizeof(a));
    a.flavor        = EVPL_RPC2_AUTH_RPCSEC_GSS;
    a.gss.service   = EVPL_RPC2_GSS_SVC_INTEGRITY;
    a.gss.principal = "alice@REALM";
    a.gss.acceptor  = "nfs/one.example@REALM";
    b               = a;

    CHECK(nfs3_drc_checksum_cred(base,&a) == nfs3_drc_checksum_cred(base,&b));

    b.gss.acceptor = "nfs/two.example@REALM";
    CHECK(nfs3_drc_checksum_cred(base,&a) != nfs3_drc_checksum_cred(base,&b));

    /* The separator keeps principal and acceptor from running together. */
    a.gss.principal = "alice@REALMn";
    a.gss.acceptor  = "fs/x";
    b.gss.principal = "alice@REALM";
    b.gss.acceptor  = "nfs/x";
    CHECK(nfs3_drc_checksum_cred(base,&a) != nfs3_drc_checksum_cred(base,&b));

    /* An empty or missing acceptor folds nothing. */
    a.gss.principal = "alice@REALM";
    a.gss.acceptor  = NULL;
    b.gss.principal = "alice@REALM";
    b.gss.acceptor  = "";
    CHECK(nfs3_drc_checksum_cred(base,&a) == nfs3_drc_checksum_cred(base,&b));

    printf("ok: nfs3_checksum_cred_acceptor\n");
} /* test_nfs3_checksum_cred_acceptor */

/* The export's security check: flavor first, then acceptor.  A request
 * without an acceptor (AUTH_SYS) never passes an export that names one, and
 * a flavor the export refuses is answered WRONGSEC before the acceptor is
 * looked at, so the client renegotiates. */
static void
test_export_sec_check_acceptor(void)
{
    struct chimera_nfs_export*e   = calloc(1,sizeof(*e));
    struct nfs_request       *req = calloc(1,sizeof(*req));

    CHECK(e && req);

    req->sec_bit            = CHIMERA_NFS_SEC_KRB5;
    req->acceptor_principal = "nfs/a@R";
    CHECK(chimera_nfs_export_sec_check(NULL,req) == CHIMERA_NFS_SEC_PERMIT);
    CHECK(chimera_nfs_export_sec_check(e,req) == CHIMERA_NFS_SEC_PERMIT);

    strcpy(e->acceptor,"nfs/a@R");
    CHECK(chimera_nfs_export_sec_check(e,req) == CHIMERA_NFS_SEC_PERMIT);

    req->acceptor_principal = "nfs/b@R";
    CHECK(chimera_nfs_export_sec_check(e,req) == CHIMERA_NFS_SEC_WRONG_ACCEPTOR);

    req->sec_bit            = CHIMERA_NFS_SEC_SYS;
    req->acceptor_principal = NULL;
    CHECK(chimera_nfs_export_sec_check(e,req) == CHIMERA_NFS_SEC_WRONG_ACCEPTOR);

    e->sec_allowed = CHIMERA_NFS_SEC_KRB5;
    CHECK(chimera_nfs_export_sec_check(e,req) == CHIMERA_NFS_SEC_WRONG_FLAVOR);

    free(req);
    free(e);
    printf("ok: export_sec_check_acceptor\n");
} /* test_export_sec_check_acceptor */

static void
test_nfs3_value_roundtrip(void)
{
    const uint8_t body[] = { 0xDE,0xAD,0xBE,0xEF,0x01,0x02 };
    uint8_t       buf[NFS3_DRC_VALUE_HDR_LEN + sizeof(body)];
    uint64_t      ts_in = 0x0123456789ABCDEFull,ts_out;
    const uint8_t*out_body;
    uint32_t      n,out_len;

    n = nfs3_drc_value_serialize(buf,sizeof(buf),ts_in,body,sizeof(body));
    CHECK(n == sizeof(buf));

    CHECK(nfs3_drc_value_parse(buf,n,&ts_out,&out_body,&out_len) == 0);
    CHECK(ts_out == ts_in);
    CHECK(out_len == sizeof(body));
    CHECK(memcmp(out_body,body,sizeof(body)) == 0);

    /* A truncated / wrong-magic buffer is rejected, not trusted. */
    CHECK(nfs3_drc_value_parse(buf,NFS3_DRC_VALUE_HDR_LEN - 1,&ts_out,
                               &out_body,&out_len) != 0);
    buf[0] ^= 0xFF;
    CHECK(nfs3_drc_value_parse(buf,n,&ts_out,&out_body,&out_len) != 0);

    printf("ok: nfs3_value_roundtrip\n");
} /* test_nfs3_value_roundtrip */

static void
test_nfs3_cache_lookup(void)
{
    struct nfs3_drc        drc;
    struct nfs3_drc_keybuf k1 = nfs3_make_key("192.168.0.9",9,7001,
                                              "mkdir-args-A",12);
    struct nfs3_drc_keybuf k2 = nfs3_make_key("192.168.0.9",9,7002,
                                              "mkdir-args-B",12);
    const uint8_t          reply[] = "REPLY-BYTES-FOR-K1";
    uint8_t               *out;
    uint32_t               out_len;

    nfs3_drc_init(&drc,CHIMERA_KV_TYPE_NFS3_REPLY);

    /* Miss on an empty cache. */
    CHECK(nfs3_drc_cache_lookup(&drc,&k1,&out,&out_len) == 0);

    nfs3_drc_cache_insert(&drc,&k1,reply,sizeof(reply),1);

    /* Hit returns the exact bytes. */
    CHECK(nfs3_drc_cache_lookup(&drc,&k1,&out,&out_len) == 1);
    CHECK(out_len == sizeof(reply));
    CHECK(memcmp(out,reply,sizeof(reply)) == 0);
    free(out);

    /* A different xid (same client/proc) is a distinct identity -> miss. */
    CHECK(nfs3_drc_cache_lookup(&drc,&k2,&out,&out_len) == 0);

    /* Re-insert under the same key keeps the first reply: it is the one a
     * client may already have seen, and every retransmit must get it. */
    nfs3_drc_cache_insert(&drc,&k1,"NEW",3,2);
    CHECK(nfs3_drc_cache_lookup(&drc,&k1,&out,&out_len) == 1);
    CHECK(out_len == sizeof(reply));
    CHECK(memcmp(out,reply,sizeof(reply)) == 0);
    free(out);

    nfs3_drc_destroy(&drc);
    printf("ok: nfs3_cache_lookup\n");
} /* test_nfs3_cache_lookup */

/*
 * chimera#1375: a retransmit that arrives while its original is still
 * executing must find the request in progress -- not miss and execute it a
 * second time -- and the reply it is eventually given must be the original's.
 * These drive the cache's state machine directly; the held-and-replayed path
 * end to end is nfs_drc_inprog_probe.
 */

/* Connection identities: compared by the cache, never dereferenced. */
static int conn_a,conn_b,conn_c;

/* Complete `k` with `body`, as the capture path does. */
static int
nfs3_complete_with(
    struct nfs3_drc             *drc,
    const struct nfs3_drc_keybuf*k,
    const void                  *body,
    uint32_t                     len,
    uint64_t                     ts)
{
    struct nfs3_drc_reply *reply = nfs3_drc_reply_alloc(body,len);
    struct nfs3_drc_keybuf ev[8];
    int                    nev,stored;

    CHECK(reply);
    stored = nfs3_drc_cache_complete(drc,k,reply,ts,ev,8,&nev);
    nfs3_drc_reply_put(reply);
    return stored;
} /* nfs3_complete_with */

static void
test_nfs3_inprog_state_machine(void)
{
    struct nfs3_drc        drc;
    struct nfs3_drc_keybuf k = nfs3_make_key("192.168.0.9",12,9001,
                                             "remove-args",11);
    const uint8_t          ok[]  = "REMOVE3res-NFS3_OK";
    const uint8_t          err[] = "REMOVE3res-NOENT";
    struct nfs3_drc_reply *hit   = NULL;
    uint8_t               *out   = NULL;
    uint32_t               out_len;

    nfs3_drc_init(&drc,CHIMERA_KV_TYPE_NFS3_REPLY);

    /* First arrival reserves the identity. */
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);
    CHECK(drc.inprog == 1);
    CHECK(drc.events[NFS3_DRC_EV_RESERVED] == 1);

    /* A retransmit while it runs is neither a miss nor a hit.  With no waiter
     * to hold, it is dropped (the client sends it again). */
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_b,NULL,&hit) ==
          NFS3_DRC_DROP);
    CHECK(drc.events[NFS3_DRC_EV_DROP_NO_WAITER] == 1);

    /* ...and an in-progress entry is not a lookup hit either. */
    CHECK(nfs3_drc_cache_lookup(&drc,&k,&out,&out_len) == 0);

    /* The original completes: its reply is stored. */
    CHECK(nfs3_complete_with(&drc,&k,ok,sizeof(ok),1) == 1);
    CHECK(drc.inprog == 0);

    /* A second completion -- what a duplicate execution would produce -- does
     * not replace it.  This is the overwrite #1375 reports. */
    CHECK(nfs3_complete_with(&drc,&k,err,sizeof(err),2) == 0);

    /* Every retransmit from now on replays the original's reply. */
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_b,NULL,&hit) == NFS3_DRC_HIT);
    CHECK(hit && hit->len == sizeof(ok) && memcmp(hit->data,ok,sizeof(ok)) == 0);
    nfs3_drc_reply_put(hit);
    CHECK(drc.events[NFS3_DRC_EV_REPLAYED] == 1);

    nfs3_drc_destroy(&drc);
    printf("ok: nfs3_inprog_state_machine\n");
} /* test_nfs3_inprog_state_machine */

/*
 * Eviction is oldest-first, and an entry is inserted when it is reserved.  A
 * reply ages from when it was produced, though: an original that finishes late
 * must not complete as the oldest reply in the cache, to be the next evicted
 * and leave its retransmit to execute again.  A is reserved before B but
 * completes after it, so when the cache is full B goes and A stays.
 */
static void
test_nfs3_evicts_oldest_completed(void)
{
    struct nfs3_drc        drc;
    struct nfs3_drc_keybuf a = nfs3_make_key("192.168.0.9",12,9101,
                                             "remove-a",8);
    struct nfs3_drc_keybuf b = nfs3_make_key("192.168.0.9",12,9102,
                                             "remove-b",8);
    struct nfs3_drc_keybuf k;
    struct nfs3_drc_reply *hit = NULL;
    /* Replies of the largest size the capture keeps; the budget holds
     * exactly `fit` of them. */
    const uint32_t         size = NFS3_DRC_MAX_REPLY_SIZE;
    const uint32_t         fit  = NFS3_DRC_MAX_BYTES / NFS3_DRC_MAX_REPLY_SIZE;
    uint8_t               *body = calloc(1,size);
    uint8_t               *out  = NULL;
    uint32_t               out_len,i;

    CHECK(body != NULL);
    nfs3_drc_init(&drc,CHIMERA_KV_TYPE_NFS3_REPLY);

    CHECK(nfs3_drc_cache_reserve(&drc,&a,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);
    CHECK(nfs3_drc_cache_reserve(&drc,&b,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);
    CHECK(nfs3_complete_with(&drc,&b,body,size,1) == 1);
    CHECK(nfs3_complete_with(&drc,&a,body,size,2) == 1);

    /* Fill the rest of the budget, then one more: exactly one reply must go,
     * and it is the one produced first. */
    for (i = 0; i <= fit - 2; i++) {
        k = nfs3_make_key("192.168.0.9",12,9200 + i,"remove-n",8);
        CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_a,NULL,&hit) ==
              NFS3_DRC_RESERVED);
        CHECK(nfs3_complete_with(&drc,&k,body,size,3 + i) == 1);
    }

    CHECK(nfs3_drc_cache_lookup(&drc,&b,&out,&out_len) == 0);
    CHECK(nfs3_drc_cache_lookup(&drc,&a,&out,&out_len) == 1);
    free(out);

    nfs3_drc_destroy(&drc);
    free(body);
    printf("ok: nfs3_evicts_oldest_completed\n");
} /* test_nfs3_evicts_oldest_completed */

/* An original that ends without a cacheable reply (rejected before its
 * handler ran, its reply not captured, discarded) releases its identity: the
 * next arrival is a fresh request again, as it was before the fix. */
static void
test_nfs3_inprog_abandon(void)
{
    struct nfs3_drc        drc;
    struct nfs3_drc_keybuf k = nfs3_make_key("192.168.0.9",9,9101,
                                             "mkdir-args",10);
    struct nfs3_drc_reply *hit = NULL;
    uint8_t               *out = NULL;
    uint32_t               out_len;

    nfs3_drc_init(&drc,CHIMERA_KV_TYPE_NFS3_REPLY);

    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);
    nfs3_drc_cache_abandon(&drc,&k);
    CHECK(drc.inprog == 0);
    CHECK(drc.events[NFS3_DRC_EV_ABANDONED] == 1);
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);

    /* Abandoning a completed entry is a no-op: its reply stays. */
    CHECK(nfs3_complete_with(&drc,&k,"OK",2,1) == 1);
    nfs3_drc_cache_abandon(&drc,&k);
    CHECK(drc.events[NFS3_DRC_EV_ABANDONED] == 1);
    CHECK(nfs3_drc_cache_lookup(&drc,&k,&out,&out_len) == 1);
    CHECK(out_len == 2 && memcmp(out,"OK",2) == 0);
    free(out);

    nfs3_drc_destroy(&drc);
    printf("ok: nfs3_inprog_abandon\n");
} /* test_nfs3_inprog_abandon */

/* Eviction makes room from cached entries only.  An in-progress entry holds
 * no bytes and must survive any amount of pressure, or a retransmit arriving
 * after it was evicted would execute the request a second time. */
static void
test_nfs3_inprog_survives_eviction(void)
{
    struct nfs3_drc        drc;
    struct nfs3_drc_keybuf busy = nfs3_make_key("192.168.0.9",14,9200,
                                                "rename-args",11);
    struct nfs3_drc_keybuf k;
    static uint8_t         big[NFS3_DRC_MAX_REPLY_SIZE];
    struct nfs3_drc_reply *hit = NULL;
    uint8_t               *out = NULL;
    uint32_t               i,out_len;

    nfs3_drc_init(&drc,CHIMERA_KV_TYPE_NFS3_REPLY);

    CHECK(nfs3_drc_cache_reserve(&drc,&busy,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);

    /* Twice the byte budget in completed replies forces eviction. */
    for (i = 0; i < 2 * (NFS3_DRC_MAX_BYTES / sizeof(big)); i++) {
        k = nfs3_make_key("192.168.0.9",9,9300 + i,"mkdir",5);
        CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_a,NULL,&hit) ==
              NFS3_DRC_RESERVED);
        nfs3_complete_with(&drc,&k,big,sizeof(big),i);
    }
    CHECK(drc.bytes <= NFS3_DRC_MAX_BYTES);
    k = nfs3_make_key("192.168.0.9",9,9300,"mkdir",5);
    CHECK(nfs3_drc_cache_lookup(&drc,&k,&out,&out_len) == 0);  /* oldest went */

    /* The in-progress entry is still there, still in progress. */
    CHECK(nfs3_drc_cache_reserve(&drc,&busy,&conn_b,NULL,&hit) ==
          NFS3_DRC_DROP);
    CHECK(drc.inprog == 1);

    nfs3_drc_destroy(&drc);
    printf("ok: nfs3_inprog_survives_eviction\n");
} /* test_nfs3_inprog_survives_eviction */

/* The KV reload runs while requests are live: a persisted reply for an
 * identity that is in progress right now must not turn it into a hit. */
static void
test_nfs3_reload_keeps_inprog(void)
{
    struct nfs3_drc        drc;
    struct nfs3_drc_keybuf k = nfs3_make_key("192.168.0.9",8,9400,
                                             "create-args",11);
    struct nfs3_drc_reply *hit = NULL;
    uint8_t               *out = NULL;
    uint32_t               out_len;

    nfs3_drc_init(&drc,CHIMERA_KV_TYPE_NFS3_REPLY);

    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);
    nfs3_drc_cache_insert(&drc,&k,"STALE",5,1);
    CHECK(nfs3_drc_cache_lookup(&drc,&k,&out,&out_len) == 0);
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_b,NULL,&hit) ==
          NFS3_DRC_DROP);

    nfs3_drc_destroy(&drc);
    printf("ok: nfs3_reload_keeps_inprog\n");
} /* test_nfs3_reload_keeps_inprog */

/* Count and empty a thread's mailbox, checking each waiter's reply. */
static int
nfs3_mbox_take(
    struct chimera_server_nfs_thread*t,
    const void                      *want,
    uint32_t                         want_len)
{
    struct nfs3_drc_waiter*w;
    int                    n = 0;

    while ((w = t->drc_mbox)) {
        t->drc_mbox = w->qnext;
        CHECK(w->state == NFS3_DRC_WAITER_QUEUED && !w->entry);
        if (want) {
            CHECK(w->reply && w->reply->len == want_len &&
                  memcmp(w->reply->data,want,want_len) == 0);
        } else {
            CHECK(!w->reply);
        }
        nfs3_drc_reply_put(w->reply);
        n++;
    }
    return n;
} /* nfs3_mbox_take */

static void
nfs3_doorbell_noop(
    struct evpl         *evpl,
    struct evpl_doorbell*doorbell)
{
    (void) evpl;
    (void) doorbell;
} /* nfs3_doorbell_noop */

/* Which retransmits are held, which dropped, and what the held ones are
 * given.  A real event loop and doorbell stand behind the mailbox the cache
 * hands waiters to; the waiters themselves are plain structs here, never
 * answered (the probe does that end to end). */
static void
test_nfs3_waiter_rules(void)
{
    struct chimera_server_nfs_thread thread;
    struct nfs3_drc                  drc;
    struct nfs3_drc_waiter           wb,wb2,wc,wd;
    struct nfs3_drc_keybuf           k = nfs3_make_key("192.168.0.9",9,9500,
                                                       "mkdir-a",7);
    struct nfs3_drc_keybuf           k2 = nfs3_make_key("192.168.0.9",9,9501,
                                                        "mkdir-b",7);
    const uint8_t                    ok[] = "MKDIR3res-NFS3_OK";
    struct nfs3_drc_reply           *hit  = NULL;
    struct evpl                     *evpl;
    uint32_t                         held_before;

    evpl = evpl_create(NULL);
    memset(&thread,0,sizeof(thread));
    thread.evpl = evpl;
    evpl_mutex_init(&thread.drc_mbox_lock,NULL);
    evpl_add_doorbell(evpl,&thread.drc_doorbell,nfs3_doorbell_noop);

    nfs3_drc_init(&drc,CHIMERA_KV_TYPE_NFS3_REPLY);
    drc.hold_ns = 1000000000ULL;

#define WAITER(w,c) do { memset(&(w),0,sizeof(w)); (w).thread = &thread; \
                         (w).conn                             = (void*) (c); } while (0)

    /* The original arrives on conn A. */
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);

    /* A retransmit on the original's own connection is dropped: the
     * original's reply goes there anyway. */
    WAITER(wd,&conn_a);
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_a,&wd,&hit) == NFS3_DRC_DROP);
    CHECK(drc.events[NFS3_DRC_EV_DROP_ORIGIN_CONN] == 1);

    /* One on conn B is held; a second from conn B is dropped. */
    WAITER(wb,&conn_b);
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_b,&wb,&hit) == NFS3_DRC_HELD);
    CHECK(wb.state == NFS3_DRC_WAITER_HELD && wb.entry);
    WAITER(wb2,&conn_b);
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_b,&wb2,&hit) == NFS3_DRC_DROP);
    CHECK(drc.events[NFS3_DRC_EV_DROP_ALREADY_WAITING] == 1);

    /* One on conn C is held too. */
    WAITER(wc,&conn_c);
    CHECK(nfs3_drc_cache_reserve(&drc,&k,&conn_c,&wc,&hit) == NFS3_DRC_HELD);
    CHECK(drc.held == 2 && drc.events[NFS3_DRC_EV_HELD] == 2);

    /* The original completes: both held retransmits are queued to their
     * thread with the original's reply -- one shared reply, three
     * references (the entry's and one per waiter). */
    CHECK(nfs3_complete_with(&drc,&k,ok,sizeof(ok),1) == 1);
    CHECK(drc.held == 0 && drc.events[NFS3_DRC_EV_ANSWERED] == 2);
    CHECK(wb.reply && wb.reply == wc.reply);
    CHECK(atomic_load(&wb.reply->refs) == 3);
    CHECK(nfs3_mbox_take(&thread,ok,sizeof(ok)) == 2);

    /* At the ceiling, a retransmit that would be held is dropped instead. */
    CHECK(nfs3_drc_cache_reserve(&drc,&k2,&conn_a,NULL,&hit) ==
          NFS3_DRC_RESERVED);
    held_before = drc.held;
    drc.held    = NFS3_DRC_MAX_HELD;
    WAITER(wb,&conn_b);
    CHECK(nfs3_drc_cache_reserve(&drc,&k2,&conn_b,&wb,&hit) == NFS3_DRC_DROP);
    CHECK(drc.events[NFS3_DRC_EV_DROP_CEILING] == 1);
    drc.held = held_before;

    /* An abandoned original releases its waiters unanswered. */
    WAITER(wb,&conn_b);
    CHECK(nfs3_drc_cache_reserve(&drc,&k2,&conn_b,&wb,&hit) == NFS3_DRC_HELD);
    nfs3_drc_cache_abandon(&drc,&k2);
    CHECK(drc.held == 0 && drc.inprog == 0);
    CHECK(drc.events[NFS3_DRC_EV_DROP_ABANDONED] == 1);
    CHECK(nfs3_mbox_take(&thread,NULL,0) == 1);

#undef WAITER

    nfs3_drc_destroy(&drc);
    evpl_remove_doorbell(evpl,&thread.drc_doorbell);
    evpl_mutex_destroy(&thread.drc_mbox_lock);
    evpl_destroy(evpl);
    printf("ok: nfs3_waiter_rules\n");
} /* test_nfs3_waiter_rules */

/*
 * The decisive NFSv3 check: persist a reply exactly as the capture path does
 * (KV key + value bytes), "reboot" into a fresh cache, parse those bytes back
 * the way the cold-start scan does, and confirm the retransmit's identity hits
 * and replays the original reply.
 */
static void
test_nfs3_cross_reboot(void)
{
    const char            *addr = "172.16.5.20";
    const uint32_t         proc = 9 /* MKDIR */,xid = 0xCAFEBABE;
    const uint8_t          args[]   = "dirfh+name+attrs";
    const uint8_t          reply[]  = "cached MKDIR3res success body";
    struct nfs3_drc_keybuf k_before = nfs3_make_key(addr,proc,xid,
                                                    args,sizeof(args));

    /* --- before reboot: serialize the KV key + value --- */
    uint8_t                kvkey[CHIMERA_KV_CONN_REPLY_KEY_MAX];
    uint32_t               kvkey_len = nfs_kv_conn_reply_key(kvkey,CHIMERA_KV_TYPE_NFS3_REPLY,
                                                             k_before.addr,
                                                             k_before.addr_len,k_before.proc,
                                                             k_before.xid,k_before.cksum);
    uint8_t                kvval[NFS3_DRC_VALUE_HDR_LEN + sizeof(reply)];
    uint32_t               kvval_len = nfs3_drc_value_serialize(kvval,sizeof(kvval),
                                                                0xABCDull,reply,
                                                                sizeof(reply));

    CHECK(kvval_len == sizeof(kvval));

    /* --- reboot: a fresh, empty cache --- */
    struct nfs3_drc        drc;

    nfs3_drc_init(&drc,CHIMERA_KV_TYPE_NFS3_REPLY);

    /* --- reload: parse the persisted key back into a keybuf (mirrors
     * nfs3_drc_reload_scan_cb), parse the value, and insert. --- */
    struct nfs3_drc_keybuf k_after;
    const uint8_t         *body;
    uint64_t               ts;
    uint32_t               body_len,p;
    uint8_t                addr_len;

    CHECK(memcmp(kvkey,(uint8_t[]) { CHIMERA_KV_MAGIC,CHIMERA_KV_VERSION,
                                     CHIMERA_KV_TYPE_NFS3_REPLY },
                 CHIMERA_KV_HDR_LEN) == 0);
    addr_len = kvkey[CHIMERA_KV_HDR_LEN];
    p        = CHIMERA_KV_HDR_LEN + 1;
    CHECK(addr_len <= NFS3_DRC_ADDR_MAX);
    CHECK(p + addr_len + 16 <= kvkey_len);

    memset(&k_after,0,sizeof(k_after));
    memcpy(k_after.addr,kvkey + p,addr_len);
    k_after.addr_len = addr_len;
    p               += addr_len;
    k_after.proc     = nfs_kv_le32(kvkey + p); p += 4;
    k_after.xid      = nfs_kv_le32(kvkey + p); p += 4;
    k_after.cksum    = nfs_kv_le64(kvkey + p);

    CHECK(nfs3_drc_value_parse(kvval,kvval_len,&ts,&body,&body_len) == 0);
    nfs3_drc_cache_insert(&drc,&k_after,body,body_len,ts);

    /* --- retransmit after reboot: the client re-presents an identical call.
     * The independently-recomputed key must hit and return the cached reply. */
    struct nfs3_drc_keybuf k_retransmit = nfs3_make_key(addr,proc,xid,
                                                        args,sizeof(args));
    uint8_t               *out;
    uint32_t               out_len;

    CHECK(nfs3_drc_cache_lookup(&drc,&k_retransmit,&out,&out_len) == 1);
    CHECK(out_len == sizeof(reply));
    CHECK(memcmp(out,reply,sizeof(reply)) == 0);
    free(out);

    /* A retransmit whose body differs (xid reuse for a new call) must NOT hit
     * the stale entry -- the checksum disambiguates it. */
    struct nfs3_drc_keybuf k_other = nfs3_make_key(addr,proc,xid,
                                                   "different-args",14);
    CHECK(nfs3_drc_cache_lookup(&drc,&k_other,&out,&out_len) == 0);

    nfs3_drc_destroy(&drc);
    printf("ok: nfs3_cross_reboot\n");
} /* test_nfs3_cross_reboot */

/* ------------------------------------------------------------------ *
*  NFSv4.0 per-connection reply cache                                *
* ------------------------------------------------------------------ */

static void
test_nfs4_v40_peek_minorversion(void)
{
    uint8_t   buf[32];
    xdr_iovec iov;
    uint32_t  mv;

    memset(buf,0,sizeof(buf));
    xdr_iovec_set_data(&iov,buf);
    xdr_iovec_set_len(&iov,sizeof(buf));

    /* Well-formed: empty tag, then minorversion 0. */
    buf[3] = 0;                       /* tag_len = 0 */
    buf[7] = 0;                       /* minorversion = 0 */
    CHECK(nfs4_v40_peek_minorversion(&iov,1,&mv) == true);
    CHECK(mv == 0);

    /* Well-formed: 4-byte tag, then minorversion 1. */
    buf[3]  = 4;                      /* tag_len = 4 */
    buf[11] = 1;                      /* minorversion at offset 8 */
    CHECK(nfs4_v40_peek_minorversion(&iov,1,&mv) == true);
    CHECK(mv == 1);

    /* A tag needing padding: tag_len 5 pads to 8, so the minorversion lands at
     * offset 4 + 8 = 12.  Without this case the pad arithmetic is only ever
     * exercised with already-aligned lengths, where it contributes zero. */
    memset(buf,0,sizeof(buf));
    buf[3]  = 5;                      /* tag_len = 5 -> pad 3 */
    buf[15] = 2;                      /* minorversion at offset 12 */
    CHECK(nfs4_v40_peek_minorversion(&iov,1,&mv) == true);
    CHECK(mv == 2);

    /* A tag that runs past the iovec is refused, not guessed at. */
    memset(buf,0,sizeof(buf));
    buf[2] = 0xFF; buf[3] = 0xFF;     /* tag_len = 65535 */
    CHECK(nfs4_v40_peek_minorversion(&iov,1,&mv) == false);

    /* The wrap-critical band: in 32-bit arithmetic every one of these passes the
     * bounds check and reads from p + 0xFFFFFFFC, roughly 4GB out. */
    for (uint32_t t = 0xFFFFFFF0u; t != 0; t++) {
        buf[0] = (uint8_t) (t >> 24);
        buf[1] = (uint8_t) (t >> 16);
        buf[2] = (uint8_t) (t >> 8);
        buf[3] = (uint8_t) t;
        CHECK(nfs4_v40_peek_minorversion(&iov,1,&mv) == false);
    }

    /* A short iovec cannot even hold the tag length. */
    xdr_iovec_set_len(&iov,3);
    CHECK(nfs4_v40_peek_minorversion(&iov,1,&mv) == false);
    CHECK(nfs4_v40_peek_minorversion(&iov,0,&mv) == false);

    printf("ok: nfs4_v40_peek_minorversion\n");
} /* test_nfs4_v40_peek_minorversion */

static void
test_nfs4_v40_compound_cacheable(void)
{
    struct nfs_argop4    ops[3];
    struct COMPOUND4args args = { .argarray = ops };

    memset(ops,0,sizeof(ops));

    /* PUTROOTFH + LOOKUP: idempotent, must not be cached. */
    args.num_argarray = 2;
    ops[0].argop      = OP_PUTROOTFH;
    ops[1].argop      = OP_LOOKUP;
    CHECK(!nfs4_v40_drc_compound_cacheable(&args));

    ops[0].argop = OP_PUTFH;
    ops[1].argop = OP_READDIR;
    CHECK(!nfs4_v40_drc_compound_cacheable(&args));

    ops[1].argop = OP_GETATTR;
    CHECK(!nfs4_v40_drc_compound_cacheable(&args));

    /* WRITE re-executes harmlessly, as on the v3 path. */
    ops[1].argop = OP_WRITE;
    CHECK(!nfs4_v40_drc_compound_cacheable(&args));

    /* The seqid state ops are cached for byte-exact same-connection replay,
     * layered over the structured (lossy: rflags zeroed on OPEN) RFC 7530
     * 9.1.7 per-owner cache, which covers the cross-connection case. */
    ops[1].argop = OP_OPEN;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_CLOSE;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_LOCK;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_LOCKU;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_OPEN_CONFIRM;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_OPEN_DOWNGRADE;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));

    /* OPENATTR mutates only with createdir, but chimera answers NFS4ERR_NOTSUPP
     * for it either way, so caching it would only store errors. */
    ops[1].argop                = OP_OPENATTR;
    ops[1].opopenattr.createdir = 1;
    CHECK(!nfs4_v40_drc_compound_cacheable(&args));

    /* The ops a retransmit must not re-run. */
    ops[1].argop = OP_CREATE;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_REMOVE;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_RENAME;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_LINK;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_SETATTR;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));

    /* RFC 7530 16.33.5 mints a fresh confirm verifier on every SETCLIENTID, so
     * a re-executed one invalidates the verifier the client already holds. */
    ops[1].argop = OP_SETCLIENTID;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));
    ops[1].argop = OP_SETCLIENTID_CONFIRM;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));

    /* DELEGRETURN destroys the delegation, and carries no seqid, so nothing
     * else covers its retransmit. */
    ops[1].argop = OP_DELEGRETURN;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));

    /* One cacheable op anywhere in the compound is enough. */
    args.num_argarray = 3;
    ops[0].argop      = OP_PUTFH;
    ops[1].argop      = OP_GETATTR;
    ops[2].argop      = OP_REMOVE;
    CHECK(nfs4_v40_drc_compound_cacheable(&args));

    /* An empty compound has nothing to protect. */
    args.num_argarray = 0;
    CHECK(!nfs4_v40_drc_compound_cacheable(&args));

    printf("ok: nfs4_v40_compound_cacheable\n");
} /* test_nfs4_v40_compound_cacheable */

/* Build a minimal well-formed RPC reply: xid, REPLY, MSG_ACCEPTED, an empty
* verifier, SUCCESS, then `body`.
*
* Only the cache-insert tests below use this now: what a capture stores is the
* results alone, so a reply header no longer appears in a cached entry.  It is
* kept because those tests need some bytes of a plausible size to insert. */
static uint32_t
v40_make_reply(
    uint8_t   *out,
    uint32_t   out_size,
    uint32_t   xid,
    const char*body,
    uint32_t   accept_stat)
{
    uint32_t body_len = (uint32_t) strlen(body);
    uint32_t len      = 24 + body_len;

    CHECK(out_size >= len);
    memset(out,0,len);

    out[3] = (uint8_t) xid;     /* xid (low byte is enough for a fixture)     */
    out[7] = 1;                 /* mtype      = REPLY                        */
    /* [8..11] reply_stat = MSG_ACCEPTED (0), [12..15] verf flavor = AUTH_NONE,
     * [16..19] verf len  = 0 -- all already zero. */
    out[23] = (uint8_t) accept_stat;
    memcpy(out + 24,body,body_len);
    return len;
} /* v40_make_reply */

/* The whole point of connection scoping: two connections cannot be served each
 * other's replies, and an entry cannot outlive the client that produced it. */
static void
test_nfs4_v40_conn_cache(void)
{
    struct nfs4_v40_drc drc;
    /* Stand-ins for two connections.  The cache treats a conn as an opaque
     * identity and never dereferences it, so any two distinct addresses do. */
    /* Initialized only to satisfy -Wuninitialized-const-pointer: the values
     * are never read, the addresses are the identities. */
    int                 conn_a = 0,conn_b = 0;
    uint8_t             reply[64];
    uint32_t            reply_len;
    uint8_t            *out;
    uint32_t            out_len;
    uint32_t            i;

    nfs4_v40_drc_init(&drc);

    reply_len = v40_make_reply(reply,sizeof(reply),7,"CREATE4res NFS4_OK",0);

    /* Cold cache: nothing to replay. */
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_a,7,0xABCD,&out,&out_len) == 0);

    nfs4_v40_drc_cache_insert(&drc,&conn_a,7,0xABCD,reply,reply_len);

    /* The connection that produced the reply replays it: a real retransmit. */
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_a,7,0xABCD,&out,&out_len) == 1);
    CHECK(out_len == reply_len);
    CHECK(memcmp(out,reply,reply_len) == 0);
    free(out);

    /* Same xid, different request bytes: a reused xid must not be answered with
     * the previous request's reply.  This is what the checksum is for. */
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_a,7,0x1234,&out,&out_len) == 0);

    /* A second connection presenting a byte-identical request at the same xid is
     * a different client's first-ever request, and must execute for real.  Under
     * address keying this returned a hit, acknowledging a mutation that never
     * happened.  Here it cannot: the entry is not reachable from conn_b at
     * all. */
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_b,7,0xABCD,&out,&out_len) == 0);

    /* conn_b's own entry at the same key is independent of conn_a's. */
    nfs4_v40_drc_cache_insert(&drc,&conn_b,7,0xABCD,"B",1);
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_b,7,0xABCD,&out,&out_len) == 1);
    CHECK(out_len == 1 && out[0] == 'B');
    free(out);
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_a,7,0xABCD,&out,&out_len) == 1);
    CHECK(out_len == reply_len);
    free(out);

    /* Closing a connection drops its replies.  A later connection landing on the
     * same (recycled) address starts empty, which is why this cache needs no
     * generation counter to tell one incarnation from another. */
    nfs4_v40_drc_conn_close(&drc,&conn_a);
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_a,7,0xABCD,&out,&out_len) == 0);
    CHECK(drc.bytes == 1);   /* only conn_b's entry remains */

    /* Closing a connection that cached nothing is a no-op, not a crash. */
    nfs4_v40_drc_conn_close(&drc,&conn_a);

    /* Re-inserting the same {xid, cksum} refreshes in place rather than
     * consuming a second slot. */
    nfs4_v40_drc_cache_insert(&drc,&conn_b,7,0xABCD,"BB",2);
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_b,7,0xABCD,&out,&out_len) == 1);
    CHECK(out_len == 2);
    free(out);
    CHECK(drc.bytes == 2);

    /* Fill past the ring: the oldest entry is evicted, the newest is present,
     * and the byte count stays bounded by what is actually held. */
    for (i = 0; i < NFS4_V40_DRC_SLOTS + 4; i++) {
        nfs4_v40_drc_cache_insert(&drc,&conn_b,1000 + i,i,"x",1);
    }
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_b,1000,0,&out,&out_len) == 0);
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_b,
                                    1000 + NFS4_V40_DRC_SLOTS + 3,
                                    NFS4_V40_DRC_SLOTS + 3,
                                    &out,&out_len) == 1);
    free(out);
    CHECK(drc.bytes <= NFS4_V40_DRC_SLOTS * NFS4_V40_DRC_MAX_REPLY_SIZE);

    /* An oversized reply is declined outright rather than truncated. */
    nfs4_v40_drc_cache_insert(&drc,&conn_b,9,9,reply,
                              NFS4_V40_DRC_MAX_REPLY_SIZE + 1);
    CHECK(nfs4_v40_drc_cache_lookup(&drc,&conn_b,9,9,&out,&out_len) == 0);

    nfs4_v40_drc_destroy(&drc);
    printf("ok: nfs4_v40_conn_cache\n");
} /* test_nfs4_v40_conn_cache */

/*
 * A reply can be sent, and so captured, after its client has disconnected:
 * libevpl keeps the connection until its last request ends.  By then
 * nfs4_v40_drc_conn_close has freed that connection's cache, and a capture
 * that inserted would recreate it under the dead connection's pointer -- to
 * stay until shutdown and answer whichever new connection is later allocated
 * at the same address.  It must be skipped; the same capture on a live
 * connection still caches.
 */
static void
test_nfs4_v40_late_capture(void)
{
    struct nfs4_v40_drc       drc;
    struct evpl_rpc2_conn    *gone = calloc(1,sizeof(*gone));
    struct evpl_rpc2_conn    *live = calloc(1,sizeof(*live));
    struct evpl_rpc2_encoding enc;
    struct evpl_iovec         iov;
    uint8_t                   reply[64];
    uint32_t                  reply_len;
    uint8_t                  *out;
    uint32_t                  out_len;

    CHECK(gone != NULL && live != NULL);
    gone->state = EVPL_RPC2_CONN_CLOSING;

    nfs4_v40_drc_init(&drc);
    reply_len = v40_make_reply(reply,sizeof(reply),21,"OPEN4res NFS4_OK",0);
    memset(&iov,0,sizeof(iov));
    iov.data   = reply;
    iov.length = reply_len;

    memset(&enc,0,sizeof(enc));
    enc.dbuf = xdr_dbuf_alloc(4096);
    enc.xid  = 21;
    CHECK(enc.dbuf != NULL);

    nfs4_v40_drc_arm_capture(&drc,&enc,gone,0x5555);
    CHECK(enc.reply_capture_cb != NULL);
    enc.reply_capture_cb(&iov,1,(int) reply_len,0,enc.reply_capture_private);
    CHECK(nfs4_v40_drc_cache_lookup(&drc,gone,21,0x5555,&out,&out_len) == 0);
    CHECK(drc.bytes == 0);
    CHECK(HASH_COUNT(drc.conns) == 0);

    nfs4_v40_drc_arm_capture(&drc,&enc,live,0x5555);
    enc.reply_capture_cb(&iov,1,(int) reply_len,0,enc.reply_capture_private);
    CHECK(nfs4_v40_drc_cache_lookup(&drc,live,21,0x5555,&out,&out_len) == 1);
    CHECK(out_len == reply_len);
    free(out);

    xdr_dbuf_free(enc.dbuf);
    nfs4_v40_drc_destroy(&drc);
    free(gone);
    free(live);
    printf("ok: nfs4_v40_late_capture\n");
} /* test_nfs4_v40_late_capture */

/* What a cache stores is what the capture callback was shown, minus the
 * reserved headroom in front of it -- nothing else.  The filter that used to
 * live here (only a MSG_ACCEPTED/SUCCESS reply is ever cached) is now rpc2's:
 * it runs the capture for no other kind, so there is no longer a chimera-side
 * gate to test.  What is left worth pinning is the copy itself, and in
 * particular that it works when the results are scattered -- the headroom and
 * the answer can land in different iovecs, and an off-by-one there would cache
 * a reply that decodes to nothing.
 */
static void
test_nfs_drc_copy_results(void)
{
    struct evpl_iovec iov[3];
    uint8_t           a[16],b[16],c[16];
    uint8_t           out[64];
    uint32_t          n;

    memset(a,0xAA,sizeof(a));     /* headroom */
    memcpy(b,"0123456789abcdef",16);
    memcpy(c,"ghijklmnopqrstuv",16);

    /* One iovec: headroom then results. */
    iov[0].data   = a;
    iov[0].length = 8;
    iov[1].data   = b;
    iov[1].length = 16;

    n = nfs_drc_copy_rpc_reply(iov,2,8,out,16);
    CHECK(n == 16);
    CHECK(memcmp(out,b,16) == 0);

    /* The offset landing inside the second iovec, with a third to follow: the
     * copy has to resume mid-buffer and then keep going. */
    iov[0].data   = a;
    iov[0].length = 4;
    iov[1].data   = b;
    iov[1].length = 16;
    iov[2].data   = c;
    iov[2].length = 16;

    n = nfs_drc_copy_rpc_reply(iov,3,10,out,26);
    CHECK(n == 26);
    CHECK(memcmp(out,b + 6,10) == 0);
    CHECK(memcmp(out + 10,c,16) == 0);

    /* A destination too small is refused rather than truncated. */
    CHECK(nfs_drc_copy_rpc_reply(iov,3,10,out,25) == 0);

    printf("ok: nfs_drc_copy_results\n");
} /* test_nfs_drc_copy_results */

/* ------------------------------------------------------------------ *
*  Multi-node namespacing (N instances over one shared backing store) *
* ------------------------------------------------------------------ */

/* The stateid epoch carries the node in its high 16 bits, so two instances
 * over one store never hand out colliding stateids.  (Client IDs no longer
 * carry a node: they come from the client ID allocator and are opaque here;
 * see test_clientid_allocator.) */
static void
test_node_scoped_identifiers(void)
{
    struct nfs_state_table ta,tb;

    /* stateid epoch: node in the high 16 bits, low bit set, and two nodes that
     * init in the same second still get distinct epochs. */
    nfs_state_table_init(&ta,7);
    nfs_state_table_init(&tb,8);
    CHECK((ta.epoch >> 16) == 7);
    CHECK((tb.epoch >> 16) == 8);
    CHECK((ta.epoch & 1u) == 1u);
    CHECK(ta.epoch != tb.epoch);
    nfs_state_table_free(&ta,NULL);
    nfs_state_table_free(&tb,NULL);

    printf("ok: node_scoped_identifiers\n");
} /* test_node_scoped_identifiers */

/* Issue #1377 and the allocator-driven registration path.  Client IDs come
 * from the client ID allocator; the registry asks for one only when the RFC
 * case needs it, keeps the owner reserved meanwhile, coalesces identical
 * requests, answers others NFS4ERR_DELAY, classifies again with the new ID,
 * rejects an ID already in use, and never reads the ID's bits. */
static void
test_clientid_registration(void)
{
    struct nfs4_client_table       t1,t2;
    struct nfs4_client_principal   princ;
    struct nfs4_setclientid_result r1;
    struct nfs4_reg_args           ra;
    struct nfs4_reg_waiter         w1,w2,w3,waiters[1 + NFS4_REG_MAX_WAITERS];
    struct nfs4_reg_outcome        out;
    struct nfs4_client            *c;
    struct nfs_client             *destroy_unified = NULL;
    static const uint8_t           owner_a[]       = "reg_owner_a";
    static const uint8_t           owner_b[]       = "reg_owner_b";
    static const uint8_t           owner_r[]       = "reg_restored";
    const uint64_t                 c1              = TEST_T1(9,7,100);
    const uint64_t                 c2              = TEST_T1(9,7,101);
    const uint64_t                 c3              = TEST_T1(9,7,102);
    uint64_t                       token,token2;
    int                            n;

    memset(&princ,0,sizeof(princ));
    princ.flavor = 1;
    memset(&w1,0,sizeof(w1));
    memset(&w2,0,sizeof(w2));
    memset(&w3,0,sizeof(w3));
    w1.req = (struct nfs_request*) (uintptr_t) 0x1;
    w2.req = (struct nfs_request*) (uintptr_t) 0x2;
    w3.req = (struct nfs_request*) (uintptr_t) 0x3;

    nfs4_client_table_init(&t1);
    nfs4_client_table_set_boot(&t1,1000000000ULL);

    /* No candidate: a case that needs a fresh ID changes nothing. */
    nfs4_client_setclientid(&t1,owner_a,(int) sizeof(owner_a) - 1,0x1111ULL,
                            &princ,0,0,&r1);
    CHECK(r1.need_id && r1.status == NFS4ERR_DELAY);
    HASH_FIND(nfs4_client_hh_by_owner,t1.nfs4_ct_clients_by_owner,
              owner_a,sizeof(owner_a) - 1,c);
    CHECK(c == NULL);

    /* With a candidate the record takes exactly that ID. */
    nfs4_client_setclientid(&t1,owner_a,(int) sizeof(owner_a) - 1,0x1111ULL,
                            &princ,0,c1,&r1);
    CHECK(!r1.need_id && r1.status == NFS4_OK && r1.clientid == c1);

    /* A later boot (fresh table) does not know the pre-restart ID, and a
     * confirm of the old pair retransmitted across the restart fails. */
    nfs4_client_table_init(&t2);
    nfs4_client_table_set_boot(&t2,2000000000ULL);
    CHECK(nfs4_client_setclientid_confirm(&t2,r1.clientid,r1.confirm,&princ,
                                          &destroy_unified) ==
          NFS4ERR_STALE_CLIENTID);
    CHECK(destroy_unified == NULL);

    /* --- reservation, coalescing, DELAY ---------------------------------- */
    memset(&ra,0,sizeof(ra));
    ra.kind         = NFS4_REG_SETCLIENTID;
    ra.owner        = owner_b;
    ra.owner_len    = sizeof(owner_b) - 1;
    ra.verifier     = 0x2222ULL;
    ra.principal    = princ;
    ra.cb_program   = 0x40000000;
    ra.cb_ident     = 1;
    ra.cb_netid     = "tcp";
    ra.cb_netid_len = 3;
    ra.cb_addr      = "127.0.0.1.3.5";
    ra.cb_addr_len  = 13;

    CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
    /* An identical request (a retransmission) is coalesced. */
    CHECK(nfs4_client_reg_begin(&t2,&ra,&w2,&out,&token2) == NFS4_REG_WAITING);
    /* A different one (client rebooted: new verifier) is told to retry. */
    ra.verifier = 0x3333ULL;
    CHECK(nfs4_client_reg_begin(&t2,&ra,&w3,&out,&token2) == NFS4_REG_DONE);
    CHECK(out.scid.status == NFS4ERR_DELAY);
    ra.verifier = 0x2222ULL;
    /* So is one with different callback arguments. */
    ra.cb_ident = 2;
    CHECK(nfs4_client_reg_begin(&t2,&ra,&w3,&out,&token2) == NFS4_REG_DONE);
    CHECK(out.scid.status == NFS4ERR_DELAY);
    ra.cb_ident = 1;

    /* The allocator returns an ID already in use: discarded, try again. */
    nfs4_client_register(&t2,c2,"holder",6,0x1ULL,41,NULL,NULL);
    CHECK(nfs4_client_reg_commit(&t2,owner_b,sizeof(owner_b) - 1,token,0,c2,&out) ==
          NFS4_REG_RETRY);
    /* A wrong token is stale. */
    CHECK(nfs4_client_reg_commit(&t2,owner_b,sizeof(owner_b) - 1,token + 99,0,c3,&out) ==
          NFS4_REG_STALE);
    /* Then a fresh one is committed after re-classification. */
    CHECK(nfs4_client_reg_commit(&t2,owner_b,sizeof(owner_b) - 1,token,0,c3,&out) ==
          NFS4_REG_COMMITTED);
    CHECK(out.scid.status == NFS4_OK && out.scid.clientid == c3);
    /* Finish returns the original first, then the coalesced duplicate. */
    n = nfs4_client_reg_finish(&t2,owner_b,sizeof(owner_b) - 1,token,waiters,
                               1 + NFS4_REG_MAX_WAITERS);
    CHECK(n == 2 && waiters[0].req == w1.req && waiters[1].req == w2.req);
    /* The reservation is gone, so the next request is classified normally. */
    CHECK(nfs4_client_reg_finish(&t2,owner_b,sizeof(owner_b) - 1,token,waiters,
                                 1 + NFS4_REG_MAX_WAITERS) == 0);

    /* Allocator errors: transient -> DELAY, permanent -> SERVERFAULT. */
    CHECK(nfs4_clientid_alloc_status_to_nfs(EAGAIN) == NFS4ERR_DELAY);
    CHECK(nfs4_clientid_alloc_status_to_nfs(ENOMEM) == NFS4ERR_DELAY);
    CHECK(nfs4_clientid_alloc_status_to_nfs(ESHUTDOWN) == NFS4ERR_DELAY);
    CHECK(nfs4_clientid_alloc_status_to_nfs(ENOSPC) == NFS4ERR_SERVERFAULT);
    CHECK(nfs4_clientid_alloc_status_to_nfs(EIO) == NFS4ERR_SERVERFAULT);
    CHECK(nfs4_clientid_alloc_status_to_nfs(EINVAL) == NFS4ERR_SERVERFAULT);
    ra.verifier = 0x4444ULL;   /* a reboot: Case needs a fresh ID */
    CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
    CHECK(nfs4_client_reg_commit(&t2,owner_b,sizeof(owner_b) - 1,token,ENOSPC,0,&out) ==
          NFS4_REG_COMMITTED);
    CHECK(out.scid.status == NFS4ERR_SERVERFAULT);
    CHECK(nfs4_client_reg_finish(&t2,owner_b,sizeof(owner_b) - 1,token,waiters,
                                 1 + NFS4_REG_MAX_WAITERS) == 1);

    /* Repeated collisions give up with SERVERFAULT. */
    CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
    for (n = 1; n < NFS4_REG_MAX_COLLISIONS; n++) {
        CHECK(nfs4_client_reg_commit(&t2,owner_b,sizeof(owner_b) - 1,token,0,c2,&out) ==
              NFS4_REG_RETRY);
    }
    CHECK(nfs4_client_reg_commit(&t2,owner_b,sizeof(owner_b) - 1,token,0,c2,&out) ==
          NFS4_REG_COMMITTED);
    CHECK(out.scid.status == NFS4ERR_SERVERFAULT);
    nfs4_client_reg_finish(&t2,owner_b,sizeof(owner_b) - 1,token,waiters,
                           1 + NFS4_REG_MAX_WAITERS);

    /* --- EXCHANGE_ID: Linux's two calls give C1 then C2 (Case 4) ---------- */
    {
        static const uint8_t owner_x[] = "reg_linux_mount";
        const uint64_t       e1        = TEST_T1(9,7,200);
        const uint64_t       e2        = TEST_T1(9,7,201);

        memset(&ra,0,sizeof(ra));
        ra.kind         = NFS4_REG_EXCHANGE_ID;
        ra.owner        = owner_x;
        ra.owner_len    = sizeof(owner_x) - 1;
        ra.verifier     = 0x5555ULL;
        ra.principal    = princ;
        ra.minorversion = 1;

        CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
        CHECK(nfs4_client_reg_commit(&t2,owner_x,sizeof(owner_x) - 1,token,0,e1,&out) ==
              NFS4_REG_COMMITTED);
        CHECK(out.eid.status == NFS4_OK && out.eid.clientid == e1);
        CHECK(nfs4_client_reg_finish(&t2,owner_x,sizeof(owner_x) - 1,token,waiters,
                                     1 + NFS4_REG_MAX_WAITERS) == 1);

        /* Second, distinct call after the first reply: no reservation, Case 4. */
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
        CHECK(nfs4_client_reg_commit(&t2,owner_x,sizeof(owner_x) - 1,token,0,e2,&out) ==
              NFS4_REG_COMMITTED);
        CHECK(out.eid.status == NFS4_OK && out.eid.clientid == e2);
        nfs4_client_reg_finish(&t2,owner_x,sizeof(owner_x) - 1,token,waiters,
                               1 + NFS4_REG_MAX_WAITERS);
        if (out.eid.destroy_unified) {
            nfs_client_destroy(out.eid.destroy_unified,NULL,NULL,false);
        }
        HASH_FIND(nfs4_client_hh_by_id,t2.nfs4_ct_clients_by_id,&e1,sizeof(e1),c);
        CHECK(c == NULL);

        /* Case 2: once confirmed, the same owner+verifier+principal gets the
         * same ID back without asking the allocator. */
        HASH_FIND(nfs4_client_hh_by_id,t2.nfs4_ct_clients_by_id,&e2,sizeof(e2),c);
        CHECK(c != NULL);
        c->nfs4_client_confirmed = 1;
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_DONE);
        CHECK(out.eid.status == NFS4_OK && out.eid.clientid == e2 && out.eid.confirmed);
    }

    /* --- EXCHANGE_ID coalescing ------------------------------------------- */
    {
        static const uint8_t owner_y[] = "reg_eid_coalesce";
        const uint64_t       e3        = TEST_T1(9,7,300);

        memset(&ra,0,sizeof(ra));
        ra.kind         = NFS4_REG_EXCHANGE_ID;
        ra.owner        = owner_y;
        ra.owner_len    = sizeof(owner_y) - 1;
        ra.verifier     = 0x6666ULL;
        ra.principal    = princ;
        ra.minorversion = 1;

        CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
        /* The same EXCHANGE_ID again while the first waits: coalesced. */
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w2,&out,&token2) == NFS4_REG_WAITING);
        /* A different one (new verifier, or different flags) is DELAYed. */
        ra.verifier = 0x7777ULL;
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w3,&out,&token2) == NFS4_REG_DONE);
        CHECK(out.eid.status == NFS4ERR_DELAY);
        ra.verifier  = 0x6666ULL;
        ra.eia_flags = 1;
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w3,&out,&token2) == NFS4_REG_DONE);
        CHECK(out.eid.status == NFS4ERR_DELAY);
        ra.eia_flags = 0;

        CHECK(nfs4_client_reg_commit(&t2,owner_y,sizeof(owner_y) - 1,token,0,e3,&out) ==
              NFS4_REG_COMMITTED);
        CHECK(out.eid.status == NFS4_OK && out.eid.clientid == e3);
        n = nfs4_client_reg_finish(&t2,owner_y,sizeof(owner_y) - 1,token,waiters,
                                   1 + NFS4_REG_MAX_WAITERS);
        CHECK(n == 2 && waiters[0].req == w1.req && waiters[1].req == w2.req);
    }

    /* --- commit re-classifies before checking the allocator's answer ------- */
    {
        static const uint8_t           owner_z[] = "reg_reclassify";
        const uint64_t                 e4        = TEST_T1(9,7,400);
        struct nfs4_exchange_id_result er;

        memset(&ra,0,sizeof(ra));
        ra.kind         = NFS4_REG_EXCHANGE_ID;
        ra.owner        = owner_z;
        ra.owner_len    = sizeof(owner_z) - 1;
        ra.verifier     = 0x8888ULL;
        ra.principal    = princ;
        ra.minorversion = 1;

        CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
        /* While the allocation is in flight the same client becomes known
         * and confirmed through another path. */
        nfs4_client_exchange_id(&t2,owner_z,sizeof(owner_z) - 1,0x8888ULL,&princ,
                                false,1,e4,&er);
        CHECK(er.status == NFS4_OK && er.clientid == e4);
        HASH_FIND(nfs4_client_hh_by_id,t2.nfs4_ct_clients_by_id,&e4,sizeof(e4),c);
        CHECK(c != NULL);
        c->nfs4_client_confirmed = 1;

        /* The request no longer needs an ID: a failed allocation does not
         * fail it, and a candidate that collides is not retried. */
        CHECK(nfs4_client_reg_commit(&t2,owner_z,sizeof(owner_z) - 1,token,ENOSPC,0,&out) ==
              NFS4_REG_COMMITTED);
        CHECK(out.eid.status == NFS4_OK && out.eid.clientid == e4 && out.eid.confirmed);
        CHECK(nfs4_client_reg_commit(&t2,owner_z,sizeof(owner_z) - 1,token,0,c2,&out) ==
              NFS4_REG_COMMITTED);
        CHECK(out.eid.status == NFS4_OK && out.eid.clientid == e4);
        nfs4_client_reg_finish(&t2,owner_z,sizeof(owner_z) - 1,token,waiters,
                               1 + NFS4_REG_MAX_WAITERS);
    }

    /* --- a zero-length owner is accepted, as before the allocator ---------- */
    {
        const uint64_t e5 = TEST_T1(9,7,500);

        memset(&ra,0,sizeof(ra));
        ra.kind         = NFS4_REG_EXCHANGE_ID;
        ra.owner        = "";
        ra.owner_len    = 0;
        ra.verifier     = 0x9999ULL;
        ra.principal    = princ;
        ra.minorversion = 1;
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
        CHECK(nfs4_client_reg_commit(&t2,"",0,token,0,e5,&out) == NFS4_REG_COMMITTED);
        CHECK(out.eid.status == NFS4_OK && out.eid.clientid == e5);
        CHECK(nfs4_client_reg_finish(&t2,"",0,token,waiters,
                                     1 + NFS4_REG_MAX_WAITERS) == 1);
        /* A negative length is still refused. */
        ra.owner_len = -1;
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_DONE);
        CHECK(out.eid.status == NFS4ERR_INVAL);
    }

    /* --- an r_netid / r_addr longer than the kept prefix is accepted, as on
     *     main, and an identical retransmission still coalesces ------------- */
    {
        static const uint8_t owner_l[] = "reg_long_addr";
        const uint64_t       e6        = TEST_T1(9,7,600);
        char                 netid[200],addr[300];

        memset(netid,'n',sizeof(netid));
        memset(addr,'a',sizeof(addr));

        memset(&ra,0,sizeof(ra));
        ra.kind         = NFS4_REG_SETCLIENTID;
        ra.owner        = owner_l;
        ra.owner_len    = sizeof(owner_l) - 1;
        ra.verifier     = 0x7777ULL;
        ra.principal    = princ;
        ra.cb_program   = 0x40000000;
        ra.cb_ident     = 1;
        ra.cb_netid     = netid;
        ra.cb_netid_len = (int) sizeof(netid);
        ra.cb_addr      = addr;
        ra.cb_addr_len  = (int) sizeof(addr);
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w1,&out,&token) == NFS4_REG_ALLOCATE);
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w2,&out,&token2) == NFS4_REG_WAITING);
        /* A different length is a different request. */
        ra.cb_addr_len = (int) sizeof(addr) - 1;
        CHECK(nfs4_client_reg_begin(&t2,&ra,&w3,&out,&token2) == NFS4_REG_DONE);
        CHECK(out.scid.status == NFS4ERR_DELAY);
        ra.cb_addr_len = (int) sizeof(addr);
        CHECK(nfs4_client_reg_commit(&t2,owner_l,sizeof(owner_l) - 1,token,0,e6,&out) ==
              NFS4_REG_COMMITTED);
        CHECK(out.scid.status == NFS4_OK && out.scid.clientid == e6);
        CHECK(nfs4_client_reg_finish(&t2,owner_l,sizeof(owner_l) - 1,token,waiters,
                                     1 + NFS4_REG_MAX_WAITERS) == 2);
    }

    /* --- hydration: verbatim IDs, owner check ----------------------------- */
    {
        struct nfs4_drc_session_record srec;
        uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
        const uint64_t                 restored = 0x102a000000000005ULL; /* pre-allocator format */

        memset(&srec,0,sizeof(srec));
        memset(sessionid,0x6B,NFS4_SESSIONID_SIZE);
        srec.clientid              = restored;
        srec.verifier              = 0x3333ULL;
        srec.princ_flavor          = 1;
        srec.replay_max_slots      = 8;
        srec.replay_maxresp_cached = 4096;
        srec.owner_len             = sizeof(owner_r) - 1;
        memcpy(srec.owner,owner_r,srec.owner_len);
        nfs_client_put(nfs4_drc_reconstruct_session(&t2,sessionid,&srec,0x9999ULL,
                                                    NFS4_MAX_REPLY_CACHE_SLOTS));
        HASH_FIND(nfs4_client_hh_by_id,t2.nfs4_ct_clients_by_id,
                  &restored,sizeof(restored),c);
        CHECK(c != NULL);

        /* Another owner's persisted session naming an ID that is already in
         * use here must not attach to it. */
        memset(sessionid,0x6C,NFS4_SESSIONID_SIZE);
        srec.clientid  = c3;   /* held by owner_b */
        srec.owner_len = sizeof(owner_r) - 1;
        CHECK(nfs4_drc_reconstruct_session(&t2,sessionid,&srec,0x9999ULL,
                                           NFS4_MAX_REPLY_CACHE_SLOTS) == NULL);
    }

    nfs4_client_table_destroy_unified(&t1,NULL,NULL);
    nfs4_client_table_free(&t1);
    nfs4_client_table_destroy_unified(&t2,NULL,NULL);
    nfs4_client_table_free(&t2);

    printf("ok: clientid_registration\n");
} /* test_clientid_registration */

/* Two complementary sharing properties:
 *
 *   - NODE-scoped records (recovery, epoch): with the same owner persisted by
 *     two nodes, the records land under disjoint keys and each node's 5-byte
 *     scan prefix matches only its own -- so a node's reboot reload never loads
 *     a live peer's grace state out of the shared store.
 *
 *   - CLIENT-scoped records (session, reply-4.1): the same sessionid persisted
 *     by either node yields the SAME key (no node_id) -- so whichever node a
 *     failed-over client reconnects to finds + hydrates the record.  A given
 *     client is served by one node at a time, so the single key has one writer
 *     at a time. */
static void
test_two_node_key_isolation(void)
{
    const uint16_t a = 11,b = 22;
    uint8_t        sid[NFS4_SESSIONID_SIZE];
    uint8_t        ka[CHIMERA_KV_NFS_KEY_MAX],kb[CHIMERA_KV_NFS_KEY_MAX];
    uint8_t        sa[CHIMERA_KV_SESSION_KEY_LEN],sb[CHIMERA_KV_SESSION_KEY_LEN];
    uint8_t        pa[CHIMERA_KV_PREFIX_LEN];
    uint32_t       la,lb;

    memset(sid,0x5A,sizeof(sid));

    /* Identical owner, two nodes -> distinct recovery keys (both coexist). */
    la = nfs_kv_recovery_key(ka,a,(const uint8_t*) "same-owner",10);
    lb = nfs_kv_recovery_key(kb,b,(const uint8_t*) "same-owner",10);
    CHECK(la == lb);
    CHECK(memcmp(ka,kb,la) != 0);

    /* Node A's recovery scan prefix matches A's key, not B's. */
    nfs_kv_node_prefix(pa,CHIMERA_KV_TYPE_NFS4_RECOVERY,a);
    CHECK(memcmp(pa,ka,CHIMERA_KV_PREFIX_LEN) == 0);
    CHECK(memcmp(pa,kb,CHIMERA_KV_PREFIX_LEN) != 0);

    /* The session key is node-independent: the same sessionid maps to one key
     * regardless of which node persists it (so failover resolves to it). */
    nfs_kv_session_key(sa,sid);
    nfs_kv_session_key(sb,sid);
    CHECK(memcmp(sa,sb,CHIMERA_KV_SESSION_KEY_LEN) == 0);
    /* ...and it carries no node bytes -- the tail is the sessionid itself. */
    CHECK(memcmp(sa + CHIMERA_KV_HDR_LEN,sid,NFS4_SESSIONID_SIZE) == 0);

    printf("ok: two_node_key_isolation\n");
} /* test_two_node_key_isolation */

static void
test_nfs3_drc_persist_switch(void)
{
    struct chimera_server_nfs_shared*shared = calloc(1,sizeof(*shared));

    nfs3_drc_init(&shared->nfs3_drc,CHIMERA_KV_TYPE_NFS3_REPLY);
    nfs3_drc_install(shared,1);             /* vfs NULL => kv name "" */
    CHECK(shared->nfs3_drc.persistence_disabled == 0);
    CHECK(shared->nfs_v3.rpc2.recv_call_dispatch != NULL);   /* dispatcher wrapped */
    nfs3_drc_destroy(&shared->nfs3_drc);

    nfs3_drc_init(&shared->nfs3_drc,CHIMERA_KV_TYPE_NFS3_REPLY);
    nfs3_drc_install(shared,0);
    CHECK(shared->nfs3_drc.persistence_disabled == 1);
    nfs3_drc_destroy(&shared->nfs3_drc);
    free(shared);
} /* test_nfs3_drc_persist_switch */

/*
 * RENEW answers NFS4ERR_CB_PATH_DOWN to a client holding delegations whose
 * callback path is down (RFC 7530 Section 16.28).  A registration with no
 * callback program is down -- nothing can be recalled over it -- although no
 * probe ever stores that: nfs4_cb_probe_drive answers DOWN for it without
 * storing anything, and every registration resets the stored state to
 * UNINIT.  nfs4_cb_path_reported_down reports it down all the same.
 */
static void
test_cb_path_reported_down(void)
{
    struct nfs4_client_table table;
    struct nfs4_client      *c;
    struct nfs_client       *u;
    static const uint8_t     owner[] = "co_owner_cb_path";
    static const char        netid[] = "tcp";
    static const char        addr[]  = "127.0.0.1.8.1";
    uint64_t                 clientid;

    nfs4_client_table_init(&table);
    clientid = nfs4_client_register(&table,TEST_CLIENTID(),owner,
                                    (int) sizeof(owner) - 1,
                                    0x6666ULL,40,NULL,NULL);
    evpl_mutex_lock(&table.nfs4_ct_lock);
    HASH_FIND(nfs4_client_hh_by_id,table.nfs4_ct_clients_by_id,
              &clientid,sizeof(clientid),c);
    evpl_mutex_unlock(&table.nfs4_ct_lock);
    CHECK(c != NULL && c->unified != NULL);
    u = c->unified;

    /* Registered with a program and not yet probed: not down. */
    nfs4_client_set_cb_path(&table,clientid,0x40000000,1,0,netid,3,addr,
                            (int) sizeof(addr) - 1);
    CHECK(atomic_load(&u->cb_path.cb_state) == NFS4_CB_UNINIT);
    CHECK(!nfs4_cb_path_reported_down(u));
    /* A 4.0 callback defaults to root AUTH_SYS; Linux rejects CB_RECALL under
     * AUTH_NONE with AUTH_BADCRED. */
    CHECK(u->cb_path.cb_sec_flavor == AUTH_SYS);
    CHECK(u->cb_path.cb_sec_uid == 0 && u->cb_path.cb_sec_gid == 0);

    /* Re-registered with none: still UNINIT as stored, but down. */
    nfs4_client_set_cb_path(&table,clientid,0,1,0,netid,3,addr,
                            (int) sizeof(addr) - 1);
    CHECK(atomic_load(&u->cb_path.cb_state) == NFS4_CB_UNINIT);
    CHECK(nfs4_cb_path_reported_down(u));

    /* A program again, and a probe that failed: down. */
    nfs4_client_set_cb_path(&table,clientid,0x40000000,1,0,netid,3,addr,
                            (int) sizeof(addr) - 1);
    CHECK(!nfs4_cb_path_reported_down(u));
    atomic_store(&u->cb_path.cb_state,NFS4_CB_DOWN);
    CHECK(nfs4_cb_path_reported_down(u));

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: cb_path_reported_down\n");
} /* test_cb_path_reported_down */

/* The keep time the server hands the claim layer is zero when the recovery
 * store is the in-memory one, and the grace window in milliseconds otherwise. */
static void
test_session_keep_ms_follows_store(void)
{
    struct nfs_recovery rec;

    memset(&rec,0,sizeof(rec));
    rec.persistence_disabled = true;
    CHECK(nfs_recovery_session_keep_ms(&rec,180) == 0);
    rec.persistence_disabled = false;
    CHECK(nfs_recovery_session_keep_ms(&rec,180) == 180000);
    CHECK(nfs_recovery_session_keep_ms(&rec,0) == 0);

    printf("ok: session_keep_ms_follows_store\n");
} /* test_session_keep_ms_follows_store */

/* The grace window tells the claim layer when it opens and closes, but a
 * recovery set built with no VFS must not crash on either edge. */
static void
test_grace_hooks_tolerate_no_vfs(void)
{
    struct nfs_recovery        rec;
    struct nfs_recovery_record*r;

    memset(&rec,0,sizeof(rec));
    evpl_mutex_init(&rec.lock,NULL);
    rec.vfs = NULL;
    /* A load that has not settled counts as an open window. */
    atomic_store(&rec.load_state,NFS_REC_LOAD_READY);

    r = calloc(1,sizeof(*r));
    CHECK(r != NULL);
    r->owner_len       = 1;
    r->owner_string[0] = 'o';
    HASH_ADD_KEYPTR(hh,rec.to_reclaim,r->owner_string,r->owner_len,r);
    rec.pending_reclaim = 1;

    nfs_recovery_begin_grace(&rec,30);
    CHECK(nfs_recovery_in_grace(&rec));
    nfs_recovery_end_grace(&rec);
    CHECK(!nfs_recovery_in_grace(&rec));

    printf("ok: grace_hooks_tolerate_no_vfs\n");
} /* test_grace_hooks_tolerate_no_vfs */

/* ------------------------------------------------------------------ *
*  Client records scoped by acceptor                                 *
* ------------------------------------------------------------------ */

#define ACC_A "nfs/a.example@EXAMPLE.COM"
#define ACC_B "nfs/b.example@EXAMPLE.COM"

static void
gss_principal(
    struct nfs4_client_principal*p,
    const char                  *acceptor)
{
    static const char mach[] = "nfs/node1@EXAMPLE.COM";

    memset(p,0,sizeof(*p));
    p->flavor          = 6; /* RPCSEC_GSS */
    p->machinename     = mach;
    p->machinename_len = sizeof(mach) - 1;
    p->acceptor        = acceptor;
} /* gss_principal */

static void
test_owner_scope(void)
{
    static const uint8_t owner[] = "Linux NFSv4.1 node1";
    uint8_t              a[NFS4_OPAQUE_LIMIT],b[NFS4_OPAQUE_LIMIT];
    uint8_t              big[NFS4_OPAQUE_LIMIT];
    uint32_t             alen,blen;

    /* No acceptor: the owner itself, so existing records keep their keys. */
    CHECK(nfs4_client_owner_scope(a,&alen,owner,sizeof(owner) - 1,
                                  NULL) == 0);
    CHECK(alen == sizeof(owner) - 1 && memcmp(a,owner,alen) == 0);
    CHECK(nfs4_client_owner_scope(a,&alen,owner,sizeof(owner) - 1,
                                  "") == 0);
    CHECK(alen == sizeof(owner) - 1 && memcmp(a,owner,alen) == 0);

    /* Two acceptors: two keys, both longer than the owner. */
    CHECK(nfs4_client_owner_scope(a,&alen,owner,sizeof(owner) - 1,
                                  ACC_A) == 0);
    CHECK(nfs4_client_owner_scope(b,&blen,owner,sizeof(owner) - 1,
                                  ACC_B) == 0);
    CHECK(alen == sizeof(owner) - 1 + strlen(ACC_A) + 4);
    CHECK(alen != blen || memcmp(a,b,alen) != 0);

    /* An owner too long to scope is refused rather than truncated. */
    memset(big,'x',sizeof(big));
    CHECK(nfs4_client_owner_scope(a,&alen,big,sizeof(big),ACC_A) != 0);
    CHECK(nfs4_client_owner_scope(a,&alen,big,sizeof(big),NULL) == 0);

    /* Without an acceptor, an owner that is another client's scoped key is
     * refused; one that only ends in the same two bytes is not. */
    CHECK(nfs4_client_owner_scope(b,&blen,owner,sizeof(owner) - 1,
                                  ACC_A) == 0);
    CHECK(nfs4_client_owner_scope(a,&alen,b,blen,NULL) != 0);
    CHECK(nfs4_client_owner_scope(a,&alen,b,blen,ACC_B) == 0);
    memset(b + blen - 4,0,2);
    CHECK(nfs4_client_owner_scope(a,&alen,b,blen,NULL) == 0);

    printf("ok: owner_scope\n");
} /* test_owner_scope */

/*
 * Same owner string, same principal name, two acceptors: two records.  Before
 * scoping, the second EXCHANGE_ID read as a reboot of the first client (case
 * 5) and its CREATE_SESSION destroyed the first client's state.  The table is
 * keyed by the scoped owner, which the EXCHANGE_ID handler computes before it
 * registers; the test scopes it the same way.
 */
static void
test_same_owner_two_acceptors(void)
{
    struct nfs4_client_table       table;
    struct nfs4_client_principal   pa,pb;
    struct nfs4_exchange_id_result ea,eb;
    struct nfs_client             *du = NULL;
    struct nfs4_client            *c;
    static const uint8_t           owner[] = "Linux NFSv4.1 node1";
    uint8_t                        key[NFS4_OPAQUE_LIMIT];
    uint8_t                        key_b[NFS4_OPAQUE_LIMIT];
    uint32_t                       key_len,key_b_len;

    nfs4_client_table_init(&table);
    gss_principal(&pa,ACC_A);
    gss_principal(&pb,ACC_B);
    CHECK(nfs4_client_owner_scope(key,&key_len,owner,sizeof(owner) - 1,
                                  ACC_A) == 0);
    CHECK(nfs4_client_owner_scope(key_b,&key_b_len,owner,sizeof(owner) - 1,
                                  ACC_B) == 0);

    nfs4_client_exchange_id(&table,key,(int) key_len,0x1111ULL,
                            &pa,false,1,TEST_CLIENTID(),&ea);
    CHECK(ea.status == NFS4_OK);
    CHECK(nfs4_client_confirm(&table,ea.clientid,&du));
    CHECK(du == NULL);

    nfs4_client_exchange_id(&table,key_b,(int) key_b_len,0x2222ULL,
                            &pb,false,1,TEST_CLIENTID(),&eb);
    CHECK(eb.status == NFS4_OK);
    CHECK(eb.clientid != ea.clientid);
    CHECK(!eb.confirmed);
    CHECK(eb.destroy_unified == NULL && eb.destroy_unified2 == NULL);
    CHECK(nfs4_client_confirm(&table,eb.clientid,&du));
    CHECK(du == NULL);  /* nothing superseded: A's record is untouched */

    HASH_FIND(nfs4_client_hh_by_owner,table.nfs4_ct_clients_by_owner,
              key,key_len,c);
    CHECK(c != NULL && c->nfs4_client_id == ea.clientid);
    CHECK(nfs4_client_acceptor_ok(c,ACC_A));
    CHECK(!nfs4_client_acceptor_ok(c,ACC_B));
    CHECK(!nfs4_client_acceptor_ok(c,NULL));

    /* The lookup by client id the NFSv4.0 operations use. */
    CHECK(nfs4_clientid_acceptor_check(&table,ea.clientid,ACC_A) ==
          NFS4_ACCEPTOR_OK);
    CHECK(nfs4_clientid_acceptor_check(&table,ea.clientid,ACC_B) ==
          NFS4_ACCEPTOR_WRONG);
    /* A client registered under Kerberos may use AUTH_SYS on a sec=sys mount. */
    CHECK(nfs4_clientid_acceptor_check(&table,ea.clientid,NULL) ==
          NFS4_ACCEPTOR_OK);
    CHECK(nfs4_clientid_acceptor_check(&table,eb.clientid,ACC_B) ==
          NFS4_ACCEPTOR_OK);
    CHECK(nfs4_clientid_acceptor_status(&table,ea.clientid,ACC_B) ==
          NFS4ERR_WRONG_CRED);

    /* A session whose client record is gone is refused, not let through. */
    {
        struct nfs4_session orphan;

        memset(&orphan,0,sizeof(orphan));
        orphan.nfs4_session_clientid = TEST_T1(1,1,77777);
        CHECK(nfs4_clientid_acceptor_check(&table,
                                           orphan.nfs4_session_clientid,
                                           ACC_A) == NFS4_ACCEPTOR_NO_CLIENT);
        CHECK(nfs4_clientid_acceptor_status(&table,
                                            orphan.nfs4_session_clientid,
                                            ACC_A) == NFS4ERR_STALE_CLIENTID);
        CHECK(nfs4_session_acceptor_check(&orphan,ACC_A) ==
              NFS4_ACCEPTOR_NO_CLIENT);
        CHECK(nfs4_session_acceptor_check(&orphan,NULL) ==
              NFS4_ACCEPTOR_NO_CLIENT);
    }

    /* SP4_MACH_CRED: the bound principal includes its acceptor. */
    c->nfs4_client_sp_how = SP4_MACH_CRED;
    CHECK(nfs4_client_mach_cred_ok(c,&pa));
    CHECK(!nfs4_client_mach_cred_ok(c,&pb));

    /* Control: the table itself does not scope.  The same owner, unscoped,
     * registered under each acceptor in turn names one record, and the second
     * principal replaces the first one's (RFC 8881 case 3).  So the scoping
     * above is what keeps the two records apart.  The EXCHANGE_ID handler's
     * scoping is checked on the wire by the acceptor probe
     * (nfs_acceptor_probe). */
    {
        struct nfs4_exchange_id_result ra,rb;
        struct nfs4_client            *r;

        nfs4_client_exchange_id(&table,owner,(int) sizeof(owner) - 1,
                                0x5555ULL,&pa,false,1,TEST_CLIENTID(),&ra);
        CHECK(ra.status == NFS4_OK);
        CHECK(nfs4_client_confirm(&table,ra.clientid,&du));
        CHECK(du == NULL);

        nfs4_client_exchange_id(&table,owner,(int) sizeof(owner) - 1,
                                0x5555ULL,&pb,false,1,TEST_CLIENTID(),&rb);
        CHECK(rb.status == NFS4_OK);
        CHECK(rb.clientid != ra.clientid);
        CHECK(rb.destroy_unified != NULL);  /* A's record was replaced */
        CHECK(rb.destroy_unified->client_id == ra.clientid);
        nfs_client_destroy(rb.destroy_unified,NULL,NULL,true);
        CHECK(rb.destroy_unified2 == NULL);

        HASH_FIND(nfs4_client_hh_by_owner,table.nfs4_ct_clients_by_owner,
                  owner,sizeof(owner) - 1,r);
        CHECK(r != NULL && r->nfs4_client_id == rb.clientid);
        CHECK(nfs4_clientid_acceptor_check(&table,ra.clientid,ACC_A) ==
              NFS4_ACCEPTOR_NO_CLIENT);

        /* The scoped records are untouched by it. */
        CHECK(nfs4_clientid_acceptor_check(&table,ea.clientid,ACC_A) ==
              NFS4_ACCEPTOR_OK);
        CHECK(nfs4_clientid_acceptor_check(&table,eb.clientid,ACC_B) ==
              NFS4_ACCEPTOR_OK);
    }

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: same_owner_two_acceptors\n");
} /* test_same_owner_two_acceptors */

/* A record made without an acceptor (AUTH_SYS) refuses nobody, as before. */
static void
test_acceptor_ok_without_acceptor(void)
{
    struct nfs4_client_table       table;
    struct nfs4_client_principal   p;
    struct nfs4_exchange_id_result e;
    struct nfs4_client            *c;
    static const uint8_t           owner[] = "sys-owner";

    nfs4_client_table_init(&table);
    memset(&p,0,sizeof(p));
    p.flavor = 1; /* AUTH_SYS */

    nfs4_client_exchange_id(&table,owner,(int) sizeof(owner) - 1,0x3333ULL,
                            &p,false,1,TEST_CLIENTID(),&e);
    CHECK(e.status == NFS4_OK);
    HASH_FIND(nfs4_client_hh_by_owner,table.nfs4_ct_clients_by_owner,
              owner,sizeof(owner) - 1,c);
    CHECK(c != NULL);
    CHECK(nfs4_client_acceptor_ok(c,NULL));
    CHECK(nfs4_client_acceptor_ok(c,ACC_A));
    CHECK(nfs4_client_acceptor_ok(NULL,ACC_A));
    CHECK(nfs4_clientid_acceptor_check(&table,e.clientid,NULL) ==
          NFS4_ACCEPTOR_OK);
    CHECK(nfs4_clientid_acceptor_check(&table,e.clientid,ACC_A) ==
          NFS4_ACCEPTOR_OK);

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: acceptor_ok_without_acceptor\n");
} /* test_acceptor_ok_without_acceptor */

/* The acceptor survives a session record round trip; a record without one
 * serializes exactly as before. */
static void
test_session_record_acceptor(void)
{
    struct nfs4_drc_session_record in,out;
    uint8_t                        buf[4096];
    uint32_t                       len,plain;

    fill_session_record(&in);
    plain = nfs4_drc_session_serialize(buf,sizeof(buf),&in);
    /* 100 is NFS4_DRC_SESSION_HDR_LEN (nfs4_drc.c): the pre-acceptor format. */
    CHECK(plain == 100u + in.mach_len + in.owner_len);
    CHECK(nfs4_drc_session_deserialize(buf,plain,&out) == 0);
    CHECK(out.acceptor_len == 0 && out.acceptor[0] == '\0');

    in.acceptor_len = (uint16_t) strlen(ACC_A);
    memcpy(in.acceptor,ACC_A,in.acceptor_len + 1);
    len = nfs4_drc_session_serialize(buf,sizeof(buf),&in);
    CHECK(len == plain + 2 + in.acceptor_len);
    CHECK(len == nfs4_drc_session_record_len(&in));
    CHECK(nfs4_drc_session_deserialize(buf,len,&out) == 0);
    CHECK(out.acceptor_len == in.acceptor_len);
    CHECK(strcmp(out.acceptor,ACC_A) == 0);

    /* A truncated acceptor is refused. */
    CHECK(nfs4_drc_session_deserialize(buf,len - 1,&out) != 0);

    printf("ok: session_record_acceptor\n");
} /* test_session_record_acceptor */

/* A session restored from its record comes back under its acceptor. */
static void
test_hydrated_client_keeps_acceptor(void)
{
    struct nfs4_client_table       table;
    struct nfs4_drc_session_record srec;
    struct nfs4_client            *c;
    uint8_t                        sessionid[NFS4_SESSIONID_SIZE];
    uint8_t                        key[NFS4_OPAQUE_LIMIT];
    uint32_t                       key_len;
    static const uint8_t           owner[] = "Linux NFSv4.1 node1";

    nfs4_client_table_init(&table);
    memset(sessionid,0x6A,NFS4_SESSIONID_SIZE);
    CHECK(nfs4_client_owner_scope(key,&key_len,owner,sizeof(owner) - 1,
                                  ACC_A) == 0);

    memset(&srec,0,sizeof(srec));
    srec.clientid              = TEST_T1(1,1,9);
    srec.verifier              = 0x4444ULL;
    srec.princ_flavor          = 6;
    srec.replay_max_slots      = 8;
    srec.replay_maxresp_cached = 4096;
    srec.owner_len             = (uint16_t) key_len;
    memcpy(srec.owner,key,key_len);
    srec.acceptor_len = (uint16_t) strlen(ACC_A);
    memcpy(srec.acceptor,ACC_A,srec.acceptor_len + 1);

    nfs_client_put(nfs4_drc_reconstruct_session(&table,sessionid,&srec,
                                                0x9999ULL,
                                                NFS4_MAX_REPLY_CACHE_SLOTS));

    HASH_FIND(nfs4_client_hh_by_owner,table.nfs4_ct_clients_by_owner,
              key,key_len,c);
    CHECK(c != NULL);
    CHECK(strcmp(c->nfs4_client_acceptor,ACC_A) == 0);

    nfs4_client_table_destroy_unified(&table,NULL,NULL);
    nfs4_client_table_free(&table);

    printf("ok: hydrated_client_keeps_acceptor\n");
} /* test_hydrated_client_keeps_acceptor */

int
main(void)
{
    /* chimera_nfs_info() and friends call into the logging library, which
     * requires init or it crashes inside its formatter. */
    chimera_log_init();

    test_key_encoding();
    test_cb_path_reported_down();
    test_recovery_record_roundtrip();
    test_recovery_record_legacy_v1();
    test_recovery_record_legacy_v2();
    test_epoch_record_roundtrip();
    test_session_record_roundtrip();
    test_reply_record_roundtrip();
    test_cross_reboot_replay();
    test_cross_reboot_uncached_slot_resyncs();
    test_cross_reboot_retry_waits_for_reply_scan();
    test_retire_during_hydrate_stays_retired();
    test_repopulate_only_fills_a_resync_slot();
    test_unreplayable_hydrated_reply();
    test_untrusted_session_record_bounded();
    test_restored_back_channel_reported_down();
    test_repopulate_keeps_newest_seqid();
    test_cross_reboot_reclaim_complete();
    test_failover_client_must_reclaim();
    test_reclaim_complete_not_granted_to_new_clients();
    test_hydrated_client_leaves_owner_table();
    test_owner_scope();
    test_same_owner_two_acceptors();
    test_acceptor_ok_without_acceptor();
    test_session_record_acceptor();
    test_hydrated_client_keeps_acceptor();
    test_hydrate_refuses_fenced_client();
    test_hydrate_refuses_held_owner();
    test_hydrate_absent_while_draining();
    test_retired_client_outlives_session();
    test_exchange_id_sequence_for_returning_client();
    test_grace_survives_sweep_during_load();
    test_grace_survives_reclaim_complete_during_load();
    test_cold_start_without_store_is_ready();
    test_persist_and_heartbeat_cadence();
    test_session_confirm_enables_record_refresh();
    test_stale_record_classification();
    test_grace_deadline_purges_unreclaimed_records();
    test_grace_held_during_peer_import();
    test_cold_start_counts_store_errors();
    test_session_keep_ms_follows_store();
    test_grace_hooks_tolerate_no_vfs();
    test_owner_scope();
    test_same_owner_two_acceptors();
    test_acceptor_ok_without_acceptor();
    test_session_record_acceptor();
    test_hydrated_client_keeps_acceptor();

    test_nfs3_key_encoding();
    test_nfs3_checksum_and_cacheable();
    test_nfs3_checksum_cred_acceptor();
    test_export_sec_check_acceptor();
    test_nfs3_value_roundtrip();
    test_nfs3_cache_lookup();
    test_nfs3_inprog_state_machine();
    test_nfs3_evicts_oldest_completed();
    test_nfs3_inprog_abandon();
    test_nfs3_inprog_survives_eviction();
    test_nfs3_reload_keeps_inprog();
    test_nfs3_waiter_rules();
    test_nfs3_cross_reboot();
    test_nfs3_drc_persist_switch();

    test_nfs4_v40_peek_minorversion();
    test_nfs4_v40_compound_cacheable();
    test_nfs4_v40_conn_cache();
    test_nfs4_v40_late_capture();
    test_nfs_drc_copy_results();

    test_node_scoped_identifiers();
    test_clientid_registration();
    test_two_node_key_isolation();

    printf("PASS: all nfs persistence tests\n");
    return 0;
} /* main */
