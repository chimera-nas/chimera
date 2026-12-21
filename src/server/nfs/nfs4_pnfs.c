// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * NFSv4.1 pNFS metadata-server operations, flex-files layout (RFC 8435).
 *
 * The MDS hands out whole-file flex-files layouts steering each file to a
 * single data server, which the client reaches over NFSv3 using the DS's
 * native file handle.  The opaque bodies of device_addr4 (GETDEVICEINFO ->
 * ff_device_addr4) and layout_content4 (LAYOUTGET -> ff_layout4) are
 * hand-encoded here; flex-files XDR is not in the generated nfs4.x.
 */

#include "common/thread.h"
#include <inttypes.h>
#include <string.h>
#include <sys/stat.h>
#ifdef _WIN32
#include "common/platform.h"
#endif /* ifdef _WIN32 */

#include "nfs4_procs.h"
#include "nfs4_state.h"
#include "nfs4_status.h"
#include "nfs4_callback.h"
#include "nfs4_cb.h"
#include "nfs4_pnfs_test_hooks.h"
#include "nfs_internal.h"
#include "vfs/vfs_pnfs.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"

#define NFS4_PNFS_STRIPE_UNIT    1048576U /* 1 MiB                              */
#define LAYOUT4_FLEX_FILES       0x4     /* RFC 8435; not in the generated XDR */
#define LAYOUT4_BLOCK_VOLUME     0x3     /* RFC 5663; not in the generated XDR */
#define LAYOUT4_SCSI             0x5     /* RFC 8154; not in the generated XDR */

/* RFC 5663 §2.2.1 pnfs_block_volume_type4 */
#define PNFS_BLOCK_VOLUME_SIMPLE 0

/* RFC 8154 §2.4.1 pnfs_scsi_volume_type4 (SLICE=1, CONCAT=2, STRIPE=3, BASE=4) */
#define PNFS_SCSI_VOLUME_BASE    4

/* RFC 8154 §2.2 pnfs_scsi_code_set4 / pnfs_scsi_designator_type4 */
#define PS_CODE_SET_BINARY       1
#define PS_CODE_SET_ASCII        2
#define PS_DESIGNATOR_T10        1
#define PS_DESIGNATOR_EUI64      2
#define PS_DESIGNATOR_NAA        3

/* --- minimal XDR append helpers (network byte order) --------------------- */

static inline void
pnfs_put_u32(
    void   **p,
    uint32_t value)
{
    *(uint32_t *) *p = chimera_nfs_hton32(value);
    *p               = (char *) *p + sizeof(uint32_t);
} /* pnfs_put_u32 */

static inline void
pnfs_put_u64(
    void   **p,
    uint64_t value)
{
    *(uint64_t *) *p = chimera_nfs_hton64(value);
    *p               = (char *) *p + sizeof(uint64_t);
} /* pnfs_put_u64 */

/* XDR opaque<>/string<>: 4-byte length, bytes, then zero padding to 4. */
static inline void
pnfs_put_opaque(
    void      **p,
    const void *data,
    uint32_t    len)
{
    uint32_t pad = (4 - (len & 3)) & 3;

    pnfs_put_u32(p, len);
    memcpy(*p, data, len);
    if (pad) {
        memset((char *) *p + len, 0, pad);
    }
    *p = (char *) *p + len + pad;
} /* pnfs_put_opaque */

/*
 * Encode an ff_device_addr4 (RFC 8435 §5.1) into buf for the
 * device_addr4.da_addr_body opaque: the data server's network address plus
 * the NFS version(s) it speaks (NFSv3 here).  Returns bytes written.
 */
static uint32_t
chimera_nfs4_encode_ff_device_addr(
    uint8_t    *buf,
    const char *netid0,
    const char *uaddr0,
    const char *netid1,
    const char *uaddr1,
    uint32_t    version,
    uint32_t    minorversion)
{
    void    *p         = buf;
    uint32_t num_addrs = (netid1 && uaddr1 && uaddr1[0]) ? 2 : 1;

    /* ffda_netaddrs: multipath_list4 (a netaddr4<>).  A client picks any entry
     * it can reach; the preferred transport (e.g. rdma) is listed first. */
    pnfs_put_u32(&p, num_addrs);
    pnfs_put_opaque(&p, netid0, strlen(netid0));
    pnfs_put_opaque(&p, uaddr0, strlen(uaddr0));
    if (num_addrs == 2) {
        pnfs_put_opaque(&p, netid1, strlen(netid1));
        pnfs_put_opaque(&p, uaddr1, strlen(uaddr1));
    }

    /* ffda_versions<>: one entry advertising the configured NFS version
     * (NFSv3 or NFSv4.x), loosely coupled. */
    pnfs_put_u32(&p, 1);
    pnfs_put_u32(&p, version);                /* ffdv_version          */
    /* RFC 8435 §4.1: if ffdv_version == 3 the server MUST set ffdv_minorversion
     * to 0 (and ffdv_tightly_coupled to false, hardcoded below). */
    pnfs_put_u32(&p, version == 3 ? 0 : minorversion); /* ffdv_minorversion */
    pnfs_put_u32(&p, NFS4_PNFS_STRIPE_UNIT);  /* ffdv_rsize            */
    pnfs_put_u32(&p, NFS4_PNFS_STRIPE_UNIT);  /* ffdv_wsize            */
    pnfs_put_u32(&p, 0);                      /* ffdv_tightly_coupled=false */

    return (uint8_t *) p - buf;
} /* chimera_nfs4_encode_ff_device_addr */

/* Defined below; used by GETDEVICEINFO for backend-sourced devices. */
static uint32_t
chimera_nfs4_encode_block_device_addr(
    uint8_t                                *buf,
    const struct chimera_vfs_layout_device *dev);
static uint32_t
chimera_nfs4_encode_scsi_device_addr(
    uint8_t                                *buf,
    const struct chimera_vfs_layout_device *dev);
static int
nfs_pnfs_devcache_find(
    struct nfs_pnfs_devcache         *cache,
    const uint8_t                    *deviceid,
    struct chimera_vfs_layout_device *out);

void
chimera_nfs4_getdeviceinfo(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct GETDEVICEINFO4args       *args = &argop->opgetdeviceinfo;
    struct GETDEVICEINFO4res        *res  = &resop->opgetdeviceinfo;
    struct chimera_vfs              *vfs  = thread->shared->vfs;
    const struct chimera_vfs_ds     *ds;
    struct chimera_vfs_layout_device dev;
    uint8_t                          body[1024];
    uint32_t                         body_len = 0;
    uint32_t                         out_type = 0;
    int                              rc;

    if (!chimera_vfs_pnfs_feature_enabled(vfs)) {
        res->gdir_status = NFS4ERR_NOTSUPP;
        chimera_nfs4_compound_complete(req, res->gdir_status);
        return;
    }

    if (args->gdia_layout_type == LAYOUT4_FLEX_FILES &&
        (ds = chimera_vfs_pnfs_find_device(vfs, args->gdia_device_id)) != NULL) {
        /* Orchestrated flex: device lives in the chimera DS table.  When an RDMA
         * uaddr is configured, advertise it first (preferred) with the primary
         * (tcp) netaddr as a fallback. */
        out_type = LAYOUT4_FLEX_FILES;
        if (ds->rdma_uaddr[0]) {
            body_len = chimera_nfs4_encode_ff_device_addr(body, "rdma", ds->rdma_uaddr,
                                                          ds->netid, ds->uaddr,
                                                          (uint32_t) ds->version,
                                                          (uint32_t) ds->minorversion);
        } else {
            body_len = chimera_nfs4_encode_ff_device_addr(body, ds->netid, ds->uaddr,
                                                          NULL, NULL,
                                                          (uint32_t) ds->version,
                                                          (uint32_t) ds->minorversion);
        }
    } else if (nfs_pnfs_devcache_find(&thread->shared->nfs4_pnfs_devcache,
                                      args->gdia_device_id, &dev)) {
        /* Backend-sourced: device came from a get_layout response. */
        switch (dev.layout_class) {
            case CHIMERA_VFS_LAYOUT_CLASS_BLOCK:
                out_type = LAYOUT4_BLOCK_VOLUME;
                break;
            case CHIMERA_VFS_LAYOUT_CLASS_SCSI:
                out_type = LAYOUT4_SCSI;
                break;
            default:
                out_type = LAYOUT4_FLEX_FILES;
                break;
        } /* switch */
        if (args->gdia_layout_type != out_type) {
            res->gdir_status = NFS4ERR_UNKNOWN_LAYOUTTYPE;
            chimera_nfs4_compound_complete(req, res->gdir_status);
            return;
        }
        switch (out_type) {
            case LAYOUT4_BLOCK_VOLUME:
                body_len = chimera_nfs4_encode_block_device_addr(body, &dev);
                break;
            case LAYOUT4_SCSI:
                body_len = chimera_nfs4_encode_scsi_device_addr(body, &dev);
                break;
            default:
                /* Backend-sourced flex device: not driven by the data_servers
                 * config, so advertise NFSv3 over a single netaddr as before. */
                body_len = chimera_nfs4_encode_ff_device_addr(body, dev.netid, dev.uaddr,
                                                              NULL, NULL, 3, 0);
                break;
        } /* switch */
    } else {
        /* Known layout type but unrecognized device id => NFS4ERR_NOENT so the
         * client can distinguish a stale deviceid from a malformed request
         * (RFC 8881 §18.40.3); an unsupported layout type => UNKNOWN_LAYOUTTYPE. */
        res->gdir_status = (args->gdia_layout_type != LAYOUT4_FLEX_FILES &&
                            args->gdia_layout_type != LAYOUT4_BLOCK_VOLUME &&
                            args->gdia_layout_type != LAYOUT4_SCSI)
                           ? NFS4ERR_UNKNOWN_LAYOUTTYPE : NFS4ERR_NOENT;
        chimera_nfs4_compound_complete(req, res->gdir_status);
        return;
    }

    /* gdia_maxcount bounds the bytes the client will accept for the da_addr_body
     * (RFC 8881 §18.40.3).  A maxcount of 0 is the defined way for a client to
     * validate a device id or (de)register notifications: TOOSMALL MUST NOT be
     * returned and the reply's da_addr_body is zero length.  Otherwise signal
     * TOOSMALL with the required size when the body cannot fit. */
    /* gdia_maxcount bounds the entire GETDEVICEINFO4resok, including XDR
     * overhead, not just the da_addr_body (RFC 8881 §18.40.3).  Beyond the
     * body the resok carries da_layout_type (4), the da_addr_body opaque
     * length prefix (4, with the body padded to a 4-byte boundary) and the
     * gdir_notification bitmap count (4).  Compare maxcount against -- and
     * report gdir_mincount as -- that full size, so a client that retries at
     * exactly gdir_mincount does not TOOSMALL again. */
    uint32_t resok_len = 4 + 4 + ((body_len + 3) & ~3u) + 4;

    if (args->gdia_maxcount == 0) {
        body_len = 0;
    } else if (args->gdia_maxcount < resok_len) {
        res->gdir_status   = NFS4ERR_TOOSMALL;
        res->gdir_mincount = resok_len;
        chimera_nfs4_compound_complete(req, res->gdir_status);
        return;
    }

    res->gdir_resok4.gdir_device_addr.da_layout_type = out_type;

    rc = xdr_dbuf_opaque_copy(&res->gdir_resok4.gdir_device_addr.da_addr_body,
                              body,
                              body_len,
                              req->encoding->dbuf);
    if (rc) {
        res->gdir_status = NFS4ERR_RESOURCE;
        chimera_nfs4_compound_complete(req, res->gdir_status);
        return;
    }

    /* No device-id change notifications supported. */
    res->gdir_resok4.num_gdir_notification = 0;
    res->gdir_resok4.gdir_notification     = NULL;

    res->gdir_status = NFS4_OK;
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_getdeviceinfo */

/*
 * Encode an ff_layout4 (RFC 8435 §5.1) into buf for the
 * layout_content4.loc_body opaque: one mirror, one data server holding the
 * whole file, addressed by its native (NFSv3) file handle.  ffl_flags leaves
 * NO_LAYOUTCOMMIT clear so the client reports the new size back via
 * LAYOUTCOMMIT (how the MDS, which doesn't share the DS backend, learns it).
 */
static uint32_t
chimera_nfs4_encode_ff_layout(
    uint8_t       *buf,
    const uint8_t *deviceid,
    const uint8_t *ds_fh,
    uint32_t       ds_fh_len,
    uint32_t       iomode)
{
    void         *p                = buf;
    const uint8_t zero_stateid[16] = { 0 };

    /* ffds_user is the synthetic principal the client uses for DS I/O.  It
     * varies by iomode -- RW segments use the cluster-trusted "0" (matching how
     * the MDS owns the backing files), READ segments a distinct read principal
     * -- so a client can tell two segments of the same file apart (RFC 8435
     * §5.1).  ffds_group is constant across iomodes. */
    const char   *ffds_user = (iomode == LAYOUTIOMODE4_RW) ? "0" : "1";

    /* One mirror holding the whole segment on one data server is a stripe
     * count of one, and RFC 8435 §5.1 requires ffl_stripe_unit to default to
     * zero in that case; a non-zero unit would let a strict client compute a
     * data-server index the layout does not have. */
    pnfs_put_u64(&p, 0);                              /* ffl_stripe_unit       */

    pnfs_put_u32(&p, 1);                              /* ffl_mirrors<> count   */
    pnfs_put_u32(&p, 1);                              /* ffm_data_servers<>    */

    memcpy(p, deviceid, NFS4_DEVICEID4_SIZE);         /* ffds_deviceid         */
    p = (char *) p + NFS4_DEVICEID4_SIZE;
    pnfs_put_u32(&p, 0);                              /* ffds_efficiency       */
    memcpy(p, zero_stateid, sizeof(zero_stateid));    /* ffds_stateid (anon)   */
    p = (char *) p + sizeof(zero_stateid);
    pnfs_put_u32(&p, 1);                              /* ffds_fh_vers<> count  */
    pnfs_put_opaque(&p, ds_fh, ds_fh_len);            /* the DS's v3 handle    */
    pnfs_put_opaque(&p, ffds_user, 1);                /* ffds_user  (per-iomode)*/
    pnfs_put_opaque(&p, "0", 1);                      /* ffds_group (synthetic)*/

    pnfs_put_u32(&p, 0);                              /* ffl_flags             */
    pnfs_put_u32(&p, 0);                              /* ffl_stats_collect_hint*/

    return (uint8_t *) p - buf;
} /* chimera_nfs4_encode_ff_layout */

/*
 * Encode a pnfs_block_layout4 (RFC 5663 §2.3.1) into buf for the
 * layout_content4.loc_body opaque: blo_extents<>, one pnfs_block_extent4 per
 * backend-supplied segment.  First-draft: one extent per segment, no
 * pnfs_block_extent4 merging.  Block XDR is not in the generated nfs4.x, so it
 * is hand-encoded with the same helpers as flex-files.
 */
static uint32_t
chimera_nfs4_encode_block_layout(
    uint8_t                                 *buf,
    const struct chimera_vfs_layout_segment *segs,
    uint32_t                                 nseg)
{
    void    *p = buf;
    uint32_t i;

    pnfs_put_u32(&p, nseg);                           /* blo_extents<> count   */

    for (i = 0; i < nseg; i++) {
        memcpy(p, segs[i].deviceid, NFS4_DEVICEID4_SIZE); /* bex_vol_id        */
        p = (char *) p + NFS4_DEVICEID4_SIZE;
        pnfs_put_u64(&p, segs[i].offset);             /* bex_file_offset       */
        pnfs_put_u64(&p, segs[i].length);             /* bex_length            */
        pnfs_put_u64(&p, segs[i].blk_vol_offset);     /* bex_storage_offset    */
        pnfs_put_u32(&p, segs[i].blk_state);          /* bex_state             */
    }

    return (uint8_t *) p - buf;
} /* chimera_nfs4_encode_block_layout */

/*
 * Encode a pnfs_block_deviceaddr4 (RFC 5663 §2.2.1) into buf for the
 * device_addr4.da_addr_body opaque: bda_volumes<> describing the volume
 * topology.  First-draft: a single PNFS_BLOCK_VOLUME_SIMPLE volume with one
 * signature component {bs_offset, bs_sig} the client matches to a local disk.
 */
static uint32_t
chimera_nfs4_encode_block_device_addr(
    uint8_t                                *buf,
    const struct chimera_vfs_layout_device *dev)
{
    void *p = buf;

    pnfs_put_u32(&p, 1);                              /* bda_volumes<> count   */
    pnfs_put_u32(&p, PNFS_BLOCK_VOLUME_SIMPLE);       /* pbv_type              */
    /* pnfs_block_simple_volume_info4: bsv_ds<> (one signature component). */
    pnfs_put_u32(&p, 1);                              /* bsv_ds<> count        */
    pnfs_put_u64(&p, dev->blk_sig_offset);            /* bs_offset             */
    pnfs_put_opaque(&p, dev->blk_sig, dev->blk_sig_len); /* bs_sig             */
    pnfs_put_u64(&p, dev->blk_vol_size);              /* bsv_volume_size       */

    return (uint8_t *) p - buf;
} /* chimera_nfs4_encode_block_device_addr */

/*
 * Encode a pnfs_scsi_layout4 (RFC 8154 §2.4.3) into buf for the
 * layout_content4.loc_body opaque: sl_extents<>, one pnfs_scsi_extent4 per
 * backend-supplied segment.  The SCSI extent is wire-identical to the block
 * extent (deviceid, file offset/length, storage offset, state) so this mirrors
 * chimera_nfs4_encode_block_layout exactly.
 */
static uint32_t
chimera_nfs4_encode_scsi_layout(
    uint8_t                                 *buf,
    const struct chimera_vfs_layout_segment *segs,
    uint32_t                                 nseg)
{
    void    *p = buf;
    uint32_t i;

    pnfs_put_u32(&p, nseg);                           /* sl_extents<> count    */

    for (i = 0; i < nseg; i++) {
        memcpy(p, segs[i].deviceid, NFS4_DEVICEID4_SIZE); /* se_vol_id         */
        p = (char *) p + NFS4_DEVICEID4_SIZE;
        pnfs_put_u64(&p, segs[i].offset);             /* se_file_offset        */
        pnfs_put_u64(&p, segs[i].length);             /* se_length             */
        pnfs_put_u64(&p, segs[i].blk_vol_offset);     /* se_storage_offset     */
        pnfs_put_u32(&p, segs[i].blk_state);          /* se_state              */
    }

    return (uint8_t *) p - buf;
} /* chimera_nfs4_encode_scsi_layout */

/*
 * Encode a pnfs_scsi_deviceaddr4 (RFC 8154 §2.4.1) into buf for the
 * device_addr4.da_addr_body opaque: sda_volumes<> describing the volume
 * topology.  v1: a single PNFS_SCSI_VOLUME_BASE volume identified by its SCSI
 * VPD-0x83 designator (a hardware id; nothing is written to the disk) plus the
 * persistent-reservation key the client registers with.
 */
static uint32_t
chimera_nfs4_encode_scsi_device_addr(
    uint8_t                                *buf,
    const struct chimera_vfs_layout_device *dev)
{
    void *p = buf;

    pnfs_put_u32(&p, 1);                              /* sda_volumes<> count   */
    pnfs_put_u32(&p, PNFS_SCSI_VOLUME_BASE);          /* pnfs_scsi_volume4 type*/
    /* pnfs_scsi_base_volume_info4: designator (inlined) + reservation key. */
    pnfs_put_u32(&p, dev->scsi_code_set);             /* sbv_code_set          */
    pnfs_put_u32(&p, dev->scsi_desig_type);           /* sbv_designator_type   */
    pnfs_put_opaque(&p, dev->scsi_desig, dev->scsi_desig_len); /* sbv_designator<> */
    pnfs_put_u64(&p, dev->scsi_pr_key);               /* sbv_pr_key            */

    return (uint8_t *) p - buf;
} /* chimera_nfs4_encode_scsi_device_addr */

/* --- sourced-layout device cache (deviceid -> descriptor) ---------------- */

static void
nfs_pnfs_devcache_put(
    struct nfs_pnfs_devcache               *cache,
    const struct chimera_vfs_layout_device *dev)
{
    uint32_t i;

    evpl_mutex_lock(&cache->lock);

    for (i = 0; i < cache->count; i++) {
        if (cache->entries[i].valid &&
            memcmp(cache->entries[i].deviceid, dev->deviceid,
                   CHIMERA_VFS_DEVICEID_SIZE) == 0) {
            cache->entries[i].device = *dev;       /* refresh */
            evpl_mutex_unlock(&cache->lock);
            return;
        }
    }

    if (cache->count < NFS_PNFS_DEVCACHE_MAX) {
        i = cache->count++;
        memcpy(cache->entries[i].deviceid, dev->deviceid, CHIMERA_VFS_DEVICEID_SIZE);
        cache->entries[i].device = *dev;
        cache->entries[i].valid  = 1;
    }

    evpl_mutex_unlock(&cache->lock);
} /* nfs_pnfs_devcache_put */

/* Returns 1 and fills *out on hit, 0 on miss. */
static int
nfs_pnfs_devcache_find(
    struct nfs_pnfs_devcache         *cache,
    const uint8_t                    *deviceid,
    struct chimera_vfs_layout_device *out)
{
    uint32_t i;
    int      found = 0;

    evpl_mutex_lock(&cache->lock);

    for (i = 0; i < cache->count; i++) {
        if (cache->entries[i].valid &&
            memcmp(cache->entries[i].deviceid, deviceid,
                   CHIMERA_VFS_DEVICEID_SIZE) == 0) {
            *out  = cache->entries[i].device;
            found = 1;
            break;
        }
    }

    evpl_mutex_unlock(&cache->lock);
    return found;
} /* nfs_pnfs_devcache_find */

/*
 * The layout blob itself ([deviceid][fhlen][backing-fh]) is packed and unpacked
 * by the VFS (chimera_vfs_pnfs_blob_{pack,unpack}), because the VFS data
 * redirect reads it too.  What stays here is the wire derivation: the stored
 * backing handle is the nfs-module chimera handle of the file's data on the DS,
 * and the native (NFSv3) handle a CLIENT must use is recovered by skipping the
 * 16-byte mount_id + 1-byte server-index prefix the nfs module prepends.
 */
#define FF_BLOB_FH_SKIP (CHIMERA_VFS_MOUNTID_SIZE + 1)

/*
 * LAYOUTGET is an async state machine.  The per-file pNFS layout state lives in
 * an opaque attribute the backend just persists, so the NFS server owns all the
 * logic: open the file -> GETATTR(PNFS_LAYOUT); if the blob is present, emit the
 * layout; otherwise steer to a DS, open its backing root, create the backing
 * file, SETATTR the blob onto the file, then emit.
 */
struct ff_layoutget_ctx {
    struct nfs_request             *req;
    struct chimera_vfs_open_handle *mds_handle;
    struct chimera_vfs_open_handle *ds_root_handle;
    /* Held only across the truncate of an adopted backing file (ff_lg_reset_cb). */
    struct chimera_vfs_open_handle *backing_handle;
    struct chimera_vfs_ds          *ds;
    uint64_t                        fileid;
    uint32_t                        want_class;   /* backend-sourced path */
    struct chimera_vfs_attrs        set_attr;
    uint8_t                         blob[CHIMERA_VFS_PNFS_LAYOUT_MAX];
    uint32_t                        blob_len;
    char                            backing_name[CHIMERA_VFS_PNFS_BACKING_NAME_MAX];
};

SYMBOL_EXPORT struct chimera_nfs_pnfs_test_hooks chimera_nfs_pnfs_test_hooks;

SYMBOL_EXPORT void
chimera_nfs_pnfs_test_recall(
    struct chimera_server_nfs_thread *thread,
    const uint8_t                    *fh,
    uint16_t                          fh_len,
    void (                           *resume )(
        void *arg),
    void                             *resume_arg)
{
    chimera_nfs4_cb_recall_and_wait(thread, fh, fh_len, resume, resume_arg);
} /* chimera_nfs_pnfs_test_recall */

/*
 * The status for a layout that does not fit loga_maxcount.  When the count was
 * lowered by the reply-size check and the client's own count would have been
 * enough, the client is not at fault and a larger count cannot help: answer
 * NFS4ERR_REP_TOO_BIG_TO_CACHE (RFC 8881 2.10.6.4), so that it resends without
 * sa_cachethis.  Otherwise the count really was too small.
 */
static nfsstat4
nfs4_layoutget_too_big_status(
    const struct nfs_request *req,
    uint32_t                  layout_len)
{
    if (req->layoutget_maxcount_asked &&
        layout_len <= req->layoutget_maxcount_asked) {
        return NFS4ERR_REP_TOO_BIG_TO_CACHE;
    }

    return NFS4ERR_TOOSMALL;
} /* nfs4_layoutget_too_big_status */

static void
ff_lg_fail(
    struct ff_layoutget_ctx *ctx,
    nfsstat4                 status)
{
    struct nfs_request   *req = ctx->req;
    struct LAYOUTGET4res *res = &req->res_compound.resarray[req->index].oplayoutget;

    if (ctx->ds_root_handle) {
        chimera_vfs_release(req->thread->vfs_thread, ctx->ds_root_handle);
        ctx->ds_root_handle = NULL;
    }
    if (ctx->mds_handle) {
        chimera_vfs_release(req->thread->vfs_thread, ctx->mds_handle);
        ctx->mds_handle = NULL;
    }
    res->logr_status = status;
    chimera_nfs4_compound_complete(req, status);
} /* ff_lg_fail */

/*
 * XDR size of one layout4 carrying a loc_body of body_len bytes: lo_offset (8)
 * + lo_length (8) + lo_iomode (4) + loc_type (4) + the loc_body opaque length
 * prefix (4) plus the body padded to a 4-byte boundary.  loga_maxcount bounds
 * this (RFC 8881 18.43.3: "the maximum layout size (in bytes) that the client
 * can handle"); the array's own count word is left out so a client that sized
 * its buffer for the layouts alone is not refused.
 */
static inline uint32_t
lg_layout4_xdr_len(uint32_t body_len)
{
    return 28 + ((body_len + 3) & ~3u);
} /* lg_layout4_xdr_len */

/* Test seam: the window between LAYOUTGET's VFS work and its taking a
 * reference for the layout. */
static void
lg_before_recallable(struct ff_layoutget_ctx *ctx)
{
    struct nfs_request *req = ctx->req;

    if (chimera_nfs_pnfs_test_hooks.layoutget_before_recallable) {
        chimera_nfs_pnfs_test_hooks.layoutget_before_recallable(
            req->thread->vfs_thread, req->fh, (uint16_t) req->fhlen,
            chimera_nfs_pnfs_test_hooks.arg);
    }
} /* lg_before_recallable */

/* Make the layout for a new holder.  Its reference on the file is LAYOUTGET's
 * own open, converted to a recallable one before the layout is registered, so a
 * file whose last real reference this is, or whose purge has begun, is refused
 * (the client then does its I/O through the metadata server, or finds the file
 * gone) and a refused registration leaves nothing behind.  On success the
 * layout owns the handle; on every other outcome ff_lg_fail releases whatever
 * is still in ctx->mds_handle. */
static struct nfs_layout_state *
lg_layout_create(
    struct ff_layoutget_ctx *ctx,
    struct nfs_client       *client,
    struct nfs_state_table  *table,
    nfsstat4                *status)
{
    struct nfs_request      *req  = ctx->req;
    struct LAYOUTGET4args   *args = &req->args_compound->argarray[req->index].oplayoutget;
    struct LAYOUTGET4res    *res  = &req->res_compound.resarray[req->index].oplayoutget;
    struct nfs_layout_state *layout;

    layout = nfs_layout_state_create(client, req->fh, req->fhlen, req->export_id, args->loga_iomode,
                                     table,
                                     &req->thread->shared->nfs4_layout_table,
                                     &res->logr_resok4.logr_stateid,
                                     req->thread->vfs_thread, &ctx->mds_handle, status);
    if (layout) {
        *status = NFS4_OK;
    }
    return layout;
} /* lg_layout_create */

static void
ff_lg_emit(struct ff_layoutget_ctx *ctx)
{
    struct nfs_request      *req    = ctx->req;
    struct LAYOUTGET4args   *args   = &req->args_compound->argarray[req->index].oplayoutget;
    struct LAYOUTGET4res    *res    = &req->res_compound.resarray[req->index].oplayoutget;
    struct nfs_state_table  *table  = &req->thread->shared->nfs4_state_table;
    struct nfs_client       *client = req->session ? req->session->client_unified : NULL;
    struct nfs_layout_state *layout;
    nfsstat4                 status;
    const uint8_t           *deviceid, *backing_fh, *native_fh;
    uint32_t                 backing_fh_len, native_fh_len;
    uint8_t                 *body;
    uint32_t                 body_len;
    struct layout4          *lo;
    int                      rc;
    uint8_t                  ds_fhwire[CHIMERA_NFS_FH_MAX];
    int                      ds_fhwire_len;

    if (!client) {
        ff_lg_fail(ctx, NFS4ERR_LAYOUTUNAVAILABLE);
        return;
    }

    if (chimera_vfs_pnfs_blob_unpack(ctx->blob, ctx->blob_len,
                                     &deviceid, &backing_fh,
                                     &backing_fh_len) != 0) {
        ff_lg_fail(ctx, NFS4ERR_LAYOUTUNAVAILABLE);
        return;
    }

    /* Recover the handle the client will use against the data server.  A remote
     * DS is reached through the nfs proxy module, so the backing handle is the
     * proxy's [mount-id][...] wrapper around the DS's native handle -- skip the
     * wrapper.  A *local* DS (the MDS is also a data server, backed by a local
     * mount) is served by this same server over NFS, so the DS handle IS the
     * backing handle as stored -- skipping would corrupt it (see backing_local
     * in chimera_server_pnfs_resolve). */
    const struct chimera_vfs_ds *ds =
        chimera_vfs_pnfs_find_device(req->thread->shared->vfs, deviceid);

    if (ds && ds->backing_local) {
        /* Local DS (this server, local mount): backing_fh is a raw VFS handle,
        * so wrap it into the on-wire form the DS's NFS decode expects.  The DS
        * is this same server, so it shares the signing key and verifies it. */
        chimera_nfs_fh_encode_shared(req->thread->shared, req->export_id,
                                     backing_fh, backing_fh_len,
                                     ds_fhwire, &ds_fhwire_len);
        native_fh     = ds_fhwire;
        native_fh_len = ds_fhwire_len;
    } else {
        /* Remote DS reached through the nfs proxy: the proxy already holds the
         * DS's on-wire handle (signed by the DS itself), so strip the proxy's
         * mount wrapper and pass it through unchanged.  Re-wrapping here would
         * double-wrap it and the DS would fail to decode.  (A split-DS cluster
         * must share one server.protocols.nfs.fh_key so the DS-minted handle
         * verifies after the round-trip through the client.) */
        native_fh     = backing_fh + FF_BLOB_FH_SKIP;
        native_fh_len = backing_fh_len - FF_BLOB_FH_SKIP;
    }

    body = xdr_dbuf_alloc_space(256, req->encoding->dbuf);
    chimera_nfs_abort_if(body == NULL, "Failed to allocate space");
    body_len = chimera_nfs4_encode_ff_layout(body, deviceid, native_fh, native_fh_len,
                                             args->loga_iomode);

    /* Enforce loga_maxcount before taking any layout state: a LAYOUTGET that
     * fails must leave nothing registered, or the server would hold a layout
     * whose stateid the client never saw. */
    if (lg_layout4_xdr_len(body_len) > args->loga_maxcount) {
        ff_lg_fail(ctx, nfs4_layoutget_too_big_status(
                       req, lg_layout4_xdr_len(body_len)));
        return;
    }

    if (chimera_nfs_pnfs_test_hooks.layoutget_before_register) {
        chimera_nfs_pnfs_test_hooks.layoutget_before_register(
            req->thread, req->fh, (uint16_t) req->fhlen,
            chimera_nfs_pnfs_test_hooks.arg);
    }

    /* A recall of this file may have started since the entry check in
     * chimera_nfs4_layoutget: the VFS work above ran in between.  The layout
     * table decides under its lock, so a holder is never added, or advanced,
     * behind a recall's back; the client retries once that recall is done.
     * Nothing has been taken at this point, so refusing leaks nothing beyond
     * the handles ff_lg_fail releases. */
    layout = nfs_layout_state_find(client, req->fh, req->fhlen);
    if (layout) {
        /* One layout per (client, file), so a later RW LAYOUTGET over a
         * layout first taken for READ widens that layout rather than making a
         * second one -- otherwise the RW access the client just acquired is
         * invisible to LAYOUTCOMMIT, which requires it.  The layout already
         * holds its reference on the file; this open is released below. */
        status = nfs_layout_state_bump(layout,
                                       &res->logr_resok4.logr_stateid);
        if (status == NFS4_OK && args->loga_iomode == LAYOUTIOMODE4_RW) {
            layout->iomode = LAYOUTIOMODE4_RW;
        }
    } else {
        lg_before_recallable(ctx);
        layout = lg_layout_create(ctx, client, table, &status);
    }

    if (status != NFS4_OK) {
        ff_lg_fail(ctx, status);
        return;
    }

    /* Remember what we handed out so CB_LAYOUTRECALL can name the same type. */
    layout->layout_type = LAYOUT4_FLEX_FILES;

    /* Open the client's callback channel so a later conflicting op can recall
     * this layout; CB_LAYOUTRECALL rides the shared delegation channel. */
    nfs4_cb_ensure_probe(req->thread, client, req);

    lo = xdr_dbuf_alloc_space(sizeof(*lo), req->encoding->dbuf);
    chimera_nfs_abort_if(lo == NULL, "Failed to allocate space");

    lo->lo_offset           = 0;
    lo->lo_length           = UINT64_MAX;
    lo->lo_iomode           = args->loga_iomode;
    lo->lo_content.loc_type = LAYOUT4_FLEX_FILES;

    rc = xdr_dbuf_opaque_copy(&lo->lo_content.loc_body, body, body_len, req->encoding->dbuf);
    chimera_nfs_abort_if(rc, "Failed to copy layout body");

    res->logr_resok4.logr_return_on_close = 0;
    res->logr_resok4.num_logr_layout      = 1;
    res->logr_resok4.logr_layout          = lo;

    if (ctx->mds_handle) {
        chimera_vfs_release(req->thread->vfs_thread, ctx->mds_handle);
        ctx->mds_handle = NULL;
    }

    res->logr_status = NFS4_OK;
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* ff_lg_emit */

static void
ff_lg_setattr_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct ff_layoutget_ctx *ctx = private_data;

    if (error_code != CHIMERA_VFS_OK) {
        ff_lg_fail(ctx, chimera_nfs4_errno_to_nfsstat4(error_code));
        return;
    }
    ff_lg_emit(ctx);
} /* ff_lg_setattr_cb */

/* Record the freshly created backing file on the MDS inode as its layout. */
static void
ff_lg_commit_blob(struct ff_layoutget_ctx *ctx)
{
    struct nfs_request *req = ctx->req;

    memset(&ctx->set_attr, 0, sizeof(ctx->set_attr));
    ctx->set_attr.va_set_mask = CHIMERA_VFS_ATTR_PNFS_LAYOUT;
    ctx->set_attr.va_pnfs_len = ctx->blob_len;
    memcpy(ctx->set_attr.va_pnfs, ctx->blob, ctx->blob_len);

    chimera_vfs_setattr(req->thread->vfs_thread, &req->cred, ctx->mds_handle,
                        &ctx->set_attr, 0, 0, ff_lg_setattr_cb, ctx);
} /* ff_lg_commit_blob */

/* The adopted backing file has been truncated; drop the handle and record the
 * layout.  A failure here would leave the new file holding a dead file's bytes,
 * so it fails the LAYOUTGET rather than granting a layout over them. */
static void
ff_lg_reset_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct ff_layoutget_ctx *ctx = private_data;

    chimera_vfs_release(ctx->req->thread->vfs_thread, ctx->backing_handle);
    ctx->backing_handle = NULL;

    if (error_code != CHIMERA_VFS_OK) {
        ff_lg_fail(ctx, chimera_nfs4_errno_to_nfsstat4(error_code));
        return;
    }

    ff_lg_commit_blob(ctx);
} /* ff_lg_reset_cb */

static void
ff_lg_create_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    struct chimera_vfs_attrs       *set_attr,
    struct chimera_vfs_attrs       *attr,
    struct chimera_vfs_attrs       *dir_pre_attr,
    struct chimera_vfs_attrs       *dir_post_attr,
    void                           *private_data)
{
    struct ff_layoutget_ctx *ctx = private_data;
    struct nfs_request      *req = ctx->req;

    if (ctx->ds_root_handle) {
        chimera_vfs_release(req->thread->vfs_thread, ctx->ds_root_handle);
        ctx->ds_root_handle = NULL;
    }

    if (error_code != CHIMERA_VFS_OK ||
        !(attr->va_set_mask & CHIMERA_VFS_ATTR_FH)) {
        ff_lg_fail(ctx, error_code != CHIMERA_VFS_OK
                   ? chimera_nfs4_errno_to_nfsstat4(error_code)
                   : NFS4ERR_LAYOUTTRYLATER);
        return;
    }

    ctx->blob_len = chimera_vfs_pnfs_blob_pack(ctx->blob, ctx->ds->deviceid,
                                               attr->va_fh, attr->va_fh_len);

    /* Adopting an existing backing file means the name was reused, and the
     * bytes behind it are a dead file's.  CHIMERA_VFS_OPEN_TRUNCATE above asks
     * for them to be dropped, but a data server reached through the `nfs` VFS
     * module never sees that flag -- the module does not implement it, so on the
     * remote-DS path it is a silent no-op and the new file would start life
     * holding the previous occupant's data.  Truncate explicitly whenever the
     * open did not create the file, exactly as the non-pNFS write redirect does
     * (chimera_vfs_pnfs_io_create_cb).  The handle stays open across it and is
     * released by ff_lg_reset_cb. */
    if (oh && !oh->r_created) {
        ctx->backing_handle = oh;

        memset(&ctx->set_attr, 0, sizeof(ctx->set_attr));
        ctx->set_attr.va_set_mask = CHIMERA_VFS_ATTR_SIZE;
        ctx->set_attr.va_size     = 0;

        chimera_vfs_setattr(req->thread->vfs_thread, &req->cred, oh,
                            &ctx->set_attr, 0, 0, ff_lg_reset_cb, ctx);
        return;
    }

    if (oh) {
        chimera_vfs_release(req->thread->vfs_thread, oh);
    }

    ff_lg_commit_blob(ctx);
} /* ff_lg_create_cb */

static void
ff_lg_dsroot_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct ff_layoutget_ctx *ctx = private_data;
    struct nfs_request      *req = ctx->req;

    if (error_code != CHIMERA_VFS_OK) {
        ff_lg_fail(ctx, chimera_nfs4_errno_to_nfsstat4(error_code));
        return;
    }

    ctx->ds_root_handle = handle;

    /* One backing file per MDS file, flat on the DS.  Shared with the non-pNFS
    * write redirect (vfs_pnfs_io.c), which must resolve the very same file. */
    chimera_vfs_pnfs_backing_name(ctx->backing_name, ctx->mds_handle->fh,
                                  ctx->fileid);

    /* TRUNCATE: the backing name ends in the MDS fileid, which is reused once
     * the original inode is gone, so without it a new file can inherit a dead
     * file's bytes.
     *
     * Backing files are internal data containers; real access control is the
     * client's OPEN against the MDS metadata file.  flex-files steers DS I/O
     * with synthetic, per-iomode principals (ffds_user "0" for RW, "1" for
     * READ), so the backing object must be reachable by both.  A dedicated DS
     * in data_server mode serves them statelessly (bypassing the permission
     * check), but a co-located DS (the MDS is also the data server, local
     * backing) enforces it -- with mode 0600/owner-root the synthetic READ
     * principal is denied and the client spins re-fetching the layout.  Create
     * them world-rw so both topologies work. */
    memset(&ctx->set_attr, 0, sizeof(ctx->set_attr));
    ctx->set_attr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    ctx->set_attr.va_mode     = S_IFREG | 0666;

    chimera_vfs_open_at(req->thread->vfs_thread, &req->cred, ctx->ds_root_handle,
                        ctx->backing_name, strlen(ctx->backing_name),
                        CHIMERA_VFS_OPEN_CREATE | CHIMERA_VFS_OPEN_TRUNCATE |
                        CHIMERA_VFS_OPEN_INFERRED,
                        &ctx->set_attr, CHIMERA_VFS_ATTR_FH, 0, 0,
                        ff_lg_create_cb, ctx);
} /* ff_lg_dsroot_cb */

/* A failed getattr on a file we hold open: some backends report a zero-link
 * inode as ESTALE or ENOENT, which for LAYOUTGET means the file has gone, not
 * STALE for a handle that was valid a moment ago.  NFS4ERR_LAYOUTUNAVAILABLE
 * (RFC 8881 15.1.10.4) sends the client to the metadata server. */
static inline nfsstat4
lg_getattr_status(enum chimera_vfs_error error_code)
{
    if (error_code == CHIMERA_VFS_ESTALE || error_code == CHIMERA_VFS_ENOENT) {
        return NFS4ERR_LAYOUTUNAVAILABLE;
    }
    return chimera_nfs4_errno_to_nfsstat4(error_code);
} /* lg_getattr_status */

static void
ff_lg_getattr_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct ff_layoutget_ctx *ctx = private_data;
    struct nfs_request      *req = ctx->req;

    if (error_code != CHIMERA_VFS_OK) {
        ff_lg_fail(ctx, lg_getattr_status(error_code));
        return;
    }

    if (attr->va_set_mask & CHIMERA_VFS_ATTR_PNFS_LAYOUT) {
        ctx->blob_len = attr->va_pnfs_len;
        memcpy(ctx->blob, attr->va_pnfs, attr->va_pnfs_len);
        ff_lg_emit(ctx);
        return;
    }

    /* No layout yet.  Granting one now is only safe while the file is still
     * empty: the backing file we would create starts empty, so any bytes
     * already on the metadata server would be stranded behind it and no reader
     * could see both halves.  A file that already holds data is therefore
     * permanently MDS-resident, and saying so plainly is the correct answer --
     * RFC 8881 18.43.3 lists NFS4ERR_LAYOUTUNAVAILABLE for exactly this, and
     * clients respond by doing their I/O through the metadata server.
     *
     * The VFS applies the same rule on the write path (chimera_vfs_pnfs_io
     * materializes only for an empty file), so the two agree on which files are
     * DS-resident and a file is never split between the two stores. */
    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_SIZE) && attr->va_size != 0) {
        ff_lg_fail(ctx, NFS4ERR_LAYOUTUNAVAILABLE);
        return;
    }

    /* No layout yet -> steer to a data server and create the backing file. */
    ctx->fileid = (attr->va_set_mask & CHIMERA_VFS_ATTR_INUM) ? attr->va_ino : 0;
    ctx->ds     = chimera_vfs_pnfs_steer(req->thread->shared->vfs);
    if (!ctx->ds) {
        ff_lg_fail(ctx, NFS4ERR_LAYOUTUNAVAILABLE);
        return;
    }

    chimera_vfs_open_fh(req->thread->vfs_thread, &req->cred,
                        ctx->ds->root_fh, ctx->ds->root_fh_len,
                        CHIMERA_VFS_OPEN_DIRECTORY | CHIMERA_VFS_OPEN_INFERRED,
                        ff_lg_dsroot_cb, ctx);
} /* ff_lg_getattr_cb */

/*
 * Backend-SOURCED path: the backend produced the layout itself; chimera only
 * encodes the returned protocol-neutral segments/devices.  Flex segments emit
 * one layout4 each; block segments collapse into one block layout4 carrying all
 * extents.  No DS orchestration, no opaque-blob round trip.
 */
static void
lg_sourced_cb(
    enum chimera_vfs_error                   error_code,
    uint32_t                                 layout_class,
    uint32_t                                 num_segments,
    const struct chimera_vfs_layout_segment *segments,
    uint32_t                                 num_devices,
    const struct chimera_vfs_layout_device  *devices,
    void                                    *private_data)
{
    struct ff_layoutget_ctx *ctx    = private_data;
    struct nfs_request      *req    = ctx->req;
    struct LAYOUTGET4args   *args   = &req->args_compound->argarray[req->index].oplayoutget;
    struct LAYOUTGET4res    *res    = &req->res_compound.resarray[req->index].oplayoutget;
    struct nfs_state_table  *table  = &req->thread->shared->nfs4_state_table;
    struct nfs_client       *client = req->session ? req->session->client_unified : NULL;
    struct nfs_layout_state *layout;
    nfsstat4                 status;
    uint32_t                 i, loc_type;
    uint32_t                 layouts_len = 0;

    if (error_code != CHIMERA_VFS_OK) {
        ff_lg_fail(ctx, chimera_nfs4_errno_to_nfsstat4(error_code));
        return;
    }
    if (!client || num_segments == 0) {
        ff_lg_fail(ctx, NFS4ERR_LAYOUTUNAVAILABLE);
        return;
    }

    switch (layout_class) {
        case CHIMERA_VFS_LAYOUT_CLASS_BLOCK:
            loc_type = LAYOUT4_BLOCK_VOLUME;
            break;
        case CHIMERA_VFS_LAYOUT_CLASS_SCSI:
            loc_type = LAYOUT4_SCSI;
            break;
        default:
            loc_type = LAYOUT4_FLEX_FILES;
            break;
    } /* switch */
    if (loc_type != args->loga_layout_type) {
        ff_lg_fail(ctx, NFS4ERR_UNKNOWN_LAYOUTTYPE);
        return;
    }

    /* Cache the device descriptors so GETDEVICEINFO (which has only a deviceid)
     * can answer for this sourcing backend. */
    for (i = 0; i < num_devices; i++) {
        nfs_pnfs_devcache_put(&req->thread->shared->nfs4_pnfs_devcache, &devices[i]);
    }

    if (loc_type == LAYOUT4_BLOCK_VOLUME || loc_type == LAYOUT4_SCSI) {
        uint8_t        *body = xdr_dbuf_alloc_space(1024, req->encoding->dbuf);
        struct layout4 *lo   = xdr_dbuf_alloc_space(sizeof(*lo), req->encoding->dbuf);
        uint32_t        body_len;
        int             rc;

        chimera_nfs_abort_if(body == NULL || lo == NULL, "Failed to allocate space");

        /* The SCSI extent (RFC 8154) is wire-identical to the block extent
        * (RFC 5663); only the layout type and device descriptor differ. */
        body_len = (loc_type == LAYOUT4_SCSI)
                   ? chimera_nfs4_encode_scsi_layout(body, segments, num_segments)
                   : chimera_nfs4_encode_block_layout(body, segments, num_segments);

        /* Cover exactly the contiguous span the extents describe (from the
         * requested offset to the end of the last segment); a block/SCSI client
         * rejects a layout whose lo_length doesn't match its extents. */
        uint64_t blk_end = segments[num_segments - 1].offset +
            segments[num_segments - 1].length;

        lo->lo_offset = args->loga_offset;
        lo->lo_length = blk_end > args->loga_offset ?
            blk_end - args->loga_offset : 0;
        lo->lo_iomode           = args->loga_iomode;
        lo->lo_content.loc_type = loc_type;
        rc                      = xdr_dbuf_opaque_copy(&lo->lo_content.loc_body, body,
                                                       body_len, req->encoding->dbuf);
        chimera_nfs_abort_if(rc, "Failed to copy layout body");

        layouts_len                      = lg_layout4_xdr_len(body_len);
        res->logr_resok4.num_logr_layout = 1;
        res->logr_resok4.logr_layout     = lo;
    } else {
        struct layout4 *los = xdr_dbuf_alloc_space(num_segments * sizeof(*los),
                                                   req->encoding->dbuf);

        chimera_nfs_abort_if(los == NULL, "Failed to allocate space");

        for (i = 0; i < num_segments; i++) {
            uint8_t *body = xdr_dbuf_alloc_space(256, req->encoding->dbuf);
            uint32_t body_len;
            int      rc;

            chimera_nfs_abort_if(body == NULL, "Failed to allocate space");
            body_len = chimera_nfs4_encode_ff_layout(body, segments[i].deviceid,
                                                     segments[i].ds_fh,
                                                     segments[i].ds_fh_len,
                                                     segments[i].iomode);
            los[i].lo_offset           = segments[i].offset;
            los[i].lo_length           = segments[i].length;
            los[i].lo_iomode           = segments[i].iomode;
            los[i].lo_content.loc_type = LAYOUT4_FLEX_FILES;
            rc                         = xdr_dbuf_opaque_copy(&los[i].lo_content.loc_body, body,
                                                              body_len, req->encoding->dbuf);
            chimera_nfs_abort_if(rc, "Failed to copy layout body");

            layouts_len += lg_layout4_xdr_len(body_len);
        }

        res->logr_resok4.num_logr_layout = num_segments;
        res->logr_resok4.logr_layout     = los;
    }

    /* Enforce loga_maxcount before taking any layout state, so a rejected
     * LAYOUTGET leaves nothing registered (see ff_lg_emit). */
    if (layouts_len > args->loga_maxcount) {
        ff_lg_fail(ctx, nfs4_layoutget_too_big_status(req, layouts_len));
        return;
    }

    if (chimera_nfs_pnfs_test_hooks.layoutget_before_register) {
        chimera_nfs_pnfs_test_hooks.layoutget_before_register(
            req->thread, req->fh, (uint16_t) req->fhlen,
            chimera_nfs_pnfs_test_hooks.arg);
    }

    /* See ff_lg_emit(): refused here when a recall started in the meantime. */
    layout = nfs_layout_state_find(client, req->fh, req->fhlen);
    if (layout) {
        /* See ff_lg_emit(): widen an existing READ layout to RW. */
        status = nfs_layout_state_bump(layout,
                                       &res->logr_resok4.logr_stateid);
        if (status == NFS4_OK && args->loga_iomode == LAYOUTIOMODE4_RW) {
            layout->iomode = LAYOUTIOMODE4_RW;
        }
    } else {
        lg_before_recallable(ctx);
        layout = lg_layout_create(ctx, client, table, &status);
    }

    if (status != NFS4_OK) {
        ff_lg_fail(ctx, status);
        return;
    }

    /* Remember the backend-sourced type: a block/SCSI holder must be recalled
     * as block/SCSI or the client finds no matching layout to return. */
    layout->layout_type = loc_type;

    /* Open the client's callback channel so a later conflicting op can recall
     * this layout; CB_LAYOUTRECALL rides the shared delegation channel. */
    nfs4_cb_ensure_probe(req->thread, client, req);

    res->logr_resok4.logr_return_on_close = 0;

    if (ctx->mds_handle) {
        chimera_vfs_release(req->thread->vfs_thread, ctx->mds_handle);
        ctx->mds_handle = NULL;
    }

    res->logr_status = NFS4_OK;
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* lg_sourced_cb */

static void
ff_lg_open_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct ff_layoutget_ctx *ctx  = private_data;
    struct nfs_request      *req  = ctx->req;
    struct LAYOUTGET4args   *args = &req->args_compound->argarray[req->index].oplayoutget;
    uint64_t                 caps;

    if (error_code != CHIMERA_VFS_OK) {
        ff_lg_fail(ctx, chimera_nfs4_errno_to_nfsstat4(error_code));
        return;
    }

    ctx->mds_handle = handle;
    caps            = handle->vfs_module->capabilities;

    if (caps & CHIMERA_VFS_CAP_LAYOUT_SOURCE) {
        /* Backend produces the layout.  Its class is fixed by its caps; the
         * client's requested type must match it. */
        uint32_t want_class, ok_type;

        if (caps & CHIMERA_VFS_CAP_LAYOUT_CLASS_SCSI) {
            want_class = CHIMERA_VFS_LAYOUT_CLASS_SCSI;
            ok_type    = LAYOUT4_SCSI;
        } else if (caps & CHIMERA_VFS_CAP_LAYOUT_CLASS_BLOCK) {
            want_class = CHIMERA_VFS_LAYOUT_CLASS_BLOCK;
            ok_type    = LAYOUT4_BLOCK_VOLUME;
        } else {
            want_class = CHIMERA_VFS_LAYOUT_CLASS_FLEX;
            ok_type    = LAYOUT4_FLEX_FILES;
        }

        if (args->loga_layout_type != ok_type) {
            ff_lg_fail(ctx, NFS4ERR_UNKNOWN_LAYOUTTYPE);
            return;
        }

        ctx->want_class = want_class;
        chimera_vfs_get_layout(req->thread->vfs_thread, &req->cred, ctx->mds_handle,
                               args->loga_offset, args->loga_length, args->loga_iomode,
                               ctx->want_class, CHIMERA_VFS_LAYOUT_MAX_SEGMENTS,
                               lg_sourced_cb, ctx);
        return;
    }

    if (caps & CHIMERA_VFS_CAP_LAYOUT) {
        /* Orchestrated path: chimera produces a flex-files layout only. */
        if (args->loga_layout_type != LAYOUT4_FLEX_FILES) {
            ff_lg_fail(ctx, NFS4ERR_UNKNOWN_LAYOUTTYPE);
            return;
        }
        chimera_vfs_getattr(req->thread->vfs_thread, &req->cred, handle,
                            CHIMERA_VFS_ATTR_PNFS_LAYOUT | CHIMERA_VFS_ATTR_INUM |
                            CHIMERA_VFS_ATTR_SIZE,
                            ff_lg_getattr_cb, ctx);
        return;
    }

    ff_lg_fail(ctx, NFS4ERR_LAYOUTUNAVAILABLE);
} /* ff_lg_open_cb */

void
chimera_nfs4_layoutget(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct LAYOUTGET4args   *args = &argop->oplayoutget;
    struct LAYOUTGET4res    *res  = &resop->oplayoutget;
    struct ff_layoutget_ctx *ctx;
    struct nfs_client       *client;

    req->handle = NULL;

    if (!chimera_vfs_pnfs_feature_enabled(thread->shared->vfs)) {
        res->logr_status = NFS4ERR_NOTSUPP;
        chimera_nfs4_compound_complete(req, res->logr_status);
        return;
    }

    /* Accept the two layout types chimera can encode; the actual type allowed
     * for this file depends on its backend (validated in ff_lg_open_cb once the
     * backend's capabilities are known). */
    if (args->loga_layout_type != LAYOUT4_FLEX_FILES &&
        args->loga_layout_type != LAYOUT4_BLOCK_VOLUME &&
        args->loga_layout_type != LAYOUT4_SCSI) {
        res->logr_status = NFS4ERR_UNKNOWN_LAYOUTTYPE;
        chimera_nfs4_compound_complete(req, res->logr_status);
        return;
    }

    /* LAYOUTIOMODE4_ANY is legal only for LAYOUTRETURN and CB_LAYOUTRECALL
     * (RFC 8881 §3.3.20), and the returned lo_iomode MUST be READ or RW
     * (§18.43.3).  Reject anything else here rather than echo an illegal
     * iomode back -- it would also mis-derive the per-iomode ff_layout
     * principal, handing a write layout the read principal. */
    if (args->loga_iomode != LAYOUTIOMODE4_READ &&
        args->loga_iomode != LAYOUTIOMODE4_RW) {
        res->logr_status = NFS4ERR_BADIOMODE;
        chimera_nfs4_compound_complete(req, res->logr_status);
        return;
    }

    if (req->fhlen == 0) {
        res->logr_status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_compound_complete(req, res->logr_status);
        return;
    }

    /* RFC 8881 §18.43.3: once the client holds a layout on this file,
     * loga_stateid MUST be that layout's stateid, so one naming no layout this
     * client holds is NFS4ERR_BAD_STATEID, as is a seqid the server never
     * issued.  A zero seqid means "the current stateid" (§8.2.2).  Only a
     * layout-typed stateid is judged here: before the first layout is granted
     * the client legitimately presents an open, lock, or delegation stateid,
     * about which the layout state has nothing to say -- and the all-ones
     * READ-bypass stateid decodes as the layout type without being one.
     *
     * A *lagging* seqid is accepted, unlike LAYOUTRETURN below.  The server
     * advances the seqid on every LAYOUTGET (§12.5.3), so a client with more
     * than one LAYOUTGET in flight cannot know the current value -- it can only
     * echo the last one it was given, and the second of two pipelined
     * LAYOUTGETs therefore arrives carrying a seqid the server has already
     * superseded.  Rejecting that breaks a legitimate client, which is what
     * pynfs FFLOOS (st_flex.testFlexLayoutOldSeqid) checks.  A stale seqid is
     * still a value this server issued for this layout, so honoring it forges
     * nothing; NFS4ERR_OLD_STATEID is merely listed as permitted for the op
     * (§18.43.4), not required for this case.  LAYOUTRETURN is a single ordered
     * operation with no such ambiguity and keeps the strict check. */
    client = req->session ? req->session->client_unified : NULL;

    if (client && !nfs4_stateid_is_special(&args->loga_stateid)) {
        struct nfs4_stateid_view view;

        nfs4_stateid_decode(&view, &args->loga_stateid);

        if (view.type == NFS4_STATEID_TYPE_LAYOUT) {
            struct nfs_layout_state *layout =
                nfs_layout_state_find(client, req->fh, req->fhlen);
            uint32_t                 in_seqid = args->loga_stateid.seqid;

            if (!layout) {
                res->logr_status = NFS4ERR_BAD_STATEID;
            } else if (in_seqid > layout->seqid) {
                res->logr_status = NFS4ERR_BAD_STATEID;
            } else {
                res->logr_status = NFS4_OK;
            }

            if (res->logr_status != NFS4_OK) {
                chimera_nfs4_compound_complete(req, res->logr_status);
                return;
            }
        }
    }

    /* RFC 8881 §18.43.3 / §12.5.5.2: a LAYOUTGET that overlaps a recall in
     * progress MUST be rejected with NFS4ERR_RECALLCONFLICT.  The recall
     * snapshots the holders it will call back at recall_prepare time, so a
     * layout granted after that point would never be recalled: the client
     * would keep writing through a range the deferred operation (e.g. a
     * SETATTR truncate) is about to change, and that operation would stall
     * until the new layout's lease lapsed.  The client retries once the
     * recall completes. */
    if (nfs_layout_table_recall_active(&thread->shared->nfs4_layout_table,
                                       req->fh, (uint16_t) req->fhlen)) {
        res->logr_status = NFS4ERR_RECALLCONFLICT;
        chimera_nfs4_compound_complete(req, res->logr_status);
        return;
    }

    ctx = xdr_dbuf_alloc_space(sizeof(*ctx), req->encoding->dbuf);
    chimera_nfs_abort_if(ctx == NULL, "Failed to allocate space");
    memset(ctx, 0, sizeof(*ctx));
    ctx->req = req;

    /* Open the current FH, then drive the GETATTR/create/SETATTR chain. */
    chimera_vfs_open_fh(thread->vfs_thread, &req->cred, req->fh, req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED, ff_lg_open_cb, ctx);
} /* chimera_nfs4_layoutget */

void
chimera_nfs4_layoutreturn(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct LAYOUTRETURN4args *args = &argop->oplayoutreturn;
    struct LAYOUTRETURN4res  *res  = &resop->oplayoutreturn;
    struct nfs_client        *client;

    if (!chimera_vfs_pnfs_feature_enabled(thread->shared->vfs)) {
        res->lorr_status = NFS4ERR_NOTSUPP;
        chimera_nfs4_compound_complete(req, res->lorr_status);
        return;
    }

    if (args->lora_layout_type != LAYOUT4_FLEX_FILES &&
        args->lora_layout_type != LAYOUT4_BLOCK_VOLUME &&
        args->lora_layout_type != LAYOUT4_SCSI) {
        res->lorr_status = NFS4ERR_UNKNOWN_LAYOUTTYPE;
        chimera_nfs4_compound_complete(req, res->lorr_status);
        return;
    }

    client = req->session ? req->session->client_unified : NULL;

    /* RFC 8881 §18.44.3: a LAYOUTRETURN4_ALL makes the client believe every
     * layout it held is gone, so the server has to forget them all.  Keeping
     * them registered left the server-wide recall barrier standing for files
     * the client had already given up, and a later conflicting op then parked
     * behind a CB_LAYOUTRECALL to a client that was usually on its way out
     * (RETURN ALL is what an unmount sends) until the recall deadline or the
     * lease expired.  FSID stays a no-op: the fsid is a backend attribute the
     * layout record does not carry, so selecting by it needs a getattr per
     * record that this synchronous path cannot make. */
    if (client &&
        args->lora_layoutreturn.lr_returntype == LAYOUTRETURN4_ALL) {
        nfs_layout_state_destroy_all(client,
                                     &thread->shared->nfs4_state_table,
                                     thread->vfs_thread);
    }

    /* v1 tracks a single whole-file layout per file, so a FILE return drops
     * the record entirely. */
    if (client &&
        args->lora_layoutreturn.lr_returntype == LAYOUTRETURN4_FILE) {
        struct nfs_layout_state *layout =
            nfs_layout_state_find(client, req->fh, req->fhlen);

        if (layout) {
            uint32_t in_seqid =
                args->lora_layoutreturn.lr_layout.lrf_stateid.seqid;

            /* RFC 8881 §18.44.3: for LAYOUTRETURN4_FILE the layout stateid's
             * seqid MUST NOT be zero -- unlike the anonymous/current special
             * stateids used elsewhere, a zero seqid here is rejected with
             * NFS4ERR_BAD_STATEID rather than treated as a wildcard. */
            if (in_seqid == 0) {
                res->lorr_status = NFS4ERR_BAD_STATEID;
                chimera_nfs4_compound_complete(req, res->lorr_status);
                return;
            }

            /* RFC 8881 §12.5.3: the layout stateid carried by LAYOUTRETURN must
             * match the server's current seqid for this layout.  A stale seqid
             * is OLD_STATEID, a future one BAD_STATEID.  (LAYOUTGET applies the
             * same rule, except that it also accepts a zero seqid.) */
            if (in_seqid < layout->seqid) {
                res->lorr_status = NFS4ERR_OLD_STATEID;
                chimera_nfs4_compound_complete(req, res->lorr_status);
                return;
            }
            if (in_seqid > layout->seqid) {
                res->lorr_status = NFS4ERR_BAD_STATEID;
                chimera_nfs4_compound_complete(req, res->lorr_status);
                return;
            }

            /* Destroying the layout deregisters it from the server-wide table;
             * if it was the last holder of this file, that resumes any
             * operation deferred while its recall was outstanding (stage two). */
            nfs_layout_state_destroy(layout,
                                     &thread->shared->nfs4_state_table,
                                     thread->vfs_thread);
        }
    }

    /* The whole layout is gone, so no layout stateid is returned
     * (RFC 8881 §18.44.3). */
    res->lorr_stateid.lrs_present = 0;
    res->lorr_status              = NFS4_OK;
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_layoutreturn */

void
chimera_nfs4_getdevicelist(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct GETDEVICELIST4res *res = &resop->opgetdevicelist;

    (void) thread;
    (void) argop;

    /* GETDEVICELIST is deprecated (RFC 8434); clients discover devices via
     * the deviceid returned in LAYOUTGET + GETDEVICEINFO. */
    res->gdlr_status = NFS4ERR_NOTSUPP;
    chimera_nfs4_compound_complete(req, res->gdlr_status);
} /* chimera_nfs4_getdevicelist */

void
chimera_nfs4_layoutstats(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct LAYOUTSTATS4res *res = &resop->oplayoutstats;

    (void) argop;

    /* LAYOUTSTATS (RFC 7862 §15.x, used by flex-files RFC 8435 §6) lets the
     * client report per-layout I/O statistics to the MDS.  Chimera does not yet
     * consume them, so accept and acknowledge.  ffl_stats_collect_hint in the
     * layout we hand out is 0, but clients may report regardless. */
    if (!chimera_vfs_pnfs_feature_enabled(thread->shared->vfs)) {
        res->lsr_status = NFS4ERR_NOTSUPP;
    } else {
        res->lsr_status = NFS4_OK;
    }
    chimera_nfs4_compound_complete(req, res->lsr_status);
} /* chimera_nfs4_layoutstats */

void
chimera_nfs4_layouterror(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct LAYOUTERROR4res *res = &resop->oplayouterror;

    (void) argop;

    /* LAYOUTERROR (RFC 7862 §15.x, used by flex-files RFC 8435 §6) lets the
     * client report a data-server I/O error to the MDS so it can, e.g., pick a
     * different mirror.  Chimera hands out a single-mirror layout and does not
     * yet act on the report, so accept and acknowledge rather than returning
     * NFS4ERR_NOTSUPP (which makes the client re-report). */
    if (!chimera_vfs_pnfs_feature_enabled(thread->shared->vfs)) {
        res->ler_status = NFS4ERR_NOTSUPP;
    } else {
        res->ler_status = NFS4_OK;
    }
    chimera_nfs4_compound_complete(req, res->ler_status);
} /* chimera_nfs4_layouterror */

static void
chimera_nfs4_layoutcommit_setattr_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct nfs_request      *req = private_data;
    struct LAYOUTCOMMIT4res *res = &req->res_compound.resarray[req->index].oplayoutcommit;

    (void) pre_attr;
    (void) set_attr;

    chimera_nfs_info("LAYOUTCOMMIT req=%p setattr complete err=%d -> reply",
                     req, error_code);

    if (req->handle) {
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle = NULL;
    }

    if (error_code != CHIMERA_VFS_OK) {
        res->locr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->locr_status);
        return;
    }

    res->locr_resok4.locr_newsize.ns_sizechanged = 1;
    res->locr_resok4.locr_newsize.ns_size        =
        (post_attr && (post_attr->va_set_mask & CHIMERA_VFS_ATTR_SIZE))
        ? post_attr->va_size : 0;

    res->locr_status = NFS4_OK;
    chimera_nfs4_compound_complete(req, NFS4_OK);
} /* chimera_nfs4_layoutcommit_setattr_complete */

/*
 * The client's reported high-water byte is in hand and the file is open: apply
 * it iff it extends the file.  loca_last_write_offset says how far the client
 * wrote THROUGH THE LAYOUT (RFC 8881 18.42.3); it is not a truncate request, so
 * a smaller value than the MDS already knows about -- a client that only
 * rewrote the front of a file, or raced a concurrent extension -- must leave
 * the size alone, and ns_sizechanged reports that honestly.
 */
static void
chimera_nfs4_layoutcommit_getattr_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct nfs_request       *req  = private_data;
    struct LAYOUTCOMMIT4args *args = &req->args_compound->argarray[req->index].oplayoutcommit;
    struct LAYOUTCOMMIT4res  *res  = &req->res_compound.resarray[req->index].oplayoutcommit;
    struct chimera_vfs_attrs *set_attr;
    uint64_t                  cur, want;

    if (error_code != CHIMERA_VFS_OK) {
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle      = NULL;
        res->locr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->locr_status);
        return;
    }

    cur  = (attr->va_set_mask & CHIMERA_VFS_ATTR_SIZE) ? attr->va_size : 0;
    want = args->loca_last_write_offset.no_offset + 1;

    if (want <= cur && !args->loca_time_modify.nt_timechanged) {
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle                                  = NULL;
        res->locr_resok4.locr_newsize.ns_sizechanged = 0;
        res->locr_status                             = NFS4_OK;
        chimera_nfs4_compound_complete(req, NFS4_OK);
        return;
    }

    /* Compound-lifetime storage so it outlives this async setattr. */
    set_attr = xdr_dbuf_alloc_space(sizeof(*set_attr), req->encoding->dbuf);
    chimera_nfs_abort_if(set_attr == NULL, "Failed to allocate space");

    set_attr->va_req_mask = 0;
    set_attr->va_set_mask = 0;

    if (want > cur) {
        set_attr->va_set_mask |= CHIMERA_VFS_ATTR_SIZE;
        set_attr->va_size      = want;
    }

    if (args->loca_time_modify.nt_timechanged) {
        set_attr->va_set_mask     |= CHIMERA_VFS_ATTR_MTIME;
        set_attr->va_mtime.tv_sec  = args->loca_time_modify.nt_time.seconds;
        set_attr->va_mtime.tv_nsec = args->loca_time_modify.nt_time.nseconds;
    }

    chimera_nfs_info("LAYOUTCOMMIT req=%p size %llu -> %llu mtime_chg=%d",
                     req, (unsigned long long) cur, (unsigned long long) want,
                     args->loca_time_modify.nt_timechanged);
    /* The layout already authorized the data write; only publish its metadata. */
    chimera_vfs_setattr_after_write(req->thread->vfs_thread, &req->cred, req->handle,
                                    set_attr, 0, CHIMERA_VFS_ATTR_SIZE,
                                    chimera_nfs4_layoutcommit_setattr_complete, req);
} /* chimera_nfs4_layoutcommit_getattr_complete */

static void
chimera_nfs4_layoutcommit_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    void                           *private_data)
{
    struct nfs_request       *req  = private_data;
    struct LAYOUTCOMMIT4args *args = &req->args_compound->argarray[req->index].oplayoutcommit;
    struct LAYOUTCOMMIT4res  *res  = &req->res_compound.resarray[req->index].oplayoutcommit;

    if (error_code != CHIMERA_VFS_OK) {
        res->locr_status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_compound_complete(req, res->locr_status);
        return;
    }

    req->handle = handle;

    /* No new high-water byte reported: nothing to sync to the MDS. */
    if (!args->loca_last_write_offset.no_newoffset) {
        chimera_nfs_info("LAYOUTCOMMIT req=%p open ok, no new offset (no MDS size sync) -> reply",
                         req);
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle                                  = NULL;
        res->locr_resok4.locr_newsize.ns_sizechanged = 0;
        res->locr_status                             = NFS4_OK;
        chimera_nfs4_compound_complete(req, NFS4_OK);
        return;
    }

    /* Read the size the MDS holds before deciding: the commit extends the file,
     * it never shrinks it. */
    chimera_vfs_getattr(req->thread->vfs_thread, &req->cred, req->handle,
                        CHIMERA_VFS_ATTR_SIZE,
                        chimera_nfs4_layoutcommit_getattr_complete, req);
} /* chimera_nfs4_layoutcommit_open_callback */

void
chimera_nfs4_layoutcommit(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct LAYOUTCOMMIT4args *args = &argop->oplayoutcommit;
    struct LAYOUTCOMMIT4res  *res  = &resop->oplayoutcommit;
    struct nfs_client        *client;
    struct nfs_layout_state  *layout;

    req->handle = NULL;

    if (!chimera_vfs_pnfs_feature_enabled(thread->shared->vfs)) {
        res->locr_status = NFS4ERR_NOTSUPP;
        chimera_nfs4_compound_complete(req, res->locr_status);
        return;
    }

    if (req->fhlen == 0) {
        res->locr_status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_compound_complete(req, res->locr_status);
        return;
    }

    /* LAYOUTCOMMIT commits writes the client made THROUGH a layout it holds
     * (RFC 8881 18.42.3), and the size it reports is trusted on that basis.
     * Without that layout there is nothing to commit and no reason to trust
     * the size: a stateid naming a layout this client no longer holds for this
     * file is NFS4ERR_BAD_STATEID, and a layout held only for reading is
     * NFS4ERR_BADLAYOUT.  (Before this check any client could set any file's
     * size with a LAYOUTCOMMIT, including shrinking it.) */
    client = req->session ? req->session->client_unified : NULL;
    layout = client ? nfs_layout_state_find(client, req->fh, req->fhlen) : NULL;

    if (!layout) {
        res->locr_status = NFS4ERR_BAD_STATEID;
        chimera_nfs4_compound_complete(req, res->locr_status);
        return;
    }

    /* RFC 8881 8.2.2: a zero seqid in an argument stateid means "the current
     * one".  A non-zero one has to match, exactly as for LAYOUTRETURN. */
    if (args->loca_stateid.seqid != 0) {
        if (args->loca_stateid.seqid < layout->seqid) {
            res->locr_status = NFS4ERR_OLD_STATEID;
            chimera_nfs4_compound_complete(req, res->locr_status);
            return;
        }
        if (args->loca_stateid.seqid > layout->seqid) {
            res->locr_status = NFS4ERR_BAD_STATEID;
            chimera_nfs4_compound_complete(req, res->locr_status);
            return;
        }
    }

    if (layout->iomode != LAYOUTIOMODE4_RW) {
        res->locr_status = NFS4ERR_BADLAYOUT;
        chimera_nfs4_compound_complete(req, res->locr_status);
        return;
    }

    /* Open the MDS file to apply the client-reported size/mtime.  Data lives
     * on the DS; with COMMIT_THRU_MDS the client reports the new high-water
     * mark here so MDS metadata catches up. */
    chimera_nfs_info("LAYOUTCOMMIT enter req=%p fhlen=%u -> opening MDS file",
                     req, req->fhlen);
    chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                        req->fh, req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED,
                        chimera_nfs4_layoutcommit_open_callback, req);
} /* chimera_nfs4_layoutcommit */
