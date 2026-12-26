// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

#include "common/thread.h"
#include <xxhash.h>

#include "nfs4_procs.h"
#include "nfs4_status.h"
#include "nfs4_attr.h"
#include "nfs4_lease.h"
#include "nfs4_state.h"
#include "nfs4_session.h"
#include "nfs4_callback.h"
#include "nfs4_cb.h"
#include "nfs4_named_attr.h"
#include "server/server.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/vfs_claim.h"
#include "vfs/sdk/vfs_access.h"
#include "vfs/sdk/vfs_acl.h"
#include "vfs/vfs_idmap.h"

/*
 * The claim owner of an NFSv4 open owner: the client and a hash of the owner
 * string.
 */
static void
chimera_nfs4_open_claim_owner(
    const struct nfs_open_owner *oo,
    struct chimera_claim_owner  *owner)
{
    memset(owner, 0, sizeof(*owner));
    owner->proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner->client_key = oo->client->client_id;
    owner->owner_lo   = XXH3_64bits(oo->owner, oo->owner_len);
    owner->owner_hi   = 0;
} /* chimera_nfs4_open_claim_owner */

/*
 * A write OPEN stales every read cache on the file, the way a WRITE does, so
 * it recalls a read delegation held by another client.  The opener's own is
 * recalled only where the backend holds a record for it.
 * An OPEN that asks only for read access fires nothing.
 */
SYMBOL_EXPORT void
chimera_nfs4_open_fire_write_trigger(
    struct chimera_vfs_state             *vfs_state,
    const struct chimera_vfs_open_handle *handle,
    const struct chimera_claim_owner     *owner,
    uint8_t                               granted)
{
    struct chimera_claim_actor actor;

    if (!(granted & CHIMERA_CLAIM_W)) {
        return;
    }

    memset(&actor, 0, sizeof(actor));
    actor.owner     = *owner;
    actor.op_handle = 0;
    chimera_vfs_claim_invalidate(vfs_state, handle->fh, handle->fh_len,
                                 handle->fh_hash, CHIMERA_TRIGGER_WRITE,
                                 &actor, 0);
} /* chimera_nfs4_open_fire_write_trigger */

/*
 * Whether an OPEN that finds an open state already holding `held` access adds
 * write access to it.  Only that fires the trigger on the coalesced path.
 */
SYMBOL_EXPORT bool
chimera_nfs4_open_adds_write(
    uint32_t held_share_access,
    uint32_t share_access)
{
    return (share_access & OPEN4_SHARE_ACCESS_WRITE) &&
           !(held_share_access & OPEN4_SHARE_ACCESS_WRITE);
} /* chimera_nfs4_open_adds_write */

static uint8_t
chimera_nfs4_open_claim_access(uint32_t share_access)
{
    uint8_t bits = 0;

    if (share_access & OPEN4_SHARE_ACCESS_READ) {
        bits |= CHIMERA_CLAIM_R;
    }
    if (share_access & OPEN4_SHARE_ACCESS_WRITE) {
        bits |= CHIMERA_CLAIM_W;
    }
    return bits;
} /* chimera_nfs4_open_claim_access */

static uint8_t
chimera_nfs4_open_claim_deny(uint32_t share_deny)
{
    uint8_t bits = 0;

    if (share_deny & OPEN4_SHARE_DENY_READ) {
        bits |= CHIMERA_CLAIM_R;
    }
    if (share_deny & OPEN4_SHARE_DENY_WRITE) {
        bits |= CHIMERA_CLAIM_W;
    }
    return bits;
} /* chimera_nfs4_open_claim_deny */

static void
chimera_nfs4_open_share_retry(
    void *private_data);

/* Merge a coalesced OPEN into an existing state and return true when the
 * caller still owns `handle` (false when the state kept it as the primary or
 * superseded handle). */
static bool
chimera_nfs4_open_coalesce_apply(
    struct nfs_open_state          *state,
    const struct OPEN4args         *args,
    struct chimera_vfs_open_handle *handle,
    struct nfs_state_table         *table,
    struct stateid4                *out_stateid)
{
    nfs_open_state_coalesce(state, args->share_access, args->share_deny,
                            table, out_stateid);
    /* Keep the write-capable handle as the primary handle.  A separate
     * read-only handle must survive when the primary is write-only: the
     * union of two OPEN grants does not turn an O_WRONLY host fd into
     * O_RDWR.  Retain both until state cleanup, also protecting in-flight
     * I/O that borrowed the old handle before this upgrade. */
    if (state->handle && !state->handle_superseded &&
        state->handle->access_mode != CHIMERA_VFS_ACCESS_MODE_RW &&
        handle && handle->access_mode != state->handle->access_mode) {
        if (handle->access_mode == CHIMERA_VFS_ACCESS_MODE_RO) {
            state->handle_superseded = handle;
        } else {
            state->handle_superseded = state->handle;
            state->handle            = handle;
        }
        return false;
    }
    return true;
} /* chimera_nfs4_open_coalesce_apply */

/* RFC 7530 §9.1.11 / §16.18.5: a reclaim-type OPEN confirms its owner without
 * OPEN_CONFIRM, and any remaining unconfirmed 4.0 owner asks for it. */
static void
chimera_nfs4_open_confirm_owner(
    struct nfs_request     *req,
    const struct OPEN4args *args,
    struct nfs_open_owner  *owner,
    uint32_t               *rflags)
{
    if (req->minorversion == 0 && args->claim.claim == CLAIM_PREVIOUS) {
        evpl_mutex_lock(&owner->lock);
        owner->confirmed = true;
        evpl_mutex_unlock(&owner->lock);
    }
    if (req->minorversion == 0 && !owner->confirmed) {
        *rflags |= OPEN4_RESULT_CONFIRM;
    }
} /* chimera_nfs4_open_confirm_owner */

/*
 * Acquire a cross-protocol SHARE reservation in the claim core for a freshly
 * created open_state.  Upstream's nfs_client_check_share_conflict already
 * enforces share-mode conflicts *among NFSv4 owners of the same client*;
 * this adds the NLM/SMB dimension so an NFSv4 OPEN that denies read/write
 * collides with an SMB open holding that access (and vice versa).
 *
 * Returns NFS4_OK on success (claim stored on the state, released at
 * open_state_cleanup), NFS4ERR_SHARE_DENIED on cross-protocol conflict.
 */
static nfsstat4
chimera_nfs4_open_acquire_share(
    struct nfs_request    *req,
    struct nfs_open_state *state)
{
    struct OPEN4args               *args      = &req->args_compound->argarray[req->index].opopen;
    struct chimera_vfs_state       *vfs_state = req->thread->vfs->vfs_state;
    struct chimera_vfs_open_handle *handle    = state->handle;
    struct chimera_vfs_file_state  *file_state;
    struct chimera_claim_owner      owner;
    enum chimera_vfs_claim_result   result;
    uint8_t                         granted = 0;
    uint8_t                         denied  = 0;

    /* share_access MUST request at least one of READ or WRITE (RFC 7530
     * §16.16.5 / §9.9); a value with neither base mode is invalid. */
    if ((args->share_access &
         (OPEN4_SHARE_ACCESS_READ | OPEN4_SHARE_ACCESS_WRITE)) == 0) {
        return NFS4ERR_INVAL;
    }

    if (args->share_access & OPEN4_SHARE_ACCESS_READ) {
        granted |= CHIMERA_CLAIM_R;
    }
    if (args->share_access & OPEN4_SHARE_ACCESS_WRITE) {
        granted |= CHIMERA_CLAIM_W;
    }
    if (args->share_deny & OPEN4_SHARE_DENY_READ) {
        denied |= CHIMERA_CLAIM_R;
    }
    if (args->share_deny & OPEN4_SHARE_DENY_WRITE) {
        denied |= CHIMERA_CLAIM_W;
    }

    if (granted == 0 && denied == 0) {
        return NFS4_OK;
    }

    file_state = chimera_vfs_state_get(vfs_state,
                                       handle->fh, handle->fh_len,
                                       handle->fh_hash, true);
    if (!file_state) {
        return NFS4ERR_SERVERFAULT;
    }

    chimera_nfs4_open_claim_owner(state->owner, &owner);

    chimera_vfs_claim_init_nfs4_open(&state->share_claim, granted, denied,
                                     &owner);
    /* The share record is owned by the client's claim session; a claim
     * without a session is not projected.  A CLAIM_PREVIOUS reclaim asks the
     * backend to take back the kept share record through the share reclaim
     * call, and the token is asked for only once that is answered: the backend
     * may give a kept write delegation of this client back for a token request
     * that comes in between. */
    state->share_claim.record_session_id = state->owner->client->claim_session_id;
    state->share_claim.reclaim_first     = args->claim.claim == CLAIM_PREVIOUS;
    /* Courteous server: report this share reservation dead once the owning
     * client's lease lapses, so a conflicting open reclaims it; reclaim flags
     * the client for sweep teardown. */
    state->share_claim.is_alive_cb = nfs_client_lease_alive;
    state->share_claim.revoked_cb  = nfs_client_lease_revoked_cb;
    state->share_claim.cb_private  = state->owner->client;

    result = chimera_vfs_claim_try_acquire(vfs_state, file_state,
                                           &state->share_claim, NULL);
    if (result == CHIMERA_CLAIM_BREAKING) {
        /* The conflict is a breakable holder -- an NFSv4 delegation being
         * recalled (try_acquire already kicked the break).  Tell the client to
         * retry; by the next attempt the delegation's DELEGRETURN should have
         * released the claim and the SHARE will be granted (RFC 7530 §10.2
         * recommends NFS4ERR_DELAY while a recall is outstanding). */
        chimera_vfs_state_put(vfs_state, file_state);
        return NFS4ERR_DELAY;
    }
    if (result != CHIMERA_CLAIM_GRANTED) {
        chimera_vfs_state_put(vfs_state, file_state);
        return args->claim.claim == CLAIM_PREVIOUS
            ? NFS4ERR_RECLAIM_CONFLICT : NFS4ERR_SHARE_DENIED;
    }

    state->share_file_state = file_state;
    state->share_claim_held = true;
    chimera_nfs4_open_fire_write_trigger(vfs_state, handle, &owner, granted);
    return NFS4_OK;
} /* chimera_nfs4_open_acquire_share */

/*
 * Report a declined delegation.  RFC 8881 §18.16: a server that supports the
 * OPEN4_SHARE_ACCESS_WANT_* flags (chimera advertises WANT_ANY_DELEG and
 * WANT_NO_DELEG in supported_attrs' open_arguments) MUST answer an OPEN that
 * carried one of them with OPEN_DELEGATE_NONE_EXT and a reason, so the client
 * can tell contention from resource exhaustion.  A 4.0 client, or a 4.1 client
 * that expressed no preference, keeps the bare OPEN_DELEGATE_NONE.
 *
 * Always returns false, so decline sites can `return
 * chimera_nfs4_open_deleg_none(...)` in place of a bare `return false`.
 */
static bool
chimera_nfs4_open_deleg_none(
    struct nfs_request *req,
    struct OPEN4res    *res,
    uint32_t            why)
{
    struct OPEN4args *args = &req->args_compound->argarray[req->index].opopen;
    uint32_t          want = args->share_access & OPEN4_SHARE_ACCESS_WANT_DELEG_MASK;

    res->resok4.delegation.delegation_type = OPEN_DELEGATE_NONE;

    if (req->minorversion < 1 || want == OPEN4_SHARE_ACCESS_WANT_NO_PREFERENCE) {
        return false;
    }

    /* A want that only asked to cancel an outstanding registration is not a
     * failure to delegate; report it as such. */
    if (want == OPEN4_SHARE_ACCESS_WANT_CANCEL) {
        why = WND4_CANCELLED;
    }

    res->resok4.delegation.delegation_type    = OPEN_DELEGATE_NONE_EXT;
    res->resok4.delegation.od_whynone.ond_why = why;

    /* The union arm is selected by ond_why; chimera never registers a want, so
     * it promises neither a push nor a signal. */
    if (why == WND4_CONTENTION) {
        res->resok4.delegation.od_whynone.ond_server_will_push_deleg = 0;
    } else if (why == WND4_RESOURCE) {
        res->resok4.delegation.od_whynone.ond_server_will_signal_avail = 0;
    }

    return false;
} /* chimera_nfs4_open_deleg_none */

static void
chimera_nfs4_open_complete(
    struct nfs_request *req,
    nfsstat4            status);

static void
chimera_nfs4_open_claim_fh_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *attr,
    void                           *private_data);

SYMBOL_EXPORT enum chimera_nfs4_confirm
chimera_nfs4_deleg_confirm(
    struct chimera_vfs_thread     *vfs_thread,
    struct chimera_vfs_state      *vfs_state,
    struct chimera_vfs_file_state *file_state,
    struct nfs_delegation         *deleg,
    chimera_vfs_claim_record_cb_t  cb,
    void                          *private_data)
{
    switch (chimera_vfs_claim_cache_mode(vfs_thread, file_state)) {
        case CHIMERA_VFS_CACHE_RECORD:
            chimera_vfs_claim_record_acquire(vfs_thread, vfs_state, file_state,
                                             &deleg->claim, cb, private_data);
            return CHIMERA_NFS4_CONFIRM_PENDING;
        case CHIMERA_VFS_CACHE_NONE:
            return CHIMERA_NFS4_CONFIRM_REFUSED;
        default:
            return CHIMERA_NFS4_CONFIRM_DONE;
    } /* switch */
} /* chimera_nfs4_deleg_confirm */

/* Put the granted delegation into the OPEN reply. */
static void
chimera_nfs4_open_deleg_fill(
    struct nfs_request    *req,
    struct OPEN4res       *res,
    uint8_t                deleg_type,
    const struct stateid4 *deleg_stateid,
    bool                   recall)
{
    struct nfsace4          *perms;
    struct chimera_principal who;
    char                    *who_str;
    int                      who_len;

    res->resok4.delegation.delegation_type = deleg_type;

    if (deleg_type == OPEN_DELEGATE_WRITE) {
        res->resok4.delegation.write.stateid = *deleg_stateid;
        res->resok4.delegation.write.recall  = recall;
        /* No space guarantee enforced -- advertise "no limit". */
        res->resok4.delegation.write.space_limit.limitby  = NFS_LIMIT_SIZE;
        res->resok4.delegation.write.space_limit.filesize = UINT64_MAX;
        perms                                             = &res->resok4.delegation.write.permissions;
    } else {
        res->resok4.delegation.read.stateid = *deleg_stateid;
        res->resok4.delegation.read.recall  = recall;
        perms                               = &res->resok4.delegation.read.permissions;
    }

    /* RFC 7530 §16.16: the permissions ACE names the users that may open the
     * delegated file without an ACCESS call.  It therefore has to name the
     * principal this delegation was handed to and carry the rights the
     * delegation actually conveys: an EVERYONE@ ACE invites the client to skip
     * the server's per-user check for every other local user, and READ_DATA on
     * a write delegation sends the holder back for an ACCESS round trip to
     * write -- the very round trip the field exists to eliminate.  The who
     * string is rendered like FATTR4_OWNER (numeric form, no domain) and lives
     * in the reply's dbuf so it outlives this frame. */
    who     = chimera_idmap_uid_principal(req->cred.uid);
    who_str = xdr_dbuf_alloc_space(CHIMERA_IDMAP_WHO_MAX,
                                   req->encoding->dbuf);
    chimera_nfs_abort_if(who_str == NULL, "Failed to allocate space");
    who_len = chimera_idmap_principal_to_who(&who, NULL, who_str,
                                             CHIMERA_IDMAP_WHO_MAX);

    perms->type        = ACE4_ACCESS_ALLOWED_ACE_TYPE;
    perms->flag        = 0;
    perms->access_mask = ACE4_GENERIC_READ;

    if (deleg_type == OPEN_DELEGATE_WRITE) {
        /* The data/attribute rights a write delegation conveys; not WRITE_ACL
         * or WRITE_OWNER, which it does not. */
        perms->access_mask |= ACE4_WRITE_DATA | ACE4_APPEND_DATA |
            ACE4_WRITE_ATTRIBUTES;
    }

    perms->who.len  = who_len > 0 ? who_len : 0;
    perms->who.data = who_str;
} /* chimera_nfs4_open_deleg_fill */

/* Runs on the OPEN's own thread, posted by chimera_nfs4_open_record_done. */
static void
chimera_nfs4_open_record_resume(void *private_data)
{
    struct nfs_delegation            *deleg   = private_data;
    struct nfs_request               *req     = deleg->open_req;
    struct chimera_server_nfs_thread *thread  = req->thread;
    struct nfs_state_table           *table   = &thread->shared->nfs4_state_table;
    struct OPEN4res                  *res     = &req->res_compound.resarray[req->index].opopen;
    uint8_t                           raw     = deleg->open_outcome;
    uint8_t                           outcome = chimera_nfs4_deleg_settle(deleg, raw);

    deleg->open_req = NULL;

    if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED) {
        chimera_nfs4_open_deleg_fill(req, res, deleg->type, &deleg->open_stateid, false);

        /* The delegation stays pending, and the OPEN keeps its reference,
         * until the reply is queued: the OPEN may still truncate the file, and
         * a break in that time must not recall a stateid the client has not
         * seen.  chimera_nfs4_open_finish ends the phase. */
        req->open_deleg = deleg;
    } else {
        /* Releases the claim, and the record with it, on the last reference.
         * A no-op when a client expiry destroyed the delegation already. */
        nfs_delegation_destroy(deleg, table, thread->vfs_thread);
        (void) chimera_nfs4_open_deleg_none(
            req, res,
            outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING ? WND4_RESOURCE
                                                         : WND4_CONTENTION);

        /* The reference the OPEN took before asking; may free the delegation. */
        nfs_state_table_release(table, deleg, NFS4_SLOT_TYPE_DELEG, thread->vfs_thread);
    }

    chimera_nfs4_open_complete(req, NFS4_OK);
} /* chimera_nfs4_open_record_resume */

/* The backend's answer: any thread.  Hand it to the OPEN's thread. */
static void
chimera_nfs4_open_record_done(
    uint8_t outcome,
    void   *private_data)
{
    struct nfs_delegation *deleg = private_data;

    deleg->open_outcome           = outcome;
    deleg->open_call.fn           = chimera_nfs4_open_record_resume;
    deleg->open_call.private_data = deleg;
    chimera_vfs_thread_call_post(deleg->open_req->thread->vfs_thread, &deleg->open_call);
} /* chimera_nfs4_open_record_done */

static void
chimera_nfs4_open_reclaim_proceed(
    struct nfs_request *req);

/* The OPEN of a reclaimed delegation ends here without opening the file.  The
 * destroy releases the claim and, if it holds one, the record. */
static void
chimera_nfs4_open_reclaim_delay(
    struct nfs_request    *req,
    struct nfs_delegation *deleg)
{
    struct nfs_state_table *table = &req->thread->shared->nfs4_state_table;
    struct OPEN4res        *res   = &req->res_compound.resarray[req->index].opopen;

    req->open_deleg   = NULL;
    req->open_reclaim = false;
    nfs_delegation_destroy(deleg, table, req->thread->vfs_thread);

    /* The reference the OPEN took before asking; may free the delegation. */
    nfs_state_table_release(table, deleg, NFS4_SLOT_TYPE_DELEG, req->thread->vfs_thread);
    chimera_vfs_release(req->thread->vfs_thread, req->handle);
    res->status = NFS4ERR_DELAY;
    chimera_nfs4_open_complete(req, NFS4ERR_DELAY);
} /* chimera_nfs4_open_reclaim_delay */

static void
chimera_nfs4_open_reclaim_covered(
    enum chimera_vfs_error result,
    void                  *private_data)
{
    struct nfs_delegation *deleg = private_data;
    struct nfs_request    *req   = deleg->open_req;

    deleg->open_req = NULL;

    /* Covered: live.  Not covered, for any reason: the record was released and
     * the delegation goes back with the recall flag.  Never a delay here. */
    req->open_reclaim_recall =
        chimera_nfs4_deleg_reclaim_covered(req->thread->vfs_thread, deleg,
                                           result) != CHIMERA_NFS4_RECLAIM_LIVE;
    chimera_nfs4_open_reclaim_proceed(req);
} /* chimera_nfs4_open_reclaim_covered */

/* Runs on the OPEN's own thread, posted by chimera_nfs4_open_reclaim_done. */
static void
chimera_nfs4_open_reclaim_resume(void *private_data)
{
    struct nfs_delegation *deleg = private_data;
    struct nfs_request    *req   = deleg->open_req;

    switch (chimera_nfs4_deleg_reclaim_settle(deleg, deleg->open_outcome)) {
        case CHIMERA_NFS4_RECLAIM_LIVE:
            /* The token is asked for now; the reply waits for it to cover. */
            chimera_vfs_cover_wait_for_claim(
                req->thread->vfs_thread, deleg->file_state,
                (uint8_t) (deleg->claim.used & (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W)),
                CHIMERA_VFS_COVER_BOUND_MS,
                chimera_nfs4_open_reclaim_covered, deleg);
            return;
        case CHIMERA_NFS4_RECLAIM_RECALL:
            deleg->open_req          = NULL;
            req->open_reclaim_recall = true;
            chimera_nfs4_open_reclaim_proceed(req);
            return;
        default:
            deleg->open_req = NULL;
            chimera_nfs4_open_reclaim_delay(req, deleg);
            return;
    } /* switch */
} /* chimera_nfs4_open_reclaim_resume */

/* The backend's answer: any thread.  Hand it to the OPEN's thread. */
static void
chimera_nfs4_open_reclaim_done(
    uint8_t outcome,
    void   *private_data)
{
    struct nfs_delegation *deleg = private_data;

    deleg->open_outcome           = outcome;
    deleg->open_call.fn           = chimera_nfs4_open_reclaim_resume;
    deleg->open_call.private_data = deleg;
    chimera_vfs_thread_call_post(deleg->open_req->thread->vfs_thread, &deleg->open_call);
} /* chimera_nfs4_open_reclaim_done */

/* The delegation of a CLAIM_PREVIOUS is reclaimed before the file is opened,
 * so a delay leaves no open state behind.  Returns true when the OPEN is
 * parked or ended; false when there is nothing to reclaim and the caller opens
 * the file as before. */
SYMBOL_EXPORT bool
chimera_nfs4_open_reclaim_begin(
    struct nfs_request *req,
    unsigned int        flags)
{
    struct chimera_server_nfs_thread *thread = req->thread;
    struct OPEN4args                 *args   = &req->args_compound->argarray[req->index].opopen;
    struct nfs_client                *client = req->session ? req->session->client_unified : NULL;
    struct chimera_vfs_state         *vstate = thread->vfs->vfs_state;
    struct chimera_vfs_file_state    *file_state;
    struct chimera_claim_owner        owner;
    struct nfs_delegation            *deleg, *d;
    struct stateid4                   stateid;
    uint64_t                          fh_hash;
    uint8_t                           type   = (uint8_t) args->claim.delegate_type;
    bool                              exists = false;

    if (!client || (type != OPEN_DELEGATE_READ && type != OPEN_DELEGATE_WRITE) ||
        !chimera_server_config_get_nfs4_delegations(thread->shared->config)) {
        return false;
    }

    fh_hash    = XXH3_64bits(req->fh, req->fhlen) & INT64_MAX;
    file_state = chimera_vfs_state_get(vstate, req->fh, req->fhlen, fh_hash, true);
    if (!file_state) {
        return false;
    }
    if (chimera_vfs_claim_cache_mode(thread->vfs_thread, file_state) !=
        CHIMERA_VFS_CACHE_RECORD) {
        chimera_vfs_state_put(vstate, file_state);
        return false;
    }

    evpl_mutex_lock(&client->lock);
    LL_FOREACH2(client->delegations, d, next_in_client)
    {
        if (d->fh_len == req->fhlen && memcmp(d->fh, req->fh, req->fhlen) == 0) {
            exists = true;
            break;
        }
    }
    evpl_mutex_unlock(&client->lock);
    if (exists) {
        chimera_vfs_state_put(vstate, file_state);
        return false;
    }

    /* The reclaimed delegation can be recalled as soon as the reply is out, so
     * the callback path is set up now.  A 4.0 client's path is otherwise
     * opened by the first OPEN that wants a delegation; a recall that finds no
     * path revokes the delegation, and the client is never asked to return
     * it.  The reclaim does not wait for the path. */
    (void) nfs4_cb_ensure_probe(thread, client, req);

    deleg = nfs_delegation_create(client, req->acceptor_principal, type, req->fh, req->fhlen, fh_hash,
                                  req->export_id,
                                  &thread->shared->nfs4_state_table, &stateid);

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = client->client_id;
    owner.owner_lo   = fh_hash;
    chimera_vfs_claim_init_delegation(&deleg->claim, type == OPEN_DELEGATE_WRITE, &owner);
    chimera_nfs4_deleg_claim_wire(deleg, thread->shared, client);
    deleg->claim.reclaim_first = 1;
    deleg->file_state          = file_state;
    atomic_store_explicit(&deleg->open_phase, NFS4_DELEG_OPEN_PENDING,
                          memory_order_release);

    if (chimera_vfs_claim_try_acquire(vstate, file_state, &deleg->claim, NULL) !=
        CHIMERA_CLAIM_GRANTED) {
        /* Another claim holds the file: local contention answers delay and
         * the client retries inside grace.  Nothing is held at the backend.
         * Undo what the ordinary grant undoes on the same failure. */
        chimera_vfs_state_put(vstate, file_state);
        deleg->file_state = NULL;
        nfs_delegation_destroy(deleg, &thread->shared->nfs4_state_table, thread->vfs_thread);
        chimera_vfs_release(thread->vfs_thread, req->handle);
        req->res_compound.resarray[req->index].opopen.status = NFS4ERR_DELAY;
        chimera_nfs4_open_complete(req, NFS4ERR_DELAY);
        return true;
    }
    deleg->lease_held = true;

    /* The OPEN keeps the delegation alive while the backend decides. */
    atomic_fetch_add_explicit(&deleg->refcount, 1, memory_order_acq_rel);
    deleg->open_req          = req;
    deleg->open_stateid      = stateid;
    req->open_deleg          = deleg;
    req->open_reclaim        = true;
    req->open_reclaim_flags  = flags;
    req->open_reclaim_recall = false;

    chimera_nfs4_deleg_reclaim(thread->vfs_thread, vstate, file_state, deleg,
                               chimera_nfs4_open_reclaim_done, deleg);
    return true;
} /* chimera_nfs4_open_reclaim_begin */

static void
chimera_nfs4_open_reclaim_proceed(struct nfs_request *req)
{
    chimera_vfs_open(req->thread->vfs_thread, &req->cred,
                     req->fh, req->fhlen, "", 0, req->open_reclaim_flags, NULL, 0,
                     chimera_nfs4_open_claim_fh_complete, req);
} /* chimera_nfs4_open_reclaim_proceed */


/*
 * Decide whether to grant an OPEN delegation and, if so, mint it and populate
 * the OPEN response.  A read open is offered an OPEN_DELEGATE_READ; an open
 * that requests write access is offered an OPEN_DELEGATE_WRITE.  A delegation
 * is granted only when:
 *   - the server.protocols.nfs.versions.4.delegations config knob is on,
 *   - this is a normal open (CLAIM_NULL / CLAIM_FH, not a reclaim),
 *   - the client's callback path has been validated (CB_NULL probe UP), and
 *   - no conflicting access is present on the file (a write delegation also
 *     requires no other reader/writer; conflicts are surfaced by the CACHING
 *     lease conflict matrix).
 * Otherwise the response carries a decline built by
 * chimera_nfs4_open_deleg_none().  Must be called on the
 * client's connection thread (it may kick a CB_NULL probe).
 *
 * Returns true when the OPEN's response has been parked: on the cb_path's
 * probe-waiters list (a CB_NULL probe is in flight for this client and a
 * concurrent earlier OPEN already triggered it), or until the backend has
 * confirmed the delegation's record.  In that case the caller
 * MUST NOT call chimera_nfs4_open_complete -- the probe completion will
 * resume the OPEN via chimera_nfs4_open_resume_after_probe, and the record
 * answer via chimera_nfs4_open_record_resume.  Returns false
 * for the normal path (granted or not), where the caller continues with
 * chimera_nfs4_open_complete.
 */
static bool
chimera_nfs4_open_grant_delegation(
    struct nfs_request             *req,
    struct OPEN4res                *res,
    const struct chimera_vfs_attrs *file_attr)
{
    struct chimera_server_nfs_thread *thread    = req->thread;
    struct OPEN4args                 *args      = &req->args_compound->argarray[req->index].opopen;
    struct nfs_client                *client    = req->session ? req->session->client_unified : NULL;
    struct chimera_vfs_state         *vfs_state = thread->vfs->vfs_state;
    struct nfs_delegation            *deleg;
    struct nfs_delegation            *d;
    struct chimera_vfs_file_state    *file_state;
    struct chimera_claim_owner        owner;
    enum chimera_vfs_claim_result     result;
    struct stateid4                   deleg_stateid;
    uint64_t                          fh_hash;
    bool                              exists = false;
    uint8_t                           deleg_type;
    uint32_t                          want;

    res->resok4.delegation.delegation_type = OPEN_DELEGATE_NONE;

    if (req->open_reclaim && req->open_deleg) {
        /* A reclaimed delegation was settled before the file was opened.
         * chimera_nfs4_open_finish ends its pending phase. */
        chimera_nfs4_open_deleg_fill(req, res, req->open_deleg->type,
                                     &req->open_deleg->open_stateid,
                                     req->open_reclaim_recall);
        return false;
    }

    if (req->open_cover_no_deleg) {
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }
    if (!chimera_server_config_get_nfs4_delegations(thread->shared->config)) {
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }
    if (!client) {
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }
    if (args->claim.claim != CLAIM_NULL && args->claim.claim != CLAIM_FH) {
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }

    /* RFC 8881 §18.16: honor an explicit "no delegation wanted" request.  The
     * WANT_ values are a field in share_access, not independent bits, so they
     * have to be compared under the mask; WANT_CANCEL also means "no
     * delegation" (and reports WND4_CANCELLED instead). */
    want = args->share_access & OPEN4_SHARE_ACCESS_WANT_DELEG_MASK;
    if (want == OPEN4_SHARE_ACCESS_WANT_NO_DELEG ||
        want == OPEN4_SHARE_ACCESS_WANT_CANCEL) {
        return chimera_nfs4_open_deleg_none(req, res, WND4_NOT_WANTED);
    }

    /* The reply is being cached and has room for the OPEN without a delegation
     * but not for one: answer with the reason, the OPEN still succeeds.  After
     * the check above so that a client that did not want one hears that. */
    if (req->reply_room >= 0 && req->reply_room < NFS4_OPEN_DELEG_EXTRA_BYTES) {
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }

    /* No new delegation during grace: a client that has not reclaimed yet may
     * still hold opens or locks on this file that a delegation would
     * contradict.  The OPEN gate refuses every non-reclaim OPEN in grace, so
     * this catches the one that passed it just before an import opened the
     * window. */
    if (nfs_recovery_in_grace(&thread->shared->nfs4_recovery)) {
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }

    /* A write open earns a write delegation; otherwise a pure-read open earns
     * a read delegation. */
    if (args->share_access & OPEN4_SHARE_ACCESS_WRITE) {
        deleg_type = OPEN_DELEGATE_WRITE;
    } else if (args->share_access & OPEN4_SHARE_ACCESS_READ) {
        deleg_type = OPEN_DELEGATE_READ;
    } else {
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }

    /* Tri-state probe gate.  PATH_UP grants below; NO_PATH is the historical
     * "no delegation this time" path (either DOWN, or this very OPEN just
     * kicked the probe); DEFER parks the OPEN on the cb_path until the in-
     * flight CB_NULL probe completes (handled by nfs4_cb_null_complete via
     * chimera_nfs4_open_resume_after_probe).  Deferring is what lets a
     * second OPEN that lands during the probe still receive a delegation,
     * without changing the kicking OPEN's behavior -- so pynfs DELEG22's
     * second OPEN gets the delegation it expects, while DELEG15d's plain
     * c.create_file (which kicks the probe) continues to receive none. */
    switch (nfs4_cb_grant_probe(thread, client, req)) {
        case NFS4_CB_GRANT_PATH_UP:
            break;
        case NFS4_CB_GRANT_NO_PATH:
            return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
        case NFS4_CB_GRANT_DEFER:
            nfs4_cb_probe_park(client, req);
            return true;
    } /* switch */

    /* RFC 7530 §9.1.11: "The server must not bestow a delegation for any open
     * that would require confirmation", and §16.18.5: "Servers MUST NOT
     * require confirmation on OPENs that grant delegations."  The two
     * decisions are made in different places -- install_state has already
     * committed OPEN4_RESULT_CONFIRM into the reply for a 4.0 OPEN on an
     * unconfirmed open_owner -- so read that decision back and decline rather
     * than hand out a delegation stateid on open state that is still subject
     * to cancellation if OPEN_CONFIRM never arrives.  The client gets one on
     * its next OPEN.  Deliberately after the probe gate above so the first
     * OPEN of a new owner still kicks the CB_NULL probe, leaving the path
     * validated by the time that next OPEN arrives. */
    if (res->resok4.rflags & OPEN4_RESULT_CONFIRM) {
        return false;
    }

    /* fh_hash must match the open-cache / SHARE-lease hashing so the
     * delegation and conflicting opens land on the same file_state. */
    fh_hash = XXH3_64bits(req->fh, req->fhlen) & INT64_MAX;

    evpl_mutex_lock(&client->lock);
    LL_FOREACH2(client->delegations, d, next_in_client)
    {
        if (d->fh_len == req->fhlen &&
            memcmp(d->fh, req->fh, req->fhlen) == 0) {
            exists = true;
            break;
        }
    }
    evpl_mutex_unlock(&client->lock);
    if (exists) {
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }

    deleg = nfs_delegation_create(client, req->acceptor_principal, deleg_type,
                                  req->fh, req->fhlen, fh_hash,
                                  req->export_id,
                                  &thread->shared->nfs4_state_table,
                                  &deleg_stateid);
    if (!deleg) {
        /* The client was torn down while this OPEN was running. */
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = client->client_id;
    owner.owner_lo   = fh_hash;
    owner.owner_hi   = 0;

    chimera_vfs_claim_init_delegation(&deleg->claim,
                                      deleg_type == OPEN_DELEGATE_WRITE,
                                      &owner);
    chimera_nfs4_deleg_claim_wire(deleg, thread->shared, client);

    file_state = chimera_vfs_state_get(vfs_state, req->fh, req->fhlen,
                                       fh_hash, true);
    if (!file_state) {
        nfs_delegation_destroy(deleg, &thread->shared->nfs4_state_table,
                               thread->vfs_thread);
        return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
    }
    deleg->file_state = file_state;

    /* A record-confirmed delegation is pending from the moment its claim is
     * linked: a break in that time must not recall an unsent stateid. */
    if (chimera_vfs_claim_cache_mode(thread->vfs_thread, file_state) ==
        CHIMERA_VFS_CACHE_RECORD) {
        atomic_store_explicit(&deleg->open_phase, NFS4_DELEG_OPEN_PENDING,
                              memory_order_release);
    }

    result = chimera_vfs_claim_try_acquire(vfs_state, file_state,
                                           &deleg->claim, NULL);
    if (result != CHIMERA_CLAIM_GRANTED) {
        /* Contention (another open / claim): just decline to delegate. */
        chimera_vfs_state_put(vfs_state, file_state);
        deleg->file_state = NULL;
        nfs_delegation_destroy(deleg, &thread->shared->nfs4_state_table,
                               thread->vfs_thread);
        return chimera_nfs4_open_deleg_none(req, res, WND4_CONTENTION);
    }
    deleg->lease_held = true;

    /* RFC 7530/8881 §10.4.3: cache the file's change attribute at grant (sc).
     * Only meaningful for a write delegation (the holder can modify locally);
     * captured when the OPEN path supplied the change-derivation attrs.  If they
     * are absent (e.g. CLAIM_FH, or a probe-deferred resume), combine_valid
     * stays false and the first peer CB_GETATTR captures sc lazily. */
    if (deleg_type == OPEN_DELEGATE_WRITE && file_attr &&
        (file_attr->va_set_mask &
         (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME))) {
        uint64_t sc = chimera_nfs4_change_from_attrs(file_attr);
        evpl_mutex_lock(&deleg->combine_lock);
        deleg->combine_sc    = sc;
        deleg->combine_last  = sc;
        deleg->combine_valid = true;
        evpl_mutex_unlock(&deleg->combine_lock);
    }

    /* The OPEN keeps the delegation alive while the backend decides: a client
     * expiry in that time destroys it, but the claim the record request points
     * at is freed only with the last reference. */
    atomic_fetch_add_explicit(&deleg->refcount, 1, memory_order_acq_rel);
    deleg->open_req     = req;
    deleg->open_stateid = deleg_stateid;

    switch (chimera_nfs4_deleg_confirm(thread->vfs_thread, vfs_state, file_state,
                                       deleg, chimera_nfs4_open_record_done, deleg)) {
        case CHIMERA_NFS4_CONFIRM_PENDING:
            /* chimera_nfs4_open_record_resume completes the OPEN. */
            return true;
        case CHIMERA_NFS4_CONFIRM_REFUSED:
            deleg->open_req = NULL;
            nfs_delegation_destroy(deleg, &thread->shared->nfs4_state_table,
                                   thread->vfs_thread);
            nfs_state_table_release(&thread->shared->nfs4_state_table, deleg,
                                    NFS4_SLOT_TYPE_DELEG, thread->vfs_thread);
            return chimera_nfs4_open_deleg_none(req, res, WND4_RESOURCE);
        case CHIMERA_NFS4_CONFIRM_DONE:
            break;
    } /* switch */

    deleg->open_req = NULL;
    nfs_state_table_release(&thread->shared->nfs4_state_table, deleg,
                            NFS4_SLOT_TYPE_DELEG, thread->vfs_thread);
    chimera_nfs4_open_deleg_fill(req, res, deleg_type, &deleg_stateid, false);
    return false;
} /* chimera_nfs4_open_grant_delegation */

/*
 * Enforce the object's ACL against the access an OPEN asks for.  A create that
 * actually made the file grants the creator the requested access regardless of
 * the mode it was created with (POSIX/RFC: the access check is bypassed for the
 * creating open), so it is skipped when file_created.  `attr` NULL skips it.
 */
static nfsstat4
chimera_nfs4_open_check_access(
    struct nfs_request             *req,
    const struct chimera_vfs_attrs *attr,
    bool                            file_created)
{
    struct OPEN4args *args     = &req->args_compound->argarray[req->index].opopen;
    uint32_t          required = 0;

    if (!attr || file_created) {
        return NFS4_OK;
    }

    if (args->share_access & OPEN4_SHARE_ACCESS_READ) {
        required |= CHIMERA_ACE_READ_DATA;
    }
    if (args->share_access & OPEN4_SHARE_ACCESS_WRITE) {
        required |= CHIMERA_ACE_WRITE_DATA;
    }

    if (required && !chimera_vfs_access_allowed(attr, &req->cred, required)) {
        return NFS4ERR_ACCESS;
    }
    return NFS4_OK;
} /* chimera_nfs4_open_check_access */

/*
 * Install a freshly-opened VFS handle into the unified state model, returning
 * the stateid to send back to the client.  Handles same-owner re-OPEN
 * coalescing per RFC 7530 §9.1.2: if an open_state already exists for
 * (open_owner, fh), share bits are merged and stateid.seqid is bumped; the
 * caller's incoming handle ref is released and the existing handle is reused.
 *
 * On entry, `handle` must be a +1 reference returned by chimera_vfs_open_at
 * or chimera_vfs_open_fh.  On create, ownership transfers to the new
 * open_state; on coalesce, the function calls chimera_vfs_release on it.
 */
enum nfs4_install_result {
    NFS4_INSTALL_OK,
    NFS4_INSTALL_ERROR,
    NFS4_INSTALL_PENDING,
};

static void
chimera_nfs4_open_complete(
    struct nfs_request *req,
    nfsstat4            status);

static void
chimera_nfs4_open_share_done(
    uint8_t outcome,
    void   *private_data);

static nfsstat4
chimera_nfs4_open_install_commit(
    struct nfs_request *req,
    uint8_t             outcome);

static void
chimera_nfs4_open_finish_installed(
    struct nfs_request *req,
    uint32_t            install_rflags);

/* The share record has answered asynchronously: finish the OPEN on the
 * request's own thread. */
static void
chimera_nfs4_open_share_resume(void *private_data)
{
    struct nfs_request *req = private_data;
    struct OPEN4res    *res = &req->res_compound.resarray[req->index].opopen;
    nfsstat4            status;

    status = chimera_nfs4_open_install_commit(req, req->open_share_outcome);
    if (status != NFS4_OK) {
        res->status = status;
        if (req->handle) {
            chimera_vfs_release(req->thread->vfs_thread, req->handle);
            req->handle = NULL;
        }
        chimera_nfs4_open_complete(req, status);
        return;
    }
    chimera_nfs4_open_finish_installed(req, req->open_install_rflags);
} /* chimera_nfs4_open_share_resume */

static void
chimera_nfs4_open_share_done(
    uint8_t outcome,
    void   *private_data)
{
    struct nfs_request *req = private_data;

    req->open_share_outcome = outcome;
    req->open_share_called  = true;
    if (req->open_share_inline) {
        return;
    }
    chimera_nfs4_open_share_resume(req);
} /* chimera_nfs4_open_share_done */

/* Finish (or roll back) an OPEN whose share record has just answered.  The
 * install_state pending path calls this from the resume; a synchronously
 * answered request calls it inline from install_state and takes the caller's
 * normal tail. */
static nfsstat4
chimera_nfs4_open_install_commit(
    struct nfs_request *req,
    uint8_t             outcome)
{
    struct OPEN4args               *args       = &req->args_compound->argarray[req->index].opopen;
    struct OPEN4res                *res        = &req->res_compound.resarray[req->index].opopen;
    struct nfs_open_owner          *owner      = req->open_install_owner;
    struct nfs_open_state          *state      = req->open_install_state;
    struct nfs_state_table         *table      = &req->thread->shared->nfs4_state_table;
    struct chimera_vfs_thread      *vfs_thread = req->thread->vfs_thread;
    struct chimera_vfs_open_handle *handle     = req->open_install_handle;
    bool                            coalesce   = req->open_install_coalesce;
    struct nfs_request             *waiters;
    bool                            destroyed;

    req->open_install_owner    = NULL;
    req->open_install_state    = NULL;
    req->open_install_handle   = NULL;
    req->open_install_coalesce = false;

    /* The request pins the state across the asynchronous share record (the
     * find_state reference for a coalesce, nfs_open_state_get for a fresh
     * state), so a lease sweep can mark it destroyed and unlink it without
     * freeing it out from under the share completion.  Never install into a
     * state that was torn down while the record was in flight. */
    if (state &&
        atomic_load_explicit(&state->destroyed, memory_order_acquire) != 0) {
        nfs4_open_share_settled(state, outcome);
        if (coalesce && handle) {
            chimera_vfs_release(vfs_thread, handle);
        }
        nfs_state_table_release(table, state, NFS4_SLOT_TYPE_OPEN, vfs_thread);
        if (owner) {
            nfs_open_owner_put(owner);
        }
        return NFS4ERR_EXPIRED;
    }

    if (outcome != CHIMERA_VFS_CLAIM_OUTCOME_GRANTED) {
        nfsstat4 fail;

        if (state) {
            nfs4_open_share_settled(state, outcome);
        }
        if (coalesce) {
            /* The existing open state and its claim masks are untouched;
             * release the incoming handle and the find_state reference. */
            if (handle) {
                chimera_vfs_release(vfs_thread, handle);
            }
            nfs_state_table_release(table, state, NFS4_SLOT_TYPE_OPEN,
                                    vfs_thread);
        } else if (state) {
            /* Drop the lifetime reference and then the request's pin; the
             * cleanup runs on the last release. */
            nfs_open_state_destroy(state, table, vfs_thread);
            nfs_state_table_release(table, state, NFS4_SLOT_TYPE_OPEN,
                                    vfs_thread);
        }
        if (owner) {
            nfs_open_owner_put(owner);
        }
        if (outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING) {
            fail = NFS4ERR_DELAY;
        } else if (args->claim.claim == CLAIM_PREVIOUS) {
            /* RFC 7530 §13.1.9.4: a reclaim refused because another client
             * holds conflicting state is NFS4ERR_RECLAIM_CONFLICT. */
            fail = NFS4ERR_RECLAIM_CONFLICT;
        } else {
            fail = NFS4ERR_SHARE_DENIED;
        }
        return fail;
    }

    if (coalesce && !state) {
        /* A coalesced OPEN install must always carry the existing open
         * state; treat a missing state as expired rather than dereferencing
         * it. */
        if (handle) {
            chimera_vfs_release(vfs_thread, handle);
        }
        if (owner) {
            nfs_open_owner_put(owner);
        }
        return NFS4ERR_EXPIRED;
    }

    if (coalesce) {
        bool    conflict = false;
        uint8_t old_access = 0, old_deny = 0;

        /* The backend granted the widened masks (the claim core has applied
         * them to the claim); merge into the existing open state now.  Repeat
         * the same-owner conflict check under the owner lock that serialises
         * mask changes; if an unexpected concurrent change made it fail, put
         * the backend record back to the state's masks. */
        evpl_mutex_lock(&state->owner->lock);
        destroyed = atomic_load_explicit(&state->destroyed,
                                         memory_order_acquire) != 0;
        if (!destroyed) {
            if ((state->share_access & args->share_deny) ||
                (args->share_access & state->share_deny)) {
                conflict = true;
            } else if (!chimera_nfs4_open_coalesce_apply(state, args, handle,
                                                         table, &res->resok4.stateid)) {
                handle = NULL;
            }
            old_access = chimera_nfs4_open_claim_access(state->share_access);
            old_deny   = chimera_nfs4_open_claim_deny(state->share_deny);
        }
        waiters = nfs4_open_share_take_waiters(state);
        evpl_mutex_unlock(&state->owner->lock);
        nfs4_open_share_wake(waiters, outcome);
        if (destroyed) {
            if (handle) {
                chimera_vfs_release(vfs_thread, handle);
            }
            nfs_state_table_release(table, state, NFS4_SLOT_TYPE_OPEN,
                                    vfs_thread);
            if (owner) {
                nfs_open_owner_put(owner);
            }
            return NFS4ERR_EXPIRED;
        }
        if (conflict) {
            if (state->share_claim_held) {
                chimera_vfs_claim_shrink(state->share_file_state,
                                         &state->share_claim,
                                         old_access, old_deny);
            }
            if (handle) {
                chimera_vfs_release(vfs_thread, handle);
            }
            nfs_state_table_release(table, state, NFS4_SLOT_TYPE_OPEN,
                                    vfs_thread);
            if (owner) {
                nfs_open_owner_put(owner);
            }
            return NFS4ERR_SHARE_DENIED;
        }
        if (handle) {
            chimera_vfs_release(vfs_thread, handle);
        }
        /* Only after the share update is granted may the token keep the
         * union of the coalesced opens' access bits. */
        if (req->open_cover_token && state->share_claim_held) {
            chimera_vfs_claim_token_widen(state->share_file_state,
                                          &state->share_claim,
                                          chimera_nfs4_open_cover_need(args->share_access));
        }
    } else if (state) {
        evpl_mutex_lock(&state->owner->lock);
        destroyed = atomic_load_explicit(&state->destroyed,
                                         memory_order_acquire) != 0;
        waiters = nfs4_open_share_take_waiters(state);
        evpl_mutex_unlock(&state->owner->lock);
        nfs4_open_share_wake(waiters, outcome);
        if (destroyed) {
            nfs_state_table_release(table, state, NFS4_SLOT_TYPE_OPEN,
                                    vfs_thread);
            if (owner) {
                nfs_open_owner_put(owner);
            }
            return NFS4ERR_EXPIRED;
        }
    }

    chimera_nfs4_open_confirm_owner(req, args, owner, &req->open_install_rflags);

    /* Drop the request's state reference: the find_state reference for a
     * coalesce or the pin on the fresh state. */
    if (state) {
        nfs_state_table_release(table, state, NFS4_SLOT_TYPE_OPEN, vfs_thread);
    }
    nfs_open_owner_put(owner);
    return NFS4_OK;
} /* chimera_nfs4_open_install_commit */

/* The common tail of every OPEN from install_state on: the state is installed
 * and its share record confirmed. */
static void
chimera_nfs4_open_finish_installed(
    struct nfs_request *req,
    uint32_t            install_rflags)
{
    struct OPEN4res         *res = &req->res_compound.resarray[req->index].opopen;
    struct chimera_vfs_attrs change_attr;
    bool                     have_change = false;

    res->status        = NFS4_OK;
    res->resok4.rflags = install_rflags | OPEN4_RESULT_LOCKTYPE_POSIX;

    if (req->open_install_tail == NFS4_OPEN_TAIL_STREAM) {
        res->resok4.delegation.delegation_type = OPEN_DELEGATE_NONE;
        chimera_nfs4_open_complete(req, NFS4_OK);
        return;
    }

    /* Release the parent handle before grant_delegation so the cb-probe
    * defer path (which returns without completing the OPEN) does not leak
    * it -- the resume callback only knows how to call open_complete. */
    if (req->handle) {
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle = NULL;
    }
    if (req->open_install_tail == NFS4_OPEN_TAIL_FINISH &&
        req->open_install_change_valid) {
        memset(&change_attr, 0, sizeof(change_attr));
        change_attr.va_set_mask = CHIMERA_VFS_ATTR_CHANGE;
        change_attr.va_change   = req->open_install_change;
        have_change             = true;
    }
    if (chimera_nfs4_open_grant_delegation(req, res,
                                           have_change ? &change_attr : NULL)) {
        return; /* parked; resume from nfs4_cb_null_complete */
    }
    chimera_nfs4_open_complete(req, NFS4_OK);
} /* chimera_nfs4_open_finish_installed */

/*
 * Install a freshly-opened VFS handle into the unified state model, returning
 * the stateid to send back to the client.  Handles same-owner re-OPEN
 * coalescing per RFC 7530 §9.1.2: if an open_state already exists for
 * (open_owner, fh), share bits are merged and stateid.seqid is bumped; the
 * caller's incoming handle ref is released and the existing handle is reused.
 *
 * On entry, `handle` must be a +1 reference returned by chimera_vfs_open_at
 * or chimera_vfs_open_fh.  On create, ownership transfers to the new
 * open_state; on coalesce, the function calls chimera_vfs_release on it.
 *
 * A new open state or a widened same-owner open confirms its share record at
 * the backend.  When the backend answers asynchronously the state and the
 * request are saved in `req` and NFS4_INSTALL_PENDING is returned: the caller
 * MUST return without touching the request, and chimera_nfs4_open_share_resume
 * ends the OPEN.  An OPEN that meets another one's share record in flight is
 * PENDING too, and chimera_nfs4_open_share_retry installs it.
 */
static enum nfs4_install_result
chimera_nfs4_open_install_state(
    struct nfs_request             *req,
    struct chimera_vfs_open_handle *handle,
    const struct chimera_vfs_attrs *attr,
    bool                            file_created,
    const uint8_t                  *base_fh,
    int                             base_fh_len,
    struct stateid4                *out_stateid,
    uint32_t                       *out_rflags,
    nfsstat4                       *err)
{
    struct OPEN4args      *args   = &req->args_compound->argarray[req->index].opopen;
    struct nfs_client     *client = req->session ? req->session->client_unified : NULL;
    struct nfs_open_owner *owner;
    struct nfs_open_state *existing;
    bool created = false;
    bool exists;
    nfsstat4 status;

    *out_rflags              = 0;
    *err                     = NFS4_OK;
    req->open_install_rflags = 0;

    if (!client) {
        chimera_vfs_release(req->thread->vfs_thread, handle);
        *err = NFS4ERR_STALE_CLIENTID;
        return NFS4_INSTALL_ERROR;
    }
    if (nfs_client_lease_cancelled(client)) {
        /* The lease was cancelled while the VFS open was in flight: install
         * nothing the client could never confirm or close. */
        chimera_vfs_release(req->thread->vfs_thread, handle);
        *err = NFS4ERR_EXPIRED;
        return NFS4_INSTALL_ERROR;
    }

    /* Enforce the object's ACL against the requested share access before the
     * share-reservation check, so a permission failure surfaces as
     * NFS4ERR_ACCESS (not NFS4ERR_SHARE_DENIED).  `attr` is NULL on a reopen by
     * filehandle (CLAIM_FH), where access was already established, and on the
     * path that checked it before waiting for the token. */
    status = chimera_nfs4_open_check_access(req, attr, file_created);
    if (status != NFS4_OK) {
        chimera_vfs_release(req->thread->vfs_thread, handle);
        *err = status;
        return NFS4_INSTALL_ERROR;
    }

    /* Resolve the open_owner on the completion path.  For a 4.0 OPEN the
    * dispatch path already pinned it on req->open_4_0_owner; passing it as
    * the adopt candidate means a lease sweep that unpublished it mid-flight
    * republishes the SAME struct here, keeping the seqid/replay bookkeeping
    * in chimera_nfs4_open_complete and this open_state on one object. */
    owner = nfs_open_owner_find_or_adopt(client,
                                         req->open_4_0_owner,
                                         args->owner.owner.data,
                                         args->owner.owner.len,
                                         &created);

    /* Pathological double-race: the sweep unpublished the pinned owner AND
     * another OPEN already recreated the key.  Move the request's seqid/replay
     * bookkeeping onto the published object so the reply is cached where the
     * client's retransmit will look. */
    if (req->open_4_0_owner && owner != req->open_4_0_owner) {
        nfs_open_owner_put(req->open_4_0_owner);
        nfs_open_owner_get(owner);
        req->open_4_0_owner = owner;
    }

    /* RFC 7530 §9.10: check share-mode conflict against opens by *other*
     * owners on this client.  Same-owner OPEN coalesces via the
     * find_state path below and is exempt.  Cross-client (and cross-
     * protocol) deny, including revocation of a conflicting courtesy
     * client whose lease has lapsed, is enforced by the VFS share-lease
     * layer when the open state is installed. */
    status = nfs_client_check_share_conflict(client, owner,
                                             handle->fh, handle->fh_len,
                                             args->share_access,
                                             args->share_deny);
    if (status != NFS4_OK) {
        goto err_release_handle;
    }

    /* Other OPENs and CLOSEs of this owner run on other threads.  When one of
     * them adds or removes the state after this lookup, look again. */
 find_state:
    existing = nfs_open_owner_find_state(owner, handle->fh, handle->fh_len);

    if (existing) {
        struct chimera_claim_owner claim_owner;
        uint8_t add_access  = 0, add_deny = 0;
        uint8_t cand_access = 0, cand_deny = 0;
        bool widened        = false;
        bool adds_write     = false;
        bool release_handle = true;

        /* RFC 7530 §9.9: a same-owner re-open is still a distinct share
         * request -- it must not ask for access the existing open denies, nor
         * deny access the existing open holds.  A share-record change in flight
         * (the first OPEN's acquire, another coalescing OPEN's update, or a
         * downgrade's shrink) serialises all of this under the owner lock: a
         * concurrent OPEN waits for it instead of coalescing onto a state
         * whose acquire may yet fail or whose masks are in motion.  A client
         * sends every open of a file by one user under one owner, so answering
         * NFS4ERR_DELAY here would make processes that open the same file
         * back off for much longer than the record takes. */
        evpl_mutex_lock(&owner->lock);
        if (atomic_load_explicit(&existing->destroyed,
                                 memory_order_acquire) != 0) {
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(&req->thread->shared->nfs4_state_table,
                                    existing, NFS4_SLOT_TYPE_OPEN,
                                    req->thread->vfs_thread);
            goto find_state;
        }
        if (existing->share_pending &&
            req->open_install_tail != NFS4_OPEN_TAIL_STREAM) {
            /* The references on the state and its owner, and the handle, go
             * with the request.  It may run on from here at once. */
            req->open_install_state  = existing;
            req->open_install_owner  = owner;
            req->open_install_handle = handle;
            req->open_share_retry    = chimera_nfs4_open_share_retry;
            req->open_share_next     = existing->share_waiters;
            existing->share_waiters  = req;
            evpl_mutex_unlock(&owner->lock);
            return NFS4_INSTALL_PENDING;
        }
        if (existing->share_pending) {
            /* A retry would need the base file of the named attribute, which
             * only the caller has. */
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(&req->thread->shared->nfs4_state_table,
                                    existing, NFS4_SLOT_TYPE_OPEN,
                                    req->thread->vfs_thread);
            status = NFS4ERR_DELAY;
            goto err_release_handle;
        }
        if ((existing->share_access & args->share_deny) ||
            (args->share_access & existing->share_deny)) {
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(&req->thread->shared->nfs4_state_table,
                                    existing, NFS4_SLOT_TYPE_OPEN,
                                    req->thread->vfs_thread);
            status = NFS4ERR_SHARE_DENIED;
            goto err_release_handle;
        }
        /* On 4.0 an open is usable only under the acceptor that made it
         * (struct nfs_state_scope), so another one may not join it. */
        if (req->minorversion == 0 &&
            existing->acceptor_hash != nfs_acceptor_hash(req->acceptor_principal)) {
            evpl_mutex_unlock(&owner->lock);
            nfs_state_table_release(&req->thread->shared->nfs4_state_table,
                                    existing, NFS4_SLOT_TYPE_OPEN,
                                    req->thread->vfs_thread);
            status = NFS4ERR_ACCESS;
            goto err_release_handle;
        }
        /* The share claim stays as the first OPEN made it, so an upgrade to
         * write fires the write trigger here, once, for this OPEN. */
        adds_write = chimera_nfs4_open_adds_write(existing->share_access,
                                                  args->share_access);
        if (adds_write) {
            chimera_nfs4_open_claim_owner(owner, &claim_owner);
        }
        /* A coalesced OPEN that widens the share access or deny modes sends
         * the candidate masks to the share record; the linked claim's masks
         * (and the open state's) change only when the backend grants. */
        if (existing->share_claim_held) {
            uint8_t held_access = existing->share_claim.used;
            uint8_t held_deny   = existing->share_claim.denied;

            add_access  = chimera_nfs4_open_claim_access(args->share_access);
            add_deny    = chimera_nfs4_open_claim_deny(args->share_deny);
            cand_access = held_access | add_access;
            cand_deny   = held_deny | add_deny;
            widened     = (cand_access != held_access) ||
                (cand_deny != held_deny);
        }

        if (widened) {
            existing->share_pending    = 1;
            req->open_install_state    = existing;
            req->open_install_owner    = owner;
            req->open_install_handle   = handle;
            req->open_install_coalesce = true;
            req->open_share_called     = false;
            req->open_share_inline     = true;
        } else {
            release_handle = chimera_nfs4_open_coalesce_apply(
                existing, args, handle,
                &req->thread->shared->nfs4_state_table, out_stateid);
        }
        evpl_mutex_unlock(&owner->lock);

        if (adds_write) {
            chimera_nfs4_open_fire_write_trigger(req->thread->vfs->vfs_state,
                                                 handle, &claim_owner,
                                                 CHIMERA_CLAIM_W);
        }

        if (widened) {
            chimera_vfs_claim_share_update(req->thread->vfs_thread,
                                           req->thread->vfs->vfs_state,
                                           existing->share_file_state,
                                           &existing->share_claim,
                                           cand_access, cand_deny,
                                           chimera_nfs4_open_share_done,
                                           req);
            req->open_share_inline = false;

            if (!req->open_share_called) {
                req->open_install_rflags = *out_rflags;
                return NFS4_INSTALL_PENDING;
            }
            status = chimera_nfs4_open_install_commit(req,
                                                      req->open_share_outcome);
            if (status != NFS4_OK) {
                *err = status;
                return NFS4_INSTALL_ERROR;
            }
            *out_rflags = req->open_install_rflags;
            return NFS4_INSTALL_OK;
        }
        if (release_handle) {
            chimera_vfs_release(req->thread->vfs_thread, handle);
        }
        nfs_state_table_release(&req->thread->shared->nfs4_state_table,
                                existing, NFS4_SLOT_TYPE_OPEN,
                                req->thread->vfs_thread);
    } else {
        struct nfs_open_state *new_state;

        exists    = false;
        new_state = nfs_open_state_create_pending(owner,
                                                  req->principal_flavor,
                                                  req->principal_machinename,
                                                  req->principal_machinename_len,
                                                  req->acceptor_principal,
                                                  handle->fh, handle->fh_len,
                                                  args->share_access, args->share_deny,
                                                  handle,
                                                  &req->thread->shared->nfs4_state_table,
                                                  out_stateid,
                                                  &exists);
        if (!new_state && exists) {
            goto find_state;
        }
        if (!new_state) {
            /* The lease sweeper unpublished the owner between find_or_adopt
             * and here; installing would orphan the state. */
            status = NFS4ERR_EXPIRED;
            goto err_release_handle;
        }

        /* Cross-protocol SHARE coordination.  On conflict, tear the
         * just-created state back down (releasing the handle) and fail. */
        status = chimera_nfs4_open_acquire_share(req, new_state);
        if (status != NFS4_OK) {
            nfs_open_state_destroy(new_state,
                                   &req->thread->shared->nfs4_state_table,
                                   req->thread->vfs_thread);
            goto err_put_owner;
        }

        /* Named-attribute (stream) open: take a stream holder on the BASE file so
         * a cross-protocol base delete-on-close defers while this stream is open,
         * unifying delete-on-close with SMB ADS (smb_proc_close checks
         * stream_holders).  Released in open_state_cleanup. */
        if (base_fh) {
            struct chimera_vfs_state      *vfs_state = req->thread->vfs->vfs_state;
            struct chimera_vfs_file_state *base_fs;

            base_fs = chimera_vfs_state_get(vfs_state, base_fh, base_fh_len,
                                            chimera_vfs_hash(base_fh, base_fh_len),
                                            true);
            if (base_fs) {
                chimera_vfs_state_stream_holder_inc(base_fs);
                new_state->base_stream_file_state = base_fs;
            }
        }

        /* Confirm the new state's share record (or reclaim the kept one for
         * CLAIM_PREVIOUS) before the OPEN answers the client.  Pin the state:
         * it is already published, and without a reference a lease sweep or
         * client teardown could destroy and free it while the record is in
         * flight. */
        {
            bool reclaim = (args->claim.claim == CLAIM_PREVIOUS);

            nfs_open_state_get(new_state);
            req->open_install_state    = new_state;
            req->open_install_owner    = owner;
            req->open_install_handle   = NULL;
            req->open_install_coalesce = false;
            req->open_share_called     = false;
            req->open_share_inline     = true;
            if (reclaim) {
                chimera_vfs_claim_share_reclaim(req->thread->vfs_thread,
                                                req->thread->vfs->vfs_state,
                                                new_state->share_file_state,
                                                &new_state->share_claim,
                                                chimera_nfs4_open_share_done,
                                                req);
            } else {
                chimera_vfs_claim_share_acquire(req->thread->vfs_thread,
                                                req->thread->vfs->vfs_state,
                                                new_state->share_file_state,
                                                &new_state->share_claim,
                                                chimera_nfs4_open_share_done,
                                                req);
            }
            req->open_share_inline = false;

            if (!req->open_share_called) {
                req->open_install_rflags = *out_rflags;
                return NFS4_INSTALL_PENDING;
            }

            status = chimera_nfs4_open_install_commit(req,
                                                      req->open_share_outcome);
            if (status != NFS4_OK) {
                *err = status;
                return NFS4_INSTALL_ERROR;
            }
            *out_rflags = req->open_install_rflags;
            return NFS4_INSTALL_OK;
        }
    }

    chimera_nfs4_open_confirm_owner(req, args, owner, out_rflags);

    /* Done with the synchronous borrow; release the find_or_adopt ref.  The
     * hash-table slot ref (and any open_state referencing this owner) keeps it
     * alive. */
    nfs_open_owner_put(owner);
    return NFS4_INSTALL_OK;

 err_release_handle:
    chimera_vfs_release(req->thread->vfs_thread, handle);
 err_put_owner:
    nfs_open_owner_put(owner);
    *err = status;
    return NFS4_INSTALL_ERROR;
} /* chimera_nfs4_open_install_state */

/* The share record this OPEN waited for has settled; runs on the request's own
 * thread.  A granted record is a state to join, so install again: the access
 * check was made before the wait.  Otherwise the client retries, rather than
 * each waiter in turn asking the backend for a file that is held elsewhere. */
static void
chimera_nfs4_open_share_retry(void *private_data)
{
    struct nfs_request             *req            = private_data;
    struct OPEN4res                *res            = &req->res_compound.resarray[req->index].opopen;
    struct nfs_open_state          *state          = req->open_install_state;
    struct nfs_open_owner          *owner          = req->open_install_owner;
    struct chimera_vfs_open_handle *handle         = req->open_install_handle;
    uint32_t                        install_rflags = 0;
    nfsstat4                        status         = NFS4ERR_DELAY;

    req->open_install_state  = NULL;
    req->open_install_owner  = NULL;
    req->open_install_handle = NULL;

    nfs_state_table_release(&req->thread->shared->nfs4_state_table, state,
                            NFS4_SLOT_TYPE_OPEN, req->thread->vfs_thread);
    nfs_open_owner_put(owner);

    if (req->open_share_outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED) {
        switch (chimera_nfs4_open_install_state(req, handle, NULL, false,
                                                NULL, 0,
                                                &res->resok4.stateid,
                                                &install_rflags, &status)) {
            case NFS4_INSTALL_PENDING:
                return;
            case NFS4_INSTALL_OK:
                chimera_nfs4_open_finish_installed(req, install_rflags);
                return;
            case NFS4_INSTALL_ERROR:
                break;
        } /* switch */
    } else {
        chimera_vfs_release(req->thread->vfs_thread, handle);
    }

    res->status = status;
    if (req->handle) {
        chimera_vfs_release(req->thread->vfs_thread, req->handle);
        req->handle = NULL;
    }
    chimera_nfs4_open_complete(req, status);
} /* chimera_nfs4_open_share_retry */

/*
 * RFC 7530 §9.1.7 OPEN completion: advance open_owner.seqid and cache the
 * reply for every outcome that nfs4_seqid_should_advance() reports as
 * advancing (NFS4_OK plus most logical errors -- everything except the
 * "infrastructure" set documented on that helper).  No-op on 4.1+ and on
 * the 4.0 path when req->open_4_0_owner is NULL (entry never classified
 * NEW, e.g. NOFILEHANDLE before the owner was even looked up).
 *
 * Then hands off to the regular compound dispatcher.  Every chimera_nfs4
 * OPEN response path in this file calls this wrapper instead of
 * chimera_nfs4_compound_complete directly.
 */
/*
 * Status for an OPEN whose target is not a regular file (mode already
 * fetched).  A directory is always NFS4ERR_ISDIR.  For any other
 * non-regular object the two minor versions diverge (RFC 7530 §16.16.6
 * vs RFC 8881 §18.16.4): 4.0 reports NFS4ERR_SYMLINK for every special
 * file, while 4.1+ reports NFS4ERR_SYMLINK only for an actual symlink and
 * NFS4ERR_WRONG_TYPE for fifos, sockets, and devices.
 */
static nfsstat4
chimera_nfs4_open_nonreg_status(
    uint8_t minorversion,
    mode_t  mode)
{
    if (S_ISDIR(mode)) {
        return NFS4ERR_ISDIR;
    }
    if (minorversion == 0 || S_ISLNK(mode)) {
        return NFS4ERR_SYMLINK;
    }
    return NFS4ERR_WRONG_TYPE;
} /* chimera_nfs4_open_nonreg_status */

static void
chimera_nfs4_open_finish(
    struct nfs_request *req,
    nfsstat4            status)
{
    if (req->minorversion == 0 &&
        req->open_4_0_owner &&
        nfs4_seqid_should_advance(status)) {

        struct nfs_open_owner *owner = req->open_4_0_owner;
        struct OPEN4args      *args  =
            &req->args_compound->argarray[req->index].opopen;
        struct OPEN4res       *res =
            &req->res_compound.resarray[req->index].opopen;

        evpl_mutex_lock(&owner->lock);
        owner->seqid = args->seqid;
        nfs4_replay_record(&owner->replay, args->seqid, OP_OPEN, status,
                           status == NFS4_OK ? &res->resok4.stateid : NULL);
        /* RFC 7530 §9.1.7 wants the stored last response replayed verbatim.
         * rflags carries OPEN4_RESULT_CONFIRM (§16.18.5), which a client may
         * act on, so keep it alongside the stateid. */
        if (status == NFS4_OK) {
            owner->replay.rflags = res->resok4.rflags;
        }
        evpl_mutex_unlock(&owner->lock);
    }

    /* Drop the borrow ref transferred onto the request in
     * chimera_nfs4_open.  Unconditional -- every 4.0 completion/error path that set
     * open_4_0_owner funnels through here exactly once; NULL it to guard
     * against any double drop. */
    if (req->open_4_0_owner) {
        nfs_open_owner_put(req->open_4_0_owner);
        req->open_4_0_owner = NULL;
    }

    /* NFS4.1: a successful OPEN sets the COMPOUND's current stateid. */
    if (status == NFS4_OK) {
        struct OPEN4res *res =
            &req->res_compound.resarray[req->index].opopen;
        chimera_nfs4_set_current_stateid(req, &res->resok4.stateid);
    }

    /* The reply is queued from here: a delegation offered under a record
     * stops being pending.  One that a conflicting open broke meanwhile, or
     * an OPEN that failed after offering it, hands nothing to the client. */
    if (req->open_deleg) {
        struct nfs_delegation  *deleg  = req->open_deleg;
        struct nfs_state_table *table  = &req->thread->shared->nfs4_state_table;
        bool                    broken = chimera_nfs4_deleg_open_end(deleg);

        req->open_deleg = NULL;

        if (req->open_reclaim && status == NFS4_OK && broken) {
            struct OPEN4res *res =
                &req->res_compound.resarray[req->index].opopen;

            /* A reclaim that names a delegation always gets one back.  It was
             * broken while the OPEN was pending: the reply carries it with the
             * recall flag, the claim stays linked in its broken state, and the
             * revoke clock (counted from the close of grace) or DELEGRETURN
             * ends it.  The record stays held until then. */
            chimera_nfs4_deleg_reclaim_broken(deleg);
            chimera_nfs4_open_deleg_fill(req, res, deleg->type,
                                         &deleg->open_stateid, true);
        } else if (broken || status != NFS4_OK) {
            struct OPEN4res *res =
                &req->res_compound.resarray[req->index].opopen;

            nfs_delegation_destroy(deleg, table, req->thread->vfs_thread);
            if (status == NFS4_OK) {
                (void) chimera_nfs4_open_deleg_none(req, res, WND4_CONTENTION);
            }
        }

        /* The reference the OPEN took before asking; may free the delegation. */
        nfs_state_table_release(table, deleg, NFS4_SLOT_TYPE_DELEG,
                                req->thread->vfs_thread);
    }

    chimera_nfs4_compound_complete(req, status);
} /* chimera_nfs4_open_finish */

/*
 * Tear the open state this OPEN just installed back down.  Used when the
 * deferred truncate fails: the OPEN reports the error, so it must not leave a
 * stateid behind that the client was never told about.
 */
static void
chimera_nfs4_open_unwind_state(struct nfs_request *req)
{
    struct nfs_state_table *table = &req->thread->shared->nfs4_state_table;
    struct OPEN4res        *res   =
        &req->res_compound.resarray[req->index].opopen;
    void                   *state_void;
    uint8_t                 state_type;

    if (nfs_state_table_acquire(table, &res->resok4.stateid,
                                NFS4_SLOT_TYPE_OPEN,
                                &state_void, &state_type) != NFS4_OK) {
        return;
    }

    nfs_open_state_destroy(state_void, table, req->thread->vfs_thread);
    nfs_state_table_release(table, state_void, NFS4_SLOT_TYPE_OPEN,
                            req->thread->vfs_thread);
} /* chimera_nfs4_open_unwind_state */

static void
chimera_nfs4_open_trunc_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct nfs_request     *req   = private_data;
    struct nfs_state_table *table = &req->thread->shared->nfs4_state_table;
    struct OPEN4res        *res   =
        &req->res_compound.resarray[req->index].opopen;

    (void) pre_attr;
    (void) set_attr;
    (void) post_attr;

    nfs_state_table_release(table, req->nfs_state_ref, NFS4_SLOT_TYPE_OPEN,
                            req->thread->vfs_thread);
    req->nfs_state_ref = NULL;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_open_unwind_state(req);
        chimera_nfs4_open_finish(req, res->status);
        return;
    }

    chimera_nfs4_open_finish(req, NFS4_OK);
} /* chimera_nfs4_open_trunc_complete */

/*
 * Every OPEN outcome funnels through here, including the one that parks on the
 * 4.0 CB_NULL probe -- so this is the one place that sees "the OPEN has
 * succeeded and its share reservation is held".  An UNCHECKED4 truncate of an
 * existing file is applied here rather than as part of the open, so an OPEN
 * that fails (share reservation, type, permission) leaves the file's contents
 * alone.
 *
 * The truncate runs through the just-installed open state's handle and the
 * descriptor-originated fsetattr, so it is authorized by the access this OPEN
 * was granted rather than re-checked against the file's mode -- the ftruncate
 * rule, and the same grant the client would use for a WRITE.
 */
static void
chimera_nfs4_open_complete(
    struct nfs_request *req,
    nfsstat4            status)
{
    struct nfs_state_table *table = &req->thread->shared->nfs4_state_table;
    struct OPEN4res        *res   =
        &req->res_compound.resarray[req->index].opopen;
    struct nfs_open_state  *open_state;
    void                   *state_void;
    uint8_t                 state_type;

    if (status == NFS4_OK && req->open_trunc_pending) {
        req->open_trunc_pending = false;

        if (nfs_state_table_acquire(table, &res->resok4.stateid,
                                    NFS4_SLOT_TYPE_OPEN,
                                    &state_void, &state_type) == NFS4_OK) {
            open_state          = state_void;
            req->nfs_state_ref  = state_void;
            req->nfs_state_type = NFS4_SLOT_TYPE_OPEN;

            memset(&req->open_trunc_attr, 0, sizeof(req->open_trunc_attr));
            req->open_trunc_attr.va_set_mask = CHIMERA_VFS_ATTR_SIZE;
            req->open_trunc_attr.va_req_mask = CHIMERA_VFS_ATTR_SIZE;
            req->open_trunc_attr.va_size     = 0;

            /* The truncate is this OPEN's own: name the opening client as
             * the claim actor, the same identity its own delegation (if any
             * was just granted) was created with, so the size-change recall
             * leaves it alone.  Without this a write OPEN that truncates an
             * existing file recalls the write delegation it just handed
             * itself, and the OPEN -- waiting on this very truncate to
             * finish -- cannot answer the recall until the metadata-recall
             * deadline gives up on it. */
            {
                struct nfs_client         *owner_client =
                    nfs_state_owner_client(open_state, NFS4_SLOT_TYPE_OPEN);
                struct chimera_claim_actor trunc_actor = { 0 };

                if (owner_client) {
                    trunc_actor.owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
                    trunc_actor.owner.client_key = owner_client->client_id;
                    trunc_actor.owner.owner_lo   = open_state->handle->fh_hash;

                    chimera_vfs_fsetattr_owned(req->thread->vfs_thread, &req->cred,
                                               open_state->handle,
                                               &req->open_trunc_attr,
                                               0,
                                               0,
                                               chimera_nfs4_open_trunc_complete,
                                               req,
                                               &trunc_actor);
                } else {
                    chimera_vfs_fsetattr(req->thread->vfs_thread, &req->cred,
                                         open_state->handle,
                                         &req->open_trunc_attr,
                                         0,
                                         0,
                                         chimera_nfs4_open_trunc_complete,
                                         req);
                }
            }
            return;
        }
        /* The state was reaped before the truncate could run (a lease sweep
         * racing this OPEN); the stateid is already dead, so report it as
         * such rather than truncating on its behalf. */
        res->status = NFS4ERR_BAD_STATEID;
        chimera_nfs4_open_finish(req, res->status);
        return;
    }

    req->open_trunc_pending = false;
    chimera_nfs4_open_finish(req, status);
} /* chimera_nfs4_open_complete */

/*
 * Resume an OPEN that parked on the cb_path probe-waiters list while a
 * 4.0 CB_NULL probe was in flight.  Called by nfs4_cb_null_complete on the
 * channel's owner thread, once cb_state has settled to UP or DOWN.  Re-runs
 * the grant decision -- it can no longer DEFER -- and completes the OPEN.
 */
void
chimera_nfs4_open_resume_after_probe(struct nfs_request *req)
{
    struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
    bool             deferred;

    /* No file attrs available on the probe-deferred resume; sc is captured
     * lazily on the first peer CB_GETATTR (combine_valid stays false). */
    deferred = chimera_nfs4_open_grant_delegation(req, res, NULL);
    if (deferred) {
        /* Parked for the backend's record: the answer completes the OPEN.
         * The probe cannot defer a second time. */
        return;
    }
    chimera_nfs4_open_complete(req, NFS4_OK);
} /* chimera_nfs4_open_resume_after_probe */

/* The attrset of a successful exclusive OPEN, the create and a
 * same-verifier retry alike.  The create switch in
 * chimera_nfs4_open_parent_complete keeps the verifier in time_access and
 * time_modify, and the reply has to say so: "If EXCLUSIVE4_1 was used, the
 * client determines the attributes used for the verifier by comparing
 * attrset with cva_attrs.attrmask ... The client MUST immediately send a
 * SETATTR to set attributes used to store the verifier" (RFC 8881 18.16.4;
 * RFC 7530 16.16.5 for EXCLUSIVE4).  A Linux client sends that SETATTR only
 * for the time attributes attrset names, so leaving them out keeps the
 * verifier as the file's timestamps.
 *
 * EXCLUSIVE4_1 also names the cva_attrs it applied.  Those were checked
 * against suppattr_exclcreat before the create, and a create that cannot
 * apply them fails, so the reply names the requested mask -- as the Linux
 * server and NFS-Ganesha do -- rather than what the backend reported back:
 * a passthrough backend consumes the mode into openat() and never reports
 * it.  A retry, which applies nothing, then answers what the create did. */
static void
chimera_nfs4_open_excl_attrset(
    struct nfs_request *req,
    struct OPEN4args   *args,
    struct OPEN4res    *res)
{
    int rc;

    rc = xdr_dbuf_alloc_array(&res->resok4, attrset, 4, req->encoding->dbuf);
    chimera_nfs_abort_if(rc, "Failed to allocate array");

    res->resok4.attrset[0] = 0;
    res->resok4.attrset[1] = 0;
    if (args->openhow.how.mode == EXCLUSIVE4_1) {
        const struct fattr4 *cva = &args->openhow.how.ch_createboth.cva_attrs;

        if (cva->num_attrmask >= 1) {
            res->resok4.attrset[0] = cva->attrmask[0] &
                CHIMERA_NFS4_SUPPATTR_EXCLCREAT_WORD0;
        }
        if (cva->num_attrmask >= 2) {
            res->resok4.attrset[1] = cva->attrmask[1] &
                CHIMERA_NFS4_SUPPATTR_EXCLCREAT_WORD1;
        }
    }
    res->resok4.attrset[1] |= (1U << (FATTR4_TIME_ACCESS - 32)) |
        (1U << (FATTR4_TIME_MODIFY - 32));
    res->resok4.num_attrset = 2;
} /* chimera_nfs4_open_excl_attrset */

/*
 * An OPEN on a backend with a token waits for the token to cover its access
 * before it installs any state, so a conflicting holder behind another node is
 * recalled before the reply and an answer of DELAY or ACCESS leaves nothing to
 * undo.  The front half runs in the VFS callback, where `attr` is valid, and
 * parks; the back half runs when the wait ends and installs the state.
 */
static void
chimera_nfs4_open_cover_done(
    enum chimera_vfs_error result,
    void                  *private_data);

/* Park an OPEN until the token covers its access.  The caller has released
 * nothing and has put the reply parts that read `attr` into `res`. */
SYMBOL_EXPORT void
chimera_nfs4_open_cover_start(
    struct nfs_request             *req,
    struct chimera_vfs_open_handle *handle,
    const struct chimera_vfs_attrs *attr,
    bool                            file_created)
{
    struct OPEN4args *args = &req->args_compound->argarray[req->index].opopen;

    req->open_cover_handle  = handle;
    req->open_cover_created = file_created;
    /* The delegation grant reads only the change value of the attributes; the
     * pointer members of `attr` are valid only inside the VFS callback. */
    req->open_cover_change_valid = attr &&
        (attr->va_set_mask & (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME));
    if (req->open_cover_change_valid) {
        req->open_cover_change = chimera_nfs4_change_from_attrs(attr);
    }

    /* The wait's carrier request takes the trace parent and clears it; the
     * back half puts it back before the VFS calls that follow. */
    req->open_cover_otel     = req->thread->vfs_thread->otel_parent;
    req->open_cover_token    = true;
    req->open_cover_no_deleg = false;

    if (args->claim.claim == CLAIM_PREVIOUS && !req->open_reclaim &&
        chimera_vfs_claim_share_capable(req->thread->vfs->vfs_state)) {
        /* The share record is reclaimed before the token is asked for.  The
         * backend may still keep a write delegation of this client from before
         * the restart, and a token request waits behind it.  The client may
         * reclaim the delegation only after it has the open back, so waiting
         * here would hold both up until the backend drops what it kept.  The
         * share record itself refuses or waits for a holder behind another
         * node. */
        chimera_nfs4_open_install_and_finish(req);
        return;
    }

    chimera_vfs_cover_wait(req->thread->vfs_thread, &req->cred,
                           handle->fh, handle->fh_len, handle->fh_hash,
                           chimera_nfs4_open_cover_need(args->share_access),
                           /* A reclaim already released its record and armed a
                           * fresh recall to get here (chimera_nfs4_deleg_
                           * reclaim_covered): the comment on that path reads
                           * "Never a delay here", so this second wait -- for
                           * the plain OPEN that follows a RECLAIM_RECALL --
                           * must not cut a client that is reclaiming inside
                           * grace off with NFS4ERR_DELAY on an arbitrary
                           * 1-second bound.  A genuine VFS error still
                           * answers (open_cover_created stays false below). */
                           req->open_reclaim ? CHIMERA_VFS_COVER_UNBOUNDED
                                             : chimera_nfs4_open_cover_bound(file_created),
                           chimera_nfs4_open_cover_done, req);
} /* chimera_nfs4_open_cover_start */

/* The old tail of an OPEN from install_state on, reading what the front half
 * saved.  The access check was made before the wait, so install_state gets no
 * attributes. */
SYMBOL_EXPORT void
chimera_nfs4_open_install_and_finish(struct nfs_request *req)
{
    struct OPEN4res         *res            = &req->res_compound.resarray[req->index].opopen;
    uint32_t                 install_rflags = 0;
    nfsstat4                 status         = NFS4_OK;
    enum nfs4_install_result result;

    req->open_install_tail         = NFS4_OPEN_TAIL_FINISH;
    req->open_install_change_valid = req->open_cover_change_valid;
    req->open_install_change       = req->open_cover_change;

    result = chimera_nfs4_open_install_state(req, req->open_cover_handle, NULL,
                                             req->open_cover_created,
                                             NULL, 0,
                                             &res->resok4.stateid,
                                             &install_rflags, &status);
    if (result == NFS4_INSTALL_PENDING) {
        return;
    }
    if (result == NFS4_INSTALL_ERROR) {
        res->status = status;
        if (req->handle) {
            chimera_vfs_release(req->thread->vfs_thread, req->handle);
            req->handle = NULL;
        }
        chimera_nfs4_open_complete(req, status);
        return;
    }

    chimera_nfs4_open_finish_installed(req, install_rflags);
} /* chimera_nfs4_open_install_and_finish */

static void
chimera_nfs4_open_cover_done(
    enum chimera_vfs_error result,
    void                  *private_data)
{
    struct nfs_request *req = private_data;
    struct OPEN4res    *res = &req->res_compound.resarray[req->index].opopen;

    /* The wait's carrier consumed the trace parent. */
    req->thread->vfs_thread->otel_parent = req->open_cover_otel;

    switch (chimera_nfs4_open_cover_outcome(req->open_cover_created, result)) {
        case CHIMERA_NFS4_OPEN_COVER_ANSWER:
            /* Nothing was installed.  Drop the handles and answer; the client
             * retries. */
            chimera_vfs_release(req->thread->vfs_thread, req->open_cover_handle);
            chimera_vfs_release(req->thread->vfs_thread, req->handle);
            res->status = chimera_nfs4_cover_status(result);
            chimera_nfs4_open_complete(req, res->status);
            return;
        case CHIMERA_NFS4_OPEN_COVER_PROCEED_NO_DELEG:
            /* The OPEN made the file, so it cannot answer an error that asks
             * the client to repeat it: the repeat would find the file already
             * there.  Go on without the cover and offer no delegation.  Data
             * operations wait for their own cover and answer the backend's
             * status, and the open's access is asked for again by the share
             * claim, so nothing is lost but the delegation. */
            req->open_cover_no_deleg = true;
            break;
        case CHIMERA_NFS4_OPEN_COVER_PROCEED:
            break;
    } /* switch */

    chimera_nfs4_open_install_and_finish(req);
} /* chimera_nfs4_open_cover_done */

static void
chimera_nfs4_open_exclusive_verify(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *set_attr,
    struct chimera_vfs_attrs       *attr,
    struct chimera_vfs_attrs       *dir_pre_attr,
    struct chimera_vfs_attrs       *dir_post_attr,
    void                           *private_data)
{
    struct nfs_request             *req           = private_data;
    struct OPEN4args               *args          = &req->args_compound->argarray[req->index].opopen;
    struct OPEN4res                *res           = &req->res_compound.resarray[req->index].opopen;
    struct chimera_vfs_open_handle *parent_handle = req->handle;
    const uint8_t                  *verf;
    uint32_t                        verf_atime, verf_mtime;
    nfsstat4                        status;

    if (error_code != CHIMERA_VFS_OK) {
        /* The exclusive-create probe found an existing name and this re-open
         * fetches its verifier (atime/mtime).  A non-regular object refuses a
         * data open -- ENXIO for a socket, EISDIR for a directory, ELOOP for
         * a symlink -- but no such object can ever carry the verifier an
         * EXCLUSIVE4 create stamped, so the answer those errors stand for is
         * simply "an object that is not our earlier create exists":
         * NFS4ERR_EXIST (RFC 7530 16.16.4). */
        if (error_code == CHIMERA_VFS_ENXIO ||
            error_code == CHIMERA_VFS_EISDIR ||
            error_code == CHIMERA_VFS_ELOOP) {
            res->status = NFS4ERR_EXIST;
        } else {
            res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        }
        chimera_vfs_release(req->thread->vfs_thread, parent_handle);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    if (args->openhow.how.mode == EXCLUSIVE4) {
        verf = args->openhow.how.createverf;
    } else {
        verf = args->openhow.how.ch_createboth.cva_verf;
    }

    memcpy(&verf_atime, verf, sizeof(verf_atime));
    memcpy(&verf_mtime, verf + sizeof(verf_atime), sizeof(verf_mtime));

    if (!(attr->va_set_mask & CHIMERA_VFS_ATTR_ATIME) ||
        !(attr->va_set_mask & CHIMERA_VFS_ATTR_MTIME) ||
        attr->va_atime.tv_sec != verf_atime ||
        attr->va_mtime.tv_sec != verf_mtime) {
        chimera_vfs_release(req->thread->vfs_thread, handle);
        chimera_vfs_release(req->thread->vfs_thread, parent_handle);
        res->status = NFS4ERR_EXIST;
        chimera_nfs4_open_complete(req, NFS4ERR_EXIST);
        return;
    }

    /* Verifier matches - this is a retry, treat as success.  Capture FH and
     * lock capabilities before install_state may release the handle. */
    memcpy(req->fh, handle->fh, handle->fh_len);
    req->fhlen = handle->fh_len;

    req->open_install_tail         = NFS4_OPEN_TAIL_FINISH;
    req->open_install_change_valid = attr &&
        (attr->va_set_mask & (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME));
    if (req->open_install_change_valid) {
        req->open_install_change = chimera_nfs4_change_from_attrs(attr);
    }

    if (chimera_vfs_backend_has_token(req->thread->vfs_thread,
                                      handle->fh, handle->fh_len)) {
        /* Wait for the token before any state is installed: check the
         * access now, while `attr` is valid, and write the reply parts
         * that read the attributes.  This puts the access answer ahead of
         * the client-expired answer; a lapsed client learns of its lapse
         * on its next stateful operation, so the order costs it nothing. */
        status = chimera_nfs4_open_check_access(req, attr, handle->r_created);
        if (status != NFS4_OK) {
            res->status = status;
            chimera_vfs_release(req->thread->vfs_thread, handle);
            chimera_vfs_release(req->thread->vfs_thread, parent_handle);
            chimera_nfs4_open_complete(req, status);
            return;
        }
        chimera_nfs4_set_changeinfo(&res->resok4.cinfo, dir_pre_attr, dir_post_attr);
        chimera_nfs4_open_excl_attrset(req, args, res);
        chimera_nfs4_open_cover_start(req, handle, attr, handle->r_created);
        return;
    }

    {
        uint32_t                 install_rflags = 0;
        nfsstat4                 err            = NFS4_OK;
        enum nfs4_install_result result;

        /* An exclusive-create retry does not modify the directory, so cinfo
         * reports before == after == the directory's (unchanged) change
         * attribute rather than a bare zero, which a revalidating client would
         * otherwise mistake for the directory changing.  Written before the
         * install so it survives a park on the share record. */
        chimera_nfs4_set_changeinfo(&res->resok4.cinfo, dir_pre_attr, dir_post_attr);
        chimera_nfs4_open_excl_attrset(req, args, res);

        result = chimera_nfs4_open_install_state(req, handle, attr,
                                                 handle->r_created,
                                                 NULL, 0,
                                                 &res->resok4.stateid,
                                                 &install_rflags, &err);
        if (result == NFS4_INSTALL_PENDING) {
            return;
        }
        if (result == NFS4_INSTALL_ERROR) {
            res->status = err;
            chimera_vfs_release(req->thread->vfs_thread, parent_handle);
            chimera_nfs4_open_complete(req, err);
            return;
        }

        /* The claim core arbitrates byte ranges with POSIX semantics for
         * every backend now -- a CHIMERA_VFS_CAP_CLAIM_RANGE backend only
         * widens that arbitration past this node -- so the advertisement no
         * longer depends on the backend having a lock passthrough. */
        res->status        = NFS4_OK;
        res->resok4.rflags = install_rflags | OPEN4_RESULT_LOCKTYPE_POSIX;

        chimera_nfs4_open_finish_installed(req, install_rflags);
    }
} /* chimera_nfs4_open_exclusive_verify */

/* The parts of an OPEN reply that read the file and directory attributes:
 * which attributes the create set, and the directory's change info.  Written
 * into the reply, so they outlive the VFS callback the attributes came in. */
static void
chimera_nfs4_open_at_reply_parts(
    struct nfs_request       *req,
    struct OPEN4args         *args,
    struct OPEN4res          *res,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *attr,
    struct chimera_vfs_attrs *dir_pre_attr,
    struct chimera_vfs_attrs *dir_post_attr)
{
    int rc;

    res->resok4.num_attrset = 0;

    if (args->openhow.opentype == OPEN4_CREATE &&
        (args->openhow.how.mode == UNCHECKED4 || args->openhow.how.mode == GUARDED4)) {
        rc = xdr_dbuf_alloc_array(&res->resok4, attrset, 4, req->encoding->dbuf);
        chimera_nfs_abort_if(rc, "Failed to allocate array");
        res->resok4.num_attrset = chimera_nfs4_mask2attr(set_attr,
                                                         attr,
                                                         args->openhow.how.createattrs.num_attrmask,
                                                         args->openhow.how.createattrs.attrmask,
                                                         res->resok4.attrset);
    } else if (args->openhow.opentype == OPEN4_CREATE &&
               (args->openhow.how.mode == EXCLUSIVE4 ||
                args->openhow.how.mode == EXCLUSIVE4_1)) {
        chimera_nfs4_open_excl_attrset(req, args, res);
    } else {
        res->resok4.num_attrset = 0;
    }

    chimera_nfs4_set_changeinfo(&res->resok4.cinfo, dir_pre_attr, dir_post_attr);
} /* chimera_nfs4_open_at_reply_parts */

static void
chimera_nfs4_open_at_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *set_attr,
    struct chimera_vfs_attrs       *attr,
    struct chimera_vfs_attrs       *dir_pre_attr,
    struct chimera_vfs_attrs       *dir_post_attr,
    void                           *private_data)
{
    struct nfs_request             *req           = private_data;
    struct OPEN4args               *args          = &req->args_compound->argarray[req->index].opopen;
    struct OPEN4res                *res           = &req->res_compound.resarray[req->index].opopen;
    struct chimera_vfs_open_handle *parent_handle = req->handle;

    if (error_code != CHIMERA_VFS_OK) {
        if (error_code == CHIMERA_VFS_EEXIST &&
            args->openhow.opentype == OPEN4_CREATE &&
            (args->openhow.how.mode == EXCLUSIVE4 ||
             args->openhow.how.mode == EXCLUSIVE4_1)) {
            set_attr->va_set_mask = 0;
            set_attr->va_req_mask = 0;
            /* Re-open the name itself to read its verifier, never what it
             * points at: a symlink cannot hold the verifier of an earlier
             * create, so it must answer ELOOP (NFS4ERR_EXIST below).
             * Following it lets a passthrough backend resolve the target on
             * the host, and a dangling link then answers ENOENT. */
            chimera_vfs_open_at(req->thread->vfs_thread, &req->cred,
                                parent_handle,
                                args->claim.file.data,
                                args->claim.file.len,
                                CHIMERA_VFS_OPEN_INFERRED |
                                CHIMERA_VFS_OPEN_NOFOLLOW,
                                set_attr,
                                CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_ATIME | CHIMERA_VFS_ATTR_MTIME,
                                CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME,
                                CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME,
                                chimera_nfs4_open_exclusive_verify,
                                req);
            return;
        }
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_vfs_release(req->thread->vfs_thread, parent_handle);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    /* RFC 7530 §16.16.6 / RFC 8881 §18.16.4: OPEN targets a regular file.
     * A directory yields NFS4ERR_ISDIR; other non-regular objects yield
     * NFS4ERR_SYMLINK (4.0) or NFS4ERR_SYMLINK/WRONG_TYPE (4.1+). */
    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) && !S_ISREG(attr->va_mode)) {
        res->status = chimera_nfs4_open_nonreg_status(req->minorversion,
                                                      attr->va_mode);
        chimera_vfs_release(req->thread->vfs_thread, handle);
        chimera_vfs_release(req->thread->vfs_thread, parent_handle);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    /* Capture FH before install_state may release the handle (coalesce). */
    memcpy(req->fh, handle->fh, handle->fh_len);
    req->fhlen = handle->fh_len;

    req->open_install_tail         = NFS4_OPEN_TAIL_FINISH;
    req->open_install_change_valid = attr &&
        (attr->va_set_mask & (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME));
    if (req->open_install_change_valid) {
        req->open_install_change = chimera_nfs4_change_from_attrs(attr);
    }

    if (chimera_vfs_backend_has_token(req->thread->vfs_thread,
                                      handle->fh, handle->fh_len)) {
        /* Wait for the token before any state is installed: check the
         * access now, while `attr` is valid, and write the reply parts
         * that read the attributes.  This puts the access answer ahead of
         * the client-expired answer; a lapsed client learns of its lapse
         * on its next stateful operation, so the order costs it nothing. */
        nfsstat4 status = chimera_nfs4_open_check_access(req, attr,
                                                         handle->r_created);

        if (status != NFS4_OK) {
            res->status = status;
            chimera_vfs_release(req->thread->vfs_thread, handle);
            chimera_vfs_release(req->thread->vfs_thread, parent_handle);
            chimera_nfs4_open_complete(req, status);
            return;
        }
        chimera_nfs4_open_at_reply_parts(req, args, res, set_attr, attr,
                                         dir_pre_attr, dir_post_attr);
        chimera_nfs4_open_cover_start(req, handle, attr, handle->r_created);
        return;
    }

    {
        uint32_t                 install_rflags = 0;
        nfsstat4                 err            = NFS4_OK;
        enum nfs4_install_result result;

        res->resok4.cinfo.atomic = 0;
        res->resok4.cinfo.before = 0;
        res->resok4.cinfo.after  = 0;
        chimera_nfs4_open_at_reply_parts(req, args, res, set_attr, attr,
                                         dir_pre_attr, dir_post_attr);

        result = chimera_nfs4_open_install_state(req, handle, attr,
                                                 handle->r_created,
                                                 NULL, 0,
                                                 &res->resok4.stateid,
                                                 &install_rflags, &err);
        if (result == NFS4_INSTALL_PENDING) {
            return;
        }
        if (result == NFS4_INSTALL_ERROR) {
            res->status = err;
            chimera_vfs_release(req->thread->vfs_thread, parent_handle);
            chimera_nfs4_open_complete(req, err);
            return;
        }

        chimera_nfs4_open_finish_installed(req, install_rflags);
    }
} /* chimera_nfs4_open_at_complete */

struct nfs4_open_lookup_regular_ctx {
    struct nfs_request       *req;
    struct chimera_vfs_attrs *attr;
    const char               *name;
    uint32_t                  namelen;
    unsigned int              flags;
};

struct nfs4_open_unchecked_ctx {
    struct nfs_request       *req;
    struct chimera_vfs_attrs *attr;
    const char               *name;
    uint32_t                  namelen;
    unsigned int              flags;
};

static void
chimera_nfs4_open_lookup_regular_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    struct chimera_vfs_attrs *dir_attr,
    void                     *private_data)
{
    struct nfs4_open_lookup_regular_ctx *ctx           = private_data;
    struct nfs_request                  *req           = ctx->req;
    struct OPEN4res                     *res           = &req->res_compound.resarray[req->index].opopen;
    struct chimera_vfs_open_handle      *parent_handle = req->handle;

    (void) dir_attr;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_vfs_release(req->thread->vfs_thread, parent_handle);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    /* OPEN4_NOCREATE must classify special objects by type before the
     * backend tries to open them.  Native opens of FIFOs, sockets, and
     * devices can otherwise block or report backend-specific errors.
     * Typing follows RFC 7530 §16.16.6 / RFC 8881 §18.16.4. */
    if ((attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) && !S_ISREG(attr->va_mode)) {
        res->status = chimera_nfs4_open_nonreg_status(req->minorversion,
                                                      attr->va_mode);
        chimera_vfs_release(req->thread->vfs_thread, parent_handle);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    chimera_vfs_open_at(req->thread->vfs_thread, &req->cred,
                        parent_handle,
                        ctx->name,
                        ctx->namelen,
                        ctx->flags,
                        ctx->attr,
                        CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MODE |
                        CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME,
                        (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
                        (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
                        chimera_nfs4_open_at_complete,
                        req);
} /* chimera_nfs4_open_lookup_regular_complete */

static void
chimera_nfs4_open_unchecked_lookup_complete(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *existing_attr,
    struct chimera_vfs_attrs *dir_attr,
    void                     *private_data)
{
    struct nfs4_open_unchecked_ctx *ctx           = private_data;
    struct nfs_request             *req           = ctx->req;
    struct OPEN4res                *res           = &req->res_compound.resarray[req->index].opopen;
    struct chimera_vfs_open_handle *parent_handle = req->handle;

    (void) dir_attr;

    if (error_code == CHIMERA_VFS_OK) {
        /* The object already exists.  Classify special objects by type before
         * the backend tries to open them -- a native open of a FIFO, socket,
         * or device can block or report a backend-specific errno (ENXIO on a
         * FIFO with no peer), where RFC 7530 §16.16.6 / RFC 8881 §18.16.4
         * require the protocol-level type error.  Mirrors the NOCREATE path. */
        if ((existing_attr->va_set_mask & CHIMERA_VFS_ATTR_MODE) &&
            !S_ISREG(existing_attr->va_mode)) {
            res->status = chimera_nfs4_open_nonreg_status(req->minorversion,
                                                          existing_attr->va_mode);
            chimera_vfs_release(req->thread->vfs_thread, parent_handle);
            chimera_nfs4_open_complete(req, res->status);
            return;
        }

        /* RFC 7530 OPEN/UNCHECKED recreate: create attrs are ignored for an
         * existing object, except size=0 truncates the file.
         *
         * The truncate is deliberately NOT handed to the open below.  That
         * call opens and applies attributes in one step, while the share
         * reservation is not admitted until chimera_nfs4_open_acquire_share()
         * runs on the completion -- so an OPEN destined to fail
         * NFS4ERR_SHARE_DENIED emptied the file on its way to failing.  A
         * failed OPEN must leave the object alone; note it here and let
         * chimera_nfs4_open_complete() apply it once the reservation is
         * actually held. */
        if ((ctx->attr->va_set_mask & CHIMERA_VFS_ATTR_SIZE) &&
            ctx->attr->va_size == 0) {
            req->open_trunc_pending = true;
        }
        ctx->attr->va_set_mask = 0;
        ctx->attr->va_req_mask = 0;
    } else if (error_code != CHIMERA_VFS_ENOENT) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_vfs_release(req->thread->vfs_thread, parent_handle);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    chimera_vfs_open_at(req->thread->vfs_thread, &req->cred,
                        parent_handle,
                        ctx->name,
                        ctx->namelen,
                        ctx->flags,
                        ctx->attr,
                        CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MODE |
                        CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME,
                        (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
                        (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
                        chimera_nfs4_open_at_complete,
                        req);
} /* chimera_nfs4_open_unchecked_lookup_complete */

static void
chimera_nfs4_open_claim_fh_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *attr,
    void                           *private_data)
{
    struct nfs_request             *req           = private_data;
    struct OPEN4res                *res           = &req->res_compound.resarray[req->index].opopen;
    struct chimera_vfs_open_handle *parent_handle = req->handle;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_vfs_release(req->thread->vfs_thread, parent_handle);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    /* CLAIM_FH/CLAIM_PREVIOUS: req->fh already carries the FH that was put
     * on the wire; no need to overwrite from handle->fh.  Capture lock caps
     * before install_state may release the handle. */
    req->open_install_tail         = NFS4_OPEN_TAIL_FH;
    req->open_install_change_valid = false;
    res->resok4.num_attrset        = 0;

    if (chimera_vfs_backend_has_token(req->thread->vfs_thread,
                                      handle->fh, handle->fh_len)) {
        /* Wait for the token before any state is installed.  There are no
         * attributes to check or keep on a reopen by filehandle. */
        res->resok4.cinfo.atomic = 0;
        res->resok4.cinfo.before = 0;
        res->resok4.cinfo.after  = 0;
        chimera_nfs4_open_cover_start(req, handle, NULL, false);
        return;
    }

    {
        uint32_t                 install_rflags = 0;
        nfsstat4                 err            = NFS4_OK;
        enum nfs4_install_result result;

        res->resok4.cinfo.atomic = 0;
        res->resok4.cinfo.before = 0;
        res->resok4.cinfo.after  = 0;

        result = chimera_nfs4_open_install_state(req, handle, NULL, false,
                                                 NULL, 0,
                                                 &res->resok4.stateid,
                                                 &install_rflags, &err);
        if (result == NFS4_INSTALL_PENDING) {
            return;
        }
        if (result == NFS4_INSTALL_ERROR) {
            res->status = err;
            chimera_vfs_release(req->thread->vfs_thread, parent_handle);
            chimera_nfs4_open_complete(req, err);
            return;
        }

        /* CLAIM_FH/CLAIM_PREVIOUS does not getattr the file; sc is captured
         * lazily on the first peer CB_GETATTR (combine_valid stays false). */
        chimera_nfs4_open_finish_installed(req, install_rflags);
    }
} /* chimera_nfs4_open_claim_fh_complete */

/*
 * Validate the delegate_stateid an OPEN with CLAIM_DELEGATE_CUR cites (RFC
 * 7530 §16.16 / §10.4.3).  The claim asserts the caller already holds a
 * delegation on the file, so the stateid has to resolve to a live delegation
 * of this very client; a stateid that designates no such state is
 * NFS4ERR_BAD_STATEID (or STALE_STATEID/EXPIRED, as the table decides) rather
 * than something to quietly serve as an ordinary open.
 */
static nfsstat4
chimera_nfs4_open_check_delegate_cur(struct nfs_request *req)
{
    struct chimera_server_nfs_thread *thread = req->thread;
    struct OPEN4args                 *args   = &req->args_compound->argarray[req->index].opopen;
    struct nfs_state_table           *table  = &thread->shared->nfs4_state_table;
    void                             *state_void;
    uint8_t                           state_type;
    nfsstat4                          status;

    status = chimera_nfs4_state_acquire(req, table,
                                        &args->claim.delegate_cur_info.delegate_stateid,
                                        NFS4_SLOT_TYPE_DELEG,
                                        &state_void,
                                        &state_type);
    status = nfs4_stateid_acquire_status(status, req->minorversion);

    if (status != NFS4_OK) {
        return status;
    }

    status = nfs_state_check_client(
        state_void, state_type,
        req->session ? req->session->client_unified : NULL);

    nfs_state_table_release(table, state_void, state_type,
                            thread->vfs_thread);

    return status;
} /* chimera_nfs4_open_check_delegate_cur */

static void
chimera_nfs4_open_parent_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *parent_handle,
    void                           *private_data)
{
    struct nfs_request       *req   = private_data;
    struct OPEN4args         *args  = &req->args_compound->argarray[req->index].opopen;
    unsigned int              flags = 0;
    nfsstat4                  status;
    struct chimera_vfs_attrs *attr;
    uint32_t                  verf_part;

    req->handle = parent_handle;

    if (error_code != CHIMERA_VFS_OK) {
        struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    attr = xdr_dbuf_alloc_space(sizeof(*attr), req->encoding->dbuf);
    chimera_nfs_abort_if(attr == NULL, "Failed to allocate space");

    attr->va_req_mask = 0;
    attr->va_set_mask = 0;

    if (args->openhow.opentype == OPEN4_CREATE) {
        flags |= CHIMERA_VFS_OPEN_CREATE;

        switch (args->openhow.how.mode) {
            case GUARDED4:
                /* GUARDED4 = create only if file doesn't exist (like O_EXCL) */
                flags |= CHIMERA_VFS_OPEN_EXCLUSIVE;
            /* fallthrough */
            case UNCHECKED4:
                /* An NFSv4 OPEN only ever creates regular files, and an
                 * UNCHECKED create of an existing name must resolve the
                 * object's type without opening it: a directory is EISDIR
                 * and any other non-regular object is EXIST (RFC 7530
                 * 16.16.4).  CREATE_REGULAR is the flag the backends'
                 * open paths key that resolution on -- without it a
                 * passthrough re-opened the existing object for data and a
                 * socket answered ENXIO where EXIST belongs. */
                flags |= CHIMERA_VFS_OPEN_CREATE_REGULAR;
                status = chimera_nfs4_validate_createattrs(
                    args->openhow.how.createattrs.num_attrmask,
                    args->openhow.how.createattrs.attrmask);
                if (status != NFS4_OK) {
                    struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
                    chimera_vfs_release(req->thread->vfs_thread, parent_handle);
                    res->status = status;
                    chimera_nfs4_open_complete(req, status);
                    return;
                }
                {
                    struct chimera_acl *acl_buf      = NULL;
                    unsigned            acl_buf_aces = 0;
                    if (args->openhow.how.createattrs.num_attrmask >= 1 &&
                        (args->openhow.how.createattrs.attrmask[0] & (1 << FATTR4_ACL))) {
                        acl_buf = xdr_dbuf_alloc_space(
                            chimera_acl_size(CHIMERA_ACL_MAX_ACES), req->encoding->dbuf);
                        acl_buf_aces = acl_buf ? CHIMERA_ACL_MAX_ACES : 0;
                    }
                    status = chimera_nfs4_unmarshall_attrs(attr,
                                                           args->openhow.how.createattrs.num_attrmask,
                                                           args->openhow.how.createattrs.attrmask,
                                                           args->openhow.how.createattrs.attr_vals.data,
                                                           args->openhow.how.createattrs.attr_vals.len,
                                                           acl_buf,
                                                           acl_buf_aces);
                }
                if (status != NFS4_OK) {
                    struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
                    chimera_vfs_release(req->thread->vfs_thread, parent_handle);
                    res->status = status;
                    chimera_nfs4_open_complete(req, status);
                    return;
                }
                break;
            case EXCLUSIVE4_1:
                flags |= CHIMERA_VFS_OPEN_EXCLUSIVE;
                status = chimera_nfs4_validate_createattrs(
                    args->openhow.how.ch_createboth.cva_attrs.num_attrmask,
                    args->openhow.how.ch_createboth.cva_attrs.attrmask);
                if (status == NFS4_OK) {
                    /* RFC 8881 18.16.3: an attribute in cva_attrs that is not
                     * in suppattr_exclcreat MUST be rejected with
                     * NFS4ERR_INVAL.  Without this the server unmarshalled
                     * time_access_set/time_modify_set and then silently
                     * clobbered them with the verifier below. */
                    status = chimera_nfs4_validate_exclcreat_attrs(
                        args->openhow.how.ch_createboth.cva_attrs.num_attrmask,
                        args->openhow.how.ch_createboth.cva_attrs.attrmask);
                }
                if (status != NFS4_OK) {
                    struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
                    chimera_vfs_release(req->thread->vfs_thread, parent_handle);
                    res->status = status;
                    chimera_nfs4_open_complete(req, status);
                    return;
                }
                {
                    struct chimera_acl *acl_buf      = NULL;
                    unsigned            acl_buf_aces = 0;
                    if (args->openhow.how.ch_createboth.cva_attrs.num_attrmask >= 1 &&
                        (args->openhow.how.ch_createboth.cva_attrs.attrmask[0] &
                         (1 << FATTR4_ACL))) {
                        acl_buf = xdr_dbuf_alloc_space(
                            chimera_acl_size(CHIMERA_ACL_MAX_ACES), req->encoding->dbuf);
                        acl_buf_aces = acl_buf ? CHIMERA_ACL_MAX_ACES : 0;
                    }
                    status = chimera_nfs4_unmarshall_attrs(attr,
                                                           args->openhow.how.ch_createboth.cva_attrs.num_attrmask,
                                                           args->openhow.how.ch_createboth.cva_attrs.attrmask,
                                                           args->openhow.how.ch_createboth.cva_attrs.attr_vals.data,
                                                           args->openhow.how.ch_createboth.cva_attrs.attr_vals.len,
                                                           acl_buf,
                                                           acl_buf_aces);
                }
                if (status != NFS4_OK) {
                    struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
                    chimera_vfs_release(req->thread->vfs_thread, parent_handle);
                    res->status = status;
                    chimera_nfs4_open_complete(req, status);
                    return;
                }
                /* TODO: Store verifier in a server-private xattr (e.g. trusted.nfs4_excl_verf)
                 * once the VFS layer exposes setxattr/getxattr.  That would remove the
                 * restriction on clients setting time_access_set/time_modify_set in cva_attrs.
                 * For now encode the verifier in atime.tv_sec (bytes 0-3) and mtime.tv_sec
                 * (bytes 4-7), which is the same strategy used by Linux nfsd; the reply's
                 * attrset names both times (chimera_nfs4_open_excl_attrset) so the client
                 * sets them to real values afterwards. */
                attr->va_set_mask |= CHIMERA_VFS_ATTR_ATIME | CHIMERA_VFS_ATTR_MTIME;
                memcpy(&verf_part, args->openhow.how.ch_createboth.cva_verf, 4);
                attr->va_atime.tv_sec  = verf_part;
                attr->va_atime.tv_nsec = 0;
                memcpy(&verf_part, args->openhow.how.ch_createboth.cva_verf + 4, 4);
                attr->va_mtime.tv_sec  = verf_part;
                attr->va_mtime.tv_nsec = 0;
                /* When the client's cva_attrs left the mode unset, default to
                 * owner-only (0600) -- the same undefined-until-SETATTR safe
                 * default as EXCLUSIVE4 above. */
                if (!(attr->va_set_mask & CHIMERA_VFS_ATTR_MODE)) {
                    attr->va_set_mask |= CHIMERA_VFS_ATTR_MODE;
                    attr->va_mode      = 0600;
                }
                break;
            case EXCLUSIVE4:
                flags |= CHIMERA_VFS_OPEN_EXCLUSIVE;
                /* EXCLUSIVE4 carries no attributes -- the createverf occupies
                 * the sattr slot -- so the file's mode is undefined until the
                 * client's follow-up SETATTR (RFC 7530 16.16.5).  Create it
                 * owner-only (0600), the safe default a file whose permissions
                 * are not yet set should have; this matches Linux nfsd and
                 * NFS-Ganesha (and the quint model). */
                attr->va_set_mask = CHIMERA_VFS_ATTR_ATIME | CHIMERA_VFS_ATTR_MTIME |
                    CHIMERA_VFS_ATTR_MODE;
                attr->va_mode = 0600;
                memcpy(&verf_part, args->openhow.how.createverf, 4);
                attr->va_atime.tv_sec  = verf_part;
                attr->va_atime.tv_nsec = 0;
                memcpy(&verf_part, args->openhow.how.createverf + 4, 4);
                attr->va_mtime.tv_sec  = verf_part;
                attr->va_mtime.tv_nsec = 0;
                break;
        } /* switch */
    }

    /* Carry the requested share access into the VFS open's data-access
     * intent.  The engine's open gate authorizes exactly these bits and
     * stamps the grant on the handle for every later stateful READ/WRITE
     * through this open -- and its created-file exemption grants only what
     * was requested, so an OPEN that asks for WRITE but maps no intent here
     * would stamp a mode-restricted create with no data access at all,
     * failing the creator's own I/O with EACCES. */
    if (args->share_access & OPEN4_SHARE_ACCESS_READ) {
        flags |= CHIMERA_VFS_OPEN_READ_ONLY;
    }
    if (args->share_access & OPEN4_SHARE_ACCESS_WRITE) {
        flags |= CHIMERA_VFS_OPEN_WRITE_ONLY;
    }

    switch (args->claim.claim) {
        case CLAIM_NULL:
            status = chimera_nfs4_validate_name(&args->claim.file);

            if (status != NFS4_OK) {
                struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
                chimera_vfs_release(req->thread->vfs_thread, parent_handle);
                res->status = status;
                chimera_nfs4_open_complete(req, status);
                return;
            }

            if (args->openhow.opentype == OPEN4_NOCREATE) {
                struct nfs4_open_lookup_regular_ctx *ctx;

                ctx = xdr_dbuf_alloc_space(sizeof(*ctx), req->encoding->dbuf);
                chimera_nfs_abort_if(ctx == NULL, "Failed to allocate space");
                ctx->req     = req;
                ctx->attr    = attr;
                ctx->name    = args->claim.file.data;
                ctx->namelen = args->claim.file.len;
                ctx->flags   = flags;

                chimera_vfs_lookup_at(req->thread->vfs_thread, &req->cred,
                                      parent_handle,
                                      args->claim.file.data,
                                      args->claim.file.len,
                                      CHIMERA_VFS_ATTR_MODE,
                                      0,
                                      chimera_nfs4_open_lookup_regular_complete,
                                      ctx);
                return;
            }

            if (args->openhow.opentype == OPEN4_CREATE &&
                args->openhow.how.mode == UNCHECKED4) {
                struct nfs4_open_unchecked_ctx *ctx;

                ctx = xdr_dbuf_alloc_space(sizeof(*ctx), req->encoding->dbuf);
                chimera_nfs_abort_if(ctx == NULL, "Failed to allocate space");
                ctx->req     = req;
                ctx->attr    = attr;
                ctx->name    = args->claim.file.data;
                ctx->namelen = args->claim.file.len;
                ctx->flags   = flags;

                chimera_vfs_lookup_at(req->thread->vfs_thread, &req->cred,
                                      parent_handle,
                                      args->claim.file.data,
                                      args->claim.file.len,
                                      CHIMERA_VFS_ATTR_MODE,
                                      0,
                                      chimera_nfs4_open_unchecked_lookup_complete,
                                      ctx);
                return;
            }

            chimera_vfs_open_at(req->thread->vfs_thread, &req->cred,
                                parent_handle,
                                args->claim.file.data,
                                args->claim.file.len,
                                flags,
                                attr,
                                CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MODE |
                                CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME,
                                (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
                                (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
                                chimera_nfs4_open_at_complete,
                                req);
            break;
        case CLAIM_DELEGATE_CUR:
            /* RFC 7530 §16.16: open of a file the client already holds a
             * delegation on, identified by name within the current FH's
             * directory.  Treat like CLAIM_NULL using the name carried in
             * delegate_cur_info; the delegation the client cites must be its
             * own -- verified below -- so no recall is needed. */
            status = chimera_nfs4_validate_name(&args->claim.delegate_cur_info.file);
            if (status != NFS4_OK) {
                struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
                chimera_vfs_release(req->thread->vfs_thread, parent_handle);
                res->status = status;
                chimera_nfs4_open_complete(req, status);
                return;
            }

            status = chimera_nfs4_open_check_delegate_cur(req);
            if (status != NFS4_OK) {
                struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
                chimera_vfs_release(req->thread->vfs_thread, parent_handle);
                res->status = status;
                chimera_nfs4_open_complete(req, status);
                return;
            }

            if (args->openhow.opentype == OPEN4_NOCREATE) {
                struct nfs4_open_lookup_regular_ctx *ctx;

                ctx = xdr_dbuf_alloc_space(sizeof(*ctx), req->encoding->dbuf);
                chimera_nfs_abort_if(ctx == NULL, "Failed to allocate space");
                ctx->req     = req;
                ctx->attr    = attr;
                ctx->name    = args->claim.delegate_cur_info.file.data;
                ctx->namelen = args->claim.delegate_cur_info.file.len;
                ctx->flags   = flags;

                chimera_vfs_lookup_at(req->thread->vfs_thread, &req->cred,
                                      parent_handle,
                                      args->claim.delegate_cur_info.file.data,
                                      args->claim.delegate_cur_info.file.len,
                                      CHIMERA_VFS_ATTR_MODE,
                                      0,
                                      chimera_nfs4_open_lookup_regular_complete,
                                      ctx);
                return;
            }

            if (args->openhow.opentype == OPEN4_CREATE &&
                args->openhow.how.mode == UNCHECKED4) {
                struct nfs4_open_unchecked_ctx *ctx;

                ctx = xdr_dbuf_alloc_space(sizeof(*ctx), req->encoding->dbuf);
                chimera_nfs_abort_if(ctx == NULL, "Failed to allocate space");
                ctx->req     = req;
                ctx->attr    = attr;
                ctx->name    = args->claim.delegate_cur_info.file.data;
                ctx->namelen = args->claim.delegate_cur_info.file.len;
                ctx->flags   = flags;

                chimera_vfs_lookup_at(req->thread->vfs_thread, &req->cred,
                                      parent_handle,
                                      args->claim.delegate_cur_info.file.data,
                                      args->claim.delegate_cur_info.file.len,
                                      0,
                                      0,
                                      chimera_nfs4_open_unchecked_lookup_complete,
                                      ctx);
                return;
            }
            chimera_vfs_open_at(req->thread->vfs_thread, &req->cred,
                                parent_handle,
                                args->claim.delegate_cur_info.file.data,
                                args->claim.delegate_cur_info.file.len,
                                flags,
                                attr,
                                CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MODE |
                                CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME,
                                (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
                                (CHIMERA_VFS_ATTR_CHANGE | CHIMERA_VFS_ATTR_CTIME),
                                chimera_nfs4_open_at_complete,
                                req);
            break;
        case CLAIM_PREVIOUS:
            if (chimera_nfs4_open_reclaim_begin(req, flags)) {
                break; /* parked or ended: the reclaim opens the file */
            }
        /* No delegation to reclaim: open the file as CLAIM_FH does. */
        /* fall through */
        case CLAIM_FH:
        case CLAIM_DELEG_CUR_FH:
            /* CLAIM_DELEG_CUR_FH (RFC 8881 §18.16): the client is converting an
             * open it held under a delegation into concrete open state on the
             * server, identifying the file by the current filehandle (the
             * minorversion-1 analogue of CLAIM_DELEGATE_CUR, which carries a
             * name).  This is exactly an open-by-FH; the delegation-grant gate
             * already declines to hand out a *new* delegation for this claim, so
             * the client receives an ordinary open stateid it can then return
             * the delegation against.  A client issues this in response to a
             * CB_RECALL, so failing it (NFS4ERR_NOTSUPP) stalls the recall and
             * prevents a clean DELEGRETURN. */
            chimera_vfs_open(req->thread->vfs_thread, &req->cred,
                             req->fh, req->fhlen, "", 0, flags, NULL, 0,
                             chimera_nfs4_open_claim_fh_complete, req);
            break;
        default:
            /* CLAIM_DELEGATE_PREV (delegation reclaim across a client reboot)
             * and any unknown claim are not supported -- reject rather than
             * abort the server. */
        {
            struct OPEN4res *res = &req->res_compound.resarray[req->index].opopen;
            chimera_vfs_release(req->thread->vfs_thread, parent_handle);
            res->status = NFS4ERR_NOTSUPP;
            chimera_nfs4_open_complete(req, NFS4ERR_NOTSUPP);
        }
            return;
    } /* switch */

} /* chimera_nfs4_open_complete */

/*
 * OPEN of a named attribute (CLAIM_NULL with the current fh being a synthetic
 * named-attribute directory): create/open the named stream of that name on the
 * base file and install ordinary NFSv4 open state keyed on the stream fh.  No
 * delegation is offered for named attributes.
 */
static void
chimera_nfs4_open_attrdir_stream_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    struct chimera_vfs_attrs       *attr,
    void                           *private_data)
{
    struct nfs_request *req = private_data;
    struct OPEN4res    *res = &req->res_compound.resarray[req->index].opopen;
    uint8_t             base_fh[NFS4_FHSIZE];
    int                 base_fh_len;
    const uint8_t      *base;

    /* Release the base-file handle opened to reach the stream. */
    chimera_vfs_release(req->thread->vfs_thread, req->handle);
    req->handle = NULL;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    /* Capture the base fh (for the stream holder) before req->fh is overwritten
     * with the stream fh. */
    chimera_nfs4_attrdir_base(req->fh, req->fhlen, &base, &base_fh_len);
    memcpy(base_fh, base, base_fh_len);

    {
        uint32_t                 install_rflags = 0;
        nfsstat4                 err            = NFS4_OK;
        enum nfs4_install_result result;

        /* Capture the stream fh before install_state may release the handle. */
        memcpy(req->fh, oh->fh, oh->fh_len);
        req->fhlen = oh->fh_len;

        req->open_install_tail         = NFS4_OPEN_TAIL_STREAM;
        req->open_install_change_valid = false;
        res->resok4.cinfo.atomic       = 0;
        res->resok4.cinfo.before       = 0;
        res->resok4.cinfo.after        = 0;
        res->resok4.num_attrset        = 0;

        result = chimera_nfs4_open_install_state(req, oh, attr,
                                                 oh->r_created,
                                                 base_fh, base_fh_len,
                                                 &res->resok4.stateid,
                                                 &install_rflags, &err);
        if (result == NFS4_INSTALL_PENDING) {
            return;
        }
        if (result == NFS4_INSTALL_ERROR) {
            res->status = err;
            chimera_nfs4_open_complete(req, err);
            return;
        }

        /* Named attributes are never delegated. */
        chimera_nfs4_open_finish_installed(req, install_rflags);
    }
} /* chimera_nfs4_open_attrdir_stream_complete */

/*
 * The caller asked to create the attribute and may not, so it was opened
 * without creating it: one that exists is answered as any caller's create of it
 * is, and only one that does not is refused.
 */
static void
chimera_nfs4_open_attrdir_no_create_complete(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    struct chimera_vfs_attrs       *attr,
    void                           *private_data)
{
    struct nfs_request *req  = private_data;
    struct OPEN4args   *args = &req->args_compound->argarray[req->index].opopen;

    if (error_code == CHIMERA_VFS_ENOENT) {
        error_code = CHIMERA_VFS_EACCES;
    } else if (error_code == CHIMERA_VFS_OK &&
               args->openhow.how.mode != UNCHECKED4) {
        chimera_vfs_release(req->thread->vfs_thread, oh);
        oh         = NULL;
        error_code = CHIMERA_VFS_EEXIST;
    }

    chimera_nfs4_open_attrdir_stream_complete(error_code, oh, attr, req);
} /* chimera_nfs4_open_attrdir_no_create_complete */

static void
chimera_nfs4_open_attrdir_base_open_callback(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *handle,
    struct chimera_vfs_attrs       *attr,
    void                           *private_data)
{
    struct nfs_request                *req      = private_data;
    struct OPEN4args                  *args     = &req->args_compound->argarray[req->index].opopen;
    struct OPEN4res                   *res      = &req->res_compound.resarray[req->index].opopen;
    uint32_t                           flags    = 0;
    chimera_vfs_open_stream_callback_t complete = chimera_nfs4_open_attrdir_stream_complete;

    if (error_code != CHIMERA_VFS_OK) {
        res->status = chimera_nfs4_errno_to_nfsstat4(error_code);
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    req->handle = handle;

    if (args->openhow.opentype == OPEN4_CREATE) {
        if (chimera_nfs4_named_attr_gate(req, handle, attr,
                                         CHIMERA_ACE_WRITE_NAMED_ATTRS) ==
            CHIMERA_VFS_OK) {
            flags |= CHIMERA_VFS_OPEN_CREATE;
            if (args->openhow.how.mode == GUARDED4 ||
                args->openhow.how.mode == EXCLUSIVE4 ||
                args->openhow.how.mode == EXCLUSIVE4_1) {
                flags |= CHIMERA_VFS_OPEN_EXCLUSIVE;
            }
        } else {
            complete = chimera_nfs4_open_attrdir_no_create_complete;
        }
    }

    /* set_attr is NULL: a named-stream open must not stamp the base file's
    * mode/owner (memfs applies open_stream set_attr to the base inode). */
    chimera_vfs_open_stream(req->thread->vfs_thread, &req->cred,
                            handle,
                            args->claim.file.data, args->claim.file.len,
                            flags,
                            NULL,
                            CHIMERA_VFS_ATTR_MASK_STAT,
                            complete,
                            req);
} /* chimera_nfs4_open_attrdir_base_open_callback */

void
chimera_nfs4_open(
    struct chimera_server_nfs_thread *thread,
    struct nfs_request               *req,
    struct nfs_argop4                *argop,
    struct nfs_resop4                *resop)
{
    struct OPEN4args *args = &argop->opopen;
    struct OPEN4res  *res  = &resop->opopen;

    req->open_trunc_pending      = false;
    req->open_deleg              = NULL;
    req->open_reclaim            = false;
    req->open_reclaim_recall     = false;
    req->open_reclaim_flags      = 0;
    req->open_cover_token        = false;
    req->open_cover_no_deleg     = false;
    req->open_cover_change_valid = false;

    if (req->fhlen == 0) {
        res->status = NFS4ERR_NOFILEHANDLE;
        chimera_nfs4_open_complete(req, res->status);
        return;
    }

    /* RFC 7530 §9.1.7 entry-time seqid classification for the 4.0 path.
     * Done BEFORE any VFS work so a replay short-circuits without
     * re-executing the open.  On NEW, the resolved owner is stashed on
     * req for chimera_nfs4_open_complete to advance + cache the reply. */
    if (req->minorversion == 0) {
        struct nfs_client *client = NULL;
        nfsstat4           acc;

        /* A client record created under a Kerberos acceptor refuses requests
         * under another one.  Checked before the connection is
         * bound to the client below.  A missing record falls through to the
         * NFS4ERR_STALE_CLIENTID answer. */
        acc = nfs4_clientid_acceptor_status(&thread->shared->nfs4_shared_clients,
                                            args->owner.clientid,
                                            req->acceptor_principal);
        if (acc == NFS4ERR_WRONG_CRED) {
            res->status = acc;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        /* Resolve the client strictly by the OPEN owner's clientid.  The
         * connection may carry a stale or unrelated implicit session (e.g. a
         * prior confirmed client), so an unconfirmed/unknown clientid must not
         * be silently accepted just because the conn is bound. */
        if (req->session && req->session->client_unified &&
            req->session->client_unified->client_id == args->owner.clientid) {
            client = req->session->client_unified;
        } else {
            struct nfs4_session *found = nfs4_session_find_by_clientid(
                &thread->shared->nfs4_shared_clients,
                args->owner.clientid);

            if (found) {
                client = found->client_unified;
                /* NFSv4.0 only (this is the minorversion 0 branch): attach
                 * the client's implicit session to the connection.  Refusal
                 * (closing connection) leaves it unattached; this request
                 * still carries it. */
                (void) nfs4_conn_bind(thread, req->conn, found,
                                      NFS4_ASSOC_FORE);
                nfs4_request_set_session(req, found);
                /* Drop the +1 ref from find_by_clientid; the conn and the
                 * request each hold their own. */
                nfs4_session_put_for(found, NFS4_REF_CALLER);
            }
        }

        if (!client) {
            /* NFS4ERR_STALE_CLIENTID is in the no-advance set; we don't
             * touch any owner state. */
            res->status = NFS4ERR_STALE_CLIENTID;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }
        if (nfs_client_lease_cancelled(client)) {
            /* RFC 7530 §9.6.3.2: the lease was cancelled, so the clientid
             * answers NFS4ERR_EXPIRED until the client establishes a new
             * one.  Reviving it here handed the client stateids that its
             * OPEN_CONFIRM then found expired.  No owner state exists for a
             * cancelled client, so there is no seqid to advance. */
            res->status = NFS4ERR_EXPIRED;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        bool                   created;
        struct nfs_open_owner *owner = nfs_open_owner_find_or_create(
            client, args->owner.owner.data, args->owner.owner.len,
            &created);

        evpl_mutex_lock(&owner->lock);
        int                    cls = nfs4_owner_seqid_classify(owner->seqid, &owner->replay,
                                                               args->seqid);

        if (cls == NFS4_SEQID_REPLAY) {
            /* Return the cached reply.  Simplified replay (status, stateid
             * and rflags); cinfo and delegation are reconstructed as
             * zero/none.  Linux clients tolerate that since they re-fetch
             * attrs via GETATTR after OPEN.
             *
             * attrset is not something a GETATTR can recover: after an
             * exclusive create it tells the client which attributes hold the
             * verifier and must be reset with a SETATTR.  The resent request
             * is the original one, so rebuild it from the request exactly as
             * the original reply built it -- a lost reply re-answered with an
             * empty attrset leaves the file with the verifier as its times.
             *
             * rflags is replayed rather than zeroed: RFC 7530 §9.1.7 requires
             * the stored last response, and dropping OPEN4_RESULT_CONFIRM
             * (§16.18.5) tells a retransmitting client the opposite of what
             * the original reply said about its OPEN_CONFIRM obligation.
             *
             * A retransmit on the SAME connection is normally answered
             * byte-exact by the v4.0 reply cache before the compound is
             * even decoded (nfs4_v40_drc.c), so this branch is reached
             * only when the retransmit arrives on a new connection. */
            res->status                            = owner->replay.status;
            res->resok4.stateid                    = owner->replay.stateid;
            res->resok4.cinfo.atomic               = 0;
            res->resok4.cinfo.before               = 0;
            res->resok4.cinfo.after                = 0;
            res->resok4.rflags                     = owner->replay.rflags;
            res->resok4.num_attrset                = 0;
            res->resok4.delegation.delegation_type = OPEN_DELEGATE_NONE;
            if (res->status == NFS4_OK &&
                args->openhow.opentype == OPEN4_CREATE &&
                (args->openhow.how.mode == EXCLUSIVE4 ||
                 args->openhow.how.mode == EXCLUSIVE4_1)) {
                chimera_nfs4_open_excl_attrset(req, args, res);
            }
            evpl_mutex_unlock(&owner->lock);
            /* Early return before the borrow ref transfers to the request;
             * release it here. */
            nfs_open_owner_put(owner);
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        if (cls != NFS4_SEQID_NEW) {
            /* NFS4ERR_BAD_SEQID is in the no-advance set; do not touch
             * owner state. */
            evpl_mutex_unlock(&owner->lock);
            nfs_open_owner_put(owner);
            res->status = NFS4ERR_BAD_SEQID;
            chimera_nfs4_compound_complete(req, res->status);
            return;
        }

        evpl_mutex_unlock(&owner->lock);
        /* Transfer the find_or_create ref onto the request; dropped in
         * chimera_nfs4_open_complete. */
        req->open_4_0_owner = owner;
    }

    /* Gate OPEN during recovery.  Two distinct rules apply:
     *
     *   1. Server-reboot grace window (nfs_recovery_op_check): non-reclaim
     *      OPENs are refused while in_grace, and CLAIM_PREVIOUS reclaims are
     *      refused outside it, whatever the backend: share reservations
     *      conflict both ways, so any open served during grace could
     *      conflict with a reclaim not made yet.  Recovery records are
     *      persisted to the KV store
     *      (nfs4_recovery.c), so in_grace reflects a real post-restart grace
     *      period.
     *
     *   2. Per-client reclaim completion (RFC 8881 §18.51.3): once a 4.1+
     *      client establishes a new client ID it MUST send RECLAIM_COMPLETE
     *      before performing any non-reclaim locking operation.  Until it does,
     *      a non-reclaim OPEN is refused with NFS4ERR_GRACE.  Symmetrically,
     *      once it has sent RECLAIM_COMPLETE the client may no longer reclaim:
     *      a further CLAIM_PREVIOUS is NFS4ERR_NO_GRACE even while the
     *      server-wide window is still open for other clients.  This is a
     *      per-client obligation independent of the server-wide grace window,
     *      so it is enforced whether or not in_grace is set. */
    {
        bool     is_reclaim = (args->claim.claim == CLAIM_PREVIOUS);
        nfsstat4 g_status   = chimera_nfs4_grace_check(
            req,
            req->session ? req->session->client_unified : NULL,
            NFS_RECOVERY_OP_OPEN,
            is_reclaim);

        if (g_status != NFS4_OK) {
            res->status = g_status;
            chimera_nfs4_open_complete(req, g_status);
            return;
        }

        if (req->minorversion > 0 && req->session) {
            bool done = nfs4_client_reclaim_complete(
                &thread->shared->nfs4_shared_clients,
                req->session->nfs4_session_clientid);

            if (is_reclaim && done) {
                res->status = NFS4ERR_NO_GRACE;
                chimera_nfs4_open_complete(req, res->status);
                return;
            }

            /* A failed-over client known to have completed reclaim before is
             * not held back for a second RECLAIM_COMPLETE
             * (nfs4_client_recovered). */
            if (!is_reclaim && !done &&
                nfs4_client_needs_reclaim_complete(
                    &thread->shared->nfs4_shared_clients,
                    req->session->nfs4_session_clientid)) {
                res->status = NFS4ERR_GRACE;
                chimera_nfs4_open_complete(req, res->status);
                return;
            }
        }
    }

    /* OPEN of a named attribute: the current fh is a synthetic named-attribute
     * directory and the claim names the attribute.  Only CLAIM_NULL is defined
     * inside a named-attr directory. */
    if (chimera_nfs4_fh_is_attrdir(req->fh, req->fhlen)) {
        if (args->claim.claim != CLAIM_NULL) {
            res->status = NFS4ERR_NOTSUPP;
            chimera_nfs4_open_complete(req, res->status);
            return;
        }

        chimera_nfs4_attrdir_open(req, 0, CHIMERA_ACE_READ_NAMED_ATTRS,
                                  chimera_nfs4_open_attrdir_base_open_callback,
                                  req);
        return;
    }

    chimera_vfs_open_fh(thread->vfs_thread, &req->cred,
                        req->fh,
                        req->fhlen,
                        CHIMERA_VFS_OPEN_INFERRED | CHIMERA_VFS_OPEN_PATH | CHIMERA_VFS_OPEN_DIRECTORY,
                        chimera_nfs4_open_parent_complete,
                        req);
} /* chimera_nfs4_open */
