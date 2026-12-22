// SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The SMB server's half of the LSARPC lookups: naming a SID or a name by the
 * rules of smb_lsarpc_names.c, and asking the identity resolver what the
 * caches cannot answer while the request waits.
 *
 * The lookup stubs (smb_lsarpc.c) run once over a request.  When anything in
 * it misses the caches, the stub leaves its call pending and the misses are
 * resolved; then the stub runs again, each miss answered from its record.  No
 * libdcerpc header is included here (smb_rpc_host.h).
 */

#include "smb_lsarpc.h"
#include "smb_lsarpc_names.h"
#include "smb_async_interim.h"
#include "smb_pipe.h"
#include "smb_rpc_pipe.h"
#include "vfs/vfs_user_cache.h"
#include "common/ratelimit.h"

/* At most this many distinct misses of one request go to the resolver; the
 * rest get what the caches say (the fallback answer, or unmapped). */
#define CHIMERA_SMB_LSARPC_MAX_MISSES 64

/* At most this many lookups of one connection wait on the resolver at once
 * (conn->lsarpc_parked).  Each holds its pending (about 55 KB), its request and
 * up to CHIMERA_SMB_LSARPC_MAX_MISSES jobs on the resolver queue
 * every connection shares; one past the bound asks the resolver nothing and
 * gets what the caches say. */
#define CHIMERA_SMB_LSARPC_MAX_PARKED 16

/* One distinct miss of a request, and the resolver's answer to it. */
struct chimera_smb_lsarpc_miss_rec {
    struct chimera_smb_lsa_miss        miss;
    struct chimera_smb_lsa_resolved    resolved;
    struct chimera_smb_lsarpc_pending *pending;   /* back pointer for the callback */
};

/*
 * A lookup's resolve round.  Pass 1 allocates it at the first miss.  It is
 * freed when the call is finished -- after pass 2, or once the connection
 * turns out to be gone -- except when the session closed first: the call is
 * then finished early, and the last answer frees the round (see `request`).
 * Only the request's own thread touches it: the resolver calls back there.
 */
struct chimera_smb_lsarpc_pending {
    /* NULL once the call was finished ahead of its answers because its
     * session was closing (chimera_smb_lsarpc_session_closing): the answers
     * still come, and the last one only frees this. */
    struct chimera_smb_request        *request;
    struct chimera_server_smb_shared  *shared;
    /* The call on the pipe that the round will answer; NULL once finished or
     * dropped. */
    struct dcerpc_server_call         *call;
    int                                outstanding; /* guard-counted join      */
    /* Set once chimera_smb_lsarpc_resolve returned ASYNC: the last answer then finishes
     * the call, or only frees this.  The async credit and the parked slot
     * taken at that point are given back by chimera_smb_lsarpc_unpark, which
     * leaves this set. */
    int                                parked;
    /* On conn->lsarpc_pending while parked on a live connection. */
    struct chimera_smb_lsarpc_pending *prev;
    struct chimera_smb_lsarpc_pending *next;
    int                                nmiss;
    int                                over_cap;    /* misses the cap left out */
    struct chimera_smb_lsarpc_miss_rec miss[CHIMERA_SMB_LSARPC_MAX_MISSES];
};

/* How often a lookup that fell back to the caches is reported: these come in
 * floods, from a client walking a large ACL or while winbind is down. */
#define CHIMERA_SMB_LSARPC_REPORT_NS (10ULL * 1000000000ULL)

/* Where this server's lookups find names. */
static void
chimera_smb_lsarpc_naming(
    const struct chimera_server_smb_shared *shared,
    struct chimera_smb_lsa_naming          *naming)
{
    naming->user_cache    = shared->vfs->vfs_user_cache;
    naming->account_cache = shared->account_cache;
    /* With winbind, the domain the host is joined to: winbind resolves a
     * name only under the domain it knows it by, and the configured
     * winbind_domain is optional and only a fallback for that one (it is
     * what server_identity holds when winbind could not say). */
    naming->fallback_domain = chimera_smb_lsa_fallback_domain(
        shared->config.auth.winbind_enabled ?
        shared->config.auth.server_identity.netbios_domain : NULL,
        shared->config.auth.winbind_domain);
} /* chimera_smb_lsarpc_naming */

/* The round's record of `miss`, or NULL when it has none (past the cap). */
static struct chimera_smb_lsarpc_miss_rec *
chimera_smb_lsarpc_find_miss(
    struct chimera_smb_lsarpc_pending *pending,
    const struct chimera_smb_lsa_miss *miss)
{
    struct chimera_smb_lsarpc_miss_rec *rec;
    int                                 i;

    if (!pending) {
        return NULL;
    }

    for (i = 0; i < pending->nmiss; i++) {
        rec = &pending->miss[i];
        if (rec->miss.key == miss->key && rec->miss.id == miss->id &&
            strcmp(rec->miss.input, miss->input) == 0) {
            return rec;
        }
    }
    return NULL;
} /* chimera_smb_lsarpc_find_miss */

/* Pass 1: note a miss for the resolve round, once per distinct question and
 * for at most CHIMERA_SMB_LSARPC_MAX_MISSES of them; the ones past that are
 * counted, each time they come up, for the report.  Out of memory, there is
 * no round and the entry stays unmapped. */
static void
chimera_smb_lsarpc_record_miss(
    struct chimera_smb_rpc_host       *host,
    const struct chimera_smb_lsa_miss *miss)
{
    struct chimera_smb_lsarpc_pending  *pending = host->pass.pending;
    struct chimera_smb_lsarpc_miss_rec *rec;

    if (!pending) {
        pending = calloc(1, sizeof(*pending));
        if (!pending) {
            static struct chimera_ratelimit rl;
            uint64_t                        held_back;

            if (chimera_ratelimit_allow(&rl, CHIMERA_SMB_LSARPC_REPORT_NS,
                                        &held_back)) {
                chimera_smb_error("LSA lookup: out of memory for a resolve "
                                  "round; answering from the caches (%" PRIu64
                                  " more since the last report)", held_back);
            }
            return;
        }
        pending->shared    = host->shared;
        host->pass.pending = pending;
    }

    if (chimera_smb_lsarpc_find_miss(pending, miss)) {
        return;
    }

    if (pending->nmiss == CHIMERA_SMB_LSARPC_MAX_MISSES) {
        pending->over_cap++;
        return;
    }

    rec          = &pending->miss[pending->nmiss++];
    rec->miss    = *miss;
    rec->pending = pending;
} /* chimera_smb_lsarpc_record_miss */

/* chimera_smb_lsa_lookup_sid or chimera_smb_lsa_lookup_name. */
typedef enum chimera_smb_lsa_rc (*chimera_smb_lsarpc_lookup_t)(
    const struct chimera_smb_lsa_naming *naming,
    const char *input,
    int may_resolve,
    const struct chimera_smb_lsa_resolved *resolved,
    struct chimera_vfs_identity_account *out,
    struct chimera_smb_lsa_miss *miss);

/* Look one SID / name up for this run of the stub, the one place lookups
 * happen.  Pass 1 records a miss and answers it unmapped (a reply that is
 * never sent once anything missed); pass 2 asks the caches first and answers a
 * miss from its record -- the fallback when the cap left it out. */
static enum chimera_smb_lsa_rc
chimera_smb_lsarpc_lookup(
    struct chimera_smb_rpc_host         *host,
    chimera_smb_lsarpc_lookup_t          lookup,
    const char                          *input,
    struct chimera_vfs_identity_account *out)
{
    struct chimera_smb_lsarpc_pass     *pass = &host->pass;
    struct chimera_smb_lsarpc_miss_rec *rec;
    struct chimera_smb_lsa_naming       naming;
    struct chimera_smb_lsa_miss         miss;
    enum chimera_smb_lsa_rc             rc;

    chimera_smb_lsarpc_naming(host->shared, &naming);

    /* In the final pass may_resolve is 1 here only so that the lookup reports
     * the miss pass 1 recorded, which is how its record is found: nothing is
     * asked. */
    rc = lookup(&naming, input, pass->final || pass->may_resolve, NULL, out, &miss);

    if (rc != CHIMERA_SMB_LSA_MISS) {
        return rc;
    }

    if (pass->final) {
        rec = chimera_smb_lsarpc_find_miss(pass->pending, &miss);
        return lookup(&naming, input, 0, rec ? &rec->resolved : NULL, out, &miss);
    }

    if (host->created) {
        /* Another call of this write is waiting; this one does not. */
        pass->over++;
        return lookup(&naming, input, 0, NULL, out, &miss);
    }

    chimera_smb_lsarpc_record_miss(host, &miss);
    return CHIMERA_SMB_LSA_UNMAPPED;
} /* chimera_smb_lsarpc_lookup */

/* Copy an account string for the reply.  winbind's names are in its unix
 * charset and a local record's in whatever its source used, so neither has to
 * be UTF-8, and one string that is not would fail the whole reply: returns -1
 * for it.  A last sequence the terminator cuts short, which a name cut at a
 * byte limit can end in, is dropped. */
static int
chimera_smb_lsarpc_copy_utf8(
    char       *dst,
    size_t      dstlen,
    const char *src)
{
    const uint8_t *s = (const uint8_t *) src;
    size_t         off = 0, len, i;
    uint32_t       cp;

    while (s[off]) {
        if (s[off] < 0x80) {
            len = 1;
            cp  = s[off];
        } else if ((s[off] & 0xe0) == 0xc0) {
            len = 2;
            cp  = s[off] & 0x1f;
        } else if ((s[off] & 0xf0) == 0xe0) {
            len = 3;
            cp  = s[off] & 0x0f;
        } else if ((s[off] & 0xf8) == 0xf0) {
            len = 4;
            cp  = s[off] & 0x07;
        } else {
            return -1;
        }

        for (i = 1; i < len; i++) {
            if (!s[off + i]) {
                goto out;    /* cut short by the terminator */
            }
            if ((s[off + i] & 0xc0) != 0x80) {
                return -1;
            }
            cp = (cp << 6) | (s[off + i] & 0x3f);
        }

        /* Overlong forms, surrogates, and past the last code point. */
        if ((len == 2 && cp < 0x80) || (len == 3 && cp < 0x800) ||
            (len == 4 && cp < 0x10000) || cp > 0x10ffff ||
            (cp >= 0xd800 && cp <= 0xdfff)) {
            return -1;
        }

        off += len;
    }

 out:
    if (off >= dstlen) {
        return -1;
    }

    memcpy(dst, src, off);
    dst[off] = '\0';
    return 0;
} /* chimera_smb_lsarpc_copy_utf8 */

static int
chimera_smb_lsarpc_lookup_account(
    struct chimera_smb_rpc_host    *host,
    chimera_smb_lsarpc_lookup_t     lookup,
    const char                     *input,
    struct chimera_smb_rpc_account *out)
{
    struct chimera_vfs_identity_account acct;

    if (chimera_smb_lsarpc_lookup(host, lookup, input, &acct) != CHIMERA_SMB_LSA_MAPPED) {
        return -1;
    }

    out->type = acct.sid_type;

    if (chimera_smb_lsarpc_copy_utf8(out->name, sizeof(out->name), acct.name) != 0 ||
        chimera_smb_lsarpc_copy_utf8(out->domain, sizeof(out->domain), acct.domain) != 0 ||
        chimera_smb_lsarpc_copy_utf8(out->sid, sizeof(out->sid), acct.sid) != 0) {
        return -1;
    }

    return 0;
} /* chimera_smb_lsarpc_lookup_account */

/* ---- smb_rpc_host.h (called with the pipe's lock held) ---- */

int
chimera_smb_rpc_host_lsa_lookup_sid(
    struct chimera_smb_rpc_host    *host,
    const char                     *sid,
    struct chimera_smb_rpc_account *out)
{
    return chimera_smb_lsarpc_lookup_account(host, chimera_smb_lsa_lookup_sid, sid, out);
} /* chimera_smb_rpc_host_lsa_lookup_sid */

int
chimera_smb_rpc_host_lsa_lookup_name(
    struct chimera_smb_rpc_host    *host,
    const char                     *name,
    struct chimera_smb_rpc_account *out)
{
    return chimera_smb_lsarpc_lookup_account(host, chimera_smb_lsa_lookup_name, name, out);
} /* chimera_smb_rpc_host_lsa_lookup_name */

void
chimera_smb_rpc_host_lsa_begin(
    struct chimera_smb_rpc_host *host,
    struct dcerpc_server_call   *call)
{
    memset(&host->pass, 0, sizeof(host->pass));

    if (host->rerun && host->rerun->call == call) {
        host->pass.final   = 1;
        host->pass.pending = host->rerun;
    } else {
        host->pass.may_resolve = host->may_resolve;
    }
} /* chimera_smb_rpc_host_lsa_begin */

int
chimera_smb_rpc_host_lsa_end(
    struct chimera_smb_rpc_host *host,
    struct dcerpc_server_call   *call,
    int                          failed)
{
    struct chimera_smb_lsarpc_pending *pending = host->pass.pending;

    host->pass.pending = NULL;

    if (host->pass.final) {
        return 0;
    }

    if (host->pass.over) {
        static struct chimera_ratelimit rl;
        uint64_t                        held_back;

        if (chimera_ratelimit_allow(&rl, CHIMERA_SMB_LSARPC_REPORT_NS, &held_back)) {
            chimera_smb_info("LSA lookup: another lookup of the same write is "
                             "waiting; answering %d miss(es) from the caches "
                             "(%" PRIu64 " more request(s) since the last report)",
                             host->pass.over, held_back);
        }
    }

    if (!pending) {
        return 0;
    }

    /* Pass 1 ran out of memory.  Its loop stopped there, so the misses it
     * noted are only those of the names before that point: a pass 2 would
     * answer the rest from the caches alone, as unmapped.  The fault is the
     * reply. */
    if (failed) {
        free(pending);
        return 0;
    }

    pending->call = call;
    host->created = pending;
    return 1;
} /* chimera_smb_rpc_host_lsa_end */

/* ---- the resolve round ---- */

void
chimera_smb_lsarpc_pending_drop(struct chimera_smb_lsarpc_pending *pending)
{
    chimera_smb_rpc_state_drop(pending->call);
    free(pending);
} /* chimera_smb_lsarpc_pending_drop */

/* The request is finished without an answer: free its call.  The pipe is
 * still there, the request holds its open. */
static void
chimera_smb_lsarpc_abandon(
    struct chimera_smb_lsarpc_pending *pending,
    struct chimera_smb_request        *request)
{
    struct chimera_smb_rpc_pipe *pipe = request->pipe.open_file->rpc_pipe;

    evpl_mutex_lock(&pipe->lock);
    chimera_smb_rpc_state_drop(pending->call);
    pending->call = NULL;
    evpl_mutex_unlock(&pipe->lock);
} /* chimera_smb_lsarpc_abandon */

/* Say, before pass 2, what of this round is answered from the caches for
 * want of a resolver answer: the misses past the cap, and the questions the
 * identity service could not take.  To the client these read exactly like an
 * account that does not exist, so this is the only trace they leave. */
static void
chimera_smb_lsarpc_report_round(const struct chimera_smb_lsarpc_pending *pending)
{
    static struct chimera_ratelimit rl_cap, rl_down;
    uint64_t                        held_back;
    int                             i, down = 0;

    for (i = 0; i < pending->nmiss; i++) {
        if (pending->miss[i].resolved.status == CHIMERA_VFS_IDENTITY_UNAVAILABLE) {
            down++;
        }
    }

    if (down &&
        chimera_ratelimit_allow(&rl_down, CHIMERA_SMB_LSARPC_REPORT_NS,
                                &held_back)) {
        chimera_smb_error("LSA lookup: the identity service could not answer "
                          "%d of %d question(s); answering those from the "
                          "caches (%" PRIu64 " more request(s) since the last "
                          "report)", down, pending->nmiss, held_back);
    }

    if (pending->over_cap &&
        chimera_ratelimit_allow(&rl_cap, CHIMERA_SMB_LSARPC_REPORT_NS,
                                &held_back)) {
        chimera_smb_info("LSA lookup: one request resolves %d names; %d more "
                         "miss(es) are answered from the caches (%" PRIu64
                         " more request(s) since the last report)",
                         CHIMERA_SMB_LSARPC_MAX_MISSES, pending->over_cap,
                         held_back);
    }
} /* chimera_smb_lsarpc_report_round */

/* Pass 2: run the stub again, each miss answered from its record.  Leaves the
 * reply -- or a fault, when it cannot be built -- on the pipe. */
static void
chimera_smb_lsarpc_final_pass(struct chimera_smb_lsarpc_pending *pending)
{
    struct chimera_smb_request  *request = pending->request;
    struct chimera_smb_rpc_pipe *pipe    = request->pipe.open_file->rpc_pipe;

    chimera_smb_lsarpc_report_round(pending);

    evpl_mutex_lock(&pipe->lock);
    pipe->host.session = request->session_handle->session;
    pipe->host.rerun   = pending;
    chimera_smb_rpc_state_rerun(pending->call);
    pending->call      = NULL;
    pipe->host.rerun   = NULL;
    pipe->host.session = NULL;
    evpl_mutex_unlock(&pipe->lock);
} /* chimera_smb_lsarpc_final_pass */

/* Take a parked call off its live connection: give back its async credit and
 * its parked slot, and unlink it. */
static void
chimera_smb_lsarpc_unpark(
    struct chimera_smb_conn           *conn,
    struct chimera_smb_lsarpc_pending *pending)
{
    if (conn->async_outstanding) {
        conn->async_outstanding--;
    }
    if (conn->lsarpc_parked) {
        conn->lsarpc_parked--;
    }
    DL_DELETE(conn->lsarpc_pending, pending);
} /* chimera_smb_lsarpc_unpark */

/*
 * A session has been taken off a live connection (LOGOFF, a SESSION_SETUP
 * that tears the session down) by chimera_smb_conn_remove_session_handle.
 * Every call of it still parked here is failed now, while the session can
 * still sign or encrypt the reply: once the session handle is gone, the
 * request has nothing left to complete under.  The resolver round cannot be
 * called off, so its record stays behind, detached from the request, until
 * the last answer comes and frees it.
 *
 * Finishing a call runs on the rest of its compound.  A request of this
 * session there is refused, its handle being off the connection, so none can
 * park behind this sweep; one of another session can park a lookup of its
 * own, so the list is searched again from its head after each one.
 */
void
chimera_smb_lsarpc_session_closing(
    struct chimera_smb_conn           *conn,
    struct chimera_smb_session_handle *session_handle)
{
    struct chimera_smb_lsarpc_pending *pending;
    struct chimera_smb_request        *request;

    for (;;) {
        DL_FOREACH(conn->lsarpc_pending, pending)
        {
            if (pending->request &&
                pending->request->session_handle == session_handle) {
                break;
            }
        }
        if (!pending) {
            return;
        }

        request = pending->request;
        chimera_smb_lsarpc_unpark(conn, pending);
        chimera_smb_lsarpc_abandon(pending, request);
        pending->request = NULL;
        chimera_smb_pipe_call_finish(request, SMB2_STATUS_INTERNAL_ERROR);
    }
} /* chimera_smb_lsarpc_session_closing */

/*
 * The last answer of a parked round is in.  Unless the connection went away
 * while the request waited, give back its async credit and its parked slot,
 * and reply through pass 2.  A connection that is gone was drained by
 * chimera_smb_conn_free, which also zeroed its async count, and may already
 * serve another client: this code touches neither the connection nor its
 * counts, and fails the call -- the compound drops the reply.  (The
 * completion that follows still reads request->session_handle, as every async
 * completion that outlives its connection does.)  A call whose session was
 * closing was already finished by chimera_smb_lsarpc_session_closing, and
 * only its record is left to free.  Either way the pipe call is finished
 * exactly once.
 */
static void
chimera_smb_lsarpc_parked_finish(struct chimera_smb_lsarpc_pending *pending)
{
    struct chimera_smb_request  *request = pending->request;
    struct chimera_smb_compound *compound;
    struct chimera_smb_conn     *conn;

    if (!request) {
        free(pending);
        return;
    }

    compound = request->compound;
    conn     = compound->conn;

    if (conn->generation != compound->conn_generation) {
        chimera_smb_lsarpc_abandon(pending, request);
        free(pending);
        chimera_smb_pipe_call_finish(request, SMB2_STATUS_INTERNAL_ERROR);
        return;
    }

    chimera_smb_lsarpc_unpark(conn, pending);

    chimera_smb_lsarpc_final_pass(pending);
    free(pending);
    chimera_smb_pipe_call_finish(request, SMB2_STATUS_SUCCESS);
} /* chimera_smb_lsarpc_parked_finish */

/* One resolver answer: keep it for pass 2 (an account answer also goes into
 * the account cache, under the name as asked too -- the qualified form
 * lookup_name builds), then count the round down.
 * Runs on the request's thread, inline from chimera_smb_lsarpc_resolve or
 * later. */
static void
chimera_smb_lsarpc_resolve_cb(
    enum chimera_vfs_identity_status          status,
    const struct chimera_vfs_identity_result *result,
    void                                     *private_data)
{
    struct chimera_smb_lsarpc_miss_rec *rec     = private_data;
    struct chimera_smb_lsarpc_pending  *pending = rec->pending;
    struct chimera_server_smb_shared   *shared  = pending->shared;

    rec->resolved.status = status;

    if (status == CHIMERA_VFS_IDENTITY_OK) {
        chimera_smb_lsa_account_from_result(rec->miss.key, rec->miss.input,
                                            result, &rec->resolved.account);

        if (shared->account_cache &&
            chimera_vfs_identity_key_is_account(rec->miss.key)) {
            chimera_smb_account_cache_put(
                shared->account_cache, &rec->resolved.account,
                rec->miss.key == CHIMERA_VFS_IDENTITY_NAME_TO_ACCOUNT ?
                rec->miss.input : NULL);
        }
    }

    if (--pending->outstanding == 0 && pending->parked) {
        chimera_smb_lsarpc_parked_finish(pending);
    }
} /* chimera_smb_lsarpc_resolve_cb */

/*
 * Resolve pass 1's misses, then reply: at once when every answer came back
 * inline, else park the call (CHIMERA_SMB_PIPE_ASYNC) behind an interim until
 * the last one comes, with no deadline of its own -- the resolver calls back
 * once its handlers return, so the wait is as long as theirs.  A
 * call that could not park -- its connection already gone (a guard only:
 * chimera_smb_compound_advance does not run a request then), no async credit
 * free (the ceiling a blocking pipe READ uses), or
 * CHIMERA_SMB_LSARPC_MAX_PARKED lookups already parked on the connection --
 * asks the resolver nothing: pass 2 runs at once with no
 * record, so every miss gets what the caches say, as on a null session.  An
 * SMB2 CANCEL of a parked call is absorbed (smb_proc_cancel.c): the round
 * cannot be called off, so the lookup completes when it ends.
 */
int
chimera_smb_lsarpc_resolve(
    struct chimera_smb_request        *request,
    struct chimera_smb_lsarpc_pending *pending)
{
    struct chimera_server_smb_thread   *thread = request->compound->thread;
    struct chimera_smb_conn            *conn   = request->compound->conn;
    struct chimera_smb_lsarpc_miss_rec *rec;
    int                                 i;

    pending->request = request;

    /* Decided before any question is asked: an answer that does not come
     * back inline can only be waited for in a parked call. */
    if (conn->generation != request->compound->conn_generation ||
        conn->async_outstanding >=
        (uint32_t) thread->shared->config.smb2_max_async_credits - 1 ||
        conn->lsarpc_parked >= CHIMERA_SMB_LSARPC_MAX_PARKED) {
        static struct chimera_ratelimit rl;
        uint64_t                        held_back;

        /* A connection that is gone has no one left to tell. */
        if (conn->generation == request->compound->conn_generation &&
            chimera_ratelimit_allow(&rl, CHIMERA_SMB_LSARPC_REPORT_NS,
                                    &held_back)) {
            chimera_smb_info("LSA lookup: not waiting on the identity service "
                             "(%u lookup(s) waiting and %u async request(s) "
                             "outstanding on the connection); answering %d "
                             "miss(es) from the caches (%" PRIu64 " more "
                             "request(s) since the last report)",
                             conn->lsarpc_parked, conn->async_outstanding,
                             pending->nmiss + pending->over_cap, held_back);
        }
        pending->nmiss    = 0;
        pending->over_cap = 0;
        chimera_smb_lsarpc_final_pass(pending);
        free(pending);
        return 0;
    }

    /* The guard keeps an answer that comes back inline from ending the round
     * before every question is asked. */
    pending->outstanding = 1;

    for (i = 0; i < pending->nmiss; i++) {
        rec = &pending->miss[i];
        pending->outstanding++;
        chimera_vfs_identity_resolve(thread->vfs_thread, rec->miss.key,
                                     rec->miss.id, rec->miss.input,
                                     chimera_smb_lsarpc_resolve_cb, rec);
    }

    if (--pending->outstanding == 0) {
        chimera_smb_lsarpc_final_pass(pending);
        free(pending);
        return 0;
    }

    conn->async_outstanding++;
    conn->lsarpc_parked++;
    DL_APPEND(conn->lsarpc_pending, pending);
    chimera_smb_async_interim_begin(request);

    pending->parked = 1;
    return CHIMERA_SMB_PIPE_ASYNC;
} /* chimera_smb_lsarpc_resolve */
