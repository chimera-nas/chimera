// SPDX-FileCopyrightText: 2026-2027 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Cache records and the token with data bits only, at the VFS level.  A test
 * backend, "recordmod", is memfs except that it arbitrates the token and the
 * cache record itself, in one table shared by every VFS instance in the
 * process.  A VFS instance is a node.  On a conflict it answers "waiting for a
 * recall" and counts a recall request against each holder; it calls the
 * holder's recall callback only when the holder passed one.
 */

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef _WIN32
#include "common/platform.h"
#else  /* ifdef _WIN32 */
#include <unistd.h>
#endif /* ifdef _WIN32 */
#undef NDEBUG
#include <assert.h>

#include "evpl/evpl.h"
#include "vfs/vfs.h"
#include "common/misc.h"
#include "common/test_host.h"
#include "common/thread.h"
#include "vfs/vfs_attr_cache.h"
#include "vfs/vfs_claim.h"
#include "vfs/vfs_claim_internal.h"
#include "vfs/vfs_claim_metrics.h"
#include "vfs/vfs_internal.h"
#include "vfs/vfs_procs.h"
#include "vfs/vfs_release.h"
#include "vfs/sdk/vfs_attrs.h"
#include "vfs/sdk/vfs_cred.h"
#include "vfs/sdk/vfs_error.h"
#include "vfs/sdk/vfs_fh_magic.h"
#include "vfs/sdk/vfs_module.h"
#include "vfs/sdk/vfs_request.h"
#include "common/logging.h"
#include "common/macros.h"
#include "prometheus-c.h"

#define CHECK(cond, name)                                                       \
        do {                                                                    \
            if (!(cond)) {                                                      \
                fprintf(stderr, "  FAIL: %s (%s:%d)\n", name, __FILE__, __LINE__); \
                abort();                                                        \
            }                                                                   \
            fprintf(stderr, "  PASS: %s\n", name);                              \
        } while (0)

extern struct chimera_vfs_module vfs_memfs;

/* ---- the arbiter -------------------------------------------------------- */

#define ARB_MAX_NODES  4
#define ARB_MAX_TOKENS 16
#define ARB_NKLASSES   (CHIMERA_VFS_CLAIM_KLASS_SHARE + 1)

struct arb_token {
    uint64_t                   token;    /* 0 = free slot */
    int                        node;
    uint8_t                    klass;
    uint8_t                    used; /* bits held: R|W for a token, CR|CW for a record, R|W access for share */
    uint8_t                    deny; /* SHARE only: the record's deny mask */
    struct chimera_claim_owner owner;
    uint64_t                   session_id;
    uint32_t                   keep_ms;
    uint8_t                    flags;
    int                        recalls;  /* recall requests made against this holder */
    void                       (*recall_cb)(
        void *,
        const uint8_t *,
        uint8_t,
        uint64_t,
        uint64_t,
        uint8_t);
    void                      *recall_arg;
    uint8_t                    fh[CHIMERA_VFS_FH_SIZE];
    uint8_t                    fh_len;
    uint64_t                   fh_hash;
};

struct arb_node_stats {
    void            *vfs;
    int              acquires[ARB_NKLASSES]; /* indexed by klass */
    int              releases[ARB_NKLASSES];
    int              session_ends;
    int              reclaim_dones;
    int              recalled;      /* recalls made against this node, kept after its token is gone */
    uint64_t         last_session_end;
    uint64_t         last_reclaim_done;
    /* The distinct files the node asked the token for. */
    int              n_token_fhs;
    uint8_t          token_fh[4][CHIMERA_VFS_FH_SIZE];
    uint8_t          token_fh_len[4];
    /* The fields of the most recent record acquire. */
    uint64_t         rec_session_id;
    uint32_t         rec_keep_ms;
    uint8_t          rec_flags;
    uint64_t         rec_owner_session_id;
    uint8_t          rec_exclusive;
    uint8_t          rec_used;
    /* The VFS thread of the most recent record acquire, and the thread it
     * ran on. */
    void            *rec_thread;
    evpl_thread_id_t rec_ran_on;
};

static struct {
    evpl_mutex_t          lock;
    struct arb_token      t[ARB_MAX_TOKENS];
    struct arb_node_stats node[ARB_MAX_NODES];
    int                   n_nodes;
    int                   op_lookups;  /* LOOKUP_AT requests that reached the backend */
    int                   op_getattrs; /* GETATTR requests that reached the backend */
    int                   op_writes;   /* WRITE requests that reached the backend */
    int                   refuse;     /* bit per klass: answer REFUSED */
    int                   refuse_share_once; /* refuse the next share acquire, then clear */
    int                   fail;       /* bit per klass: complete with the error fail_status */
    int                   fail_status;
    int                   wait_on;    /* bit per klass: answer WAITING, grant nothing */
    int                   recall_on_grant; /* bit per klass: call the holder's own recall callback right after the grant */
    int                   release_fail; /* share releases left to fail with release_status; -1: every one */
    int                   release_status;
    int                   share_no_token; /* share records answer token 0 and are released by owner */
    int                   share_by_session; /* share records of one claim session do not conflict */
    uint64_t              next_token;
} arb = { .lock = EVPL_MUTEX_INITIALIZER, .next_token = 1000 };

/* A test hook run at the start of every record acquire, outside the arbiter's
 * lock: lets a test change the world while the backend is deciding. */
static void                        ( *arb_on_record )(
    void *);
static void                       *arb_on_record_arg;

/* The same for the next token (aggregate) acquire. */

/* When set, the next record acquire makes its recall calls and then keeps the
 * request instead of completing it: the test completes it later, so the
 * completion arrives after the service thread has run. */
static bool                        arb_defer_next;
static struct chimera_vfs_request *arb_deferred;

/* Like arb_defer_next, for the next aggregate/record release: the token
 * table update happens at once, but the completion is held for the test to
 * fire later, so a request that parks while the release is in flight can be
 * observed. */
static bool                        arb_defer_release_next;
static struct chimera_vfs_request *arb_deferred_release;

/* Hold the next share acquire (1) or release (2) before the arbiter looks at
 * it: its table changes only when the test lets it go. */
static int                         arb_hold_share_next;
static struct chimera_vfs_request *arb_held_share;

/* Hold this many range releases; the test lets each go by index. */
static int                         arb_hold_ranges;
static struct chimera_vfs_request *arb_held_range[4];
static int                         arb_n_held_range;

/* Which klasses the deferral holds back: a bit per CHIMERA_VFS_CLAIM_KLASS_*.
 * The default is the record, so every test that defers one behaves as before. */
#define ARB_DEFER_DEFAULT_MASK (1 << CHIMERA_VFS_CLAIM_KLASS_RECORD)
static int                         arb_defer_klass_mask = ARB_DEFER_DEFAULT_MASK;

static void
arb_reset(void)
{
    evpl_mutex_lock(&arb.lock);
    memset(arb.t, 0, sizeof(arb.t));
    memset(arb.node, 0, sizeof(arb.node));
    arb.n_nodes            = 0;
    arb.op_lookups         = 0;
    arb.op_getattrs        = 0;
    arb.op_writes          = 0;
    arb.next_token         = 1000;
    arb.refuse             = 0;
    arb.refuse_share_once  = 0;
    arb.fail               = 0;
    arb.fail_status        = 0;
    arb.wait_on            = 0;
    arb.recall_on_grant    = 0;
    arb.release_fail       = 0;
    arb.release_status     = 0;
    arb.share_no_token     = 0;
    arb.share_by_session   = 0;
    arb_on_record          = NULL;
    arb_defer_next         = false;
    arb_defer_klass_mask   = ARB_DEFER_DEFAULT_MASK;
    arb_deferred           = NULL;
    arb_defer_release_next = false;
    arb_deferred_release   = NULL;
    arb_hold_share_next    = 0;
    arb_held_share         = NULL;
    arb_hold_ranges        = 0;
    arb_n_held_range       = 0;
    memset(arb_held_range, 0, sizeof(arb_held_range));
    evpl_mutex_unlock(&arb.lock);
} /* arb_reset */

/* Hold back the next token (aggregate) acquire instead of the next record. */
static void
arb_defer_token_next(void)
{
    evpl_mutex_lock(&arb.lock);
    arb_defer_klass_mask = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    arb_defer_next       = true;
    evpl_mutex_unlock(&arb.lock);
} /* arb_defer_token_next */

/* Hold back the next share acquire instead of the next record. */
static void
arb_defer_share_next(void)
{
    evpl_mutex_lock(&arb.lock);
    arb_defer_klass_mask = 1 << CHIMERA_VFS_CLAIM_KLASS_SHARE;
    arb_defer_next       = true;
    evpl_mutex_unlock(&arb.lock);
} /* arb_defer_share_next */

/* Refuse the next share acquire/reclaim, then answer later ones normally. */
static void
arb_refuse_share_once(void)
{
    evpl_mutex_lock(&arb.lock);
    arb.refuse_share_once = 1;
    evpl_mutex_unlock(&arb.lock);
} /* arb_refuse_share_once */

/* Answer the acquire the deferral is holding. */
static void
arb_complete_deferred(void)
{
    struct chimera_vfs_request *request = arb_deferred;

    arb_deferred = NULL;
    request->complete(request);
} /* arb_complete_deferred */

/* Hold back the next aggregate release's completion. */
static void
arb_defer_release(void)
{
    evpl_mutex_lock(&arb.lock);
    arb_defer_release_next = true;
    evpl_mutex_unlock(&arb.lock);
} /* arb_defer_release */

/* Answer the release the deferral is holding. */
static void
arb_complete_deferred_release(void)
{
    struct chimera_vfs_request *request = arb_deferred_release;

    arb_deferred_release = NULL;
    request->complete(request);
} /* arb_complete_deferred_release */

/* Answer the acquire the deferral is holding with a refusal. */
static void
arb_refuse_deferred(void)
{
    struct chimera_vfs_request *request = arb_deferred;

    arb_deferred                           = NULL;
    request->status                        = CHIMERA_VFS_OK;
    request->claim_acquire.r_granted       = 0;
    request->claim_acquire.r_token         = 0;
    request->claim_acquire.r_conflict_type = CHIMERA_VFS_LOCK_UNLOCK;
    request->claim_acquire.r_outcome       = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
    request->complete(request);
} /* arb_refuse_deferred */

/* Caller holds arb.lock. */
static int
arb_node_locked(void *vfs)
{
    int i;

    for (i = 0; i < arb.n_nodes; i++) {
        if (arb.node[i].vfs == vfs) {
            return i;
        }
    }
    assert(arb.n_nodes < ARB_MAX_NODES);
    arb.node[arb.n_nodes].vfs = vfs;
    return arb.n_nodes++;
} /* arb_node_locked */

/* Do the bits `want` conflict with the bits `held` by another node?  A write-ish bit (W, CW) conflicts with anything held,
 * a read-ish bit (R, CR) with a write-ish one. */
static int
arb_conflict(
    uint8_t want,
    uint8_t held)
{
    int want_w = (want & (CHIMERA_CLAIM_W | CHIMERA_CLAIM_CW)) != 0;
    int held_w = (held & (CHIMERA_CLAIM_W | CHIMERA_CLAIM_CW)) != 0;

    return (want_w && held != 0) || (held_w && want != 0);
} /* arb_conflict */

static int
arb_owner_eq(
    const struct chimera_claim_owner *a,
    const struct chimera_claim_owner *b)
{
    return a->proto == b->proto && a->client_key == b->client_key && a->owner_lo == b->owner_lo &&
           a->owner_hi == b->owner_hi;
} /* arb_owner_eq */

static int
arb_tokens_held(
    int     node,
    uint8_t klass)
{
    int i, n = 0;

    evpl_mutex_lock(&arb.lock);
    for (i = 0; i < ARB_MAX_TOKENS; i++) {
        if (arb.t[i].token && arb.t[i].node == node && arb.t[i].klass == klass) {
            n++;
        }
    }
    evpl_mutex_unlock(&arb.lock);
    return n;
} /* arb_tokens_held */

/* The union of the bits the backend holds for `node` in `klass`. */
static uint8_t
arb_used_held(
    int     node,
    uint8_t klass)
{
    uint8_t used = 0;
    int     i;

    evpl_mutex_lock(&arb.lock);
    for (i = 0; i < ARB_MAX_TOKENS; i++) {
        if (arb.t[i].token && arb.t[i].node == node && arb.t[i].klass == klass) {
            used |= arb.t[i].used;
        }
    }
    evpl_mutex_unlock(&arb.lock);
    return used;
} /* arb_used_held */

/* The union of the deny masks the backend holds for `node` in `klass`. */
static uint8_t
arb_denied_held(
    int     node,
    uint8_t klass)
{
    uint8_t deny = 0;
    int     i;

    evpl_mutex_lock(&arb.lock);
    for (i = 0; i < ARB_MAX_TOKENS; i++) {
        if (arb.t[i].token && arb.t[i].node == node && arb.t[i].klass == klass) {
            deny |= arb.t[i].deny;
        }
    }
    evpl_mutex_unlock(&arb.lock);
    return deny;
} /* arb_denied_held */

static int
arb_token_files(int node)
{
    int n;

    evpl_mutex_lock(&arb.lock);
    n = arb.node[node].n_token_fhs;
    evpl_mutex_unlock(&arb.lock);
    return n;
} /* arb_token_files */

static int
arb_recalls_against(int node)
{
    int n;

    evpl_mutex_lock(&arb.lock);
    n = arb.node[node].recalled;
    evpl_mutex_unlock(&arb.lock);
    return n;
} /* arb_recalls_against */

static int
arb_token_exists(uint64_t token)
{
    int i, n = 0;

    evpl_mutex_lock(&arb.lock);
    for (i = 0; i < ARB_MAX_TOKENS; i++) {
        if (arb.t[i].token && arb.t[i].token == token) {
            n++;
        }
    }
    evpl_mutex_unlock(&arb.lock);
    return n;
} /* arb_token_exists */

static int
arb_releases(
    int     node,
    uint8_t klass)
{
    int n;

    evpl_mutex_lock(&arb.lock);
    n = arb.node[node].releases[klass];
    evpl_mutex_unlock(&arb.lock);
    return n;
} /* arb_releases */

static void
recordmod_acquire(struct chimera_vfs_request *request)
{
    uint8_t  klass     = request->claim_acquire.klass;
    uint8_t  want      = request->claim_acquire.rev_used;
    uint8_t  want_deny = request->claim_acquire.bind_deny;
    int      self, i, conflicts = 0, slot = -1;
    uint8_t  cfh[ARB_MAX_TOKENS][CHIMERA_VFS_FH_SIZE];
    uint8_t  cfh_len[ARB_MAX_TOKENS];
    uint64_t cfh_hash[ARB_MAX_TOKENS];

    void     (*cbs[ARB_MAX_TOKENS])(
        void *,
        const uint8_t *,
        uint8_t,
        uint64_t,
        uint64_t,
        uint8_t);
    void    *args[ARB_MAX_TOKENS];
    uint64_t toks[ARB_MAX_TOKENS];
    int      ncb = 0;

    if (klass == CHIMERA_VFS_CLAIM_KLASS_RECORD && arb_on_record) {
        arb_on_record(arb_on_record_arg);
    }

    evpl_mutex_lock(&arb.lock);
    self = arb_node_locked(request->thread->vfs);
    arb.node[self].acquires[klass]++;
    if (klass == CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) {
        struct arb_node_stats *ns = &arb.node[self];
        int                    k;

        for (k = 0; k < ns->n_token_fhs; k++) {
            if (ns->token_fh_len[k] == request->fh_len &&
                memcmp(ns->token_fh[k], request->fh, request->fh_len) == 0) {
                break;
            }
        }
        if (k == ns->n_token_fhs && k < 4) {
            memcpy(ns->token_fh[k], request->fh, request->fh_len);
            ns->token_fh_len[k] = request->fh_len;
            ns->n_token_fhs++;
        }
    }
    if (klass == CHIMERA_VFS_CLAIM_KLASS_RECORD) {
        arb.node[self].rec_session_id       = request->claim_acquire.session_id;
        arb.node[self].rec_keep_ms          = request->claim_acquire.keep_ms;
        arb.node[self].rec_flags            = request->claim_acquire.flags;
        arb.node[self].rec_owner_session_id = request->claim_acquire.owner.session_id;
        arb.node[self].rec_exclusive        = request->claim_acquire.exclusive;
        arb.node[self].rec_used             = want;
        arb.node[self].rec_thread           = request->thread;
        arb.node[self].rec_ran_on           = evpl_current_thread();
    }

    if (arb.fail & (1 << klass)) {
        request->status                        = arb.fail_status;
        request->claim_acquire.r_granted       = 0;
        request->claim_acquire.r_token         = 0;
        request->claim_acquire.r_conflict_type = CHIMERA_VFS_LOCK_UNLOCK;
        evpl_mutex_unlock(&arb.lock);
        request->complete(request);
        return;
    }

    if (arb.refuse & (1 << klass)) {
        request->status                        = CHIMERA_VFS_OK;
        request->claim_acquire.r_granted       = 0;
        request->claim_acquire.r_token         = 0;
        request->claim_acquire.r_conflict_type = CHIMERA_VFS_LOCK_UNLOCK;
        request->claim_acquire.r_outcome       = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
        evpl_mutex_unlock(&arb.lock);
        request->complete(request);
        return;
    }

    if (arb.wait_on & (1 << klass)) {
        request->status                        = CHIMERA_VFS_OK;
        request->claim_acquire.r_granted       = 0;
        request->claim_acquire.r_token         = 0;
        request->claim_acquire.r_conflict_type = CHIMERA_VFS_LOCK_UNLOCK;
        request->claim_acquire.r_outcome       = CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
        evpl_mutex_unlock(&arb.lock);
        request->complete(request);
        return;
    }

    if (klass == CHIMERA_VFS_CLAIM_KLASS_SHARE && arb.refuse_share_once) {
        arb.refuse_share_once                  = 0;
        request->status                        = CHIMERA_VFS_OK;
        request->claim_acquire.r_granted       = 0;
        request->claim_acquire.r_token         = 0;
        request->claim_acquire.r_conflict_type = CHIMERA_VFS_LOCK_UNLOCK;
        request->claim_acquire.r_outcome       = CHIMERA_VFS_CLAIM_OUTCOME_REFUSED;
        evpl_mutex_unlock(&arb.lock);
        request->complete(request);
        return;
    }

    /* A token escalation replaces the same node's previous token. */
    for (i = 0; i < ARB_MAX_TOKENS; i++) {
        struct arb_token *h = &arb.t[i];

        if (!h->token) {
            if (slot < 0) {
                slot = i;
            }
            continue;
        }
        if (klass == CHIMERA_VFS_CLAIM_KLASS_SHARE) {
            if (h->klass != klass) {
                continue;
            }
            if (h->fh_hash == request->fh_hash && h->fh_len == request->fh_len &&
                memcmp(h->fh, request->fh, request->fh_len) == 0 &&
                arb_owner_eq(&h->owner, &request->claim_acquire.owner)) {
                /* One share record per (file, owner): an update replaces it. */
                slot = i;
            } else if (h->fh_hash == request->fh_hash && h->fh_len == request->fh_len &&
                       memcmp(h->fh, request->fh, request->fh_len) == 0 &&
                       ((h->deny & want) || (want_deny & h->used)) &&
                       !(arb.share_by_session &&
                         h->owner.session_id == request->claim_acquire.owner.session_id)) {
                conflicts++;
            }
            continue;
        }
        if (h->node == self) {
            if (klass == CHIMERA_VFS_CLAIM_KLASS_AGGREGATE && h->klass == klass &&
                h->token == request->claim_acquire.prev_token) {
                slot = i;
            }
            continue;
        }
        if (arb_conflict(want, h->used)) {
            h->recalls++;
            arb.node[h->node].recalled++;
            conflicts++;
            if (h->recall_cb) {
                cbs[ncb]  = h->recall_cb;
                args[ncb] = h->recall_arg;
                toks[ncb] = h->token;
                memcpy(cfh[ncb], h->fh, h->fh_len);
                cfh_len[ncb]  = h->fh_len;
                cfh_hash[ncb] = h->fh_hash;
                ncb++;
            }
        }
    }

    request->claim_acquire.r_conflict_type = CHIMERA_VFS_LOCK_UNLOCK;
    request->status                        = CHIMERA_VFS_OK;

    if (klass == CHIMERA_VFS_CLAIM_KLASS_SHARE &&
        (request->claim_acquire.flags & CHIMERA_VFS_CLAIM_TEST)) {
        /* A share test takes nothing and conflicts against every other
         * session's record on the file. */
        request->claim_acquire.r_granted = conflicts ? 0 : want;
        request->claim_acquire.r_token   = 0;
        request->claim_acquire.r_outcome = conflicts ? CHIMERA_VFS_CLAIM_OUTCOME_REFUSED
                                                     : CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
    } else if (conflicts || slot < 0) {
        request->claim_acquire.r_granted = 0;
        request->claim_acquire.r_token   = 0;
        request->claim_acquire.r_outcome = CHIMERA_VFS_CLAIM_OUTCOME_WAITING;
    } else if (request->claim_acquire.flags & CHIMERA_VFS_CLAIM_TEST) {
        request->claim_acquire.r_granted = want;
        request->claim_acquire.r_token   = 0;
        request->claim_acquire.r_outcome = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
    } else {
        struct arb_token *t   = &arb.t[slot];
        uint64_t          tok = 0;

        if (t->token && t->node == self &&
            (klass != CHIMERA_VFS_CLAIM_KLASS_SHARE ||
             request->claim_acquire.prev_token == t->token)) {
            tok = t->token;
        }
        if (tok == 0) {
            tok = arb.next_token++;
        }

        memset(t, 0, sizeof(*t));
        t->token      = tok;
        t->node       = self;
        t->klass      = klass;
        t->used       = want;
        t->deny       = klass == CHIMERA_VFS_CLAIM_KLASS_SHARE ? want_deny : 0;
        t->owner      = request->claim_acquire.owner;
        t->session_id = request->claim_acquire.session_id;
        t->keep_ms    = request->claim_acquire.keep_ms;
        t->flags      = request->claim_acquire.flags;
        t->fh_len     = request->fh_len;
        t->fh_hash    = request->fh_hash;
        memcpy(t->fh, request->fh, request->fh_len);
        if (klass == CHIMERA_VFS_CLAIM_KLASS_AGGREGATE ||
            klass == CHIMERA_VFS_CLAIM_KLASS_RECORD) {
            t->recall_cb  = request->claim_acquire.recall_cb;
            t->recall_arg = request->claim_acquire.recall_arg;
        }
        request->claim_acquire.r_granted = want;
        request->claim_acquire.r_token   = tok;
        request->claim_acquire.r_outcome = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
        if (klass == CHIMERA_VFS_CLAIM_KLASS_SHARE && arb.share_no_token) {
            request->claim_acquire.r_token = 0;
        }
        if ((arb.recall_on_grant & (1 << klass)) && t->recall_cb) {
            cbs[ncb]  = t->recall_cb;
            args[ncb] = t->recall_arg;
            toks[ncb] = tok;
            memcpy(cfh[ncb], t->fh, t->fh_len);
            cfh_len[ncb]  = t->fh_len;
            cfh_hash[ncb] = t->fh_hash;
            ncb++;
        }
    }
    evpl_mutex_unlock(&arb.lock);

    /* Never call a recall callback under the arbiter's lock. */
    for (i = 0; i < ncb; i++) {
        cbs[i](args[i], cfh[i], cfh_len[i], cfh_hash[i], toks[i], 0);
    }
    if (arb_defer_next && (arb_defer_klass_mask & (1 << klass))) {
        arb_defer_next       = false;
        arb_defer_klass_mask = ARB_DEFER_DEFAULT_MASK;
        arb_deferred         = request;
        return;
    }
    request->complete(request);
} /* recordmod_acquire */

static void
recordmod_release(struct chimera_vfs_request *request)
{
    uint8_t klass = request->claim_release.klass;
    int     self, i;

    evpl_mutex_lock(&arb.lock);
    self = arb_node_locked(request->thread->vfs);
    arb.node[self].releases[klass]++;
    if (klass == CHIMERA_VFS_CLAIM_KLASS_SHARE && arb.release_fail) {
        if (arb.release_fail > 0) {
            arb.release_fail--;
        }
        request->status = arb.release_status;
        evpl_mutex_unlock(&arb.lock);
        request->complete(request);
        return;
    }
    for (i = 0; i < ARB_MAX_TOKENS; i++) {
        struct arb_token *h     = &arb.t[i];
        int               match = h->token == request->claim_release.token;

        if (klass == CHIMERA_VFS_CLAIM_KLASS_SHARE && arb.share_no_token) {
            /* No generations: the record is named by file and owner alone. */
            match = h->token && h->klass == klass && h->fh_len == request->fh_len &&
                memcmp(h->fh, request->fh, request->fh_len) == 0 &&
                arb_owner_eq(&h->owner, &request->claim_release.owner);
        }

        if (match && h->node == self) {
            h->used &= request->claim_release.retained;
            if (!h->used) {
                memset(h, 0, sizeof(*h));
            }
            break;
        }
    }
    evpl_mutex_unlock(&arb.lock);
    request->status = CHIMERA_VFS_OK;
    if (arb_defer_release_next) {
        arb_defer_release_next = false;
        arb_deferred_release   = request;
        return;
    }
    request->complete(request);
} /* recordmod_release */

static void
arb_let_share_go(void)
{
    struct chimera_vfs_request *request = arb_held_share;

    arb_held_share = NULL;
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE) {
        recordmod_acquire(request);
    } else {
        recordmod_release(request);
    }
} /* arb_let_share_go */

static void
arb_let_range_go(int i)
{
    struct chimera_vfs_request *request = arb_held_range[i];

    arb_held_range[i] = NULL;
    request->status   = CHIMERA_VFS_OK;
    request->complete(request);
} /* arb_let_range_go */

static void
recordmod_dispatch(
    struct chimera_vfs_request *request,
    void                       *private_data)
{
    if ((arb_hold_share_next == 1 && request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE &&
         request->claim_acquire.klass == CHIMERA_VFS_CLAIM_KLASS_SHARE) ||
        (arb_hold_share_next == 2 && request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE &&
         request->claim_release.klass == CHIMERA_VFS_CLAIM_KLASS_SHARE)) {
        arb_hold_share_next = 0;
        arb_held_share      = request;
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_LOOKUP_AT || request->opcode == CHIMERA_VFS_OP_GETATTR ||
        request->opcode == CHIMERA_VFS_OP_WRITE) {
        evpl_mutex_lock(&arb.lock);
        if (request->opcode == CHIMERA_VFS_OP_LOOKUP_AT) {
            arb.op_lookups++;
        } else if (request->opcode == CHIMERA_VFS_OP_WRITE) {
            arb.op_writes++;
        } else {
            arb.op_getattrs++;
        }
        evpl_mutex_unlock(&arb.lock);
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_SESSION_END) {
        int self;

        evpl_mutex_lock(&arb.lock);
        self = arb_node_locked(request->thread->vfs);
        arb.node[self].session_ends++;
        arb.node[self].last_session_end = request->claim_session_end.session_id;
        evpl_mutex_unlock(&arb.lock);
        request->status = CHIMERA_VFS_OK;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RECLAIM_DONE) {
        int self;

        evpl_mutex_lock(&arb.lock);
        self = arb_node_locked(request->thread->vfs);
        arb.node[self].reclaim_dones++;
        arb.node[self].last_reclaim_done = request->claim_reclaim_done.session_id;
        evpl_mutex_unlock(&arb.lock);
        request->status = CHIMERA_VFS_OK;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE &&
        request->claim_acquire.klass != CHIMERA_VFS_CLAIM_KLASS_RANGE) {
        recordmod_acquire(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_ACQUIRE) {
        int self;

        /* A range probe: counted, and granted unless a test says otherwise,
         * so the drain that runs in front of it is the only thing most tests
         * look at. */
        evpl_mutex_lock(&arb.lock);
        self = arb_node_locked(request->thread->vfs);
        arb.node[self].acquires[CHIMERA_VFS_CLAIM_KLASS_RANGE]++;
        evpl_mutex_unlock(&arb.lock);
        if ((arb.fail | arb.wait_on) & (1 << CHIMERA_VFS_CLAIM_KLASS_RANGE)) {
            request->status = (arb.fail & (1 << CHIMERA_VFS_CLAIM_KLASS_RANGE)) ?
                arb.fail_status : CHIMERA_VFS_ERETRY;
            request->complete(request);
            return;
        }
        request->status                        = CHIMERA_VFS_OK;
        request->claim_acquire.r_granted       = !(arb.refuse & (1 << CHIMERA_VFS_CLAIM_KLASS_RANGE));
        request->claim_acquire.r_token         = 0;
        request->claim_acquire.r_conflict_type = CHIMERA_VFS_LOCK_UNLOCK;
        request->claim_acquire.r_outcome       = CHIMERA_VFS_CLAIM_OUTCOME_GRANTED;
        request->complete(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE &&
        request->claim_release.klass != CHIMERA_VFS_CLAIM_KLASS_RANGE) {
        recordmod_release(request);
        return;
    }
    if (request->opcode == CHIMERA_VFS_OP_CLAIM_RELEASE) {
        int self;

        /* Counted, then served by memfs: a record released as a range shows
         * up here. */
        evpl_mutex_lock(&arb.lock);
        self = arb_node_locked(request->thread->vfs);
        arb.node[self].releases[CHIMERA_VFS_CLAIM_KLASS_RANGE]++;
        evpl_mutex_unlock(&arb.lock);
        if (arb_hold_ranges) {
            arb_hold_ranges--;
            assert(arb_n_held_range < 4);
            arb_held_range[arb_n_held_range++] = request;
            return;
        }
        request->status = CHIMERA_VFS_OK;
        request->complete(request);
        return;
    }
    vfs_memfs.dispatch(request, private_data);
} /* recordmod_dispatch */

/* Found by chimera_vfs_init via dlsym("vfs_recordmod"): the binary is linked
 * with ENABLE_EXPORTS. */
SYMBOL_EXPORT struct chimera_vfs_module vfs_recordmod = {
    .sdk_version = CHIMERA_VFS_SDK_VERSION,
    .name        = "recordmod",
    .fh_magic    = CHIMERA_VFS_FH_MAGIC_MEMFS,
    .dispatch    = recordmod_dispatch,
};

static uint64_t
mono_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t) ts.tv_sec * 1000 + (uint64_t) ts.tv_nsec / 1000000;
} /* mono_ms */

/* The budget only turns a hang into a named failure; a passing run never
 * comes near it. */
#define WAIT_BUDGET_MS 10000

#define WAIT_FOR(evpl_, cond, what)                                                  \
        do {                                                                         \
            uint64_t _t0 = mono_ms();                                                \
            while (!(cond)) {                                                        \
                if ((evpl_) != NULL) {                                               \
                    evpl_continue((evpl_));                                          \
                } else {                                                             \
                    chimera_thread_sleep_us(500);                                                     \
                }                                                                    \
                if (mono_ms() - _t0 >= WAIT_BUDGET_MS) {                             \
                    fprintf(stderr, "  FAIL: timed out waiting for: %s (%s:%d)\n",   \
                            (what), __FILE__, __LINE__);                             \
                    abort();                                                         \
                }                                                                    \
            }                                                                        \
        } while (0)

static int env_attr_cache; /* 1: chimera_vfs_init gets the attribute cache */

struct env {
    int                             done;
    enum chimera_vfs_error          status;
    struct chimera_vfs             *vfs;
    struct chimera_vfs_thread      *thread;
    struct evpl                    *evpl;
    struct prometheus_metrics      *metrics;
    struct chimera_vfs_cred         cred;
    uint8_t                         fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        fh_len;
    uint8_t                         dir_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        dir_fh_len;
    struct chimera_vfs_open_handle *handle;
    struct chimera_vfs_file_state  *file;
};

static void
wait_done(struct env *env)
{
    WAIT_FOR(env->evpl, env->done, "an operation to complete");
    env->done = 0;
} /* wait_done */

static void
mount_cb(
    struct chimera_vfs_thread *thread,
    enum chimera_vfs_error     status,
    void                      *private_data)
{
    struct env *env = private_data;

    env->status = status;
    env->done   = 1;
} /* mount_cb */

static void
lookup_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    if (error_code == CHIMERA_VFS_OK) {
        memcpy(env->fh, attr->va_fh, attr->va_fh_len);
        env->fh_len = attr->va_fh_len;
    }
    env->done = 1;
} /* lookup_cb */

static void
openfh_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    void                           *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->handle = oh;
    env->done   = 1;
} /* openfh_cb */

static void
openat_cb(
    enum chimera_vfs_error          error_code,
    struct chimera_vfs_open_handle *oh,
    struct chimera_vfs_attrs       *set_attr,
    struct chimera_vfs_attrs       *attr,
    struct chimera_vfs_attrs       *dir_pre,
    struct chimera_vfs_attrs       *dir_post,
    void                           *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->handle = oh;
    if (error_code == CHIMERA_VFS_OK) {
        memcpy(env->fh, oh->fh, oh->fh_len);
        env->fh_len = oh->fh_len;
    }
    env->done = 1;
} /* openat_cb */

/* Bring up one VFS instance whose only file module is recordmod with the given
 * capabilities, with a file "/test/f" whose handle stays open. */
static void
env_open(
    struct env *env,
    uint64_t    caps)
{
    struct chimera_vfs_module_cfg   module_cfgs[2];
    struct chimera_vfs_open_handle *mnt;
    struct chimera_vfs_attrs        sattr;
    uint8_t                         root_fh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        root_fh_len;

    memset(env, 0, sizeof(*env));
    chimera_vfs_cred_init_unix(&env->cred, 0, 0, 0, NULL);

    vfs_recordmod.capabilities   = caps;
    vfs_recordmod.init           = vfs_memfs.init;
    vfs_recordmod.destroy        = vfs_memfs.destroy;
    vfs_recordmod.thread_init    = vfs_memfs.thread_init;
    vfs_recordmod.thread_destroy = vfs_memfs.thread_destroy;

    env->metrics = prometheus_metrics_create(NULL, NULL, 0);
    assert(env->metrics != NULL);

    memset(module_cfgs, 0, sizeof(module_cfgs));
    strncpy(module_cfgs[0].module_name, "recordmod", sizeof(module_cfgs[0].module_name) - 1);
    strncpy(module_cfgs[1].module_name, "memkv", sizeof(module_cfgs[1].module_name) - 1);

    /* A bounded wait: the default parks evpl_continue until something
     * happens, which would defeat the bound of WAIT_FOR when the thing it
     * waits for never comes. */
    {
        struct evpl_thread_config *tcfg = evpl_thread_config_init();

        evpl_thread_config_set_wait_ms(tcfg, 1);
        env->evpl = evpl_create(tcfg);
    }
    assert(env->evpl != NULL);

    /* No sync pool and no async pool: every op runs inline on its caller. */
    env->vfs = chimera_vfs_init(0, 0, module_cfgs, 2, "memkv", 60, env_attr_cache, 0, 0, env->metrics);
    assert(env->vfs != NULL);

    env->thread = chimera_vfs_thread_init(env->evpl, env->vfs);
    assert(env->thread != NULL);

    chimera_vfs_mkfs(env->thread, NULL, "recordmod", "fs0", NULL, mount_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    chimera_vfs_mount(env->thread, NULL, "/test", "recordmod", "fs0", NULL, mount_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    chimera_vfs_get_root_fh(env->thread->vfs, root_fh, &root_fh_len);
    chimera_vfs_lookup(env->thread, &env->cred, root_fh, root_fh_len, "test", 4,
                       CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT, 0, lookup_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    memcpy(env->dir_fh, env->fh, env->fh_len);
    env->dir_fh_len = env->fh_len;

    chimera_vfs_open_fh(env->thread, &env->cred, env->fh, env->fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, openfh_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);
    mnt = env->handle;

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;

    chimera_vfs_open_at(env->thread, &env->cred, mnt, "f", 1, CHIMERA_VFS_OPEN_CREATE,
                        &sattr, CHIMERA_VFS_ATTR_FH, 0, 0, openat_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);
    chimera_vfs_release(env->thread, mnt);

    env->file = chimera_vfs_state_get(env->vfs->vfs_state, env->fh, env->fh_len,
                                      chimera_vfs_hash(env->fh, env->fh_len), true);
    assert(env->file != NULL);
} /* env_open */

static void
env_close_with_late_call(
    struct env                     *env,
    struct chimera_vfs_thread_call *late)
{
    chimera_vfs_state_put(env->vfs->vfs_state, env->file);
    chimera_vfs_release(env->thread, env->handle);

    /* A test may leave this set by an answer it did not wait for, and the
     * umount is always answered later. */
    env->done = 0;
    chimera_vfs_umount(env->thread, NULL, "/test", mount_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    chimera_vfs_rmfs(env->thread, NULL, "recordmod", "fs0", mount_cb, env);
    wait_done(env);
    assert(env->status == CHIMERA_VFS_OK);

    /* Posted after the last turn of the event loop, so it can only be run by
     * the destroy itself. */
    if (late) {
        chimera_vfs_thread_call_post(env->thread, late);
    }

    chimera_vfs_thread_destroy(env->thread);
    chimera_vfs_destroy(env->vfs);
    evpl_destroy(env->evpl);
    prometheus_metrics_destroy(env->metrics);
} /* env_close_with_late_call */

static void
env_close(struct env *env)
{
    env_close_with_late_call(env, NULL);
} /* env_close */

/* memfs with the token capability, plus what a record-capable backend adds. */
#define CAPS_RECORD      (vfs_memfs.capabilities | CHIMERA_VFS_CAP_CLAIM_AGGREGATE | \
                          CHIMERA_VFS_CAP_CLAIM_RECORD | CHIMERA_VFS_CAP_CLAIM_SESSION)
/* The same without the record capability. */
#define CAPS_TOKEN       (vfs_memfs.capabilities | CHIMERA_VFS_CAP_CLAIM_AGGREGATE)

/* A shared store: other parties change the files, and nothing arbitrates. */
#define CAPS_SHARED_ONLY ((CAPS_TOKEN & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_AGGREGATE) | \
                          CHIMERA_VFS_CAP_SHARED_STORE)

static void
init_nfs_owner(
    struct chimera_claim_owner *owner,
    uint64_t                    client,
    uint64_t                    session)
{
    memset(owner, 0, sizeof(*owner));
    owner->proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner->client_key = client;
    owner->owner_lo   = client;
    owner->session_id = session;
} /* init_nfs_owner */

struct bk {
    int      fired;
    enum chimera_vfs_error status;
    uint8_t  granted;
    uint64_t token;
    uint8_t  outcome;
};

static void
bk_acquire_cb(
    enum chimera_vfs_error                     status,
    uint8_t                                    granted,
    uint64_t                                   token,
    const struct chimera_claim_range_conflict *conflict,
    void                                      *private_data)
{
    struct bk *b = private_data;

    b->fired   = 1;
    b->status  = status;
    b->granted = granted;
    b->token   = token;
    b->outcome = conflict ? conflict->outcome : 0;
} /* bk_acquire_cb */

static void
bk_release_cb(
    enum chimera_vfs_error status,
    void                  *private_data)
{
    struct bk *b = private_data;

    b->fired  = 1;
    b->status = status;
} /* bk_release_cb */

/* The backend ops are dispatched inline on the calling thread in these tests
 * (no async pool), so the callbacks have fired when the call returns. */
static void
test_record_request_reaches_the_module(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct bk                  b;

    fprintf(stderr, "\ntest_record_request_reaches_the_module\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 7, 4242);

    chimera_vfs_claim_set_session_keep_ms(env.vfs->vfs_state, 5000);
    memset(&b, 0, sizeof(b));
    chimera_vfs_claim_acquire_backend(env.thread, env.fh, env.fh_len,
                                      chimera_vfs_hash(env.fh, env.fh_len),
                                      CHIMERA_VFS_CLAIM_KLASS_RECORD,
                                      CHIMERA_CLAIM_R | CHIMERA_CLAIM_CR, 0, 0,
                                      CHIMERA_VFS_CLAIM_RECLAIM, SEEK_SET, 0, 0,
                                      &owner, 0, NULL, NULL, NULL, bk_acquire_cb, &b);
    CHECK(b.fired && b.status == CHIMERA_VFS_OK, "the record acquire completes");
    CHECK(b.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED && b.token != 0,
          "an uncontended record is granted and has a token");
    CHECK(arb.node[0].acquires[CHIMERA_VFS_CLAIM_KLASS_RECORD] == 1,
          "the module saw the record klass");
    CHECK(arb.node[0].rec_session_id == 4242, "the claim session reaches the module");
    CHECK(arb.node[0].rec_keep_ms == 5000,
          "the keep time reaches the module");
    CHECK(arb.node[0].rec_flags & CHIMERA_VFS_CLAIM_RECLAIM,
          "the reclaim flag reaches the module");
    env_close(&env);

    /* A module that does not have the record capability is never asked. */
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    memset(&b, 0, sizeof(b));
    chimera_vfs_claim_acquire_backend(env.thread, env.fh, env.fh_len,
                                      chimera_vfs_hash(env.fh, env.fh_len),
                                      CHIMERA_VFS_CLAIM_KLASS_RECORD,
                                      CHIMERA_CLAIM_R, 0, 0, 0, SEEK_SET, 0, 0,
                                      &owner, 0, NULL, NULL, NULL, bk_acquire_cb, &b);
    CHECK(b.fired && b.status != CHIMERA_VFS_OK,
          "a module without the record capability refuses the klass");
    CHECK(arb.n_nodes == 0, "and the module is not called");
    env_close(&env);
} /* test_record_request_reaches_the_module */

/* The done notice reaches a module that keeps claims, once per call, in queue
 * order behind the releases already queued, and is ignored for session 0. */
static void
test_reclaim_done_reaches_the_module(void)
{
    struct env env;

    fprintf(stderr, "\ntest_reclaim_done_reaches_the_module\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    chimera_vfs_claim_backend_reclaim_done(env.vfs->vfs_state, 0);
    chimera_vfs_claim_backend_reclaim_done(env.vfs->vfs_state, 4711);
    WAIT_FOR(NULL, arb.node[0].reclaim_dones >= 1, "the done notice");
    chimera_thread_sleep_us(20000);
    CHECK(arb.node[0].reclaim_dones == 1, "session 0 sends nothing");
    CHECK(arb.node[0].last_reclaim_done == 4711, "the notice names the session");
    CHECK(arb.node[0].session_ends == 0, "and it is not a session end");
    env_close(&env);
} /* test_reclaim_done_reaches_the_module */

static int
arb_acquires(
    int     node,
    uint8_t klass)
{
    int n;

    evpl_mutex_lock(&arb.lock);
    n = arb.node[node].acquires[klass];
    evpl_mutex_unlock(&arb.lock);
    return n;
} /* arb_acquires */

/* The service step has nothing queued and no backend op in flight for the
 * file: whatever the previous operation made it do has been done.  The service
 * takes a file off its queue a moment before the step decides, so a pass that is
 * running counts as something queued.  A step that decides to ask the backend
 * sets ACQUIRING or RELEASING before its pass ends, so a stray ask cannot hide
 * from this. */
static bool
file_settled(struct env *env)
{
    struct chimera_vfs_file_state *file  = env->file;
    struct chimera_vfs_state      *state = env->vfs->vfs_state;
    bool                           settled;

    evpl_mutex_lock(&state->service_lock);
    settled = !file->bl_work_queued && !state->service_running;
    evpl_mutex_unlock(&state->service_lock);

    evpl_mutex_lock(&file->lock);
    settled = settled &&
        file->bl_state != CHIMERA_VFS_BL_ACQUIRING &&
        file->bl_state != CHIMERA_VFS_BL_RELEASING;
    evpl_mutex_unlock(&file->lock);
    return settled;
} /* file_settled */

struct quiesce_wait {
    _Atomic int done;
};

static void
quiesce_cb(void *private_data)
{
    struct quiesce_wait *q = private_data;

    atomic_store(&q->done, 1);
} /* quiesce_cb */

/* Every release queued for the file has reached the backend. */
static void
quiesce(struct env *env)
{
    struct quiesce_wait q;

    atomic_store(&q.done, 0);
    chimera_vfs_claim_backend_flush_releases(env->thread, env->vfs->vfs_state,
                                             env->file, quiesce_cb, &q);
    WAIT_FOR(env->evpl, atomic_load(&q.done), "the queued releases to reach the backend");
} /* quiesce */

static void
settle_acquires(
    struct env *env,
    int         node,
    uint8_t     klass,
    int         want,
    const char *name)
{
    WAIT_FOR(NULL, arb_acquires(node, klass) >= want, name);
    WAIT_FOR(NULL, file_settled(env), "the service step to go idle");
    CHECK(arb_acquires(node, klass) == want, name);
} /* settle_acquires */

/* A delegation claim taken locally, the way the OPEN path takes one. */
static void
take_delegation(
    struct env                 *env,
    struct chimera_vfs_claim   *claim,
    struct chimera_claim_owner *owner,
    bool                        write)
{
    struct chimera_vfs_claim_conflict conflict;

    memset(claim, 0, sizeof(*claim));
    chimera_vfs_claim_init_delegation(claim, write, owner);
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file, claim,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "the delegation claim is granted locally");
} /* take_delegation */

/* The backend recalls the holder of `klass` on `node`: its callback is
 * called outside the arbiter's lock, the way a conflicting acquire does it. */
static void
arb_recall(
    int     node,
    uint8_t klass,
    uint8_t retain)
{
    void     ( *cb )(
        void *,
        const uint8_t *,
        uint8_t,
        uint64_t,
        uint64_t,
        uint8_t) = NULL;
    void    *arg = NULL;
    uint64_t tok = 0;
    uint8_t  fh[CHIMERA_VFS_FH_SIZE];
    uint8_t  fh_len  = 0;
    uint64_t fh_hash = 0;
    int      i;

    evpl_mutex_lock(&arb.lock);
    for (i = 0; i < ARB_MAX_TOKENS; i++) {
        struct arb_token *h = &arb.t[i];

        if (h->token && h->node == node && h->klass == klass && h->recall_cb) {
            cb      = h->recall_cb;
            arg     = h->recall_arg;
            tok     = h->token;
            fh_len  = h->fh_len;
            fh_hash = h->fh_hash;
            memcpy(fh, h->fh, h->fh_len);
            h->recalls++;
            arb.node[h->node].recalled++;
            break;
        }
    }
    evpl_mutex_unlock(&arb.lock);
    assert(cb != NULL);
    cb(arg, fh, fh_len, fh_hash, tok, retain);
} /* arb_recall */

/* What a delegation's owner sees of its claim. */
struct deleg_probe {
    _Atomic int breaks;  /* break_cb calls */
    _Atomic int revokes; /* revoked_cb calls */
    _Atomic int alive;   /* what is_alive_cb answers */
    _Atomic int holds;   /* hold_cb calls */
    _Atomic int unholds; /* unhold_cb calls */
    _Atomic int hold_ok; /* what hold_cb answers */
    uint8_t     last_step;
};

static void
probe_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   step,
    void                     *private_data)
{
    struct deleg_probe *p = private_data;

    (void) claim;
    p->last_step = step;
    atomic_fetch_add(&p->breaks, 1);
} /* probe_break_cb */

static void
probe_revoked_cb(
    struct chimera_vfs_claim *claim,
    void                     *private_data)
{
    struct deleg_probe *p = private_data;

    (void) claim;
    atomic_fetch_add(&p->revokes, 1);
} /* probe_revoked_cb */

static bool
probe_alive_cb(
    const struct chimera_vfs_claim *claim,
    void                           *private_data)
{
    struct deleg_probe *p = private_data;

    (void) claim;
    return atomic_load(&p->alive) != 0;
} /* probe_alive_cb */

static bool
probe_hold_cb(
    struct chimera_vfs_claim *claim,
    void                     *private_data)
{
    struct deleg_probe *p = private_data;

    (void) claim;
    atomic_fetch_add(&p->holds, 1);
    return atomic_load(&p->hold_ok) != 0;
} /* probe_hold_cb */

static void
probe_unhold_cb(
    struct chimera_vfs_state *state,
    struct chimera_vfs_claim *claim,
    void                     *private_data)
{
    struct deleg_probe *p = private_data;

    (void) state;
    (void) claim;
    atomic_fetch_add(&p->unholds, 1);
} /* probe_unhold_cb */

/* Like take_delegation, with the callbacks the NFS server installs. */
static void
take_delegation_with_probe(
    struct env                 *env,
    struct chimera_vfs_claim   *claim,
    struct chimera_claim_owner *owner,
    bool                        write,
    struct deleg_probe         *probe)
{
    struct chimera_vfs_claim_conflict conflict;

    memset(probe, 0, sizeof(*probe));
    atomic_store(&probe->alive, 1);
    atomic_store(&probe->hold_ok, 1);
    memset(claim, 0, sizeof(*claim));
    chimera_vfs_claim_init_delegation(claim, write, owner);
    claim->break_cb    = probe_break_cb;
    claim->is_alive_cb = probe_alive_cb;
    claim->revoked_cb  = probe_revoked_cb;
    claim->hold_cb     = probe_hold_cb;
    claim->unhold_cb   = probe_unhold_cb;
    claim->cb_private  = probe;
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file, claim,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "the delegation claim is granted locally");
} /* take_delegation_with_probe */

static bool
rec_recalls_parked(struct env *env)
{
    bool parked;

    evpl_mutex_lock(&env->file->lock);
    parked = (env->file->bl_rec_recall_head != NULL);
    evpl_mutex_unlock(&env->file->lock);
    return parked;
} /* rec_recalls_parked */

static bool
step_queued(struct env *env)
{
    bool queued;

    evpl_mutex_lock(&env->file->lock);
    queued = env->file->bl_work_queued != 0;
    evpl_mutex_unlock(&env->file->lock);
    return queued;
} /* step_queued */

static void
test_cache_mode(void)
{
    struct env env;

    fprintf(stderr, "\ntest_cache_mode\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    CHECK(chimera_vfs_claim_cache_mode(env.thread, env.file) == CHIMERA_VFS_CACHE_RECORD,
          "a record-capable backend is in record mode");
    env_close(&env);

    env_open(&env, CAPS_TOKEN);
    CHECK(chimera_vfs_claim_cache_mode(env.thread, env.file) == CHIMERA_VFS_CACHE_LOCAL,
          "a token backend without records is local");
    env_close(&env);

    env_open(&env, CAPS_SHARED_ONLY);
    CHECK(chimera_vfs_claim_cache_mode(env.thread, env.file) == CHIMERA_VFS_CACHE_NONE,
          "a shared store without the token capability grants nothing");
    env_close(&env);

    env_open(&env, CAPS_TOKEN & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_AGGREGATE);
    CHECK(chimera_vfs_claim_cache_mode(env.thread, env.file) == CHIMERA_VFS_CACHE_LOCAL,
          "a private store without the token capability is local");
    env_close(&env);
} /* test_cache_mode */

/* The backend is asked only when the file needs more token bits than it
 * holds: a second reader, and a release, cost no ask; a writer costs one. */
static void
test_token_asked_only_when_more_bits_are_needed(void)
{
    struct env                 env;
    struct chimera_claim_owner c1, c2;
    struct chimera_vfs_claim   d1, d2, d3;

    fprintf(stderr, "\ntest_token_asked_only_when_more_bits_are_needed\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    /* Keep an idle token out of the count: the idle release is a different
     * rule, and it would show up here as an extra ask. */
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);
    init_nfs_owner(&c2, 2, 12);

    take_delegation(&env, &d1, &c1, false);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1,
                    "the first read delegation asks for the read bit");

    take_delegation(&env, &d2, &c2, false);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1,
                    "a second read delegation needs no more bits: no ask");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1,
                    "releasing the delegations does not ask the backend for a token");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the token stays held while it is not idle for long");

    take_delegation(&env, &d3, &c1, true);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 2,
                    "a write delegation needs the write bit: one ask");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d3);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 2,
                    "releasing the write delegation asks for nothing");
    env_close(&env);
} /* test_token_asked_only_when_more_bits_are_needed */

struct rec {
    struct evpl     *evpl; /* the loop of the thread that asked */
    _Atomic int      fired;
    _Atomic int      answers; /* how often the callback ran */
    uint8_t          outcome;
    evpl_thread_id_t ran_on;
};

static void
rec_cb(
    uint8_t outcome,
    void   *private_data)
{
    struct rec *r = private_data;

    r->outcome = outcome;
    r->ran_on  = evpl_current_thread();
    atomic_fetch_add(&r->answers, 1);
    atomic_store(&r->fired, 1);
} /* rec_cb */

/* The answer is delivered on the thread that asked, when that thread runs
 * its event loop.  The bound on the wait is generous: it only turns a hang
 * into a failure. */
static void
wait_rec(struct rec *r)
{
    WAIT_FOR(r->evpl, atomic_load(&r->fired), "a record answer");
} /* wait_rec */

/* Ask for the record of `claim` from the thread of `env`. */
static void
rec_ask(
    struct env               *env,
    struct chimera_vfs_claim *claim,
    struct rec               *r)
{
    memset(r, 0, sizeof(*r));
    r->evpl = env->evpl;
    chimera_vfs_claim_record_acquire(env->thread, env->vfs->vfs_state,
                                     env->file, claim, rec_cb, r);
} /* rec_ask */

/* A delegation claim taken the way a reclaim takes it: held out of the token
 * until its record is answered. */
static void
take_reclaim_delegation(
    struct env                 *env,
    struct chimera_vfs_claim   *claim,
    struct chimera_claim_owner *owner,
    bool                        write)
{
    struct chimera_vfs_claim_conflict conflict;

    memset(claim, 0, sizeof(*claim));
    chimera_vfs_claim_init_delegation(claim, write, owner);
    claim->reclaim_first = 1;
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file, claim,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "the reclaimed delegation claim is linked locally");
} /* take_reclaim_delegation */

static void
rec_reclaim(
    struct env               *env,
    struct chimera_vfs_claim *claim,
    struct rec               *r)
{
    memset(r, 0, sizeof(*r));
    r->evpl = env->evpl;
    chimera_vfs_claim_record_reclaim(env->thread, env->vfs->vfs_state,
                                     env->file, claim, rec_cb, r);
} /* rec_reclaim */

static void
wait_releases(
    int     node,
    uint8_t klass,
    int     want)
{
    WAIT_FOR(NULL, arb_releases(node, klass) >= want, "a backend release");
} /* wait_releases */

static void
test_record_grant_and_release(
    uint64_t    caps,
    const char *label)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_record_grant_and_release (%s)\n", label);
    arb_reset();
    env_open(&env, caps);
    init_nfs_owner(&c1, 1, 4711);

    take_delegation(&env, &d1, &c1, true);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    CHECK(d1.backend_token != 0, "the claim carries the record token");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the token was acquired first");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "and the record asked once");
    CHECK(arb.node[0].rec_session_id == 4711,
          "the record carries the owner's claim session");
    CHECK(arb.node[0].rec_used == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W |
                                   CHIMERA_CLAIM_CR | CHIMERA_CLAIM_CW),
          "the record carries the claim's bits");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the arbiter holds one record");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "releasing the delegation releases the record at the backend");
    env_close(&env);
} /* test_record_grant_and_release */

static void
test_record_without_a_record_backend_is_refused(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_record_without_a_record_backend_is_refused\n");
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    init_nfs_owner(&c1, 1, 1);
    take_delegation(&env, &d1, &c1, false);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "a backend without the record capability refuses");
    CHECK(d1.backend_token == 0 &&
          arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "and no record is asked for");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_record_without_a_record_backend_is_refused */

struct hook_ctx {
    struct env               *env;
    struct chimera_vfs_claim *claim;
};

static void
release_claim_hook(void *arg)
{
    struct hook_ctx *h = arg;

    chimera_vfs_claim_release(h->env->vfs->vfs_state, h->env->file, h->claim);
} /* release_claim_hook */

/* The claim is released while the backend is still deciding: the record the
 * backend then grants must be given back at once. */
static void
test_record_for_a_released_claim_is_given_back(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;
    struct hook_ctx            h;

    fprintf(stderr, "\ntest_record_for_a_released_claim_is_given_back\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 1);
    take_delegation(&env, &d1, &c1, false);
    h.env             = &env;
    h.claim           = &d1;
    arb_on_record     = release_claim_hook;
    arb_on_record_arg = &h;

    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "a grant for a claim released meanwhile is reported as refused");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "and the record is released at the backend");
    env_close(&env);
} /* test_record_for_a_released_claim_is_given_back */

/* A claim that is not linked has nothing to confirm. */
static void
test_record_for_an_unlinked_claim_is_refused(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_record_for_an_unlinked_claim_is_refused\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 1);
    take_delegation(&env, &d1, &c1, false);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    rec_ask(&env, &d1, &r);
    CHECK(atomic_load(&r.fired) && r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "an unlinked claim is refused at once");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "without asking the backend");
    env_close(&env);
} /* test_record_for_an_unlinked_claim_is_refused */

/* A record request with no data bits has nothing to wait for: refused at once. */
static void
test_record_without_data_bits_is_refused(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_record_without_data_bits_is_refused\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 1);
    take_delegation(&env, &d1, &c1, false);
    d1.used = 0;
    rec_ask(&env, &d1, &r);
    CHECK(atomic_load(&r.fired) && r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "a record request without data bits is refused at once");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_record_without_data_bits_is_refused */

struct call_probe {
    struct chimera_vfs_thread_call call;
    struct chimera_vfs_thread     *thread;
    evpl_thread_id_t               ran_on;
    _Atomic int                    done;
};

static void
call_probe_fn(void *private_data)
{
    struct call_probe *p = private_data;

    p->ran_on = evpl_current_thread();
    atomic_store(&p->done, 1);
} /* call_probe_fn */

static void *
call_probe_poster(void *arg)
{
    struct call_probe *p = arg;

    chimera_vfs_thread_call_post(p->thread, &p->call);
    return NULL;
} /* call_probe_poster */

/* A call posted from another thread runs on the thread that owns the VFS
 * thread, when that thread processes its completions. */
static void
test_thread_call_runs_on_the_owning_thread(void)
{
    struct env           env;
    struct call_probe    p;
    evpl_native_thread_t poster;

    fprintf(stderr, "\ntest_thread_call_runs_on_the_owning_thread\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    memset(&p, 0, sizeof(p));
    p.thread            = env.thread;
    p.call.fn           = call_probe_fn;
    p.call.private_data = &p;
    evpl_native_thread_create(&poster, NULL, call_probe_poster, &p);
    WAIT_FOR(env.evpl, atomic_load(&p.done), "the posted call to run");
    evpl_native_thread_join(poster, NULL);
    CHECK(evpl_thread_equal(p.ran_on, evpl_current_thread()),
          "the call ran on the thread that owns the VFS thread");
    env_close(&env);
} /* test_thread_call_runs_on_the_owning_thread */

/* A cache grant (oplock or lease bits) on a file whose backend confirms
 * records is declined; on a file the server caches alone it is granted. */
static void
test_cache_grant_is_declined_on_a_record_backend(void)
{
    struct env                        env;
    struct chimera_vfs_claim          tmpl;
    struct chimera_claim_owner        owner;
    struct chimera_vfs_claim_grant   *grant = NULL;
    struct chimera_vfs_claim_conflict conflict;
    bool                              seeded;
    enum chimera_vfs_claim_result     result;

    fprintf(stderr, "\ntest_cache_grant_is_declined_on_a_record_backend\n");
    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_SMB2;
    owner.client_key = 7;
    owner.owner_lo   = 1;

    arb_reset();
    env_open(&env, CAPS_RECORD);
    chimera_vfs_claim_init_oplock(&tmpl, CHIMERA_CLAIM_CR | CHIMERA_CLAIM_H, &owner);
    result = chimera_vfs_claim_grant_acquire(env.vfs->vfs_state, env.file, &tmpl,
                                             0, 0, CHIMERA_CLAIM_GRANT_EXACT,
                                             NULL, &seeded, &grant, &conflict);
    CHECK(result == CHIMERA_CLAIM_DENIED, "an oplock request is declined");
    CHECK(grant == NULL, "and no grant is made");
    env_close(&env);

    arb_reset();
    env_open(&env, CAPS_TOKEN);
    chimera_vfs_claim_init_oplock(&tmpl, CHIMERA_CLAIM_CR | CHIMERA_CLAIM_H, &owner);
    result = chimera_vfs_claim_grant_acquire(env.vfs->vfs_state, env.file, &tmpl,
                                             0, 0, CHIMERA_CLAIM_GRANT_EXACT,
                                             NULL, &seeded, &grant, &conflict);
    CHECK(result == CHIMERA_CLAIM_GRANTED, "a file without a record backend still grants");
    chimera_vfs_claim_grant_release(env.vfs->vfs_state, grant, true);
    env_close(&env);
} /* test_cache_grant_is_declined_on_a_record_backend */

/* The backend grants the token but answers WAITING on the record itself:
 * the claim holds no record, the token already granted is not leaked, and
 * the record is not asked for again in a loop. */
static void
test_waiting_on_the_record_itself(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_waiting_on_the_record_itself\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 1);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_RECORD;
    take_delegation(&env, &d1, &c1, true);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING,
          "a waiting answer on the record is reported as waiting");
    CHECK(d1.backend_token == 0, "the claim holds no record token");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "and the backend holds no record");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the token granted before it is still held by the file");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_waiting_on_the_record_itself */

/* A reclaim asks for the record first, carrying the reclaim flag and the
 * session; the token is asked for only after the record was granted. */
static void
test_reclaim_asks_the_record_before_the_token(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_reclaim_asks_the_record_before_the_token\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    arb_defer_next = true;          /* hold the record request at the backend */
    take_reclaim_delegation(&env, &d1, &c1, true);
    d1.record_session_id = 4711;
    rec_reclaim(&env, &d1, &r);

    WAIT_FOR(NULL, arb_deferred != NULL, "the record request to reach the backend");
    chimera_thread_sleep_us(20000);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
          "no token is asked for while the record is open");
    CHECK(arb.node[0].rec_flags & CHIMERA_VFS_CLAIM_RECLAIM,
          "the record carries the reclaim flag");
    CHECK(arb.node[0].rec_session_id == 4711, "and the claim session");

    arb_complete_deferred();
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    WAIT_FOR(NULL, arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
             "the token to be asked for after the record");
    CHECK(d1.reclaim_first == 0, "the hold is lifted by the grant");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_reclaim_asks_the_record_before_the_token */

/* A refusal still lifts the hold: the delegation is handed back with the
 * recall flag, and the token is taken as usual (nothing is held for it). */
static void
test_reclaim_refused_takes_the_token_as_usual(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_reclaim_refused_takes_the_token_as_usual\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_RECORD;
    take_reclaim_delegation(&env, &d1, &c1, true);
    d1.record_session_id = 4711;
    rec_reclaim(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the record is refused");
    CHECK(d1.backend_token == 0, "the claim holds no record");
    WAIT_FOR(NULL, arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
             "the token to be asked for after the refusal");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "and no record is held");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_reclaim_refused_takes_the_token_as_usual */

/* "Try again shortly" is reported as waiting, no token is ever asked for, and
 * dropping the claim leaves nothing behind. */
static void
test_reclaim_waiting_asks_for_no_token(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_reclaim_waiting_asks_for_no_token\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_RECORD;
    take_reclaim_delegation(&env, &d1, &c1, true);
    d1.record_session_id = 4711;
    rec_reclaim(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING, "the answer is waiting");
    chimera_thread_sleep_us(20000);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
          "no token is asked for");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_reclaim_waiting_asks_for_no_token */

/* A claim that is already breaking when the module grants the record: the
 * answer becomes a refusal and the granted record goes back to the module
 * exactly once, also when the claim is released afterwards. */
static void
test_reclaim_granted_for_a_breaking_claim_is_given_back_once(void)
{
    struct env                        env;
    struct chimera_claim_owner        c1, c2;
    struct chimera_vfs_claim          d1, d2;
    struct chimera_vfs_claim_conflict conflict;
    struct deleg_probe                probe;
    struct rec                        r;

    fprintf(stderr, "\ntest_reclaim_granted_for_a_breaking_claim_is_given_back_once\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    init_nfs_owner(&c2, 2, 0);
    arb_defer_next = true;
    memset(&probe, 0, sizeof(probe));
    memset(&d1, 0, sizeof(d1));
    chimera_vfs_claim_init_delegation(&d1, true, &c1);
    d1.reclaim_first = 1;
    d1.break_cb      = probe_break_cb;
    d1.cb_private    = &probe;
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d1,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "the reclaimed delegation claim is linked locally");
    d1.record_session_id = 4711;
    rec_reclaim(&env, &d1, &r);
    WAIT_FOR(NULL, arb_deferred != NULL, "the record request to reach the backend");

    memset(&d2, 0, sizeof(d2));
    chimera_vfs_claim_init_delegation(&d2, true, &c2);
    (void) chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d2, &conflict);
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING,
          "a local conflict breaks the claim while the record is open");

    arb_complete_deferred();
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "the grant for a breaking claim is reported as refused");
    CHECK(d1.backend_token == 0, "the claim holds no record");
    WAIT_FOR(NULL, arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
             "the granted record to go back to the module");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    chimera_thread_sleep_us(20000);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record is released exactly once");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "and none is held");
    env_close(&env);
} /* test_reclaim_granted_for_a_breaking_claim_is_given_back_once */

/* An armed claim is in a recall with no notification, and its revoke clock
 * is held while the grace window is open. */
static void
test_recall_arm_starts_the_clock(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;

    fprintf(stderr, "\ntest_recall_arm_starts_the_clock\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_delegation(&env, &d1, &c1, true);
    d1.recall_deadline_ms = 1000;
    chimera_vfs_claim_recall_arm(env.file, &d1);
    CHECK(d1.recall_from_backend == 1, "marked as a backend recall");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "in a break");
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    chimera_thread_sleep_us(1100000);
    CHECK(!chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d1),
          "the clock is held while grace is open");
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);
    CHECK(!chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d1),
          "and starts again from the close");
    chimera_thread_sleep_us(1100000);
    CHECK(chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d1),
          "the holder has one deadline after the close");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_recall_arm_starts_the_clock */

/* A claim that is already breaking because a local conflicting acquirer asked
 * for the file is only marked as a backend recall: its deadline is kept, and the
 * grace-aware clock applies to it from then on. */
static void
test_recall_arm_on_a_breaking_claim_keeps_the_deadline(void)
{
    struct env                        env;
    struct chimera_claim_owner        c1, c2;
    struct chimera_vfs_claim          d1, d2;
    struct chimera_vfs_claim_conflict conflict;
    struct deleg_probe                probe;
    uint64_t                          started, deadline;

    fprintf(stderr, "\ntest_recall_arm_on_a_breaking_claim_keeps_the_deadline\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    init_nfs_owner(&c2, 2, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    d1.recall_deadline_ms = 1000;
    memset(&d2, 0, sizeof(d2));
    chimera_vfs_claim_init_delegation(&d2, true, &c2);
    (void) chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d2, &conflict);
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "a local conflict starts a break");
    CHECK(d1.recall_from_backend == 0, "which is not a backend recall");
    started  = d1.break_start_ticks;
    deadline = d1.break_deadline;

    chimera_vfs_claim_recall_arm(env.file, &d1);
    CHECK(d1.recall_from_backend == 1, "now marked as a backend recall");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "and still in the same break");
    CHECK(d1.break_start_ticks == started && d1.break_deadline == deadline,
          "the deadline of the break is kept");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_recall_arm_on_a_breaking_claim_keeps_the_deadline */

static void
force_the_deadline_past(
    struct env               *env,
    struct chimera_vfs_claim *claim);

/* A holder whose recall began while the window was open is not revoked by a
 * conflicting claim that arrives right after the close: the acquirer waits,
 * and only one deadline after the close does it take the file over. */
static void
test_a_conflicting_claim_waits_out_a_recall_armed_in_grace(void)
{
    struct env                        env;
    struct chimera_claim_owner        c1, c2;
    struct chimera_vfs_claim          d1, d2;
    struct chimera_vfs_claim_conflict conflict;
    struct deleg_probe                probe;

    fprintf(stderr, "\ntest_a_conflicting_claim_waits_out_a_recall_armed_in_grace\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    init_nfs_owner(&c2, 2, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    d1.recall_deadline_ms = 100;
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    chimera_vfs_claim_recall_arm(env.file, &d1);
    chimera_thread_sleep_us(150000);                      /* past the raw deadline */
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);

    memset(&d2, 0, sizeof(d2));
    chimera_vfs_claim_init_delegation(&d2, true, &c2);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d2,
                                        &conflict) != CHIMERA_CLAIM_GRANTED,
          "right after the close the conflicting claim waits");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
          atomic_load(&probe.revokes) == 0,
          "and the holder is not revoked");

    chimera_thread_sleep_us(150000);                      /* one deadline after the close */
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d2,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "one deadline after the close the conflicting claim is granted");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_REVOKED &&
          atomic_load(&probe.revokes) == 1,
          "and the holder was revoked");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    quiesce(&env);
    env_close(&env);
} /* test_a_conflicting_claim_waits_out_a_recall_armed_in_grace */

/* A break that is not a backend recall keeps the plain deadline, window open
 * or not: other protocols' breaks are not held by grace. */
static void
test_a_break_that_is_not_a_backend_recall_ignores_grace(void)
{
    struct env                        env;
    struct chimera_claim_owner        c1, c2;
    struct chimera_vfs_claim          d1, d2;
    struct chimera_vfs_claim_conflict conflict;
    struct deleg_probe                probe;

    fprintf(stderr, "\ntest_a_break_that_is_not_a_backend_recall_ignores_grace\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    init_nfs_owner(&c2, 2, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    memset(&d2, 0, sizeof(d2));
    chimera_vfs_claim_init_delegation(&d2, true, &c2);
    (void) chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d2, &conflict);
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
          d1.recall_from_backend == 0, "a local conflict starts a plain break");

    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    force_the_deadline_past(&env, &d1);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d2,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "the plain deadline revokes the holder even with the window open");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_REVOKED, "the holder is revoked");
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    quiesce(&env);
    env_close(&env);
} /* test_a_break_that_is_not_a_backend_recall_ignores_grace */

/* A conflicting claim waits on an armed claim and is granted once the holder
 * returns it. */
static void
test_a_conflicting_claim_waits_on_an_armed_claim_until_it_is_released(void)
{
    struct env                        env;
    struct chimera_claim_owner        c1, c2;
    struct chimera_vfs_claim          d1, d2;
    struct chimera_vfs_claim_conflict conflict;

    fprintf(stderr, "\ntest_a_conflicting_claim_waits_on_an_armed_claim_until_it_is_released\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    init_nfs_owner(&c2, 2, 0);
    take_delegation(&env, &d1, &c1, true);
    d1.recall_deadline_ms = 30000;
    chimera_vfs_claim_recall_arm(env.file, &d1);

    memset(&d2, 0, sizeof(d2));
    chimera_vfs_claim_init_delegation(&d2, true, &c2);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d2,
                                        &conflict) != CHIMERA_CLAIM_GRANTED,
          "a conflicting claim waits while the armed claim is out");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &d2,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "after the release the conflicting claim is granted");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    quiesce(&env);
    env_close(&env);
} /* test_a_conflicting_claim_waits_on_an_armed_claim_until_it_is_released */

/* The expiry sweep revokes an armed claim once its deadline has passed, and not
 * before. */
static void
test_the_sweep_revokes_an_armed_claim_after_the_deadline(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;

    fprintf(stderr, "\ntest_the_sweep_revokes_an_armed_claim_after_the_deadline\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    d1.recall_deadline_ms = 100;
    chimera_vfs_claim_recall_arm(env.file, &d1);

    CHECK(!chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1),
          "before the deadline nothing is revoked");
    chimera_thread_sleep_us(150000);
    CHECK(chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1),
          "after the deadline the armed claim is revoked");
    CHECK(atomic_load(&probe.revokes) == 1 &&
          d1.break_state == CHIMERA_CLAIM_BREAK_REVOKED,
          "once, and it is marked revoked");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    quiesce(&env);
    env_close(&env);
} /* test_the_sweep_revokes_an_armed_claim_after_the_deadline */

/* A recall armed in grace, with the window closed after the plain deadline,
 * for the operations that break every conflicting holder.  `op` runs the
 * operation on the file; it returns true while a holder still blocks it. */
static bool
op_unlink_breaks(struct env *env)
{
    return chimera_vfs_claim_trigger_ns_unlink(env->vfs->vfs_state, env->file,
                                               NULL, 0);
} /* op_unlink_breaks */

static bool
op_full_breaks(struct env *env)
{
    return chimera_vfs_claim_trigger_ns_full(env->vfs->vfs_state, env->file,
                                             NULL, false, NULL);
} /* op_full_breaks */

static void
a_recall_armed_in_grace_holds_the_operation(
    bool (     *op )(struct env *),
    const char *name)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;

    fprintf(stderr, "\n%s\n", name);
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    d1.recall_deadline_ms = 100;
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    chimera_vfs_claim_recall_arm(env.file, &d1);
    chimera_thread_sleep_us(150000);                      /* past the raw deadline */
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);

    CHECK(op(&env), "right after the close the operation still waits");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
          atomic_load(&probe.revokes) == 0, "and the holder is not revoked");

    chimera_thread_sleep_us(150000);                      /* one deadline after the close */
    CHECK(!op(&env), "one deadline after the close the operation goes through");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_REVOKED &&
          atomic_load(&probe.revokes) == 1, "and the holder was revoked");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    quiesce(&env);
    env_close(&env);
} /* a_recall_armed_in_grace_holds_the_operation */

static void
test_an_unlink_waits_out_a_recall_armed_in_grace(void)
{
    a_recall_armed_in_grace_holds_the_operation(
        op_unlink_breaks, "test_an_unlink_waits_out_a_recall_armed_in_grace");
} /* test_an_unlink_waits_out_a_recall_armed_in_grace */

static void
test_a_full_break_waits_out_a_recall_armed_in_grace(void)
{
    a_recall_armed_in_grace_holds_the_operation(
        op_full_breaks, "test_a_full_break_waits_out_a_recall_armed_in_grace");
} /* test_a_full_break_waits_out_a_recall_armed_in_grace */

static void
grace_write_done_cb(
    enum chimera_vfs_error    error_code,
    uint32_t                  length,
    uint32_t                  sync,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* grace_write_done_cb */

/* A plain write by another client, with no claim of its own, conflicts with a
 * write delegation.  Its recall was armed while grace was open, so the write
 * stays parked after the close until one deadline has passed, then the sweep
 * revokes the holder and the write goes through. */
static void
test_a_plain_write_waits_out_a_recall_armed_in_grace(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    int                        i;

    fprintf(stderr, "\ntest_a_plain_write_waits_out_a_recall_armed_in_grace\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    /* Long against the 20 turns of the event loop below: a turn waits 1 ms, but
     * a system timer can round that up to 16 ms. */
    d1.recall_deadline_ms = 1000;
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, true);
    chimera_vfs_claim_recall_arm(env.file, &d1);
    chimera_thread_sleep_us(1100000);                     /* past the raw deadline */
    chimera_vfs_claim_set_grace(env.vfs->vfs_state, false);

    /* No actor: the write takes the implicit claim and drives the breaks. */
    chimera_vfs_write(env.thread, &env.cred, env.handle, 0, 0, 0, 0, 0, NULL, 0,
                      grace_write_done_cb, &env);
    for (i = 0; i < 20; i++) {
        evpl_continue(env.evpl);
    }
    CHECK(!env.done, "right after the close the write is still parked");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING &&
          atomic_load(&probe.revokes) == 0, "and the holder is not revoked");
    CHECK(!chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1),
          "the sweep does not revoke it yet");

    chimera_thread_sleep_us(1100000);                     /* one deadline after the close */
    CHECK(chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1),
          "one deadline after the close the sweep revokes it");
    WAIT_FOR(env.evpl, env.done, "the parked write to complete");
    env.done = 0;
    CHECK(env.status == CHIMERA_VFS_OK, "and the write goes through");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_REVOKED &&
          atomic_load(&probe.revokes) == 1, "the holder was revoked once");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    quiesce(&env);
    env_close(&env);
} /* test_a_plain_write_waits_out_a_recall_armed_in_grace */

/* A granted record is given back while its claim stays linked: the record is
 * released once, the claim keeps its place, and releasing the claim afterwards
 * does not release the record a second time. */
static void
test_release_of_a_granted_record_keeps_the_claim_linked(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;
    uint64_t                   token;

    fprintf(stderr, "\ntest_release_of_a_granted_record_keeps_the_claim_linked\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_reclaim_delegation(&env, &d1, &c1, true);
    d1.record_session_id = 4711;
    rec_reclaim(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    token = chimera_vfs_claim_backend_take_token(env.file, &d1);
    CHECK(token != 0, "the claim hands over its record token");
    (void) chimera_vfs_claim_backend_release_record_wait(env.vfs->vfs_state,
                                                         env.file, token, NULL);
    WAIT_FOR(NULL, arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
             "the record to be released");
    CHECK(d1.backend_token == 0, "the claim holds no record");
    CHECK(d1.file == env.file, "the claim is still linked");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    chimera_thread_sleep_us(20000);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "releasing the claim does not release the record again");
    env_close(&env);
} /* test_release_of_a_granted_record_keeps_the_claim_linked */

/* A cache claim that holds a record is revoked (a courtesy reclaim that
 * never comes): the record is released at the backend exactly once, as a
 * record, and releasing the claim afterwards does not release it again. */
static void
test_revoke_releases_the_record_once(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_revoke_releases_the_record_once\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 4711);
    take_delegation(&env, &d1, &c1, true);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    chimera_vfs_claim_revoke(&d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "a revoked claim gives its record back at the backend");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    quiesce(&env);
    CHECK(arb.node[0].releases[CHIMERA_VFS_CLAIM_KLASS_RECORD] == 1,
          "the record is released exactly once");
    env_close(&env);
} /* test_revoke_releases_the_record_once */

/* A cache claim of a claim session that holds a record is kept at shutdown:
 * the claim is dropped from this process, the record is not released, and
 * releasing the claim afterwards does not release it either.  The session id
 * of a delegation is carried in record_session_id, not in the owner. */
static void
test_keep_leaves_the_record_at_the_backend(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    fprintf(stderr, "\ntest_keep_leaves_the_record_at_the_backend\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);          /* the owner carries no session id */
    take_delegation(&env, &d1, &c1, true);
    d1.record_session_id = 4711;        /* as chimera_nfs4_deleg_claim_wire does */
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    CHECK(chimera_vfs_claim_release_keep(env.thread, env.vfs->vfs_state,
                                         env.file, &d1),
          "a claim of a claim session is kept");
    CHECK(d1.backend_token == 0, "the claim forgets the record token");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    chimera_thread_sleep_us(10000);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the record was never released");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the backend still holds the record");
    env_close(&env);
} /* test_keep_leaves_the_record_at_the_backend */

/* Break callback of a delegation held by the test: give it back at once. */
static void
give_back_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   needed_mode,
    void                     *private_data)
{
    struct env *env = private_data;

    chimera_vfs_claim_release(env->vfs->vfs_state, env->file, claim);
} /* give_back_break_cb */

/* Node 0 holds a write delegation (token and record); node 1 asks for a read
 * delegation.  The backend asks node 0 to give the bits back and answers
 * "waiting": node 1 holds nothing, is not refused for good, and does not ask
 * again in a loop. */
static void
test_waiting_for_a_recall(void)
{
    struct env                 a, b;
    struct chimera_claim_owner ca, cb;
    struct chimera_vfs_claim   da, db;
    struct rec                 ra, rb;
    uint64_t                   t_ask;

    fprintf(stderr, "\ntest_waiting_for_a_recall\n");
    arb_reset();
    env_open(&a, CAPS_RECORD);
    init_nfs_owner(&ca, 1, 101);
    take_delegation(&a, &da, &ca, true);
    rec_ask(&a, &da, &ra);
    wait_rec(&ra);
    CHECK(ra.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "node 0 holds a write record");

    env_open(&b, CAPS_RECORD);
    init_nfs_owner(&cb, 2, 202);
    take_delegation(&b, &db, &cb, false);
    t_ask = mono_ms();
    rec_ask(&b, &db, &rb);
    wait_rec(&rb);
    CHECK(rb.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING,
          "the conflicting node is told to wait");
    CHECK(db.backend_token == 0, "and holds no record");
    CHECK(arb_recalls_against(0) >= 1, "the backend asked the holder to give the bits back");
    CHECK(b.file->bl_refused == 0, "waiting is not a refusal for good");
    CHECK(arb_acquires(1, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the record was not asked for without the token");
    /* Only meaningful while the gate is closed.  t_ask is taken before the
     * request, so it can only make the gate look older than it is. */
    if (mono_ms() - t_ask < CHIMERA_VFS_BL_WAIT_GATE_MS) {
        CHECK(arb_acquires(1, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
              "inside the gate the token is not asked for again");
    }

    chimera_vfs_claim_release(b.vfs->vfs_state, b.file, &db);
    env_close(&b);
    chimera_vfs_claim_release(a.vfs->vfs_state, a.file, &da);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    env_close(&a);
} /* test_waiting_for_a_recall */

/* The holder does give the bits back: after the gate the second node's next
 * request is granted. */
static void
test_the_second_request_is_granted_after_the_recall(void)
{
    struct env                 a, b;
    struct chimera_claim_owner ca, cb;
    struct chimera_vfs_claim   da, db, db2;
    struct rec                 ra, rb, rb2;

    fprintf(stderr, "\ntest_the_second_request_is_granted_after_the_recall\n");
    arb_reset();
    env_open(&a, CAPS_RECORD);
    init_nfs_owner(&ca, 1, 101);
    take_delegation(&a, &da, &ca, true);
    da.break_cb   = give_back_break_cb;
    da.cb_private = &a;
    rec_ask(&a, &da, &ra);
    wait_rec(&ra);

    env_open(&b, CAPS_RECORD);
    init_nfs_owner(&cb, 2, 202);
    take_delegation(&b, &db, &cb, false);
    rec_ask(&b, &db, &rb);
    wait_rec(&rb);
    CHECK(rb.outcome == CHIMERA_VFS_CLAIM_OUTCOME_WAITING, "the first request waits");
    chimera_vfs_claim_release(b.vfs->vfs_state, b.file, &db);

    /* The holder's delegation and then its token are given back. */
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    {
        uint64_t t0 = mono_ms();

        WAIT_FOR(NULL, mono_ms() - t0 > CHIMERA_VFS_BL_WAIT_GATE_MS + 100, "the wait gate to open");
    }

    take_delegation(&b, &db2, &cb, false);
    rec_ask(&b, &db2, &rb2);
    wait_rec(&rb2);
    CHECK(rb2.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED,
          "after the recall and the gate the request is granted");
    CHECK(db2.backend_token != 0, "with a record token");
    chimera_vfs_claim_release(b.vfs->vfs_state, b.file, &db2);
    wait_releases(1, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    env_close(&b);
    env_close(&a);
} /* test_the_second_request_is_granted_after_the_recall */

/* Refused for good, at the token and at the record. */
static void
test_refused_for_good(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1, d2;
    struct rec                 r1, r2;

    fprintf(stderr, "\ntest_refused_for_good\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 1);

    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_RECORD;
    take_delegation(&env, &d1, &c1, false);
    rec_ask(&env, &d1, &r1);
    wait_rec(&r1);
    CHECK(r1.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "a refused record is refused");
    CHECK(d1.backend_token == 0, "and holds no record token");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);

    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    take_delegation(&env, &d2, &c1, true);
    rec_ask(&env, &d2, &r2);
    wait_rec(&r2);
    CHECK(r2.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "a refused token refuses the record");
    CHECK(env.file->bl_refused != 0, "and the file remembers the refusal");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record was not asked for behind a refused token");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    env_close(&env);
} /* test_refused_for_good */

/* A refused escalation keeps the token already held: the backend still holds
 * it, so chimera must not forget it. */
static void
test_refused_escalation_keeps_the_hold(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1, d2;
    struct rec                 r1, r2;

    fprintf(stderr, "\ntest_refused_escalation_keeps_the_hold\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 1);

    take_delegation(&env, &d1, &c1, false);
    rec_ask(&env, &d1, &r1);
    wait_rec(&r1);
    CHECK(r1.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the read delegation holds a record");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);

    /* The token stays held (idle for an hour); a write needs W on top. */
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    take_delegation(&env, &d2, &c1, true);
    rec_ask(&env, &d2, &r2);
    wait_rec(&r2);
    CHECK(r2.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the escalation is refused");
    CHECK(env.file->bl_token != 0, "the token already held is not forgotten");
    CHECK((env.file->bl_held_used & CHIMERA_CLAIM_R) != 0, "and still covers R");
    CHECK((env.file->bl_refused & CHIMERA_CLAIM_W) != 0, "W is remembered as refused");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    env_close(&env);
} /* test_refused_escalation_keeps_the_hold */

/* ---- queued releases, parked records, threads ---------------------------- */

/* Holds the VFS service thread, so work queued for it stays queued and a
 * parked request stays parked. */
struct test_semaphore {
    evpl_mutex_t lock;
    evpl_cond_t  cond;
    unsigned     count;
};

static void
test_semaphore_init(struct test_semaphore *sem)
{
    evpl_mutex_init(&sem->lock, NULL);
    evpl_cond_init(&sem->cond, NULL);
    sem->count = 0;
} /* test_semaphore_init */

static void
test_semaphore_post(struct test_semaphore *sem)
{
    evpl_mutex_lock(&sem->lock);
    sem->count++;
    evpl_cond_signal(&sem->cond);
    evpl_mutex_unlock(&sem->lock);
} /* test_semaphore_post */

static void
test_semaphore_wait(struct test_semaphore *sem)
{
    evpl_mutex_lock(&sem->lock);
    while (sem->count == 0) {
        evpl_cond_wait(&sem->cond, &sem->lock);
    }
    sem->count--;
    evpl_mutex_unlock(&sem->lock);
} /* test_semaphore_wait */

static void
test_semaphore_destroy(struct test_semaphore *sem)
{
    evpl_cond_destroy(&sem->cond);
    evpl_mutex_destroy(&sem->lock);
} /* test_semaphore_destroy */

struct blocker {
    struct chimera_vfs_thread_call call;
    struct test_semaphore          entered;
    struct test_semaphore          go;
    _Atomic int                    left;
};

static void
block_call(void *arg)
{
    struct blocker *b = arg;

    test_semaphore_post(&b->entered);
    test_semaphore_wait(&b->go);
    /* The blocker can be gone after this. */
    atomic_store(&b->left, 1);
} /* block_call */

/* Wait until the arbiter holds no record of `node` (every release of a
 * claim's record has reached the backend). */
static void
wait_no_records(int node)
{
    WAIT_FOR(NULL, arb_tokens_held(node, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
             "the records to be released");
} /* wait_no_records */

/* Hold the service thread in a call posted to it.  Returns once the thread is
 * held.  A backend request that blocks would not do: one that can be decided
 * at once is sent from the asking thread, not from the service thread. */
static void
block_service_thread(
    struct env     *env,
    struct blocker *b)
{
    memset(b, 0, sizeof(*b));
    test_semaphore_init(&b->entered);
    test_semaphore_init(&b->go);
    b->call.fn           = block_call;
    b->call.private_data = b;
    chimera_vfs_thread_call_post(env->vfs->vfs_state->service_thread, &b->call);
    test_semaphore_wait(&b->entered);
} /* block_service_thread */

static void
unblock_service_thread(struct blocker *b)
{
    test_semaphore_post(&b->go);
    WAIT_FOR(NULL, atomic_load(&b->left), "the service thread to go on");
    test_semaphore_destroy(&b->entered);
    test_semaphore_destroy(&b->go);
} /* unblock_service_thread */

/* A record is released and the next one asked for while the release is still
 * queued: the request that carries the queued release to the backend must
 * send it as the klass it was queued with. */
static void
test_a_flushed_record_release_keeps_its_klass(void)
{
    struct env                 env;
    struct blocker             blk;
    struct chimera_claim_owner c1, c2;
    struct chimera_vfs_claim   d1, d2;
    struct rec                 r1, r2;
    uint64_t                   tok1;

    fprintf(stderr, "\ntest_a_flushed_record_release_keeps_its_klass\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);
    init_nfs_owner(&c2, 2, 12);

    take_delegation(&env, &d1, &c1, false);
    rec_ask(&env, &d1, &r1);
    wait_rec(&r1);
    CHECK(r1.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the first record is granted");
    tok1 = d1.backend_token;
    CHECK(arb_token_exists(tok1), "and held at the arbiter");

    block_service_thread(&env, &blk);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the release is still queued: the service thread is held");

    take_delegation(&env, &d2, &c2, false);
    rec_ask(&env, &d2, &r2);
    wait_rec(&r2);
    CHECK(r2.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the next record is granted");
    CHECK(!arb_token_exists(tok1), "the arbiter holds no record for the first holder");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the backend saw one record release");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 0,
          "and no range release for it");

    unblock_service_thread(&blk);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    wait_no_records(0);
    env_close(&env);
} /* test_a_flushed_record_release_keeps_its_klass */

struct probe {
    _Atomic int done;
};

static void
probe_cb(
    enum chimera_vfs_error                     error_code,
    uint8_t                                    granted,
    uint64_t                                   token,
    const struct chimera_claim_range_conflict *conflict,
    void                                      *private_data)
{
    struct probe *p = private_data;

    atomic_store(&p->done, 1);
} /* probe_cb */

/* The same, through the drain that runs in front of a range probe. */
static void
test_a_drained_record_release_keeps_its_klass(void)
{
    struct env                 env;
    struct blocker             blk;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r1;
    struct probe               pr = { 0 };
    uint64_t                   tok1;

    fprintf(stderr, "\ntest_a_drained_record_release_keeps_its_klass\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);

    take_delegation(&env, &d1, &c1, false);
    rec_ask(&env, &d1, &r1);
    wait_rec(&r1);
    CHECK(r1.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    tok1 = d1.backend_token;

    block_service_thread(&env, &blk);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the release is still queued: the service thread is held");

    chimera_vfs_claim_backend_test_range(env.thread, env.vfs->vfs_state, env.file,
                                         env.file->fh, env.file->fh_len,
                                         env.file->fh_hash, 0, 0, 100, &c1,
                                         probe_cb, &pr);
    WAIT_FOR(env.evpl, atomic_load(&pr.done), "the range test to answer");
    CHECK(!arb_token_exists(tok1), "the arbiter holds no record for the holder");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the backend saw one record release");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 0,
          "and no range release for it");

    unblock_service_thread(&blk);
    env_close(&env);
} /* test_a_drained_record_release_keeps_its_klass */

/* The record is decided from the token acquire's completion, on the VFS
 * service thread; the request that asked runs on another thread.  The backend
 * request is made on the service thread, and the answer is delivered on the
 * thread that asked. */
static void
test_a_record_is_decided_on_the_service_thread_and_answered_on_the_asking_thread(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r1;
    struct blocker             blk;

    fprintf(stderr, "\ntest_a_record_is_decided_on_the_service_thread_and_answered_on_"
            "the_asking_thread\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 11);

    block_service_thread(&env, &blk);

    take_delegation(&env, &d1, &c1, false);
    rec_ask(&env, &d1, &r1);
    CHECK(!atomic_load(&r1.fired), "the record is parked: the service thread is held");

    unblock_service_thread(&blk);
    wait_rec(&r1);
    CHECK(r1.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    CHECK(env.vfs->vfs_state->service_thread != env.thread,
          "the service thread is not the asking thread");
    CHECK(arb.node[0].rec_thread == env.vfs->vfs_state->service_thread,
          "the backend request was made on the service thread");
    CHECK(!evpl_thread_equal(arb.node[0].rec_ran_on, evpl_current_thread()),
          "and the backend ran off the asking thread");
    CHECK(evpl_thread_equal(r1.ran_on, evpl_current_thread()),
          "the answer was delivered on the asking thread");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    env_close(&env);
} /* test_a_record_is_decided_on_the_service_thread_and_answered_on_the_asking_thread */

/* A record waiting for the token whose claim is revoked or released first is
 * answered as refused, and nothing is left behind. */
static void
parked_record_loses_its_claim(bool release)
{
    struct env                 env;
    struct blocker             blk;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r1;
    int                        refs;

    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 11);

    block_service_thread(&env, &blk);

    refs = env.file->refcount;
    take_delegation(&env, &d1, &c1, false);
    rec_ask(&env, &d1, &r1);
    CHECK(!atomic_load(&r1.fired), "the record is parked: the token is not held");

    if (release) {
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    } else {
        chimera_vfs_claim_revoke(&d1);
    }
    unblock_service_thread(&blk);
    wait_rec(&r1);
    CHECK(r1.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED,
          "the record of a claim that went away is refused");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "no record was asked for it");
    /* The service thread drops its own references a moment after it has
     * answered: the count settles back to what it was. */
    WAIT_FOR(NULL, env.file->refcount == refs, "the service thread to drop its references");
    CHECK(env.file->refcount == refs, "no reference is left behind");
    if (!release) {
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    }
    env_close(&env);
} /* parked_record_loses_its_claim */

static void
test_a_parked_record_whose_claim_is_revoked_is_refused(void)
{
    fprintf(stderr, "\ntest_a_parked_record_whose_claim_is_revoked_is_refused\n");
    parked_record_loses_its_claim(false);
} /* test_a_parked_record_whose_claim_is_revoked_is_refused */

static void
test_a_parked_record_whose_claim_is_released_is_refused(void)
{
    fprintf(stderr, "\ntest_a_parked_record_whose_claim_is_released_is_refused\n");
    parked_record_loses_its_claim(true);
} /* test_a_parked_record_whose_claim_is_released_is_refused */

struct drain_probe {
    struct chimera_vfs_thread_call call;
    struct chimera_vfs_thread_call second;
    int                            first_ran;
    int                            second_ran;
    struct chimera_vfs_thread     *thread;
};

static void
drain_probe_second(void *private_data)
{
    struct drain_probe *p = private_data;

    p->second_ran = 1;
} /* drain_probe_second */

static void
drain_probe_first(void *private_data)
{
    struct drain_probe *p = private_data;

    p->first_ran           = 1;
    p->second.fn           = drain_probe_second;
    p->second.private_data = p;
    chimera_vfs_thread_call_post(p->thread, &p->second);
} /* drain_probe_first */

/* A call still queued when the thread is destroyed runs, and so does a call
 * that one of them posts: a record answer must not be lost at shutdown. */
static void
test_thread_destroy_runs_the_calls_still_queued(void)
{
    struct env         env;
    struct drain_probe p;

    fprintf(stderr, "\ntest_thread_destroy_runs_the_calls_still_queued\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    memset(&p, 0, sizeof(p));
    p.thread            = env.thread;
    p.call.fn           = drain_probe_first;
    p.call.private_data = &p;
    env_close_with_late_call(&env, &p.call);
    CHECK(p.first_ran == 1, "the queued call ran at thread destroy");
    CHECK(p.second_ran == 1, "and so did the call it posted");
} /* test_thread_destroy_runs_the_calls_still_queued */

/* The backend recalls a record that a delegation holds: the delegation is
* told to break, to nothing (an NFSv4 delegation cannot be downgraded). */
static void
test_a_record_recall_breaks_the_holding_delegation(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_record_recall_breaks_the_holding_delegation\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, atomic_load(&probe.breaks) == 1,
             "the delegation to be told to break");
    CHECK(probe.last_step == 0, "the break is to nothing");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "the delegation is breaking");
    CHECK(d1.recall_from_backend == 1, "and it is marked as recalled by the backend");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record is still held until the holder gives it back");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the record is given back");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1, "exactly once");
    CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state, CHIMERA_VFS_CLAIM_RECALL_RECEIVED) == 1,
          "one recall received");
    CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state, CHIMERA_VFS_CLAIM_RECALL_BROKEN) == 1,
          "one holder broken");
    CHECK(chimera_vfs_claim_metrics_samples(env.vfs->vfs_state) == 1, "one recall duration sampled");
    env_close(&env);
} /* test_a_record_recall_breaks_the_holding_delegation */

/* The recall arrives between the backend's grant and the completion that
 * attaches the token: it is held and acted on once the token is attached. */
static void
test_a_recall_before_the_record_is_attached_is_held(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_recall_before_the_record_is_attached_is_held\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);

    evpl_mutex_lock(&arb.lock);
    arb.recall_on_grant = 1 << CHIMERA_VFS_CLAIM_KLASS_RECORD;
    arb_defer_next      = true;
    evpl_mutex_unlock(&arb.lock);

    rec_ask(&env, &d1, &r);
    /* The backend has made its recall call and holds the answer back.  The
     * service thread is this thread: once the post is taken, a step has run
     * with the recall parked and the record request still in flight. */
    WAIT_FOR(env.evpl, arb_deferred != NULL && !step_queued(&env),
             "the service step to run with the record in flight");
    CHECK(atomic_load(&probe.breaks) == 0, "nothing breaks before the token is attached");
    CHECK(rec_recalls_parked(&env), "the recall is held");
    arb_deferred->complete(arb_deferred);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    WAIT_FOR(env.evpl, atomic_load(&probe.breaks) == 1,
             "the held recall to break the delegation");
    CHECK(d1.backend_token != 0, "the token is attached");
    CHECK(d1.recall_from_backend == 1, "the break is marked as backend recalled");
    WAIT_FOR(env.evpl, !rec_recalls_parked(&env), "the recall entries to be consumed");
    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->bl_rec_inflight == 0, "no record request is counted in flight");
    evpl_mutex_unlock(&env.file->lock);

    CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state, CHIMERA_VFS_CLAIM_RECALL_HELD) == 1, "one recall held");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    env_close(&env);
} /* test_a_recall_before_the_record_is_attached_is_held */

/* A recall that lets the holder keep the read bit: the holder gives back the
 * write bit and keeps one token with the read bit. */
static void
test_a_partial_release_keeps_the_retained_token(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   dr, dw;
    uint8_t                    held_before, held_after;

    fprintf(stderr, "\ntest_a_partial_release_keeps_the_retained_token\n");
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000; /* an idle release is a different rule */
    init_nfs_owner(&c1, 1, 11);

    take_delegation(&env, &dr, &c1, false);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1, "the read delegation asks once");
    take_delegation(&env, &dw, &c1, true);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 2, "the write delegation escalates once");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dw);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 2, "releasing it asks for nothing");
    held_before = arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);
    CHECK((held_before & CHIMERA_CLAIM_W) != 0, "the token still covers the write bit");

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, CHIMERA_CLAIM_R);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    quiesce(&env);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    held_after = arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);
    CHECK(held_after == CHIMERA_CLAIM_R, "the backend holds the retained read bit only");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "as one token, not two");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 2,
          "the node did not ask the backend again for what it kept");

    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->bl_state == CHIMERA_VFS_BL_HELD, "the node is still holding");
    CHECK(env.file->bl_held_used == CHIMERA_CLAIM_R, "with the retained bits only");
    CHECK(env.file->bl_token != 0, "and still knows its token");
    evpl_mutex_unlock(&env.file->lock);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    env_close(&env);
} /* test_a_partial_release_keeps_the_retained_token */

/* A read delegation asks for a record that needs the node's I/O lock in CR.
 * If the node still keeps its write token from an earlier write delegation,
 * it must downgrade that token to R before asking for the record. */
static void
test_a_read_delegation_downgrades_a_write_token(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   dw, dr;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_read_delegation_downgrades_a_write_token\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);

    take_delegation(&env, &dw, &c1, true);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1,
                    "the write delegation asks for the write token");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "the token holds the write bit");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dw);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the write token is kept while the file is not idle");

    take_delegation(&env, &dr, &c1, false);
    rec_ask(&env, &dr, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the read record is granted");
    WAIT_FOR(NULL, arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
             "the read delegation asks to drop the write bit");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    CHECK(arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == CHIMERA_CLAIM_R,
          "the token keeps only the read bit");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the downgrade kept one token");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the read delegation did not ask for a new token");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the read delegation record is granted");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    env_close(&env);
} /* test_a_read_delegation_downgrades_a_write_token */

static void
link_open(
    struct env                 *env,
    struct chimera_vfs_claim   *claim,
    struct chimera_claim_owner *owner,
    uint8_t                     access);

/* A read record waits for the token to give the write bit back.  While an
 * open holds that bit the record is refused at once: the open that asks for a
 * delegation is not held up by it. */
static void
test_a_read_delegation_is_refused_while_an_open_writes(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   op, dr;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_read_delegation_is_refused_while_an_open_writes\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);

    link_open(&env, &op, &c1, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1,
                    "the write open asks for the write token");

    take_delegation(&env, &dr, &c1, false);
    rec_ask(&env, &dr, &r);
    wait_rec(&r);

    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the read record is refused");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "the token keeps the write bit");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "no record was made");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &op);
    env_close(&env);
} /* test_a_read_delegation_is_refused_while_an_open_writes */

/* The same when the open links while the record waits for the token. */
static void
test_a_parked_read_record_is_refused_when_an_open_takes_write(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   op, dr;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_parked_read_record_is_refused_when_an_open_takes_write\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);

    arb_defer_token_next();
    take_delegation(&env, &dr, &c1, false);
    rec_ask(&env, &dr, &r);
    WAIT_FOR(NULL, arb_deferred != NULL, "the read token is asked for");
    CHECK(!atomic_load(&r.fired), "the record waits for the token");

    link_open(&env, &op, &c1, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    arb_complete_deferred();
    wait_rec(&r);

    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the read record is refused");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "no record was made");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "the token ends with the write bit");
    CHECK(atomic_load(&r.answers) == 1, "the record was answered once");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &op);
    env_close(&env);
} /* test_a_parked_read_record_is_refused_when_an_open_takes_write */

/* What a write OPEN does before it is answered: wait until the token covers
 * the write bit. */
struct cover_answer {
    _Atomic int done;
    enum chimera_vfs_error result;
};

static void
cover_answer_cb(
    enum chimera_vfs_error result,
    void                  *private_data)
{
    struct cover_answer *c = private_data;

    c->result = result;
    atomic_store(&c->done, 1);
} /* cover_answer_cb */

/* The same when the open links while the token is giving the write bit back
 * for the record. */
static void
test_a_read_record_is_refused_when_write_returns_during_a_downgrade(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   dw, dr, op;
    struct rec                 r;
    struct cover_answer        cover;

    fprintf(stderr, "\ntest_a_read_record_is_refused_when_write_returns_during_a_downgrade\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);

    take_delegation(&env, &dw, &c1, true);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1,
                    "the write delegation asks for the write token");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dw);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    arb_defer_release();
    take_delegation(&env, &dr, &c1, false);
    rec_ask(&env, &dr, &r);
    WAIT_FOR(NULL, arb_deferred_release != NULL, "the write bit is being given back");
    CHECK(!atomic_load(&r.fired), "the record waits for the downgrade");

    link_open(&env, &op, &c1, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    atomic_store(&cover.done, 0);
    chimera_vfs_cover_wait(env.thread, &env.cred, env.fh, env.fh_len,
                           chimera_vfs_hash(env.fh, env.fh_len), CHIMERA_CLAIM_W,
                           CHIMERA_VFS_COVER_UNBOUNDED, cover_answer_cb, &cover);
    CHECK(!atomic_load(&cover.done),
          "the write open is not answered while the write bit is on its way back");
    arb_complete_deferred_release();
    wait_rec(&r);
    WAIT_FOR(env.evpl, atomic_load(&cover.done), "the write open to be answered");
    CHECK(cover.result == CHIMERA_VFS_OK, "the write open gets its token");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "the write bit is held when the write open is answered");

    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the read record is refused");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "no record was made");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "the token ends with the write bit");
    CHECK(atomic_load(&r.answers) == 1, "the record was answered once");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &op);
    env_close(&env);
} /* test_a_read_record_is_refused_when_write_returns_during_a_downgrade */

/* After a partial release a write needs the write bit again: one escalation
 * that replaces the kept token, not a second token. */
static void
test_a_write_after_a_partial_release_escalates_the_kept_token(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   dr, dw;

    fprintf(stderr, "\ntest_a_write_after_a_partial_release_escalates_the_kept_token\n");
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);
    take_delegation(&env, &dr, &c1, false);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1, "the read delegation asks once");
    take_delegation(&env, &dw, &c1, true);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 2, "two asks to reach read and write");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dw);
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, CHIMERA_CLAIM_R);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    quiesce(&env);

    take_delegation(&env, &dw, &c1, true);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 3, "one escalation for the write bit");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the kept token was replaced, no second token");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "and it covers the write bit again");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dw);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    env_close(&env);
} /* test_a_write_after_a_partial_release_escalates_the_kept_token */

/* A record request that parks while a partial release is still in flight
 * must be woken once the release lands the node back in HELD with bits that
 * already cover it: chimera_vfs_bl_release_complete has to pump parked I/O
 * and record requests the same way a fresh grant does. */
static void
test_a_record_parked_across_a_partial_release_is_woken(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   dr, dw;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_record_parked_across_a_partial_release_is_woken\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000; /* an idle release is a different rule */
    init_nfs_owner(&c1, 1, 11);

    take_delegation(&env, &dr, &c1, false);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1, "the read delegation asks once");
    take_delegation(&env, &dw, &c1, true);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 2, "the write delegation escalates once");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dw);

    /* Hold the backend's answer to the retained release back, so the record
     * ask below parks while the node is still RELEASING. */
    arb_defer_release();
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, CHIMERA_CLAIM_R);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);

    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->bl_state == CHIMERA_VFS_BL_RELEASING, "the release is still in flight");
    evpl_mutex_unlock(&env.file->lock);

    /* A read delegation asks for its record while the token is RELEASING:
     * nothing covers it yet, so the request parks rather than answering. */
    rec_ask(&env, &dr, &r);
    chimera_thread_sleep_us(20000);
    CHECK(!atomic_load(&r.fired), "the record request is parked, not answered yet");

    /* The backend's answer lands: the node keeps the read bit.  The parked
     * record request needs only the read bit, so it must be woken now. */
    arb_complete_deferred_release();

    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED,
          "the record is granted once the retained bits cover it");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    env_close(&env);
} /* test_a_record_parked_across_a_partial_release_is_woken */

/* Closing the node while a record recall is still queued on a file frees the
 * entry.  The leak check of the sanitizer build is the assertion. */
static void
test_teardown_frees_a_recall_still_queued(void)
{
    struct env env;

    fprintf(stderr, "\ntest_teardown_frees_a_recall_still_queued\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);

    /* A record request counted in flight keeps a recall for a token nothing
     * holds parked: the service step does not drop it. */
    evpl_mutex_lock(&env.file->lock);
    env.file->bl_rec_inflight++;
    evpl_mutex_unlock(&env.file->lock);
    chimera_vfs_claim_backend_record_recall(env.vfs->vfs_state, env.file->fh,
                                            env.file->fh_len, env.file->fh_hash,
                                            77, 0);
    WAIT_FOR(env.evpl, !step_queued(&env), "the service step to see the recall");
    CHECK(rec_recalls_parked(&env), "the recall is still queued");
    env_close(&env);
} /* test_teardown_frees_a_recall_still_queued */

/* A recall for a token no claim holds (already released) is dropped, and
 * nothing is broken. */
static void
test_a_recall_of_a_released_record_is_dropped(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    struct rec                 r;
    uint64_t                   tok;

    fprintf(stderr, "\ntest_a_recall_of_a_released_record_is_dropped\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    tok = d1.backend_token;

    /* Release the claim, wait until the record is gone at the backend, then
     * deliver a late recall for the token it had. */
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    chimera_vfs_claim_backend_record_recall(env.vfs->vfs_state, env.file->fh,
                                            env.file->fh_len, env.file->fh_hash,
                                            tok, 0);
    WAIT_FOR(NULL, !rec_recalls_parked(&env), "the stale recall to be dropped");
    quiesce(&env);
    CHECK(atomic_load(&probe.breaks) == 0, "nothing was broken");
    CHECK(atomic_load(&probe.revokes) == 0, "nothing was revoked");
    CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state, CHIMERA_VFS_CLAIM_RECALL_STALE) == 1, "one stale recall")
    ;
    CHECK(chimera_vfs_claim_metrics_samples(env.vfs->vfs_state) == 0, "a dropped recall is not timed");
    env_close(&env);
} /* test_a_recall_of_a_released_record_is_dropped */

/* The holder's client is dead (its lease expired): the recall revokes at once
 * and gives the record back; no break is sent. */
static void
test_a_recall_of_a_dead_clients_delegation_revokes_at_once(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_recall_of_a_dead_clients_delegation_revokes_at_once\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 0);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);

    atomic_store(&probe.alive, 0);
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, atomic_load(&probe.revokes) == 1,
             "the dead client's delegation to be revoked");
    CHECK(atomic_load(&probe.breaks) == 0, "no break was sent to a dead client");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_REVOKED, "the delegation is revoked");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the record is released at the backend");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1, "and only once");
    CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state, CHIMERA_VFS_CLAIM_RECALL_REVOKED_DEAD) == 1,
          "one dead-client revoke");
    CHECK(chimera_vfs_claim_metrics_samples(env.vfs->vfs_state) == 0, "a recall that was never sent is not timed");
    env_close(&env);
} /* test_a_recall_of_a_dead_clients_delegation_revokes_at_once */

/* A recall that finds its holder takes the hold under the lock and drops it
 * once, whatever the recall ends in. */
static void
test_a_record_recall_pins_and_unpins_the_holder(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_record_recall_pins_and_unpins_the_holder\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 11);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, atomic_load(&probe.breaks) == 1,
             "the delegation to be told to break");
    WAIT_FOR(env.evpl, atomic_load(&probe.unholds) == 1,
             "the hold to be dropped after the break");
    CHECK(atomic_load(&probe.holds) == 1, "one hold was taken");

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0); /* already breaking */
    WAIT_FOR(env.evpl, atomic_load(&probe.holds) == 2,
             "the second recall to pin the holder");
    WAIT_FOR(env.evpl, atomic_load(&probe.unholds) == 2, "and unpin it");
    CHECK(atomic_load(&probe.breaks) == 1, "an already breaking claim is not told again");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(atomic_load(&probe.holds) == atomic_load(&probe.unholds),
          "every hold was dropped");
    env_close(&env);
} /* test_a_record_recall_pins_and_unpins_the_holder */

/* A dead client's holder is revoked at once, and the hold covers the revoke
 * callback too. */
static void
test_a_dead_holder_is_pinned_across_its_revoke_callback(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_dead_holder_is_pinned_across_its_revoke_callback\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 11);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);

    atomic_store(&probe.alive, 0);
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, atomic_load(&probe.unholds) == 1,
             "the hold to be dropped after the revoke");
    CHECK(atomic_load(&probe.revokes) == 1, "the dead holder was revoked");
    CHECK(atomic_load(&probe.holds) == 1, "with one hold");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once");
    CHECK(atomic_load(&probe.holds) == atomic_load(&probe.unholds),
          "every hold was dropped");
    env_close(&env);
} /* test_a_dead_holder_is_pinned_across_its_revoke_callback */

/* The owner is going away: the try-get fails.  The recall must touch nothing
 * and lose nothing: the claim's own release gives the record back, once. */
static void
test_a_recall_of_a_holder_that_is_going_away_is_left_to_its_release(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    struct rec                 r;

    fprintf(stderr, "\ntest_a_recall_of_a_holder_that_is_going_away_is_left_to_its_release\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 11);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    rec_ask(&env, &d1, &r);
    wait_rec(&r);

    atomic_store(&probe.hold_ok, 0);
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, atomic_load(&probe.holds) == 1, "the recall to try the hold");
    quiesce(&env);
    CHECK(atomic_load(&probe.breaks) == 0, "no break for a holder that is going away");
    CHECK(atomic_load(&probe.revokes) == 0, "and no revoke");
    CHECK(atomic_load(&probe.unholds) == 0, "a failed hold is not dropped");
    CHECK(d1.recall_from_backend == 0, "the claim carries no recall flag");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0,
          "the record is still held");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1); /* the cleanup that was waiting */
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once, by the release");
    env_close(&env);
} /* test_a_recall_of_a_holder_that_is_going_away_is_left_to_its_release */

/* Set the break deadline of `claim` into the past, as the clock would. */
static void
force_the_deadline_past(
    struct env               *env,
    struct chimera_vfs_claim *claim)
{
    evpl_mutex_lock(&env->file->lock);
    claim->break_deadline = 1;
    evpl_mutex_unlock(&env->file->lock);
} /* force_the_deadline_past */

/* A delegation the backend recalled and that is breaking, with a deadline far
 * enough away that neither the test's own pace nor any timer can reach it. */
static void
take_a_recalled_delegation(
    struct env                 *env,
    struct chimera_claim_owner *owner,
    struct chimera_vfs_claim   *claim,
    struct deleg_probe         *probe)
{
    struct rec r;

    init_nfs_owner(owner, 1, 11);
    take_delegation_with_probe(env, claim, owner, true, probe);
    claim->recall_deadline_ms = 3600 * 1000;
    rec_ask(env, claim, &r);
    wait_rec(&r);
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env->evpl, atomic_load(&probe->breaks) == 1,
             "the delegation to be told to break");
} /* take_a_recalled_delegation */

/* The expired test is true only for a claim the backend recalled, that is
 * breaking, and whose deadline passed. */
static void
test_recall_expired_needs_a_backend_recall_a_break_and_a_passed_deadline(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    struct rec                 r;

    fprintf(stderr, "\ntest_recall_expired_needs_a_backend_recall_a_break_and_a_passed_deadline\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 11);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    d1.recall_deadline_ms = 3600 * 1000;
    CHECK(!chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d1),
          "an idle claim is not expired");

    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    WAIT_FOR(env.evpl, atomic_load(&probe.breaks) == 1,
             "the delegation to be told to break");
    CHECK(!chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d1),
          "breaking, deadline in the future");

    force_the_deadline_past(&env, &d1);
    CHECK(chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d1),
          "breaking, deadline passed");

    evpl_mutex_lock(&env.file->lock);
    d1.recall_from_backend = false;
    evpl_mutex_unlock(&env.file->lock);
    CHECK(!chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d1),
          "a break the backend did not start is not this test's");
    evpl_mutex_lock(&env.file->lock);
    d1.recall_from_backend = true;
    evpl_mutex_unlock(&env.file->lock);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    env_close(&env);
} /* test_recall_expired_needs_a_backend_recall_a_break_and_a_passed_deadline */

/* revoke_if_expired revokes once, gives the record back once, and a second
 * call, or a late release, does nothing more. */
static void
test_revoke_if_expired_revokes_once_and_the_record_goes_back_once(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;

    fprintf(stderr, "\ntest_revoke_if_expired_revokes_once_and_the_record_goes_back_once\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    take_a_recalled_delegation(&env, &c1, &d1, &probe);

    CHECK(!chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1),
          "not expired: not revoked");
    CHECK(atomic_load(&probe.revokes) == 0, "and no revoke callback ran");
    CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state, CHIMERA_VFS_CLAIM_RECALL_REVOKED_DEADLINE) == 0,
          "no deadline revoke yet");

    force_the_deadline_past(&env, &d1);
    CHECK(chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1),
          "expired: revoked");
    CHECK(!chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1),
          "second call: already revoked");
    CHECK(atomic_load(&probe.revokes) == 1, "the revoke callback ran once");
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_REVOKED, "the claim is revoked");
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1); /* a late DELEGRETURN */
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "a late return releases nothing more");
    CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state, CHIMERA_VFS_CLAIM_RECALL_REVOKED_DEADLINE) == 1,
          "one deadline revoke, the no-op call did not count");
    CHECK(chimera_vfs_claim_metrics_samples(env.vfs->vfs_state) == 1, "the revoked recall was timed once");
    env_close(&env);
} /* test_revoke_if_expired_revokes_once_and_the_record_goes_back_once */

/* A claim released between the collect and the revoke is left alone. */
static void
test_revoke_if_expired_ignores_a_claim_that_is_no_longer_linked(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;

    fprintf(stderr, "\ntest_revoke_if_expired_ignores_a_claim_that_is_no_longer_linked\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    take_a_recalled_delegation(&env, &c1, &d1, &probe);

    force_the_deadline_past(&env, &d1);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);

    CHECK(!chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1),
          "a released claim is not revoked");
    CHECK(atomic_load(&probe.revokes) == 0, "and no revoke callback ran");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record went back once, by the release");
    env_close(&env);
} /* test_revoke_if_expired_ignores_a_claim_that_is_no_longer_linked */

/* The sweeper collects an expired claim; the claim then changes before the
 * revoke runs.  The revoke tests the claim again under the file lock, so it
 * does nothing.  `what` says how the claim changed. */
enum change {
    CHANGE_DEADLINE_EXTENDED,
    CHANGE_ACKED,
    CHANGE_RELEASED,
};

struct revoke_run {
    struct chimera_vfs_state *state;
    struct chimera_vfs_claim *claim;
    bool                      revoked;
};

static void *
revoke_run_fn(void *arg)
{
    struct revoke_run *run = arg;

    run->revoked = chimera_vfs_claim_revoke_if_expired(run->state, run->claim);
    return NULL;
} /* revoke_run_fn */

static void
revoke_after_a_change(
    enum change change,
    const char *what)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;
    bool                       revoked;

    fprintf(stderr, "\ntest_the_revoke_tests_again_under_the_lock (%s)\n", what);
    arb_reset();
    env_open(&env, CAPS_RECORD);
    take_a_recalled_delegation(&env, &c1, &d1, &probe);

    force_the_deadline_past(&env, &d1);
    CHECK(chimera_vfs_claim_recall_expired(env.vfs->vfs_state, &d1),
          "the collect finds it expired");

    if (change == CHANGE_RELEASED) {
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
        wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
        revoked = chimera_vfs_claim_revoke_if_expired(env.vfs->vfs_state, &d1);
    } else {
        /* The claim changes while the revoke waits for the file lock: it
         * has looked at the claim, then the lock is taken by someone else
         * who changes it.  The revoke must look again once it has the lock. */
        struct revoke_run    run = { .state = env.vfs->vfs_state, .claim = &d1 };
        evpl_native_thread_t th;

        evpl_mutex_lock(&env.file->lock);
        evpl_native_thread_create(&th, NULL, revoke_run_fn, &run);
        chimera_thread_sleep_us(150 * 1000);
        if (change == CHANGE_DEADLINE_EXTENDED) {
            d1.break_deadline = chimera_vfs_now_ticks() +
                chimera_vfs_ns_to_ticks(3600ULL * 1000000000ULL);
        } else {
            d1.break_state = CHIMERA_CLAIM_BREAK_ACKED;
        }
        evpl_mutex_unlock(&env.file->lock);
        evpl_native_thread_join(th, NULL);
        revoked = run.revoked;
    }

    CHECK(!revoked, "the revoke does not run for a claim that changed");
    CHECK(atomic_load(&probe.revokes) == 0, "no revoke callback ran");
    CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state,
                                           CHIMERA_VFS_CLAIM_RECALL_REVOKED_DEADLINE) == 0,
          "the deadline revoke counter did not move");
    if (change != CHANGE_RELEASED) {
        CHECK(d1.break_state != CHIMERA_CLAIM_BREAK_REVOKED, "the claim is not revoked");
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
        wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    }
    quiesce(&env);
    env_close(&env);
} /* revoke_after_a_change */

static void
test_the_revoke_tests_again_under_the_lock(void)
{
    revoke_after_a_change(CHANGE_DEADLINE_EXTENDED, "deadline extended");
    revoke_after_a_change(CHANGE_ACKED, "acked");
    revoke_after_a_change(CHANGE_RELEASED, "released");
} /* test_the_revoke_tests_again_under_the_lock */

/* The backend recall finds and pins a claim, drops the lock, and breaks it.
 * The owner can return the claim in between: it is then not told to break.
 * `release_in_window` drives that window: the pick and the delivery are the
 * two halves, with the release between them. */
static void
recall_with_a_window(bool release_in_window)
{
    struct env                      env;
    struct chimera_claim_owner      c1;
    struct chimera_vfs_claim        d1;
    struct deleg_probe              probe;
    struct chimera_vfs_claim_recall pick;
    struct rec                      r;
    uint64_t                        token;

    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 11);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);
    d1.recall_deadline_ms = 3600 * 1000;
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    evpl_mutex_lock(&env.file->lock);
    token = d1.backend_token;
    evpl_mutex_unlock(&env.file->lock);

    chimera_vfs_claim_recall_pick(env.vfs->vfs_state, env.file, token,
                                  chimera_vfs_now_ticks(), &pick);
    CHECK(pick.victim == &d1 && pick.held && pick.do_break,
          "the recall found the delegation, pinned it, and means to break it");
    CHECK(atomic_load(&probe.holds) == 1, "the owner was pinned once");

    if (release_in_window) {
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    }
    chimera_vfs_claim_recall_deliver(env.vfs->vfs_state, env.file, &pick);

    if (release_in_window) {
        CHECK(atomic_load(&probe.breaks) == 0,
              "a claim released in the window is not told to break");
        CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state,
                                               CHIMERA_VFS_CLAIM_RECALL_BROKEN) == 0,
              "and no break is counted");
        wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    } else {
        CHECK(atomic_load(&probe.breaks) == 1, "a linked claim is told to break once");
        CHECK(chimera_vfs_claim_metrics_events(env.vfs->vfs_state,
                                               CHIMERA_VFS_CLAIM_RECALL_BROKEN) == 1,
              "and one break is counted");
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
        wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    }
    CHECK(atomic_load(&probe.unholds) == 1, "the pin was given back once either way");
    quiesce(&env);
    env_close(&env);
} /* recall_with_a_window */

static void
test_a_claim_released_before_the_break_is_not_broken(void)
{
    fprintf(stderr, "\ntest_a_claim_released_before_the_break_is_not_broken\n");
    recall_with_a_window(false);
    recall_with_a_window(true);
} /* test_a_claim_released_before_the_break_is_not_broken */

/* A record acquire carries the session id of the claim, not of the owner. */
static void
record_session_case(
    uint64_t    caps,
    uint64_t    want_session,
    const char *name)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r;

    arb_reset();
    env_open(&env, caps);
    init_nfs_owner(&c1, 1, 0); /* the owner's session id stays 0 */
    take_delegation(&env, &d1, &c1, true);
    d1.record_session_id = 4242;
    rec_ask(&env, &d1, &r);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the record is granted");
    CHECK(arb.node[0].rec_session_id == want_session, name);
    CHECK(d1.owner.session_id == 0, "the claim's own owner was not stamped");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 1);
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 1,
          "the record is released once, not kept");
    env_close(&env);
} /* record_session_case */

static void
test_the_record_acquire_carries_the_client_session(void)
{
    fprintf(stderr, "\ntest_the_record_acquire_carries_the_client_session\n");
    record_session_case(CAPS_RECORD, 4242,
                        "a session-capable module sees the client's session");
    record_session_case(CAPS_RECORD & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_SESSION, 0,
                        "a module without the capability sees none");
} /* test_the_record_acquire_carries_the_client_session */


static void
io_done_cb(
    enum chimera_vfs_error    error_code,
    uint32_t                  length,
    uint32_t                  sync,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* io_done_cb */

/* A write on behalf of the client `owner`, through the file's open handle. */
static void
write_as(
    struct env                       *env,
    const struct chimera_claim_owner *owner)
{
    struct chimera_claim_actor actor;

    memset(&actor, 0, sizeof(actor));
    actor.owner = *owner;
    chimera_vfs_write_owned(env->thread, &env->cred, env->handle, 0, 0, 0, 0, 0,
                            NULL, 0, &actor, io_done_cb, env);
    wait_done(env);
} /* write_as */

/* Where the backend holds a record for it, a client's own write recalls its own
 * read delegation and does not wait for it. */
static void
test_own_write_recalls_own_read_delegation(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;

    fprintf(stderr, "\ntest_own_write_recalls_own_read_delegation\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    CHECK(chimera_vfs_claim_cache_mode(env.thread, env.file) == CHIMERA_VFS_CACHE_RECORD,
          "the backend confirms records");
    init_nfs_owner(&c1, 1, 11);
    memset(&probe, 0, sizeof(probe));
    atomic_store(&probe.alive, 1);
    take_delegation_with_probe(&env, &d1, &c1, false, &probe);

    write_as(&env, &c1); /* wait_done returns: the write was not parked */
    CHECK(env.status == CHIMERA_VFS_OK, "the write completed without the delegation's return");
    WAIT_FOR(env.evpl, atomic_load(&probe.breaks) == 1, "the read delegation to be told to break");
    evpl_mutex_lock(&env.file->lock);
    CHECK(d1.break_state == CHIMERA_CLAIM_BREAK_BREAKING, "and it is breaking");
    evpl_mutex_unlock(&env.file->lock);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_own_write_recalls_own_read_delegation */

/* Elsewhere the delegation promises only that no other client writes. */
static void
test_own_write_leaves_own_read_delegation_without_records(void)
{
    struct env                 env;
    struct chimera_claim_owner c1, c2;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;

    fprintf(stderr, "\ntest_own_write_leaves_own_read_delegation_without_records\n");
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    CHECK(chimera_vfs_claim_cache_mode(env.thread, env.file) == CHIMERA_VFS_CACHE_LOCAL,
          "the backend confirms no records");
    init_nfs_owner(&c1, 1, 11);
    init_nfs_owner(&c2, 2, 22);
    take_delegation_with_probe(&env, &d1, &c1, false, &probe);

    write_as(&env, &c1);
    CHECK(env.status == CHIMERA_VFS_OK, "the write completed");
    CHECK(atomic_load(&probe.breaks) == 0, "the read delegation was not told to break");

    write_as(&env, &c2);
    WAIT_FOR(env.evpl, atomic_load(&probe.breaks) == 1, "another client's write to recall it");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_own_write_leaves_own_read_delegation_without_records */

/* The same client's write delegation is left alone by its own write. */
static void
test_own_write_leaves_own_write_delegation(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct deleg_probe         probe;

    fprintf(stderr, "\ntest_own_write_leaves_own_write_delegation\n");
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);
    memset(&probe, 0, sizeof(probe));
    atomic_store(&probe.alive, 1);
    take_delegation_with_probe(&env, &d1, &c1, true, &probe);

    write_as(&env, &c1);
    CHECK(env.status == CHIMERA_VFS_OK, "the write completed");
    CHECK(atomic_load(&probe.breaks) == 0, "the write delegation was not told to break");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_own_write_leaves_own_write_delegation */

/* The row itself: an own read delegation is selected only on a file whose
 * backend confirms records, an own write delegation never. */
static void
test_the_write_row_for_own_delegations(void)
{
    struct chimera_vfs_claim         rdel, wdel;
    struct chimera_claim_owner       c1;
    struct chimera_claim_actor       actor;
    struct chimera_claim_trigger_row row;
    struct chimera_vfs_file_state    file;

    fprintf(stderr, "\ntest_the_write_row_for_own_delegations\n");
    init_nfs_owner(&c1, 1, 11);
    memset(&rdel, 0, sizeof(rdel));
    memset(&wdel, 0, sizeof(wdel));
    chimera_vfs_claim_init_delegation(&rdel, false, &c1);
    chimera_vfs_claim_init_delegation(&wdel, true, &c1);
    rdel.break_cb = give_back_break_cb;
    wdel.break_cb = give_back_break_cb;
    memset(&actor, 0, sizeof(actor));
    actor.owner = c1;
    memset(&file, 0, sizeof(file));
    file.bl_cache_probed = 1;
    file.bl_cache_mode   = CHIMERA_VFS_CACHE_RECORD;
    rdel.file            = &file;
    wdel.file            = &file;

    chimera_vfs_claim_trigger_row(CHIMERA_TRIGGER_WRITE, &rdel, &actor, 0, &row);
    CHECK(row.selects, "an own read delegation is broken by the client's own write");
    chimera_vfs_claim_trigger_row(CHIMERA_TRIGGER_WRITE, &wdel, &actor, 0, &row);
    CHECK(!row.selects, "an own write delegation is not");

    file.bl_cache_mode = CHIMERA_VFS_CACHE_LOCAL;
    chimera_vfs_claim_trigger_row(CHIMERA_TRIGGER_WRITE, &rdel, &actor, 0, &row);
    CHECK(!row.selects, "nor an own read delegation without a record");
    actor.owner.client_key = 2;
    chimera_vfs_claim_trigger_row(CHIMERA_TRIGGER_WRITE, &rdel, &actor, 0, &row);
    CHECK(row.selects, "another client's write breaks it");
} /* test_the_write_row_for_own_delegations */

static void
setattr_done_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* setattr_done_cb */

static void
remove_done_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* remove_done_cb */

static void
rename_done_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *fromdir_pre,
    struct chimera_vfs_attrs *fromdir_post,
    struct chimera_vfs_attrs *todir_pre,
    struct chimera_vfs_attrs *todir_post,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* rename_done_cb */

static void
link_done_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *r_attr,
    struct chimera_vfs_attrs *dir_pre,
    struct chimera_vfs_attrs *dir_post,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* link_done_cb */

static void
setattr_as(
    struct env *env,
    uint64_t    mask)
{
    struct chimera_vfs_attrs sattr;

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = mask;
    sattr.va_size     = 0;
    sattr.va_mode     = 0644;
    chimera_vfs_setattr(env->thread, &env->cred, env->handle, &sattr, 0, 0,
                        setattr_done_cb, env);
    wait_done(env);
} /* setattr_as */

/* The directory of the file, opened for a by-handle remove.  The env's own
 * handle is left alone (openfh_cb stores into it). */
static struct chimera_vfs_open_handle *
open_dir(struct env *env)
{
    struct chimera_vfs_open_handle *saved = env->handle;
    struct chimera_vfs_open_handle *dir;

    chimera_vfs_open_fh(env->thread, &env->cred, env->dir_fh, env->dir_fh_len,
                        CHIMERA_VFS_OPEN_INFERRED, openfh_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "the directory opened");
    dir         = env->handle;
    env->handle = saved;
    return dir;
} /* open_dir */

/* An empty file `name` next to "f".  openat_cb stores the new file's handle
 * and fh into the env, so both are put back. */
static void
create_file(
    struct env                     *env,
    struct chimera_vfs_open_handle *dir,
    const char                     *name)
{
    struct chimera_vfs_open_handle *saved     = env->handle;
    uint32_t                        saved_len = env->fh_len;
    uint8_t                         saved_fh[CHIMERA_VFS_FH_SIZE];
    struct chimera_vfs_attrs        sattr;

    memcpy(saved_fh, env->fh, saved_len);
    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;
    chimera_vfs_open_at(env->thread, &env->cred, dir, name, strlen(name),
                        CHIMERA_VFS_OPEN_CREATE, &sattr, CHIMERA_VFS_ATTR_FH,
                        0, 0, openat_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "the extra file was created");
    chimera_vfs_release(env->thread, env->handle);
    env->handle = saved;
    memcpy(env->fh, saved_fh, saved_len);
    env->fh_len = saved_len;
} /* create_file */

enum meta_op {
    META_SETATTR_SIZE,
    META_SETATTR_MODE,
    META_REMOVE_BY_NAME,
    META_REMOVE_WITH_FH,
    META_REMOVE_NO_RECALL,
    META_RENAME_SOURCE,
    META_RENAME_REPLACED,
    META_LINK,
};

/* One metadata operation through env `e` on the file "f" (or, for
 * META_RENAME_REPLACED, renaming "g" over it), then wait for its callback. */
static void
meta_run(
    struct env                     *e,
    enum meta_op                    op,
    struct chimera_vfs_open_handle *dir)
{
    switch (op) {
        case META_SETATTR_SIZE:
            setattr_as(e, CHIMERA_VFS_ATTR_SIZE);
            return;
        case META_SETATTR_MODE:
            setattr_as(e, CHIMERA_VFS_ATTR_MODE);
            return;
        case META_REMOVE_BY_NAME:
            chimera_vfs_remove_at(e->thread, &e->cred, dir, "f", 1, NULL, 0,
                                  0, 0, 0, NULL, remove_done_cb, e);
            break;
        case META_REMOVE_WITH_FH:
            chimera_vfs_remove_at(e->thread, &e->cred, dir, "f", 1,
                                  e->fh, e->fh_len, 0, 0, 0, NULL,
                                  remove_done_cb, e);
            break;
        case META_REMOVE_NO_RECALL:
            chimera_vfs_remove_at(e->thread, &e->cred, dir, "f", 1,
                                  e->fh, e->fh_len,
                                  CHIMERA_VFS_REMOVE_NO_RECALL, 0, 0, NULL,
                                  remove_done_cb, e);
            break;
        case META_RENAME_SOURCE:
            chimera_vfs_rename_at(e->thread, &e->cred, e->dir_fh, e->dir_fh_len,
                                  "f", 1, e->dir_fh, e->dir_fh_len, "f2", 2,
                                  NULL, 0, 0, 0, 0, NULL, NULL,
                                  rename_done_cb, e);
            break;
        case META_RENAME_REPLACED:
            chimera_vfs_rename_at(e->thread, &e->cred, e->dir_fh, e->dir_fh_len,
                                  "g", 1, e->dir_fh, e->dir_fh_len, "f", 1,
                                  NULL, 0, 0, 0, 0, NULL, NULL,
                                  rename_done_cb, e);
            break;
        case META_LINK:
            chimera_vfs_link_at(e->thread, &e->cred, e->fh, e->fh_len,
                                e->dir_fh, e->dir_fh_len, "h", 1, 0, 0, 0, 0,
                                NULL, NULL, link_done_cb, e);
            break;
    } /* switch */
    wait_done(e);
} /* meta_run */

static bool
file_token_idle(struct chimera_vfs_file_state *file)
{
    bool idle;

    evpl_mutex_lock(&file->lock);
    idle = file->meta_w_inflight == 0 && file->bl_state == CHIMERA_VFS_BL_NONE &&
        !file->bl_ref_held;
    evpl_mutex_unlock(&file->lock);
    return idle;
} /* file_token_idle */

/* Node 0 holds a write delegation on "f" and gives it back when told to.
 * Node 1 runs one metadata operation on "f".  The operation must take W at
 * the backend (node 0's holder is recalled, the operation completes once it
 * has given the bits back) and must give the token up at once afterwards: the
 * idle hold is set to an hour, so only the release at the end of the
 * operation can empty the arbiter in the time the wait allows. */
static void
check_meta_op(
    enum meta_op op,
    const char  *what)
{
    struct env                      a, b;
    struct chimera_claim_owner      ca;
    struct chimera_vfs_claim        da;
    struct chimera_vfs_open_handle *dir;

    arb_reset();
    env_open(&a, CAPS_RECORD);
    env_open(&b, CAPS_RECORD);
    b.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&ca, 1, 101);
    take_delegation(&a, &da, &ca, true);
    da.break_cb   = give_back_break_cb;
    da.cb_private = &a;
    WAIT_FOR(NULL, arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
             "node 0 to hold the token for its delegation");

    dir = open_dir(&b);
    if (op == META_RENAME_REPLACED) {
        create_file(&b, dir, "g");
    }
    meta_run(&b, op, dir);

    CHECK(b.status == CHIMERA_VFS_OK, what);
    CHECK(arb_recalls_against(0) >= 1,
          "the operation took the write claim at the backend: the holder on the other node was recalled");
    CHECK(arb_acquires(1, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) >= 1,
          "and node 1 asked for the token");
    if (op == META_RENAME_REPLACED) {
        CHECK(arb_token_files(1) >= 2,
              "the rename took W on the renamed file and on the file it replaces");
    }
    WAIT_FOR(NULL, arb_tokens_held(1, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
             "the token to be given back without the idle hold");
    quiesce(&b);
    CHECK(arb_tokens_held(1, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
          "the arbiter holds nothing for node 1 after the operation");
    /* The arbiter drops the token before the release completion reaches the
     * file, so the file state settles a moment later. */
    WAIT_FOR(NULL, file_token_idle(b.file),
             "the file to keep no claim, no token state and no token reference");
    CHECK(file_token_idle(b.file),
          "and the file keeps no claim, no token state and no token reference");

    chimera_vfs_release(b.thread, dir);
    env_close(&b);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    env_close(&a);
} /* check_meta_op */

/* A namespace operation, in the shape the NFSv4 server issues it, on a file
 * whose read delegation is held by a client on this node.  The operation must
 * wait for the holder instead of failing: no answer while the holder has not
 * given the delegation back, one answer when it does, and one answer when the
 * deadline revokes it. */
#define CAPS_LOCAL_CACHE (CAPS_TOKEN & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_AGGREGATE)

static int park_calls;

static void
park_remove_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *pre_attr,
    struct chimera_vfs_attrs *post_attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
    park_calls++;
} /* park_remove_cb */

static void
park_rename_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *fromdir_pre,
    struct chimera_vfs_attrs *fromdir_post,
    struct chimera_vfs_attrs *todir_pre,
    struct chimera_vfs_attrs *todir_post,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
    park_calls++;
} /* park_rename_cb */

enum park_op {
    PARK_REMOVE,
    PARK_RENAME_SOURCE,
    PARK_RENAME_OVER,
};

static void
park_start(
    struct env                     *e,
    enum park_op                    op,
    struct chimera_vfs_open_handle *dir)
{
    park_calls = 0;
    e->done    = 0;
    switch (op) {
        case PARK_REMOVE:
            /* The victim's FH is supplied and no recall flag is set. */
            chimera_vfs_remove_at(e->thread, &e->cred, dir, "f", 1,
                                  e->fh, e->fh_len, 0, 0, 0, NULL,
                                  park_remove_cb, e);
            break;
        case PARK_RENAME_SOURCE:
            chimera_vfs_rename_at(e->thread, &e->cred, e->dir_fh, e->dir_fh_len,
                                  "f", 1, e->dir_fh, e->dir_fh_len, "f2", 2,
                                  NULL, 0, CHIMERA_VFS_REMOVE_RECALL, 0, 0,
                                  NULL, NULL, park_rename_cb, e);
            break;
        case PARK_RENAME_OVER:
            chimera_vfs_rename_at(e->thread, &e->cred, e->dir_fh, e->dir_fh_len,
                                  "g", 1, e->dir_fh, e->dir_fh_len, "f", 1,
                                  NULL, 0, CHIMERA_VFS_REMOVE_RECALL, 0, 0,
                                  NULL, NULL, park_rename_cb, e);
            break;
    } /* switch */
} /* park_start */

static void
check_park(
    enum park_op op,
    bool         by_deadline,
    const char  *name)
{
    struct env                      env;
    struct chimera_claim_owner      c1;
    struct chimera_vfs_claim        d1;
    struct deleg_probe              probe;
    struct chimera_vfs_open_handle *dir;
    int                             i;

    fprintf(stderr, "\n%s\n", name);
    arb_reset();
    env_open(&env, CAPS_LOCAL_CACHE);
    env.vfs->caching_enabled = 1;
    init_nfs_owner(&c1, 1, 0);
    take_delegation_with_probe(&env, &d1, &c1, false, &probe);
    dir = open_dir(&env);
    if (op == PARK_RENAME_OVER) {
        create_file(&env, dir, "g");
    }

    park_start(&env, op, dir);
    WAIT_FOR(env.evpl, atomic_load(&probe.breaks) == 1,
             "the delegation to be told to break");
    for (i = 0; i < 50; i++) {
        evpl_continue(env.evpl);
    }
    CHECK(!env.done && park_calls == 0,
          "the operation waits: it is not answered while the holder keeps the delegation");
    CHECK(atomic_load(&probe.breaks) == 1, "and the holder was told to break once");

    if (by_deadline) {
        force_the_deadline_past(&env, &d1);
        chimera_vfs_state_reap_idle(env.vfs->vfs_state, 3600 * 1000);
    } else {
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    }
    WAIT_FOR(env.evpl, env.done, "the waiting operation to complete");
    for (i = 0; i < 50; i++) {
        evpl_continue(env.evpl);
    }
    CHECK(env.status == CHIMERA_VFS_OK, "the operation went through");
    CHECK(park_calls == 1, "and was answered exactly once");
    if (by_deadline) {
        CHECK(atomic_load(&probe.revokes) == 1 &&
              d1.break_state == CHIMERA_CLAIM_BREAK_REVOKED,
              "the holder that did not answer was revoked");
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    } else {
        CHECK(atomic_load(&probe.revokes) == 0,
              "the holder that gave the delegation back was not revoked");
    }
    CHECK(park_calls == 1, "a late return does not answer it again");

    chimera_vfs_release(env.thread, dir);
    env_close(&env);
} /* check_park */

static void
test_a_remove_waits_for_the_delegation_to_come_back(void)
{
    check_park(PARK_REMOVE, false, "test_a_remove_waits_for_the_delegation_to_come_back");
} /* test_a_remove_waits_for_the_delegation_to_come_back */

static void
test_a_remove_waits_out_a_holder_that_never_answers(void)
{
    check_park(PARK_REMOVE, true, "test_a_remove_waits_out_a_holder_that_never_answers");
} /* test_a_remove_waits_out_a_holder_that_never_answers */

static void
test_a_rename_waits_for_the_source_delegation_to_come_back(void)
{
    check_park(PARK_RENAME_SOURCE, false,
               "test_a_rename_waits_for_the_source_delegation_to_come_back");
} /* test_a_rename_waits_for_the_source_delegation_to_come_back */

static void
test_a_rename_waits_out_a_source_holder_that_never_answers(void)
{
    check_park(PARK_RENAME_SOURCE, true,
               "test_a_rename_waits_out_a_source_holder_that_never_answers");
} /* test_a_rename_waits_out_a_source_holder_that_never_answers */

static void
test_a_rename_waits_for_the_replaced_file_delegation_to_come_back(void)
{
    check_park(PARK_RENAME_OVER, false,
               "test_a_rename_waits_for_the_replaced_file_delegation_to_come_back");
} /* test_a_rename_waits_for_the_replaced_file_delegation_to_come_back */

static void
test_a_rename_waits_out_a_replaced_file_holder_that_never_answers(void)
{
    check_park(PARK_RENAME_OVER, true,
               "test_a_rename_waits_out_a_replaced_file_holder_that_never_answers");
} /* test_a_rename_waits_out_a_replaced_file_holder_that_never_answers */

static void
test_a_truncate_takes_w_and_releases_at_once(void)
{
    fprintf(stderr, "\ntest_a_truncate_takes_w_and_releases_at_once\n");
    check_meta_op(META_SETATTR_SIZE, "the truncate succeeded");
} /* test_a_truncate_takes_w_and_releases_at_once */

static void
test_a_mode_change_takes_w_and_releases_at_once(void)
{
    fprintf(stderr, "\ntest_a_mode_change_takes_w_and_releases_at_once\n");
    check_meta_op(META_SETATTR_MODE, "the mode change succeeded");
} /* test_a_mode_change_takes_w_and_releases_at_once */

static void
test_remove_by_name_takes_w_and_releases_at_once(void)
{
    fprintf(stderr, "\ntest_remove_by_name_takes_w_and_releases_at_once\n");
    check_meta_op(META_REMOVE_BY_NAME, "the remove by name succeeded");
} /* test_remove_by_name_takes_w_and_releases_at_once */

static void
test_remove_with_a_handle_takes_w_and_releases_at_once(void)
{
    fprintf(stderr, "\ntest_remove_with_a_handle_takes_w_and_releases_at_once\n");
    check_meta_op(META_REMOVE_WITH_FH, "the remove with the child handle succeeded");
} /* test_remove_with_a_handle_takes_w_and_releases_at_once */

static void
test_remove_without_recall_takes_w_and_releases_at_once(void)
{
    fprintf(stderr, "\ntest_remove_without_recall_takes_w_and_releases_at_once\n");
    check_meta_op(META_REMOVE_NO_RECALL, "the remove without recall succeeded");
} /* test_remove_without_recall_takes_w_and_releases_at_once */

static void
test_rename_takes_w_on_the_source_and_releases_at_once(void)
{
    fprintf(stderr, "\ntest_rename_takes_w_on_the_source_and_releases_at_once\n");
    check_meta_op(META_RENAME_SOURCE, "the rename succeeded");
} /* test_rename_takes_w_on_the_source_and_releases_at_once */

static void
test_rename_takes_w_on_the_replaced_file_and_releases_at_once(void)
{
    fprintf(stderr, "\ntest_rename_takes_w_on_the_replaced_file_and_releases_at_once\n");
    check_meta_op(META_RENAME_REPLACED, "the rename over an existing file succeeded");
} /* test_rename_takes_w_on_the_replaced_file_and_releases_at_once */

static void
test_link_takes_w_and_releases_at_once(void)
{
    fprintf(stderr, "\ntest_link_takes_w_and_releases_at_once\n");
    check_meta_op(META_LINK, "the link succeeded");
} /* test_link_takes_w_and_releases_at_once */

/* The control: a backend with no token capability is not asked for anything,
 * is not probed, and nothing the operations do changes. */
static void
test_a_backend_without_a_token_pays_nothing(void)
{
    struct env                      env;
    struct chimera_vfs_open_handle *dir;

    fprintf(stderr, "\ntest_a_backend_without_a_token_pays_nothing\n");
    arb_reset();
    env_open(&env, CAPS_SHARED_ONLY);
    dir = open_dir(&env);
    create_file(&env, dir, "g");

    setattr_as(&env, CHIMERA_VFS_ATTR_SIZE);
    CHECK(env.status == CHIMERA_VFS_OK, "the truncate succeeded");
    setattr_as(&env, CHIMERA_VFS_ATTR_MODE);
    CHECK(env.status == CHIMERA_VFS_OK, "the mode change succeeded");
    meta_run(&env, META_LINK, dir);
    CHECK(env.status == CHIMERA_VFS_OK, "the link succeeded");
    meta_run(&env, META_RENAME_REPLACED, dir);
    CHECK(env.status == CHIMERA_VFS_OK, "the rename over an existing file succeeded");
    meta_run(&env, META_REMOVE_BY_NAME, dir);
    CHECK(env.status == CHIMERA_VFS_OK, "the remove by name succeeded");

    /* A file nothing else has touched: the operations on it must not even
     * create its state, let alone look at its type. */
    {
        struct chimera_vfs_open_handle *saved = env.handle;
        struct chimera_vfs_open_handle *kh;
        uint8_t                         kfh[CHIMERA_VFS_FH_SIZE];
        uint8_t                         ofh[CHIMERA_VFS_FH_SIZE];
        uint32_t                        kfh_len, ofh_len = env.fh_len;
        struct chimera_vfs_attrs        ksattr;

        memcpy(ofh, env.fh, ofh_len);

        memset(&ksattr, 0, sizeof(ksattr));
        ksattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
        ksattr.va_mode     = 0644;
        chimera_vfs_open_at(env.thread, &env.cred, dir, "k", 1, CHIMERA_VFS_OPEN_CREATE,
                            &ksattr, CHIMERA_VFS_ATTR_FH, 0, 0, openat_cb, &env);
        wait_done(&env);
        CHECK(env.status == CHIMERA_VFS_OK, "the untouched file was created");
        kh      = env.handle;
        kfh_len = env.fh_len;
        memcpy(kfh, env.fh, kfh_len);
        env.handle = kh;
        setattr_as(&env, CHIMERA_VFS_ATTR_SIZE);
        CHECK(env.status == CHIMERA_VFS_OK, "the truncate of the untouched file succeeded");
        CHECK(chimera_vfs_state_get(env.vfs->vfs_state, kfh, kfh_len,
                                    chimera_vfs_hash(kfh, kfh_len), false) == NULL,
              "and it made no state for the file");
        chimera_vfs_release(env.thread, kh);
        env.handle = saved;
        memcpy(env.fh, ofh, ofh_len);
        env.fh_len = ofh_len;
    }

    quiesce(&env);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "no token was asked for");
    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->meta_w_inflight == 0 && env.file->bl_probed == 0 &&
          env.file->bl_state == CHIMERA_VFS_BL_NONE && env.file->io_wait_head == NULL,
          "no counter moved, the module was not probed, nothing was parked");
    evpl_mutex_unlock(&env.file->lock);

    chimera_vfs_release(env.thread, dir);
    env_close(&env);
} /* test_a_backend_without_a_token_pays_nothing */

/* The other control: a module that has the aggregate capability alone keeps
 * its own arbiter.  Nothing the operations do may change: no token asked
 * for, no file state made, no extra backend call, and a setattr completes
 * before the call returns. */
static void
test_an_aggregate_only_backend_pays_nothing(void)
{
    struct env                      env;
    struct chimera_vfs_open_handle *dir, *kh, *saved;
    uint8_t                         kfh[CHIMERA_VFS_FH_SIZE];
    uint8_t                         ofh[CHIMERA_VFS_FH_SIZE];
    uint32_t                        kfh_len, ofh_len;
    struct chimera_vfs_attrs        sattr;
    int                             lookups, getattrs;

    fprintf(stderr, "\ntest_an_aggregate_only_backend_pays_nothing\n");
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    dir     = open_dir(&env);
    saved   = env.handle;
    ofh_len = env.fh_len;
    memcpy(ofh, env.fh, ofh_len);

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0644;
    chimera_vfs_open_at(env.thread, &env.cred, dir, "k", 1, CHIMERA_VFS_OPEN_CREATE,
                        &sattr, CHIMERA_VFS_ATTR_FH, 0, 0, openat_cb, &env);
    wait_done(&env);
    CHECK(env.status == CHIMERA_VFS_OK, "the untouched file was created");
    kh      = env.handle;
    kfh_len = env.fh_len;
    memcpy(kfh, env.fh, kfh_len);

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_SIZE;
    env.done          = 0;
    chimera_vfs_setattr(env.thread, &env.cred, kh, &sattr, 0, 0, setattr_done_cb, &env);
    CHECK(env.done == 1, "the truncate completed before the call returned");
    env.done = 0;
    CHECK(env.status == CHIMERA_VFS_OK, "the truncate succeeded");
    CHECK(chimera_vfs_state_get(env.vfs->vfs_state, kfh, kfh_len,
                                chimera_vfs_hash(kfh, kfh_len), false) == NULL,
          "and it made no state for the file");
    chimera_vfs_release(env.thread, kh);
    env.handle = saved;
    memcpy(env.fh, ofh, ofh_len);
    env.fh_len = ofh_len;

    create_file(&env, dir, "g");
    meta_run(&env, META_LINK, dir);
    CHECK(env.status == CHIMERA_VFS_OK, "the link succeeded");
    meta_run(&env, META_RENAME_REPLACED, dir);
    CHECK(env.status == CHIMERA_VFS_OK, "the rename over an existing file succeeded");

    evpl_mutex_lock(&arb.lock);
    arb.op_lookups  = 0;
    arb.op_getattrs = 0;
    evpl_mutex_unlock(&arb.lock);
    meta_run(&env, META_REMOVE_BY_NAME, dir);
    CHECK(env.status == CHIMERA_VFS_OK, "the remove by name succeeded");
    evpl_mutex_lock(&arb.lock);
    lookups  = arb.op_lookups;
    getattrs = arb.op_getattrs;
    evpl_mutex_unlock(&arb.lock);
    CHECK(lookups == 0 && getattrs == 0, "and it made no lookup and no getattr of its own");

    quiesce(&env);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "no token was asked for");
    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->meta_w_inflight == 0 && env.file->bl_state == CHIMERA_VFS_BL_NONE &&
          env.file->io_wait_head == NULL,
          "no counter moved and nothing was parked");
    evpl_mutex_unlock(&env.file->lock);

    chimera_vfs_release(env.thread, dir);
    env_close(&env);
} /* test_an_aggregate_only_backend_pays_nothing */

static void
cover_next_noop(struct chimera_vfs_request *request)
{
    /* The operation is still in flight: it never gives the cover up here. */
} /* cover_next_noop */

/* A metadata operation's cover asks for an immediate drop of an empty token.
 * When a claim keeps the token at that moment, the claim's own release later
 * must not drop it at once: the idle hold applies. */
static void
test_a_claim_release_after_a_cover_keeps_the_idle_hold(void)
{
    struct env                  env;
    struct chimera_claim_owner  owner;
    struct chimera_vfs_claim    d;
    struct chimera_vfs_request *req;
    uint64_t                    h;

    fprintf(stderr, "\ntest_a_claim_release_after_a_cover_keeps_the_idle_hold\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&owner, 1, 101);
    take_delegation(&env, &d, &owner, true);
    WAIT_FOR(NULL, arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
             "the delegation to hold the token");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    /* One operation's cover, taken and given up while the claim holds the
     * token.  The claim itself is not the operation's actor, so the cover is
     * driven directly. */
    h   = chimera_vfs_hash(env.fh, env.fh_len);
    req = chimera_vfs_request_alloc_by_hash(env.thread, &env.cred, env.fh, env.fh_len, h);
    CHECK(!CHIMERA_VFS_IS_ERR(req), "a request was allocated");
    chimera_vfs_io_cover_acquire(req, env.fh, env.fh_len, h, CHIMERA_CLAIM_W, true,
                                 CHIMERA_VFS_COVER_UNBOUNDED, cover_next_noop);
    WAIT_FOR(env.evpl, req->io_cover_file != NULL, "the cover to be taken");
    chimera_vfs_io_cover_release(req);
    chimera_vfs_request_free(env.thread, req);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the claim keeps the token after the cover is given up");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d);
    chimera_thread_sleep_us(200 * 1000);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the claim's release leaves the token to the idle hold");

    env_close(&env);
} /* test_a_claim_release_after_a_cover_keeps_the_idle_hold */

/* While an operation holds the cover, a backend recall and the idle reaper
 * must leave the token with this node. */
static void
test_a_cover_in_flight_keeps_the_token_against_a_recall_and_the_reaper(void)
{
    struct env                  env;
    struct chimera_vfs_request *req;
    uint64_t                    h;

    fprintf(stderr, "\ntest_a_cover_in_flight_keeps_the_token_against_a_recall_and_the_reaper\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    h   = chimera_vfs_hash(env.fh, env.fh_len);
    req = chimera_vfs_request_alloc_by_hash(env.thread, &env.cred, env.fh, env.fh_len, h);
    CHECK(!CHIMERA_VFS_IS_ERR(req), "a request was allocated");

    chimera_vfs_io_cover_acquire(req, env.fh, env.fh_len, h, CHIMERA_CLAIM_W, true,
                                 CHIMERA_VFS_COVER_UNBOUNDED, cover_next_noop);
    WAIT_FOR(env.evpl, req->io_cover_file != NULL, "the cover to be taken");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the cover holds the token");

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 0);
    chimera_thread_sleep_us(200 * 1000);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "a recall does not take the token while the operation is in flight");

    env.vfs->vfs_state->implicit_idle_ms = 0;
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 0);
    chimera_thread_sleep_us(200 * 1000);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "and the idle reaper does not either");

    chimera_vfs_io_cover_release(req);
    WAIT_FOR(NULL, arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
             "the token to go back once the operation is done");

    chimera_vfs_request_free(env.thread, req);
    env_close(&env);
} /* test_a_cover_in_flight_keeps_the_token_against_a_recall_and_the_reaper */

/* ---- the cover wait without a request, its bound and its wait-only mode ---- */

static uint8_t file_want(
    struct env *env);

struct cw_result {
    _Atomic int fired;
    enum chimera_vfs_error result;
    struct env *env;                 /* when set, the want is read as the answer is given */
    uint8_t     want_then;
};

static void
cw_done(
    enum chimera_vfs_error result,
    void                  *private_data)
{
    struct cw_result *cw = private_data;

    cw->result = result;
    if (cw->env) {
        cw->want_then = file_want(cw->env);
    }
    atomic_store(&cw->fired, 1);
} /* cw_done */

static void
cw_start(
    struct env       *env,
    struct cw_result *cw,
    uint8_t           need,
    uint32_t          bound_ms)
{
    atomic_store(&cw->fired, 0);
    cw->result = CHIMERA_VFS_UNSET;
    chimera_vfs_cover_wait(env->thread, &env->cred, env->fh, env->fh_len,
                           chimera_vfs_hash(env->fh, env->fh_len), need, bound_ms,
                           cw_done, cw);
} /* cw_start */

/* Make the first park of every parked cover request look `ms` older, then let
 * the idle sweep resume the waiters.  There is no clock to move: the stored
 * stamp moves instead. */
static void
backdate_parked_covers(
    struct env *env,
    uint32_t    ms)
{
    struct chimera_vfs_pending_acquire *t;
    uint64_t                            back = chimera_vfs_ns_to_ticks((uint64_t) ms * 1000000ULL);

    evpl_mutex_lock(&env->file->lock);
    for (t = env->file->io_wait_head; t; t = t->next) {
        struct chimera_vfs_request *r = t->private_data;

        if (r->io_cover_need && r->io_cover_park_ticks) {
            r->io_cover_park_ticks = r->io_cover_park_ticks > back + 1
                ? r->io_cover_park_ticks - back : 1;
        }
    }
    evpl_mutex_unlock(&env->file->lock);
    chimera_vfs_state_reap_idle(env->vfs->vfs_state, 3600 * 1000);
} /* backdate_parked_covers */

static bool
cover_parked(struct env *env)
{
    bool parked;

    evpl_mutex_lock(&env->file->lock);
    parked = env->file->io_wait_head != NULL;
    evpl_mutex_unlock(&env->file->lock);
    return parked;
} /* cover_parked */

/* True once the head of the wait queue has been resumed and has parked again. */
static bool
head_reparked(struct env *env)
{
    bool again;

    evpl_mutex_lock(&env->file->lock);
    again = env->file->io_wait_head && !env->file->io_wait_head->wait;
    evpl_mutex_unlock(&env->file->lock);
    return again;
} /* head_reparked */

static uint8_t
file_want(struct env *env)
{
    uint8_t want;

    evpl_mutex_lock(&env->file->lock);
    want = env->file->bl_want_used;
    evpl_mutex_unlock(&env->file->lock);
    return want;
} /* file_want */

static void
test_cover_wait_r_grants_and_stamps_idle(void)
{
    struct env       env;
    struct cw_result cw = { 0 };
    uint64_t         stamp;

    fprintf(stderr, "\ntest_cover_wait_r_grants_and_stamps_idle\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the cover wait to answer");
    CHECK(cw.result == CHIMERA_VFS_OK, "the wait is covered");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "one token acquire");
    evpl_mutex_lock(&env.file->lock);
    stamp = env.file->bl_last_used;
    CHECK(env.file->meta_w_inflight == 0, "a wait-only cover counts nothing in");
    CHECK(env.file->io_wait_head == NULL, "and leaves nothing parked");
    evpl_mutex_unlock(&env.file->lock);
    CHECK(stamp != 0, "the idle stamp is set");
    env_close(&env);
} /* test_cover_wait_r_grants_and_stamps_idle */

static void
test_cover_wait_on_an_unprobed_file_resolves_before_deciding(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_cover_wait_on_an_unprobed_file_resolves_before_deciding\n");

    /* A token file nobody has asked about: not a verdict of "no record". */
    arb_reset();
    env_open(&env, CAPS_RECORD);
    evpl_mutex_lock(&env.file->lock);
    env.file->bl_cache_probed = 0; /* the fixture touched it; undo that */
    evpl_mutex_unlock(&env.file->lock);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb_defer_token_next();
    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    CHECK(!atomic_load(&cw.fired), "a cold file is not treated as not a record file");
    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->bl_cache_probed == 1, "the wait resolved the cache mode");
    evpl_mutex_unlock(&env.file->lock);
    arb_complete_deferred();
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the cover wait to answer");
    CHECK(cw.result == CHIMERA_VFS_OK, "the held acquire covers the wait");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "one token acquire");
    env_close(&env);

    /* A shared store and a private store: no token, answered inline, free. */
    {
        uint64_t caps[2] = { CAPS_SHARED_ONLY, CAPS_TOKEN };
        int      i;

        for (i = 0; i < 2; i++) {
            arb_reset();
            env_open(&env, caps[i]);
            evpl_mutex_lock(&env.file->lock);
            env.file->bl_cache_probed = 0;
            evpl_mutex_unlock(&env.file->lock);
            cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
            CHECK(atomic_load(&cw.fired) && cw.result == CHIMERA_VFS_OK,
                  "a backend without a token answers inline");
            CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "and asks for nothing");
            evpl_mutex_lock(&env.file->lock);
            CHECK(env.file->bl_cache_probed == 0 && env.file->io_wait_head == NULL &&
                  env.file->bl_state == CHIMERA_VFS_BL_NONE, "and leaves the file state alone");
            evpl_mutex_unlock(&env.file->lock);
            env_close(&env);
        }
    }
} /* test_cover_wait_on_an_unprobed_file_resolves_before_deciding */

static void
test_cover_wait_w_hold_keeps_w_until_release(void)
{
    struct env                  env;
    struct chimera_vfs_request *req;
    uint64_t                    h;
    int                         i;

    fprintf(stderr, "\ntest_cover_wait_w_hold_keeps_w_until_release\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    h   = chimera_vfs_hash(env.fh, env.fh_len);
    req = chimera_vfs_request_alloc_by_hash(env.thread, &env.cred, env.fh, env.fh_len, h);
    CHECK(!CHIMERA_VFS_IS_ERR(req), "a request was allocated");
    chimera_vfs_io_cover_acquire(req, env.fh, env.fh_len, h, CHIMERA_CLAIM_W, true,
                                 CHIMERA_VFS_COVER_UNBOUNDED, cover_next_noop);
    WAIT_FOR(env.evpl, req->io_cover_file != NULL, "the cover to be taken");
    evpl_mutex_lock(&env.file->lock);
    CHECK((env.file->bl_held_used & CHIMERA_CLAIM_W) != 0, "W is held");
    evpl_mutex_unlock(&env.file->lock);

    env.vfs->vfs_state->implicit_idle_ms = 30;
    for (i = 0; i < 20; i++) {
        chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
        chimera_thread_sleep_us(5 * 1000);
        evpl_continue(env.evpl);
    }
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the token stays while the operation holds the cover");

    chimera_vfs_io_cover_release(req);
    WAIT_FOR(NULL, arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
             "the token to go back after the release");
    chimera_vfs_request_free(env.thread, req);
    env_close(&env);
} /* test_cover_wait_w_hold_keeps_w_until_release */

static void
test_cover_bound_ends_with_eretry(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_cover_bound_ends_with_eretry\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    cw_start(&env, &cw, CHIMERA_CLAIM_W, 50);
    WAIT_FOR(env.evpl, cover_parked(&env), "the request to park");
    CHECK(!atomic_load(&cw.fired), "the bound has not passed");
    CHECK((file_want(&env) & CHIMERA_CLAIM_W) != 0, "the want is recorded");

    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the bound to end the wait");
    CHECK(cw.result == CHIMERA_VFS_ERETRY, "the wait ends with ERETRY");
    CHECK(!cover_parked(&env), "the ticket is unlinked");
    CHECK((file_want(&env) & CHIMERA_CLAIM_W) == 0, "the want is cleared when nobody else waits");
    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->meta_w_inflight == 0, "nothing is counted in");
    evpl_mutex_unlock(&env.file->lock);
    env_close(&env);
} /* test_cover_bound_ends_with_eretry */

/* Let the backend answer again and let every parked request finish: the
 * sweep resumes them, one call each, with the 200 ms ask gate in between. */
static void
cover_drain(
    struct env       *env,
    struct cw_result *cw)
{
    int i;

    arb.wait_on = 0;
    for (i = 0; i < 200 && !atomic_load(&cw->fired); i++) {
        chimera_vfs_state_reap_idle(env->vfs->vfs_state, 3600 * 1000);
        evpl_continue(env->evpl);
        chimera_thread_sleep_us(5 * 1000);
    }
    CHECK(atomic_load(&cw->fired), "the request finished once the backend answered");
} /* cover_drain */

static void
test_cover_bound_keeps_the_want_while_another_request_is_parked(void)
{
    struct env       env;
    struct cw_result a, b;

    fprintf(stderr, "\ntest_cover_bound_keeps_the_want_while_another_request_is_parked\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb.wait_on                          = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    memset(&a, 0, sizeof(a));
    memset(&b, 0, sizeof(b));
    a.env = &env;
    cw_start(&env, &a, CHIMERA_CLAIM_W, 50);
    cw_start(&env, &b, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, cover_parked(&env), "both to park");

    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&a.fired), "the bounded wait to end");
    CHECK(a.result == CHIMERA_VFS_ERETRY, "the bounded wait ends with ERETRY");
    /* Read as the answer was given, before the other request is resumed and
     * records its own want again. */
    CHECK((a.want_then & CHIMERA_CLAIM_W) != 0, "the want stays for the request that is still parked");
    /* Positive signal first: the other request was resumed and parked again. */
    WAIT_FOR(env.evpl, head_reparked(&env), "the other request to be resumed and park again");
    CHECK(!atomic_load(&b.fired), "the unbounded request is still waiting");
    CHECK(cover_parked(&env), "and still parked");

    cover_drain(&env, &b);
    CHECK(b.result == CHIMERA_VFS_OK, "which is covered in the end");
    env_close(&env);
} /* test_cover_bound_keeps_the_want_while_another_request_is_parked */

static void sweep_settled(
    struct env *env,
    int         n);

/* A plain read through the open handle: it takes the implicit claim and needs
 * R covered, so it parks in the same queue as a cover wait. */
static void
plain_read_done_cb(
    enum chimera_vfs_error    error_code,
    uint32_t                  count,
    uint32_t                  eof,
    struct evpl_iovec        *iov,
    int                       niov,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* plain_read_done_cb */

static void
plain_read_start(struct env *env)
{
    env->done = 0;
    chimera_vfs_read(env->thread, &env->cred, env->handle, 0, 0, NULL, 0, 0,
                     plain_read_done_cb, env);
} /* plain_read_start */

static int
parked_count(struct env *env)
{
    struct chimera_vfs_pending_acquire *t;
    int                                 n = 0;

    evpl_mutex_lock(&env->file->lock);
    for (t = env->file->io_wait_head; t; t = t->next) {
        n++;
    }
    evpl_mutex_unlock(&env->file->lock);
    return n;
} /* parked_count */

/* Let the backend answer and sweep until the plain read has finished. */
static void
plain_read_drain(struct env *env)
{
    int i;

    arb.wait_on = 0;
    for (i = 0; i < 200 && !env->done; i++) {
        chimera_vfs_state_reap_idle(env->vfs->vfs_state, 3600 * 1000);
        evpl_continue(env->evpl);
        chimera_thread_sleep_us(5 * 1000);
    }
    CHECK(env->done, "the plain read finished once the backend answered");
} /* plain_read_drain */

static void
test_a_give_up_leaves_only_what_the_other_ticket_needs(void)
{
    struct env       env;
    struct cw_result a;
    int              i;

    fprintf(stderr, "\ntest_a_give_up_leaves_only_what_the_other_ticket_needs\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb.wait_on                          = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    memset(&a, 0, sizeof(a));
    a.env = &env;
    plain_read_start(&env);
    WAIT_FOR(env.evpl, cover_parked(&env), "the read to park");
    cw_start(&env, &a, CHIMERA_CLAIM_W, 50);
    WAIT_FOR(env.evpl, parked_count(&env) == 2, "the cover wait to park behind it");

    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&a.fired), "the bounded wait to end");
    CHECK(a.result == CHIMERA_VFS_ERETRY, "the bounded wait ends with ERETRY");
    CHECK(file_want(&env) == CHIMERA_CLAIM_R, "only the read's bit is still wanted");

    plain_read_drain(&env);
    CHECK(env.status == CHIMERA_VFS_OK, "the read is covered and answered");
    CHECK(file_want(&env) == 0, "no want is left");

    env.vfs->vfs_state->implicit_idle_ms = 30;
    for (i = 0; i < 100 && arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) != 0; i++) {
        chimera_thread_sleep_us(5 * 1000);
        chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
        evpl_continue(env.evpl);
    }
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
          "the token idles out and is dropped");
    env_close(&env);
} /* test_a_give_up_leaves_only_what_the_other_ticket_needs */

static void
test_a_give_up_does_not_make_the_backend_ask_for_its_bit(void)
{
    struct env       env;
    struct cw_result a;

    fprintf(stderr, "\ntest_a_give_up_does_not_make_the_backend_ask_for_its_bit\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb_defer_token_next();

    memset(&a, 0, sizeof(a));
    a.env = &env;
    plain_read_start(&env);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the first token acquire to be held back");
    cw_start(&env, &a, CHIMERA_CLAIM_W, 50);
    WAIT_FOR(env.evpl, parked_count(&env) == 2, "the cover wait to park");
    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&a.fired), "the bounded wait to end");
    CHECK(a.result == CHIMERA_VFS_ERETRY, "the bounded wait ends with ERETRY");

    arb_complete_deferred();
    plain_read_drain(&env);
    CHECK(env.status == CHIMERA_VFS_OK, "the read is answered");
    sweep_settled(&env, 3);
    CHECK(file_want(&env) == 0, "no want is left");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "no further ask is made for the bit nobody waits for");
    env_close(&env);
} /* test_a_give_up_does_not_make_the_backend_ask_for_its_bit */

static void
test_a_give_up_keeps_a_bit_another_ticket_shares(void)
{
    struct env       env;
    struct cw_result a;

    fprintf(stderr, "\ntest_a_give_up_keeps_a_bit_another_ticket_shares\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb.wait_on                          = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    memset(&a, 0, sizeof(a));
    a.env = &env;
    plain_read_start(&env);
    WAIT_FOR(env.evpl, cover_parked(&env), "the read to park");
    cw_start(&env, &a, CHIMERA_CLAIM_R, 50);
    WAIT_FOR(env.evpl, parked_count(&env) == 2, "the cover wait to park behind it");

    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&a.fired), "the bounded wait to end");
    CHECK(a.result == CHIMERA_VFS_ERETRY, "the bounded wait ends with ERETRY");
    CHECK(file_want(&env) == CHIMERA_CLAIM_R, "the shared bit stays while the read is parked");
    CHECK(parked_count(&env) == 1, "the read is still parked");

    plain_read_drain(&env);
    CHECK(file_want(&env) == 0, "and goes when it is answered");
    env_close(&env);
} /* test_a_give_up_keeps_a_bit_another_ticket_shares */

static bool
env_file_holds_used(
    struct env *env,
    uint8_t     used)
{
    bool held;

    evpl_mutex_lock(&env->file->lock);
    held = env->file->bl_state == CHIMERA_VFS_BL_HELD &&
        (env->file->bl_held_used & used) != 0;
    evpl_mutex_unlock(&env->file->lock);
    return held;
} /* env_file_holds_used */

static void
test_cover_eretry_keeps_the_acquire_and_the_grant_for_the_retry(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_cover_eretry_keeps_the_acquire_and_the_grant_for_the_retry\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb_defer_token_next();

    cw_start(&env, &cw, CHIMERA_CLAIM_W, 50);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the bound to end the wait");
    CHECK(cw.result == CHIMERA_VFS_ERETRY, "the wait ends with ERETRY");

    arb_complete_deferred();
    WAIT_FOR(env.evpl, env_file_holds_used(&env, CHIMERA_CLAIM_W),
             "the grant to arrive with W");

    cw_start(&env, &cw, CHIMERA_CLAIM_W, 50);
    CHECK(atomic_load(&cw.fired) && cw.result == CHIMERA_VFS_OK, "the retry is covered at once");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "with no second acquire");
    env_close(&env);
} /* test_cover_eretry_keeps_the_acquire_and_the_grant_for_the_retry */

static void
test_cover_grant_after_the_bound_is_released_by_idle(void)
{
    struct env       env;
    struct cw_result cw = { 0 };
    int              i;

    fprintf(stderr, "\ntest_cover_grant_after_the_bound_is_released_by_idle\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 30;
    arb_defer_token_next();

    cw_start(&env, &cw, CHIMERA_CLAIM_W, 50);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the bound to end the wait");
    CHECK(cw.result == CHIMERA_VFS_ERETRY, "the wait ends with ERETRY");

    arb_complete_deferred();
    for (i = 0; i < 20 && arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) != 0; i++) {
        chimera_thread_sleep_us(5 * 1000);
        evpl_continue(env.evpl);
        chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
        CHECK(file_want(&env) == 0, "no want is left behind");
    }
    WAIT_FOR(env.evpl, arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
             "the unused grant to idle out");
    CHECK(file_want(&env) == 0, "no want is left behind");
    env_close(&env);
} /* test_cover_grant_after_the_bound_is_released_by_idle */

static void
test_cover_wait_refused_is_eacces(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_cover_wait_refused_is_eacces\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    /* A token that covers R, then W refused for good. */
    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the read cover to answer");
    CHECK(cw.result == CHIMERA_VFS_OK, "R is covered");
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    cw_start(&env, &cw, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the write cover to answer");
    CHECK(cw.result == CHIMERA_VFS_EACCES, "a refused bit answers EACCES");
    CHECK(!cover_parked(&env), "nothing is left parked");
    env_close(&env);
} /* test_cover_wait_refused_is_eacces */

/* Read the token state and the held bits under the file lock. */
static enum chimera_vfs_backend_lease_state
file_bl_state(
    struct env *env,
    uint8_t    *held_used,
    uint64_t   *token)
{
    enum chimera_vfs_backend_lease_state st;

    evpl_mutex_lock(&env->file->lock);
    st = env->file->bl_state;
    if (held_used) {
        *held_used = env->file->bl_held_used;
    }
    if (token) {
        *token = env->file->bl_token;
    }
    evpl_mutex_unlock(&env->file->lock);
    return st;
} /* file_bl_state */

static void
test_cover_wait_escalation_keeps_the_held_cover(void)
{
    struct env       env;
    struct cw_result r = { 0 }, w1 = { 0 }, rw = { 0 };
    uint8_t          used;
    uint64_t         token;

    fprintf(stderr, "\ntest_cover_wait_escalation_keeps_the_held_cover\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    cw_start(&env, &r, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&r.fired), "the read cover to answer");
    CHECK(file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_HELD &&
          used == CHIMERA_CLAIM_R, "the token is held with R");

    /* The escalation to R|W stays in flight at the backend. */
    arb_defer_token_next();
    cw_start(&env, &rw, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the escalation to reach the backend");
    CHECK(file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_ACQUIRING,
          "the token is escalating");
    CHECK(token != 0 && used == CHIMERA_CLAIM_R, "and still names the old token and its bits");

    /* A need inside the held bits is covered without waiting. */
    cw_start(&env, &r, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    CHECK(atomic_load(&r.fired) && r.result == CHIMERA_VFS_OK,
          "R is covered while the escalation is in flight");

    /* A need beyond them still waits. */
    cw_start(&env, &w1, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    CHECK(!atomic_load(&w1.fired), "W waits for the escalation");
    CHECK(!atomic_load(&rw.fired), "R|W waits for the escalation");

    arb_complete_deferred();
    WAIT_FOR(env.evpl, atomic_load(&w1.fired) && atomic_load(&rw.fired),
             "the waiters to be answered");
    CHECK(w1.result == CHIMERA_VFS_OK && rw.result == CHIMERA_VFS_OK, "the grant covers them");
    CHECK(file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_HELD &&
          used == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W), "the token is held with R and W");
    env_close(&env);
} /* test_cover_wait_escalation_keeps_the_held_cover */

/* A recall for the live token arriving while an escalation (HELD ->
 * ACQUIRING, prev_token = that very token) is in flight is not dropped: the
 * node still holds that token until the exchange resolves, so the recall is
 * parked and applied the moment the escalation completes, instead of being
 * silently lost. */
static void
test_a_recall_during_an_escalation_is_not_dropped(void)
{
    struct env       env;
    struct cw_result r = { 0 }, rw = { 0 };
    uint8_t          used;
    uint64_t         token;

    fprintf(stderr, "\ntest_a_recall_during_an_escalation_is_not_dropped\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    cw_start(&env, &r, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&r.fired), "the read cover to answer");
    CHECK(file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_HELD &&
          used == CHIMERA_CLAIM_R, "the token is held with R");

    /* The escalation to R|W stays in flight at the backend: the old token is
     * still live (not yet replaced) on this node, so a recall of it now is
     * real.  (The test arbiter reassigns its own table slot to a fresh token
     * synchronously, before the deferred completion is delivered, so
     * arb_recall -- which looks the token up in that table -- would already
     * find the new one; calling the recall upcall directly with the old
     * token models what a real backend does: it keeps the old token live
     * until it acks the exchange back to this node.) */
    arb_defer_token_next();
    cw_start(&env, &rw, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the escalation to reach the backend");
    CHECK(file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_ACQUIRING,
          "the token is escalating");

    chimera_vfs_claim_backend_recall(env.vfs->vfs_state, env.fh, env.fh_len,
                                     chimera_vfs_hash(env.fh, env.fh_len), token, 0);

    arb_complete_deferred();
    WAIT_FOR(env.evpl, atomic_load(&rw.fired), "the escalation waiter to be answered");
    CHECK(rw.result == CHIMERA_VFS_OK, "the grant still covers it");

    /* The parked recall is applied the moment the escalation completes: the
    * grant is given straight back to the backend instead of being held
    * forever, unrecalled -- even though rw's own live demand for R|W earns
    * it a fresh token right back, so the count settles at 1 held, not 0. */
    WAIT_FOR(env.evpl, arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) >= 1,
             "a release reached the backend");
    WAIT_FOR(env.evpl, file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_HELD &&
             used == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W), "a fresh token to replace it");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) >= 2,
          "the still-live demand earned a second acquire");
    env_close(&env);
} /* test_a_recall_during_an_escalation_is_not_dropped */

struct deny_open {
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
};

static void
deny_open_cb(
    enum chimera_vfs_claim_result            result,
    struct chimera_vfs_claim                *granted,
    const struct chimera_vfs_claim_conflict *conflict,
    void                                    *private_data)
{
} /* deny_open_cb */

/* An escalation for a deny bit alone, with R and W held: a read need is covered,
 * a write need (a wait, and a holding request) waits for the answer. */
static void
test_cover_wait_deny_escalation_lets_only_a_read_need_through(void)
{
    struct env                  env;
    struct cw_result            rw = { 0 }, r = { 0 }, w = { 0 };
    struct chimera_claim_owner  owner;
    struct deny_open            open;
    struct chimera_vfs_request *req;
    uint64_t                    h;
    uint8_t                     used;
    uint64_t                    token;

    fprintf(stderr, "\ntest_cover_wait_deny_escalation_lets_only_a_read_need_through\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&owner, 1, 101);

    cw_start(&env, &rw, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&rw.fired), "the R|W cover to answer");

    /* An open that denies W adds a deny bit and no used bit. */
    arb_defer_token_next();
    memset(&open, 0, sizeof(open));
    chimera_vfs_claim_init_nfs4_open(&open.claim, CHIMERA_CLAIM_R, CHIMERA_CLAIM_W, &owner);
    chimera_vfs_claim_acquire(env.thread, env.vfs->vfs_state, env.file, &open.claim, &open.ticket,
                              false, false, deny_open_cb, NULL, &open);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the deny escalation to reach the backend");
    CHECK(file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_ACQUIRING &&
          token != 0 && used == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "the token is escalating and still holds R and W");

    cw_start(&env, &r, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    CHECK(atomic_load(&r.fired) && r.result == CHIMERA_VFS_OK, "R is covered");

    cw_start(&env, &w, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    CHECK(!atomic_load(&w.fired), "a W wait is parked");
    h   = chimera_vfs_hash(env.fh, env.fh_len);
    req = chimera_vfs_request_alloc_by_hash(env.thread, &env.cred, env.fh, env.fh_len, h);
    CHECK(!CHIMERA_VFS_IS_ERR(req), "a request was allocated");
    chimera_vfs_io_cover_acquire(req, env.fh, env.fh_len, h, CHIMERA_CLAIM_W, true,
                                 CHIMERA_VFS_COVER_UNBOUNDED, cover_next_noop);
    CHECK(req->io_cover_file == NULL, "a holding W request is parked");
    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->meta_w_inflight == 0, "and counts nothing in");
    evpl_mutex_unlock(&env.file->lock);

    arb_complete_deferred();
    WAIT_FOR(env.evpl, atomic_load(&w.fired) && req->io_cover_file != NULL,
             "both W needs to be covered after the answer");
    CHECK(w.result == CHIMERA_VFS_OK, "the W wait is covered");
    chimera_vfs_io_cover_release(req);
    chimera_vfs_request_free(env.thread, req);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &open.claim);
    env_close(&env);
} /* test_cover_wait_deny_escalation_lets_only_a_read_need_through */

static void
test_cover_wait_first_acquire_covers_nothing(void)
{
    struct env       env;
    struct cw_result cw = { 0 };
    uint8_t          used;
    uint64_t         token;

    fprintf(stderr, "\ntest_cover_wait_first_acquire_covers_nothing\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    arb_defer_token_next();
    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the first acquire to reach the backend");
    CHECK(file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_ACQUIRING && token == 0,
          "a first acquire has no token yet");
    CHECK(!atomic_load(&cw.fired), "nothing is covered before it completes");
    arb_complete_deferred();
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the cover wait to answer");
    CHECK(cw.result == CHIMERA_VFS_OK, "the grant covers it");
    env_close(&env);
} /* test_cover_wait_first_acquire_covers_nothing */

static void
test_cover_wait_refused_escalation_keeps_the_held_cover(void)
{
    struct env       env;
    struct cw_result r = { 0 }, w = { 0 };
    uint8_t          used;
    uint64_t         token;

    fprintf(stderr, "\ntest_cover_wait_refused_escalation_keeps_the_held_cover\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    cw_start(&env, &r, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&r.fired), "the read cover to answer");

    arb_defer_token_next();
    cw_start(&env, &w, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the escalation to reach the backend");

    cw_start(&env, &r, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    CHECK(atomic_load(&r.fired) && r.result == CHIMERA_VFS_OK,
          "R is covered while the escalation is in flight");
    CHECK(!atomic_load(&w.fired), "W waits");

    arb_refuse_deferred();
    WAIT_FOR(env.evpl, atomic_load(&w.fired), "the refusal to answer the W wait");
    CHECK(w.result == CHIMERA_VFS_EACCES, "the W wait gets the refusal status");
    CHECK(file_bl_state(&env, &used, &token) == CHIMERA_VFS_BL_HELD &&
          used == CHIMERA_CLAIM_R && token != 0, "the token is held with R afterwards");
    env_close(&env);
} /* test_cover_wait_refused_escalation_keeps_the_held_cover */

static void
test_cover_wait_no_token_is_inline_and_free(void)
{
    struct env       env;
    struct cw_result cw = { 0 };
    int              active;

    fprintf(stderr, "\ntest_cover_wait_no_token_is_inline_and_free\n");
    arb_reset();
    env_open(&env, CAPS_SHARED_ONLY);

    /* No file state for this handle exists before the call (the fixture
     * made one for the other file only), and none after. */
    CHECK(chimera_vfs_state_get(env.vfs->vfs_state, env.dir_fh, env.dir_fh_len,
                                chimera_vfs_hash(env.dir_fh, env.dir_fh_len), false) == NULL,
          "precondition: the directory has no file state");
    active = env.thread->num_active_requests;
    atomic_store(&cw.fired, 0);
    chimera_vfs_cover_wait(env.thread, &env.cred, env.dir_fh, env.dir_fh_len,
                           chimera_vfs_hash(env.dir_fh, env.dir_fh_len), CHIMERA_CLAIM_W,
                           CHIMERA_VFS_COVER_BOUND_MS, cw_done, &cw);
    CHECK(atomic_load(&cw.fired) && cw.result == CHIMERA_VFS_OK, "the callback ran inline");
    CHECK(env.thread->num_active_requests == active, "no request was allocated");
    CHECK(chimera_vfs_state_get(env.vfs->vfs_state, env.dir_fh, env.dir_fh_len,
                                chimera_vfs_hash(env.dir_fh, env.dir_fh_len), false) == NULL,
          "no file state was made");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "nothing was asked of the backend");
    env_close(&env);
} /* test_cover_wait_no_token_is_inline_and_free */

static void
test_cover_wait_for_claim_covers_like_the_wait_with_a_handle(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_cover_wait_for_claim_covers_like_the_wait_with_a_handle\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb.wait_on                          = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    atomic_store(&cw.fired, 0);
    chimera_vfs_cover_wait_for_claim(env.thread, env.file, CHIMERA_CLAIM_W, 50, cw_done, &cw);
    WAIT_FOR(env.evpl, cover_parked(&env), "the request to park");
    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the bound to end the wait");
    CHECK(cw.result == CHIMERA_VFS_ERETRY, "the bound ends it with ERETRY");

    arb.wait_on = 0;
    atomic_store(&cw.fired, 0);
    chimera_vfs_cover_wait_for_claim(env.thread, env.file, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED,
                                     cw_done, &cw);
    cover_drain(&env, &cw);
    CHECK(cw.result == CHIMERA_VFS_OK, "and once the backend answers it is covered");
    env_close(&env);
} /* test_cover_wait_for_claim_covers_like_the_wait_with_a_handle */

static void
mkdir_done_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *set_attr,
    struct chimera_vfs_attrs *attr,
    struct chimera_vfs_attrs *dir_pre_attr,
    struct chimera_vfs_attrs *dir_post_attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* mkdir_done_cb */

static void
getattr_done_cb(
    enum chimera_vfs_error    error_code,
    struct chimera_vfs_attrs *attr,
    void                     *private_data)
{
    struct env *env = private_data;

    env->status = error_code;
    env->done   = 1;
} /* getattr_done_cb */

/* An empty directory `name` inside `dir`. */
static void
make_dir(
    struct env                     *env,
    struct chimera_vfs_open_handle *dir,
    const char                     *name)
{
    struct chimera_vfs_attrs sattr;

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0755;
    chimera_vfs_mkdir_at(env->thread, &env->cred, dir, name, strlen(name),
                         &sattr, CHIMERA_VFS_ATTR_FH, 0, 0, mkdir_done_cb, env);
    wait_done(env);
    CHECK(env->status == CHIMERA_VFS_OK, "the directory was created");
} /* make_dir */

/* Asking for the type in the remove's own lookup costs no second backend
 * call: a remove by name on a token backend makes exactly one more lookup
 * than on a backend without the token, and no getattr. */
static void
test_remove_by_name_costs_one_lookup_more_and_no_getattr(void)
{
    struct env                      env;
    struct chimera_vfs_open_handle *dir;
    int                             base_lookups, base_getattrs, lookups, getattrs;

    fprintf(stderr, "\ntest_remove_by_name_costs_one_lookup_more_and_no_getattr\n");

    arb_reset();
    env_open(&env, CAPS_SHARED_ONLY);
    dir = open_dir(&env);
    evpl_mutex_lock(&arb.lock);
    arb.op_lookups  = 0;
    arb.op_getattrs = 0;
    evpl_mutex_unlock(&arb.lock);
    meta_run(&env, META_REMOVE_BY_NAME, dir);
    CHECK(env.status == CHIMERA_VFS_OK, "the remove by name succeeded without the token");
    evpl_mutex_lock(&arb.lock);
    base_lookups  = arb.op_lookups;
    base_getattrs = arb.op_getattrs;
    evpl_mutex_unlock(&arb.lock);
    chimera_vfs_release(env.thread, dir);
    env_close(&env);

    arb_reset();
    env_open(&env, CAPS_RECORD);
    dir = open_dir(&env);
    evpl_mutex_lock(&arb.lock);
    arb.op_lookups  = 0;
    arb.op_getattrs = 0;
    evpl_mutex_unlock(&arb.lock);
    meta_run(&env, META_REMOVE_BY_NAME, dir);
    CHECK(env.status == CHIMERA_VFS_OK, "the remove by name succeeded with the token");
    quiesce(&env);
    evpl_mutex_lock(&arb.lock);
    lookups  = arb.op_lookups;
    getattrs = arb.op_getattrs;
    evpl_mutex_unlock(&arb.lock);
    fprintf(stderr, "  backend lookups without/with the token: %d/%d, getattrs: %d/%d\n",
            base_lookups, lookups, base_getattrs, getattrs);
    CHECK(lookups == base_lookups + 1, "one lookup more for the type and the handle together");
    CHECK(getattrs == base_getattrs, "and no getattr more");

    chimera_vfs_release(env.thread, dir);
    env_close(&env);
} /* test_remove_by_name_costs_one_lookup_more_and_no_getattr */

/* The predicate on its own: only a regular file waits; a type nobody knows
 * waits too. */
static void
test_the_cover_gate_by_type(void)
{
    struct env                      env;
    struct chimera_vfs_open_handle *dir;
    struct chimera_vfs_attrs        got;
    uint64_t                        h;
    uint8_t                         nofh[CHIMERA_VFS_FH_SIZE];

    fprintf(stderr, "\ntest_the_cover_gate_by_type\n");
    arb_reset();
    env_attr_cache = 1;
    env_open(&env, CAPS_RECORD);

    CHECK(!chimera_vfs_cover_is_regular(env.thread, S_IFDIR | 0755, env.fh, env.fh_len,
                                        chimera_vfs_hash(env.fh, env.fh_len)),
          "a directory does not wait");
    CHECK(!chimera_vfs_cover_is_regular(env.thread, S_IFLNK | 0777, env.fh, env.fh_len,
                                        chimera_vfs_hash(env.fh, env.fh_len)),
          "a symlink does not wait");
    CHECK(chimera_vfs_cover_is_regular(env.thread, S_IFREG | 0644, env.fh, env.fh_len,
                                       chimera_vfs_hash(env.fh, env.fh_len)),
          "a regular file waits");

    /* No hint, nothing cached: unknown, so it waits. */
    memset(nofh, 0x5a, sizeof(nofh));
    CHECK(chimera_vfs_attr_cache_lookup(env.vfs->vfs_attr_cache,
                                        chimera_vfs_hash(nofh, env.dir_fh_len), nofh,
                                        env.dir_fh_len, &got) != 0,
          "precondition: a handle nobody has seen is not in the attribute cache");
    CHECK(chimera_vfs_cover_is_regular(env.thread, 0, nofh, env.dir_fh_len,
                                       chimera_vfs_hash(nofh, env.dir_fh_len)),
          "an unknown type falls through to the wait");

    /* Cached: the cache answers. */
    h   = chimera_vfs_hash(env.dir_fh, env.dir_fh_len);
    dir = open_dir(&env);
    chimera_vfs_getattr(env.thread, &env.cred, dir,
                        CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT,
                        getattr_done_cb, &env);
    wait_done(&env);
    CHECK(chimera_vfs_attr_cache_lookup(env.vfs->vfs_attr_cache, h, env.dir_fh,
                                        env.dir_fh_len, &got) == 0,
          "precondition: the getattr filled the attribute cache");
    CHECK(!chimera_vfs_cover_is_regular(env.thread, 0, env.dir_fh, env.dir_fh_len, h),
          "a cached directory does not wait");

    chimera_vfs_release(env.thread, dir);
    env_close(&env);
    env_attr_cache = 0;
} /* test_the_cover_gate_by_type */


/* ---- a refused or failed token ask has an age and a reason ---- */

static uint8_t
file_refused(struct env *env)
{
    uint8_t refused;

    evpl_mutex_lock(&env->file->lock);
    refused = env->file->bl_refused;
    evpl_mutex_unlock(&env->file->lock);
    return refused;
} /* file_refused */

/* Make the last refusal look `ms` older.  There is no clock to move: the
 * stored stamp moves instead. */
static void
backdate_refusal(
    struct env *env,
    uint32_t    ms)
{
    uint64_t back = chimera_vfs_ns_to_ticks((uint64_t) ms * 1000000ULL);

    /* The stopwatch counts from the first VFS init, so a stamp cannot go back
     * further than the process is old.  A fresh test process is younger than
     * the window: let it age once, bounded, before the stamp is moved. */
    while (chimera_vfs_now_ticks() <= back + 1) {
        evpl_continue(env->evpl);
    }

    evpl_mutex_lock(&env->file->lock);
    env->file->bl_refused_at = env->file->bl_refused_at > back + 1
        ? env->file->bl_refused_at - back : 1;
    evpl_mutex_unlock(&env->file->lock);
} /* backdate_refusal */

/* A few idle sweeps with the service step let to settle in between. */
static void
sweep_settled(
    struct env *env,
    int         n)
{
    int i;

    for (i = 0; i < n; i++) {
        chimera_vfs_state_reap_idle(env->vfs->vfs_state, 3600 * 1000);
        WAIT_FOR(env->evpl, file_settled(env), "the service step to go idle");
        evpl_continue(env->evpl);
    }
} /* sweep_settled */

static void
refused_cold_wait(
    uint32_t    bound_ms,
    int         fail_status, /* 0: a refusal */
    int         want_result,
    const char *name)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\n%s\n", name);
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    if (fail_status) {
        arb.fail        = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
        arb.fail_status = fail_status;
    } else {
        arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    }

    cw_start(&env, &cw, CHIMERA_CLAIM_W, bound_ms);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the wait to answer");
    CHECK(cw.result == want_result, "the wait is answered with the stored status");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "one token acquire");
    CHECK(!cover_parked(&env), "nothing is left parked");

    /* The answer came first; now the negative check: nothing asks again. */
    sweep_settled(&env, 3);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "and the sweeps ask no more");
    env_close(&env);
} /* refused_cold_wait */

static void
test_cold_refused_unbounded_wait_answers_eacces_once(void)
{
    refused_cold_wait(CHIMERA_VFS_COVER_UNBOUNDED, 0, CHIMERA_VFS_EACCES,
                      "test_cold_refused_unbounded_wait_answers_eacces_once");
} /* test_cold_refused_unbounded_wait_answers_eacces_once */

static void
test_cold_refused_bounded_wait_answers_eacces_not_eretry(void)
{
    refused_cold_wait(CHIMERA_VFS_COVER_BOUND_MS, 0, CHIMERA_VFS_EACCES,
                      "test_cold_refused_bounded_wait_answers_eacces_not_eretry");
} /* test_cold_refused_bounded_wait_answers_eacces_not_eretry */

static void
test_cold_failed_ask_answers_the_modules_error(void)
{
    refused_cold_wait(CHIMERA_VFS_COVER_UNBOUNDED, CHIMERA_VFS_EIO, CHIMERA_VFS_EIO,
                      "test_cold_failed_ask_answers_the_modules_error");
} /* test_cold_failed_ask_answers_the_modules_error */

static void
test_cold_ask_that_asks_for_a_retry_answers_eretry(void)
{
    refused_cold_wait(CHIMERA_VFS_COVER_UNBOUNDED, CHIMERA_VFS_ERETRY, CHIMERA_VFS_ERETRY,
                      "test_cold_ask_that_asks_for_a_retry_answers_eretry");
} /* test_cold_ask_that_asks_for_a_retry_answers_eretry */

static void
test_plain_io_on_a_cold_refused_file_is_answered_once(void)
{
    struct env env;

    fprintf(stderr, "\ntest_plain_io_on_a_cold_refused_file_is_answered_once\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb.refuse                           = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    /* No actor: the write takes the implicit claim and needs W covered. */
    chimera_vfs_write(env.thread, &env.cred, env.handle, 0, 0, 0, 0, 0, NULL, 0,
                      io_done_cb, &env);
    wait_done(&env);
    CHECK(env.status == CHIMERA_VFS_EACCES, "the write is answered EACCES");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "one token acquire");
    sweep_settled(&env, 2);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "and two sweeps ask no more");
    env_close(&env);
} /* test_plain_io_on_a_cold_refused_file_is_answered_once */

static void
test_a_second_waiter_inside_the_window_is_answered_at_once(void)
{
    struct env       env;
    struct cw_result a = { 0 }, b = { 0 };

    fprintf(stderr, "\ntest_a_second_waiter_inside_the_window_is_answered_at_once\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    cw_start(&env, &a, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&a.fired), "the first wait to answer");
    CHECK(a.result == CHIMERA_VFS_EACCES, "the first wait is refused");

    cw_start(&env, &b, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    CHECK(atomic_load(&b.fired) && b.result == CHIMERA_VFS_EACCES,
          "the second is answered before the call returns");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "with no new acquire");
    env_close(&env);
} /* test_a_second_waiter_inside_the_window_is_answered_at_once */

static void
test_several_parked_waiters_are_all_answered_by_one_refusal(void)
{
    struct env       env;
    struct cw_result cw[3];
    int              i;

    fprintf(stderr, "\ntest_several_parked_waiters_are_all_answered_by_one_refusal\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    memset(cw, 0, sizeof(cw));
    arb_defer_token_next();

    for (i = 0; i < 3; i++) {
        cw_start(&env, &cw[i], CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    }
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    arb_refuse_deferred();
    for (i = 0; i < 3; i++) {
        WAIT_FOR(env.evpl, atomic_load(&cw[i].fired), "every waiter to be answered");
        CHECK(cw[i].result == CHIMERA_VFS_EACCES, "each is refused");
    }
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "after one acquire");
    CHECK(!cover_parked(&env), "and nothing is left parked");
    env_close(&env);
} /* test_several_parked_waiters_are_all_answered_by_one_refusal */

/* A claim that is still held keeps its bits in the claim-derived union: a cold
 * file whose token was refused must not ask again for them inside the window. */
static void
test_a_held_claim_on_a_refused_cold_file_does_not_ask_again(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   d1;
    struct rec                 r1;

    fprintf(stderr, "\ntest_a_held_claim_on_a_refused_cold_file_does_not_ask_again\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&c1, 1, 1);

    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    take_delegation(&env, &d1, &c1, true);
    rec_ask(&env, &d1, &r1);
    wait_rec(&r1);
    CHECK(r1.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the token is refused");
    sweep_settled(&env, 3);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the held claim does not ask again inside the window");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    env_close(&env);
} /* test_a_held_claim_on_a_refused_cold_file_does_not_ask_again */

static void
test_a_sweep_with_no_waiter_does_not_ask_again_after_the_window(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_a_sweep_with_no_waiter_does_not_ask_again_after_the_window\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    cw_start(&env, &cw, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the wait to answer");
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    sweep_settled(&env, 3);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "no waiter and no claim: no second acquire");
    env_close(&env);
} /* test_a_sweep_with_no_waiter_does_not_ask_again_after_the_window */

static void
test_a_new_waiter_after_the_window_asks_again(void)
{
    struct env       env;
    struct cw_result a = { 0 }, b = { 0 };

    fprintf(stderr, "\ntest_a_new_waiter_after_the_window_asks_again\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    cw_start(&env, &a, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&a.fired), "the first wait to answer");
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);

    cw_start(&env, &b, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&b.fired), "the second wait to answer");
    CHECK(b.result == CHIMERA_VFS_EACCES, "refused again");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 2, "by a second acquire");
    env_close(&env);
} /* test_a_new_waiter_after_the_window_asks_again */

static void
test_a_refused_escalation_heals_without_a_recall(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_a_refused_escalation_heals_without_a_recall\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the read cover to answer");
    CHECK(cw.result == CHIMERA_VFS_OK, "R is covered");

    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    cw_start(&env, &cw, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the write cover to answer");
    CHECK(cw.result == CHIMERA_VFS_EACCES, "W is refused");
    CHECK((file_refused(&env) & CHIMERA_CLAIM_W) != 0, "and remembered");

    arb.refuse = 0;
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    cw_start(&env, &cw, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the second write cover to answer");
    CHECK(cw.result == CHIMERA_VFS_OK, "once the window has passed the ask succeeds");
    CHECK(file_refused(&env) == 0, "and nothing is remembered as refused");
    env_close(&env);
} /* test_a_refused_escalation_heals_without_a_recall */

static void
test_a_refusal_after_a_waiters_bound_leaves_no_want(void)
{
    struct env       env;
    struct cw_result a = { 0 }, b = { 0 };

    fprintf(stderr, "\ntest_a_refusal_after_a_waiters_bound_leaves_no_want\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    arb_defer_token_next();

    cw_start(&env, &a, CHIMERA_CLAIM_W, 50);
    cw_start(&env, &b, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    backdate_parked_covers(&env, 60);
    WAIT_FOR(env.evpl, atomic_load(&a.fired), "the bounded wait to end");
    CHECK(a.result == CHIMERA_VFS_ERETRY, "by its bound");
    WAIT_FOR(env.evpl, head_reparked(&env), "the other waiter to park again");
    CHECK((file_want(&env) & CHIMERA_CLAIM_W) != 0, "the want stays for the one still parked");

    arb_refuse_deferred();
    WAIT_FOR(env.evpl, atomic_load(&b.fired), "the other waiter to be answered");
    CHECK(b.result == CHIMERA_VFS_EACCES, "with the refusal");
    CHECK(file_want(&env) == 0, "and the want went with the refusal");

    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    sweep_settled(&env, 3);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "nothing asks again when the window ends");
    env_close(&env);
} /* test_a_refusal_after_a_waiters_bound_leaves_no_want */

/* ---- the cover wait leaves a handle that is not a regular file alone ---- */

static void
test_cover_wait_on_a_directory_is_inline_and_free(void)
{
    struct env                      env;
    struct chimera_vfs_open_handle *dir;
    struct chimera_vfs_attrs        got;
    struct cw_result                cw = { 0 };
    uint64_t                        h;

    fprintf(stderr, "\ntest_cover_wait_on_a_directory_is_inline_and_free\n");
    arb_reset();
    env_attr_cache = 1;
    env_open(&env, CAPS_RECORD);
    h   = chimera_vfs_hash(env.dir_fh, env.dir_fh_len);
    dir = open_dir(&env);
    chimera_vfs_getattr(env.thread, &env.cred, dir,
                        CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT,
                        getattr_done_cb, &env);
    wait_done(&env);
    CHECK(chimera_vfs_attr_cache_lookup(env.vfs->vfs_attr_cache, h, env.dir_fh,
                                        env.dir_fh_len, &got) == 0,
          "precondition: the directory is in the attribute cache");
    chimera_vfs_release(env.thread, dir);
    quiesce(&env);
    CHECK(chimera_vfs_state_get(env.vfs->vfs_state, env.dir_fh, env.dir_fh_len, h, false) == NULL,
          "precondition: the directory has no file state");

    chimera_vfs_cover_wait(env.thread, &env.cred, env.dir_fh, env.dir_fh_len, h,
                           CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED, cw_done, &cw);
    CHECK(atomic_load(&cw.fired) && cw.result == CHIMERA_VFS_OK, "the callback ran inline");
    CHECK(chimera_vfs_state_get(env.vfs->vfs_state, env.dir_fh, env.dir_fh_len, h, false) == NULL,
          "no file state was made");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "nothing was asked of the backend");
    env_close(&env);
    env_attr_cache = 0;
} /* test_cover_wait_on_a_directory_is_inline_and_free */

static void
test_cover_wait_on_an_unknown_type_waits(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_cover_wait_on_an_unknown_type_waits\n");
    arb_reset();
    env_attr_cache = 1; /* on, and empty for this handle */
    env_open(&env, CAPS_RECORD);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    cw_start(&env, &cw, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);
    WAIT_FOR(env.evpl, cover_parked(&env), "the wait to park");
    CHECK(!atomic_load(&cw.fired), "an unknown type is not skipped");
    cover_drain(&env, &cw);
    CHECK(cw.result == CHIMERA_VFS_OK, "and is covered once the backend answers");
    env_close(&env);
    env_attr_cache = 0;
} /* test_cover_wait_on_an_unknown_type_waits */

/* ---- an attribute read takes read cover and only waits ---- */

static void backdate_idle(
    struct env *env,
    uint32_t    ms);

static void
test_regular_file_getattr_takes_r_on_a_cold_file(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_regular_file_getattr_takes_r_on_a_cold_file\n");
    arb_reset();
    env_attr_cache = 1;
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the attribute wait to answer");
    CHECK(cw.result == CHIMERA_VFS_OK, "the wait is covered");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "one token acquire");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_R) != 0,
          "the read bit is held");
    env_close(&env);
    env_attr_cache = 0;
} /* test_regular_file_getattr_takes_r_on_a_cold_file */

static void
test_getattr_on_a_warm_token_takes_no_acquire(void)
{
    struct env       env;
    struct cw_result cw = { 0 };
    uint64_t         before, after;

    fprintf(stderr, "\ntest_getattr_on_a_warm_token_takes_no_acquire\n");
    arb_reset();
    env_attr_cache = 1;
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the first wait to answer");
    backdate_idle(&env, 100);
    evpl_mutex_lock(&env.file->lock);
    before = env.file->bl_last_used;
    evpl_mutex_unlock(&env.file->lock);

    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    CHECK(atomic_load(&cw.fired) && cw.result == CHIMERA_VFS_OK, "the second wait ran inline");
    evpl_mutex_lock(&env.file->lock);
    after = env.file->bl_last_used;
    evpl_mutex_unlock(&env.file->lock);
    CHECK(after > before, "the idle stamp moved forward");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1, "no second acquire");
    env_close(&env);
    env_attr_cache = 0;
} /* test_getattr_on_a_warm_token_takes_no_acquire */

static void
test_getattr_during_a_w_recall_passes_with_r_held(void)
{
    struct env                 env;
    struct cw_result           cw = { 0 };
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   dr;

    fprintf(stderr, "\ntest_getattr_during_a_w_recall_passes_with_r_held\n");
    arb_reset();
    env_attr_cache = 1;
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    init_nfs_owner(&c1, 1, 11);
    take_delegation(&env, &dr, &c1, false); /* the read bit is kept by a claim */
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1, "the read delegation asks once");
    cw_start(&env, &cw, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_BOUND_MS);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the write wait to answer");
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 2, "one escalation for the write bit");
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, CHIMERA_CLAIM_R);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    quiesce(&env);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == CHIMERA_CLAIM_R,
          "precondition: the read bit is kept");

    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    CHECK(atomic_load(&cw.fired) && cw.result == CHIMERA_VFS_OK, "the attribute wait passes without parking");
    CHECK(!cover_parked(&env), "nothing is parked");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 2, "and nothing was asked again");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    env_close(&env);
    env_attr_cache = 0;
} /* test_getattr_during_a_w_recall_passes_with_r_held */

static void
test_getattr_waits_when_r_is_being_recalled(void)
{
    struct env       env;
    struct cw_result cw = { 0 };

    fprintf(stderr, "\ntest_getattr_waits_when_r_is_being_recalled\n");
    arb_reset();
    env_attr_cache = 1;
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;

    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    WAIT_FOR(env.evpl, atomic_load(&cw.fired), "the first wait to answer");
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 0);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    quiesce(&env);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    cw_start(&env, &cw, CHIMERA_CLAIM_R, CHIMERA_VFS_COVER_BOUND_MS);
    WAIT_FOR(env.evpl, cover_parked(&env), "the attribute wait to park");
    CHECK(!atomic_load(&cw.fired), "the read bit is gone, so the wait does not pass");
    cover_drain(&env, &cw);
    CHECK(cw.result == CHIMERA_VFS_OK, "and it is covered once the backend grants again");
    env_close(&env);
    env_attr_cache = 0;
} /* test_getattr_waits_when_r_is_being_recalled */

/* A SETATTR of a directory whose type is cached asks the backend for
 * nothing. */
static void
test_a_directory_setattr_makes_no_acquire(void)
{
    struct env                      env;
    struct chimera_vfs_open_handle *dir, *saved;
    struct chimera_vfs_attrs        got, sattr;

    fprintf(stderr, "\ntest_a_directory_setattr_makes_no_acquire\n");
    arb_reset();
    env_attr_cache = 1;
    env_open(&env, CAPS_RECORD);
    dir = open_dir(&env);
    chimera_vfs_getattr(env.thread, &env.cred, dir,
                        CHIMERA_VFS_ATTR_FH | CHIMERA_VFS_ATTR_MASK_STAT,
                        getattr_done_cb, &env);
    wait_done(&env);
    CHECK(chimera_vfs_attr_cache_lookup(env.vfs->vfs_attr_cache,
                                        chimera_vfs_hash(env.dir_fh, env.dir_fh_len),
                                        env.dir_fh, env.dir_fh_len, &got) == 0,
          "precondition: the directory is in the attribute cache");

    memset(&sattr, 0, sizeof(sattr));
    sattr.va_set_mask = CHIMERA_VFS_ATTR_MODE;
    sattr.va_mode     = 0750;
    saved             = env.handle;
    env.handle        = dir;
    chimera_vfs_setattr(env.thread, &env.cred, dir, &sattr, 0, 0, setattr_done_cb, &env);
    wait_done(&env);
    env.handle = saved;
    CHECK(env.status == CHIMERA_VFS_OK, "the directory setattr succeeded");

    quiesce(&env);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
          "no token was asked for a directory");

    chimera_vfs_release(env.thread, dir);
    env_close(&env);
    env_attr_cache = 0;
} /* test_a_directory_setattr_makes_no_acquire */

/* The by-name paths learn the type from their own lookup: no attribute cache
 * is needed. */
static void
test_remove_and_rename_of_a_directory_make_no_acquire(void)
{
    struct env                      env;
    struct chimera_vfs_open_handle *dir;

    fprintf(stderr, "\ntest_remove_and_rename_of_a_directory_make_no_acquire\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    dir = open_dir(&env);
    make_dir(&env, dir, "d");

    chimera_vfs_rename_at(env.thread, &env.cred, env.dir_fh, env.dir_fh_len,
                          "d", 1, env.dir_fh, env.dir_fh_len, "d2", 2,
                          NULL, 0, 0, 0, 0, NULL, NULL, rename_done_cb, &env);
    wait_done(&env);
    CHECK(env.status == CHIMERA_VFS_OK, "the directory was renamed");

    chimera_vfs_remove_at(env.thread, &env.cred, dir, "d2", 2, NULL, 0,
                          0, 0, 0, NULL, remove_done_cb, &env);
    wait_done(&env); /* the status is the backend's business: no ISDIR flag was passed */

    quiesce(&env);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
          "no token was asked for a directory rename or remove");

    chimera_vfs_release(env.thread, dir);
    env_close(&env);
} /* test_remove_and_rename_of_a_directory_make_no_acquire */


/* The revoke clock of a backend recall, as numbers: no clock, no wall time.
 * span is deadline - start, what the break was armed with. */
static void
test_grace_holds_a_backend_recall(void)
{
    fprintf(stderr, "\ntest_grace_holds_a_backend_recall\n");
    CHECK(!chimera_vfs_claim_recall_expired_at(1000, 100, 200, 0, true),
          "a window that is open holds the recall, long past its deadline");
    CHECK(!chimera_vfs_claim_recall_expired_at(1000, 100, 200, 900, true),
          "an open window holds it whatever the last close was");
    CHECK(chimera_vfs_claim_recall_expired_at(1000, 100, 200, 0, false),
          "with no window ever opened the deadline decides");
} /* test_grace_holds_a_backend_recall */

static void
test_deadline_counts_from_grace_close(void)
{
    fprintf(stderr, "\ntest_deadline_counts_from_grace_close\n");
    /* A window that closed at 900 after the break began at 100 restarts the
     * span of 100: the deadline is 1000. */
    CHECK(!chimera_vfs_claim_recall_expired_at(999, 100, 200, 900, false),
          "one tick before the close plus the span");
    CHECK(chimera_vfs_claim_recall_expired_at(1000, 100, 200, 900, false),
          "at the close plus the span");
    CHECK(chimera_vfs_claim_recall_expired_at(1001, 100, 200, 900, false),
          "after the close plus the span");
    /* A close that falls inside the original span does not shorten it. */
    CHECK(!chimera_vfs_claim_recall_expired_at(150, 100, 200, 120, false),
          "before the deadline the break is not over");
    CHECK(chimera_vfs_claim_recall_expired_at(220, 100, 200, 120, false),
          "the close plus the span is 220, and that has been reached");
    CHECK(!chimera_vfs_claim_recall_expired_at(219, 100, 200, 120, false),
          "one tick before that");
} /* test_deadline_counts_from_grace_close */

static void
test_a_grace_before_the_break_has_no_effect(void)
{
    fprintf(stderr, "\ntest_a_grace_before_the_break_has_no_effect\n");
    CHECK(chimera_vfs_claim_recall_expired_at(200, 100, 200, 50, false),
          "a window that closed before the break began");
    CHECK(chimera_vfs_claim_recall_expired_at(200, 100, 200, 100, false),
          "a window that closed at the tick the break began");
    CHECK(!chimera_vfs_claim_recall_expired_at(199, 100, 200, 50, false),
          "and the deadline is still the deadline");
    CHECK(chimera_vfs_claim_recall_expired_at(200, 100, 200, 0, false),
          "no window at all");
} /* test_a_grace_before_the_break_has_no_effect */

/* A caller with no VFS state has no grace window: the raw deadline rule. */
static void
test_expiry_with_no_state_uses_the_raw_deadline(void)
{
    struct chimera_vfs_claim c;
    uint64_t                 now = chimera_vfs_now_ticks();

    fprintf(stderr, "\ntest_expiry_with_no_state_uses_the_raw_deadline\n");
    memset(&c, 0, sizeof(c));
    c.recall_from_backend = 1;
    c.break_state         = CHIMERA_CLAIM_BREAK_BREAKING;
    c.break_start_ticks   = 1;
    c.break_deadline      = 2; /* long past */
    CHECK(chimera_vfs_claim_recall_expired(NULL, &c), "a passed deadline is expired");
    c.break_start_ticks = now;
    c.break_deadline    = now + chimera_vfs_ns_to_ticks(3600ULL * 1000000000ULL);
    CHECK(!chimera_vfs_claim_recall_expired(NULL, &c), "a deadline an hour away is not");
} /* test_expiry_with_no_state_uses_the_raw_deadline */

/* ---- opens and range locks keep their bits in the token ---- */

static void
link_open(
    struct env                 *env,
    struct chimera_vfs_claim   *claim,
    struct chimera_claim_owner *owner,
    uint8_t                     access)
{
    struct chimera_vfs_claim_conflict conflict;

    chimera_vfs_claim_init_nfs4_open(claim, access, 0, owner);
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file, claim,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "the open claim is granted locally");
} /* link_open */

static void
link_range(
    struct env                 *env,
    struct chimera_vfs_claim   *claim,
    struct chimera_claim_owner *owner,
    bool                        exclusive)
{
    struct chimera_vfs_claim_conflict conflict;

    chimera_vfs_claim_init_range(claim, exclusive, false, 0, 100, owner);
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file, claim,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "the range claim is granted locally");
} /* link_range */

/* Make the token look `ms` less recently used.  The stored stamp moves. */
static void
backdate_idle(
    struct env *env,
    uint32_t    ms)
{
    uint64_t back = chimera_vfs_ns_to_ticks((uint64_t) ms * 1000000ULL);

    while (chimera_vfs_now_ticks() <= back + 1) {
        evpl_continue(env->evpl);
    }

    evpl_mutex_lock(&env->file->lock);
    env->file->bl_last_used = env->file->bl_last_used > back + 1
        ? env->file->bl_last_used - back : 1;
    evpl_mutex_unlock(&env->file->lock);
} /* backdate_idle */

static uint8_t
token_held(void)
{
    return arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);
} /* token_held */

/* The token gives bits back lazily: a claim that shrinks leaves the held mask
 * alone until the backend recalls it.  The recall keeps what the claims still
 * need, so what the backend holds afterwards shows the target. */
static void
recall_and_check_kept(
    struct env *env,
    uint8_t     kept,
    const char *what)
{
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    quiesce(env);
    WAIT_FOR(NULL, file_settled(env), "the service step to go idle");
    CHECK(token_held() == kept, what);
} /* recall_and_check_kept */

static void
test_a_linked_open_claim_adds_its_bits_to_the_target(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_a_linked_open_claim_adds_its_bits_to_the_target\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to hold the open's bits");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_a_linked_open_claim_adds_its_bits_to_the_target */

static void
test_close_drops_the_open_bits(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_close_drops_the_open_bits\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    /* The sweep below posts the file; the token goes once it has been idle
     * this long.  The default is as long as WAIT_FOR waits. */
    env.vfs->vfs_state->implicit_idle_ms = 30;
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to hold the open's bits");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    /* The empty token goes after the idle time; no clock: backdate and sweep.
     * Backdating waits until the clock is that old, so the time is short. */
    backdate_idle(&env, 300);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 100);
    WAIT_FOR(env.evpl, token_held() == 0, "the token to drop after the close");
    env_close(&env);
} /* test_close_drops_the_open_bits */

static void
test_share_downgrade_keeps_the_kept_bits(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_share_downgrade_keeps_the_kept_bits\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to hold the open's bits");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    chimera_vfs_claim_shrink(env.file, &c, CHIMERA_CLAIM_R, 0);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the shrink asks for nothing");
    recall_and_check_kept(&env, CHIMERA_CLAIM_R, "a recall leaves R only");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_share_downgrade_keeps_the_kept_bits */

/* A recall to nothing does not wait for an open or a range lock: nothing
 * breaks such a claim.  The recall is answered, then the backend is asked
 * again for the bit the claim still needs. */
static void
recall_to_nothing_and_check_asked_again(
    struct env *env,
    uint8_t     bit,
    const char *what)
{
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 0);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    WAIT_FOR(env->evpl, arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 2 &&
             token_held() == bit, what);
    WAIT_FOR(NULL, file_settled(env), "the service step to go idle");
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "the recall was acknowledged once");
} /* recall_to_nothing_and_check_asked_again */

static void
test_recall_to_nothing_with_an_open_linked(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_recall_to_nothing_with_an_open_linked\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold the open's bit");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    recall_to_nothing_and_check_asked_again(&env, CHIMERA_CLAIM_R,
                                            "the open's bit to be asked for again");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_recall_to_nothing_with_an_open_linked */

static void
test_recall_to_nothing_with_a_range_linked(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_recall_to_nothing_with_a_range_linked\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);

    link_range(&env, &c, &owner, false);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold the range's bit");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    recall_to_nothing_and_check_asked_again(&env, CHIMERA_CLAIM_R,
                                            "the range's bit to be asked for again");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_recall_to_nothing_with_a_range_linked */

/* A delegation drains as before; the open beside it does not delay the
 * answer once the delegation is gone. */
static void
test_an_open_does_not_delay_the_answer_after_the_delegation_drains(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   open_claim, d1;
    struct deleg_probe         probe;

    fprintf(stderr, "\ntest_an_open_does_not_delay_the_answer_after_the_delegation_drains\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&owner, 1, 101);

    take_delegation_with_probe(&env, &d1, &owner, false, &probe);
    link_open(&env, &open_claim, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold R");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 0);
    WAIT_FOR(env.evpl, atomic_load(&probe.breaks) >= 1, "the delegation to be told to break");
    quiesce(&env);
    CHECK(arb_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
          "the recall waits for the delegation");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    wait_releases(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1);
    WAIT_FOR(env.evpl, token_held() == CHIMERA_CLAIM_R,
             "the open's bit to be asked for again");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &open_claim);
    env_close(&env);
} /* test_an_open_does_not_delay_the_answer_after_the_delegation_drains */

static void
test_a_quiet_open_keeps_its_bit_past_idle(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;
    int                        i;

    fprintf(stderr, "\ntest_a_quiet_open_keeps_its_bit_past_idle\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 30;
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to hold the open's bits");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    backdate_idle(&env, 10 * 30);
    for (i = 0; i < 3; i++) {
        chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
        WAIT_FOR(env.evpl, file_settled(&env), "the service step to go idle");
    }
    quiesce(&env);
    CHECK(token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "the quiet open still holds its bits");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    backdate_idle(&env, 10 * 30);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
    WAIT_FOR(env.evpl, token_held() == 0, "the token to drop after the close");
    env_close(&env);
} /* test_a_quiet_open_keeps_its_bit_past_idle */

static void
test_a_range_claim_adds_the_matching_bit(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   shared, excl;

    fprintf(stderr, "\ntest_a_range_claim_adds_the_matching_bit\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 30;
    init_nfs_owner(&owner, 1, 101);

    link_range(&env, &shared, &owner, false);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "a shared range to hold R");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &shared);

    link_range(&env, &excl, &owner, true);
    WAIT_FOR(NULL, (token_held() & CHIMERA_CLAIM_W) != 0, "an exclusive range to hold W");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &excl);
    backdate_idle(&env, 10 * 30);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
    WAIT_FOR(env.evpl, token_held() == 0, "the unlock to drop the bit");
    env_close(&env);
} /* test_a_range_claim_adds_the_matching_bit */

static void
test_modes_local_and_none_ignore_open_and_range_bits(void)
{
    uint64_t caps[2] = { CAPS_TOKEN, CAPS_SHARED_ONLY };
    int      i;

    for (i = 0; i < 2; i++) {
        struct env                 env;
        struct chimera_claim_owner owner;
        struct chimera_vfs_claim   o, r;

        fprintf(stderr, "\ntest_modes_local_and_none_ignore_open_and_range_bits (%d)\n", i);
        arb_reset();
        env_open(&env, caps[i]);
        init_nfs_owner(&owner, 1, 101);
        (void) chimera_vfs_claim_cache_mode(env.thread, env.file);

        link_open(&env, &o, &owner, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
        link_range(&env, &r, &owner, true);
        chimera_vfs_claim_token_widen(env.file, &o, CHIMERA_CLAIM_W);
        sweep_settled(&env, 3);
        CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0,
              "no token is asked for");
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &r);
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &o);
        env_close(&env);
    }
} /* test_modes_local_and_none_ignore_open_and_range_bits */

static uint8_t
claim_token_extra(
    struct env               *env,
    struct chimera_vfs_claim *c)
{
    uint8_t v;

    evpl_mutex_lock(&env->file->lock);
    v = c->token_extra;
    evpl_mutex_unlock(&env->file->lock);
    return v;
} /* claim_token_extra */

static void
test_an_upgraded_open_keeps_both_bits_past_idle(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;
    int                        i;

    fprintf(stderr, "\ntest_an_upgraded_open_keeps_both_bits_past_idle\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 30;
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold R");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    chimera_vfs_claim_token_widen(env.file, &c, CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to hold R and W");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    backdate_idle(&env, 10 * 30);
    for (i = 0; i < 3; i++) {
        chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
        WAIT_FOR(env.evpl, file_settled(&env), "the service step to go idle");
    }
    quiesce(&env);
    CHECK(token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "the upgraded open still holds both bits");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_an_upgraded_open_keeps_both_bits_past_idle */

static void
test_upgrade_then_downgrade_to_write_keeps_write_only(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_upgrade_then_downgrade_to_write_keeps_write_only\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold R");
    chimera_vfs_claim_token_widen(env.file, &c, CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to hold R and W");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    chimera_vfs_claim_shrink(env.file, &c, CHIMERA_CLAIM_W, 0);
    CHECK(claim_token_extra(&env, &c) == 0, "nothing is left to carry");
    recall_and_check_kept(&env, CHIMERA_CLAIM_W, "a recall leaves W only");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_upgrade_then_downgrade_to_write_keeps_write_only */

static void
test_upgrade_then_downgrade_to_read_drops_write(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_upgrade_then_downgrade_to_read_drops_write\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold R");
    chimera_vfs_claim_token_widen(env.file, &c, CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to hold R and W");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    chimera_vfs_claim_shrink(env.file, &c, CHIMERA_CLAIM_R, 0);
    CHECK(claim_token_extra(&env, &c) == 0, "nothing is left to carry");
    recall_and_check_kept(&env, CHIMERA_CLAIM_R, "a recall leaves R only");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_upgrade_then_downgrade_to_read_drops_write */

static void
test_close_after_an_upgrade_drops_everything(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_close_after_an_upgrade_drops_everything\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 30;
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold R");
    chimera_vfs_claim_token_widen(env.file, &c, CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the token to hold R and W");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    backdate_idle(&env, 10 * 30);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
    WAIT_FOR(env.evpl, token_held() == 0, "the token to drop after the close");
    env_close(&env);
} /* test_close_after_an_upgrade_drops_everything */

static void
test_widen_of_a_released_claim_does_nothing(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;
    int                        before;

    fprintf(stderr, "\ntest_widen_of_a_released_claim_does_nothing\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&owner, 1, 101);

    link_open(&env, &c, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold R");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    before = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);
    chimera_vfs_claim_token_widen(env.file, &c, CHIMERA_CLAIM_W);
    sweep_settled(&env, 2);
    CHECK(claim_token_extra(&env, &c) == 0, "the released claim gained nothing");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == before,
          "and nothing was asked for");
    env_close(&env);
} /* test_widen_of_a_released_claim_does_nothing */


/* A token request the backend failed with `status`, for a claim that needs
 * the bit.  Leaves the refusal outstanding with the arbiter still failing. */
static void
link_open_and_fail_ask(
    struct env                 *env,
    struct chimera_vfs_claim   *c,
    struct chimera_claim_owner *owner,
    uint8_t                     access,
    int                         status)
{
    init_nfs_owner(owner, 1, 101);
    arb.fail        = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    arb.fail_status = status;
    link_open(env, c, owner, access);
    WAIT_FOR(NULL, arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) >= 1,
             "the first ask");
    quiesce(env);
    WAIT_FOR(NULL, file_settled(env), "the service step to go idle");
} /* link_open_and_fail_ask */

static void
test_a_retry_refusal_is_asked_again_after_the_window(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_a_retry_refusal_is_asked_again_after_the_window\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CAPS_TOKEN | CAPS_SHARED_ONLY);
    link_open_and_fail_ask(&env, &c, &owner, CHIMERA_CLAIM_R, CHIMERA_VFS_ERETRY);

    arb.fail = 0;
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 3600 * 1000);
    WAIT_FOR(env.evpl, token_held() == CHIMERA_CLAIM_R,
             "one sweep to take the claim's bits");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_a_retry_refusal_is_asked_again_after_the_window */

static void
test_a_refused_upgrade_bit_is_asked_again(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;

    fprintf(stderr, "\ntest_a_refused_upgrade_bit_is_asked_again\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CAPS_TOKEN | CAPS_SHARED_ONLY);
    init_nfs_owner(&owner, 1, 101);
    link_open(&env, &c, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, token_held() == CHIMERA_CLAIM_R, "the token to hold R");
    quiesce(&env);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    arb.fail        = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    arb.fail_status = CHIMERA_VFS_ERETRY;
    chimera_vfs_claim_token_widen(env.file, &c, CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) >= 2,
             "the ask for W");
    quiesce(&env);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(token_held() == CHIMERA_CLAIM_R, "R is kept while W is refused");

    arb.fail = 0;
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 3600 * 1000);
    WAIT_FOR(env.evpl, token_held() == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "one sweep to take R and W");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_a_refused_upgrade_bit_is_asked_again */

/* A backend without cache records behaves as before this PR's refinements
 * (CHIMERA_VFS_ERETRY recognition, the module's raw status, and the
 * CHIMERA_VFS_BL_REFUSED_MS window) existed: a refusal is plain EACCES, and
 * it stays remembered -- the backend is never asked again on this file --
 * until something here changes it, not until an arbitrary window passes. */
static void
test_a_plain_aggregate_refusal_does_not_expire_or_forward_the_module_status(void)
{
    struct env env;

    fprintf(stderr, "\ntest_a_plain_aggregate_refusal_does_not_expire_or_forward_the_module_status\n");
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    arb.fail                             = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    arb.fail_status                      = CHIMERA_VFS_ERETRY;

    /* No actor: the write takes the implicit claim and needs W covered --
     * the same way test_plain_io_on_a_cold_refused_file_is_answered_once
     * exercises a record backend's refusal. */
    chimera_vfs_write(env.thread, &env.cred, env.handle, 0, 0, 0, 0, 0, NULL, 0,
                      io_done_cb, &env);
    wait_done(&env);
    CHECK(env.status == CHIMERA_VFS_EACCES,
          "a plain aggregate backend's refusal is EACCES, not the module's ERETRY");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(file_refused(&env) == CHIMERA_CLAIM_W, "W is refused");
    evpl_mutex_lock(&env.file->lock);
    CHECK(env.file->bl_refused_status == CHIMERA_VFS_EACCES,
          "and remembered as EACCES");
    evpl_mutex_unlock(&env.file->lock);

    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 3600 * 1000);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle again");
    CHECK(file_refused(&env) == CHIMERA_CLAIM_W,
          "the refusal stays remembered past the window");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 1,
          "so the backend is not asked again");

    env_close(&env);
} /* test_a_plain_aggregate_refusal_does_not_expire_or_forward_the_module_status */


static void
test_another_refusal_status_is_not_asked_again(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;
    int                        before;

    fprintf(stderr, "\ntest_another_refusal_status_is_not_asked_again\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CAPS_TOKEN | CAPS_SHARED_ONLY);
    link_open_and_fail_ask(&env, &c, &owner, CHIMERA_CLAIM_R, CHIMERA_VFS_EACCES);
    before = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);

    arb.fail = 0;
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    sweep_settled(&env, 3);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == before,
          "the arbiter was not asked again");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_another_refusal_status_is_not_asked_again */

static void
test_a_retry_refusal_is_not_asked_again_once_the_claim_is_gone(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;
    int                        before;

    fprintf(stderr, "\ntest_a_retry_refusal_is_not_asked_again_once_the_claim_is_gone\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CAPS_TOKEN | CAPS_SHARED_ONLY);
    link_open_and_fail_ask(&env, &c, &owner, CHIMERA_CLAIM_R, CHIMERA_VFS_ERETRY);
    before = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    quiesce(&env);
    arb.fail = 0;
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    sweep_settled(&env, 2);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == before,
          "nothing needs the bit: not asked again");
    env_close(&env);
} /* test_a_retry_refusal_is_not_asked_again_once_the_claim_is_gone */

static void
test_a_second_retry_refusal_is_asked_again_after_its_own_window(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   c;
    int                        asks;

    fprintf(stderr, "\ntest_a_second_retry_refusal_is_asked_again_after_its_own_window\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CAPS_TOKEN | CAPS_SHARED_ONLY);
    link_open_and_fail_ask(&env, &c, &owner, CHIMERA_CLAIM_R, CHIMERA_VFS_ERETRY);

    /* Still failing: the sweep asks once more and is refused again. */
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 3600 * 1000);
    WAIT_FOR(env.evpl, arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) >= 2,
             "the second ask");
    quiesce(&env);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    /* Inside the new window nothing is asked.  The periodic sweep may have
     * asked once by itself before the stamp was moved, so the asks are counted
     * from here. */
    asks = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 3600 * 1000);
    WAIT_FOR(env.evpl, file_settled(&env), "the service step to go idle");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == asks,
          "no ask inside the second window");

    arb.fail = 0;
    backdate_refusal(&env, CHIMERA_VFS_BL_REFUSED_MS + 10);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 3600 * 1000);
    WAIT_FOR(env.evpl, token_held() == CHIMERA_CLAIM_R,
             "the ask after the second window to succeed");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &c);
    env_close(&env);
} /* test_a_second_retry_refusal_is_asked_again_after_its_own_window */

/* ---- range locks wait for their bit in the token ---- */

struct lock_try {
    atomic_int                         fired;
    enum chimera_vfs_claim_result result;
    struct chimera_vfs_claim_conflict  conflict;
    struct chimera_vfs_claim           claim;
    struct chimera_vfs_pending_acquire ticket;
};

static void
lock_try_cb(
    enum chimera_vfs_claim_result            result,
    struct chimera_vfs_claim                *granted,
    const struct chimera_vfs_claim_conflict *conflict,
    void                                    *private_data)
{
    struct lock_try *l = private_data;

    l->result = result;
    memset(&l->conflict, 0, sizeof(l->conflict));
    if (conflict) {
        l->conflict = *conflict;
    }
    atomic_store(&l->fired, 1);
} /* lock_try_cb */

/* A range lock the way the NFS handler asks for one: no wait. */
static void
lock_try_start(
    struct env                 *env,
    struct lock_try            *l,
    struct chimera_claim_owner *owner,
    bool                        exclusive,
    bool                        wait)
{
    memset(l, 0, sizeof(*l));
    chimera_vfs_claim_init_range(&l->claim, exclusive, false, 0, 100, owner);
    chimera_vfs_claim_acquire(env->thread, env->vfs->vfs_state, env->file, &l->claim, &l->ticket,
                              wait, wait, lock_try_cb, NULL, l);
} /* lock_try_start */

static int
file_ranges(struct env *env)
{
    int                       n = 0;
    struct chimera_vfs_claim *c;

    evpl_mutex_lock(&env->file->lock);
    for (c = env->file->claims[CHIMERA_CLAIM_CLASS_RANGE]; c; c = c->next) {
        n++;
    }
    evpl_mutex_unlock(&env->file->lock);
    return n;
} /* file_ranges */

static void
lock_waits_for_the_token(
    bool        exclusive,
    const char *name)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct lock_try            l;

    fprintf(stderr, "\n%s\n", name);
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&owner, 1, 101);

    arb_defer_token_next();
    lock_try_start(&env, &l, &owner, exclusive, false);
    WAIT_FOR(env.evpl, arb_deferred != NULL, "the token acquire to be held back");
    quiesce(&env);
    CHECK(!atomic_load(&l.fired), "the lock is not answered while the token is out");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 0,
          "the range request is not sent before the token is granted");

    arb_complete_deferred();
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_GRANTED, "the lock is granted");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 1,
          "the range request went out once the token was granted");
    CHECK((token_held() & (exclusive ? CHIMERA_CLAIM_W : CHIMERA_CLAIM_R)) != 0,
          "the token holds the bit the lock needs");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &l.claim);
    env_close(&env);
} /* lock_waits_for_the_token */

static void
test_a_shared_lock_waits_for_r_then_projects(void)
{
    lock_waits_for_the_token(false, "test_a_shared_lock_waits_for_r_then_projects");
} /* test_a_shared_lock_waits_for_r_then_projects */

static void
test_an_exclusive_lock_waits_for_w(void)
{
    lock_waits_for_the_token(true, "test_an_exclusive_lock_waits_for_w");
} /* test_an_exclusive_lock_waits_for_w */

static void
test_lock_without_cover_rolls_back_and_answers_retry(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct lock_try            l;

    fprintf(stderr, "\ntest_lock_without_cover_rolls_back_and_answers_retry\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, cover_parked(&env), "the lock to park");
    CHECK(!atomic_load(&l.fired), "nothing is answered while it waits");
    backdate_parked_covers(&env, CHIMERA_VFS_COVER_BOUND_MS + 100);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the bound to end the wait");
    CHECK(l.result == CHIMERA_CLAIM_DENIED, "the lock is denied");
    CHECK(l.conflict.retry == 1 && l.conflict.refused == 0, "the denial asks for a retry");
    CHECK(file_ranges(&env) == 0, "the claim is not left linked");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 0, "the backend never saw the range");
    env_close(&env);
} /* test_lock_without_cover_rolls_back_and_answers_retry */

static void
test_a_refused_lock_answers_refused_not_retry(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct lock_try            l;

    fprintf(stderr, "\ntest_a_refused_lock_answers_refused_not_retry\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);
    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_DENIED, "the lock is denied");
    CHECK(l.conflict.refused == 1 && l.conflict.retry == 0, "the denial says refused, not retry");
    CHECK(file_ranges(&env) == 0, "the claim is not left linked");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 0, "the backend never saw the range");
    env_close(&env);
} /* test_a_refused_lock_answers_refused_not_retry */

static void
test_a_lock_whose_cover_fails_answers_neither_retry_nor_refused(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct lock_try            l;

    fprintf(stderr, "\ntest_a_lock_whose_cover_fails_answers_neither_retry_nor_refused\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);
    arb.fail        = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    arb.fail_status = CHIMERA_VFS_ESTALE;

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_DENIED, "the lock is denied");
    CHECK(l.conflict.refused == 0 && l.conflict.retry == 0, "neither flag is set");
    CHECK(l.conflict.offset == 0 && l.conflict.length == 100, "the denial names the requested range");
    CHECK(file_ranges(&env) == 0, "the claim is not left linked");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 0, "the backend never saw the range");
    env_close(&env);
} /* test_a_lock_whose_cover_fails_answers_neither_retry_nor_refused */

/* A blocked lock granted later by the service lane waits for nothing: the lane
 * is serial and a wait there would hold up the releases queued behind it. */
static void
test_lock_wait_runs_on_the_caller_thread_not_the_serial_lane(void)
{
    struct env                 env;
    struct chimera_claim_owner a, b;
    struct lock_try            la, lb;

    fprintf(stderr, "\ntest_lock_wait_runs_on_the_caller_thread_not_the_serial_lane\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&a, 1, 101);
    init_nfs_owner(&b, 2, 102);
    /* Only a byte-range lock from a process is granted later by the lane. */
    b.proto = CHIMERA_CLAIM_PROTO_POSIX;

    lock_try_start(&env, &la, &a, false, false);
    WAIT_FOR(env.evpl, atomic_load(&la.fired), "the shared lock to be answered");
    CHECK(la.result == CHIMERA_CLAIM_GRANTED, "the shared lock is granted");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    /* The token now holds R only.  A writer blocks behind the shared lock. */
    lock_try_start(&env, &lb, &b, true, true);
    CHECK(!atomic_load(&lb.fired), "the writer is blocked behind the shared lock");

    /* From here the backend never grants W.  The reader leaves; the lane grants
     * the writer without a cover wait, so its range request still goes out. */
    arb.wait_on = 1 << CHIMERA_VFS_CLAIM_KLASS_AGGREGATE;
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &la.claim);
    WAIT_FOR(env.evpl, atomic_load(&lb.fired), "the blocked lock to be granted");
    CHECK(lb.result == CHIMERA_CLAIM_GRANTED, "the blocked lock is granted");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 2, "its range request was sent");
    CHECK(!cover_parked(&env), "nothing is parked for a cover");
    arb.wait_on = 0;
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &lb.claim);
    env_close(&env);
} /* test_lock_wait_runs_on_the_caller_thread_not_the_serial_lane */

static void
test_a_range_lock_keeps_its_bit_past_idle(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct lock_try            l;
    int                        i;

    fprintf(stderr, "\ntest_a_range_lock_keeps_its_bit_past_idle\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 30;
    init_nfs_owner(&owner, 1, 101);

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_GRANTED, "the lock is granted");
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    backdate_idle(&env, 10 * 30);
    for (i = 0; i < 3; i++) {
        chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
        WAIT_FOR(env.evpl, file_settled(&env), "the service step to go idle");
    }
    quiesce(&env);
    CHECK((token_held() & CHIMERA_CLAIM_W) != 0, "the quiet lock still holds its bit");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &l.claim);
    backdate_idle(&env, 10 * 30);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
    WAIT_FOR(env.evpl, token_held() == 0, "the token to drop after the unlock");
    env_close(&env);
} /* test_a_range_lock_keeps_its_bit_past_idle */

static void
test_releasing_range_and_open_claims_asks_the_backend_for_nothing(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct lock_try            l;
    struct chimera_vfs_claim   open;
    int                        asked;

    fprintf(stderr, "\ntest_releasing_range_and_open_claims_asks_the_backend_for_nothing\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 30;
    init_nfs_owner(&owner, 1, 101);

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    link_open(&env, &open, &owner, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    asked = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &l.claim);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &open);
    quiesce(&env);
    CHECK(!cover_parked(&env), "nothing is parked for a cover");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == asked,
          "the unlock and the close ask the backend for nothing");
    backdate_idle(&env, 10 * 30);
    chimera_vfs_state_reap_idle(env.vfs->vfs_state, 30);
    WAIT_FOR(env.evpl, token_held() == 0, "the token to drop");
    env_close(&env);
} /* test_releasing_range_and_open_claims_asks_the_backend_for_nothing */

static void
test_lock_on_a_backend_without_a_token_projects_nothing_new(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct lock_try            l;

    fprintf(stderr, "\ntest_lock_on_a_backend_without_a_token_projects_nothing_new\n");
    arb_reset();
    env_open(&env, CAPS_TOKEN);
    init_nfs_owner(&owner, 1, 101);

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_GRANTED, "the lock is granted");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == 1, "its range request went out at once");
    CHECK(!cover_parked(&env), "nothing is parked for a cover");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "no token was asked for");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &l.claim);
    env_close(&env);
} /* test_lock_on_a_backend_without_a_token_projects_nothing_new */

/* ---- two nodes: what a write open, a quiet open and a plain backend do ---- */

static int
backend_calls(void)
{
    int n;

    evpl_mutex_lock(&arb.lock);
    n = arb.op_lookups + arb.op_getattrs + arb.op_writes;
    evpl_mutex_unlock(&arb.lock);
    return n;
} /* backend_calls */

static int
file_states(struct env *env)
{
    int n = 0, b;

    for (b = 0; b < CHIMERA_VFS_STATE_NUM_SHARDS; b++) {
        struct chimera_vfs_state_shard *shard = &env->vfs->vfs_state->shards[b];

        evpl_mutex_lock(&shard->lock);
        n += shard->count;
        evpl_mutex_unlock(&shard->lock);
    }
    return n;
} /* file_states */

/* Node a holds a read delegation, so its token holds R.  A write open
 * through node b asks for W: the backend recalls a, a's delegation is told
 * to break, and nothing was written.  Once a gives the delegation back, b's
 * wait ends and its token holds W. */
static void
test_a_write_open_on_b_recalls_the_read_delegation_on_a_with_no_write(void)
{
    struct env                 a, b;
    struct chimera_claim_owner ca, cb;
    struct chimera_vfs_claim   da, open_w;
    struct deleg_probe         probe;
    struct rec                 ra;
    struct cw_result           cw = { 0 };

    fprintf(stderr, "\ntest_a_write_open_on_b_recalls_the_read_delegation_on_a_with_no_write\n");
    arb_reset();
    env_open(&a, CAPS_RECORD);
    env_open(&b, CAPS_RECORD);
    b.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&ca, 1, 101);
    init_nfs_owner(&cb, 2, 202);

    take_delegation_with_probe(&a, &da, &ca, false, &probe);
    rec_ask(&a, &da, &ra);
    wait_rec(&ra);
    CHECK(ra.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "node a holds the read delegation's record");
    WAIT_FOR(NULL, arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == CHIMERA_CLAIM_R,
             "node a's token to hold R");

    link_open(&b, &open_w, &cb, CHIMERA_CLAIM_W);
    cw_start(&b, &cw, CHIMERA_CLAIM_W, CHIMERA_VFS_COVER_UNBOUNDED);

    WAIT_FOR(NULL, arb_recalls_against(0) >= 1, "the backend to recall node a");
    WAIT_FOR(a.evpl, atomic_load(&probe.breaks) >= 1, "node a's delegation to be told to break");
    CHECK(!atomic_load(&cw.fired), "the open waits while the delegation is out");
    CHECK(arb.op_writes == 0, "nothing was written");

    chimera_vfs_claim_release(a.vfs->vfs_state, a.file, &da);
    cover_drain(&b, &cw);
    CHECK(cw.result == CHIMERA_VFS_OK, "the open's wait ends OK once a gave the delegation back");
    CHECK((arb_used_held(1, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "node b's token holds W");
    CHECK(arb.op_writes == 0, "still nothing was written");

    chimera_vfs_claim_release(b.vfs->vfs_state, b.file, &open_w);
    env_close(&b);
    env_close(&a);
} /* test_a_write_open_on_b_recalls_the_read_delegation_on_a_with_no_write */

/* Node b holds an open for R and W and goes quiet for ten times the idle
 * time.  Its bits stay in the token, so a read delegation on node a is
 * not granted. */
static void
test_a_quiet_open_on_b_keeps_its_bit_past_idle_against_a_delegation_on_a(void)
{
    struct env                 a, b;
    struct chimera_claim_owner ca, cb;
    struct chimera_vfs_claim   open_rw, da;
    struct rec                 ra;
    int                        i;

    fprintf(stderr, "\ntest_a_quiet_open_on_b_keeps_its_bit_past_idle_against_a_delegation_on_a\n");
    arb_reset();
    env_open(&b, CAPS_RECORD);
    b.vfs->vfs_state->implicit_idle_ms = 30;
    init_nfs_owner(&cb, 2, 202);
    link_open(&b, &open_rw, &cb, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    WAIT_FOR(NULL, arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "node b's token to hold the open's bits");
    WAIT_FOR(b.evpl, file_settled(&b), "the service step to go idle");

    backdate_idle(&b, 10 * 30);
    for (i = 0; i < 3; i++) {
        chimera_vfs_state_reap_idle(b.vfs->vfs_state, 30);
        WAIT_FOR(b.evpl, file_settled(&b), "the service step to go idle");
    }
    quiesce(&b);
    CHECK(arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
          "the quiet open still holds R and W");

    env_open(&a, CAPS_RECORD);
    init_nfs_owner(&ca, 1, 101);
    take_delegation(&a, &da, &ca, false);
    rec_ask(&a, &da, &ra);
    wait_rec(&ra);
    CHECK(ra.outcome != CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "a's read delegation is not granted");
    CHECK(da.backend_token == 0, "and holds no record");
    CHECK(arb_recalls_against(0) >= 1, "the backend recalled node b instead");

    /* A recall is answered by giving the token back and asking again for the
     * bits the open needs, so for a moment there is no token. */
    WAIT_FOR(b.evpl, arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) ==
             (CHIMERA_CLAIM_R | CHIMERA_CLAIM_W),
             "the open's bits to be in node b's token after the recall");

    chimera_vfs_claim_release(a.vfs->vfs_state, a.file, &da);
    env_close(&a);
    chimera_vfs_claim_release(b.vfs->vfs_state, b.file, &open_rw);
    env_close(&b);
} /* test_a_quiet_open_on_b_keeps_its_bit_past_idle_against_a_delegation_on_a */

/* One backend with no token, then one that keeps a token but no record:
 * an open claim, a cover wait, a range claim and the gate cost nothing. */
static void
no_token_pays_nothing(
    uint64_t    caps,
    const char *label)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct chimera_vfs_claim   open_claim;
    struct lock_try            l;
    struct cw_result           cw = { 0 };
    int                        active, calls, states;

    fprintf(stderr, "\ntest_a_backend_without_a_token_pays_nothing_for_opens_and_ranges (%s)\n", label);
    arb_reset();
    env_open(&env, caps);
    init_nfs_owner(&owner, 1, 101);

    active = env.thread->num_active_requests;
    calls  = backend_calls();
    states = file_states(&env);

    link_open(&env, &open_claim, &owner, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);

    chimera_vfs_cover_wait(env.thread, &env.cred, env.dir_fh, env.dir_fh_len,
                           chimera_vfs_hash(env.dir_fh, env.dir_fh_len), CHIMERA_CLAIM_W,
                           CHIMERA_VFS_COVER_BOUND_MS, cw_done, &cw);
    CHECK(atomic_load(&cw.fired) && cw.result == CHIMERA_VFS_OK, "the cover wait ran inline and passed");

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the range claim to be answered");
    CHECK(l.result == CHIMERA_CLAIM_GRANTED, "the range claim is granted");

    CHECK(!chimera_vfs_backend_has_token(env.thread, env.dir_fh, env.dir_fh_len),
          "the gate says there is no token");
    quiesce(&env);

    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "no token was asked for");
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RECORD) == 0, "no record was asked for");
    CHECK(backend_calls() == calls, "no backend call was made");
    CHECK(env.thread->num_active_requests == active, "no request was allocated");
    CHECK(file_states(&env) == states, "the state table did not grow");
    CHECK(chimera_vfs_state_get(env.vfs->vfs_state, env.dir_fh, env.dir_fh_len,
                                chimera_vfs_hash(env.dir_fh, env.dir_fh_len), false) == NULL,
          "no file state was made for the handle that was waited on");
    CHECK(!cover_parked(&env), "nothing is parked");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &l.claim);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &open_claim);
    quiesce(&env);
    CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == 0, "still no token after the releases");
    env_close(&env);
} /* no_token_pays_nothing */

static void
test_a_backend_without_a_token_pays_nothing_for_opens_and_ranges(void)
{
    no_token_pays_nothing(CAPS_SHARED_ONLY, "no token");
    no_token_pays_nothing(CAPS_TOKEN, "token without a record, cache mode local");
} /* test_a_backend_without_a_token_pays_nothing_for_opens_and_ranges */

/* ---- waited share releases and shrinks --------------------------------- */

/* memfs with claim sessions and share records, without an aggregate token:
 * every share acquire is projected, while the OPEN cover wait stays off so
 * these tests can drive the share path directly. */
#define CAPS_SHARE          ((vfs_memfs.capabilities & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_AGGREGATE) | \
                             CHIMERA_VFS_CAP_CLAIM_SESSION | CHIMERA_VFS_CAP_CLAIM_SHARE)

#define PAST_FIRST_RETRY_MS 1500

/* Run the test thread's loop for `ms`: for checks that something does not
 * happen. */
static void
run_for_ms(
    struct env *env,
    uint64_t    ms)
{
    uint64_t t0 = mono_ms();

    while (mono_ms() - t0 < ms) {
        evpl_continue(env->evpl);
    }
} /* run_for_ms */

static void
count_done(void *private_data)
{
    atomic_fetch_add((_Atomic int *) private_data, 1);
} /* count_done */

static void
waited_outcome_cb(
    uint8_t outcome,
    void   *private_data)
{
    *(int *) private_data = outcome;
} /* waited_outcome_cb */

/* A linked share claim of claim session 7 that denies write. */
static void
waited_claim_link(
    struct env               *env,
    struct chimera_vfs_claim *claim)
{
    struct chimera_claim_owner owner;

    memset(&owner, 0, sizeof(owner));
    owner.proto      = CHIMERA_CLAIM_PROTO_NFSV4;
    owner.client_key = 0x7777;
    owner.owner_lo   = 1;
    chimera_vfs_claim_init_nfs4_open(claim, CHIMERA_CLAIM_R, CHIMERA_CLAIM_W,
                                     &owner);
    claim->record_session_id = 7;
    CHECK(chimera_vfs_claim_try_acquire(env->vfs->vfs_state, env->file, claim,
                                        NULL) == CHIMERA_CLAIM_GRANTED,
          "the share claim links");
} /* waited_claim_link */

/* The same with its record at the backend. */
static void
waited_claim_open(
    struct env               *env,
    struct chimera_vfs_claim *claim)
{
    int outcome = -1;

    waited_claim_link(env, claim);
    chimera_vfs_claim_share_acquire(env->thread, env->vfs->vfs_state, env->file,
                                    claim, waited_outcome_cb, &outcome);
    WAIT_FOR(env->evpl, outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED,
             "the share record");
} /* waited_claim_open */

static void
test_waited_share_release_and_shrink(void)
{
    struct env                      env;
    struct chimera_vfs_claim        claim;
    struct chimera_vfs_release_wait wait;
    _Atomic int                     fired;

    fprintf(stderr, "\ntest_waited_share_release_and_shrink\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    waited_claim_open(&env, &claim);

    /* A shrink. */
    fired = 0;
    chimera_vfs_release_wait_arm(&wait, count_done, (void *) &fired);
    arb_hold_share_next = 1;
    chimera_vfs_claim_shrink_wait(env.file, &claim, CHIMERA_CLAIM_R, 0, &wait);
    chimera_vfs_release_wait_disarm(&wait);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the shrink to be held back");
    CHECK(fired == 0, "a waited shrink waits for the backend");
    arb_let_share_go();
    WAIT_FOR(env.evpl, fired == 1, "the shrink's waiter");
    CHECK(arb_denied_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
          "and the record is narrower by then");

    /* A release. */
    fired = 0;
    chimera_vfs_release_wait_arm(&wait, count_done, (void *) &fired);
    arb_hold_share_next = 2;
    CHECK(chimera_vfs_claim_release_ranged_wait(env.vfs->vfs_state, env.file,
                                                &claim, &wait),
          "a share release is queued");
    chimera_vfs_release_wait_disarm(&wait);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the release to be held back");
    CHECK(fired == 0, "a waited release waits for the backend");
    arb_let_share_go();
    WAIT_FOR(env.evpl, fired == 1, "the release's waiter");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
          "and the record is gone by then");
    CHECK(fired == 1, "done fired once");

    quiesce(&env);
    env_close(&env);
} /* test_waited_share_release_and_shrink */

/* The waiter is answered by the first attempt, not by the retry. */
static void
test_waited_share_release_that_fails_is_answered_once(void)
{
    struct env                      env;
    struct chimera_vfs_claim        claim;
    struct chimera_vfs_release_wait wait;
    _Atomic int                     fired = 0;

    fprintf(stderr, "\ntest_waited_share_release_that_fails_is_answered_once\n");
    arb_reset();
    setenv("CHIMERA_CLOSE_SWEEP_INTERVAL_MS", "20", 1);
    env_open(&env, CAPS_SHARE);
    waited_claim_open(&env, &claim);

    evpl_mutex_lock(&arb.lock);
    arb.release_fail   = 1;
    arb.release_status = CHIMERA_VFS_EIO;
    evpl_mutex_unlock(&arb.lock);

    chimera_vfs_release_wait_arm(&wait, count_done, (void *) &fired);
    CHECK(chimera_vfs_claim_release_ranged_wait(env.vfs->vfs_state, env.file,
                                                &claim, &wait),
          "a share release is queued");
    chimera_vfs_release_wait_disarm(&wait);
    WAIT_FOR(env.evpl, fired == 1, "the waiter of the failed attempt");
    CHECK(arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 1,
          "answered while the record is still there");
    WAIT_FOR(env.evpl, arb_tokens_held(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == 0,
             "the release to be retried");
    run_for_ms(&env, PAST_FIRST_RETRY_MS);
    CHECK(fired == 1, "the retry does not answer again");

    quiesce(&env);
    env_close(&env);
    unsetenv("CHIMERA_CLOSE_SWEEP_INTERVAL_MS");
} /* test_waited_share_release_that_fails_is_answered_once */

/* A release queued behind its session's widening waits for both. */
static void
test_waited_share_release_behind_an_update(void)
{
    struct env                      env;
    struct chimera_vfs_claim        claim;
    struct chimera_vfs_release_wait wait;
    _Atomic int                     fired   = 0;
    int                             outcome = -1;

    fprintf(stderr, "\ntest_waited_share_release_behind_an_update\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    waited_claim_open(&env, &claim);

    arb_hold_share_next = 1;
    chimera_vfs_claim_share_update(env.thread, env.vfs->vfs_state, env.file, &claim,
                                   CHIMERA_CLAIM_R | CHIMERA_CLAIM_W,
                                   CHIMERA_CLAIM_W, waited_outcome_cb, &outcome);
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the update to be held back");

    chimera_vfs_release_wait_arm(&wait, count_done, (void *) &fired);
    CHECK(chimera_vfs_claim_release_ranged_wait(env.vfs->vfs_state, env.file,
                                                &claim, &wait),
          "a share release is queued");
    chimera_vfs_release_wait_disarm(&wait);
    run_for_ms(&env, 100);
    CHECK(fired == 0, "the release waits behind the update");

    arb_hold_share_next = 2;
    arb_let_share_go();
    WAIT_FOR(env.evpl, arb_held_share != NULL, "the release to be held back");
    CHECK(fired == 0, "and then for the backend");
    arb_let_share_go();
    WAIT_FOR(env.evpl, fired == 1, "the release's waiter");
    WAIT_FOR(env.evpl, outcome != -1, "the update's callback");

    quiesce(&env);
    env_close(&env);
} /* test_waited_share_release_behind_an_update */

/* With no record at the backend there is nothing to wait for. */
static void
test_waited_change_without_a_record_fires_at_disarm(void)
{
    struct env                      env;
    struct chimera_vfs_claim        claim;
    struct chimera_vfs_release_wait wait;
    _Atomic int                     fired = 0;

    fprintf(stderr, "\ntest_waited_change_without_a_record_fires_at_disarm\n");
    arb_reset();
    env_open(&env, CAPS_SHARE);
    waited_claim_link(&env, &claim);

    chimera_vfs_release_wait_arm(&wait, count_done, (void *) &fired);
    chimera_vfs_claim_shrink_wait(env.file, &claim, CHIMERA_CLAIM_R, 0, &wait);
    CHECK(!chimera_vfs_claim_release_ranged_wait(env.vfs->vfs_state, env.file,
                                                 &claim, &wait),
          "nothing is queued");
    CHECK(fired == 0, "not before the disarm");
    chimera_vfs_release_wait_disarm(&wait);
    CHECK(fired == 1, "at the disarm");

    quiesce(&env);
    env_close(&env);
} /* test_waited_change_without_a_record_fires_at_disarm */

/* ---- claim request and range metrics ------------------------------------ */

static bool
has_label(
    const char *line,
    const char *value)
{
    char quoted[64];

    snprintf(quoted, sizeof(quoted), "=\"%s\"", value);
    return strstr(line, quoted) != NULL;
} /* has_label */

/* The value of a scraped series: the sum of the lines of metric `name` that
 * carry both label values (NULL: any). */
static uint64_t
scraped(
    struct env *env,
    const char *name,
    const char *label1,
    const char *label2)
{
    static char buf[4 * 1024 * 1024];
    char       *line, *end;
    size_t      namelen = strlen(name);
    uint64_t    sum     = 0;
    int         len;

    len = prometheus_metrics_scrape(env->metrics, buf, sizeof(buf) - 1);
    assert(len > 0 && len < (int) sizeof(buf));
    buf[len] = '\0';

    for (line = buf; line && *line; line = end ? end + 1 : NULL) {
        end = strchr(line, '\n');
        if (end) {
            *end = '\0';
        }
        if (strncmp(line, name, namelen) != 0 ||
            (line[namelen] != '{' && line[namelen] != ' ') ||
            (label1 && !has_label(line, label1)) ||
            (label2 && !has_label(line, label2))) {
            continue;
        }
        sum += strtoull(strrchr(line, ' ') + 1, NULL, 10);
    }
    return sum;
} /* scraped */

static void
claim_ask(
    struct env *env,
    uint8_t     klass,
    uint8_t     flags,
    uint64_t    client)
{
    struct chimera_claim_owner owner;
    struct bk                  b;
    uint8_t                    used = CHIMERA_CLAIM_R;

    if (klass == CHIMERA_VFS_CLAIM_KLASS_RECORD) {
        used |= CHIMERA_CLAIM_CR;
    }
    init_nfs_owner(&owner, client, 100 + client);
    memset(&b, 0, sizeof(b));
    chimera_vfs_claim_acquire_backend(env->thread, env->fh, env->fh_len,
                                      chimera_vfs_hash(env->fh, env->fh_len),
                                      klass, used, 0, 0, flags, SEEK_SET, 0, 100,
                                      &owner, 0, NULL, NULL, NULL, bk_acquire_cb, &b);
    assert(b.fired);
} /* claim_ask */

static const uint8_t     metric_klass[] = {
    CHIMERA_VFS_CLAIM_KLASS_SHARE,
    CHIMERA_VFS_CLAIM_KLASS_RANGE,
    CHIMERA_VFS_CLAIM_KLASS_RECORD,
};

/* The kind label each of those is counted under. */
static const char *const metric_label[] = {
    "share",
    "range",
    "delegation",
};

static uint64_t
requests(
    struct env *env,
    const char *kind,
    const char *result)
{
    return scraped(env, "chimera_vfs_claim_requests_total", kind, result);
} /* requests */

static uint64_t
request_samples(
    struct env *env,
    const char *kind)
{
    return scraped(env, "chimera_vfs_claim_duration_nanoseconds_count", kind, NULL);
} /* request_samples */

static void
test_claim_requests_are_counted_and_timed(void)
{
    struct env env;
    uint64_t   client = 1;
    int        k, i;

    fprintf(stderr, "\ntest_claim_requests_are_counted_and_timed\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CHIMERA_VFS_CAP_CLAIM_SHARE);

    for (k = 0; k < 3; k++) {
        uint8_t     klass = metric_klass[k];
        const char *kind  = metric_label[k];
        int         asked = arb_acquires(0, klass);

        CHECK(requests(&env, kind, NULL) == 0 && request_samples(&env, kind) == 0,
              "nothing is counted before a request");

        for (i = 0; i < 3; i++) {
            claim_ask(&env, klass, 0, client++);
        }
        arb.refuse = 1 << klass;
        for (i = 0; i < 2; i++) {
            claim_ask(&env, klass, 0, client++);
        }
        arb.refuse  = 0;
        arb.wait_on = 1 << klass;
        claim_ask(&env, klass, 0, client++);
        arb.wait_on     = 0;
        arb.fail        = 1 << klass;
        arb.fail_status = CHIMERA_VFS_EIO;
        claim_ask(&env, klass, 0, client++);
        arb.fail_status = CHIMERA_VFS_EACCES;
        claim_ask(&env, klass, 0, client++);
        arb.fail_status = CHIMERA_VFS_ERETRY;
        claim_ask(&env, klass, 0, client++);
        arb.fail = 0;

        CHECK(requests(&env, kind, "granted") == 3, "three grants");
        /* Access denied is a refusal, except for a range, where the backend
         * refuses with a successful answer. */
        int denied = klass != CHIMERA_VFS_CLAIM_KLASS_RANGE;

        CHECK(requests(&env, kind, "refused") == 2 + denied,
              "conflicts, and access denied, are refusals");
        CHECK(requests(&env, kind, "waiting") == 2,
              "a wait and a retry are waits");
        CHECK(requests(&env, kind, "failed") == 2 - denied, "the rest are failures");
        CHECK(request_samples(&env, kind) == 9, "every one is timed");
        CHECK(arb_acquires(0, klass) - asked == 9, "as many as the backend saw");
    }

    /* A test takes nothing and the token is not a claim request. */
    {
        uint64_t total   = requests(&env, NULL, NULL);
        uint64_t samples = request_samples(&env, NULL);
        int      shares  = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE);
        int      ranges  = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE);
        int      tokens  = arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE);

        claim_ask(&env, CHIMERA_VFS_CLAIM_KLASS_SHARE, CHIMERA_VFS_CLAIM_TEST, client++);
        claim_ask(&env, CHIMERA_VFS_CLAIM_KLASS_RANGE, CHIMERA_VFS_CLAIM_TEST, client++);
        claim_ask(&env, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 0, client++);
        CHECK(arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_SHARE) == shares + 1 &&
              arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_RANGE) == ranges + 1 &&
              arb_acquires(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == tokens + 1,
              "the backend saw the tests and the token request");
        CHECK(requests(&env, NULL, NULL) == total && request_samples(&env, NULL) == samples,
              "none of them is counted or timed");
    }
    env_close(&env);
} /* test_claim_requests_are_counted_and_timed */

static uint64_t
ranges_held(struct env *env)
{
    int64_t n = chimera_vfs_claim_metrics_ranges_held(env->vfs->vfs_state);

    assert(n >= 0);
    if (env->vfs->vfs_state->claim_metrics) {
        assert(scraped(env, "chimera_vfs_claim_ranges_held", NULL, NULL) == (uint64_t) n);
    }
    return n;
} /* ranges_held */

static void
test_held_ranges_are_counted(void)
{
    struct env                 env;
    struct chimera_claim_owner owner;
    struct lock_try            l;
    struct chimera_vfs_claim   spare[2];
    struct chimera_vfs_claim  *spares[2] = { &spare[0], &spare[1] };
    int                        used      = 0;

    fprintf(stderr, "\ntest_held_ranges_are_counted\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    init_nfs_owner(&owner, 1, 101);
    CHECK(ranges_held(&env) == 0, "no range is held at the start");

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_GRANTED && ranges_held(&env) == 1,
          "a granted lock is held");
    CHECK(requests(&env, "range", "granted") == 1,
          "and its request is counted as granted");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &l.claim);
    CHECK(ranges_held(&env) == 0, "and not after the unlock");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &l.claim);
    CHECK(ranges_held(&env) == 0, "releasing it again counts nothing");

    arb.refuse = 1 << CHIMERA_VFS_CLAIM_KLASS_RANGE;
    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_DENIED && ranges_held(&env) == 0,
          "a lock the backend refuses is rolled back");
    CHECK(requests(&env, "range", "refused") == 1,
          "and its request is counted as refused");
    arb.refuse = 0;

    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_GRANTED, "the lock is granted again");
    chimera_vfs_claim_range_replace(env.vfs->vfs_state, env.file, &owner, NULL,
                                    40, 20, 0, spares, 2, &used, NULL, NULL);
    CHECK(used == 2 && file_ranges(&env) == 2 && ranges_held(&env) == 2,
          "an unlock in the middle leaves two ranges held");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &spare[0]);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &spare[1]);
    CHECK(file_ranges(&env) == 0 && ranges_held(&env) == 0, "and then none");
    env_close(&env);
} /* test_held_ranges_are_counted */

/* With metrics off the claim core and the thread hold no instances.  A whole
 * VFS cannot be brought up without metrics here, so take the claim ones away. */
static void
test_claim_metrics_off(void)
{
    struct env                        env;
    struct chimera_claim_owner        owner;
    struct lock_try                   l;
    struct chimera_vfs_thread_metrics saved;
    struct chimera_vfs_claim_metrics *cm;
    int                               k;

    fprintf(stderr, "\ntest_claim_metrics_off\n");
    arb_reset();
    env_open(&env, CAPS_RECORD | CHIMERA_VFS_CAP_CLAIM_SHARE);
    init_nfs_owner(&owner, 1, 101);

    cm                                = env.vfs->vfs_state->claim_metrics;
    env.vfs->vfs_state->claim_metrics = NULL;
    saved                             = env.thread->metrics;
    memset(env.thread->metrics.claim_requests, 0, sizeof(saved.claim_requests));
    memset(env.thread->metrics.claim_duration, 0, sizeof(saved.claim_duration));

    for (k = 0; k < 3; k++) {
        claim_ask(&env, metric_klass[k], 0, 10 + k);
    }
    lock_try_start(&env, &l, &owner, true, false);
    WAIT_FOR(env.evpl, atomic_load(&l.fired), "the lock to be answered");
    CHECK(l.result == CHIMERA_CLAIM_GRANTED && ranges_held(&env) == 0,
          "claims work with metrics off");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &l.claim);

    env.thread->metrics               = saved;
    env.vfs->vfs_state->claim_metrics = cm;
    CHECK(requests(&env, NULL, NULL) == 0 && request_samples(&env, NULL) == 0 &&
          ranges_held(&env) == 0, "and nothing was counted");
    env_close(&env);
} /* test_claim_metrics_off */

/* A refused read record does not stick: once the writer is gone the next ask
 * is granted and the token gives the write bit back. */
static void
test_a_read_delegation_is_granted_once_the_writer_is_gone(void)
{
    struct env                 env;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   op, d1, d2;
    struct rec                 r1, r2;

    fprintf(stderr, "\ntest_a_read_delegation_is_granted_once_the_writer_is_gone\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);

    link_open(&env, &op, &c1, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1,
                    "the write open asks for the write token");

    take_delegation(&env, &d1, &c1, false);
    rec_ask(&env, &d1, &r1);
    wait_rec(&r1);
    CHECK(r1.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the first read record is refused");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "the token keeps the write bit");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d1);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &op);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    take_delegation(&env, &d2, &c1, false);
    rec_ask(&env, &d2, &r2);
    wait_rec(&r2);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(r2.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the next read record is granted");
    CHECK(arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) == CHIMERA_CLAIM_R,
          "the token gave the write bit back");
    CHECK(atomic_load(&r1.answers) == 1 && atomic_load(&r2.answers) == 1,
          "each record was answered once");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &d2);
    wait_no_records(0);
    env_close(&env);
} /* test_a_read_delegation_is_granted_once_the_writer_is_gone */

/* A change made inside one service step, after the step has looked at the
 * parked records and before it decides about the token.  The step runs the
 * break callback of a recalled record there. */
struct step_hook {
    struct deleg_probe          probe; /* first: the claim's cb_private */
    struct env                 *env;
    struct chimera_claim_owner *owner;
    struct chimera_vfs_claim    open;
    bool                        cover; /* a metadata cover, not an open */
    _Atomic int                 ran;
};

static void
step_hook_break_cb(
    struct chimera_vfs_claim *claim,
    uint8_t                   step,
    void                     *private_data)
{
    struct step_hook *h = private_data;

    (void) claim;
    (void) step;

    if (h->cover) {
        /* What a covered metadata operation does: it counts itself in and
         * does not re-evaluate the file. */
        evpl_mutex_lock(&h->env->file->lock);
        h->env->file->meta_w_inflight++;
        evpl_mutex_unlock(&h->env->file->lock);
    } else {
        link_open(h->env, &h->open, h->owner, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    }
    atomic_fetch_add(&h->ran, 1);
} /* step_hook_break_cb */

static void
run_write_wanted_inside_the_step(bool cover)
{
    struct env                 env;
    struct blocker             blk;
    struct chimera_claim_owner c1;
    struct chimera_vfs_claim   bystander, writer, dr;
    struct step_hook           hook;
    struct rec                 rb, r;

    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);
    memset(&hook, 0, sizeof(hook));

    /* A read delegation that holds a record: recalling it gets code of this
     * test run inside the step. */
    take_delegation_with_probe(&env, &bystander, &c1, false, &hook.probe);
    hook.env           = &env;
    hook.owner         = &c1;
    hook.cover         = cover;
    bystander.break_cb = step_hook_break_cb;
    rec_ask(&env, &bystander, &rb);
    wait_rec(&rb);
    CHECK(rb.outcome == CHIMERA_VFS_CLAIM_OUTCOME_GRANTED, "the bystander has its record");

    /* Leave the token holding the write bit with nothing that needs it. */
    link_open(&env, &writer, &c1, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 2,
                    "the token takes the write bit");
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &writer);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");

    /* Queue the record recall and the read record for the same step. */
    block_service_thread(&env, &blk);
    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_RECORD, 0);
    take_delegation(&env, &dr, &c1, false);
    rec_ask(&env, &dr, &r);
    CHECK(!atomic_load(&r.fired), "the record waits: nothing needs the write bit yet");
    unblock_service_thread(&blk);

    wait_rec(&r);
    CHECK(atomic_load(&hook.ran) == 1, "the change landed inside the step");
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the read record is refused");
    WAIT_FOR(NULL, file_settled(&env), "the service queue to drain");
    CHECK(atomic_load(&r.answers) == 1, "the record was answered once");
    CHECK(dr.backend_token == 0, "no record token was attached");
    CHECK((arb_used_held(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE) & CHIMERA_CLAIM_W) != 0,
          "the token keeps the write bit");
    CHECK(env.file->bl_record_head == NULL, "nothing is left parked");
    CHECK(!step_queued(&env), "no step is left queued");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &bystander);
    if (cover) {
        evpl_mutex_lock(&env.file->lock);
        env.file->meta_w_inflight--;
        evpl_mutex_unlock(&env.file->lock);
        chimera_vfs_claim_backend_reeval(env.vfs->vfs_state, env.file);
    } else {
        chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &hook.open);
    }
    wait_no_records(0);
    env_close(&env);
} /* run_write_wanted_inside_the_step */

static void
test_a_record_is_refused_when_an_open_takes_write_inside_the_step(void)
{
    fprintf(stderr, "\ntest_a_record_is_refused_when_an_open_takes_write_inside_the_step\n");
    run_write_wanted_inside_the_step(false);
} /* test_a_record_is_refused_when_an_open_takes_write_inside_the_step */

static void
test_a_record_is_refused_when_a_cover_takes_write_inside_the_step(void)
{
    fprintf(stderr, "\ntest_a_record_is_refused_when_a_cover_takes_write_inside_the_step\n");
    run_write_wanted_inside_the_step(true);
} /* test_a_record_is_refused_when_a_cover_takes_write_inside_the_step */

/* A recall that cannot drain, because an open denies something, must not keep
 * a read record parked once something needs the write bit. */
static void
test_a_parked_read_record_is_refused_while_a_recall_cannot_drain(void)
{
    struct env                        env;
    struct chimera_claim_owner        c1;
    struct chimera_vfs_claim          reader, writer, dr;
    struct chimera_vfs_claim_conflict conflict;
    struct rec                        r;

    fprintf(stderr, "\ntest_a_parked_read_record_is_refused_while_a_recall_cannot_drain\n");
    arb_reset();
    env_open(&env, CAPS_RECORD);
    env.vfs->vfs_state->implicit_idle_ms = 3600 * 1000;
    init_nfs_owner(&c1, 1, 11);

    chimera_vfs_claim_init_nfs4_open(&reader, CHIMERA_CLAIM_R, CHIMERA_CLAIM_D, &c1);
    CHECK(chimera_vfs_claim_try_acquire(env.vfs->vfs_state, env.file, &reader,
                                        &conflict) == CHIMERA_CLAIM_GRANTED,
          "the read open that denies delete is granted locally");
    settle_acquires(&env, 0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, 1,
                    "the read open asks for the read token");

    arb_recall(0, CHIMERA_VFS_CLAIM_KLASS_AGGREGATE, CHIMERA_CLAIM_R);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(env.file->bl_state == CHIMERA_VFS_BL_RECALLING, "the recall does not drain");

    take_delegation(&env, &dr, &c1, false);
    rec_ask(&env, &dr, &r);
    WAIT_FOR(NULL, file_settled(&env), "the service step to go idle");
    CHECK(!atomic_load(&r.fired), "the record waits for the recall");

    link_open(&env, &writer, &c1, CHIMERA_CLAIM_R | CHIMERA_CLAIM_W);
    wait_rec(&r);
    CHECK(r.outcome == CHIMERA_VFS_CLAIM_OUTCOME_REFUSED, "the read record is refused");
    CHECK(atomic_load(&r.answers) == 1, "the record was answered once");

    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &dr);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &writer);
    chimera_vfs_claim_release(env.vfs->vfs_state, env.file, &reader);
    env_close(&env);
} /* test_a_parked_read_record_is_refused_while_a_recall_cannot_drain */

int
main(
    int    argc,
    char **argv)
{
    chimera_log_init();

    test_record_request_reaches_the_module();
    test_claim_requests_are_counted_and_timed();
    test_held_ranges_are_counted();
    test_claim_metrics_off();
    test_reclaim_done_reaches_the_module();
    test_cache_mode();
    test_token_asked_only_when_more_bits_are_needed();
    test_record_grant_and_release(CAPS_RECORD, "all capabilities");
    test_record_grant_and_release(CAPS_RECORD & ~(uint64_t) CHIMERA_VFS_CAP_CLAIM_RANGE,
                                  "no range capability");
    test_record_without_a_record_backend_is_refused();
    test_record_for_a_released_claim_is_given_back();
    test_record_for_an_unlinked_claim_is_refused();
    test_record_without_data_bits_is_refused();
    test_waiting_on_the_record_itself();
    test_reclaim_asks_the_record_before_the_token();
    test_reclaim_refused_takes_the_token_as_usual();
    test_reclaim_waiting_asks_for_no_token();
    test_reclaim_granted_for_a_breaking_claim_is_given_back_once();
    test_recall_arm_starts_the_clock();
    test_recall_arm_on_a_breaking_claim_keeps_the_deadline();
    test_a_conflicting_claim_waits_out_a_recall_armed_in_grace();
    test_a_break_that_is_not_a_backend_recall_ignores_grace();
    test_a_conflicting_claim_waits_on_an_armed_claim_until_it_is_released();
    test_the_sweep_revokes_an_armed_claim_after_the_deadline();
    test_an_unlink_waits_out_a_recall_armed_in_grace();
    test_a_full_break_waits_out_a_recall_armed_in_grace();
    test_a_plain_write_waits_out_a_recall_armed_in_grace();
    test_release_of_a_granted_record_keeps_the_claim_linked();
    test_thread_call_runs_on_the_owning_thread();
    test_cache_grant_is_declined_on_a_record_backend();
    test_revoke_releases_the_record_once();
    test_keep_leaves_the_record_at_the_backend();
    test_waiting_for_a_recall();
    test_the_second_request_is_granted_after_the_recall();
    test_refused_for_good();
    test_refused_escalation_keeps_the_hold();
    test_a_flushed_record_release_keeps_its_klass();
    test_a_drained_record_release_keeps_its_klass();
    test_a_record_is_decided_on_the_service_thread_and_answered_on_the_asking_thread();
    test_a_parked_record_whose_claim_is_revoked_is_refused();
    test_a_parked_record_whose_claim_is_released_is_refused();
    test_thread_destroy_runs_the_calls_still_queued();
    test_a_record_recall_breaks_the_holding_delegation();
    test_a_recall_before_the_record_is_attached_is_held();
    test_a_recall_of_a_released_record_is_dropped();
    test_a_recall_of_a_dead_clients_delegation_revokes_at_once();
    test_a_record_recall_pins_and_unpins_the_holder();
    test_a_dead_holder_is_pinned_across_its_revoke_callback();
    test_a_recall_of_a_holder_that_is_going_away_is_left_to_its_release();
    test_recall_expired_needs_a_backend_recall_a_break_and_a_passed_deadline();
    test_revoke_if_expired_revokes_once_and_the_record_goes_back_once();
    test_revoke_if_expired_ignores_a_claim_that_is_no_longer_linked();
    test_the_revoke_tests_again_under_the_lock();
    test_a_claim_released_before_the_break_is_not_broken();
    test_a_claim_release_after_a_cover_keeps_the_idle_hold();
    test_a_cover_in_flight_keeps_the_token_against_a_recall_and_the_reaper();
    test_cover_wait_r_grants_and_stamps_idle();
    test_cover_wait_on_an_unprobed_file_resolves_before_deciding();
    test_cover_wait_w_hold_keeps_w_until_release();
    test_cover_bound_ends_with_eretry();
    test_cover_bound_keeps_the_want_while_another_request_is_parked();
    test_a_give_up_leaves_only_what_the_other_ticket_needs();
    test_a_give_up_does_not_make_the_backend_ask_for_its_bit();
    test_a_give_up_keeps_a_bit_another_ticket_shares();
    test_cover_eretry_keeps_the_acquire_and_the_grant_for_the_retry();
    test_cover_grant_after_the_bound_is_released_by_idle();
    test_cover_wait_refused_is_eacces();
    test_cold_refused_unbounded_wait_answers_eacces_once();
    test_cold_refused_bounded_wait_answers_eacces_not_eretry();
    test_cold_failed_ask_answers_the_modules_error();
    test_cold_ask_that_asks_for_a_retry_answers_eretry();
    test_plain_io_on_a_cold_refused_file_is_answered_once();
    test_a_second_waiter_inside_the_window_is_answered_at_once();
    test_several_parked_waiters_are_all_answered_by_one_refusal();
    test_a_held_claim_on_a_refused_cold_file_does_not_ask_again();
    test_a_sweep_with_no_waiter_does_not_ask_again_after_the_window();
    test_a_new_waiter_after_the_window_asks_again();
    test_a_plain_aggregate_refusal_does_not_expire_or_forward_the_module_status();
    test_a_refused_escalation_heals_without_a_recall();
    test_a_refusal_after_a_waiters_bound_leaves_no_want();
    test_cover_wait_on_a_directory_is_inline_and_free();
    test_cover_wait_on_an_unknown_type_waits();
    test_cover_wait_escalation_keeps_the_held_cover();
    test_a_recall_during_an_escalation_is_not_dropped();
    test_cover_wait_deny_escalation_lets_only_a_read_need_through();
    test_cover_wait_first_acquire_covers_nothing();
    test_cover_wait_refused_escalation_keeps_the_held_cover();
    test_cover_wait_no_token_is_inline_and_free();
    test_cover_wait_for_claim_covers_like_the_wait_with_a_handle();
    test_regular_file_getattr_takes_r_on_a_cold_file();
    test_getattr_on_a_warm_token_takes_no_acquire();
    test_getattr_during_a_w_recall_passes_with_r_held();
    test_getattr_waits_when_r_is_being_recalled();
    test_the_record_acquire_carries_the_client_session();
    test_a_partial_release_keeps_the_retained_token();
    test_a_read_delegation_downgrades_a_write_token();
    test_a_read_delegation_is_refused_while_an_open_writes();
    test_a_parked_read_record_is_refused_when_an_open_takes_write();
    test_a_read_record_is_refused_when_write_returns_during_a_downgrade();
    test_a_read_delegation_is_granted_once_the_writer_is_gone();
    test_a_record_is_refused_when_an_open_takes_write_inside_the_step();
    test_a_record_is_refused_when_a_cover_takes_write_inside_the_step();
    test_a_parked_read_record_is_refused_while_a_recall_cannot_drain();
    test_a_write_after_a_partial_release_escalates_the_kept_token();
    test_a_record_parked_across_a_partial_release_is_woken();
    test_teardown_frees_a_recall_still_queued();
    test_the_write_row_for_own_delegations();
    test_own_write_recalls_own_read_delegation();
    test_own_write_leaves_own_read_delegation_without_records();
    test_own_write_leaves_own_write_delegation();
    test_a_truncate_takes_w_and_releases_at_once();
    test_a_mode_change_takes_w_and_releases_at_once();
    test_remove_by_name_takes_w_and_releases_at_once();
    test_remove_with_a_handle_takes_w_and_releases_at_once();
    test_remove_without_recall_takes_w_and_releases_at_once();
    test_rename_takes_w_on_the_source_and_releases_at_once();
    test_rename_takes_w_on_the_replaced_file_and_releases_at_once();
    test_link_takes_w_and_releases_at_once();
    test_a_backend_without_a_token_pays_nothing();
    test_an_aggregate_only_backend_pays_nothing();
    test_remove_by_name_costs_one_lookup_more_and_no_getattr();
    test_the_cover_gate_by_type();
    test_a_directory_setattr_makes_no_acquire();
    test_remove_and_rename_of_a_directory_make_no_acquire();
    test_grace_holds_a_backend_recall();
    test_deadline_counts_from_grace_close();
    test_a_grace_before_the_break_has_no_effect();
    test_expiry_with_no_state_uses_the_raw_deadline();
    test_a_linked_open_claim_adds_its_bits_to_the_target();
    test_close_drops_the_open_bits();
    test_share_downgrade_keeps_the_kept_bits();
    test_a_quiet_open_keeps_its_bit_past_idle();
    test_a_range_claim_adds_the_matching_bit();
    test_modes_local_and_none_ignore_open_and_range_bits();
    test_an_upgraded_open_keeps_both_bits_past_idle();
    test_upgrade_then_downgrade_to_write_keeps_write_only();
    test_upgrade_then_downgrade_to_read_drops_write();
    test_close_after_an_upgrade_drops_everything();
    test_widen_of_a_released_claim_does_nothing();
    test_recall_to_nothing_with_an_open_linked();
    test_recall_to_nothing_with_a_range_linked();
    test_an_open_does_not_delay_the_answer_after_the_delegation_drains();
    test_a_retry_refusal_is_asked_again_after_the_window();
    test_a_refused_upgrade_bit_is_asked_again();
    test_another_refusal_status_is_not_asked_again();
    test_a_retry_refusal_is_not_asked_again_once_the_claim_is_gone();
    test_a_second_retry_refusal_is_asked_again_after_its_own_window();

    test_a_shared_lock_waits_for_r_then_projects();
    test_an_exclusive_lock_waits_for_w();
    test_lock_without_cover_rolls_back_and_answers_retry();
    test_a_refused_lock_answers_refused_not_retry();
    test_a_lock_whose_cover_fails_answers_neither_retry_nor_refused();
    test_lock_wait_runs_on_the_caller_thread_not_the_serial_lane();
    test_a_range_lock_keeps_its_bit_past_idle();
    test_releasing_range_and_open_claims_asks_the_backend_for_nothing();
    test_lock_on_a_backend_without_a_token_projects_nothing_new();

    test_a_write_open_on_b_recalls_the_read_delegation_on_a_with_no_write();
    test_a_quiet_open_on_b_keeps_its_bit_past_idle_against_a_delegation_on_a();
    test_a_backend_without_a_token_pays_nothing_for_opens_and_ranges();

    test_a_remove_waits_for_the_delegation_to_come_back();
    test_a_remove_waits_out_a_holder_that_never_answers();
    test_a_rename_waits_for_the_source_delegation_to_come_back();
    test_a_rename_waits_out_a_source_holder_that_never_answers();
    test_a_rename_waits_for_the_replaced_file_delegation_to_come_back();
    test_a_rename_waits_out_a_replaced_file_holder_that_never_answers();

    test_waited_share_release_and_shrink();
    test_waited_share_release_that_fails_is_answered_once();
    test_waited_share_release_behind_an_update();
    test_waited_change_without_a_record_fires_at_disarm();

    fprintf(stderr, "All claim record tests passed!\n");
    return 0;
} /* main */
