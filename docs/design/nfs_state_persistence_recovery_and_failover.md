# NFS State Persistence, Recovery and Fleet Failover

This document describes how the NFS server persists protocol state through the
VFS key-value (KV) store, how that state is recovered after a restart, and how
an NFSv4.1 client fails over from a node that has died to another node in the
same fleet.

NFS stores persistent metadata through the VFS-supplied KV store. VFS routes
opaque KV requests; NFS owns record interpretation, recovery policy, signing,
key lifecycle, wire encoding, export resolution, authorization and responses.

## Summary

A 4.1 session and its reply cache are rebuilt from the KV store on whichever
node the client reconnects to. Two more pieces of state are shared across the
fleet, so that a client can move from a node that has died:

1. **File-handle signing keyring.** Every node loads the same keyring from the
   KV store, so a handle signed by one node verifies on any other.
2. **Client recovery records.** Each node keeps its own record of each client
   it serves, keyed by the client's owner and the node. When a node registers
   a client that is new to it, it searches once for other nodes' records of
   that client and decides in the background whether the client failed over
   from one of them. If that node is dead or has restarted, the registering
   node imports that node's records, opens grace and accepts the client's
   reclaims. A 4.1 session rebuilt from the KV store is decided the same way.

A client that fails over from a dead node keeps its file handles and, apart
from the races described under
[Trade-offs and known limits](#trade-offs-and-known-limits), its right to
reclaim open and lock state. This holds only under the
[deployment prerequisites](#deployment-prerequisites).

## Deployment prerequisites

The code does not check these. They must be enforced by the deployment.

> **Required: identical export-to-ID mappings on every node.**
> A file handle carries an `export_id` and the VFS handle beneath it. Shared
> signing keys only make the handle *verifiable* on another node. The
> receiving node still resolves the `export_id` against its **own** export
> table. So every export must have the same `export_id` on every node, and
> must be served by the same VFS module over the same backend, so that the
> VFS handle names the same object. Either:
>
> - **pin `export_id` explicitly** for every export on every node
>   (recommended), or
> - guarantee identical export creation order and allocation history on every
>   node, because an omitted `export_id` is allocated locally, per node.
>
> A mismatch is not detected. A handle that crosses nodes is then either
> rejected as stale or resolved against the wrong export. Removing this
> prerequisite would need a coordinated, stable fleet-wide export-ID
> assignment (for example, held in the KV store).

- **One shared KV store, and a unique, pinned `node_id` per node.** The
  `node_id` decides record ownership and the key of each node's epoch record.
  Set it with `server.protocols.nfs.node_id`. Without it, the node derives an
  id by hashing the machine name, which includes the hostname, the machine id
  and the Chimera version, so an upgrade or a hostname change gives the node a
  new id.
  The node then finds none of its own records (`0x01`, `0x0A` or `0x0B`),
  and its own records look to it like a dead peer's. A node logs a message at
  startup when it persists client recovery under a derived id.
- **External fencing of a node that is taken over.** Peer liveness is a
  heartbeat timeout. It detects a suspected failure but does not fence the old
  owner. If node A pauses, loses the KV store, or fails its heartbeat writes
  for one lease, a node B that one of A's clients reaches takes A's clients
  over; when A resumes, nothing stops A from serving those clients or from
  writing its records of them again. A logs failed heartbeat and record
  writes, but keeps serving. The deployment must fence a node no later than
  one lease after its last heartbeat: stop it, or cut it off from both
  clients and the KV store. Without external fencing, takeover would need an
  ownership generation enforced on every client operation and record write,
  and there is none.
- **One lease time across the fleet** (see [Grace and timing](#grace-and-timing)).
  Clocks are not compared across nodes.
- **A KV store whose completions are durable enough for recovery** (see
  [Module integration](#module-integration)).
- **A KV store that only the daemon can read.** The store holds the
  file-handle signing keys in cleartext. Anyone who can read them can mint
  valid handles for any export. The sqlite module makes its database files
  0600 and cairn makes its stores 0700; any other store, and a store shared
  over the network, must be protected by the deployment.

## Storage boundary

| Piece | Responsibility | Enables |
|---|---|---|
| Module SDK | KV operations and atomic put-if-absent | Supply replaceable record storage |
| VFS | Route requests to the configured KV module | Keep storage implementation behind module dispatch |
| NFS helpers | Encode records and load recovery evidence | Keep protocol decisions and signing in NFS |
| KV dispatch | GET, PUT, atomic put-if-absent, DELETE and SEARCH | Store opaque protocol records through module operations |

KV support identifies available operations, not a durability promise.
Persistence depends on the configured store's completion semantics.
Independent KV calls do not provide conditional updates, ownership exclusion or
a snapshot spanning requests.

## Persisted state and KV records

Every key starts with a 3-byte header (namespace, version `0x02`, record type).
NFS uses reserved, versioned, typed key namespaces, separate from other
protocol metadata and module-scoped fallback records. Modules sharing a store
must preserve these reservations and use unique module identifiers. Exact key
equality is required; namespace separation cannot compensate for hash
collisions.

| Type | Scope | Key tail | Value | Recovery purpose | Notes |
|---|---|---|---|---|---|
| `0x01` | node | `node_id`, owner | `NFR1` / `NFR2` | Legacy client identity and reclaim eligibility | Legacy: read and moved to `0x0B` once at cold start |
| `0x02` | node | `node_id` | `EPF1`: boot_id, written_at | Boot epoch and heartbeat; the previous boot's last heartbeat also ages NSM monitor records | Also read by peers to check liveness |
| `0x03` | client | sessionid | `NSS1` | NFSv4.1 session identity and reclaim-completion evidence | `flags` carries the reclaim-complete bit |
| `0x04` | client | sessionid, slot, seqid | `NRP2` | NFSv4.1 reply slots for replay | The rebuild keeps each slot's newest record; an unreplayable one keeps only its seqid |
| `0x05` | client | client | reply | NFSv3 duplicate-request replies | — |
| `0x06` | singleton | fixed sub-id | state number | NSM state number | — |
| `0x07` | node | `node_id`, host | `NSMM`: flags, peer address, renewal stamp | NSM monitored hosts of the node that granted their NLM locks | Not imported on failover |
| `0x08` | — | — | — | Former NFSv4.0 reply band; no longer written or read | — |
| `0x09` | fleet | kid | magic, state, kid, key, created_ns | Shared file-handle signing keyring | No `node_id` in the key |
| `0x0A` | fleet | owner | `NFR3` = `NFR2` + `owner_node` | Legacy confirmed-client identity, one record per client | Written by earlier builds, no longer written. A node moves its own records to `0x0B` at cold start; a peer's are still read by the owner scan and by an import |
| `0x0B` | client and node | owner length (2 bytes), owner, `node_id` | `NFR3` | Confirmed-client identity and reclaim eligibility, one record per client and node | Each node writes only its own record of a client. The value's `boot_id` is the boot of the node that wrote it |

### KV call paths

```mermaid
flowchart TB
    subgraph NFS["NFS: recoverable state and persistence helpers"]
        Clients["Client identity and reclaim eligibility"] --> Recovery["Recovery helpers"]
        Epoch["Boot epoch and heartbeat"] --> Recovery
        Sessions["Sessions and reclaim-completion evidence"] --> DRC4["NFSv4.1 session/replay helpers"]
        Slots["Reply slots"] --> DRC4
        Replies["NFSv3 duplicate replies"] --> DRC3["NFSv3 reply-cache helpers"]
        Monitor["NSM state number and monitored hosts"] --> NSM["Status-monitor helpers"]
        Keys["Signing keyring"] --> Keyring["Keyring load/create helpers"]
    end
    Recovery -->|"GET / PUT / atomic put-if-absent / DELETE / SEARCH"| API["VFS KV entry points"]
    DRC4 -->|"GET / PUT / DELETE / SEARCH"| API
    DRC3 -->|"PUT / DELETE / SEARCH"| API
    NSM -->|"GET / PUT / DELETE / SEARCH"| API
    Keyring -->|"SEARCH / atomic put-if-absent / winner GET"| API
    API --> Allocate["KV request allocation: configured KV module"]
    Allocate --> Dispatch["VFS dispatch"]
    Dispatch --> Module["Module dispatch: operation handler and private thread context"]
    Module --> Store["Storage implementation"]
    Store -.-> Completion["Module completion to VFS completion to NFS callback"]
```

The [recovery](../../src/server/nfs/nfs4_recovery.c),
[session/replay](../../src/server/nfs/nfs4_drc.c),
[duplicate-reply](../../src/server/nfs/nfs3_drc.c),
[status-monitor](../../src/server/nfs/nfs_nsm.c) and
[keyring](../../src/server/nfs/nfs_fh_keyring.c) helpers encode records and
issue KV calls at the NFS/VFS boundary. Key layouts are defined in
[nfs_kv_keys.h](../../src/server/nfs/nfs_kv_keys.h).
[Request allocation and dispatch](../../src/vfs/vfs_internal.h) select the
configured KV module directly, without file-handle routing. Completion returns
results to the issuing NFS helper; these calls do not query a generic
persistence guarantee.

### State outside KV

- The legacy (V1) file-handle secret still uses configuration or a local key
  file. The first keyring key, `kid=1`, is derived from it. Eliminating
  local storage requires a compatible KV migration.
- Confirmed NLM lock snapshots still use local files and require a separate KV
  migration.
- Complete live OPEN, LOCK, share and delegation state is not restored from KV.
  Clients rebuild it by reclaim; transparent restoration would need additional
  stable descriptions.
- Connection-scoped reply caches and transient request/worker objects are not
  persistence targets.

```mermaid
sequenceDiagram
    participant C as Recovering client
    participant N as NFS recovery
    participant L as Configuration or local files
    N->>L: Load legacy signing secret or NLM snapshot
    L-->>N: Locally stored recovery material
    Note over N,L: These paths are not migrated to KV
    C->>N: Reclaim OPEN or LOCK state
    N->>N: Rebuild live state from reclaim
    Note over C,N: No complete live-state restoration from KV
```

## Module integration

| Module | Storage behavior | Effect |
|---|---|---|
| [In-memory KV](../../src/vfs/memkv/memkv.c) | Volatile | Client recovery disables persistence; the keyring derives `kid=1` from the node key |
| [Block-based filesystem](../../src/vfs/diskfs/diskfs.c) | KV entries are volatile despite persistent file data | Keyring uses local-key derivation; client recovery does not exclude this store |
| [Embedded SQL KV](../../src/vfs/sqlite/sqlite.c) | WAL with NORMAL synchronization; database and `-wal`/`-shm` files made 0600 at open | Reopening can retain records; successful commits need not survive power loss |
| [Persistent filesystem KV](../../src/vfs/cairn/cairn.c) | Synchronous metadata commits; `meta` and `data` stores made 0700 at open | Supplies persistent KV without an additional capability declaration |
| Other filesystem modules | Use the separately selected KV module | Recovery records follow that module's storage semantics |

The [SQL synchronization contract](https://www.sqlite.org/pragma.html#pragma_synchronous)
distinguishes ordinary reopening from power-loss durability. KV availability
alone establishes neither.

Out-of-tree KV modules use the current SDK (`CHIMERA_VFS_SDK_VERSION` 10) and
existing registration, configuration, private context and dispatch interfaces.
Implement GET, PUT, DELETE, ordered SEARCH and atomic put-if-absent
(`CHIMERA_VFS_PUT_KEY_IF_ABSENT`) with one winner across all writers sharing
the store. Preserve reserved namespaces, exact keys, value bytes, bounded
buffers, completion lifetimes and error distinctions. Verify competing
creators, reopening, failed writes and shutdown with pending operations. NFS
currently infers persistence using backend names; replacement stores require
review of those loader decisions as well as their actual durability semantics.

A file module that declares `CHIMERA_VFS_CAP_CLAIM_SESSION` holds byte-range
conflicts across nodes, and the grace rules change for its files (see
[Grace and timing](#grace-and-timing)). Such a module can also set
`reclaim_retry_window_s` and call `chimera_vfs_claims_maybe_lost()`; both are
described in [the module SDK](../vfs-module-sdk.md) and under
[Grace and timing](#grace-and-timing).

## Fleet-wide state

| Area | Behavior |
|---|---|
| FH signing key | A keyring in the KV store (type `0x09`, no `node_id` in the key) that every node loads at startup. The first start stores `kid=1` with an atomic put-if-absent, so exactly one candidate is stored and the others adopt it. The candidate is derived from the node key (`server.protocols.nfs.fh_key` config, else `state_dir/nfs_fh.key`, else a random persisted key), so a shared store needs no configuration, nodes with their own stores agree when they share a configured `server.protocols.nfs.fh_key`, and a recreated store gets the same key back. |
| FH wire format | V2 `0xC8`–`0xCF`: the tag carries the **kid** (1–8) in its low three bits, then export_id, VFS FH, SipHash-2-4 MAC. It is the same size as the node-key V1 format (`0xC6`, max 75 bytes), so a maximal named-stream handle still fits the 47-byte budget a proxying chimera can re-embed (static assert). New handles are V2; V1 handles are still accepted with the node key. |
| Key rotation | The ring has one slot per kid. Signing uses the newest ACTIVE kid; verification accepts ACTIVE or RETIRED kids. There is no tooling to add a kid and the ring is loaded only at startup, so only `kid=1` is written. A handle whose kid this node does not hold gets `NFS4ERR_BADHANDLE`. |
| Recovery record key | `[hdr][0x0B][owner_len][owner][node_id]`, one record per client and node, with `owner_node` and the writer's `boot_id` in the value. A client that mounts through two nodes has two records, and neither node overwrites the other's. `[hdr][0x0B][owner_len][owner]` selects every node's record of one client. Older builds wrote one fleet-wide record per client, `[hdr][0x0A][owner]`, owned by the last node to write it. |
| Cold start | Scans the `0x0B` band and keeps the records whose `owner_node` is this node. Then it scans the `0x0A` band: its own records there are loaded and moved to `0x0B` with put-if-absent, and each old key is deleted only once the new record exists, and only while it still names this node and the same boot. A peer's `0x0A` records are left in place. Last, it moves its own legacy `0x01` records to `0x0B` the same way, except for a client a peer holds a `0x0A` record of: that `0x01` record is deleted. Stale records are deleted, not loaded. |
| Record deletion | A node deletes its own record of a client on forget (DESTROY_CLIENTID, lease expiry), at the end of grace if the client neither reclaimed nor came back, and in the cold-start stale purge. It deletes a dead peer's record of a client only after importing it: when the client sends RECLAIM_COMPLETE (or sent one while its decision was open), on forget, and at the end of grace whether or not the client came back. Every delete first reads the record and deletes it only if it still names the expected node; the end-of-grace and stale purges and every delete of a peer's record also require the same `boot_id`. |
| Failover decision at registration | When a node registers a client that is new to it (EXCHANGE_ID for a new client, SETCLIENTID_CONFIRM for NFSv4.0), it writes its own record of the client, then runs one owner scan: a SEARCH of the client's `0x0B` prefix and a GET of its `0x0A` key. It is skipped if this node already owes the client a reclaim, or a decision for it is already running. The client then waits on a watch of each other node that holds a record of it. While it waits, its reclaims get `NFS4ERR_DELAY` and its other requests are served under the normal grace rules. |
| Peer watch and poll | One watch per peer, shared by every client waiting on that peer. Each worker's 1 Hz lease sweeper offers to poll; a compare-and-swap on the next poll time lets one tick run it every 5 s (`NFS_RECOVERY_PEER_POLL_S`), and at the next tick when a watch gains its first waiter. No thread is added. A poll issues one asynchronous GET of each watched peer's epoch record and settles every client waiting on that peer; a peer with no waiters is not read. The poll also gives up on clients undecided for two leases and retries owner scans that failed. |
| Rebuilt 4.1 session | A session rebuilt from the KV store (see [Failover to another node](#failover-to-another-node)) reads every node's record of its client, takes the most recently renewed one, and decides against that node through the same watch and rules. Unlike registration, the client is held with `NFS4ERR_DELAY` on SEQUENCE and BIND_CONN_TO_SESSION until the decision is made, and the decision is retried on each such request. |
| Peer liveness | Each node rewrites its epoch record every half lease, and peers read it; see [Grace and timing](#grace-and-timing). A node never writes a peer's record, and imports or deletes one only once it has decided that the peer is dead or has restarted. |
| Rebuilt 4.1 client | Marked RECLAIM_COMPLETE, unless the client's last owner is a **dead or restarted peer**; then the client is asked to reclaim. Not rebuilt if its lease was cancelled, or if a newer record holds its owner: the session record is deleted. |
| Session record bounds | The slot count and cached-reply cap read back from a session record are clamped to what CREATE_SESSION grants (`server.protocols.nfs.versions.4.session_slots`, default 256; 64 KiB), and a reply record whose length overruns its value is refused. |
| Unreplayable reply record | An empty or oversized record, or one whose bytes cannot be allocated, keeps only its seqid (COMPLETED), so a retransmit is an uncached retry. A failed resend is also an uncached retry. |
| Reply records of one slot | Keys hold the seqid little-endian, so the rebuild scan does not meet a slot's records in seqid order. While the scan runs, the newest record wins (wrap-aware) and the one it replaces is deleted. A record whose bytes were refused still pins its seqid against an older one. After the scan, a record only fills a slot that is still waiting to resync. A slot with no record resyncs to the client's seqid. |
| `eir_sequenceid` | EXCHANGE_ID returns the record's next CREATE_SESSION sequence. |

## End-to-end recovery

### Same-node restart

A restarting node reloads the clients it owned and opens a grace window for
them before it accepts connections. A client that returns to the same node
reclaims there; the cold start loads only the records this node owns.

```mermaid
sequenceDiagram
    participant N as Restarting node
    participant KV as Shared KV store
    participant C as Client of this node
    N->>KV: GET own epoch record, last heartbeat of the previous boot
    N->>KV: PUT epoch record with a later boot_id
    N->>KV: SEARCH client band 0x0B, keep records owned by this node
    N->>KV: SEARCH legacy band 0x0A, move own records to 0x0B if absent, then DELETE the old key
    N->>KV: SEARCH legacy band 0x01, move to 0x0B if absent, then DELETE the old key
    N->>N: Drop stale records, open grace if any record was loaded
    N->>N: Publish READY, then start the listeners
    C->>N: EXCHANGE_ID, CREATE_SESSION, reclaim OPEN and LOCK
    C->>N: RECLAIM_COMPLETE
    N->>N: Close grace when all reclaimed or at the deadline
```

A record is stale when its last renewal is more than 1.5 leases older than the
previous boot's last heartbeat; it is deleted only if the same owner and boot
still hold it. The NSM cold start ages this node's monitor records
(`0x07`) against the same heartbeat and notifies the hosts that remain.

A returning client is already owed a reclaim here, so its registration starts
no failover decision.

### Failover to another node

A client reaches another node in one of two ways, and both end in the same
decision about its previous node:

- **Registration.** The client registers afresh: EXCHANGE_ID for a client new
  to this node, or SETCLIENTID_CONFIRM for NFSv4.0. The decision runs in the
  background; only the client's reclaims wait for it. A deployment can make
  clients treat a failover or a restart as a server restart, and so reclaim,
  with `server_owner_major` (see [Grace and timing](#grace-and-timing)).
- **Session rebuild.** A 4.1 client presents a session this node does not
  hold. The session is rebuilt lazily from the KV store, on the first request
  that names it, and the client is held with `NFS4ERR_DELAY` until the
  decision is made.

```mermaid
sequenceDiagram
    participant C as Client, previously on node A
    participant B as Node B
    participant KV as Shared KV store
    C->>B: EXCHANGE_ID, or SETCLIENTID_CONFIRM for NFSv4.0
    B->>KV: PUT B's record of the client, type 0x0B
    B->>KV: SEARCH type 0x0B for the client's records, GET its 0x0A key
    B-->>C: Registration answered at once
    Note over B: The client waits on B's watch of node A
    C->>B: Reclaim OPEN or LOCK
    B-->>C: NFS4ERR_DELAY while the decision is open
    loop Every 5 s, from one lease sweeper tick
        B->>KV: GET epoch record of A, type 0x02
    end
    alt Epoch changed since a read made after the client began waiting: A is alive
        B->>B: Decided, A's record left alone
    else Epoch unchanged for one lease, or no epoch record: A is dead
        B->>B: Open or extend grace
        B->>KV: SEARCH types 0x0B and 0x0A, import records owned by A
    else Epoch from a later boot than A's record: A restarted
        B->>B: Open or extend grace
        B->>KV: SEARCH types 0x0B and 0x0A, import records of A's earlier boots
    end
    C->>B: Reclaim OPEN with CLAIM_PREVIOUS, reclaim LOCK
    C->>B: RECLAIM_COMPLETE
    B->>KV: DELETE A's record of the client, if it still names A and that boot
```

One poll settles every client waiting on the same peer, and an import covers
every client of that peer, so at most one import runs per peer. Each peer is
imported once per boot of that peer. When the peer restarted rather than
died, only the records written by its earlier boots are imported. A client
that sends RECLAIM_COMPLETE while its decision is open has nothing more to
reclaim; if its record is imported later, it counts as reclaimed.

The session-rebuild path makes the same decision before the rebuild is
marked done:

```mermaid
sequenceDiagram
    participant C as Client, previously on node A
    participant B as Node B
    participant KV as Shared KV store
    C->>B: SEQUENCE with a session unknown to B
    B-->>C: NFS4ERR_DELAY while the rebuild is decided
    B->>KV: GET session record, type 0x03
    B->>KV: SEARCH type 0x0B for the client's records, GET its 0x0A key
    Note over B,KV: The most recently renewed record names A
    B->>KV: GET epoch record of A, type 0x02
    alt Not yet decided
        B-->>C: NFS4ERR_DELAY, decided again on the next SEQUENCE
    else A is alive
        B->>B: Rebuild session and client as RECLAIM_COMPLETE
    else A is dead or restarted
        B->>B: Open or extend grace
        B->>KV: SEARCH types 0x0B and 0x0A, import A's records
        B->>B: Rebuild session and client, set RESTART_RECLAIM_NEEDED
    end
    B->>KV: PUT B's record of the client, type 0x0B
    B->>KV: SEARCH reply records, repopulate slots
    Note over B,KV: Newest record per slot, older ones deleted
    Note over B,KV: A slot with no record resyncs to the client's seqid
    C->>B: SEQUENCE retry
    B-->>C: OK with SEQ4_STATUS_RESTART_RECLAIM_NEEDED
    C->>B: OPEN with CLAIM_PREVIOUS, then RECLAIM_COMPLETE
```

Until the rebuild is marked done the client only sees `NFS4ERR_DELAY`, so it
never sees a half-decided state.

Client-visible outcomes:

| Situation | Client sees |
|---|---|
| Registration, decision still open (epoch not yet seen to change or to stop, or a store error) | Reclaims get `NFS4ERR_DELAY` (one NFSv4.0 exception, see [Trade-offs and known limits](#trade-offs-and-known-limits)); every other request is served |
| Session rebuild, decision still open | `NFS4ERR_DELAY` on SEQUENCE and BIND_CONN_TO_SESSION |
| Old node alive | No reclaim owed here: a reclaim gets `NFS4ERR_NO_GRACE` outside grace, `NFS4ERR_RECLAIM_BAD` in it; a rebuilt session is restored with no reclaim requested |
| Old node dead or restarted | Reclaims accepted during grace; a rebuilt session is restored with `SEQ4_STATUS_RESTART_RECLAIM_NEEDED` |
| Decision still open after 2 leases | Treated as not failed over; an error is logged |
| Reply records unreadable | Session stays gated and its replies are rescanned; after 2 leases it is served with the replies that loaded |
| Client's lease was cancelled, or a newer record holds its owner | Session not rebuilt and its record deleted: `NFS4ERR_BADSESSION`, client re-establishes |
| No session record | Session unknown: `NFS4ERR_BADSESSION`, client re-establishes |

### Reclaim-completion evidence

A rebuilt client is marked RECLAIM_COMPLETE by default, because one that never
sends RECLAIM_COMPLETE would otherwise have its non-reclaim OPENs refused by
the per-client gate for the life of the mount. A failed-over client needs
evidence instead, kept on the session record:

- A global RECLAIM_COMPLETE on a persisted session sets
  `NFS4_DRC_SESSION_RECLAIM_COMPLETE` (`0x80000000`, outside the
  `CREATE_SESSION4_FLAG_*` range) on that session record, by
  read-modify-write, and then marks the client complete and answers
  `NFS4_OK`. If the store cannot be read or written, the failure is logged
  with the clientid and the client is still marked complete here: the bit
  only spares a later failover a second RECLAIM_COMPLETE, which
  `SEQ4_STATUS_RESTART_RECLAIM_NEEDED` asks for anyway. A session with no
  usable record has nothing to mark. A record rewritten after its session was
  destroyed is deleted again.
- CREATE_SESSION sets the same bit for a client that owes no RECLAIM_COMPLETE.
- A failed-over client whose session record carries the bit is marked
  `nfs4_client_recovered`: its CLAIM_PREVIOUS is still accepted, but its
  non-reclaim OPENs are not held back waiting for a second RECLAIM_COMPLETE.
- Failover marking happens once per client, so a later session's rebuild does
  not undo a completed reclaim.

## Grace and timing

| Item | Rule |
|---|---|
| Heartbeat | Each node rewrites its epoch record every half lease. A failed write is logged, at most once per half lease, and counted |
| Peer liveness clock | This node's monotonic clock only. The peer's `written_at` is compared for change, never with this node's time |
| Peer poll | Every 5 s (`NFS_RECOVERY_PEER_POLL_S`), one GET of the epoch record of each peer that clients wait on, run by one lease sweeper tick; at the next tick when a peer gains its first waiter. The read rate depends on the number of suspected peers, not on clients or threads |
| Peer dead | Heartbeat unchanged for one lease since this node first read that value, so at least one beat was missed; or no epoch record |
| Peer alive | Heartbeat changed since a read made after the client began waiting, however long ago that read was. A read made before the client began waiting cannot prove it: the peer may have written its final beat in between |
| Peer restarted | Heartbeat from a later boot than the one that wrote the client's record: that boot's clients fail over at once |
| Stale on import | A record is judged stale only against the heartbeat of the boot that wrote it, both stamped by that node's own wall clock. Records of a peer's earlier boots are never judged stale here, however long the peer took to restart: that boot's last heartbeat is no longer on record, and the later boot's cold start already purged the stale ones |
| Undecided | Unreadable records or epoch, or a heartbeat first read or unchanged for less than one lease. A registered client waits for the next poll, and a failed owner scan is run again at the next poll. A rebuilt session is decided again on the client's next request. Either way, after 2 leases the client is treated as not failed over |
| Grace on cold start | Opened for `grace_time_s` only if records were loaded |
| Grace on import | Opened (or extended) before the scan, then extended to `grace_time_s` from the end of the scan if anything was imported |
| Imported clients that moved | Every half lease during grace, the dead peer's record of each imported client still owed a reclaim is re-read. If it is gone (another survivor the client reclaimed on deleted it), or a later boot of the peer has rewritten it, or, on the legacy `0x0A` band, a third node owns it, the client is owed nothing here |
| Grace closure | When nobody is owed a reclaim and no import is in flight, or at the deadline; unreclaimed records are then deleted if the same owner and boot still hold them, and so are the imported peer records |

With the default lease time of 90 s, a dead peer is decided up to one lease
plus 5 s after its first client reaches the new node, and a live one within
half a lease plus 5 s. A restart in place is decided at the first read, by the
new boot. Peer watches persist: if this node has watched that peer before and
its heartbeat has not changed since, the peer is judged dead at the first
poll.

All nodes need the same lease time. A client whose node died long before it
reconnects can still wait up to one lease from its registration, if this node
starts watching the dead node's heartbeat only then.

### Requests during grace

The grace window counts as open while the cold-start load is still in
flight, so a reclaim that races its record load is not refused. What a
request gets depends on whether the file's VFS module declares
`CHIMERA_VFS_CAP_CLAIM_SESSION`, which means that the backend holds
byte-range conflicts across nodes and that its locks are advisory.

| Request | In grace, other backends | In grace, `CHIMERA_VFS_CAP_CLAIM_SESSION` backend |
|---|---|---|
| Reclaim (OPEN with CLAIM_PREVIOUS, reclaim LOCK) from a client owed one | Served | Served |
| Reclaim while the client's failover decision is open | `NFS4ERR_DELAY` | `NFS4ERR_DELAY` |
| Reclaim from a client this node owes none to | `NFS4ERR_RECLAIM_BAD` | `NFS4ERR_RECLAIM_BAD` |
| Reclaim after the client's RECLAIM_COMPLETE | `NFS4ERR_NO_GRACE` | `NFS4ERR_NO_GRACE` |
| Non-reclaim OPEN, with or without deny bits | `NFS4ERR_GRACE` | `NFS4ERR_GRACE` |
| Non-reclaim LOCK, LOCKT | `NFS4ERR_GRACE` | Sent to the backend. A grant (LOCKT: no conflict) is served; a conflict is `NFS4ERR_GRACE`, not `NFS4ERR_DENIED`; a backend retry to a LOCK is `NFS4ERR_DELAY` |
| READ, WRITE, size-changing SETATTR | `NFS4ERR_GRACE` | Served |
| New delegation | None granted, reclaim OPENs included; delegations are not reclaimed | None granted, reclaim OPENs included; delegations are not reclaimed |

Outside grace, a reclaim gets `NFS4ERR_NO_GRACE` (`NFS4ERR_DELAY` while the
client's failover decision is open) and nothing else is held back, except by
the claims-lost window below.

- Every non-reclaim OPEN is refused during grace, whatever the backend:
  share reservations conflict both ways, so an open served now, even with
  `DENY_NONE`, could conflict with a reclaim OPEN not made yet.
- A conflict on a session backend proves nothing about reclaims: the holder
  may be a range that nobody reclaims and that is gone once grace ends.
  `NFS4ERR_DENIED` would make a non-blocking application give up;
  `NFS4ERR_GRACE` makes the client ask again after grace. A node not in grace
  answers a conflict `NFS4ERR_DENIED`.
- The delegation check catches an OPEN that passed the OPEN gate just before
  an import opened the window.

### Reclaim LOCK answers

A reclaim LOCK that the backend or the claim core does not grant is answered
as follows, for any backend:

| Cause | Answer |
|---|---|
| The backend refuses it, or the claim core finds a holder | `NFS4ERR_RECLAIM_CONFLICT`: the range is no longer the client's to take back |
| The backend answers retry (`CHIMERA_VFS_ERETRY`) | `NFS4ERR_DELAY` until the module's `reclaim_retry_window_s` has passed since the client entered the recovery set, then `NFS4ERR_RECLAIM_CONFLICT`. A window of 0, the default, keeps `NFS4ERR_DELAY` |
| The holder is being recalled, or the backend could not decide (an I/O or transport error) | `NFS4ERR_DELAY` |

- A client enters the recovery set when the cold start loads its record, and
  again at every import that finds it, whether or not the import replaces
  its record; the window counts from the latest entry. Every client enters
  after its previous server stopped, so a retry long after that comes from a
  live holder, which a reclaim can never displace.
- The window is looked up for the lock owner's client, so it also applies to
  NFSv4.0.
- Each retry turned into `NFS4ERR_RECLAIM_CONFLICT` is logged, at a limited
  rate.

### Claims-lost window

A session backend may keep the ranges of a client that has not reclaimed yet,
and may lose them, for example when its own arbiter drops them. It reports
this by calling `chimera_vfs_claims_maybe_lost()` (`vfs_utils.h`), from any
thread. The NFS server then opens a node-local window:

- It lasts until the later of its current end and the time of the report
  plus `grace_time_s`. A later report extends it and never shortens it; a
  report a grace time old or more opens nothing.
- While it is open, every non-reclaim NFSv4 LOCK and LOCKT gets
  `NFS4ERR_GRACE`, on every export and whatever the file's backend, in grace
  or not. OPEN, READ, WRITE and SETATTR follow the grace rules above.
- It covers NFSv4 only. NLM (NFSv3) lock requests follow only NLM's own
  grace window: neither this window nor NFSv4 grace holds them back.
- It is separate from grace: it neither opens grace nor moves its end.
- A report made before the NFS server has started is kept and replayed when
  the server starts, with its original time.
- Opening or extending it is logged.

### Server owner and scope

EXCHANGE_ID returns `server_scope` as the server scope and, by default, the
same 8-byte value as the server owner's major id.
`server.protocols.nfs.server_owner_major` sets the major id on its own, as a
string of 1 to 1024 bytes. Servers that share a scope and a KV store, and
present a major id that changes on every start, make a client that reaches
one of them after a restart or a failover reclaim its state (RFC 8881
section 2.10.5); clients never trunk across them.

## Compatibility and migration

- **VFS SDK:** put-if-absent is `put_key.flags` with
  `CHIMERA_VFS_PUT_KEY_IF_ABSENT`, added in `CHIMERA_VFS_SDK_VERSION` 5.
  Registration refuses a module built against another SDK version. A KV module
  must honour the flag atomically: if it ignored the flag, racing nodes could
  each overwrite the signing key and each report success. Version 10 adds
  the optional `reclaim_retry_window_s` and exports
  `chimera_vfs_claims_maybe_lost()`; a module that uses neither behaves as
  before, but must be rebuilt.
- **Handles:** V1 handles that clients already hold keep verifying with the
  node key; new handles are V2. A build without the keyring verifies only V1
  handles, so a fleet should be upgraded as a unit.
- **Records:** `NFR1`/`NFR2` values still parse. Each node moves its own
  `0x01` and `0x0A` records to `0x0B` on its first start, except for a
  `0x01` record of a client a peer already holds a `0x0A` record of. Records
  are never written back as `0x0A`. A peer's `0x0A` records stay readable by
  owner scans and imports until that peer restarts on the new build and moves
  them. A record written to `0x0B` is not visible to an older build, so a
  downgrade loses reclaim for the clients persisted after the upgrade.
- **Grace rules:** a backend without `CHIMERA_VFS_CAP_CLAIM_SESSION` keeps
  the old grace rule. On any backend, a reclaim LOCK that meets a holder is
  now `NFS4ERR_RECLAIM_CONFLICT` rather than `NFS4ERR_DENIED`, and no
  delegation is granted while the grace window is open.
- **Configuration:** `server.protocols.nfs.server_owner_major` is new and
  unset by default, which keeps the major id equal to `server_scope`. An
  older build refuses to start with it in its configuration.
- **Volatile stores:** with memkv, recovery is off and the keyring derives
  `kid=1` from the node key, so a node's own handles survive its restart. The
  keyring does the same with `kv_module=diskfs`.
- **Per-node stores:** nodes that each have their own KV store (a sqlite file
  or a local cairn) still need the same `server.protocols.nfs.fh_key` to
  verify each other's handles, as before. With it they derive the same
  `kid=1`.
- **Outside failover:** same-node restart and moves away from a live node do
  not ask for reclaim; 4.1 answers `NFS4ERR_BAD_STATEID` for an unknown
  stateid; sessions are rebuilt lazily, per session.

## Trade-offs and known limits

- **The surviving node enters grace.** Importing a dead peer's records opens
  or extends grace on the importing node, so its own clients also get
  `NFS4ERR_GRACE` on non-reclaim operations (see
  [Requests during grace](#requests-during-grace)) until the imported clients
  have reclaimed or the window ends. If the import finds nobody to reclaim,
  the window closes as soon as it settles. With several survivors, the dead
  peer's clients split between them, and each survivor imports all of them.
  The window can still close early: every half lease during grace, a
  survivor re-reads the dead peer's records of the imported clients it is
  still owed, and retires each one whose record another survivor has deleted.
  A client that comes back to no survivor still holds every survivor's window
  open until its deadline.
- **A node in grace refuses every new OPEN**, on every backend, until its
  recovery set has reclaimed or grace ends.
- **A conflict with a live holder waits for grace to end.** On a session
  backend, a non-reclaim LOCK that conflicts with a live holder gets
  `NFS4ERR_GRACE` until grace ends, instead of `NFS4ERR_DENIED` at once. The
  same holds on every export while the claims-lost window is open.
- **The retry window delays a real reclaim conflict.** A client that holds a
  range through a live node and reclaims it through another gets
  `NFS4ERR_DELAY` until the module's `reclaim_retry_window_s` has passed since
  it entered the recovery set, and only then `NFS4ERR_RECLAIM_CONFLICT`. With
  no window it gets `NFS4ERR_DELAY` until grace ends, then
  `NFS4ERR_NO_GRACE`.
- **Conditional delete is read-then-delete, not atomic.** A node deletes a
  record only after reading that it still names the expected node and boot.
  If that node writes the record again between the read and the delete, the
  write is lost until its next half-lease refresh of a live client. If it
  crashes first, the next recovery finds no record: CLAIM_PREVIOUS gets
  `NFS4ERR_RECLAIM_BAD` during grace, or `NFS4ERR_NO_GRACE` if no grace
  window is opened. Closing this needs an atomic compare-and-delete in the KV
  interface.
- **Liveness is a heartbeat, not proof that the old owner has stopped.** A
  node whose heartbeat writes fail, or stall for more than half a lease,
  keeps serving: it logs the failures, at most once per half lease, and
  counts them, but a peer that one of its clients reaches takes its clients
  over one lease after its heartbeat stops changing. The importing node may
  then delete the live node's record of a client, which loses that client's
  reclaim on the live node's next restart. The
  [fencing prerequisite](#deployment-prerequisites) covers that window. No
  clock is compared across nodes: a peer's heartbeat is only compared with
  its previous value, timed by the reader's monotonic clock, and a record's
  renewal stamp only with its own writer's heartbeat. A wall-clock step on a
  single node can still make its own records look fresher or staler than
  they are.
- **A client that fails over waits.** After a crash, its reclaims get
  `NFS4ERR_DELAY` for up to one lease after it reaches the new node, plus up
  to one 5 s poll; less if this node was already watching the dead node, since
  peer watches persist. A client that moves off a live node waits up to half a
  lease plus one poll before its decision settles, but only its reclaims
  wait, and it has none to make.
- **One NFSv4.0 reclaim LOCK case escapes the per-client checks.** An
  NFSv4.0 compound runs on the connection's implicit session, which
  SETCLIENTID_CONFIRM binds, and a 4.0 OPEN looks its client up by clientid
  before the grace check, so 4.0 reclaims get `NFS4ERR_DELAY` while the
  decision is open and `NFS4ERR_RECLAIM_BAD` when nothing is owed, as on 4.1.
  The LOCK grace check, however, uses the connection's cached session as it
  is. A 4.0 reclaim LOCK on a connection whose cached session belongs to
  another client, or to none, is checked against that other client, or none,
  not its own, so it is not held while its own decision is open. With no
  cached session it gets `NFS4ERR_NO_GRACE` if this node is not in grace. With
  another client's, it gets `NFS4ERR_DELAY`, `NFS4ERR_RECLAIM_BAD` or
  `NFS4ERR_NO_GRACE` as that client would, and if it passes it is refused
  `NFS4ERR_BAD_STATEID`, because its stateid is not that client's.
- **NLM (NFSv3) locks are not held back.** The claims-lost window and the
  grace rules for LOCK and LOCKT apply to NFSv4 only. NLM lock requests
  follow only NLM's own grace window, so an NLM lock can take a range that
  an NFSv4 client has not reclaimed yet, or one a backend has lost.
- **Failback to a node that still holds the session is not detected.**
  Failover is detected only at a registration or when a session is rebuilt
  from the KV store. Client X moves from node B to node A while B is alive,
  and B keeps X's session and client as courtesy state, for up to a day. If
  A then dies and X returns to B, B finds the session in memory and never
  looks for other nodes' records of X. X is not asked to reclaim the state it
  held on A, and B's slot table still holds the seqids from before X left, so
  a SEQUENCE on a slot X used on A gets `NFS4ERR_SEQ_MISORDERED`. A possible
  fix: when a half-lease refresh or a lookup finds a newer record of the
  client written by another node, drop the local session and client, so a
  returning client rebuilds them from the KV store.
- **Read cost.** A registration of a client new to the node costs one SEARCH
  of that client's `0x0B` records and one GET. A failover of many clients
  from one node then costs one epoch GET every 5 s, whatever the number of
  clients. A rebuilt session decides again on each request until it is
  decided. Cold start and each first import from a given peer boot scan the
  whole `0x0B` and `0x0A` bands, which grow with the number of clients across
  the fleet.
- **Evidence is per session.** A client that sent RECLAIM_COMPLETE on a
  different session than the one being rebuilt is asked for another one.
- **A failing store loses reclaim-completion evidence, not service.**
  RECLAIM_COMPLETE is answered `NFS4_OK` even when the session record cannot
  be updated, so new mounts can open files while the store is failing. The
  cost comes later: if that client fails over, it is asked for
  RECLAIM_COMPLETE again, and its non-reclaim OPENs wait for it.
- **The signing keys are stored in cleartext.** Anyone who can read the KV
  store can mint a valid handle for any export. The sqlite module makes its
  files 0600 and cairn makes its stores 0700 when they are opened. Backups,
  network-shared stores and other KV modules must be protected by the
  deployment. Keys are not encrypted at rest.
- **The failover sequence is not tested end to end.** Unit tests cover each
  step against a shared memkv store: the keyring, record loading and
  migration, the owner scan and peer poll, the liveness verdict, the import,
  the grace rules, the session rebuild with its reclaim marking, and the
  reply-slot rebuild. No test runs two servers and a client through the whole
  sequence: registration or SEQUENCE on an unknown session, the decision and
  import, OPEN with CLAIM_PREVIOUS, then RECLAIM_COMPLETE.
- **NFSv3 locking is not covered.** NSM monitor records (`0x07`) are scoped to
  the node that granted the NLM locks and are not imported, and confirmed NLM
  lock snapshots are local files. Another node does not notify a dead node's
  NLM clients or rebuild their locks.
- **Sharded KV backends.** No key hash tags are added, so the multi-key scans
  assume one keyspace.
