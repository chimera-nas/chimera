---
title: Configuration
layout: default
nav_order: 3
permalink: /configuration
---

# Configuration
{: .no_toc }

Chimera is configured with a single JSON file. The same file format is read by
the **server** (the `chimera_server` daemon) and, for the relevant sections, by
the **client** library and benchmarking tools. This page documents every
parameter, its type, default, and effect.

All values are parsed with [jansson](https://github.com/akheron/jansson).
Any key that is absent falls back to the default listed below, so a minimal
config only needs the sections you actually use. The server checks every key
of its `server` section and every top-level section name: an unknown key, a
value of the wrong type or an out-of-range number is logged and the setting
keeps its default. An unknown key under `server.protocols`, and a bad value in
a few keys, stops the daemon instead (see
[Invalid parameters](#invalid-parameters)). Keys that moved or were
removed are listed under [Renamed and removed keys](#renamed-and-removed-keys).

1. TOC
{:toc}

---

## Top-level structure

The config is a single JSON object. Which sections are consulted depends on who
reads the file:

| Section | Type | Read by | Purpose |
|---|---|---|---|
| `common` | object | server + client | Shared transport, memory, and delegation settings. |
| `server` | object | server | Daemon-wide settings (threads, REST, metrics, VFS modules) and the protocol servers under `server.protocols`. |
| `filesystems` | object | server | Named filesystems to create inside memfs, diskfs or cairn before mounting. |
| `mounts` | object | server | VFS backends to instantiate, keyed by name. |
| `exports` | object | server | NFS exports. |
| `shares` | object | server | SMB shares. |
| `buckets` | object | server | S3 buckets. |
| `fuse_mounts` | object | server | Local kernel FUSE mounts (Linux only). |
| `users` | array | server + client | Built-in user accounts (uid/gid, passwords). |
| `s3_access_keys` | array | server | S3 access/secret key pairs, each bound to a user. |
| `config` | object | client | Client-library settings (the client's analogue of `server`). |

The server reports any other top-level name as an unknown parameter and
ignores it.

A typical server config wires a **mount** (a VFS backend) and then publishes it
through one or more of `exports`, `shares`, and `buckets`. A memfs, diskfs or
cairn mount names a filesystem declared under `filesystems`:

```json
{
    "common": { "tcp_flavor": "plain" },
    "server": {
        "threads": 16,
        "protocols": {
            "nfs": { "enabled": true },
            "smb": { "enabled": true },
            "s3":  { "enabled": true }
        }
    },
    "filesystems": { "data": { "module": "memfs" } },
    "mounts":  { "data": { "module": "memfs", "path": "data" } },
    "exports": { "/nfs":  { "path": "/data" } },
    "shares":  { "smb":   { "path": "/data" } },
    "buckets": { "s3":    { "path": "/data" } }
}
```

> **Paths starting with `/`** in `exports`/`shares`/`buckets` refer to the
> Chimera VFS namespace (i.e. `/<mount-name>`), **not** the host filesystem. The
> `path` inside a `mounts` entry is interpreted by that mount's VFS module.

### Size values

Parameters documented as a **size** accept either a byte count integer
(`2097152`) or a string with a single `K`/`M`/`G` suffix (1024-based, optional
trailing `iB`/`B`), e.g. `"2M"` or `"1G"`.

---

## `common` (shared)

Honored identically by the server and the client. The delegation keys here take
**precedence** over the client's equivalents in `config`, and the server reads
them only from here, so this is the canonical place to set them.

| Key | Type | Default | Description |
|---|---|---|---|
| `tcp_flavor` | string | `"plain"` | TCP stream backend: `"plain"` (kernel sockets), `"io_uring"`, or `"xlio"` (Mellanox userspace TCP). |
| `sync_delegation` | bool | `true` | Enable the synchronous VFS delegation thread pool. Overrides `config.sync_delegation`. |
| `sync_delegation_threads` | int | `8` (server), `64` (client) | Size of the synchronous delegation pool. |
| `async_delegation` | bool | `false` | Enable the asynchronous VFS delegation thread pool. |
| `async_delegation_threads` | int | `8` | Size of the asynchronous delegation pool. |
| `tls_verify_peer` | bool | `true` | Verify TLS peer certificates; servers require a client certificate. Applies to all libevpl TLS connections in this process, including outbound clients. |
| `tls_ca_file` | string | libevpl default | PEM CA bundle used for TLS peer verification. |
| `huge_pages` | bool | libevpl default | Allocate libevpl memory from huge pages. |
| `huge_page_size` | size | libevpl default | Huge page size to request (e.g. `"2M"`, `"1G"`). |
| `slab_size` | size | libevpl default | libevpl memory slab size. |
| `preallocate_slabs` | int | libevpl default | Number of memory slabs to preallocate at startup. |
| `preallocate_threads` | int | libevpl default | Threads used to preallocate slabs in parallel. |
| `io_uring_entries` | int | `8192` | libevpl io_uring submission/completion ring depth, per event-loop thread; does not size the VFS io_uring rings (see `max_inflight` below). Each ring costs roughly 1.5 MB of kernel-accounted memory at the default (`SQE128`/`CQE32` double both entry sizes) and SQPOLL adds a kernel thread per ring, so a host running many threads or many Chimera processes can be refused with `ENOMEM`. The value is honoured or the ring fails; it is never reduced silently. Can also be set with `EVPL_IO_URING_ENTRIES`. |
| `rdmacm_tos` | int | `0` | RoCEv2 traffic class stamped on every RDMA QP. ToS = DSCP x 4 (e.g. `104` for DSCP 26) so the fabric's lossless/PFC class carries Chimera traffic. |
| `rdmacm_srq_size` | int | `1024` (server), libevpl default `256` (client) | Entries in the receive queue shared by all RDMA connections of one event-loop thread on one RDMA device. It should cover the messages their peers may send at once: up to 255 for each SMB Direct connection, plus a batch or two awaiting repost. Too small and a busy peer is refused by the adapter and backs off (the `out_of_buffer` counter of `rdma statistic` counts these), which shows as a copy that stops for a second or two at a time. Each entry holds an 8 KiB receive buffer, so `1024` is 8 MiB per thread and device. |
| `metrics_file` | string | - | On shutdown, write a final Prometheus scrape to this file (so short runs keep their metrics). |
| `umount_timeout_ms` | int | `1000` | How long an unmount waits for the mount's open handles to be closed and released before giving up and returning `EBUSY`. Raise it for backends whose closes are slow; it exists so that unmounting a genuinely busy mount fails rather than hanging. Once no handle is open any more, the closes and claim requests that are still on their way to the backend are waited for as long as they make progress, and given up on after this time, or 5 seconds if that is longer, without any. |

---

## Server configuration

### `server` section

Settings of the daemon as a whole. The protocol servers have their own
blocks, under [`server.protocols`](#serverprotocols).

| Key | Type | Default | Description |
|---|---|---|---|
| `threads` | int | `8` | Core event-loop worker threads. |
| `connection_placement` | string | `"client_balanced"` | Worker thread that takes each new connection, for all protocols: `"client_balanced"` or `"round_robin"`. Overridden per protocol. See [Connection placement](#connection-placement). |
| `max_open_files` | int | `65535` | `RLIMIT_NOFILE` the daemon raises itself to. |
| `kv_module` | string | - | Key-value module used to persist server state. |
| `state_dir` | string | `<prefix>/share/state` | Directory for persisted NFS/SMB state. |
| `named_streams` | bool | `false` | Enable named streams: SMB named streams (alternate data streams) and NFSv4 named attributes (`OPENATTR`). Honored only on backends that support them, and advertised to SMB clients as `FILE_NAMED_STREAMS` in `FileFsAttributeInformation` only when both hold. |
| `metrics_port` | int | `9000` | Prometheus metrics port (`/metrics`). Make it distinct when running multiple daemons per host. On Linux the page includes `chimera_thread_cpu_nanoseconds_total{thread}`, the CPU time of each worker thread (`chm_core_*`, `chm_sync_*`, `chm_async_*`), read from the kernel when the page is scraped. `rate()` of it is the fraction of a core the thread uses, so a value near 1 marks a saturated worker. |
| `metrics_hostname` | string | `"0.0.0.0"` | Address the metrics endpoint listens on: an IPv4 or IPv6 literal or a hostname. `"::"` listens on all interfaces for both IPv4 and IPv6 where the kernel allows it. The endpoint is plain HTTP with no authentication, so set `"127.0.0.1"` or `"::1"` when only a local collector scrapes it. |
| `rest_http_port` | int | - | HTTP port for the REST admin API. Set to enable it (examples use `8080`). |
| `rest_hostname` | string | `"0.0.0.0"` | Address the REST API listens on, for both the HTTP and HTTPS listeners: an IPv4 or IPv6 literal or a hostname. Set `"127.0.0.1"` or `"::1"` to keep the API off the client-facing network when only a local tool uses it. |
| `rest_https_port` | int | `0` | HTTPS port for the REST API (`0` = disabled). |
| `rest_ssl_cert` | string | - | TLS certificate path. Auto-generated (self-signed) if HTTPS is enabled and this is unset. |
| `rest_ssl_key` | string | - | TLS private-key path. Auto-generated alongside the cert if unset. |
| `rest_auth_enabled` | bool | `true` | Require authentication (JWT Bearer token or HTTP Basic credentials) on all `/api/v1/*` endpoints. Set to `false` to disable auth entirely - only safe on a trusted/loopback-only management network. |
| `soft_fail_bad_req` | bool | `false` | Return a soft error on a malformed REST request instead of dropping the connection. |
| `vfs` | object | - | VFS modules to load; see [`server.vfs`](#servervfs---loading-vfs-modules). |
| `smb_auth` | object | - | Winbind domain authentication; see [`server.smb_auth`](#serversmb_auth). |
| `protocols` | object | - | The NFS, SMB, S3 and FUSE servers; see [`server.protocols`](#serverprotocols). |

See [Advanced and testing options](#advanced-and-testing-options) for a small set
of keys that exist for development and benchmarking and should not be used on a
production server.

#### `server.smb_auth`

Winbind domain authentication for SMB. The Kerberos keys are settings of the
SMB server and sit in [`server.protocols.smb.auth`](#serverprotocolssmbauth).

| Key | Type | Default | Description |
|---|---|---|---|
| `winbind_enabled` | bool | `false` | Authenticate via Winbind (domain-joined). |
| `winbind_domain` | string | - | Winbind domain name. |

Winbind and Kerberos both require setup outside chimera (a domain join, a
keytab, and NSS pointed at winbind). See
[SMB Domain Authentication](smb-domain-auth) for worked procedures against
Active Directory and against an OpenLDAP directory with the Samba schema.

#### `server.vfs` - loading VFS modules

Every VFS backend is a plugin that chimera loads at runtime; none is linked
into the server.  A module is loaded by name from the module directory, which
is the directory `libchimera_vfs` itself was loaded from (the backends are
built and installed beside it as `libchimera_vfs_<name>.so`), or
`$CHIMERA_VFS_MODULE_DIR` when that is set.

The server loads `nfs`, `memfs`, and on Linux `linux` and `io_uring` by
default.  Any other module (e.g. `diskfs`, `cairn`, `smb`, or an out-of-tree
module) is registered here, keyed by module name, before it can be used in
`mounts`:

```json
{
    "server": {
        "vfs": {
            "cairn": {
                "config": { "path": "/var/lib/chimera/cairn" }
            },
            "vendorfs": {
                "path": "/opt/vendor/lib/vfs_vendorfs.so"
            }
        }
    }
}
```

| Key | Type | Description |
|---|---|---|
| `path` | string | Optional path to the module's `.so`, for a module outside the module directory. |
| `config` | object | Module-specific options passed to the module at init (see [VFS module options](#vfs-module-options)). |

Any other key in a module's entry is logged as
`config: server.vfs.<module>.<key>: unknown parameter` and ignored; the module
is still loaded.

### `server.protocols`

Each protocol server has its own block under `server.protocols`: `nfs`,
`smb`, `s3` and `fuse`, and serves only when its `enabled` key is `true`
(every protocol defaults to off; the ports keep their customary defaults and
matter only once the protocol is enabled). A setting sits at the most
specific level where it has meaning: a setting of the whole NFS server sits in
`nfs`, one that only NFSv3 uses, together with the MOUNT, NLM, NSM and
portmap services that NFSv3 brings, sits in `nfs.versions.3`, and one that
only NFSv4 uses sits in `nfs.versions.4`; a setting shared by several
protocols, such as `named_streams`, stays in `server`. `versions` holds only
the blocks `"3"` and `"4"`, with no per-minor-version blocks. The shape:

```json
{
    "server": {
        "protocols": {
            "nfs": {
                "enabled": true,
                "port": 2049,
                "auth": { "kerberos_enabled": false },
                "versions": {
                    "3": { "enabled": true, "drc": true },
                    "4": { "lease_time": 90, "pnfs": { "enabled": false } }
                }
            },
            "smb": {
                "enabled": true,
                "encryption": "available",
                "auth": { "kerberos_enabled": false }
            },
            "s3": { "enabled": true, "anon": { "uid": 65534, "gid": 65534 } },
            "fuse": { "enabled": false }
        }
    }
}
```

#### Connection placement

`connection_placement` decides which worker thread takes each new connection.
It is a string, and it is set at `server.connection_placement` for all
protocols. A protocol's own `connection_placement` overrides it for that
protocol only. The value is taken in this order: the protocol value, then the
server value, then the default `"client_balanced"`. It is not available for
`fuse`. It is read at startup only; changing it needs a restart.

- `"client_balanced"` (default): a new connection goes to the worker thread
  with the fewest live connections from that client. Ties go to the worker with
  the fewest live connections on that listener, then to the next in rotation.
  A closed connection frees its place once the server has processed the close,
  so a client that reconnects fills the gap it left. If it reconnects before
  that, the new connection may go to another worker. A client is its source IP
  address; the port is ignored.
  Clients behind one NAT address count as one client, and a client using
  several source addresses counts as several.
- `"round_robin"`: workers in turn, ignoring clients and closed connections.
  This was the only behaviour before this key existed.

An unknown name, or a value that is not a string, stops the daemon at startup
with an error that lists the valid names.

The key affects only where new connections go. A connection stays on its
worker for its whole life, existing connections are not moved, and one
connection never uses more than one worker.

Counts are kept per listener, so NFS, SMB and S3 connections do not count
against each other. NFS over TCP and over RDMA share a listener. MOUNT, NLM,
NSM and the built-in portmapper follow the NFS setting. The REST and metrics
listeners are not affected. The key has no effect on io_uring TCP with
zero-copy receive, where each worker accepts its own connections.

`GET /api/v1/connections` shows each NFS connection's `worker_id`. Example:

```json
{
    "server": {
        "connection_placement": "round_robin",
        "protocols": {
            "nfs": { "enabled": true, "connection_placement": "client_balanced" },
            "smb": { "enabled": true }
        }
    }
}
```

In this example NFS uses `client_balanced`, and SMB inherits `round_robin`
from the server value.

#### `server.protocols.nfs`

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | bool | `false` | Serve NFS (NFSv3 and NFSv4, see `versions`) and the `exports` section. A config with `exports` and NFS off fails startup. |
| `port` | int | `2049` | NFS (v3/v4) listen port, NFSv4 only with `versions.3.enabled` false. |
| `connection_placement` | string | `server` value | Worker placement for NFS connections. See [Connection placement](#connection-placement). |
| `rdma` | bool | `false` | Enable NFS-over-RDMA. |
| `rdma_hostname` | string | `"0.0.0.0"` | Address to bind the RDMA listener to. |
| `rdma_port` | int | `20049` | NFS-over-RDMA listen port. |
| `server_scope` | int or UUID string | machine id | NFSv4.1 `EXCHANGE_ID` server scope. Unset, it is the machine id (`/etc/machine-id`, as 16 raw bytes), so it does not change on upgrade. An integer is sent as 8 little-endian bytes; a UUID string as its 16 raw bytes. Overrides the scope only: it no longer sets the owner major id. |
| `owner_major` | int or UUID string | machine id | NFSv4.1 `EXCHANGE_ID` server owner major id, encoded like `server_scope`. Servers with equal major ids are taken to share client id state, so a server that does not share state with another must have a different major. Independent of `server_scope` and `node_id`. The owner minor id is `node_id`. At startup chimera logs the scope, owner major, owner minor and node id in use. |
| `fh_sign` | bool | `true` | Sign NFS file handles so a client cannot forge one. `false` hands out unsigned handles. Any value but a JSON boolean is reported and signing stays on. |
| `fh_key` | string | - | File-handle signing key: 32 hex characters (128 bits). Unset, the key is read from `state_dir`, or generated and persisted there. Nodes that do not share a `kv_module` must share this key to verify each other's handles. A key of the wrong length or with a non-hex character turns signing off, with an error logged. |
| `node_id` | int | derived | This instance's id (1..65534) in the key space of a shared `kv_module`: every persisted recovery and NSM monitor record is scoped to it, and a restart reloads only its own records. Unset, it is derived by hashing the hostname, the chimera version and the machine id, so it changes whenever any of them does -- in particular on every upgrade -- and the restarted server then finds no records to reclaim from. Pin it on any deployment where NFSv4 recovery or NLM lock reclaim across a restart matters. Unrelated to `CHIMERA_NODE_ID` (the client ID grant), despite the name. |
| `max_exports` | int | `4096` | Maximum number of NFS exports that may exist at once (1..65535). Distinct from the export id space, which is always 1..65535; creating an export past this cap fails. Any other value stops the daemon at startup. |
| `data_server` | bool | `false` | pNFS data-server mode: bind only the NFSv4 service (no portmap/mount/NLM) so a DS can share a host with its MDS. |
| `auth` | object | - | RPCSEC_GSS Kerberos; see [below](#serverprotocolsnfsauth). |
| `versions` | object | - | Per-version settings, in the blocks `"3"` and `"4"`. |

#### `server.protocols.nfs.auth`

| Key | Type | Default | Description |
|---|---|---|---|
| `kerberos_enabled` | bool | `false` | Accept RPCSEC_GSS Kerberos (`krb5`, `krb5i`, `krb5p`) from NFS clients; an export's `sec` list decides which flavors it takes. Startup aborts when the keytab cannot be registered or the build has no GSSAPI provider. |
| `kerberos_keytab` | string | - | Keytab used to accept Kerberos contexts. If unset, the default keytab (`KRB5_KTNAME`) applies. |
| `principal_map_only` | bool | `false` | Map Kerberos principals only through the runtime principal map (`/api/v1/principal_map`). An unmapped principal gets the anonymous identity; no realm is stripped, a principal with a slash is not root, and the password database is not read. uid 0 comes only from an entry that names it. Off, the runtime map is consulted first and the usual rules follow. Anything but a boolean stops the daemon. |

#### `server.protocols.nfs.versions.3`

NFSv3 and the MOUNT, NLM (lock manager), NSM (statd) and portmap services
that come with it.

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | bool | `true` | `false` is NFSv4 only mode: bind only the NFSv4 service (no portmap/mount/NLM/NSM), and NFSv3 calls get PROG_MISMATCH; the other keys of this block are then ignored. With NFSv4 not offered either (no client ID grant) there is nothing to serve and startup fails. Do not set it to `false` on a `data_server` that clients reach over NFSv3 (a pNFS data server's version defaults to 3). Any value but a JSON boolean stops the daemon at startup. |
| `drc` | bool | `false` | NFSv3 duplicate-request cache: replay the cached reply of a retransmitted non-idempotent op instead of re-executing it. |
| `drc_persist` | bool | `true` | Write the NFSv3 reply cache (`drc`) through to `kv_module`. `false` keeps the cache in memory only, which avoids one KV put per cacheable reply at the cost of replays across a restart. Ignored on `memkv`. |
| `nsm_persist` | bool | `true` | Persist NSM/statd state (state number and per-host monitor records) in `kv_module` so a restart notifies lock holders and opens the NLM grace window. `false` keeps it in memory even on a persistent store: no reboot notify, no NLM grace. Ignored on `memkv`. Monitor records are scoped to `server.protocols.nfs.node_id`: leave that derived and an upgrade or a hostname change makes the restart find none, so pin it where reclaim matters. |
| `nsm_name` | string | hostname | Name this server sends as `mon_name` in SM_NOTIFY after a restart. Clients' statd only act on a notify whose name matches the server name they mounted, so behind a load balancer or Kubernetes Service set it to that service name or address. With `nsm_persist` false the name is only used by SM_SIMU_CRASH. |
| `nsm_monitor_expiry` | int (s) | `86400` | A persisted NSM monitor record not renewed for this long (1..2147483647) is dropped at the next restart instead of notified, so a client that is gone for good stops being notified and stops holding the NLM grace window open. A record is rewritten once it is older than half the expiry, checked every quarter of the expiry, while the client holds locks or stays connected; age is measured against the time this node was last known alive, so server downtime does not count. Monitor records written by a release before this format are not reloaded: the first restart after upgrading sends no reboot notify and holds no NLM grace window. Ignored when `nsm_persist` is false. |
| `mount_port` | int | `20048` | MOUNT protocol listen port. |
| `lockmgr_port` | int | `32803` | NLM (NFSv3 lock manager) port. |
| `external_portmap` | bool | `false` | Register with an external `rpcbind`/portmap instead of the built-in one. |
| `portmap_hostname` | string | - | Hostname/IP to advertise in portmap registrations. Ignored with `external_portmap`. |
| `portmap_port` | int | `111` | Listen port of the built-in portmap/rpcbind service (not used with `external_portmap`). |

#### `server.protocols.nfs.versions.4`

| Key | Type | Default | Description |
|---|---|---|---|
| `lease_time` | int (s) | `90` | NFSv4 lease duration (1..2147483647). |
| `grace_time` | int (s) | `180` | NFSv4 grace period (state reclaim window) after a restart, or after this node imports the clients of a failed peer, 1..2147483647. Also how long non-reclaim LOCK and LOCKT are refused after a backend reports that claims it kept may be lost. |
| `courtesy_time` | int (s) | `86400` | How long expired-but-courteous client state is retained (1..2147483647). |
| `delegations` | bool | `false` | Hand out NFSv4 read/write delegations. |
| `session_slots` | int | `256` | Max in-flight compounds per NFSv4.1 session. The slot table is static: SEQUENCE reports the highest and target slot ids as the slot count minus one and never changes them, and the server never sends `CB_RECALL_SLOT`, so the count a client negotiates at `CREATE_SESSION` is the count it keeps. At `CREATE_SESSION` the fore channel's `ca_maxrequestsize` and `ca_maxresponsesize` are clamped to 1 MiB plus 64 KiB (the largest message the server accepts) and `ca_maxoperations` to 64, and the clamped values are returned. |
| `drc` | bool | `false` | Persist the NFSv4.1 session reply cache: each cached reply is written through to `kv_module` and the server advertises `CREATE_SESSION4_FLAG_PERSIST`, so a client's retransmit of a non-idempotent op replays its cached reply across a server restart. Client recovery records are persisted either way. |
| `clientid_allocator` | object | - | NFSv4 client ID allocator: a Type 1 grant, for tests or a supervisor that rewrites the file on every start, or a Type 2 grant whose epoch comes from a VFS module. NFSv4 needs a client ID grant; see [NFSv4 client ID grant](#nfsv4-client-id-grant). A value that is not an object, or one longer than 4095 bytes as text, stops the daemon at startup. |
| `pnfs` | object | - | pNFS metadata-server settings; see [below](#serverprotocolsnfsversions4pnfs). |

#### `server.protocols.nfs.versions.4.pnfs`

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | bool | `false` | Act as a pNFS metadata server (MDS). |
| `data_servers` | array | `[]` | Data-server descriptors (below). |

Each entry of `data_servers`:

| Key | Type | Default | Description |
|---|---|---|---|
| `tcp` | string | required | The data server's TCP address handed to clients, as `host` or `host:port` (the port defaults to 2049). |
| `rdma` | string | - | An additional RDMA address, as `host` or `host:port` (the port defaults to 20049), advertised as the preferred address alongside `tcp`, so RDMA-capable clients use RDMA and others fall back to TCP. |
| `backing_path` | string | required | Chimera VFS path (an `nfs`-module mount) the MDS uses to create backing files on the DS. |
| `version` | int/string | `3` | NFS version clients use to reach the DS: `3` or `4` (an integer or a string), `"4.0"`, or `"4.1"`. `4` alone means NFSv4.1. |

A problem with an entry is logged as
`config: server.protocols.nfs.versions.4.pnfs.data_servers: entry <i>: <text>`.
An entry without `tcp` or `backing_path`, with an unsupported `version` or
with a `tcp` address that does not parse is skipped; one whose `rdma` address
does not parse is kept without the RDMA address; the other entries, and
startup, go on. Any other key in an entry is logged as
`config: server.protocols.nfs.versions.4.pnfs.data_servers.<i>.<key>: unknown parameter`
and stops the daemon, like any unknown key under `server.protocols`.

#### NFSv4 client ID grant

NFSv4 is offered only when this process has been granted a client ID
namespace, so that client IDs are never reused across restarts or between
Chimera processes. The grant comes from the process that starts Chimera (the
supervisor), as three environment variables:

| Variable | Range | Meaning |
|---|---|---|
| `CHIMERA_NODE_ID` | 1..1023 | Unique per node in the fleet. Unrelated to `server.protocols.nfs.node_id`. |
| `CHIMERA_INSTANCE` | 0..15 | Unique per Chimera process on the node. A pNFS data server is a separate process and needs its own (Node ID, Instance). |
| `CHIMERA_GENERATION` | 1..1048575 | **New on every start**, never repeated for that (Node ID, Instance). Reusing a Generation reissues client IDs that clients still hold. |

All three must be set, as decimal integers. Alternatively
`server.protocols.nfs.versions.4.clientid_allocator` can hold the same grant
as an object (`{"schema": 1, "backend": "local", "type": 1, "kwargs":
{"version": 0, "node_id": N, "instance": I, "generation": G}}`), but its
Generation is fixed, so use it only for tests or with a supervisor that
rewrites the file on every start.

A Type 2 grant (`{"schema": 1, "backend": "local", "type": 2, "kwargs":
{"node_id": N}}`, N in 1..4095) has no Generation and needs no supervisor. The
epoch of every client ID comes from the one loaded VFS module that supplies it
(`get_epoch`, see `docs/vfs-module-sdk.md`), so a restart mints into a newer
epoch as long as that module's clock keeps moving forward across restarts.

| Situation | Result |
|---|---|
| Neither the variables nor the object | Chimera starts without NFSv4: clients fall back to NFSv3, the log says "NFSv4 is NOT offered" and the metric `chimera_nfs4_offered` is `0`. |
| Both the variables and the object | Startup fails. |
| A partial or invalid grant (a missing or non-decimal variable, an unknown key, Node ID 0) | Startup fails, with the reason logged. |
| A Type 2 object and no loaded VFS module supplies an epoch, or more than one does | Startup fails, with the reason logged. |

**Upgrading:** a server upgraded from a release without this requirement
starts serving NFSv3 only until a grant is supplied. This first grant (Type 1)
is a proof of concept: making a fresh Generation on every start is the
supervisor's job. See `docs/design/nfs4_clientid_allocator.md`.

#### `server.protocols.smb`

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | bool | `false` | Serve SMB and the `shares` section. A config with `shares` and SMB off fails startup. |
| `port` | int | `445` | SMB listen port. |
| `connection_placement` | string | `server` value | Worker placement for SMB connections. See [Connection placement](#connection-placement). |
| `min_dialect` | string | `"2.0.2"` | Lowest SMB dialect offered: `"2.0.2"`, `"2.1"`, `"3.0"`, `"3.0.2"` or `"3.1.1"`. Every dialect from it up to 3.1.1 is offered. Any other value stops the daemon at startup. |
| `encryption` | string | `"off"` | SMB3 transport encryption: `"off"` does not offer it; `"available"` offers it, and each client decides whether to encrypt (Chimera's own SMB client, with `seal=yes`, encrypts only against `"enabled"` or `"required"`); `"enabled"` encrypts every authenticated session that can encrypt; `"required"` also refuses authenticated sessions that cannot. Anonymous sessions are never forced to encrypt. A share's `encrypt_data` requires transport encryption for that share under any mode, so with this off the server still offers encryption when a share sets it. Any other value stops the daemon at startup. |
| `encryption_ciphers` | array | all four | The ciphers the server may select, by name in either case: `"AES-128-CCM"`, `"AES-128-GCM"`, `"AES-256-CCM"`, `"AES-256-GCM"`. A cipher left out is never selected. Order does not matter: an SMB 3.1.1 client gets the first cipher in its own list that this list allows, and a client with none of them gets no cipher (the negotiate response says so with cipher 0). SMB 3.0 and 3.0.2 have one cipher, AES-128-CCM: without it those clients still connect but cannot encrypt, and `"required"` refuses their sessions; the daemon logs this at startup. An unknown name, a value that is not an array, or a list that allows no cipher while the server supports encryption (`encryption` not off, or a share with `encrypt_data`), stops the daemon at startup. |
| `compression` | bool | `false` | Offer SMB3 transport compression; it is used when the client opts in. |
| `leases` | bool | `false` | Grant SMB2 leases. Off, a lease request is answered with lease state NONE: clients run uncached and no lease break can stall a conflicting open. |
| `oplocks` | bool | `false` | Grant legacy SMB oplocks. Off, an oplock request is answered with `OPLOCK_LEVEL_NONE`. |
| `directory_leases` | bool | `false` | Advertise `SMB2_GLOBAL_CAP_DIRECTORY_LEASING` and grant read/handle leases on directory opens (SMB 3.0 and later, version 2 lease requests only). |
| `persistent_handles` | bool | `false` | Enable SMB durable/persistent handles (needed for Continuous Availability). |
| `acl_inherited_canonicalize` | bool | `true` | Canonicalize inherited ACLs on SMB. |
| `replay_pending_windows` | bool | `false` | Answer a replayed durable-v2 CREATE that collides with a still-deferred CREATE the way Windows servers do (`STATUS_ACCESS_DENIED`, and no replay detection while the original waits on a share conflict). The default answers `STATUS_FILE_NOT_AVAILABLE`, which clients retry until the original create completes. MS-SMB2 does not specify this race; the two profiles are mutually exclusive. |
| `allow_anonymous_access` | bool | `true` | MS-SMB2 AllowAnonymousAccess. On, an anonymous (null-session) SMB logon may connect to IPC$ and to any share whose `anonymous_access` allows it. Off, a connection on which only anonymous logons have succeeded is closed, without a reply, at its first request that verifies its session (MS-SMB2 3.3.5.2.9): any request but NEGOTIATE and SESSION_SETUP, except an unsigned CANCEL and an unsigned ECHO that is encrypted or carries SessionId 0. So on such a connection no share's `anonymous_access` comes into play. A connection that has had a successful non-anonymous logon is not affected, including its anonymous sessions. Any value but a JSON boolean stops the daemon at startup. |
| `max_async_credits` | int | `512` | Per-connection ceiling on outstanding asynchronous (`STATUS_PENDING`) operations. A blocking named-pipe READ, a CHANGE_NOTIFY and an LSARPC lookup waiting on the identity resolver go asynchronous until the connection holds one less than this many; past that the READ and the CHANGE_NOTIFY are refused with `STATUS_INSUFFICIENT_RESOURCES` and the lookup is answered from the caches. |
| `fs_physical_bytes_per_sector` | int | `4096` | Physical sector size, in bytes, reported in `FileFsSectorSizeInformation` (0..4294967295). |
| `fs_sector_size_flags` | int | `3` | `Flags` reported in `FileFsSectorSizeInformation` (0..4294967295). The default sets `SSINFO_FLAGS_ALIGNED_DEVICE` (1) and `SSINFO_FLAGS_PARTITION_ALIGNED_ON_DEVICE` (2). |
| `multichannel` | array | - | Network interfaces advertised for multichannel; see [below](#serverprotocolssmbmultichannel). |
| `auth` | object | - | Kerberos authentication; see [below](#serverprotocolssmbauth). |

#### `server.protocols.smb.auth`

Kerberos authentication for SMB. Winbind is configured in
[`server.smb_auth`](#serversmb_auth).

| Key | Type | Default | Description |
|---|---|---|---|
| `kerberos_enabled` | bool | `false` | Enable Kerberos authentication. |
| `kerberos_keytab` | string | - | Path to the Kerberos keytab. |
| `kerberos_realm` | string | - | Kerberos realm. |
| `kerberos_anonymous_fallback` | bool | `false` | Serve an authenticated Kerberos principal as uid/gid 65534 when `server.smb_auth.winbind_enabled` is off. Off, a Kerberos logon without winbind is refused with `NT_STATUS_LOGON_FAILURE`. Ignored when `server.smb_auth.winbind_enabled` is set. |

#### `server.protocols.smb.multichannel`

An **array** of NIC descriptors advertised to SMB clients for multichannel.

| Key | Type | Default | Description |
|---|---|---|---|
| `address` | string | required | Interface address/IP (IPv4 or IPv6). |
| `speed` | int | required | Link speed in **Gbps**, 1 to 1000000 (e.g. `100` for 100 GbE, `10` for 10 GbE); reported to clients as bits per second. Values above 1600 are logged at startup as a likely Mbps figure. |
| `rss` | bool | `false` | Advertise this NIC as RSS-capable (`RSS_CAPABLE` in `FSCTL_QUERY_NETWORK_INTERFACE_INFO`). A Windows client without RDMA opens several TCP connections only to an RSS- or RDMA-capable address, so set this to use multichannel over a single NIC. Chimera already spreads those connections across its core threads; the flag only changes what is advertised. |
| `rdma` | bool | `false` | Advertise this NIC as RDMA-capable and listen for SMB Direct. Independent of `rss`; set both so an RDMA client uses SMB Direct while a TCP-only client falls back to RSS. |

At most 16 interfaces may be listed; a longer list stops the daemon at
startup. So does a value that is not an array of objects, and an entry whose
`address` or `speed` is missing or invalid, or whose `rss` or `rdma` is not a
boolean; a missing `rss` or `rdma` is `false`. Any other key in an entry is
logged as `config: server.protocols.smb.multichannel.<i>.<key>: unknown parameter`
and stops the daemon, like any unknown key under `server.protocols`. Example:

```json
{
    "server": {
        "protocols": {
            "smb": {
                "multichannel": [
                    { "address": "192.0.2.10", "speed": 100, "rss": true, "rdma": false }
                ]
            }
        }
    }
}
```

#### `server.protocols.s3`

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | bool | `false` | Serve S3 and the `buckets` section. A config with `buckets` and S3 off fails startup. |
| `port` | int | `5000` | S3 listen port. |
| `connection_placement` | string | `server` value | Worker placement for S3 connections. See [Connection placement](#connection-placement). |
| `bucket_root` | string | first mount | VFS path under which a runtime `CreateBucket` creates the new bucket's directory. Unset, the first entry of `mounts` (`/<mount-name>`); with neither, runtime bucket creation is disabled. |
| `anon` | object | nobody/nogroup | Identity an unbound S3 access key acts as (below). |

`anon`:

| Key | Type | Default | Description |
|---|---|---|---|
| `uid` | int | `65534` | POSIX user ID for unbound keys (0..4294967295). |
| `gid` | int | `65534` | POSIX group ID for unbound keys (0..4294967295). |

#### `server.protocols.fuse`

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | bool | `false` | Serve the `fuse_mounts` section as local kernel FUSE mounts. Linux only; the daemon must run as root to issue the mounts. |
| `io_uring` | bool | `true` | Carry FUSE requests over io_uring (FUSE-over-io_uring) whenever the kernel offers it: Linux 6.14+ with the `fuse` module's `enable_uring` parameter set. Otherwise, or when `false`, mounts use plain `/dev/fuse` reads and writes. |

### Invalid parameters

These rules apply to the `server` section and everything under it, and to the
names of the top-level sections. Each problem is logged as one error line,
`config: <path>: <text>`, where `<path>` is the dotted path from the top of
the file, for example:

```
config: server.protocols.nfs.versions.4.leas_time: unknown parameter
config: server.protocols.nfs.versions.4.lease_time: expected an integer, got a string
config: server.protocols.nfs.node_id: 70000 is out of range 1..65534
```

| Case | What happens |
|---|---|
| Key has no row in the tables above, outside `server.protocols` | Error line `config: <path>: unknown parameter`; ignored; startup continues. |
| Key has no row in the tables above, anywhere under `server.protocols` (a `multichannel` interface and a `data_servers` entry included) | Error line `config: <path>: unknown parameter`; the daemon exits with status 1 once the rest of the `server` section and the keys of every `exports` entry have been checked, as for the keys listed below. |
| Value has the wrong JSON type | Error line naming the path, the type expected and the type found; the default stays; startup continues. |
| Integer out of range | Error line naming the path, the value and the range; the default stays; startup continues. |
| A block (`protocols`, a protocol, `versions`, `auth`, ...) is not a JSON object | Treated as a wrong type: one error line for the block; everything inside it stays at its defaults. |
| Unknown key inside an entry of `server.vfs` | Error line `config: <path>: unknown parameter`, where the path names the entry by module name, for example `server.vfs.cairn.confg`; the key is ignored and the rest of the entry is read as usual; startup continues. An entry of `server.protocols.smb.multichannel` or `server.protocols.nfs.versions.4.pnfs.data_servers` is named by its index from 0, for example `server.protocols.smb.multichannel.0.rmda`, and an unknown key there stops the daemon, as in the row above. |
| Unknown top-level section name | Error line `config: <name>: unknown parameter`; ignored. |

Every problem in the file is reported, not just the first. A boolean accepts
only a JSON boolean: `"true"`, `1` or `null` is reported and the default stays
(for `fh_sign`, signing stays on). An integer accepts only a JSON integer, so
`90.0` and `"90"` are reported too.

**Keys that stop the daemon.** A bad value in any of these eight is reported
like any other problem, and then the daemon exits with status 1 once the rest
of the `server` section and the keys of every `exports` entry have been
checked, because the fallback would be weaker than what was asked for (a typo
in a security setting must not leave encryption off):

- `server.protocols.smb.allow_anonymous_access`
- `server.protocols.smb.encryption`
- `server.protocols.smb.encryption_ciphers`
- `server.protocols.smb.min_dialect`
- `server.protocols.smb.multichannel`
- `server.protocols.nfs.max_exports`
- `server.protocols.nfs.versions.3.enabled`
- `server.protocols.nfs.versions.4.clientid_allocator`

**Unknown keys under `server.protocols`.** For the same reason, an unknown key
anywhere under `server.protocols` stops the daemon the same way: a misspelt
key leaves its setting at the default, so `"encrytpion": "required"` would
otherwise start with encryption off, and a misspelt `enabled` under
`versions.3` would leave NFSv3 on. This covers the `protocols` block itself
(an unknown protocol name), each protocol block, the `auth`, `versions` and
`pnfs` blocks, the S3 `anon` block, and each `multichannel` interface and
`data_servers` entry. An unknown key elsewhere in the `server` section, or an
unknown top-level section name, is still only logged.

**Exports.** An [`exports`](#exports-nfs) entry accepts only the keys `path`,
`export_id`, `access`, `squash`, `anonuid`, `anongid`, `sec` and `acceptor`.
Any other key is logged as `config: exports.<name>.<key>: unknown parameter` and stops
the daemon, since ignoring it could bring the export up more openly than
written (read-write, or unsquashed). The keys of every entry are checked
together with the `server` section, before a problem in either stops the
daemon, so one run reports all such keys along with a bad `server` value. The
values of the accepted keys are checked later, as the exports are created,
and keep their own messages (for example
`Invalid export '/nfs' squash value 'yes' (expected none/root/all)`); an
invalid value also stops the daemon.

**No protocol enabled.** When none of `server.protocols.nfs.enabled`,
`server.protocols.smb.enabled`, `server.protocols.s3.enabled` and
`server.protocols.fuse.enabled` is `true`, as in a file still in the old flat
form, the daemon logs one line:
`No protocol is enabled: set server.protocols.<nfs|smb|s3|fuse>.enabled to serve`.
A file that declares no `shares`, `exports`, `buckets` or `fuse_mounts` then
starts and serves nothing. A file that declares any of them stops the daemon:
each protocol is off by default, so the first such section that is checked
fails with `Config declares SMB shares but server.protocols.smb.enabled is false`
or its NFS (exports), S3 (buckets) or FUSE (FUSE mounts) form. An old-form
`exports` entry that uses `options`, `root_squash`, `all_squash` or
`no_root_squash` stops the daemon even earlier, as an unknown export key.

### Renamed and removed keys

Earlier releases read the keys and values below; none of them is read any
more. An old key, if present, is reported as an unknown parameter like any
other stray key: logged only at its old place in the `server` section or at
the top level, and stopping the daemon where it falls under
`server.protocols` (an old key inside a `data_servers` entry, or an old name
written inside a new block). The last rows say what happens to the old values
and to the old keys of an `exports` entry. An old-form file that declares
shares, exports, buckets or FUSE mounts does not start; see "No protocol
enabled" under [Invalid parameters](#invalid-parameters). This table is the
only place the old names appear.

| Old key | New path, or removed |
|---|---|
| `server.nfs_enabled` | `server.protocols.nfs.enabled` |
| `server.nfs_port` | `server.protocols.nfs.port` |
| `server.nfs_max_exports` | `server.protocols.nfs.max_exports` |
| `server.nfs_server_scope` | `server.protocols.nfs.server_scope` |
| `server.nfs_fh_sign` | `server.protocols.nfs.fh_sign` |
| `server.nfs_fh_key` | `server.protocols.nfs.fh_key` |
| `server.nfs4_node_id` | `server.protocols.nfs.node_id` |
| `server.data_server` | `server.protocols.nfs.data_server` |
| `server.rdma` | `server.protocols.nfs.rdma` |
| `server.rdma_hostname` | `server.protocols.nfs.rdma_hostname` |
| `server.rdma_port` | `server.protocols.nfs.rdma_port` |
| `server.nfs_auth` (`kerberos_enabled`, `kerberos_keytab`) | `server.protocols.nfs.auth` (same contents) |
| `server.nfs3_disabled` | `server.protocols.nfs.versions.3.enabled`, inverted: `"nfs3_disabled": true` becomes `"enabled": false` |
| `server.nfs3_drc` | `server.protocols.nfs.versions.3.drc` |
| `server.nfs3_drc_persist` | `server.protocols.nfs.versions.3.drc_persist` |
| `server.nfs3_nsm_persist` | `server.protocols.nfs.versions.3.nsm_persist` |
| `server.nfs3_nsm_monitor_expiry` | `server.protocols.nfs.versions.3.nsm_monitor_expiry` |
| `server.nfs_nsm_name` | `server.protocols.nfs.versions.3.nsm_name` |
| `server.mount_port` | `server.protocols.nfs.versions.3.mount_port` |
| `server.lockmgr_port` | `server.protocols.nfs.versions.3.lockmgr_port` |
| `server.external_portmap` | `server.protocols.nfs.versions.3.external_portmap` |
| `server.portmap_hostname` | `server.protocols.nfs.versions.3.portmap_hostname` |
| `server.portmap_port` | `server.protocols.nfs.versions.3.portmap_port` |
| `server.nfs4_lease_time` | `server.protocols.nfs.versions.4.lease_time` |
| `server.nfs4_grace_time` | `server.protocols.nfs.versions.4.grace_time` |
| `server.nfs4_courtesy_time` | `server.protocols.nfs.versions.4.courtesy_time` |
| `server.nfs4_delegations` | `server.protocols.nfs.versions.4.delegations` |
| `server.nfs4_session_slots` | `server.protocols.nfs.versions.4.session_slots` |
| `server.nfs4_drc` | `server.protocols.nfs.versions.4.drc` |
| `server.nfs4_clientid_allocator` | `server.protocols.nfs.versions.4.clientid_allocator` (same contents) |
| `server.pnfs` | `server.protocols.nfs.versions.4.pnfs` (same contents) |
| `server.pnfs.data_servers[].netid`, `.uaddr` (documented, never read) | `tcp` and `rdma` in each `server.protocols.nfs.versions.4.pnfs.data_servers` entry; each old key is reported as an unknown parameter and stops the daemon |
| `server.smb_enabled` | `server.protocols.smb.enabled` |
| `server.smb_port` | `server.protocols.smb.port` |
| `server.smb_min_dialect` | `server.protocols.smb.min_dialect` |
| `server.smb_encryption` | `server.protocols.smb.encryption` |
| `server.smb_encryption_ciphers` | `server.protocols.smb.encryption_ciphers` |
| `server.smb_compression` | `server.protocols.smb.compression` |
| `server.smb_leases` | `server.protocols.smb.leases` |
| `server.smb_oplocks` | `server.protocols.smb.oplocks` |
| `server.smb_directory_leases` | `server.protocols.smb.directory_leases` |
| `server.smb_persistent_handles` | `server.protocols.smb.persistent_handles` |
| `server.smb_acl_inherited_canonicalize` | `server.protocols.smb.acl_inherited_canonicalize` |
| `server.smb_replay_pending_windows` | `server.protocols.smb.replay_pending_windows` |
| `server.smb2_max_async_credits` | `server.protocols.smb.max_async_credits` |
| `server.smb_fs_physical_bytes_per_sector` | `server.protocols.smb.fs_physical_bytes_per_sector` |
| `server.smb_fs_sector_size_flags` | `server.protocols.smb.fs_sector_size_flags` |
| `server.smb_multichannel` | `server.protocols.smb.multichannel` (same contents) |
| `server.smb_auth.kerberos_enabled` | `server.protocols.smb.auth.kerberos_enabled` |
| `server.smb_auth.kerberos_keytab` | `server.protocols.smb.auth.kerberos_keytab` |
| `server.smb_auth.kerberos_realm` | `server.protocols.smb.auth.kerberos_realm` |
| `server.smb_auth.kerberos_anonymous_fallback` | `server.protocols.smb.auth.kerberos_anonymous_fallback` |
| `server.smb_named_streams` | `server.named_streams` (it also gates NFSv4 named attributes) |
| `server.s3_enabled` | `server.protocols.s3.enabled` |
| `server.s3_port` | `server.protocols.s3.port` |
| `s3_anon` (top level; `uid`, `gid`) | `server.protocols.s3.anon` (same contents) |
| `s3_bucket_root` (top level) | `server.protocols.s3.bucket_root` |
| `server.fuse_enabled` | `server.protocols.fuse.enabled` |
| `server.fuse_io_uring` | `server.protocols.fuse.io_uring` |
| `server.sync_delegation`, `server.sync_delegation_threads`, `server.async_delegation`, `server.async_delegation_threads` | Removed: set them in [`common`](#common-shared). |
| `root_squash`, `no_root_squash`, `all_squash` (keys of an `exports` entry) | Removed: use `squash`. Each now stops the daemon as an unknown export key. |
| `"root_squash"`, `"no_root_squash"`, `"all_squash"` (values of `squash`) | Removed: use `"root"`, `"none"`, `"all"`. Each now stops the daemon as an invalid `squash` value. |
| `options` (key of an `exports` entry) | Removed: use `access`. It stops the daemon as an unknown export key, like any other. |
| `encryption` as a boolean, as an integer 0-2, or as `"on"` or `"disabled"` | Removed: use `"off"`, `"available"`, `"enabled"` or `"required"`. Each now stops the daemon as an invalid value. |
| `compression` as an integer 0/1 | Removed: a boolean only. An integer is reported as the wrong type and compression stays off. |

### `filesystems`

An object keyed by filesystem name. The `memfs`, `diskfs` and `cairn` modules
each hold any number of named filesystems, and a mount of one of those modules
selects a filesystem by name. Each entry is created before any mount is
processed. An entry that already exists, such as a persistent `diskfs` or
`cairn` filesystem after a restart, is kept as it is, so the section can stay
in the config permanently.

| Key | Type | Default | Description |
|---|---|---|---|
| `module` | string | required | Module that holds the filesystem (`memfs`, `diskfs` or `cairn`). |
| `options` | string | - | Module-specific creation options. |

```json
{
    "filesystems": { "fs0": { "module": "memfs" } },
    "mounts":      { "data": { "module": "memfs", "path": "fs0" } }
}
```

A filesystem name is scoped to its module. A `memfs` filesystem and a `diskfs`
filesystem with the same name are distinct, but a JSON object cannot repeat a
key, so give them different names here.

### `mounts`

An object keyed by mount path. Each mount instantiates a VFS backend and
places it in the Chimera namespace at that path, the way `mount(8)` does on
Linux. A mount that fails stops the daemon at startup. It does not come up with
exports, shares or buckets over a missing root.

- A key without slashes (`"data"`) is the path `/data`; a key may also be a
  nested path (`"/projects/archive"`) or `"/"` itself.
- A mount at `"/"` is the namespace root. Without one, Chimera provides an
  empty, read-only root that holds only the directories the configured mount
  paths need, creating them as mounts are made and removing them as mounts go.
- Any other mount goes on a directory that must already exist -- in the root
  filesystem, or inside another mount -- except where its path runs through
  that built-in root, whose directories are made for it. A mount inside
  another mount (`"/data"` and `"/data/scratch"`) is how a filesystem is
  grafted into another's tree.
- Mounts are made in the order the file lists them, as `/etc/fstab`'s are: a
  mount inside another comes after it, and a mount at `"/"` covers what was
  mounted before it.
- As on Linux, `..` from a mount's root leads to the directory holding its
  mount point, and a mount point cannot be removed or renamed, nor its
  filesystem unmounted while other mounts sit inside it.

| Key | Type | Default | Description |
|---|---|---|---|
| `module` | string | required | VFS module name (`memfs`, `linux`, `diskfs`, `cairn`, `io_uring`, `nfs`, ...). |
| `path` | string | required | Backend-specific root. For passthrough modules (`linux`, `io_uring`) this is a host path; for `nfs` it's the upstream export; for `memfs`, `diskfs` and `cairn` it's the name of a filesystem declared under [`filesystems`](#filesystems), optionally followed by a path inside it (`fs0/projects`). The path must already exist unless `create` is set. |
| `create` | bool or object | `false` | Create `path`, and any missing parents, before mounting. `true` uses mode `0755`; `{ "mode": "0750" }` sets the mode as an octal string. The directories are owned by the server identity. A path that cannot be created stops startup. |
| `options` | string | - | Module-specific mount options (e.g. `"vers=4.1,rdma,port=20049"` for the `nfs` module). |
| `options`: `windows_acl` | token | off | Mount option (comma-separated in `options`, e.g. `"ro,windows_acl"`) that runs the mount with Windows-identity ACL behaviour, storing ACL principals by SID. Needs a module that stores ACLs natively (`memfs`, `diskfs`, `cairn`); on any other module the mount fails with `EINVAL`. Without a SID-capable identity handler (winbind), fetching an ACL that carries native SIDs fails by design. The engine makes the parent create/traverse decisions against the resolved ACL (exempt callers and the SMB traverse bypass are listed in the VFS module SDK guide). |

### `exports` (NFS)

An object keyed by export name. Each export publishes a VFS path
(`/<mount-name>[/subdir]`) over NFSv3/NFSv4.

An export name must be a single path component -- `"/share"` (or `"share"`)
-- or `"/"` for the root export. A nested name such as `"/a/b"` fails
startup: the NFSv4 pseudo-root publishes one directory entry per export and
clients walk a path one component at a time, so there is no `a` to walk
through and the export would be unmountable and invisible (RFC 7530
section 7.7). To serve a nested namespace, export `"/"` over a directory
tree instead; its intermediate directories are real and walkable.

| Key | Type | Default | Description |
|---|---|---|---|
| `path` | string | required | VFS path to export; a missing or non-string value fails startup. |
| `export_id` | int | auto | Stable id (1..65535) embedded in every NFS file handle minted for this export; auto-assigned when omitted. Clustered servers exporting the same directory must pin the same id so file handles stay valid across failover. Startup fails on an out-of-range or already-used id. |
| `access` | string | `"rw"` | Access mode, `"ro"` or `"rw"`; any other value fails startup. |
| `squash` | string | `"none"` | Credential squashing policy: `"none"`, `"root"`, or `"all"`, in either case; any other value fails startup. |
| `anonuid` | int | `65534` | Anonymous uid that squashed callers are mapped to (0..4294967295; anything else fails startup). |
| `anongid` | int | `65534` | Anonymous gid that squashed callers are mapped to (0..4294967295; anything else fails startup). |
| `sec` | array | any | Allowed RPC security flavors: any of `"sys"` (aka `"auth_sys"`), `"krb5"`, `"krb5i"`, `"krb5p"`. Absent or empty permits any flavor; a non-empty list rejects others (NFSv4: `NFS4ERR_WRONGSEC`). An unknown flavor, non-string entry, or non-array value fails startup (silently dropping one would leave the export open to any flavor). |
| `acceptor` | string | any | Server principal a caller's Kerberos context must have been accepted by, for example `"nfs/server.example.com@EXAMPLE.COM"`: the principal of the keytab key that decrypted the client's ticket. A request under another acceptor is refused (NFSv4 `NFS4ERR_ACCESS`, NFSv3 and MOUNT access denied) where the export's `sec` policy is checked, and so is one not under RPCSEC_GSS (NFSv4 `NFS4ERR_WRONGSEC`, NFSv3 and MOUNT access denied). The export stays visible in listings. With an acceptor, `sec` takes the Kerberos flavors only: absent or empty means `krb5`, `krb5i` and `krb5p`, and `sys` fails startup. Absent or empty permits any acceptor. A non-string value or one of 256 bytes or more fails startup. See [Kerberos acceptors](#kerberos-acceptors) below. |

#### Kerberos acceptors

A server with several service keys in its keytab can give each export to the
clients of one service: `acceptor` names the principal of the key that must have
decrypted the client's ticket.

- An export without an acceptor admits a caller under every key in the keytab.
  To separate the clients of two services, name an acceptor on every export
  they can reach, including `/`.
- A host or service principal (`host/client@REALM`, `nfs/client@REALM`) with no
  entry in the principal map acts as uid 0. Set `squash` to `root` on an export
  whose clients must not have that.
- The acceptor is checked on MOUNT, NFSv3 and NFSv4 requests. NLM lock requests
  are not checked.
- NFSv3 clients that mount with AUTH_SYS cannot mount an export with an
  acceptor. The Linux client sends its MOUNT request with AUTH_SYS, so use
  NFSv4 there.

Under Kerberos, NFSv4 client records are kept per acceptor: the server stores
the client owner a client sends (SETCLIENTID, EXCHANGE_ID) with the acceptor
appended, so the same owner sent to two server principals names two clients.
The stored key must fit the protocol's 1024-byte limit, so an owner longer
than 1024 - (acceptor length + 4) bytes is refused with `NFS4ERR_INVAL`.
Clients use far shorter owners.

### `shares`, `buckets`

Each is an object keyed by the published name. Both take a `path` that
points into the Chimera namespace (`/<mount-name>[/subdir]`). `shares` also
accepts these extra keys.

| Section | Key | Type | Default | Description |
|---|---|---|---|---|
| `shares` (SMB) | `path` | string | required | VFS path to share. |
| `shares` (SMB) | `continuous_availability` | bool | `false` | Advertise SMB Continuous Availability (requires `server.protocols.smb.persistent_handles`). |
| `shares` (SMB) | `encrypt_data` | bool | `false` | Require SMB3 transport encryption on this share (MS-SMB2 `SMB2_SHAREFLAG_ENCRYPT_DATA`): advertised at TREE_CONNECT, and any later request on the tree that did not arrive encrypted is refused with `STATUS_ACCESS_DENIED`. Applies whatever `server.protocols.smb.encryption` is set to. |
| `shares` (SMB) | `force_level2_oplock` | bool | `false` | Force level II oplocks on this share (MS-SMB2 `SMB2_SHAREFLAG_FORCE_LEVELII_OPLOCK`): the server grants at most read caching, so an exclusive or batch oplock is granted as level II and a lease loses its write and handle caching. |
| `shares` (SMB) | `anonymous_access` | bool | `false` | Let an anonymous (null-session, "guest" mount) SMB logon connect to this share. Off, its TREE_CONNECT is refused with `STATUS_ACCESS_DENIED`; IPC$ is open to it either way (but with the server's `server.protocols.smb.allow_anonymous_access` off, a connection with no non-anonymous logon is closed before any TREE_CONNECT, IPC$ included). A session that re-authenticates anonymously cannot open files on such a share through the trees it already holds (its CREATE is refused with `STATUS_ACCESS_DENIED`) until it re-authenticates as a real user; requests on handles it already holds are not refused by this check. The REST API's share create (`POST /api/v1/shares`) does not take it, so a share created that way refuses anonymous logons. With the server's `server.protocols.smb.allow_anonymous_access` off, it applies only on a connection that has also had a successful non-anonymous logon. An admitted anonymous logon runs as uid/gid 65534. It gets what Everyone ACEs and the "other" mode bits grant, and an ANONYMOUS LOGON ACE applies to it, but it is never one of Authenticated Users. Every anonymous logon has that same uid, so it is also the owner of anything uid 65534 owns: files other anonymous logons created, files created by NFS callers squashed to the default `anonuid`, and files of any account or Kerberos fallback session with uid 65534. On those it has the owner's mode bits, and holds READ_CONTROL and WRITE_DAC unless the ACL has an OWNER RIGHTS ACE that applies to the object: no DENY ACE removes them (MS-DTYP 2.5.3.2). Windows grants an anonymous logon Everyone's permissions only when "Network access: Let Everyone permissions apply to anonymous users" is enabled; chimera always does. Any value but a JSON boolean stops the daemon at startup. |
| `buckets` (S3) | `path` | string | required | VFS path backing the bucket. |

### `fuse_mounts`

Local kernel mounts of Chimera namespace paths, served by the daemon speaking
the FUSE protocol directly against `/dev/fuse`. Linux only, requires
`server.protocols.fuse.enabled`, and the daemon must run as root (the mount
syscall is issued directly, without a `fusermount` helper). Keyed by the host
mountpoint directory, which must exist.

```json
{
    "server":      { "protocols": { "fuse": { "enabled": true } } },
    "filesystems": { "data": { "module": "memfs" } },
    "mounts":      { "data": { "module": "memfs", "path": "data" } },
    "fuse_mounts": { "/mnt/chimera": { "path": "/data", "options": "allow_other" } }
}
```

| Key | Type | Default | Description |
|---|---|---|---|
| `path` | string | required | VFS path to mount (`/<mount-name>[/subdir]`, or `/` for the whole namespace). |
| `options` | string | - | Comma-separated: `allow_other` (other users may access the mount), `no_default_permissions` (skip kernel mode-bit enforcement), `attr_timeout_ms=<n>` / `entry_timeout_ms=<n>` (kernel attribute/entry cache lifetimes, default `1000`), `negative_timeout_ms=<n>` (kernel negative-dentry lifetime; defaults to `entry_timeout_ms` under `coherence=sync` and `0` under `coherence=ttl`), `coherence=sync\|ttl` (default `sync`), `direct_io` and `parallel_direct_writes` (default off; see below), `uring_depth=<n>` (io_uring entries per kernel queue, default `16` or `CHIMERA_FUSE_URING_DEPTH`; `0` keeps this mount off io_uring). |

Notes:

- With `server.protocols.fuse.io_uring` in effect the kernel keeps one
  request queue per possible CPU, and every queue needs `uring_depth` entries
  before the mount switches over. The depth is how many requests callers on
  one CPU can have in flight before the rest wait in the kernel. Each entry
  reserves about 1 MiB of buffer (the maximum request size), so a mount
  reserves roughly
  `CPUs x uring_depth` MiB — 768 MiB on a 48-CPU host at the default of 16.
  Pages become resident only as requests fill them (an idle mount costs
  little), but an entry that has carried a large read or write keeps them, so
  sustained large I/O from every CPU approaches the full reservation.
  The `CHIMERA_FUSE_URING_DEPTH` environment variable (0 to 1024) replaces
  the default for every mount without its own `uring_depth`; CI sets it to 2. The kernel
  offers io_uring only when the `fuse` module has `enable_uring` set
  (`echo Y > /sys/module/fuse/parameters/enable_uring`, or
  `fuse.enable_uring=1` on the kernel command line). The daemon logs
  `serving requests over io_uring` once the first request arrives that way.
- The FUSE request header carries only uid/gid, so backends cannot see
  supplementary groups; the default `default_permissions` mode has the kernel
  do mode-bit checks with the caller's full group list.
- POSIX byte-range locks (`fcntl` `F_GETLK`/`F_SETLK`/`F_SETLKW`) are served
  remotely through the shared lease layer, so they conflict correctly with
  NLM, NFSv4, and SMB2 locks on the same files.  A blocked `F_SETLKW` is
  cancellable by signal.  `flock(2)` stays kernel-local to the mount.
- Cross-protocol cache invalidation is pushed to the kernel: a write,
  truncate, chmod/chown/utimens, remove, or rename arriving through
  NFS/SMB/S3 (or another FUSE mount of the same share) invalidates the
  kernel's cached attributes, pages, and directory entries for the affected
  objects — including files the kernel knows only from a `stat`, and the
  changed directory's own attributes.  With coverage in force, cached pages
  also survive close/open cycles (`FOPEN_KEEP_CACHE`).
- `coherence=sync` (the default) makes that invalidation **synchronous and
  ordered**: a conflicting write elsewhere does not complete until this
  kernel's caches are invalidated, a foreign namespace mutation (create,
  remove, rename, link) does not return to its caller until this kernel's
  dentries for the affected names are dropped, and replies carry cache
  lifetimes only while backed by a live invalidation grant or directory
  watch.  Once one operation returns anywhere, the very next syscall on any
  FUSE mount of the share sees its effect — which is also what makes
  negative-dentry caching safe to enable by default.  Two narrow softenings
  keep concurrent cross-mount activity off the multi-second recovery
  deadlines, both arising only when two kernels race mutations on the *same*
  directory or file (where no cross-mount ordering exists to preserve): the
  raced mount converges asynchronously (microseconds) instead of blocking.
  Recovery deadlines bound the wait if a mount stops acknowledging
  invalidations (~5s for namespace gates, the lease break deadline for
  data).
- `direct_io` makes the daemon reply `FOPEN_DIRECT_IO` on every open, so the
  kernel never stages this mount's file data in its page cache: reads and
  writes reach the VFS as exact `(offset, length)` requests built straight
  from the calling process's pinned pages.  This is the server's choice, not
  the application's — it applies to a plain `open()` and imposes none of
  `O_DIRECT`'s alignment requirements on the caller.  It removes one memory
  copy per operation in each direction, and for a page-aligned writer it is
  what lets a write reach a backend's zero-copy device path.  It also removes
  readahead, read caching, and write batching, so small or repeated I/O gets
  dramatically slower — this is a switch for bulk streaming workloads, which
  is why it is off by default.  `parallel_direct_writes` additionally allows
  concurrent writers to one file instead of serializing them on the kernel's
  inode lock; it relaxes write atomicity between overlapping concurrent
  writes, so it is separately opt-in, but without it a multi-threaded write
  benchmark measures the inode lock rather than the data path.  Shared `mmap`
  of a file on a `direct_io` mount needs `FUSE_DIRECT_IO_ALLOW_MMAP`
  (kernel 6.6 / ABI 7.39 and later), which the daemon negotiates when
  offered and logs as `(no mmap)` when it is not.
- `coherence=ttl` restores the purely asynchronous model: invalidations are
  still pushed, but mutations never wait for peer acknowledgments and the
  `attr/entry` timeouts alone bound staleness.  One extra residual there
  falls back to the entry timeout: directory-entry names dropped by an
  overflowed event ring (the directory's attributes are still refreshed).
- If a previous daemon instance crashed and left a disconnected mount on the
  mountpoint, the next start detaches it and mounts fresh.
- An externally issued `umount` disconnects the mount; the daemon logs it and
  does not remount until restart.

### `users`

An **array** of built-in accounts (used by NFS/SMB auth and ownership mapping).

| Key | Type | Default | Description |
|---|---|---|---|
| `username` | string | required | Account name (entry skipped if missing). |
| `password` | string | `""` | Plaintext password (NFS/REST auth). |
| `smbpasswd` | string | `""` | SMB NT password hash. |
| `uid` | int | `0` | POSIX user ID. |
| `gid` | int | `0` | POSIX primary group ID. |
| `gids` | array of int | `[]` | Supplementary group IDs. |

### `s3_access_keys`

An **array** of S3 credentials. `access_key` and `secret_key` are required per
entry.

| Key | Type | Description |
|---|---|---|
| `access_key` | string | S3 access key ID. |
| `secret_key` | string | S3 secret access key. |
| `username` | string | Name of a `users` entry this key acts as. |
| `user_id` | string | S3 canonical user id reported as the `<Owner>` in ACL replies. Defaults to the access key. |
| `display_name` | string | Display name reported alongside it. Defaults to `username`. |

Every request authenticated with a key runs against the store as that user's
uid/gid, and objects and buckets it creates are owned by them. Authorization is
therefore the store's own ownership and mode bits — the same ones NFS and SMB
enforce — so a key can only reach what its user could reach over any other
protocol. Give two tenants two keys bound to two users and neither can read or
write the other's buckets.

```json
{
    "users": [
        { "username": "alice", "uid": 1001, "gid": 1001 },
        { "username": "bob",   "uid": 1002, "gid": 1002 }
    ],
    "s3_access_keys": [
        { "access_key": "AKIAALICE", "secret_key": "...", "username": "alice" },
        { "access_key": "AKIABOB",   "secret_key": "...", "username": "bob" }
    ]
}
```

`user_id` and `display_name` are S3 identity strings with no POSIX equivalent;
they name the principal in `GET ?acl` output and nowhere else. Access is decided
by the uid/gid `username` resolves to, never by these.

A key with no `username` — or one naming a user that does not exist — is
**unbound**: it acts as the anonymous identity set in
[`server.protocols.s3.anon`](#serverprotocolss3) rather than as root, and is
logged at startup. Such a key authenticates successfully but will be denied
anything the anonymous user may not do, so bind every key you expect to work.

### S3 access control

Buckets and objects are ordinary directories and files, so S3 access control is
projected onto their mode bits and enforced by the same VFS permission gate NFS
and SMB go through — there is no separate S3 ACL store to keep in agreement.

`x-amz-acl` on PutObject, CreateBucket and `PUT ?acl` maps to a mode:

| canned ACL | file | directory |
|---|---|---|
| `private` | 0600 | 0700 |
| `public-read` | 0644 | 0755 |
| `public-read-write` | 0666 | 0777 |
| `authenticated-read` | 0644 | 0755 |

An object created with no `x-amz-acl` is **private** (0600), matching S3's
default. A bucket created with none stays world-traversable (0755), because
reaching a public object requires search permission on the directory holding it.

`authenticated-read` is an approximation: a POSIX mode has no bit that
distinguishes "any authenticated principal" from "everyone", so it is treated as
`public-read` — slightly more permissive than S3.

`GET ?acl` reverses the projection, reporting the owner with FULL_CONTROL plus
an AllUsers READ or WRITE grant when the world bits are set.

### Full server example

```json
{
    "common": {
        "tcp_flavor": "plain",
        "sync_delegation": true,
        "sync_delegation_threads": 16,
        "async_delegation": false,
        "async_delegation_threads": 8
    },
    "server": {
        "threads": 16,
        "metrics_port": 9000,
        "rest_http_port": 8080,
        "protocols": {
            "nfs": {
                "enabled": true,
                "versions": {
                    "4": { "delegations": true }
                }
            },
            "smb": {
                "enabled": true,
                "encryption": "enabled",
                "persistent_handles": true
            },
            "s3": { "enabled": true }
        }
    },
    "filesystems": {
        "data": { "module": "memfs" }
    },
    "mounts": {
        "data": { "module": "memfs", "path": "data" }
    },
    "exports": {
        "/nfs": {
            "path": "/data",
            "export_id": 1,
            "access": "rw",
            "squash": "root",
            "sec": ["sys", "krb5"]
        }
    },
    "shares":  { "data": { "path": "/data", "continuous_availability": true } },
    "buckets": { "data": { "path": "/data" } },
    "users": [
        { "username": "alice", "password": "secret", "uid": 1000, "gid": 1000 }
    ],
    "s3_access_keys": [
        { "access_key": "AKIDEXAMPLE", "secret_key": "wJalrXUtnFEMI...", "username": "alice" }
    ]
}
```

---

## Client configuration

The client library (`chimera_client_init_json`) reads the shared `common`
section, the `users` array, and a dedicated **`config`** section. It does not
read `server`/`mounts`/`exports`/`shares`/`buckets`.

### `config` section

| Key | Type | Default | Description |
|---|---|---|---|
| `core_threads` | int | `16` | Core event-loop worker threads. |
| `sync_delegation` | bool | `true` | Enable the synchronous delegation pool. |
| `sync_delegation_threads` | int | `64` | Synchronous delegation pool size. |
| `async_delegation` | bool | `false` | Enable the asynchronous delegation pool. |
| `async_delegation_threads` | int | `8` | Asynchronous delegation pool size. |
| `cache_ttl` | int (s) | `60` | Metadata (attribute) cache TTL. |
| `max_fds` | int | `1024` | Maximum concurrent open file descriptors. |
| `kv_module` | string | - | Key-value module for client-side state. |
| `vfs` | object | - | Per-module config, keyed by module name; each value is `{ "path": ..., "config": ... }` (both strings). Used to register/point at VFS modules. |

> The `common.*` delegation keys override the values in `config`. The daemon
> reads its delegation settings from `common` only.

### Client example

```json
{
    "common": { "tcp_flavor": "plain" },
    "config": {
        "core_threads": 8,
        "cache_ttl": 30,
        "max_fds": 4096
    },
    "users": [
        { "username": "alice", "uid": 1000, "gid": 1000 }
    ]
}
```

### fio benchmark engine

The bundled fio engine (`src/fio`) reads the same `common` section and is
otherwise driven by fio job-file options rather than the `config` section:

| fio option | Type | Default | Description |
|---|---|---|---|
| `chimera_config` | string | - | Path to a Chimera JSON config file (for its `common` section and module/mount definitions). |
| `chimera_log` | string | - | Redirect Chimera/libevpl logging to this file. |
| `chimera_debug` | bool | `false` | Enable debug-level logging. |
| `chimera_buffer_size` | int | `0` (auto) | Override the libevpl buffer-pool size; `0` auto-sizes from the job's `iodepth x bs`. |

---

## VFS module options

These keys go inside a module's `config` object - either the per-mount config or,
for plugins, the `config` under `server.vfs.<name>`.

### `memfs` (in-memory)

| Key | Type | Default | Description |
|---|---|---|---|
| `block_size` | int | `65536` | Block size in bytes (power of two, 4 KiB-1 MiB). |
| `fsid` | int/string | random | Stable filesystem ID so handles survive a restart. |
| `noatime` | bool | `false` | Disable atime updates (default keeps relatime semantics). |

### `linux` and `io_uring` (passthrough)

| Key | Type | Default | Description |
|---|---|---|---|
| `readdir_verifier` | bool | `false` | Emit/validate a readdir cookie verifier. |
| `max_inflight` | int | `1024` | `io_uring` only: maximum in-flight VFS requests per worker, from 1 to 8192. Each worker reserves four ring entries per request (the kernel rounds the entry count up to a power of two). Can also be set with `CHIMERA_IO_URING_MAX_INFLIGHT`; explicit module configuration takes precedence. Invalid values abort initialization; allocation failures do not silently reduce the requested size. |

The VFS rings are independent of libevpl's `common.io_uring_entries` /
`EVPL_IO_URING_ENTRIES`. CI sets `CHIMERA_IO_URING_MAX_INFLIGHT=256`, reducing
each VFS worker ring from 4096 to 1024 entries together with its request limit.
Pass `max_inflight` in the JSON module initialization configuration; it is
not a per-mount option. The environment variable also reaches clients created
by the POSIX layer. The shared worker-pool ring remains 256 entries.

### `cairn` (RocksDB-backed, plugin)

| Key | Type | Default | Description |
|---|---|---|---|
| `path` | string | required | Directory holding the `metadb`/`datadb` RocksDB stores. |
| `cache` | int (MB) | `64` | Block-cache budget, split ~1/4 metadb / ~3/4 datadb. |
| `compression` | bool | `true` | LZ4-compress `datadb` (`metadb` is always uncompressed). |
| `bloom_filter` | bool | `true` | Enable bloom filters on both stores. |
| `statistics` | bool | `false` | Collect RocksDB statistics (diagnostics). |
| `noatime` | bool | `false` | Disable atime updates. |
| `initialize` | bool | `false` | Destroy and recreate the databases at mount. **Erases data.** |

### `diskfs` (persistent, block-device backed)

The `config` object takes a `devices` array plus filesystem-level knobs.

| Key | Type | Default | Description |
|---|---|---|---|
| `devices` | array | required | Backing devices (below). |
| `initialize` | flag | `false` | `mkfs` (format) the filesystem at mount. **Erases data.** |
| `noatime` | bool | `false` | Disable atime updates. |
| `mtime_defer_ms` | int (ms) | `1000` | Coalescing window for deferred mtime updates (`0` writes mtime on every write). |
| `intent_log_size` | int (bytes) | `1073741824` (1 GiB) | Size of the device-0 intent (redo) log; a larger log lets more redo records pipeline before the ring laps. Persisted in the superblock at format time (a remount uses the formatted value). Must fit device 0's first allocation group alongside the superblock and per-AG log; floored at 4 MiB. The block cache default scales with this. A single ALLOCATE (fallocate) is one transaction, so the log also caps how large a range one ALLOCATE can reserve: past half the log (or past what one redo header can describe) it fails with NOSPC. |
| `block_cache_blocks` | int | `0` (2x the intent-log block count) | Resident block-buffer cap (`0` = default; floored at 1.5x the intent-log block count). |
| `inode_cache_inodes` | int | `262144` | Resident inode cap (`0` = default). |
| `block_layout` | bool | `false` | Source RFC 5663 pNFS **block** layouts (mutually exclusive with `scsi_layout`). |
| `scsi_layout` | bool | `false` | Source RFC 8154 pNFS **SCSI** layouts (mutually exclusive with `block_layout`). |

Each entry of `devices`:

| Key | Type | Default | Description |
|---|---|---|---|
| `type` | string | required | `"io_uring"`, `"libaio"`, `"vfio"`, or `"pread"`.  The first three are Linux-only; `"pread"` runs the device from a libevpl service thread with blocking pread/pwrite and works anywhere. |
| `path` | string | required | Device path, file path, or PCI BDF (e.g. `"01:00.0"` for VFIO). |
| `size` | int | auto | Device size in bytes (auto-detected for file-backed if omitted). |
| `role` | string | `"local"` | `"local"`, or `"remote"` for a pNFS-only data device. |
| `deviceid` | string | - | 16-byte hex device ID (remote devices). |
| `signature` | object | - | SIMPLE-volume signature: `{ "offset": int, "bytes": "<hex>" }` (block layout). |
| `scsi` | object | - | SCSI designator: `{ "designator_type": "naa"\|"eui64"\|"t10", "code_set": "binary"\|"ascii", "id": "<hex>", "pr_key": int }` (SCSI layout). |

The `nfs` module takes no `config` object; it is configured through mount
`options` instead.

---

## Advanced and testing options

These keys exist for development, debugging, and benchmarking. They are **not**
intended for production deployments - they either weaken durability guarantees or
expose unauthenticated mutation endpoints. They are documented here for
completeness; leave them at their defaults unless you understand the trade-off.

| Section | Key | Type | Default | Description |
|---|---|---|---|---|
| `server` | `rest_debug_fsops` | bool | `false` | Enable `/api/v1/debug/fsop`, an unauthenticated endpoint that performs server-side filesystem mutations (used to drive delegation-recall tests). **Never enable on a production or network-reachable server.** |
| `diskfs` `config` | `unsafe_async` | bool | `false` | Issue block writes without FUA/sync, trading crash-consistency for throughput. A power loss or crash can corrupt the filesystem. Intended for benchmarking only. |
| `diskfs` `config` | `allocate_max_extent` | int (bytes) | `268435456` (256 MiB) | Largest chunk one ALLOCATE reserves at a time, rounded down to whole 4 KiB blocks; a non-integer or non-positive value is rejected and the default kept. Tests set it to one block so a modest fallocate takes thousands of chunks. Leave it at the default. |
