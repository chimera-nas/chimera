---
title: API Reference
layout: default
nav_order: 4
permalink: /api-reference
---

# REST API Reference

Chimera exposes a REST API for server administration: managing builtin users,
named filesystems, VFS mounts, NFS exports, SMB shares, and S3 buckets. This page
documents every endpoint and its arguments.

The same API is also available interactively:

- **Swagger UI** (live, served by the daemon): `http://<host>:8080/api/docs`
- **OpenAPI spec** (live): `http://<host>:8080/api/openapi.json`
- **ReDoc** (static): [api.html](api.html), rendered from
  [openapi.json](openapi.json)

## Conventions

| Property        | Value                                                       |
|-----------------|-------------------------------------------------------------|
| Base URL        | `http://<host>:8080/api/v1`                                 |
| Admin REST port | `8080` (see [Quick Start](quickstart))                      |
| Content type    | `application/json` for request and response bodies          |
| Authentication  | None (the admin API is unauthenticated)                     |
| Max request body| 65536 bytes for `POST` bodies                               |

### Status codes

| Code | Meaning                                                            |
|------|-------------------------------------------------------------------|
| 200  | OK (list / get)                                                   |
| 201  | Created (resource created)                                       |
| 204  | No Content (resource deleted)                                    |
| 400  | Bad Request (malformed JSON or missing required field)           |
| 404  | Not Found (unknown resource or unknown path)                     |
| 405  | Method Not Allowed (valid path, unsupported method)              |
| 429  | Too Many Requests (a connection listing is already running)      |
| 500  | Internal Server Error (backend failed to create the resource)    |
| 503  | Service Unavailable (no worker answered, or the server is stopping) |

### Error response

All errors return a JSON body of the form:

```json
{
  "error": "Bad Request",
  "message": "Missing required field: username"
}
```

Success responses for create operations return:

```json
{
  "message": "User created"
}
```

---

## Users

Users are stored in the VFS user cache. Those created through this API are "pinned"
(builtin) and reported with `"pinned": true`.

### List users

```
GET /api/v1/users
```

Returns an array of user objects.

**Response `200`**

```json
[
  {
    "username": "alice",
    "uid": 1000,
    "gid": 1000,
    "pinned": true,
    "gids": [1000, 27, 44]
  }
]
```

| Field      | Type           | Description                          |
|------------|----------------|--------------------------------------|
| `username` | string         | User login name                      |
| `uid`      | integer        | User ID                              |
| `gid`      | integer        | Primary group ID                     |
| `pinned`   | boolean        | Whether the user is builtin (pinned) |
| `gids`     | array<integer> | Supplementary group IDs              |

```bash
curl http://localhost:8080/api/v1/users
```

### Get user

```
GET /api/v1/users/{username}
```

| Path parameter | Type   | Description           |
|----------------|--------|-----------------------|
| `username`     | string | Name of the user      |

**Response `200`** - a single user object (same fields as the list above).

**Errors:** `404` if the user does not exist.

```bash
curl http://localhost:8080/api/v1/users/alice
```

### Create user

```
POST /api/v1/users
```

**Request body**

| Field       | Type           | Required | Description                                              |
|-------------|----------------|----------|----------------------------------------------------------|
| `username`  | string         | yes      | User login name                                          |
| `password`  | string         | no       | crypt(3) password hash for REST login, e.g. `$6$salt$hash` (stored verbatim and verified with crypt(3), so a plaintext value here can never authenticate) |
| `smbpasswd` | string         | no       | SMB/NTLM password hash                                   |
| `uid`       | integer        | no       | User ID (defaults to `0` if omitted)                     |
| `gid`       | integer        | no       | Primary group ID (defaults to `0` if omitted)            |
| `gids`      | array<integer> | no       | Supplementary group IDs; at most 64 (more than 64 returns `400`) |

**Response `201`**

```json
{ "message": "User created" }
```

**Errors:** `400` (invalid JSON, missing `username`, or more than 64 `gids`),
`500` (creation failed).

```bash
curl -X POST http://localhost:8080/api/v1/users \
  -H "Content-Type: application/json" \
  -d '{"username":"alice","uid":1000,"gid":1000,"gids":[1000,27,44]}'
```

### Delete user

```
DELETE /api/v1/users/{username}
```

| Path parameter | Type   | Description      |
|----------------|--------|------------------|
| `username`     | string | Name of the user |

**Response `204`** - no body.

**Errors:** `404` if the user does not exist.

```bash
curl -X DELETE http://localhost:8080/api/v1/users/alice
```

---

## NFS Exports

NFS exports map an export name to a VFS path served over NFSv3/NFSv4. An
export name must be a single path component (`"/share"` or `"share"`), or
`"/"` for the root export; a nested name such as `"/a/b"` is rejected
because the NFSv4 pseudo-root could not present it to clients.

### List exports

```
GET /api/v1/exports
```

**Response `200`**

```json
[
  {
    "name": "export",
    "path": "/memfs/export",
    "export_id": 1,
    "access": "rw",
    "squash": "none",
    "anonuid": 65534,
    "anongid": 65534
  }
]
```

| Field       | Type   | Description |
|-------------|--------|-------------|
| `name`      | string | Export name |
| `path`      | string | VFS path    |
| `export_id` | int    | Stable id (1..65535) embedded in NFS file handles |
| `access`    | string | Access mode: `ro` or `rw` |
| `squash`    | string | Credential squashing policy: `none`, `root`, or `all` |
| `anonuid`   | int    | Anonymous uid squashed callers are mapped to |
| `anongid`   | int    | Anonymous gid squashed callers are mapped to |
| `sec`       | array  | Allowed RPC security flavors (`sys`/`krb5`/`krb5i`/`krb5p`); present only when a restriction is configured, absent means any flavor |
| `acceptor`  | string | Server principal callers must have authenticated to; present only when set |

```bash
curl http://localhost:8080/api/v1/exports
```

### Get export

```
GET /api/v1/exports/{name}
```

| Path parameter | Type   | Description     |
|----------------|--------|-----------------|
| `name`         | string | Name of export  |

**Response `200`** - a single export object with the same fields as a list
entry (`name`, `path`, `export_id`, `access`, `squash`, `anonuid`, `anongid`,
plus `sec` when a security-flavor restriction is configured and `acceptor`
when one is set).

**Errors:** `404` if the export does not exist.

```bash
curl http://localhost:8080/api/v1/exports/export
```

### Create export

```
POST /api/v1/exports
```

**Request body**

| Field       | Type   | Required | Description |
|-------------|--------|----------|-------------|
| `name`      | string | yes      | Export name |
| `path`      | string | yes      | VFS path    |
| `export_id` | int    | no       | Explicit stable id (1..65535); auto-assigned when omitted. Clustered servers exporting the same directory must pin the same id so file handles stay valid across failover. |
| `access`    | string | no       | Access mode, `ro` or `rw` (default `rw`). Replaces the former `options` field, which is now rejected with `400`. |
| `squash`    | string | no       | Squashing policy: `none`, `root`, or `all`, case-insensitive (default `none`). |
| `anonuid`   | int    | no       | Anonymous uid squashed callers are mapped to (default `65534`). |
| `anongid`   | int    | no       | Anonymous gid squashed callers are mapped to (default `65534`). |
| `sec`       | array  | no       | Allowed RPC security flavors: any of `sys`, `krb5`, `krb5i`, `krb5p`; other flavors are rejected. Omitted or empty permits any flavor. |
| `acceptor`  | string | no       | Server principal a caller's Kerberos context must have been accepted by. Requests under another acceptor or without RPCSEC_GSS are refused. With an acceptor, `sec` may not contain `sys`, and an omitted or empty `sec` becomes `krb5`, `krb5i` and `krb5p`. Omitted or empty permits any. |

**Response `201`**

```json
{ "message": "Export created" }
```

**Errors:** `400` (invalid JSON, missing `name`/`path`, a `name` that is not
a single path component, out-of-range `export_id`, an unrecognized
`access`/`squash` value, a non-integer or out-of-range `anonuid`/`anongid`,
a malformed `sec` array or unknown sec flavor, a non-string `acceptor` or
one of 256 bytes or more, an `acceptor` together with the `sys` flavor, or the
legacy `options` field), `409` (export name
or `export_id`
already in use, or the `server.protocols.nfs.max_exports` limit is reached), `500`
(creation failed).

```bash
curl -X POST http://localhost:8080/api/v1/exports \
  -H "Content-Type: application/json" \
  -d '{"name":"export","path":"/memfs/export","export_id":7,"access":"ro","squash":"root"}'
```

### Delete export

```
DELETE /api/v1/exports/{name}
```

| Path parameter | Type   | Description    |
|----------------|--------|----------------|
| `name`         | string | Name of export |

**Response `204`** - no body.

**Errors:** `404` if the export does not exist.

```bash
curl -X DELETE http://localhost:8080/api/v1/exports/export
```

---

## NFS principal map

The principal map turns an authenticated Kerberos principal into a UNIX identity. An entry is keyed by the full principal, realm included, and optionally by the acceptor: the server principal the client's context was accepted by (see the export `acceptor`). An entry with an acceptor matches only requests under that acceptor; one without matches under any. Changes take effect on the next request.

The map lives in memory only and is empty after a restart. Whoever loads it must load it again after every start, before creating the exports whose users it maps; until then those users map as if they had no entry (in `server.protocols.nfs.auth.principal_map_only` mode, to the anonymous identity). A typical start loads the keytab, then the map, then the exports.

### List entries

```http
GET /api/v1/principal_map
```

Returns an array of `{ "acceptor", "principal", "uid", "gid", "gids" }`; `acceptor` is absent for an entry that names none.

### Add or replace an entry

```http
POST /api/v1/principal_map
```

| Field       | Type    | Required | Description |
|-------------|---------|----------|-------------|
| `acceptor`  | string  | no       | Server principal the entry applies to. Omitted or empty: any. |
| `principal` | string  | yes      | Full Kerberos principal, realm included. |
| `uid`       | integer | yes      | 0..4294967295 |
| `gid`       | integer | yes      | 0..4294967295 |
| `gids`      | array   | no       | Up to 16 further group ids. |

Returns `200` with `{ "message": "Principal mapping stored" }`, or `400` on a malformed field.

### Remove an entry

```http
POST /api/v1/principal_map/delete
```

Body `{ "acceptor": "...", "principal": "..." }`. Returns `204`, or `404` when there is no such entry.

## NFS Kerberos contexts

### End the contexts of one acceptor

```http
POST /api/v1/gss/revoke
```

Ends every RPCSEC_GSS security context that was accepted under one server principal, the acceptor (see the export `acceptor`). A client's next call on such a context is answered with `RPCSEC_GSS_CTXPROBLEM`, and the client sets up a new context with its ticket. That works only while the keytab holds a key for the ticket, so calling this after removing keys from the keytab ends the access those keys granted. Connections, open files and locks are kept, and contexts of other acceptors are not touched.

| Field      | Type   | Required | Description |
|------------|--------|----------|-------------|
| `acceptor` | string | yes      | Server principal whose contexts end, realm included. Must not be empty. |

Returns `200` with `{ "revoked": n }`, the number of contexts ended, or `400` when `acceptor` is missing or empty.

```bash
curl -X POST http://localhost:8080/api/v1/gss/revoke \
  -H "Content-Type: application/json" \
  -d '{"acceptor": "nfs/server.example.com@EXAMPLE.COM"}'
```

## SMB Shares

SMB shares map a share name to a VFS path served over SMB2/SMB3.

### List shares

```
GET /api/v1/shares
```

**Response `200`**

```json
[
  { "name": "export", "path": "/memfs/export", "anonymous_access": false }
]
```

| Field              | Type    | Description |
|--------------------|---------|-------------|
| `name`             | string  | Share name  |
| `path`             | string  | VFS path    |
| `anonymous_access` | boolean | Whether the share admits anonymous (null-session) logons; see `anonymous_access` in the configuration reference |

```bash
curl http://localhost:8080/api/v1/shares
```

### Get share

```
GET /api/v1/shares/{name}
```

| Path parameter | Type   | Description    |
|----------------|--------|----------------|
| `name`         | string | Name of share  |

**Response `200`** - a single share object (`name`, `path`, `anonymous_access`).

**Errors:** `404` if the share does not exist.

```bash
curl http://localhost:8080/api/v1/shares/export
```

### Create share

```
POST /api/v1/shares
```

**Request body**

| Field  | Type   | Required | Description |
|--------|--------|----------|-------------|
| `name` | string | yes      | Share name  |
| `path` | string | yes      | VFS path    |

**Response `201`**

```json
{ "message": "Share created" }
```

**Errors:** `400` (invalid JSON, or missing `name`/`path`), `500` (creation failed).

```bash
curl -X POST http://localhost:8080/api/v1/shares \
  -H "Content-Type: application/json" \
  -d '{"name":"export","path":"/memfs/export"}'
```

### Delete share

```
DELETE /api/v1/shares/{name}
```

| Path parameter | Type   | Description   |
|----------------|--------|---------------|
| `name`         | string | Name of share |

**Response `204`** - no body.

**Errors:** `404` if the share does not exist.

```bash
curl -X DELETE http://localhost:8080/api/v1/shares/export
```

---

## S3 Buckets

S3 buckets map a bucket name to a VFS path served over the S3-compatible API.

### List buckets

```
GET /api/v1/buckets
```

**Response `200`**

```json
[
  { "name": "export", "path": "/memfs/export" }
]
```

| Field  | Type   | Description |
|--------|--------|-------------|
| `name` | string | Bucket name |
| `path` | string | VFS path    |

```bash
curl http://localhost:8080/api/v1/buckets
```

### Get bucket

```
GET /api/v1/buckets/{name}
```

| Path parameter | Type   | Description     |
|----------------|--------|-----------------|
| `name`         | string | Name of bucket  |

**Response `200`** - a single bucket object (`name`, `path`).

**Errors:** `404` if the bucket does not exist.

```bash
curl http://localhost:8080/api/v1/buckets/export
```

### Create bucket

```
POST /api/v1/buckets
```

**Request body**

| Field  | Type   | Required | Description |
|--------|--------|----------|-------------|
| `name` | string | yes      | Bucket name |
| `path` | string | yes      | VFS path    |

**Response `201`**

```json
{ "message": "Bucket created" }
```

**Errors:** `400` (invalid JSON, or missing `name`/`path`), `500` (creation failed).

```bash
curl -X POST http://localhost:8080/api/v1/buckets \
  -H "Content-Type: application/json" \
  -d '{"name":"export","path":"/memfs/export"}'
```

### Delete bucket

```
DELETE /api/v1/buckets/{name}
```

| Path parameter | Type   | Description    |
|----------------|--------|----------------|
| `name`         | string | Name of bucket |

**Response `204`** - no body.

**Errors:** `404` if the bucket does not exist.

```bash
curl -X DELETE http://localhost:8080/api/v1/buckets/export
```

---

## Connections

### List connections

```
GET /api/v1/connections
```

Lists the connections the server holds. Today that is the NFS service; SMB and
S3 connections are not listed yet. The listing is read-only and is gathered
only while a request is being served: each worker thread owns its connections,
so each copies its own and the answers are combined. Nothing is added to the
request path.

Filters narrow the answer and are combined with AND. An unknown, repeated,
empty or malformed filter returns `400`.

| Query parameter | Description                                                              |
|-----------------|--------------------------------------------------------------------------|
| `worker_id`     | Only the connections owned by this worker thread                         |
| `service`       | `nfs`, `mount`, `nlm`, `nsm` or `rpcbind`. Without it only `nfs` is listed |
| `remote_ip`     | Peer address, an IPv4 or IPv6 literal                                    |
| `remote_port`   | Peer port                                                                |
| `local_ip`      | Local address, an IPv4 or IPv6 literal                                   |
| `local_port`    | Local port                                                               |
| `transport`     | `tcp`, `udp`, `rdma`, `unix`, `inproc` or `fabric`                       |

**Response `200`**

```json
{
  "server_instance_id": "6f1c9a3e-0b0f-4f3e-9d57-2d5d1c6a8f10",
  "complete": true,
  "truncated": false,
  "missing_workers": [],
  "connections": [
    {
      "connection_id": "1:7",
      "worker_id": 1,
      "worker_name": "chm_core_1",
      "state": "open",
      "service": "nfs",
      "transport": "tcp",
      "age_ms": "52031",
      "local": { "family": "ipv4", "address": "10.0.0.5", "port": 2049 },
      "remote": { "family": "ipv4", "address": "10.0.0.20", "port": 871 },
      "stats": {
        "rx_messages": "9120", "tx_messages": "9120",
        "rx_bytes": "1398412", "tx_bytes": "27413056",
        "requests_completed": "9120", "requests_in_flight": "0"
      },
      "observed_rpc_programs": [ { "program": 100003, "version": 4 } ],
      "nfs_minor_versions_seen": [ 2 ],
      "rpc_framing": "record_marking"
    }
  ]
}
```

Counters can exceed 2^53, so they are decimal strings. `connection_id` names a
connection only together with `server_instance_id`: a reconnect or a restart
gives a new one. `nfs_minor_versions_seen` lists the NFSv4 minor versions a
COMPOUND has used on the connection, and `observed_rpc_programs` the RPC
programs and versions a call has been accepted for.

At most 1,024 rows are returned, shared evenly between the workers asked: with
8 workers each returns at most 128, so one busy worker can be cut short while
the total is far below 1,024. Add `worker_id` to give one worker the whole
budget, or a filter to narrow its rows. `complete` is false when a worker did
not answer within one second or a limit was reached; `missing_workers` and
`truncated` say which. Only one collection runs at a time, so a request made
while another is outstanding returns `429` with a `Retry-After` header. `503`
means no worker answered or the server is shutting down. There is no
pagination and no history of closed connections: a connection missing from the
list is only an observation about the transport, not proof that an NFSv4 lease
expired.

```bash
curl 'http://localhost:8080/api/v1/connections?remote_ip=10.0.0.20'
```

---

## Named filesystems

The `memfs`, `diskfs` and `cairn` modules each hold any number of named
filesystems, and a [VFS mount](#vfs-mounts) of one of those modules selects a
filesystem by name. These endpoints create and delete them at runtime. The
`filesystems` section of the configuration creates them at startup. There is no
list endpoint.

### Create filesystem

```
POST /api/v1/filesystems
```

**Request body**

| Field     | Type   | Required | Description                                                  |
|-----------|--------|----------|--------------------------------------------------------------|
| `module`  | string | yes      | Module to create the filesystem in (`memfs`, `diskfs`, `cairn`) |
| `name`    | string | yes      | Filesystem name; non-empty, no `/`                           |
| `options` | string | no       | Comma-separated `key[=value]` creation options               |

**Response `201`**

```json
{ "message": "Filesystem created" }
```

**Errors:** `400` (invalid JSON, missing `module`/`name`, `options` not a
string or malformed, an invalid name, or a module that does not hold named
filesystems, such as `nfs`), `404` (no such module), `409` (the module
already holds a filesystem with that name), `500` (creation failed).

```bash
curl -X POST http://localhost:8080/api/v1/filesystems \
  -H "Content-Type: application/json" \
  -d '{"module":"memfs","name":"fs1"}'
```

### Delete filesystem

```
DELETE /api/v1/filesystems/{module}/{name}
```

| Path parameter | Type   | Description                         |
|----------------|--------|-------------------------------------|
| `module`       | string | Module that holds the filesystem    |
| `name`         | string | Name of the filesystem              |

Deleting a filesystem destroys its contents.

**Response `204`** - no body.

**Errors:** `400` (the path is not `<module>/<name>`, or the module does not
hold named filesystems), `404` (no such module, or no such filesystem in
it), `409` (the filesystem still has mounts; delete them first), `500`
(removal failed).

```bash
curl -X DELETE http://localhost:8080/api/v1/filesystems/memfs/fs1
```

The `chimera_admin` Python client exposes these as `create_filesystem()` and
`delete_filesystem()`; the `chimera-admin` CLI has no filesystem command yet.

---

## VFS Mounts

VFS mounts map a mount name to a backing path served by a VFS module (for example
`linux` or `memfs`). For `memfs`, `diskfs` and `cairn` the path starts with the
name of a filesystem the module already holds: one declared under `filesystems`
in the configuration, or one created with
[`POST /api/v1/filesystems`](#create-filesystem). A mount
may carry an optional comma-separated `key[=value]` options string; when
present it is echoed back on reads.

### List mounts

```
GET /api/v1/mounts
```

**Response `200`**

```json
[
  { "name": "share", "module": "memfs", "path": "fs0", "options": "ro" }
]
```

| Field     | Type   | Description                                              |
|-----------|--------|----------------------------------------------------------|
| `name`    | string | Mount name (the VFS mount path)                          |
| `module`  | string | VFS module backing the mount                             |
| `path`    | string | Backing path passed to the module                        |
| `options` | string | Options string; present only when the mount has options  |

```bash
curl http://localhost:8080/api/v1/mounts
```

### Get mount

```
GET /api/v1/mounts/{name}
```

| Path parameter | Type   | Description   |
|----------------|--------|---------------|
| `name`         | string | Name of mount |

**Response `200`** - a single mount object (`name`, `module`, `path`, and `options`
if the mount was created with options).

**Errors:** `404` if the mount does not exist.

```bash
curl http://localhost:8080/api/v1/mounts/share
```

### Create mount

```
POST /api/v1/mounts
```

**Request body**

| Field     | Type   | Required | Description                                       |
|-----------|--------|----------|---------------------------------------------------|
| `name`    | string | yes      | Mount name (the VFS mount path)                   |
| `module`  | string | yes      | VFS module backing the mount (e.g. linux, memfs)  |
| `path`    | string | yes      | Backing path passed to the module                 |
| `options` | string | no       | Comma-separated `key[=value]` options string      |

**Response `201`**

```json
{ "message": "Mount created" }
```

**Errors:** `400` (invalid JSON, missing `name`/`module`/`path`, or a malformed
`options` string), `409` (a mount with that name already exists), `500` (creation
failed).

```bash
curl -X POST http://localhost:8080/api/v1/mounts \
  -H "Content-Type: application/json" \
  -d '{"name":"share","module":"memfs","path":"fs0","options":"ro,foo=bar"}'
```

### Delete mount

```
DELETE /api/v1/mounts/{name}
```

| Path parameter | Type   | Description   |
|----------------|--------|---------------|
| `name`         | string | Name of mount |

**Response `204`** - no body.

**Errors:** `404` if the mount does not exist.

```bash
curl -X DELETE http://localhost:8080/api/v1/mounts/share
```

The same operations are available from the `chimera-admin` CLI, where the create
command accepts the options string via the `--options` flag:

```bash
chimera-admin mount create share --module memfs --path fs0 --options ro,foo=bar
```

---

## Utility endpoints

These endpoints live at the server root rather than under `/api/v1`.

### Version

```
GET /version
```

**Response `200`**

```json
{ "version": "0.1.0" }
```

```bash
curl http://localhost:8080/version
```

### OpenAPI specification

```
GET /api/openapi.json
```

Returns the raw OpenAPI 3.0 document describing the `/api/v1` API.

### Swagger UI

```
GET /api/docs
```

Serves the interactive Swagger UI (with its bundled JS/CSS assets under
`/api/docs/`).

### Global behavior

- Any unrecognized path returns `404` with `{"error":"Not Found"}`.
- A recognized path with an unsupported method returns `405` with
  `{"error":"Method Not Allowed"}`.
