# Azure DocumentDB Proxy with Dual Writes

[Azure DocumentDB](https://learn.microsoft.com/en-us/azure/documentdb/overview) is a fully managed, MongoDB-compatible document database. Because it speaks the MongoDB wire protocol and BSON, existing MongoDB applications, drivers, and tools work with little or no change. 

This MongoDB wire-protocol-compatible proxy that **passes every client connection through to a single configured primary backend** and, **for writes only**, asynchronously mirrors the same operation to a secondary Azure DocumentDB cluster via an **Azure Blob Storage append-log transport**.

Compatible MongoDB clients authenticate and run reads/writes against the proxy the same way they would against the backend itself, subject to the protocol requirements below. The primary connection preserves the client's authentication exchange; the secondary lags by a few hundred ms in steady state and never blocks the client.

### MongoDB version compatibility

The minimum primary version is **MongoDB 2.6 / wire version 2**:

- **MongoDB 2.6 and 3.0:** use acknowledged write commands (`insert`, `update`,
  `delete`) over `OP_QUERY` on `<database>.$cmd`. Reads use collection `OP_QUERY`,
  `OP_GET_MORE`, and `OP_KILL_CURSORS`; these servers predate the `find`/`getMore`
  command protocol. Read requests, projections, cursor IDs, and `OP_REPLY` batches
  pass through unchanged. `OP_KILL_CURSORS` is forwarded without waiting for a reply.
- **MongoDB 3.2 and 3.4:** use acknowledged commands over `OP_QUERY`; reads may
  use either legacy read opcodes or `find`, `getMore`, and `killCursors` commands.
  The proxy preserves `OP_REPLY` responses and normalizes commands internally to
  reuse the same classification, write extraction, and mirror pipeline.
- **MongoDB 3.6 and newer:** both command-style `OP_QUERY` and `OP_MSG` are accepted,
  subject to the backend's own protocol support. Newer servers that have removed
  legacy operations require `OP_MSG`; the proxy does not translate read protocols.
- Probes use `isMaster` over `OP_QUERY`, including on newer backends.
- Raw **write** opcodes `OP_INSERT`/`OP_UPDATE`/`OP_DELETE` remain unsupported.
  Exhaust/streaming query modes, command projections, and unacknowledged writes
  (`w:0`) are rejected. These limits also apply when mirroring is disabled.

For example, with the application's database selected:

```javascript
db.runCommand({
    insert: "orders",
    documents: [{ _id: 1, item: "book" }],
    writeConcern: { w: 1 }
})
```

Normal collection APIs can also work if the driver sends acknowledged write
commands internally. An old driver using raw `OP_INSERT` will not work, even
against a supported primary version. `w:1` acknowledges the primary write only,
not completion of the asynchronous mirror.

The application driver must support the primary's version and command protocol.
The proxy does not make a modern driver compatible with an older server.
The repository's MongoDB.Driver 3.5.0 connects the worker to the mirror target,
not to the older primary. Missing primary `operationTime` values use the existing
proxy-generated timestamp/idempotency path.

The cross-version integration matrix covers both authenticated and unauthenticated MongoDB **2.6, 3.0,
3.2, 3.4, 3.6, 5.0, 7.x, and 8.0 primaries with a 5.0 mirror target**, including
probes, primary reads, cursors, inserts, updates, replacements, deletes, partial
write errors, and protocol-correct errors through the real Blob transport and
worker. Legacy cursor reads are covered through 5.0, including cursor-not-found
and exhaust rejection; 3.6 is tested with both command transports. Separate
2.6/3.0/3.2/3.4 cases verify reads and writes with mirroring disabled. The tests
use explicit wire requests; they do not certify every application driver,
MongoDB feature, intermediate release, or authentication configuration. The advertised
maximum wire version remains 17, including on newer primaries. Mirror targets
newer than 5.0 require compatible worker-driver and operation support and are
not certified by this matrix.

The **9 authenticated dual-write cases** enable server authorization on both
ends and verify CRUD convergence through the real Blob transport and worker:

| Primary version | Client-to-primary authentication through proxy | Worker-to-5.0 target authentication |
|---|---|---|
| 2.6 | MONGODB-CR | SCRAM-SHA-256 |
| 3.0, 3.2, 3.4, 3.6 | SCRAM-SHA-1 | SCRAM-SHA-256 |
| 5.0, 7.x, 8.0 | SCRAM-SHA-256 | SCRAM-SHA-256 |

MongoDB 3.6 authentication is tested over both command transports. Missing
credentials must produce an unauthorized-write error; incorrect passwords must
fail authentication on both primary and target. The proxy preserves the
client's primary authentication exchange; the worker uses separate target
credentials. Test accounts are temporary administrative users with generated
ASCII passwords, not a least-privilege role validation. These nine cases do not
enable TLS; the additional TLS coverage is described below. Certificate-based
and other unlisted authentication mechanisms remain untested.

The optional `w:"secondary"` path still reports durability unavailable with the
current Blob sink, which does not complete durability trackers.
See the [local testing instructions](test/local/README.md#mongodb-26-and-newer-primaries-to-a-50-target-on-podman).

#### TLS coverage and deployment limits

Authenticated TLS tests exercise **proxy-to-primary** and **worker-to-5.0-target**
connections, including probes, reads/cursors, CRUD mirror convergence, partial
write failures, and bad credentials. Server certificates are CA- and
hostname-validated; incorrect hostnames are rejected. Two TLS unit tests also
cover encrypted frame forwarding and rejection of an untrusted certificate.

| Primary version | Authenticated TLS result on the isolated Linux test host |
|---|---|
| 3.6 (both command transports), 5.0, 7.x, 8.0 | 5 cases passed with the default cipher policy |
| 3.0, 3.2, 3.4 | 3 cases passed only with an explicitly opted-in legacy cipher profile |
| 2.6 | Not verified: the available 2.6.12 build has no SSL support |

The tested stock 3.0-3.4 servers had no cipher in common with the default .NET
Linux policy. A separate, isolated OpenSSL profile allowed TLS 1.2 RSA/AES-GCM
ciphers while retaining CA/hostname validation and disallowing TLS below 1.2.
Static RSA key exchange does not provide forward secrecy: this conditional
result is **not** blanket compatibility with modern production TLS policies.
Production defaults were not changed and there is no automatic insecure fallback.
Negotiated test connections were checked for TLS 1.2 or 1.3. Trust was installed
only in disposable test containers, not the host trust store.

**Client-to-proxy TLS is not implemented by the native TCP listener.** A
deployment requiring encrypted client connections needs a separately configured
TLS terminator; that termination layer was not tested here. These tests are not
end-to-end client-to-database TLS or mutual-TLS/X.509 authentication certification.
See [TLS test setup](test/local/README.md#authenticated-tls-matrix).

## Use case

Online migration / dual-write scenarios where you want to:
- Keep an existing MongoDB workload running unchanged against its current cluster (the **primary**)
- Asynchronously replicate writes into a target Azure DocumentDB cluster (the **secondary**)
- Verify parity before cutting over, with bounded mirror lag (~hundreds of ms, <5 min under burst)

The proxy is connectionless from the client's perspective — they connect to the proxy's TCP endpoint as if it were MongoDB itself. Reads are served from the primary (so read-after-write is naturally consistent).

For a phased fleet-cutover walkthrough (hundreds of apps migrated to Azure DocumentDB with no coordinated downtime), see the [online migration scenario](docs/online-migration-scenario.md).

## Online migration when the source has no change streams

For example, an application uses **MongoDB 2.6, 3.0, 3.2 or 3.4**, which has no change
streams, and a modern migration tool cannot connect directly with its current
driver. Two complementary proxies can enable a **baseline-copy plus delta-sync**
workflow into Azure DocumentDB without requiring change streams on the source:

- **This dual-write proxy (DWP)** stays on the application's read/write path.
  Reads go only to the legacy primary; acknowledged successful writes are
  asynchronously mirrored through Blob Storage and the worker to a separate,
  newer MongoDB server.
- **[MongoProxyForLegacyVersion](https://github.com/sandeepsnairms/MongoProxyForLegacyVersion#online-migration-baseline-copy-plus-a-separate-delta-job)**
  is a read-only compatibility bridge. It lets the migration tool read the legacy
  source for the baseline copy; it does **not** provide change streams or capture
  application writes.

![Online migration without source change streams using a dual-write proxy, read-only baseline proxy, and change-stream-capable mirror](media/OnlineMigrationWithoutSourceChangeStreams.png)

The repeated database icons represent the same source, mirror and destination
across lanes. The asynchronous Blob-log path originates at **DWP**, not at the
source database. Both migration jobs read from their respective source endpoints
and write directly to Azure DocumentDB; read-request arrows are not data-copy paths.

The newer mirror supplies the change-stream endpoint that the source lacks:

| Path | Role |
|---|---|
| Application -> DWP -> legacy source | Normal synchronous reads/writes; the source remains authoritative during migration. |
| DWP -> Blob log -> worker -> newer MongoDB mirror | Asynchronous replication of supported application writes. |
| Baseline job -> read-only compatibility proxy -> legacy source | Read existing data and write the baseline directly to Azure DocumentDB. |
| Delta job -> newer MongoDB mirror's change stream | Read captured changes and apply them to the same Azure DocumentDB destination. |

Here, **mirror** means an independent migration staging database, not a secondary
member of the legacy source's replica set. Use a worker-compatible target such as
MongoDB 5.0, configured as a replica set (or another topology supported by the
migration tool) with change streams enabled and verified. A standalone MongoDB
5.0 server, as used in the CRUD compatibility tests above, is not sufficient for
this change-stream role.

### Suggested sequence

1. **Prepare and initialize the mirror.** Provision collections/indexes and a
   complete source baseline on the newer mirror, with a coordinated bootstrap
   boundary that does not lose intervening writes. Neither proxy implements this
   bootstrap. An empty mirror is not enough: a non-upsert update to an existing
   source document can fail with `target_missing`, and deleting an absent mirror
   document produces no delete event. If initialization requires a write pause,
   account for that window rather than claiming zero downtime.
2. **Route every application writer through DWP.** Keep the legacy source as
   primary and enable forward mirroring to the newer server. Verify inserts,
   updates, replacements and deletes, including operations on pre-existing
   documents. Prevent direct source writes and account separately for server-side
   changes such as TTL expiry; DWP is not an oplog reader and cannot capture writes
   it does not observe.
3. **Establish delta capture before starting the destination baseline.** Retain
   the newer mirror's change-stream resume token/checkpoint and enough history
   for the entire copy and catch-up period. This checkpoint belongs to the mirror,
   not the legacy source. Start capture early; do not wait for the copy to finish.
4. **Copy the baseline while the application stays live.** Run the migration
   tool's baseline-only phase through the read-only compatibility proxy, writing
   directly to Azure DocumentDB. Check the tool's discovery and partitioning
   queries against that project's
   [command inventory](https://github.com/sandeepsnairms/MongoProxyForLegacyVersion/blob/main/Proxy-Command-Inventory.md).
   Use the updated read-only compatibility proxy build with **MongoDB 2.6+
   source support**. Verify the selected build's source topology, authentication
   and query support for the migration tool; version support alone does not
   certify the complete migration workflow.
5. **Catch up from the retained checkpoint.** Use the tool's delta/CDC mode
   against the newer mirror, not a fresh copy that clears the destination. The
   tool must reconcile overlap with the live baseline, duplicate events, ordering
   and deletes. Do not blindly replay non-idempotent updates over a newer baseline.
   The mirror's current documents alone are not a complete change history.
6. **Quiesce, drain, validate, then cut over.** Pause application writes and drain
   both the proxy's upload buffers and the Blob/worker backlog. Wait for delta
   synchronization to reach that final boundary, resolve all apply failures, and
   compare data, not just counts, before moving the application to DocumentDB.
   Provision target identities/indexes and verify the application's target driver,
   authentication and TLS compatibility before resuming writes.

**Correctness and scope:** this is a composed migration design, not an automated
or end-to-end-certified migration feature. The migration tool must support a
baseline from one endpoint and checkpointed deltas from another. DWP's mirror is
best-effort asynchronous: `w:1` acknowledges only the source write, not durable
capture or mirror convergence; a crash before upload can leave a gap, and terminal
apply failures currently log and advance. Plan reconciliation/recovery and block
cutover on unexplained differences. Neither proxy migrates DDL/users, and DWP
does not provide cross-document transaction atomicity on the mirror.

Unlike the fleet-cutover workflow below, **do not assume reverse mirroring back
to a legacy source is available**: the worker's modern driver has its own target
version requirements. Plan rollback separately, including writes accepted after
cutover. The two proxies, mirror initialization, change-stream retention and
migration jobs must be configured and validated together for the chosen workload.

## Zero-downtime migration

The primary reason to run DWP is to migrate a live MongoDB fleet to Azure DocumentDB **without a synchronized, big-bang cutover and with no coordinated downtime**. Because the proxy is a transparent seam that keeps one synchronous primary and an optional reverse dual-write mirror, you can move hundreds of independent apps one at a time and roll back any step:

1. **Insert the proxy** — apps repoint to the proxy (primary = source MongoDB); pure pass-through, no behavior change.
2. **Online migration** — an external migration tool seeds Azure DocumentDB from the source while the proxy keeps serving live traffic.
3. **Flip + reverse dual-write** — proxy replicas cut over to DocumentDB one by one, and in parallel a reverse dual-write keeps the source current as a hot rollback.
4. **Retire the source** — once DocumentDB is authoritative, turn the mirror off, strip the [`__dwp__` idempotency metadata](#idempotency-metadata-__dwp__), and deprovision the proxy.

![Zero-downtime migration process](media/ZeroDowntimeMigrationProcessDiagram.png)

See the **[online migration scenario](docs/online-migration-scenario.md)** for the full phased walkthrough, including the in-place cutover (`trigger-switchover.ps1`) and rollback commands.

## Architecture

![Dual-write proxy architecture](media/DualWriteProxyArchitecture.png)

> **Note:** The two backend roles — the primary at position **1** and the secondary mirror target at position **5** — are not tied to a specific engine. DWP can place **MongoDB** or **Azure DocumentDB** in either position interchangeably, depending on the use case. For example, during an onboarding migration MongoDB is the primary (position 1) and Azure DocumentDB is the mirror target (position 5); after the Step 3 cutover the roles reverse — Azure DocumentDB becomes the primary and MongoDB becomes the reverse-mirror target.

### Pipeline stages

1. **Client → Proxy** — TCP connection lands on one proxy replica via the L4 ingress. The replica's `SessionLoop` reads OP_MSG, command-style OP_QUERY, or supported legacy read frames serially and forwards each to the primary backend over the original authenticated connection.
2. **Primary write (synchronous)** — Proxy awaits primary's ack and returns it to the client. Mirror semantics do not affect this latency.
3. **Mirror enqueue (async, fire-and-forget)** — On a successful write, the proxy extracts `_id`, hashes it (`xxHash32(_id) mod K`) to a `SessionId`, hashes the `SessionId` to a lane, and pushes a `MirrorEnvelope` into `BlobMirrorSink`'s in-process channel.
4. **Blob upload pump** — `BlobMirrorSink`'s background pump drains the channel in batches and appends each batch as a new blob under `RR<replicaId>/lane-<n>/<timestamp>-<seq>.bin`. Each replica writes only under its own `RR<replicaId>` folder; no cross-replica contention.
5. **Worker drain (lease-owned)** — `BlobMirrorDrainService`'s janitor discovers `RR*` folders, takes a blob lease on each folder's lease-marker, and starts one reader per lane. Lease ownership guarantees exactly one worker replica reads any given folder at a time. Additional drainer replicas pick up unleased folders — horizontal scale-out matches proxy replica count.
6. **Worker apply** — Each lane reader streams blobs in append order, collates ops by `_id` via `CollatingMirrorApplier`, then applies via `MongoBulkMirrorApplier` (unordered bulk with per-`_id` pre-grouping for order preservation). On terminal outcomes (target-missing, mixed-optime-source, permanent failure) the batch is logged and the reader advances the marker; a blob-resident DLQ surface is tracked as a deferred item.

### Ordering guarantees

The system preserves **per-`_id` FIFO** end-to-end via a deterministic mapping chain:

```
_id  ──xxHash32──►  SessionId  ──xxHash32 % laneCount──►  lane blob folder
```

![DWP envelope lane partitioning and worker drain flow](media/DWPProcessFlow.png)

All proxy replicas independently agree on the lane for any given `_id`. Because each proxy replica writes only under its own `RR<replicaId>` folder, two clients writing the same `_id` from different replicas produce writes to two different folders. The applier collates by `_id` within each drain batch; cross-folder concurrent writes to the same `_id` resolve to the primary's commit order (see Known limitations).

| Hop | Mechanism | Guarantee |
|---|---|---|
| Client → one proxy replica | TCP connection pin (L4 ingress) | Connection-scoped serialization |
| Proxy `SessionLoop` | Single-threaded reader per session | Ops written to primary + mirror in client send order |
| Proxy → blob | Per-lane single-writer pump within a replica | Append-blob sequence is monotonic per lane |
| Blob folder → worker | Blob lease on folder marker | Exactly one worker replica drains a folder at a time |
| Worker lane reader | Sequential blob listing by name | Blobs replayed in append order |
| `CollatingMirrorApplier` | Groups per-`_id` ops in a batch | Multiple ops on the same `_id` in a batch apply in enqueue order |

**Single un-orderable scenario**: two different client connections write to the same `_id` concurrently from different proxy replicas. Each replica writes into its own `RR<id>` folder; the two updates land in independent lease-owned drain streams. The applier reflects whatever ordering the primary backend committed — the mirror is "last writer wins" the same way the primary is.

### Idempotency metadata (`__dwp__`)

To make the asynchronous, at-least-once mirror **idempotent** and **last-writer-wins**, the worker stamps a single reserved field onto every mirrored document:

```js
__dwp__: {
    optime: Timestamp(1783954990, 3),  // monotonic operation timestamp (the guard)
    source: "proxy",                    // provenance: "backend" | "proxy"
    opid:   "01HXYZ..."                 // optional diagnostic ULID
}
```

- `optime` is the high-water mark. Guarded updates only apply when the stored `optime` is older (`$lt`) than the incoming envelope, so a redelivered or out-of-order write silently no-ops.
- `source` records whether the timestamp came from the primary's reply (`backend`) or was fabricated by the proxy (`proxy`), letting the worker detect a mixed-provenance conflict for the same `_id` and route it to the DLQ instead of overwriting.

> **Note:** `__dwp__` is dedup/ordering metadata only — nothing reads it at query time. It is grouped under one container field (rather than several top-level fields) precisely so it is trivial to hide or remove once the mirror is retired.

**Hide it from application reads** (leaves storage untouched) with a projection:

```js
db.collection.find({ /* ... */ }, { __dwp__: 0 })
```

**Remove it permanently** once dual-write is turned off (Phase 4, retire the source) with a one-time sweep per collection:

```js
db.collection.updateMany({}, { $unset: { __dwp__: "" } })
```

Keep the field while any mirror lane is still active — it is load-bearing for idempotency and ordering during migration, and only safe to strip after the mirror is off.

## Components

### Proxy (`src/AzDocDBProxy_DualWrt`)

| Module | Responsibility |
|---|---|
| `Listener/TcpListenerService` | Accepts TCP connections on `0.0.0.0:27017`, spawns one `SessionLoop` per client. |
| `Session/SessionLoop` | Forwards commands and legacy reads to primary; acknowledged successful writes emit mirror envelopes. |
| `Backend/PrimaryConnection` | TLS-wrapped MongoDB connection to the primary, opaque-byte forwarding. |
| `Mirror/BlobSpillJournal` | Append-blob overflow buffer (legacy tier — the blob-log sink is itself durable, so this is idle in the current path). |
| `Mirror/FileSpillJournal` | Local-file overflow buffer (dev fallback). |
| `Mirror/MirrorSinkLifecycleBridge` | `IHostedService` shim that starts/stops `BlobMirrorSink`. |
| `Mirror/OptimeFabricator` | Assigns monotonic optime timestamps when the primary reply omits them. |

### Proxy blob transport (`src/AzDocDBProxy_DualWrt.Mirror.Blob`)

| Module | Responsibility |
|---|---|
| `BlobMirrorSink` | In-proc channel + background upload pump. The `IMirrorSink` the SessionLoop tee feeds. |
| `BlobLogClient` | Managed-identity blob client (UAMI via `AZURE_CLIENT_ID`, fallback `DefaultAzureCredential`, connection-string dev override). |
| `BlobLogPaths` | Path scheme: `RR<replicaId>/lane-<n>/<ts>-<seq>.bin` + folder marker blob. |
| `BlobMirrorDrainService` | Worker-side janitor + lane readers. Discovers folders, takes leases, spawns readers. |
| `BlobLaneReader` | Reads one lane's blobs in order, decodes envelopes, hands batches to the applier. |

### Worker (`src/AzDocDBProxy_DualWrt.Worker`)

| Module | Responsibility |
|---|---|
| `Apply/CollatingMirrorApplier` | Groups per-`_id` ops in a batch to preserve intra-batch order under unordered bulk. |
| `Apply/MongoBulkMirrorApplier` | Translates a batch of envelopes into a `MongoDB BulkWrite` against the secondary. |
| `Apply/MongoIdempotencyProbe` | Optional per-batch idempotency probe (skip already-applied ops on retry). |
| `Mongo/WorkerMongoClientFactory` | Managed-identity or connection-string MongoDB client. |
| `Blob/` | Worker-side glue: wires `BlobMirrorDrainService` to `CollatingMirrorApplier` → `MongoBulkMirrorApplier`. |

### Core (`src/AzDocDBProxy_DualWrt.Core`)

Shared types: `MirrorEnvelope`, `ReservedFields` (`__dwp__` container), `SessionBucketing` (xxHash32 hashing), `WritePayloadExtractor`, `TransactionContextExtractor`, and all `Config/*Options` records.

## Deployment

The deployment target is **Azure Kubernetes Service** (`deploy/AKS/`). The proxy is a long-lived, connection-oriented MongoDB wire endpoint on raw TCP :27017, so it needs fine-grained control over the front-end Azure Standard Load Balancer. The manifest ([deploy/AKS/k8s/dwp.yaml.tmpl](deploy/AKS/k8s/dwp.yaml.tmpl)) configures these via Service annotations (`service.beta.kubernetes.io/azure-load-balancer-*`):

| Control | Setting | Why |
|---|---|---|
| TCP idle-timeout | `azure-load-balancer-tcp-idle-timeout: "60"` | MongoDB sessions sit idle between frames (SCRAM pauses, cursor tailing, long bulk-restore batches). A short idle-timeout kills connections mid-restore and forces SCRAM re-auth loops that stall ingest. |
| TCP reset on idle drop | `azure-load-balancer-enable-tcp-reset: "true"` | Sends a proper RST when the LB closes an idle connection, so the MongoDB driver fails fast and reconnects instead of hanging. |
| Health-probe cadence | `...-health-probe-interval: "5"`, `...-num-of-probe: "2"` | Sub-15 s failover on a proxy pod bounce, so `mongorestore` does not error out. |
| Client source-IP preservation | `externalTrafficPolicy: Local` | Preserves the client IP for audit trails and per-client throughput accounting. |
| Internal or external ingress | `azure-load-balancer-internal: "true"` (via `-InternalIngress`) | Public LB for dev / cross-region clients, or a VNet-internal LB for private egress topologies. |
| Even flow distribution | Standard LB 5-tuple hash | `mongorestore` opens many parallel connections; the per-flow hash spreads them across all proxy replicas so blob-folder / lease distribution stays even. |

### What gets deployed

`deploy-to-aks.ps1` provisions (via `deploy/AKS/aks_main.bicep`) an AKS cluster, an ACR, a user-assigned managed identity bound to the pods through Workload Identity, a Storage account for the blob log, and a Log Analytics workspace. It then builds the proxy + worker images and applies the manifests into the `dwp` namespace:

| Workload | Kind | Notes |
|---|---|---|
| `dwp-proxy` | StatefulSet + LoadBalancer Service (TCP :27017) | Stable pod ordinals give each replica a stable blob-log folder. |
| `dwp-worker` | Deployment (no ingress) | Blob-log drainer + secondary applier. |

Blob storage auth is Managed Identity end-to-end. The secondary DocumentDB connection string is the one secret — you are prompted for it at deploy time and it is stored as a k8s Secret injected as `Mongo__Uri`.

### Deploy

```pwsh
.\deploy\AKS\deploy-to-aks.ps1 `
  -ResourceGroupName '<resource-group>' `
  -Location 'westus2' `
  -OwnerTag 'you@company.com' `
  -PrimaryFqdn '<primary-fqdn>'
```

Prompts once for the secondary DocumentDB connection string (stored as a k8s Secret). Add `-InternalIngress` for a VNet-private load balancer. Replica counts and the collator / lane knobs are deploy-time parameters (`-ProxyReplicas`, `-WorkerReplicas`, …) — see the [mirror pipeline tuning guide](docs/perf-tuning-notes.md) for sizing.

### Roll a new image (no infra change)

```pwsh
.\deploy\AKS\update-aks-app.ps1 -ResourceGroupName '<resource-group>' -AcrName '<acr-name>' -AksClusterName '<aks-cluster>' -App both
```

Rebuilds the image(s) and restarts the matching workload. Use `-App proxy` or `-App worker` to roll just one.

### Connecting a MongoDB client

Get the load-balancer IP, then point any MongoDB client at it:

```pwsh
$lbIp = kubectl -n dwp get svc dwp-proxy -o jsonpath='{.status.loadBalancer.ingress[0].ip}'
$uri  = "mongodb://<user>:<urlencoded-pwd>@${lbIp}:27017/?authMechanism=SCRAM-SHA-256&authSource=admin&directConnection=true&tls=false"
mongosh $uri --quiet --eval "db.getSiblingDB('dwpdual').xfer.insertOne({tag:'smoke', t:new Date()})"
```

`directConnection=true` is required: the proxy synthesizes a standalone-topology `hello`, so drivers shouldn't probe for replica-set topology. `tls=false` is required because the TCP load balancer is transparent; the proxy terminates client TLS itself and re-establishes TLS toward the backend.

## Operations

All commands assume `kubectl` is pointed at the cluster (`az aks get-credentials -g <resource-group> -n <aks-cluster>`) and use the `dwp` namespace. For a live dashboard (pod CPU/mem, blob-log growth, apply tail, TCP reachability) run [deploy/AKS/monitor-aks.ps1](deploy/AKS/monitor-aks.ps1).

### Tail logs

```pwsh
kubectl -n dwp logs -l app=dwp-proxy  --tail 60 -f
kubectl -n dwp logs -l app=dwp-worker --tail 60 -f
```

### Restart a workload

```pwsh
kubectl -n dwp rollout restart deployment/dwp-worker
kubectl -n dwp rollout restart statefulset/dwp-proxy
```

### Scale replicas (live)

```pwsh
kubectl -n dwp scale statefulset/dwp-proxy --replicas 4
kubectl -n dwp scale deployment/dwp-worker --replicas 4
```

### In-place primary flip (migration Step 3 cutover)

`trigger-switchover.ps1` flips the proxy's primary **without a pod restart** by hot-editing the runtime ConfigMap (`dwp-proxy-runtime`); the proxy reloads it via `IOptionsMonitor`, so only **new** sessions re-dial while existing sessions drain as clients reconnect. Stage the fleet first (deploy `-StageSwitchover`, which pre-builds the gated reverse-mirror sink), then trigger the cutover:

```pwsh
# 1. Stage on the running fleet (primary stays the source, mirror gated off, worker at 0).
#    Enter the SOURCE connection string when prompted — it becomes the reverse-mirror target.
.\deploy\AKS\deploy-to-aks.ps1 -ResourceGroupName '<resource-group>' -Location '<region>' `
  -OwnerTag '<owner>' -PrimaryFqdn '<source-fqdn>' -StageSwitchover

# 2. Cut over in place: source -> DocumentDB, reverse mirror on, worker scaled up. No pod roll.
.\deploy\AKS\trigger-switchover.ps1 -Direction cutover `
  -TargetFqdn '<documentdb-fqdn>' -TargetTlsSni '<documentdb-sni>' -WorkerReplicas 2

# Roll back at any time (source becomes primary again via the pod env, mirror off, worker to 0):
.\deploy\AKS\trigger-switchover.ps1 -Direction rollback
```

The mounted ConfigMap refreshes on each pod in ~60–90 s (kubelet sync) before the reload, so expect a short delay before new sessions land on the target. Watch the proxy logs for `Mirror gate OPEN`. See the [online migration scenario](docs/online-migration-scenario.md) for the full phased walkthrough.

### Reset mirror state (wipe the blob log)

> **Warning — destructive.** This permanently deletes every mirror envelope that has not yet been drained. Any writes still buffered in the blob log are lost and the secondary will **never** receive them, leaving the two clusters permanently divergent for those `_id`s. Only use this for testing or during a deliberate hard reset (for example, when you are re-seeding the secondary from scratch).

```pwsh
# 1. Scale both workloads to zero
kubectl -n dwp scale statefulset/dwp-proxy --replicas 0
kubectl -n dwp scale deployment/dwp-worker --replicas 0

# 2. Wipe the mirror-log container (managed-identity auth)
az storage blob delete-batch --account-name <storage-account> --source <mirror-container> --auth-mode login

# 3. Scale back up
kubectl -n dwp scale statefulset/dwp-proxy --replicas 4
kubectl -n dwp scale deployment/dwp-worker --replicas 4
```

Alternatively, re-run `deploy-to-aks.ps1 -PurgeMirrorContainer` to recreate the container from scratch. This is equally destructive — it deletes every undrained mirror envelope, so the secondary will never receive those writes. Only use it for testing or a deliberate hard reset.

## Configuration

All proxy and worker config is bound from environment variables in the manifest ([deploy/AKS/k8s/dwp.yaml.tmpl](deploy/AKS/k8s/dwp.yaml.tmpl)), populated by `deploy-to-aks.ps1`. The essentials:

| Env var | Applies to | Purpose |
|---|---|---|
| `Listener__Port` | proxy | MongoDB wire port (`27017`). |
| `Backends__PrimaryWrite__ForwardEndpoint` | proxy | Primary MongoDB cluster FQDN (`-PrimaryFqdn`). Hot-editable via the runtime ConfigMap for the in-place Step 3 flip. |
| `Backends__PrimaryWrite__UseSrv` / `UseTls` | proxy | SRV resolution + TLS toward the primary (required by Azure DocumentDB). |
| `BlobMirror__StageForSwitchover` | proxy | Pre-build the (gated) reverse-mirror sink for an in-place flip (`-StageSwitchover`); data stays off until the cutover opens the gate. |
| `BlobMirror__AccountUri` | proxy + worker | Storage account for the append log (managed identity). |
| `BlobMirror__ContainerName` | proxy + worker | Mirror-log container. |
| `BlobMirror__LaneCount` | proxy + worker | Lanes per replica folder (default 32). |
| `BlobMirror__MaxLeasesPerDrainer` | worker | Lease cap per drainer; auto-derived from `ProxyReplicas × LaneCount / WorkerReplicas`. |
| `Mongo__Uri` | worker | Secondary DocumentDB connection string (from the k8s Secret). |
| `Collator__*` | worker | Bulk-write coalescing and parallelism knobs (`FlushIntervalMs`, `FlushMaxDocs`, `MaxParallelCollections`, `MaxBulkBatchSize`, `MaxBulkParallelismPerCollection`). |

Replica counts, lane count, and the full collator knob set are deploy-time parameters. See the **[mirror pipeline tuning guide](docs/perf-tuning-notes.md)** for how to size and tune them.

## Performance

For a narrative write-up of a controlled multi-scenario load test — methodology, latency percentiles, and real-world `mongorestore` burst behavior — see the [load-test executive summary](tools/loadgen/exec-summary.md).

### Blob-log transport — local Azurite

Measured with `BlobMirrorLatencyTests`, `BLOB_LAT_N=1000000`, lanes=8, batch=200:

| Metric | Value |
|---|---|
| Proxy enqueue (sink hot path) | **1,000,000 envelopes in 0.88 s** (~1.14 M env/s, <1 µs added per write) |
| End-to-end (sink → blob → drain → applier) | **1,000,000 envelopes in 32.9 s** (~30 K env/s) |
| Drain tail after enqueue stops | 32.0 s |

### Blob-log transport — in-region Azure Storage (20 M, two ACI pods, westus2 ↔ Standard_LRS)

Measured with `tools/AzDocDBProxy_DualWrt.BlobLoad` — sink pod and drain pod run as separate Azure Container Instances against the same blob container in the same region (managed identity, no shared-key auth). N = 20,000,000, lanes = 8, batch = 200, payload = 64 B.

| Phase | Wall clock | Rate |
|---|---|---|
| Sink — enqueue into in-process channel | 20.8 s | ~960 K env/s |
| Sink — full upload to blob storage (PUT pump) | 142.1 s | ~141 K env/s |
| Drain — list + read + apply (1 leased replica folder, 8 lanes) | 305.0 s | ~65 K env/s |

The drain rate is the production-relevant number (the proxy hot path is bounded by the sink-enqueue side, not the upload pump). In-region drain is ~2.2× faster than local Azurite. Scale-out path: each additional proxy replica produces a new `RR<id>` folder that an idle drainer leases, so drain throughput scales horizontally with replica count.

#### Horizontal drain scale-out (2 replicas, 2 drain pods, pinned)

Two sink pods (R0 → `RR0`, R1 → `RR1`, 10 M envelopes each) and two drain pods, each launched with `--max-leases-per-drainer 1` so each drainer pins to exactly one folder:

| Pod | Folder | Envelopes | Wall clock | Rate |
|---|---|---|---|---|
| `drain-r0` | RR0 | 10 M | 133.8 s | ~74.8 K env/s |
| `drain-r1` | RR1 | 10 M | 150.2 s | ~66.6 K env/s |
| **Aggregate** | RR0+RR1 | **20 M** | **~150 s (slowest pod)** | **~133 K env/s** |

Roughly 2× the single-drainer baseline above (305 s for 20 M from one drainer leasing both folders). The `MaxLeasesPerDrainer` knob (default `0` = unlimited, legacy behavior) keeps a fast first-started drainer from monopolizing all folders when you want horizontal scale-out. Same run also fixed a janitor design bug: a 412 `LeaseIdMissing` on the marker-blob upload (returned when the marker exists *and* is leased by another drainer) is now treated as "already exists" instead of aborting the whole iteration.

### Deferred items (noted, not yet addressed)

Tracked here while the focus is on validating the new transport end-to-end:

- `BlobBatchApplierBridge` terminal-class outcomes (`TargetMissing` / `MixedOptimeSource` / `PermanentFailure`) currently log + continue. Needs a blob-resident DLQ surface analogous to the previous transport's DLQ.
- `BlobMirrorDrainService` reaps active leases on each janitor iteration. Lease loss currently relies on the per-folder watchdog; an explicit "lease lost → cancel readers" signal path is cleaner.
- `RouteDecider` router-level DDL reject path is retired (the unit tests pin "always forward"); the two `DdlPolicyTests` that assert the old behavior are skipped. Re-enable if router-side enforcement returns.
- Single-pod `--mode both` 20 M run OOMs at 8 GB because the sink (~750 K env/s) outpaces the drain (~60 K env/s) and the in-process upload backlog grows unbounded. Mitigated for measurement by running sink and drain in separate pods (the production topology); a bounded-channel back-pressure surface in `BlobMirrorSink` would let single-process loads run too.

## Known limitations

- **Same-`_id` race across clients (network race, <50 ms)**: Two different MongoDB client connections that write to the same `_id` concurrently from different proxy replicas may have their mirror events recorded in independent `RR<id>` folders. The applier reflects whatever the primary backend committed, which is what application code already has to handle for any concurrent-writer scenario.
- **`tls=false` required on client side**: The TCP load balancer is transparent and strips the SNI needed for the client to TLS to the proxy. MongoDB clients must connect with `tls=false`. The proxy itself terminates client TLS and re-establishes TLS toward the backend. A future move behind Application Gateway would lift this.
- **`directConnection=true` required on client side**: The proxy advertises standalone topology via a synthesized `hello`. Drivers that probe replica-set topology would otherwise follow the backend's SRV records.
- **Mirror is async (~hundreds of ms lag)**: Read-after-write against the secondary is eventually consistent. Read-after-write against the primary (the same backend the client wrote to) is naturally consistent because reads and writes share the connection.
- **DDL not mirrored**: `createCollection`, `createIndex`, `drop`, etc. are forwarded to the primary but not replicated. Schema must be pre-provisioned identically on both clusters.
- **Multi-document transactions not supported end-to-end**: Transaction control envelopes (`commitTransaction` / `abortTransaction`) are surfaced to the collator so the worker can merge or drop the in-flight per-`(lsid,txnNumber)` buffer, but the mirror pipeline itself does not offer cross-document atomicity on the secondary because per-op envelopes are partitioned by `_id`.
- **Cold-start drain latency**: The worker's janitor polls for new replica folders every `JanitorIntervalSeconds` (default 5 s), so the first envelope from a brand-new proxy replica can wait one janitor tick before drain starts. A future exponential backoff (100 ms → configured interval) or a blob-list change-feed would shorten this once the path is stable.

## Development

### Prerequisites

- .NET SDK 10.0.300 (pinned in `global.json`)
- Docker (for integration tests)
- Azure CLI 2.x with the `aks-preview` extension and `kubectl` (for deploys)

### Build and test

```pwsh
dotnet restore
dotnet build -c Release
dotnet test  --no-build  -c Release
```

Integration tests (`test/AzDocDBProxy_DualWrt.IntegrationTests`) require Docker for the MongoDB container and use Azurite for the blob transport.

### Project layout

```
src/
  AzDocDBProxy_DualWrt/             Proxy (TCP listener, SessionLoop, mirror tee, spill fallback)
  AzDocDBProxy_DualWrt.Mirror.Blob/ Blob-log transport (sink, drain service, lane readers)
  AzDocDBProxy_DualWrt.Worker/      Worker (blob drain, collating applier, bulk-write to secondary)
  AzDocDBProxy_DualWrt.Core/        Shared types, config, ordering / hashing
test/
  AzDocDBProxy_DualWrt.UnitTests/
  AzDocDBProxy_DualWrt.IntegrationTests/
tools/
  AzDocDBProxy_DualWrt.Replay/      Standalone tool to replay spilled blobs
  AzDocDBProxy_DualWrt.BlobLoad/    Blob-write throughput probe (sink / drain / both modes)
  AzDocDBProxy_DualWrt.BlobLogPoc/  PoC harness for blob-mirror ordering scenarios
  loadgen/                          Python multi-scenario load generator (ACI-deployable)
deploy/
  AKS/                              Bicep + k8s manifest template + deploy scripts for Azure Kubernetes Service
```

### Design rules

- **Managed Identity, not keys.** Every Azure resource access (blob storage, Key Vault, Azure DocumentDB) uses `Azure.Identity.DefaultAzureCredential` + a user-assigned MI. Connection strings / keys are permitted only as explicit dev/E2E fallbacks and emit a loud `Warning` log on startup.
- **The proxy is a pure pass-through for reads.** No read-side dial, no proxy-owned auth. The client's SCRAM credentials are forwarded verbatim to the primary backend.
- **The mirror is best-effort async.** It never blocks the client and never affects primary write acks. If the mirror falls behind, the blob log absorbs the burst (append-blob is the durable substrate — no separate spill tier under load).
- **Per-`_id` FIFO is the invariant.** All design choices (hash-to-lane, single-writer per lane, lease-owned single-reader per folder, `CollatingMirrorApplier` per-`_id` grouping) exist to preserve this.
- **No emojis in user-facing logs.** Structured EventIds + named placeholders only.
