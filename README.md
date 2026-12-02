# Azure DocumentDB Proxy with Dual Writes

[Azure DocumentDB](https://learn.microsoft.com/en-us/azure/documentdb/overview) is a fully managed, MongoDB-compatible document database. Because it speaks the MongoDB wire protocol and BSON, existing MongoDB applications, drivers, and tools work with little or no change. 

This MongoDB wire-protocol-compatible proxy that **passes every client connection through to a single configured primary backend** and, **for writes only**, asynchronously mirrors the same operation to a secondary Azure DocumentDB cluster via an **Azure Blob Storage append-log transport**.

Existing MongoDB clients work unchanged: they SCRAM and run reads/writes against the proxy the same way they would against the backend itself. The primary connection is byte-for-byte pass-through (including SCRAM); the secondary lags by a few hundred ms in steady state and never blocks the client.

### MongoDB version compatibility

The minimum primary version is **MongoDB 3.2 / wire version 4**:

- **MongoDB 3.2 and 3.4:** use acknowledged commands over `OP_QUERY` on
  `<database>.$cmd`. Reads must use `find`, `getMore`, and `killCursors` commands.
  The proxy preserves `OP_REPLY` responses and normalizes commands internally to
  reuse the same classification, write extraction, and mirror pipeline.
- **MongoDB 3.6 and newer:** both command-style `OP_QUERY` and `OP_MSG` are accepted,
  subject to the backend's own protocol support.
- Probes use `isMaster` over `OP_QUERY`, including on newer backends.
- Raw collection `OP_QUERY`, `OP_GET_MORE`, `OP_KILL_CURSORS`, and
  `OP_INSERT`/`OP_UPDATE`/`OP_DELETE` are not implemented. Exhaust/streaming query
  modes, command projections, and unacknowledged writes (`w:0`) are rejected.
  These limits also apply when mirroring is disabled.

The application driver must support the primary's version and command protocol.
The proxy does not make a modern driver compatible with an older server.
The repository's MongoDB.Driver 3.5.0 connects the worker to the mirror target,
not to the older primary. Missing primary `operationTime` values use the existing
proxy-generated timestamp/idempotency path.

The cross-version integration matrix covers unauthenticated MongoDB **3.2, 3.4,
and 3.6 primaries with a 5.0 mirror target**, including probes, primary reads,
cursors, inserts, updates, replacements, deletes, partial write errors, and
protocol-correct errors through the real Blob transport and worker. Separate
3.2/3.4 cases verify reads and writes with mirroring disabled. The tests use
explicit wire commands; they do not certify all application drivers or TLS/auth
configurations. Standard acknowledged writes use `w:1` and mirror asynchronously.
The optional `w:"secondary"` path still reports durability unavailable with the
current Blob sink, which does not complete durability trackers.
See the [local testing instructions](test/local/README.md#mongodb-32-34-and-36-primaries-to-a-50-target-on-podman).

## Use case

Online migration / dual-write scenarios where you want to:
- Keep an existing MongoDB workload running unchanged against its current cluster (the **primary**)
- Asynchronously replicate writes into a target Azure DocumentDB cluster (the **secondary**)
- Verify parity before cutting over, with bounded mirror lag (~hundreds of ms, <5 min under burst)

The proxy is connectionless from the client's perspective — they connect to the proxy's TCP endpoint as if it were MongoDB itself. Reads are served from the primary (so read-after-write is naturally consistent).

For a phased fleet-cutover walkthrough (hundreds of apps migrated to Azure DocumentDB with no coordinated downtime), see the [online migration scenario](docs/online-migration-scenario.md).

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

1. **Client → Proxy** — TCP connection lands on one proxy replica via the L4 ingress. The replica's `SessionLoop` reads OP_MSG or command-style OP_QUERY frames serially and forwards each to the primary backend over the original SCRAM-authenticated connection.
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
| `Session/SessionLoop` | Reads OP_MSG / command-style OP_QUERY frames, forwards to primary, awaits ack, emits mirror envelope on success. |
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
