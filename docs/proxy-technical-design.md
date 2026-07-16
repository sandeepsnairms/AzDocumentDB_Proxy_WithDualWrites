# Dual-Write Proxy — Technical Design & Defense

> Audience: design-review reviewers. Every claim below is annotated with the exact source that backs it, so it can be checked against code rather than taken on faith. Where a nuance or caveat exists, it is called out explicitly rather than hidden.

## 0. One-paragraph summary

The proxy is a **single-upstream, byte-for-byte MongoDB wire pass-through** to one *primary* backend. Writes are additionally *mirrored* to a *secondary* Azure DocumentDB cluster over a **durable Azure Blob append-log transport**, drained by a separate worker fleet. The client only ever pays the **primary round-trip**; the mirror is asynchronous, durable, idempotent, and ordered per `_id`. The primary is always the source of truth — the mirror never blocks it, never masks its errors, and never receives a write the primary rejected (unless a client explicitly opts into synchronous mirror durability with `w:"secondary"`).

The five questions this document answers:

1. [Why is there no latency added on the primary path](#1-why-there-is-no-latency-added-on-the-primary-path)
2. [How the proxy sustains massive write volume](#2-how-the-proxy-sustains-massive-write-volume)
3. [What happens if worker nodes crash](#3-what-happens-if-worker-nodes-crash)
4. [What consistency is guaranteed, and how](#4-what-consistency-is-guaranteed-and-how)
5. [What happens if a write fails on the primary](#5-what-happens-if-a-write-fails-on-the-primary)

---

## 1. Why there is no latency added on the primary path

**Claim:** the client observes only the primary's round-trip time (RTT). Mirror work never sits on the request/reply path.

### 1.1 The reply is written to the client *before* any mirror work

In [SessionLoop.HandleFrameAsync](../src/AzDocDBProxy_DualWrt/Session/SessionLoop.cs) the sequence for a normal write is:

1. Forward the client frame verbatim to the primary — `primary.SendAsync(forwardFrame, …)`.
2. Read the primary's reply — `primary.ReadFrameAsync(…)`.
3. **Immediately** relay the reply to the client — `output.WriteAsync(replyBuf…)`, with the inline comment *"Forward reply to client IMMEDIATELY. Clients see only the primary RTT."*
4. Only *after* the reply is on the wire does it snapshot the bytes and hand the mirror work to a background chain (`tail.Task = ProcessMirrorDeferredAsync(…)`).

The expensive BSON work — deserializing the reply ([ReplyInspector](../src/AzDocDBProxy_DualWrt.Core/Mirror/ReplyInspector.cs)) and extracting the write payload — runs inside `ProcessMirrorDeferredAsync`, which is **not awaited before the reply is sent**. The code comment states this directly: *"ReplyInspector / WritePayloadExtractor run on the per-connection mirror tail (below) so BSON deserialization never blocks the next client frame."*

### 1.2 Enqueue is a non-blocking channel write

When the deferred task finally enqueues, it lands in [BlobMirrorSink.EnqueueAsync](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobMirrorSink.cs), which routes to a per-lane [BlobLaneWriter](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneWriter.cs) and calls `_channel.Writer.TryWrite(env)` on an **unbounded** `Channel<MirrorEnvelope>`. There is no `await`, no lock, no blob I/O on this call — it is a synchronous handoff that always returns `Accepted`. The actual blob upload happens on the lane writer's own background task in [BlobLaneWriter.RunAsync](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneWriter.cs). Even if it were on the request path (it is not), it would not touch the client.

### 1.3 The primary socket is dedicated, un-pooled, and low-latency

[PrimaryConnection](../src/AzDocDBProxy_DualWrt/Backend/PrimaryConnection.cs) is dialed **once per client session** and torn down with the client — *"the proxy NEVER pools or re-authenticates these."* The socket sets `NoDelay = true` (Nagle off), and SCRAM auth is a byte-for-byte pass-through, so the proxy adds no auth handshake or connection-setup cost per request. There is exactly one hop of proxy CPU between client and primary.

### 1.4 The measured cost, honestly stated

The proxy is not literally zero-overhead — it is a process in the path. The recorded attribution (see [perf-tuning-notes](perf-tuning-notes.md)) puts the residual gap at roughly an L4 load-balancer hop (~1 ms) plus a small amount of request-path CPU. Critically, the mirror pipeline contributes **none** of this in the default async path — that was the point of moving `ReplyInspector`/`WritePayloadExtractor` onto the deferred tail.

### 1.5 The one exception — opt-in synchronous durability (`w:"secondary"`)

There is exactly one path where a client *chooses* to pay for mirror durability inline: when it sends `writeConcern.w = "secondary"`. Then [HandleSyncAckMirrorAsync](../src/AzDocDBProxy_DualWrt/Session/SessionLoop.cs) holds the client reply until every envelope's `MirrorDurabilityTracker` resolves (or a timeout fires, yielding `code:134 WriteConcernFailed`). This is **opt-in per write** and is the only branch that parses BSON on the synchronous reply path. Default writes never enter it — the eligibility check `_wire.SecondaryWriteConcernEnabled && IsMirrorableWrite(...)` gates it.

**Reviewer takeaway:** the default path adds no mirror latency by construction — the reply is flushed to the client before mirror work is even scheduled. The only synchronous-mirror path is one a client explicitly requests.

---

## 2. How the proxy sustains massive write volume

**Claim:** the design scales horizontally on both the ingest (proxy) and drain (worker) sides, and decouples them through durable storage so bursts do not back-pressure clients.

### 2.1 Producer/consumer decoupling through durable blob storage

The proxy never applies to the secondary itself. It appends to a blob log; a separate worker fleet drains it. A write burst inflates the **blob backlog**, not client latency. This is the fundamental scaling lever: ingest and apply scale independently.

### 2.2 Per-replica folder isolation — no cross-replica contention on write

Each proxy replica writes only under its own `RR<replicaId>` folder (see [BlobLogPaths](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLogPaths.cs) and the folder-per-replica scheme in [BlobMirrorSink](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobMirrorSink.cs)). Two replicas never write the same blob, so there is no lock, lease, or ETag contention on the hot ingest path. As a `StatefulSet`, each proxy pod has a stable ordinal, so a restarted replica reclaims its own folder.

### 2.3 Lane fan-out and batching amortize blob I/O

Within a replica, envelopes are sharded across `LaneCount` lanes, each with its own single-writer task ([BlobLaneWriter](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneWriter.cs)). Each lane coalesces envelopes into a batch blob, flushing on **whichever comes first**: `BatchSize` envelopes or `FlushIntervalMs` elapsed (`RunAsync` builds a `List` up to `_batchSize`, bounded by a `deadline`). Batching turns many small writes into few blob PUTs, and per-lane single-writer keeps each lane's blob-name sequence monotonic without coordination.

### 2.4 Horizontal worker scale-out, bounded by lease units

The drain side scales by acquiring **per-lane blob leases** ([BlobLeaseManager](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLeaseManager.cs), [BlobMirrorDrainService](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobMirrorDrainService.cs)). The lease unit is the *lane*, not the folder — the class docs spell out the sizing: with `P` proxies × `L` lanes there are `P·L` lease units, so `W` workers actively drain `min(P·L, W)` lanes. At `P=8, L=32` that is 256 lease units — comfortably more than any realistic worker fleet, so every worker holds at least one lane and adding workers adds throughput.

> **Operational gotcha worth surfacing in the review:** `MaxLeasesPerDrainer` caps how many lanes a single worker grabs. If you `kubectl scale` workers without recomputing it, the first workers grab all lanes and the new ones sit idle. Redeploy via `deploy-to-aks.ps1 -WorkerReplicas N` (which computes `ceil(P·L / W)`) rather than raw `kubectl scale`. This is a real trap we hit — documented here so the review knows scaling is deploy-parameterized, not ad-hoc.

### 2.5 Collation lifts sustained apply throughput

On the worker, the [CollatingMirrorApplier](../src/AzDocDBProxy_DualWrt.Worker/Apply/CollatingMirrorApplier.cs) batches CRUD envelopes per `(db, coll)` across sessions before issuing one bulk write per collection via [MongoBulkMirrorApplier](../src/AzDocDBProxy_DualWrt.Worker/Apply/MongoBulkMirrorApplier.cs) (`collection.BulkWriteAsync(models, IsOrdered=false)`). Fewer, wider bulks against DocumentDB is what lifts sustained throughput on the secondary. Flush is time- or size-triggered (`FlushIntervalMs` / `FlushMaxDocs`), with a bounded `MaxParallelCollections` concurrency.

### 2.6 Where the ceiling actually is — and the known caveat

Empirically the apply side is the binding constraint under high, high-cardinality write load: apply throughput scales roughly inversely with the flush interval (the flush is time-triggered and the worker idles between flushes when per-flush counts sit far below `FlushMaxDocs`). The two-regime model — *size-bound* (back-to-back wide bulks, high throughput) vs *time-bound* (small flushes, throughput ≈ docs/interval) — and the tuning levers are captured in [perf-tuning-notes](perf-tuning-notes.md). This is the honest limit: proxy **ingest** scales cleanly with replicas and is not the bottleneck; **apply** throughput to the secondary is the number to size against SLA.

**Backpressure caveat (do not oversell):** the lane channel is **unbounded** ([BlobLaneWriter](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneWriter.cs) uses `Channel.CreateUnbounded`). If the proxy sustainedly outpaces blob-storage upload throughput, in-process memory grows rather than back-pressuring the client. The [BlobMirrorSink](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobMirrorSink.cs) class comment acknowledges this and flags a bounded-channel-with-overflow-policy variant as future work. In practice blob append throughput is very high and this has not been the limiter, but it is a known, deliberate trade-off (favoring never blocking the client) and should be stated as such.

---

## 3. What happens if worker nodes crash

**Claim:** a worker crash loses no writes and requires no manual intervention. Another worker resumes from the durable log at the last checkpoint.

### 3.1 The transport is durable and independent of worker liveness

Envelopes live in Azure Blob Storage the moment the proxy uploads them. Worker health has **zero** effect on the proxy: it keeps forwarding to the primary and appending to the log regardless. A worker outage grows the backlog; it does not drop data or affect clients.

### 3.2 Checkpoint advances *after* apply — at-least-once by construction

In [BlobLaneReader.DrainOnceAsync](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneReader.cs) the order per blob is strict:

```
download → decode → await _applier(...) → WriteCheckpointAsync(...)
```

The checkpoint is written **only after the apply completes**. So if a worker crashes mid-apply, the checkpoint still points at the *previous* blob. When another worker takes over, it re-reads from the last committed checkpoint and re-applies the in-flight blob. That is deliberate **at-least-once** delivery — never at-most-once — and it is made safe by the idempotency guard (§4.4).

### 3.3 Lease expiry hands the lane to another worker automatically

Each lane is drained under a blob lease held by [BlobLeaseManager](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLeaseManager.cs). The lease has a finite duration (`LeaseDurationSeconds`, floored at 15s) and is auto-renewed every `duration/3` by a background loop. Two failure modes:

- **Hard crash:** the dead worker stops renewing. The lease expires after its TTL, and on the next janitor scan another worker's `BlobLeaseManager.TryAcquireAsync` succeeds (the `409 LeaseAlreadyPresent` that previously returned `null` now acquires). It resumes from the checkpoint.
- **Renewal failure while alive:** if `RenewAsync` throws, the manager sets `LeaseLost = true`. The lane's `leaseWatchdog` in [BlobMirrorDrainService.DrainLaneAsync](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobMirrorDrainService.cs) observes this and stops the reader, and the janitor reaps the completed drain (`DrainTask.IsCompleted` → `_active.TryRemove`). The lane is then free for re-acquisition. This prevents two workers ever double-draining the same lane.

Exactly-one-drainer-per-lane is the lease invariant; expiry-plus-reacquire is the automatic failover.

### 3.4 Graceful shutdown drains in-flight work

On a clean stop (rolling deploy), [BlobMirrorDrainService.StopAsync](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobMirrorDrainService.cs) cancels the janitor and disposes active drains, releasing leases promptly so the replacement pod picks them up without waiting for TTL expiry. On the proxy side, [BlobLaneWriter.RunAsync](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneWriter.cs) has a `finally` block that flushes any buffered envelopes before the task ends, and [SessionLoop](../src/AzDocDBProxy_DualWrt/Session/SessionLoop.cs) drains its per-connection mirror tail (5s window) on teardown.

**Reviewer takeaway:** worker crashes are a throughput event, not a correctness event. Durable log + checkpoint-after-apply + lease failover means recovery is automatic and lossless; the idempotency guard makes the unavoidable re-delivery a no-op.

---

## 4. What consistency is guaranteed, and how

Two different guarantees apply to the two backends. State them separately — conflating them is the most likely way to lose the review.

### 4.1 Primary — unchanged, strong, read-after-write

The primary path is a transparent pass-through: the proxy forwards the write, waits for the primary's ack, and returns it. Reads are also served from the primary. Therefore the client sees **exactly the consistency the primary backend already provides** — the proxy neither strengthens nor weakens it — and read-after-write on the primary is naturally consistent because reads and writes hit the same backend. There is no proxy-side caching or write buffering that could violate this.

### 4.2 Secondary — eventual consistency with bounded lag

The mirror is asynchronous, so the secondary is **eventually consistent**: it converges to the primary's state, lagging by ~hundreds of ms in steady state (and is designed to stay bounded — single-digit minutes — under burst, subject to the §2.6 apply-throughput sizing). This is a deliberate property of an async dual-write, not a bug. If a client needs the mirror to be durable before its own write returns, it opts into `w:"secondary"` (§1.5).

### 4.3 Per-`_id` FIFO ordering, end-to-end

Ordering for a given document is preserved by a **deterministic hash chain** that every proxy replica computes identically:

```
_id ──xxHash32──► SessionId ──xxHash32 % laneCount──► lane
```

The guarantee is assembled hop by hop:

| Hop | Mechanism (source) | Guarantee |
|---|---|---|
| Client → one replica | TCP connection pin (L4 ingress) | Connection-scoped serialization |
| Per-session read loop | Single-threaded `SessionLoop` + per-connection `MirrorTail` chain | Ops enqueued in client send order |
| Enqueue → blob | Per-lane single-writer pump, monotonic blob names ([BlobLaneWriter](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneWriter.cs)) | Append sequence monotonic per lane |
| Lane → worker | Blob lease on lane marker ([BlobLeaseManager](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLeaseManager.cs)) | Exactly one drainer per lane |
| Worker read | Lex-name blob listing past checkpoint ([BlobLaneReader](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneReader.cs)) | Blobs replayed in append order |
| Apply | Per-`_id` grouping in the collator/bulk applier | Same-`_id` ops in a batch apply in enqueue order |

> **Ordering subtlety (state it before a reviewer finds it):** the `SessionId` shard must be derived from the *document key*, not only `_id`. Updates that filter by a business key (no `_id`) would otherwise all collapse into a single `<no-id>` bucket and serialize onto one lane, destroying fan-out. The fix hashes the sorted `DocumentKey` fields when `_id` is absent (`SessionBucketing.BucketForDocumentKey`). This is load-bearing for both ordering correctness and throughput.

### 4.4 Idempotency + last-writer-wins via the `__dwp__` optime guard

At-least-once delivery (§3.2) means the secondary *will* occasionally see a redelivered or reordered write. Correctness under that is enforced by a single reserved container field, `__dwp__` ([ReservedFields](../src/AzDocDBProxy_DualWrt.Core/ReservedFields.cs)), stamped by the worker:

```js
__dwp__: { optime: Timestamp(...), source: "backend" | "proxy", opid: "01H..." }
```

- **Updates / deletes / replaces** wrap their filter with an **optime guard** ([IdempotencyWriteWrapper.WrapFilter](../src/AzDocDBProxy_DualWrt.Worker/Apply/IdempotencyWriteWrapper.cs)): the stored `__dwp__.optime` must be `$lt` the incoming envelope's optime *or* not exist. A stale or duplicate redelivery therefore matches nothing and silently no-ops. This is exactly **last-writer-wins keyed on optime**.
- **Inserts** stamp `__dwp__` directly. A `DuplicateKey` (11000) on redelivery is resolved by probing the stored optime; if `stored ≥ incoming`, the op is reported `Completed` (idempotent replay) rather than an error (see `ResolveWriteErrorAsync` in [MongoBulkMirrorApplier](../src/AzDocDBProxy_DualWrt.Worker/Apply/MongoBulkMirrorApplier.cs)).
- **DDL** replays map "post-state already exists" codes (e.g. `NamespaceExists=48`, `IndexOptionsConflict=85/86`, `NamespaceNotFound=26`) to `Completed` (`IsIdempotentDdlReplay`).

Net effect: at-least-once on the wire becomes **effectively-once** at the secondary.

### 4.5 Conflict detection — `mixed_optime_source`

The guard also carries a **source guard**: the stored `__dwp__.source` must equal the envelope's source or be absent. If the same `_id` is written from both provenances (`backend` vs `proxy` optime), the guarded write matches nothing; the applier then probes by `_id`, detects the source mismatch, and routes the envelope to the **DLQ** as `mixed_optime_source` instead of blindly overwriting ([MongoBulkMirrorApplier.ResolveWriteErrorAsync / ResolveUnmatchedUpdateAsync](../src/AzDocDBProxy_DualWrt.Worker/Apply/MongoBulkMirrorApplier.cs)). This is the safety valve against silent divergence.

### 4.6 The single genuinely un-orderable case, disclosed

If two *different* client connections write the **same `_id` concurrently from different proxy replicas**, those writes land in two different `RR<replicaId>` folders and two independent drain streams. There is no global cross-replica serialization point. The mirror resolves them to whatever order the **primary committed**, via the optime guard — i.e. the mirror is "last-writer-wins" *the same way the primary is*. This matches the primary's own semantics and is the documented, accepted limitation.

---

## 5. What happens if a write fails on the primary

**Claim:** the primary is the source of truth. A failed primary write is never mirrored, and its error is never masked.

### 5.1 Total failure (`ok != 1`) — nothing is mirrored

Before any envelope is built, the deferred mirror path inspects the primary's reply with [ReplyInspector.Inspect](../src/AzDocDBProxy_DualWrt.Core/Mirror/ReplyInspector.cs), which returns `Ok = okValue >= 0.9999`. In [ProcessMirrorDeferredAsync](../src/AzDocDBProxy_DualWrt/Session/SessionLoop.cs): `if (!verdict.Ok) { LogMirrorAborted(...); }` and **no work item is built or enqueued**. The client already received the primary's exact error reply verbatim (§1.1). The mirror strictly follows the primary — a write the primary refused never reaches the secondary.

### 5.2 Partial bulk failure — only the rejected docs are dropped

For a bulk write where the primary accepts some ops and rejects others, the reply's `writeErrors[].index` array is parsed into `FailedIndices` (`ReplyInspector.ExtractFailedIndices`). `MirrorEnvelopeBuilder.BuildWriteEnvelopes` receives these indices and **skips exactly those docs** when building envelopes (threaded through `WriteMirrorWork.FailedIndices` in [SessionLoop](../src/AzDocDBProxy_DualWrt/Session/SessionLoop.cs)). So the secondary mirrors precisely the subset the primary accepted — no more, no less. The `ReplyVerdict` doc comment states the contract: *"The caller MUST skip these indices … so the secondary cluster does not receive docs the primary refused."*

### 5.3 Primary unreachable — the client is told, cleanly

If the primary cannot be dialed at session start, [SessionLoop.RunAsync](../src/AzDocDBProxy_DualWrt/Session/SessionLoop.cs) catches the `SocketException`, invalidates any stale SRV resolution, and returns a synthesized `code:6 HostUnreachable` error to the client. If the peer resets mid-session it is logged as session I/O, not a proxy fault. Either way the client gets a clean, actionable failure rather than a hang.

### 5.4 Mirror failure does not corrupt the primary result

The inverse also holds and is worth stating: a failure *in the mirror path* cannot affect the primary result the client already received. All background mirror exceptions are caught and logged only — `ProcessMirrorDeferredAsync` wraps its body in a `catch` whose comment reads *"Background inspect/extract failures must NEVER bubble: the client already received its reply."* The mirror is strictly downstream of, and subordinate to, the primary ack.

**Reviewer takeaway:** the primary is authoritative in both directions. Its failures are surfaced to the client and suppress the mirror; the mirror's failures are invisible to the client and never alter the primary outcome.

---

## 6. Design invariants (the short list to defend)

1. **Client latency = primary RTT.** Mirror work is scheduled only after the reply is flushed to the client (§1.1). Sole exception is opt-in `w:"secondary"` (§1.5).
2. **Durable, decoupled transport.** Blob append-log absorbs bursts; ingest and apply scale independently (§2.1).
3. **Horizontal scale on both sides.** Per-replica folders (no write contention) and per-lane leases (`P·L` units) (§2.2, §2.4).
4. **At-least-once + idempotent = effectively-once.** Checkpoint-after-apply plus the `__dwp__.optime` guard (§3.2, §4.4).
5. **Automatic, lossless worker failover.** Lease expiry/reacquire from the last checkpoint (§3.3).
6. **Primary is source of truth.** Failed/partial primary writes are never mirrored; mirror failures never touch the client (§5).
7. **Per-`_id` FIFO** via a deterministic hash chain agreed by all replicas (§4.3), with the honest cross-replica same-`_id` caveat (§4.6).

## 7. Known limitations to raise proactively

- **Unbounded lane channel** — favors never blocking the client, at the cost of memory growth if the proxy sustainedly outpaces blob upload (§2.6). Bounded-channel-with-overflow-policy is identified future work.
- **Apply throughput is the sizing constraint**, not proxy ingest — see the two-regime model and tuning levers in [perf-tuning-notes](perf-tuning-notes.md) (§2.6).
- **`MaxLeasesPerDrainer` must be recomputed on scale** — use the deploy script, not raw `kubectl scale` (§2.4).
- **Concurrent same-`_id` writes across replicas** resolve to primary commit order, matching (not exceeding) the primary's own last-writer-wins semantics (§4.6).
- **`mixed_optime_source`** conflicts are DLQ'd for operator inspection rather than auto-resolved (§4.5).

## 8. Source map (for reviewers who want to read along)

| Concern | Primary source file |
|---|---|
| Request/reply loop, deferred mirror, sync-ack | [SessionLoop.cs](../src/AzDocDBProxy_DualWrt/Session/SessionLoop.cs) |
| Primary socket (un-pooled, NoDelay, TLS) | [PrimaryConnection.cs](../src/AzDocDBProxy_DualWrt/Backend/PrimaryConnection.cs) |
| Reply gating, `ok`/`operationTime`/`writeErrors` | [ReplyInspector.cs](../src/AzDocDBProxy_DualWrt.Core/Mirror/ReplyInspector.cs) |
| Non-blocking enqueue, per-replica folder | [BlobMirrorSink.cs](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobMirrorSink.cs) |
| Lane batching, monotonic blobs | [BlobLaneWriter.cs](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneWriter.cs) |
| Lease acquire/renew/loss | [BlobLeaseManager.cs](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLeaseManager.cs) |
| Janitor, lane fan-out, failover reap | [BlobMirrorDrainService.cs](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobMirrorDrainService.cs) |
| Checkpoint-after-apply drain | [BlobLaneReader.cs](../src/AzDocDBProxy_DualWrt.Mirror.Blob/BlobLaneReader.cs) |
| Collation / bulk apply | [CollatingMirrorApplier.cs](../src/AzDocDBProxy_DualWrt.Worker/Apply/CollatingMirrorApplier.cs), [MongoBulkMirrorApplier.cs](../src/AzDocDBProxy_DualWrt.Worker/Apply/MongoBulkMirrorApplier.cs) |
| Idempotency guard / rider | [IdempotencyWriteWrapper.cs](../src/AzDocDBProxy_DualWrt.Worker/Apply/IdempotencyWriteWrapper.cs), [ReservedFields.cs](../src/AzDocDBProxy_DualWrt.Core/ReservedFields.cs) |
