# Mirror pipeline — tuning guide

How to size and tune the primary → secondary mirror pipeline for your workload.
Reach for this when you deploy against a new load shape, or when apply-lag stops
meeting your SLA. All settings below are environment variables set in
[deploy/AKS/k8s/dwp.yaml.tmpl](../deploy/AKS/k8s/dwp.yaml.tmpl) (surfaced as
parameters on [deploy/AKS/deploy-to-aks.ps1](../deploy/AKS/deploy-to-aks.ps1)).

## 1. Service level

| Path | Commitment |
|---|---|
| Client → primary | **Zero added latency.** Mirror-log append is fire-and-forget; it never blocks the primary reply. |
| Primary → secondary | **Apply-lag ≤ N minutes.** Defaults in this guide target a 5-minute ceiling. |

**Cardinal rule.** Sustained proxy write-rate must stay below sustained apply
rate. If it does not, apply-lag grows linearly with test duration. The fix is
always to raise apply capacity (§4) — never to throttle the proxy.

## 2. Configuration knobs

Defaults target **≤ 3 000 writes/sec on one hot collection with a 5-minute SLA**.
If your workload matches that profile, deploy with defaults. Otherwise use §3.

| Setting | Default | Prescription |
|---|---|---|
| `ProxyReplicas` (P) | 8 | Size to peak proxy CPU. Each replica adds `L` lease units. |
| `WorkerReplicas` (W) | 8 | `ceil(required_fleet_env_per_sec / 6000)`, capped at nodepool capacity. Add one spare for bursts. |
| `BlobMirror__LaneCount` (L) | 32 | Keep `P × L ≥ 4 × W` (every worker gets ≥ 4 lanes) and `P × L ≤ 1000` (bounds blob-store churn). |
| `BlobMirror__MaxLeasesPerDrainer` | auto `ceil(P × L / W)` | Leave at auto. Never `0` (unbounded) in production — one worker can then monopolise every lease. |
| `Collator__FlushIntervalMs` | 1500 | Dominant throughput lever in the time-bound regime (§5). Lower toward 500–750 ms to raise throughput; raise only if the size trigger is already firing. |
| `Collator__FlushMaxDocs` | 15000 | Hard cap on buffered envelopes per collection. Raise only if pod memory > 8 GiB and the cap fires under bursts. |
| `Collator__MaxParallelCollections` | 8 | Concurrent bulks across distinct collections per pod. Raise to `max(8, n_hot_collections)`. Overshoot is free. |
| `Collator__MaxBulkParallelismPerCollection` | 8 | Concurrent bulks within one collection per pod. **Primary throughput lever for hot-collection workloads.** |
| `Collator__MaxBulkBatchSize` | 1500 | Envelopes per MongoDB bulk. Lower to 750 if secondary p95 bulk latency > 1500 ms. |
| Workload node count | `≥ P + W` | ~2 vCPU/pod ⇒ roughly one pod per general-purpose node. Under-provisioning strands pods in `Pending`. |

Nominal per-pod ceiling ≈ `MaxBulkParallelismPerCollection × MaxBulkBatchSize ×
(1000 / bulk_latency_ms_p50)` ≈ **6 000 env/sec** with defaults. This holds only
in the size-bound regime (§5); hot single-collection loads are usually
time-bound and deliver far less until you lower `FlushIntervalMs`.

## 3. Sizing recipe

1. **Measure** (§6.1): `peak_write_rate`, `env_per_write` (assume 2.5 if unknown),
   `n_hot_collections`, `per_bulk_latency_ms_p50` (assume 500 ms).
2. **Fleet target**: `required_fleet_env_per_sec = peak_write_rate × env_per_write × 1.3` (30 % headroom).
3. **Workers**: `W = ceil(required_fleet_env_per_sec / 6000)`. Round up, cap at nodepool capacity.
4. **Lanes**: `L = max(4, ceil(4 × W / P))`, upper bound 64, keep `P × L ≤ 1000`.
5. **Leases**: leave `MaxLeasesPerDrainer` at auto.
6. **Collections**: `MaxParallelCollections = max(8, n_hot_collections)`.
7. **Deploy, then verify (§6).** If a check fails, apply the matching lever (§4).

### Capacity math

For fleet apply rate `R` and a burst `(rate B, duration T)` against SLA `S`:

```
if B ≤ R:  0 backlog                                              → SLA passes
if B > R:  backlog = (B − R) × T;  drain = backlog / R
           SLA passes iff drain ≤ S
```

To lift `R`: raise `MaxBulkParallelismPerCollection` first (config-only), then
add `WorkerReplicas` (needs nodepool capacity).

## 4. Tuning playbook

Find the symptom (from §6 verification), apply the lever, re-verify.

| Symptom | Root cause | Lever |
|---|---|---|
| Fewer than `W` workers show `Bulk applied` | Lease starvation | Confirm `P × L ≥ W`; if not raise `LaneCount`/`ProxyReplicas`. Confirm `MaxLeasesPerDrainer ≥ ceil(P × L / W)`. |
| `nonEmpty = 1` while `parN > 1` | Sharding collapse (SessionId bucketing) | Fix envelope SessionId derivation. Adding workers will NOT help. |
| All workers active, `avg_concurrent ≈ 1` | Sharding ineffective for flush size | Confirm `MaxBulkParallelismPerCollection > 1`; adjust `FlushIntervalMs` per §5. |
| Apply below ingest **and** per-flush count ≪ `FlushMaxDocs` (time-bound) | Flush is timer-driven; pods idle between flushes | **Lower** `FlushIntervalMs` (1500 → 750 → 500). Throughput scales ~inversely down to a ~750 ms floor. |
| `avg_concurrent ≈ parN` but apply-lag still over SLA | Apply capacity below workload | Raise `MaxBulkParallelismPerCollection`, then `WorkerReplicas`. |
| Bulk `p95_ms` > 1500 | Secondary I/O-bound | Lower `MaxBulkBatchSize` 1500 → 750, or scale up the secondary Azure DocumentDB tier. |
| Blob-store 429s in cluster events | Too many small blob writes / lease renewals | Lower `LaneCount` and/or raise `FlushIntervalMs`. |
| Pods `Pending` after deploy | Nodepool undersized | Scale workload nodepool to `≥ P + W`. |

## 5. Flush regime — the one concept that trips people up

A flush fires on whichever comes first: **time** (`FlushIntervalMs`) or **size**
(`FlushMaxDocs`).

- **Size-bound** (per-flush count reaches `FlushMaxDocs`): flushes run back-to-back,
  bulks are already maximally wide, and the interval is irrelevant. Raise
  `FlushMaxDocs` (not the interval) to widen bulks. This is the regime the §2
  ceiling assumes.
- **Time-bound** (per-flush count stays below `FlushMaxDocs` — the common
  hot-collection case): the worker idles until the timer fires, so throughput ≈
  `accumulated_docs / interval` and scales **inversely** with `FlushIntervalMs`.
  Halving the interval roughly doubles env/sec, down to a ~750 ms floor. **Lower**
  the interval to raise throughput; raising it only adds idle time and apply-lag.

Decide which regime you are in first (compare per-flush envelope count against
`FlushMaxDocs`). To move a time-bound load into the size-bound regime, lower
`FlushMaxDocs` until the size trigger fires within one interval. Either way, keep
the interval under your SLA headroom — it is added to worst-case apply-lag.

## 6. Verification

Run these against your Log Analytics workspace (KQL) or storage account
(blob probes). Bracket each query tightly around one run in UTC, and purge the
mirror-log container between runs — overlapping runs contaminate every
window-bounded query.

**Canonical order:** measure current lag/backlog (B) → confirm fan-out (C) →
confirm throughput ceiling (D) → route to a fix (§4).

| # | Question | Signal / pass gate |
|---|---|---|
| 6.1 | End-to-end lag + amplification | `tail_after_proxy_s ≤ SLA`; read `env_per_write` for §3. From `Bulk applied` + `Forwarded (Write)` log lines. |
| 6.2 | Per-pod fan-out | All `W` workers present, envelopes within ±10 %. Missing rows ⇒ lease starvation. |
| 6.3 | Effective concurrent bulks (Little's Law) | `avg_concurrent ≈ MaxBulkParallelismPerCollection`. `≈ 1` ⇒ flush buffers too small. |
| 6.4 | Bulk latency (secondary health) | `p95_ms ≤ 1500`. Higher ⇒ secondary I/O-bound. |
| 6.5 | Backlog age + depth (direct SLA probe) | Oldest pending blob name embeds write epoch-ms; `oldest_age_min × 60 ≤ S`. Works mid-drain. |
| 6.6 | Collator fan-out (`parN` / `nonEmpty`) | `min_nonEmpty ≈ avg_parN`. `nonEmpty = 1` with `parN > 1` ⇒ sharding collapse. |

Ready-to-run KQL and blob-probe scripts live alongside the helpers in
[tools/](../tools) (`latency-kql*.ps1`, `backlog-by-lane.ps1`,
`analyze-mirror-latency.ps1`). Each carries a workspace-id / storage-account
parameter at the top — set it to your environment before running.

## 7. Reference baselines

Sanity checks. If a fresh measurement disagrees dramatically, re-measure before
trusting downstream sizing.

| Quantity | Reference | Notes |
|---|---|---|
| Envelope amplification (mixed insert/update) | ~2.4 env/write | Insert-only ≈ 1.0; transactional / index-heavy up to 3.0+. |
| Per-bulk p50 latency (250–500-env shards, Azure DocumentDB mid-tier) | ~500 ms | Grows ~linearly beyond 1 000 envelopes. |
| Per-pod apply rate (defaults, size-bound) | ~6 000 env/sec | Multiply by `W` for fleet rate. |
| Fleet apply rate (defaults, W = 8) | ~21 000 writes/sec | Assumes 2.4 env/write. |
| `FlushIntervalMs` sweep (single hot collection, W = 12) | 5000 → ~630 · 1500 → ~2200 · 750 → ~3700 env/s | Near-inverse; diminishing below ~750 ms. |
| Per-pod apply rate, measured time-bound (750 ms, W = 12) | ~310 env/sec | ~20× below the size-bound ceiling — size trigger never fired. |
| Envelopes per blob (hot collection, 750 ms) | ~16 (1–51) | Blob = one lane-writer flush; first 4 bytes are a little-endian Int32 count. |
| Mirror-log container recreate wait (Azure name-lock) | 30–60 s | Only relevant when purging between runs. |

## 8. Deploy-time checklist

- [ ] Workload nodepool has ≥ `P + W` nodes.
- [ ] Deploy banner shows the expected `P × L` lease-unit count and per-collection parallelism.
- [ ] All `P` proxy pods and `W` worker pods report `Running`.
- [ ] Mirror-log container has exactly `P` heartbeat blobs and no lane data (clean start).
- [ ] A sanity write via any client appears in §6.1 within one minute.

## 9. Measurement tooling

All shipped in this repository:

- **Client latency bench** — [test/local/bench-latency.ps1](../test/local/bench-latency.ps1): per-op latency for reads/writes against the proxy vs direct-to-primary. Confirms the "zero added latency" commitment.
- **Load generator** — [tools/loadgen/loadgen.py](../tools/loadgen/loadgen.py) + [run-full-sweep.ps1](../tools/loadgen/run-full-sweep.ps1) + [collect-summary.ps1](../tools/loadgen/collect-summary.ps1): drives a scenario mix from ACI replicas and emits a Markdown summary with throughput, latency percentiles, and replication lag.
- **Secondary micro-probe** — [tools/loadgen/probe-latency.js](../tools/loadgen/probe-latency.js): isolates whether a slow §6.4 p95 is the secondary's fault or the pipeline's.
- **Live monitor** — [deploy/AKS/monitor-aks.ps1](../deploy/AKS/monitor-aks.ps1): one line per tick with pod CPU/mem, mirror-log blob growth, worker apply tail, and TCP reachability. Run it in a side terminal to watch backlog build-up before the KQL queries catch up.

**One measurement run:** start the monitor → kick off the sweep → note its `runId`
window → aggregate client-side with `collect-summary.ps1` → run the §6 queries
over the same window for the server-side view.
