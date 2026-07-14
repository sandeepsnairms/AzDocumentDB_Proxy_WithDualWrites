# Measuring latency and errors

Quick recipes for anyone on the team who needs to answer "how fast is the mirror right now?" or "did anything fail during the last run?" against a live AKS deployment of the dual-write proxy.

All helpers listed here already exist in this folder — this file just tells you which one to run for which question.

---

## 0. One-time setup

```powershell
# Azure CLI + kubectl reachable
az login
az account set --subscription <sub-id>

# Point kubectl at the AKS cluster
az aks get-credentials -g <rg> -n <aks-cluster> --overwrite-existing
kubectl config current-context
kubectl -n dwp get pods -o wide
```

### Environment-specific IDs

The KQL helpers below have the **Log Analytics workspace id** and **storage account** hard-coded to the current sandbox:

| Helper reads | Current value | Change to your env by editing |
|---|---|---|
| Workspace id (LAW) | `<law-workspace-id>` | `$ws` at the top of every `latency-kql*.ps1` and `apply-*.ps1` |
| Storage account (blob log) | `<storage-account>` | `-StorageAccount` param on `backlog-by-lane.ps1` / `analyze-mirror-latency.ps1` |

Look them up for your deploy:

```powershell
# LAW workspace id used by the AKS cluster's ContainerLog table
az monitor log-analytics workspace list -g <rg> --query "[].customerId" -o tsv

# Storage account that holds the blob log
az storage account list -g <rg> --query "[?starts_with(name,'dwp')].name" -o tsv
```

---

## 1. Drive a controlled workload

Use the load generator sweep to push realistic traffic (mixed OLTP, bulk, bulk_fail, query, large, txn):

```powershell
cd tools\loadgen
.\run-full-sweep.ps1 -ResourceGroupName <rg> -Replicas 4 -DurationSec 300
```

Prompts once for the proxy and secondary connection strings, spawns 4 ACI replicas per scenario, waits for each batch to finish, then rebuilds [tools/loadgen/exec-summary.md](loadgen/exec-summary.md) via `collect-summary.ps1`.

For a single ad-hoc write burst (no scenarios), point any MongoDB client at `mongodb://<proxy-ip>:27017/?directConnection=true&tls=false`.

---

## 2. Client-observable latency (per-operation p50/p95/p99)

The load generator already computes p50/p95/p99/max per operation and per replica and folds them into `exec-summary.md`. Read that file after a sweep — the "How to read the numbers" section describes every column.

For a one-off custom driver, `loadgen.py` emits one JSON `final_summary` line per container with the same shape; feed those files to `collect-summary.ps1`:

```powershell
.\collect-summary.ps1 -InputDir <folder-of-final_summary-JSONs> -OutputFile summary.md
```

---

## 3. Mirror apply latency on the secondary (worker-side BulkWriteAsync)

`Bulk applied` log lines carry `elapsedMs=<n>` per batch (worker code: `src/AzDocDBProxy_DualWrt.Worker/Apply/MongoBulkMirrorApplier.cs`, `LogBulkApplied` — EventId 6200, `Debug` level).

```powershell
# p50/p95/p99/max of BulkWriteAsync per 5-min bucket + overall
# arg = lookback window in hours (default 2)
.\tools\apply-latency.ps1 2
```

If p99 spikes, drill into per-worker throughput:

```powershell
.\tools\apply-throughput.ps1     # 5-min buckets, last 6h, worker count included
.\tools\latency-kql.ps1 -Hours 6 # apply throughput + folder leases + batch summary
```

---

## 4. End-to-end replication lag (client-write → visible on secondary)

Two independent measurements, use whichever fits:

**A. From a load-gen run** — every `loadgen.py` container runs a probe-insert thread and reports `Lag p50/p95/p99/max`. Read the "Secondary replication lag" table for each scenario in `exec-summary.md`.

**B. From storage blob timestamps** (no active traffic needed):

```powershell
# Age of oldest unapplied envelope on every lane
.\tools\backlog-by-lane.ps1

# Same, plus fleet-wide totals and rough drain-rate implication
.\tools\analyze-mirror-latency.ps1
```

Newest blob age = current envelope-write lag; oldest blob age = worst-case apply lag for that lane.

---

## 5. Errors, warnings, and DLQ signals

### 5a. Real-time (immediate, no ingestion delay)

```powershell
# Any warn/error/fail on any worker in the last 15 min
kubectl -n dwp logs -l app=dwp-worker --since=15m --prefix=true 2>$null `
  | Select-String -Pattern 'warn:|error|fail|DLQ|PermErr|transient|timeout|Mirror aborted'

# Same for the proxy
kubectl -n dwp logs -l app=dwp-proxy  --since=15m --prefix=true 2>$null `
  | Select-String -Pattern 'warn:|error|fail|Mirror aborted|closed by peer'
```

### 5b. Historical, aggregated (via Log Analytics)

```powershell
# Top 20 distinct error/warn message shapes fleet-wide (6h window)
# (Q5 in latency-kql-deep.ps1 — cheapest way to spot a new failure mode)
.\tools\latency-kql-deep.ps1
```

Key EventIds to search for in `ContainerLog.LogEntry`:

| EventId | Meaning | Where |
|---|---|---|
| 6205 / 6206 | Worker warnings (transient apply failure, retry) | `MongoBulkMirrorApplier.cs` |
| 6209 / 6210 / 6222 / 6223 / 6224 | Worker warnings (permanent / DLQ candidate) | same |
| 6221 | Worker PermErr count for a batch | same |
| 4 | Drain-service janitor error | `BlobMirrorDrainService.cs` |
| 6 | Folder tombstoned (stale writer reaped) | same |
| 7 | Idle lease released (folder "caught up") | same |

Ad-hoc KQL to count permanent apply errors in the last hour:

```kusto
ContainerLog
| where TimeGenerated > ago(1h)
| where LogEntry has "PermErr" or LogEntry has "DLQ"
| summarize c=count() by bin(TimeGenerated, 5m)
| order by TimeGenerated asc
```

---

## 6. Backlog / catch-up

After a burst, or after a config change, use this to know when the secondary has fully caught up.

```powershell
# Watches kubectl logs; declares "drained" after 3 consecutive 30s windows
# with zero Bulk-applied events fleet-wide. Real-time; no LAW ingestion lag.
.\tools\backlog-monitor.ps1 -WindowSeconds 30 -ConsecutiveZeroToDeclareDone 3 -MaxMinutes 45
```

If you want the corroborating storage view (oldest/newest envelope age per lane):

```powershell
.\tools\backlog-by-lane.ps1
```

Backlog is fully drained when **both** signals hold:

1. `backlog-monitor.ps1` reports zero envelopes per window for ≥ `IdleLeaseReleaseSeconds` (default 120 s).
2. Worker logs show `Releasing idle lease on <folder>` (EventId 7) for every active folder.

---

## 7. Post-burst deep dive (section-8 style report)

For a written report that mirrors the shape of [tools/loadgen/exec-summary.md §8](loadgen/exec-summary.md), narrow the window and run:

```powershell
# Edit $writeStart / $writeEnd / $applyEnd at the top of the script first
.\tools\latency-kql-writeburst-summary.ps1
```

Produces the eight sub-queries used to write §8: proxy-total, proxy-by-replica, apply-total, apply-by-worker, apply-rate-per-30s, errors, mirror-aborted, and lease events per worker+folder.

The lower-level `latency-kql-writeburst.ps1` runs the same queries individually if you want to iterate on a single one.

---

## 8. Cheat sheet

| Question | Command |
|---|---|
| How fast is the secondary applying right now? | `.\tools\apply-latency.ps1 1` |
| What throughput sustained over 6h? | `.\tools\apply-throughput.ps1` |
| Any errors in the last 15 min? | `kubectl -n dwp logs -l app=dwp-worker --since=15m \| Select-String warn\|error\|fail` |
| Is there a backlog? How old? | `.\tools\backlog-by-lane.ps1` |
| Is the backlog draining? When will it finish? | `.\tools\backlog-monitor.ps1` |
| Full replication-lag numbers under known load | `cd tools\loadgen; .\run-full-sweep.ps1 -ResourceGroupName <rg>` → read `exec-summary.md` |
| Write a §8-style burst report | edit windows in `latency-kql-writeburst-summary.ps1` and run it |
