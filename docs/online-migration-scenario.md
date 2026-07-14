# Online migration scenario — fleet cutover with zero coordinated downtime

This guide describes how to migrate **hundreds of independent client apps** from an
existing MongoDB cluster to **Azure DocumentDB** without a synchronized, big-bang
cutover. The proxy is the seam that lets each app move on its own schedule while the
two clusters are kept in sync in whichever direction the migration currently needs.

## The problem

You have many client apps pointed at a source MongoDB cluster. You want them all on
Azure DocumentDB, but you cannot get every app owner to redeploy and cut over at the
same instant. You need a path where:

- Apps keep running unchanged throughout the migration.
- The source and the target stay consistent while traffic is split across both.
- Each app can be repointed independently, and any step can be rolled back.

## The idea

The proxy always has **one synchronous primary** (byte-for-byte pass-through, reads +
writes) and an optional **asynchronous secondary mirror** (write-only, via the blob-log
transport). Migration is just a matter of *which cluster is primary* and *which
direction the mirror points* at each phase:

| Phase | Proxy primary (sync) | Dual-write mirror (async) | Net effect |
|---|---|---|---|
| 1. Insert the proxy | Source MongoDB | off | Transparent hop; no behavior change. |
| 2. Seed the target | Source MongoDB | off | Online migration fills DocumentDB from source. |
| 3. Flip + reverse-sync | Azure DocumentDB | → Source MongoDB | New writes land on DocumentDB; source stays current for anyone still reading it. |
| 4. Retire the source | Azure DocumentDB | off | DocumentDB is authoritative; mirror no longer needed. |

Because the mirror preserves **per-`_id` FIFO** and is last-writer-wins the same way the
primary is, the trailing cluster in each phase never drifts for records that flow
through the proxy.

![Zero-downtime migration process](../media/ZeroDowntimeMigrationProcessDiagram.png)

## Phases

### Step 1 — Put every app behind the proxy (no dual writes yet)

Ask each app owner to swap their direct MongoDB connection string for the proxy's
endpoint. This is a low-risk change: the proxy is configured with the **source MongoDB
as its primary** and **no secondary**, so it is a transparent pass-through — SCRAM,
reads, and writes all behave exactly as a direct connection would.

```mermaid
flowchart LR
    apps[100s of client apps] -->|mongodb:// proxy| proxy[dwp-proxy<br/>primary = Source]
    proxy -->|sync reads + writes| src[(Source MongoDB)]
```

- Configure: `Backends__PrimaryWrite__ForwardEndpoint` = source cluster; dual-write mirror **disabled**.
- App owners migrate to the proxy URL one at a time, on their own schedule.
- Optionally **pre-stage the Step 3 flip** here (gated reverse-mirror sink loaded but inactive) so the later cutover is a restart-free config change — the data flow above is unchanged since staging stays gated off.
- Exit criterion: **all** apps connect through the proxy; none hold a direct source connection.

### Step 2 — Online-migrate the source into DocumentDB

With every app on the proxy (still reading/writing the source), run an **online
migration** to bring Azure DocumentDB into sync with the source cluster. This is done
with your migration tool of choice (for example the Azure DocumentDB migration
tooling / native replication) and runs independently of the proxy.

```mermaid
flowchart LR
    apps[client apps] --> proxy[dwp-proxy<br/>primary = Source]
    proxy -->|sync| src[(Source MongoDB)]
    src -. online migration .-> ddb[(Azure DocumentDB)]
```

- The proxy keeps serving live traffic against the source; the migration catches
  DocumentDB up in the background.
- **Pre-provision schema on DocumentDB.** DDL (`createCollection`, `createIndex`, …) is
  *not* mirrored by the proxy, so indexes and collections must exist identically on both
  clusters before the flip in Step 3.
- **Pre-provision identity on DocumentDB.** The proxy forwards each client's own SCRAM
  handshake straight through to whichever cluster is primary — it never authenticates on
  the client's behalf. So the moment DocumentDB becomes primary, every client's next
  connection re-runs SCRAM against DocumentDB and only succeeds if the **same credentials
  already exist there**. Before the flip, create on DocumentDB — identically to the source:
  - the **same usernames and passwords** the apps present (same plaintext secret),
  - the **same auth mechanism** (SCRAM-SHA-256) enabled for each user,
  - the **same `authSource` database** (usually `admin`) holding each user,
  - **equivalent roles/permissions** so the authenticated user can read/write the same data.
  Users and roles, like DDL, are not mirrored by the proxy.
- Exit criterion: DocumentDB is caught up and its replication lag from the source is small
  and steady.

### Step 3 — Flip the proxy to DocumentDB and reverse-sync back to the source

Now roll the proxy fleet over so that **DocumentDB is the primary** and the proxy
**dual-writes back to the source MongoDB** as the async secondary. Do this gradually
(rolling restart / staged replica config) rather than all at once.

```mermaid
flowchart LR
    apps[client apps] --> proxy[dwp-proxy<br/>primary = DocumentDB]
    proxy -->|sync reads + writes| ddb[(Azure DocumentDB)]
    proxy -.async mirror.-> src[(Source MongoDB)]
```

Why the reverse mirror matters: during the rolling flip the fleet is briefly **mixed** —
some proxy instances still have the source as primary while others have already moved to
DocumentDB. Mirroring DocumentDB writes back to the source keeps the source current, so
any instance still reading from it returns up-to-date data. The source effectively
becomes a hot, readable fallback you can still roll back to.

- Flip config: `Backends__PrimaryWrite__ForwardEndpoint` = DocumentDB; enable the
  dual-write mirror targeting the source (`Mongo__Uri` = source connection string).
- Roll instances slowly and watch mirror apply-lag (see the
  [mirror pipeline tuning guide](perf-tuning-notes.md)).
- Rollback at any point by pointing primary back at the source — the reverse mirror
  means the source never fell behind.
- Exit criterion: **all** proxy instances have DocumentDB as primary; no reads are being
  served from the source.

### Step 4 — Stop dual writes and retire the proxy

Once every request reads and writes DocumentDB through the proxy, the source is no longer
in the serving path. Disable dual writes, then ask each app owner to swap the proxy URL
for the **direct DocumentDB URL** — again, independently and on their own schedule.

```mermaid
flowchart LR
    apps[client apps] -->|mongodb:// DocumentDB direct| ddb[(Azure DocumentDB)]
    proxy[dwp-proxy<br/>drain then deprovision] -.-> ddb
```

- Turn off the mirror so the source stops receiving writes (it is now stale by design).
- App owners cut over to the direct DocumentDB connection string one at a time.
- Once no app connects to the proxy, **deprovision the proxy** (and the source cluster
  when you are ready).

## Considerations

- **Schema first.** DDL is not mirrored. Create every collection and index on the target
  before the Step 3 flip, and keep them in sync for any DDL issued during the migration.
- **Identity first.** Users, passwords, and roles are not mirrored either. Because the proxy
  passes the client's SCRAM through to the backend (no proxy-side auth), the target must
  carry the **same usernames/passwords, the same SCRAM-SHA-256 mechanism, the same
  `authSource` db, and equivalent roles** before the flip — otherwise clients fail to
  authenticate the instant DocumentDB becomes primary.
- **Async mirror lag.** The trailing cluster in Steps 2–3 is eventually consistent
  (~hundreds of ms in steady state, bounded under burst). Read-after-write against the
  *primary* of each phase is always consistent because reads and writes share the proxy's
  primary connection.
- **Concurrent same-`_id` writes** resolve to the primary's commit order (last-writer-wins),
  exactly as they would without the proxy. See the Known limitations in the
  [README](../README.md).
- **Transactions and DDL** are not mirrored end-to-end; plan those windows around the flip.
- **Verify before each exit criterion.** Compare document counts / checksums between the
  two clusters before moving apps forward, so a cutover is always reversible.

## Doing this in production (AKS)

The proxy and worker run on AKS in the `dwp` namespace (see the
[deployment scripts](../deploy/AKS)): the proxy is the StatefulSet `dwp-proxy` fronted by
a `LoadBalancer` Service on TCP `27017`, and the worker is the Deployment `dwp-worker`.
Three operational levers drive the whole migration:

| Lever | Where it lives | How to change it |
|---|---|---|
| **Which cluster is primary** | proxy `Backends__PrimaryWrite__ForwardEndpoint` (env at deploy; runtime ConfigMap at flip) | Re-run `deploy-to-aks.ps1` with a new `-PrimaryFqdn` (re-applies the manifest, rolls the StatefulSet), **or** flip it in place with `trigger-switchover.ps1 -TargetFqdn <fqdn>`, which hot-edits the runtime ConfigMap so only new sessions re-dial — no pod restart. |
| **Stage for the in-place flip** | proxy env `BlobMirror__StageForSwitchover` | Deploy with `-StageSwitchover` to pre-build the (gated) reverse-mirror sink on the proxy so the Step 3 cutover can turn dual writes on in place — without a re-deploy or StatefulSet roll. Data stays gated off until the flip. |
| **Where the mirror applies** | worker Secret `secondary-docdb-connstr` → `Mongo__Uri` | Set at deploy time (SecureString prompt); update the Secret and restart the worker to retarget. |
| **Dual writes on/off** | proxy env `BlobMirror__Enabled` + worker replica count (deploy-time defaults; runtime ConfigMap at flip) | Flip in place with `trigger-switchover.ps1 -Direction disable-dualwrites` (mirror off, worker to 0, DocumentDB primary retained — no redeploy), or set the deploy-time default with `-DisableDualWrites`. The worker is the only thing that applies mirrored writes to the secondary. |

> Managed identity is used end-to-end for the blob-log transport (proxy + worker via AKS
> Workload Identity). The only connection string in play is the secondary MongoDB target,
> held in the `secondary-docdb-connstr` k8s Secret.

### Step 1 — Insert the proxy (primary = source, staged for the later flip)

Deploy with the **source cluster as primary** and **stage the switchover up front**, then move
app owners onto the LB endpoint one at a time. `-StageSwitchover` keeps the data plane a pure
pass-through — primary is the source, dual writes are **off**, the worker runs at 0 replicas — but
it also pre-builds the gated reverse-mirror sink, creates the runtime ConfigMap the in-place flip
hot-edits, and stores the reverse-mirror target in the worker Secret, all **inactive** until Step 3.
When prompted, enter the **SOURCE** connection string as the secondary (reverse-mirror) target.

Why stage here: the in-place flip needs the gated sink already loaded in the proxy process — you
cannot hot-swap the `NoopMirrorSink` into a real sink without a pod restart. This first deploy
restarts the pods anyway (nothing is live to disrupt yet), so staging now pays that one unavoidable
roll for free and makes the Step 3 cutover a pure, restart-free config reload.

```pwsh
# Primary = existing source cluster. Data plane is pure pass-through, but the proxy is staged for
# the later in-place flip (gated sink + runtime ConfigMap + reverse-mirror Secret, all inactive).
# When prompted, enter the SOURCE connection string as the secondary (reverse-mirror) target.
./deploy/AKS/deploy-to-aks.ps1 `
  -ResourceGroupName <rg> -Location <region> -OwnerTag <owner> `
  -PrimaryFqdn <source-cluster-fqdn> -PrimaryTlsSni <source-sni> `
  -StageSwitchover

kubectl -n dwp get svc dwp-proxy -o jsonpath='{.status.loadBalancer.ingress[0].ip}'  # hand this IP to app owners
```

> Prefer a minimal, secret-free insertion? Deploy with `-DisableDualWrites` instead (no secondary
> connection string needed) and stage later in Step 3 as its own step — at the cost of one extra
> StatefulSet roll when you stage.

Exit criterion: every app connects through the proxy IP; no app holds a direct source connection.

### Step 2 — Online-migrate the source into DocumentDB

Leave the proxy serving the source. Run your online migration tool (Azure DocumentDB
migration / native replication) from source → DocumentDB, and **pre-create every
collection and index on DocumentDB** (DDL is not mirrored). **Also pre-provision identity
on DocumentDB** — the same usernames/passwords, SCRAM-SHA-256 mechanism, `authSource` db,
and roles the apps use — because the proxy passes client SCRAM straight through and clients
re-authenticate against DocumentDB the instant it becomes primary. Watch replication lag
until it is small and steady before flipping.

### Step 3 — Flip primary to DocumentDB, reverse-mirror to the source

Because Step 1 already **staged** the fleet with `-StageSwitchover`, the gated reverse-mirror sink,
the runtime ConfigMap, and the reverse-mirror Secret are already loaded and inactive on the running
pods. Step 3 is therefore a single, restart-free step — just **trigger** the cutover. No re-render
of the manifest and no StatefulSet roll, so live TCP sessions are never severed.

> Didn't stage in Step 1 (deployed with `-DisableDualWrites`)? Stage now first, then trigger. This
> rebuilds the proxy with the gated sink and prompts for the **SOURCE** connection string as the
> reverse-mirror target, at the cost of one StatefulSet roll. Skip this block if Step 1 was already
> staged. It sets `BlobMirror__StageForSwitchover=true`, keeps the primary on the source with dual
> writes **off**, and stores the source target in the worker Secret — all inactive until the flip.
>
> ```pwsh
> ./deploy/AKS/deploy-to-aks.ps1 `
>   -ResourceGroupName <rg> -Location <region> -OwnerTag <owner> `
>   -PrimaryFqdn <source-fqdn> -PrimaryTlsSni <source-sni> `
>   -StageSwitchover
> ```

**Trigger the cutover in place.** Flip primary source → DocumentDB and enable the reverse
mirror back to the source in one coordinated switch, triggered via kubectl — no pod restart,
so existing connections keep flowing. `trigger-switchover.ps1` rewrites the proxy's runtime
ConfigMap (`dwp-proxy-runtime`), which the proxy reloads through `IOptionsMonitor`
(reload-on-change): it writes a `Backends:PrimaryWrite` override pointing at DocumentDB so
**new** sessions dial it, and `BlobMirror:Enabled` flips to `true` so the worker drains the
reverse blob-log to the source. Sessions already forwarding keep their upstream socket and
drain naturally as clients reconnect.

```pwsh
# In-place cutover: source -> DocumentDB, reverse mirror on, worker scaled up. No pod roll.
./deploy/AKS/trigger-switchover.ps1 -Direction cutover `
  -TargetFqdn <documentdb-fqdn> -TargetTlsSni <documentdb-sni> -WorkerReplicas 2

# Watch the flip converge and get told when it is done. Read-only: it polls until every proxy
# pod is on DocumentDB with the reverse mirror enabled and no new session dials the source.
./deploy/AKS/watch-switchover.ps1 -TargetFqdn <documentdb-fqdn>

./tools/backlog-monitor.ps1   # optional: watch reverse-mirror apply-lag draining to the source

# Roll back at any time (source becomes primary again via the pod env, mirror off):
#   ./deploy/AKS/trigger-switchover.ps1 -Direction rollback
```

**Monitor the switchover to completion.** `watch-switchover.ps1` polls the fleet and prints a
per-window status table, then announces **SWITCHOVER COMPLETE** once both hold for a few
consecutive windows: (1) every proxy pod's mounted runtime file shows DocumentDB as primary
with the reverse mirror enabled — the authoritative per-pod signal, since the `Mirror gate OPEN`
log only prints on the first mirrored write and can lag under sparse traffic — and (2) no new
client session has dialed the source, so all fresh traffic lands on DocumentDB while pre-flip
sessions drain as their clients reconnect. It also reports the reverse-mirror apply rate so you
can see the source staying current for rollback. If long-lived pre-flip sessions may still
exist, confirm the source cluster's own connection count has dropped to just the worker.

> The ConfigMap file refreshes on each pod in ~60–90s (kubelet sync period) before the proxy
> reloads it — expect a short delay between running the script and new sessions landing on
> DocumentDB. `watch-switchover.ps1` (above) reports that convergence and tells you when it is
> complete.

> Fallback (rolls the proxy — severs live sessions on each rolled pod): re-run the deploy with
> DocumentDB as `-PrimaryFqdn` and the source as the secondary, plus `-WorkerReplicas 2`, then
> `kubectl -n dwp rollout status statefulset/dwp-proxy`. Use only if the runtime ConfigMap is
> absent (proxy predates the in-place-flip feature).

Why the reverse mirror matters: during the flip the fleet is briefly **mixed** — some proxy
sessions still land on the source while others have moved to DocumentDB. Mirroring DocumentDB
writes back to the source keeps the source current, so anything still reading it stays
up to date and rollback is always available.

Rollback re-points primary back at the source; the reverse mirror means the source never fell
behind. Exit criterion: all proxy pods have DocumentDB as primary and no reads are served from
the source.

### Step 4 — Stop dual writes and retire the proxy

Turn dual writes off **in place** — no redeploy, just like the Step 3 flip. `trigger-switchover.ps1
-Direction disable-dualwrites` rewrites the runtime ConfigMap to set `BlobMirror:Enabled=false`
while **keeping DocumentDB as the primary** (it preserves the existing `Backends:PrimaryWrite`
override, unlike `-Direction rollback`, which reverts to the source), and scales the worker to 0.
The proxy closes the mirror gate on the next reload, so no further envelopes are written to the
blob log. Then let app owners swap the proxy IP for the **direct DocumentDB connection string** on
their own schedule, and deprovision the proxy once no client connects to it.

```pwsh
# In-place: mirror off, worker to 0, DocumentDB stays primary. No pod restart, no redeploy.
./deploy/AKS/trigger-switchover.ps1 -Direction disable-dualwrites

# app owners cut over to the direct DocumentDB URL independently
kubectl -n dwp get svc dwp-proxy   # confirm no client traffic before deprovisioning
```

> This is **not** a rollback: `-Direction rollback` drops the `Backends` override so the source
> becomes primary again, whereas `disable-dualwrites` leaves DocumentDB authoritative. The runtime
> ConfigMap persists across pod restarts, so the mirror stays off without a redeploy. Any envelopes
> still buffered from before the switch remain in the blob log — delete the mirror container per the
> [README reset steps](../README.md) once the worker has drained them. For a quick pause you can
> instead `kubectl -n dwp scale deployment/dwp-worker --replicas=0`, but the proxy keeps appending
> to the blob log until the gate is closed via `disable-dualwrites`.

## Try it locally

[test/local/migrate-scenario.ps1](../test/local/migrate-scenario.ps1) runs all four phases
end-to-end against the Docker stack in [test/local](../test/local), mapping the roles onto
two local MongoDB containers (source = 27018, DocumentDB stand-in = 27019) plus Azurite for
the blob-log transport:

```pwsh
cd test/local
pwsh ./migrate-scenario.ps1
```

It asserts, per phase: (1) writes reach the source only; (2) the seed copies existing docs to
the target; (3) after the flip, new writes land on the target synchronously and propagate back
to the source via the reverse mirror while pre-migration data is preserved; (4) with dual writes
stopped, new writes stay on the target only. It tears the stack down on exit (use `-KeepUp` to
leave it running).

