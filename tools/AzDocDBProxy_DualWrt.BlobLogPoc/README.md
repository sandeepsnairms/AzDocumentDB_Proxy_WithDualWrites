# dwp-blob-poc

POC for a mirror pipeline backed entirely by Azure Blob Storage.
Each scenario asserts one design claim end-to-end against a local Azurite emulator.

## Why

The production design proposed in the main `README.md` uses
per-replica blob folders, lex-ordered monotonic blob names, blob leases for
folder ownership, and the existing `__dwp_optime__` guard for cross-replica
correctness. This POC validates the load-bearing parts of that design in
isolation.

## Prerequisites

- .NET 10 SDK (pinned in `global.json`)
- Azurite (any modern version). Easiest:

  ```pwsh
  docker run --rm -d --name azurite -p 10000:10000 `
      mcr.microsoft.com/azure-storage/azurite `
      azurite-blob --blobHost 0.0.0.0
  ```

## Run

```pwsh
# Run all scenarios end-to-end
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLogPoc

# One at a time
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLogPoc -- ordering
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLogPoc -- multi-lane
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLogPoc -- crash
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLogPoc -- optime
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLogPoc -- high-volume
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLogPoc -- lifecycle

# Wipe the container
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLogPoc -- clean
```

To target a real storage account instead of Azurite, set `BLOB_CONN` to your
connection string (or use a Managed Identity-friendly variant; for the POC,
plain conn-string is the path of least resistance).

## Scenarios

| # | Name | Asserts |
|---|---|---|
| 1 | `ordering` | Single-lane writer produces strictly monotonic blob names; reader applies in name order. |
| 2 | `multi-lane` | K lanes × N _ids fan-out, every envelope lands, no `target_missing`. |
| 3 | `crash` | Replica A leases its folder, partially drains, "dies". Lease released, survivor B leases A's folder and drains the remainder. Zero data loss. |
| 4 | `optime` | _id pinned to A → A drains 25 → crashes mid-batch → B takes over and applies 50 newer ops → A's stale tail drained LAST → final state is B's, A's tail observed as `IdempotentReplay`. **This is the proof that the optime guard saves you from out-of-order cross-replica drain.** |
| 5 | `high-volume` | 200 000 envelopes through 16 lanes / 8 producers, measures end-to-end rate. |
| 6 | `lifecycle` | Reader deletes blobs after successful apply; folder retains only `_checkpoint` markers. |

## Project layout

```
Program.cs            entry point + CLI
Model.cs              Envelope, codec, BlobName, LaneHasher, ClusterClock
BlobLogClient.cs      Container + checkpoint + listing helpers
LeaseManager.cs       Acquire/auto-renew/release blob lease on a folder
LaneWriter.cs         Single writer task per lane (channel → batch → block blob)
LaneReader.cs         Lex-ordered drain + checkpoint advance (+ optional delete-on-apply)
Replica.cs            Owns one replica's writer & reader pools
InMemorySecondary.cs  Secondary stand-in with __dwp_optime__ guard logic
Scenarios.cs          The six scenarios
```

## Not in scope

- BSON wire format (POC uses JSON for legibility)
- Real MongoDB bulk-write semantics (POC uses an in-memory dict + optime guard)
- DLQ / retry policies (POC asserts the happy path + the convergence path)
- Cross-account sharding (single account is fine for the throughput claim)
