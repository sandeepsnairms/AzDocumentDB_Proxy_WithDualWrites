# Local end-to-end test stack

Boots the full dual-write proxy topology on your workstation so you can point a real
MongoDB driver at `localhost:27017` and watch writes fan out to a **secondary** MongoDB via
the blob-log transport. Same behavioral contract as the Azure deployment — MongoDB, Blob,
Worker — just with local emulators.

```
┌──────────────┐  MongoDB wire  ┌────────┐   ── forward ─►  primary-mongo   :27018
│ mongosh /    │──────────────► │ PROXY  │
│ driver code  │  :27017        │        │   ── mirror ──►  Azurite blob-log
└──────────────┘                └────────┘                         │
                                                                    ▼
                                                                 ┌────────┐   ── apply ──►  secondary-mongo :27019
                                                                 │ WORKER │
                                                                 └────────┘
```

## What runs where

| Component        | Host             | Port  | Started by                    |
| ---------------- | ---------------- | ----- | ----------------------------- |
| Proxy            | dotnet process   | 27017 | `run.ps1` foreground          |
| Worker           | dotnet process   | —     | `run.ps1` background          |
| primary-mongo    | Docker           | 27018 | docker compose                |
| secondary-mongo  | Docker           | 27019 | docker compose                |
| Azurite (blob)   | Docker           | 10000 | docker compose                |

The proxy and worker run **on the host** (not in the compose file) so you can attach
a debugger and hot-reload without container rebuilds. All config is passed via env
vars from `run.ps1` — no `appsettings.Local.json` written (would be gitignored anyway).

## Prerequisites

- Docker Desktop / dockerd 20+ (`docker version` must succeed).
- .NET 10 SDK.
- PowerShell 7 (`pwsh`) for the runner and smoke scripts.
- ~2 GB free RAM (2× MongoDB + Azurite + proxy + worker).

## Quick start

```pwsh
cd test/local
pwsh ./run.ps1                        # first run: compose up + build + launch worker+proxy
# in another shell:
cd test/local
pwsh ./smoke.ps1                      # writes through proxy, waits for secondary to converge
```

Expected smoke output ends with:

```
PROXY + WORKER + AZURITE pipeline is working end-to-end.
```

Ctrl+C the proxy shell to stop; then:

```pwsh
pwsh ./run.ps1 -Down                  # docker compose down + kill worker
```

## Useful commands while running

```pwsh
# Tail the worker log (worker runs in the background, logs → $env:TEMP\dwp-worker.log)
Get-Content $env:TEMP\dwp-worker.log -Wait -Tail 20

# Direct client to primary (bypass the proxy)
docker run --rm --add-host=host.docker.internal:host-gateway mongo:7 `
  mongosh mongodb://host.docker.internal:27018/?directConnection=true

# Direct client to secondary
docker run --rm --add-host=host.docker.internal:host-gateway mongo:7 `
  mongosh mongodb://host.docker.internal:27019/?directConnection=true

# Peek at blob-log envelopes (raw Azure CLI)
$env:AZURE_STORAGE_CONNECTION_STRING = 'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;'
az storage blob list -c dwp-mirror-log-local --num-results 20 -o table
```

## Iteration modes

| Scenario                             | Command                              |
| ------------------------------------ | ------------------------------------ |
| Code change in proxy or worker       | Ctrl+C, `pwsh ./run.ps1 -SkipCompose` |
| Force a full build first             | `pwsh ./run.ps1 -Rebuild`             |
| Verbose logs (Debug level)           | `pwsh ./run.ps1 -VerboseLogs`         |
| Reset mongo/blob state completely    | `pwsh ./run.ps1 -Down; pwsh ./run.ps1` |

## Simulating real-world traffic

Once `run.ps1` is happy, point any MongoDB driver at `mongodb://127.0.0.1:27017/?directConnection=true`.
Client identifies itself as a normal `mongod`; the proxy speaks the full OP_MSG /
OP_COMPRESSED wire protocol and forwards to the primary.

Load-gen example with the MongoDB `mongoc` driver test suite, YCSB, or a quick pymongo
loop:

```python
from pymongo import MongoClient
import time, itertools
c = MongoClient("mongodb://127.0.0.1:27017/?directConnection=true")
col = c.load.docs
for i in itertools.count():
    col.insert_one({"_id": f"k-{i}", "ts": time.time(), "payload": "x" * 512})
    if i % 1000 == 0:
        print(i, col.estimated_document_count())
```

Watch the worker log to see blob-log frames being drained into the secondary at
whatever rate the primary + Azurite can sustain.

## Going to Azure

The env-var map inside `run.ps1` is the exact contract the production AKS
manifest satisfies (see [deploy/AKS/k8s/dwp.yaml.tmpl](../../deploy/AKS/k8s/dwp.yaml.tmpl)). To move to Azure:

| Local (env var)                                   | Azure production                                                        |
| ------------------------------------------------- | ----------------------------------------------------------------------- |
| `Backends__PrimaryWrite__ForwardEndpoint`         | Same, pointing at your primary Azure DocumentDB cluster                 |
| `BlobMirror__ConnectionString` (Azurite)          | `BlobMirror__AccountUri` + user-assigned managed identity (RBAC: `Storage Blob Data Contributor`) |
| `Mongo__Uri` (secondary)                          | `Mongo__Uri` = secondary DocumentDB connection string, injected from a k8s Secret |

The proxy and worker source code is identical — only the config source (env vars →
Key Vault refs) and the auth mechanism (dev key → managed identity) change.

## MongoDB 3.2, 3.4, and 3.6 primaries to a 5.0 target on Podman

The integration matrix starts a primary at each version, a MongoDB 5.0 target,
Azurite, and the real in-process proxy and worker hosts. It exercises OP_QUERY
commands on all three primaries and OP_MSG on 3.6. It checks version negotiation,
backend probes, cursor reads, insert/update/replace/delete convergence, partial
unordered bulk failures, `w:0` rejection, and error response framing (excluding
the target's reserved `__dwp__` metadata from parity comparisons). Wrapped
`$query` update commands are included. No authentication or TLS is configured.
Separate 3.2/3.4 cases also verify reads and writes with mirroring disabled.
The optional `w:"secondary"` check expects the existing explicit timeout with the
Blob sink, not successful synchronous mirror durability; normal writes use `w:1`.

On Windows with a working Podman Docker-compatible API, run from the repository root:

```powershell
$env:DOCKER_HOST = 'npipe://./pipe/podman-machine-default'
$env:TESTCONTAINERS_RYUK_DISABLED = 'true'
dotnet test test\AzDocDBProxy_DualWrt.IntegrationTests\AzDocDBProxy_DualWrt.IntegrationTests.csproj `
  --filter 'FullyQualifiedName~MongoLegacyTo50DualWriteTests'
```

Use your machine's actual pipe name (`podman machine inspect`). On other platforms,
set `DOCKER_HOST` to the appropriate Podman socket. The fixture disposes its containers;
if the test process is interrupted with Ryuk disabled, remove only its containers.

### Externally provisioned containers

If Podman's API cannot start containers on your machine, provision five **disposable**
instances yourself, then set **all five** variables below. The test does not create or
delete external containers. It creates a unique database and blob container per run.

```powershell
$env:DWP_TEST_MONGO36_URI = 'mongodb://127.0.0.1:27018/?directConnection=true'
$env:DWP_TEST_MONGO32_URI = 'mongodb://127.0.0.1:27020/?directConnection=true'
$env:DWP_TEST_MONGO34_URI = 'mongodb://127.0.0.1:27021/?directConnection=true'
$env:DWP_TEST_MONGO50_URI = 'mongodb://127.0.0.1:27019/?directConnection=true'
$env:DWP_TEST_BLOB_CONNECTION_STRING = 'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;'
dotnet test test\AzDocDBProxy_DualWrt.IntegrationTests\AzDocDBProxy_DualWrt.IntegrationTests.csproj `
  --filter 'FullyQualifiedName~MongoLegacyTo50DualWriteTests'
```

Use `mongo:3.2`, `mongo:3.4`, `mongo:3.6`, `mongo:5.0`, and
`mcr.microsoft.com/azure-storage/azurite`.
Start Azurite with `azurite-blob --blobHost 0.0.0.0 --skipApiVersionCheck`.
Remove the variables afterward to return to automatic provisioning.

Environment-specific considerations:

- On a Podman/WSL machine with unavailable cgroup controllers, native `podman run`
  with `--cgroups=disabled` can be used for these test containers without changing
  shared machine configuration.
- The legacy MongoDB images are amd64. On ARM64, provide working amd64 emulation.
  With an existing `/usr/bin/qemu-x86_64-static` on the Podman Linux host, the primary
  can be launched with a read-only mount of that binary, entrypoint
  `/qemu-x86_64-static`, and arguments `/usr/bin/mongod --bind_ip 0.0.0.0`.
  This bind syntax also works on 3.2 and 3.4.
- If Windows cannot reach the published WSL loopback ports, forward only the five
  test ports over SSH to the Podman machine before running the test.
- Application drivers still need support for their primary version and must use
  command-style OP_QUERY or OP_MSG as appropriate. Raw legacy collection queries
  and legacy CRUD opcodes remain unsupported. The test uses explicit wire commands
  because the worker's current .NET driver cannot connect to these older primaries;
  that driver is used against the 5.0 target only.

## Troubleshooting

- **Proxy exits with `address already in use`**: something on your box holds 27017.
  Change `Listener__Port` in `run.ps1` (both proxy env and downstream mongosh URIs).
- **`Wait-Healthy` times out for azurite**: Azurite's healthcheck uses `node` inside
  its own image; if you pinned an older tag without node, drop the healthcheck or
  switch to `mcr.microsoft.com/azure-storage/azurite:latest`.
- **Secondary never converges in smoke test**: check the worker log for auth errors
  (unlikely locally — both Mongos are auth-less), then check the blob log has frames:
  `az storage blob list -c dwp-mirror-log-local -o table`. If the container is empty
  the proxy isn't teeing; if it has frames but they're piling up, the worker's drain
  service isn't running (check for `BlobMirrorDrainService` startup lines).
