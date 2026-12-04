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

## MongoDB 2.6 and newer primaries to a 5.0 target on Podman

The integration matrix starts a primary at each version, a MongoDB 5.0 target,
Azurite, and the real in-process proxy and worker hosts. It exercises OP_QUERY
write commands on 2.6/3.0/3.2/3.4/3.6 and OP_MSG on 3.6/5.0/7.x/8.0.
Legacy collection queries, OP_GET_MORE, and no-reply OP_KILL_CURSORS are tested
through 5.0; newer versions use command reads. It checks version negotiation,
backend probes, cursor reads, insert/update/replace/delete convergence, partial
unordered bulk failures, `w:0` rejection, and error response framing (excluding
the target's reserved `__dwp__` metadata from parity comparisons). Wrapped
`$query` update commands are included. The original cases disable authentication;
the additional authenticated cases enable authorization on both MongoDB servers.
TLS is not configured in either group.
Separate 2.6/3.0/3.2/3.4 cases also verify reads and writes with mirroring disabled.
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

If Podman's API cannot start containers on your machine, provision ten **disposable**
instances yourself, then set **all ten** variables below. The test does not create or
delete external containers. It creates a unique database and blob container per run.

```powershell
$env:DWP_TEST_MONGO36_URI = 'mongodb://127.0.0.1:27018/?directConnection=true'
$env:DWP_TEST_MONGO32_URI = 'mongodb://127.0.0.1:27020/?directConnection=true'
$env:DWP_TEST_MONGO34_URI = 'mongodb://127.0.0.1:27021/?directConnection=true'
$env:DWP_TEST_MONGO26_URI = 'mongodb://127.0.0.1:27022/?directConnection=true'
$env:DWP_TEST_MONGO30_URI = 'mongodb://127.0.0.1:27023/?directConnection=true'
$env:DWP_TEST_MONGO50_PRIMARY_URI = 'mongodb://127.0.0.1:27024/?directConnection=true'
$env:DWP_TEST_MONGO7_URI = 'mongodb://127.0.0.1:27025/?directConnection=true'
$env:DWP_TEST_MONGO80_URI = 'mongodb://127.0.0.1:27026/?directConnection=true'
$env:DWP_TEST_MONGO50_URI = 'mongodb://127.0.0.1:27019/?directConnection=true'
$env:DWP_TEST_BLOB_CONNECTION_STRING = 'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;'
dotnet test test\AzDocDBProxy_DualWrt.IntegrationTests\AzDocDBProxy_DualWrt.IntegrationTests.csproj `
  --filter 'FullyQualifiedName~MongoLegacyTo50DualWriteTests&FullyQualifiedName!~Authenticated_primary'
```

Use `mongo:2.6`, `mongo:3.0`, `mongo:3.2`, `mongo:3.4`, `mongo:3.6`,
two separate `mongo:5.0` instances, `mongo:7`, `mongo:8.0`, and
`mcr.microsoft.com/azure-storage/azurite`. The 5.0 primary and target must be
separate servers: `DWP_TEST_MONGO50_PRIMARY_URI` selects the primary, whereas
`DWP_TEST_MONGO50_URI` always selects the mirror target.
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
- Stock 2.6/3.0 images may crash under ARM64 QEMU because of their old userland.
  Local validation used the MongoDB 2.6.12 generic Linux binary and the MongoDB
  3.0.15 binary from the stock image in Debian Bookworm userland, with their
  required historical OpenSSL libraries confined to the disposable containers.
  These servers used `--smallfiles --nojournal` for test-only MMAPv1 storage.
  On native amd64 hosts the stock images can be used directly.
- If Windows cannot reach the published WSL loopback ports, forward only the ten
  test ports over SSH to the Podman machine before running the test.
- Application drivers still need support for their primary version and must use
  acknowledged command-style OP_QUERY writes or OP_MSG as appropriate. Legacy
  collection queries and cursor opcodes are supported for old servers; raw legacy
  write opcodes remain unsupported. The test uses explicit wire requests
  because the worker's current .NET driver cannot connect to these older primaries;
  that driver is used against the 5.0 target only.

### Authenticated dual-write matrix

The `Authenticated_primary_and_worker_mirror_CRUD_to_Mongo50` theory adds nine
cases to the thirteen original cases. It repeats the same CRUD, partial-failure,
cursor, and mirror-convergence checks with authorization enabled. It additionally
requires unauthenticated writes to fail with code 13 and incorrect passwords to
fail with code 18 on both primary and target. SCRAM server signatures are checked.

Primary mechanisms are MONGODB-CR for 2.6, SCRAM-SHA-1 for 3.0 through 3.6, and
SCRAM-SHA-256 for 5.0/7.x/8.0. The worker independently uses SCRAM-SHA-256 against
the 5.0 mirror in every authenticated case. Tests use generated ASCII passwords
and administrative test roles, not production least-privilege policies.

With a working container API and no external endpoint variables, the fixture
starts `--auth` containers and creates random test users through each container's
localhost exception using `mongo` or `mongosh`. Then run:

```powershell
dotnet test test\AzDocDBProxy_DualWrt.IntegrationTests\AzDocDBProxy_DualWrt.IntegrationTests.csproj `
  --filter 'FullyQualifiedName~MongoLegacyTo50DualWriteTests.Authenticated'
```

For externally provisioned disposable containers, enable authorization and create
users first. Set the same `DWP_TEST_BLOB_CONNECTION_STRING` as above, plus these
authenticated endpoint variables:

- `DWP_TEST_AUTH_MONGO26_URI`
- `DWP_TEST_AUTH_MONGO30_URI`
- `DWP_TEST_AUTH_MONGO32_URI`
- `DWP_TEST_AUTH_MONGO34_URI`
- `DWP_TEST_AUTH_MONGO36_URI`
- `DWP_TEST_AUTH_MONGO50_PRIMARY_URI`
- `DWP_TEST_AUTH_MONGO7_URI`
- `DWP_TEST_AUTH_MONGO80_URI`
- `DWP_TEST_AUTH_MONGO50_URI` (separate mirror target)

Each URI must include a test username, URL-encoded password, `authSource=admin`,
and `directConnection=true`. The fixture does not create external users or
change server authorization settings. Never use production endpoints or commit
credentials. Remove endpoint variables after the run. Both groups can be run
together by configuring both endpoint sets and using the unfiltered class name.

Local ARM64 Podman validation used container-local raw-wire user creation because
the stock legacy shells have emulation limitations; authorization remained enabled
throughout testing. All nine authenticated cases passed. This group does **not**
validate TLS, certificate authentication, non-ASCII credential preparation, or
unlisted mechanisms. Separate TLS coverage follows.

### Authenticated TLS matrix

TLS tests are opt-in and require externally provisioned disposable servers with
authorization enabled, TLS required, users already created, and valid server
certificates. Their CA must be trusted by the process running the production
proxy and worker. Do not disable certificate validation.

Configure `DWP_TEST_BLOB_CONNECTION_STRING` and credential-bearing URIs with
`tls=true&authSource=admin&directConnection=true`:

- `DWP_TEST_TLS_MONGO36_URI`
- `DWP_TEST_TLS_MONGO50_PRIMARY_URI`
- `DWP_TEST_TLS_MONGO7_URI`
- `DWP_TEST_TLS_MONGO80_URI`
- `DWP_TEST_TLS_MONGO50_URI` (separate mirror target)

Set `DWP_TEST_TLS_ENABLED=true` and run the five default-policy cases:

```powershell
dotnet test test\AzDocDBProxy_DualWrt.IntegrationTests\AzDocDBProxy_DualWrt.IntegrationTests.csproj `
  --filter 'FullyQualifiedName~MongoLegacyTo50DualWriteTests.Tls_'
```

These passed for 3.6 (OP_QUERY and OP_MSG), 5.0, 7.x and 8.0 primaries. The worker
authenticates with SCRAM-SHA-256 over TLS to MongoDB 5.0 in every case. The tests
verify that insecure TLS is disabled and a certificate hostname mismatch fails.
They check negotiated direct backend connections for TLS 1.2 or 1.3, and repeat
authenticated reads, cursors, CRUD, partial-failure, and convergence checks.

The stock 3.0/3.2/3.4 servers failed with the default .NET Linux cipher policy
(`no shared cipher`). Three separate `Legacy_tls_authenticated_*` cases passed
with an explicit, isolated OpenSSL profile allowing RSA/AES-GCM key exchange.
This keeps certificate validation and TLS 1.2 minimum, but static RSA lacks
forward secrecy. Do not silently relax a production cipher policy.

To reproduce that conditional result, additionally configure
`DWP_TEST_TLS_MONGO30_URI`, `DWP_TEST_TLS_MONGO32_URI`, and
`DWP_TEST_TLS_MONGO34_URI`. In an isolated Linux test container only, supply:

```ini
openssl_conf = default_conf
[default_conf]
ssl_conf = ssl_sect
[ssl_sect]
system_default = tls_defaults
[tls_defaults]
MinProtocol = TLSv1.2
CipherString = ECDHE+AESGCM:ECDHE+CHACHA20:DHE+AESGCM:AES256-GCM-SHA384:AES128-GCM-SHA256
```

Set `OPENSSL_CONF` to that file and explicitly opt in with
`DWP_TEST_TLS_LEGACY_CIPHERS_ENABLED=true`, then select
`FullyQualifiedName~MongoLegacyTo50DualWriteTests.Legacy_tls`.
Without the opt-in flags the corresponding TLS theories are skipped, not reported
as successful tests. Both flags and the profile are test-host settings; no
production cipher policy or certificate-validation bypass was added.

Local validation used the real proxy and worker in a disposable Linux ARM64 .NET
SDK container with a short-lived test CA trusted only inside that container.
MongoDB servers required TLS and authentication. Task-only bootstrap clients
created users over CA/hostname-validated TLS 1.2 using the localhost exception.
No host trust store or shared Podman configuration was modified.

The available 2.6.12 binary rejects `sslMode` because it lacks SSL support, so
2.6 TLS is not certified; an SSL-enabled build is required to test that version.
The native proxy listener is **plain TCP**: these tests cover the two outbound
database legs, not client-side TLS termination or mutual TLS. A separate TLS
terminator is required for encrypted client-to-proxy traffic.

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
