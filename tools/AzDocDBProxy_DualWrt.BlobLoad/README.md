# dwp-blob-load

Standalone load generator for the blob-log mirror transport. Designed to run
inside an Azure container co-located with the target Storage account so the
in-region throughput is observed directly (no WAN RTT contamination).

## Modes

| `--mode` | Behaviour                                                                         |
| -------- | --------------------------------------------------------------------------------- |
| `sink`   | Push N envelopes to the lane folders for `--replica-id` and exit.                 |
| `drain`  | Lease + drain replica folders, apply N envelopes, exit (timeout-bounded).         |
| `both`   | Single-process sink+drain. Equivalent to the in-test latency measurement.         |

Split sink/drain across two pods (one `--mode sink`, one or more `--mode drain`)
to remove single-process contention; multiple drain pods each lease a different
`replica-id` folder and run in parallel.

## Auth

`BlobLogClient.Create` picks:
- `ManagedIdentityCredential(clientId)` when `AZURE_CLIENT_ID` is set
- `DefaultAzureCredential()` otherwise
- `ConnectionString` fallback only when `--account-uri` / `BLOBLOAD_ACCOUNT_URI`
  are unset (a warning is logged)

In Azure, attach a user-assigned managed identity with `Storage Blob Data
Contributor` on the storage account scope.

## CLI

```
dwp-blob-load --mode sink|drain|both --n <count> --account-uri https://<acct>.blob.core.windows.net
              [--container <name>] [--replica-id <id>] [--lanes 8] [--batch-size 200]
              [--flush-interval-ms 25] [--janitor-interval-s 1] [--reader-poll-ms 25]
              [--lease-duration-s 30] [--delete-after-apply true|false] [--payload-size 64]
              [--timeout-min 30] [--connection-string <dev only>]
```

Env overrides (handy for AKS/ACI manifests): `BLOBLOAD_ACCOUNT_URI`,
`BLOBLOAD_CONNECTION_STRING`, `BLOBLOAD_N`, `BLOBLOAD_MODE`.

## Local smoke (Azurite)

```powershell
# requires Azurite running on 127.0.0.1:10000
dotnet run --project tools/AzDocDBProxy_DualWrt.BlobLoad -c Release -- `
  --mode both --n 100000 `
  --connection-string "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;" `
  --container "blobload-smoke-$([guid]::NewGuid().ToString('n').Substring(0,8))"
```

## In-region deploy (Azure Container Instances — one-shot, simplest path)

Pick a region that is close to where you intend to run the proxy in production.
All four resources (Storage, ACR, UAMI, ACI) must be in the **same region**.

```powershell
$Loc           = 'westus2'
$Rg            = '<resource-group>'
$Storage       = 'dwpblobload' + (Get-Random -Maximum 9999)
$Acr           = 'dwpblobload' + (Get-Random -Maximum 9999)
$Uami          = '<uami-name>'
$N             = 20000000          # 20 M envelopes
$Container     = "load-$N"

az group create -n $Rg -l $Loc | Out-Null

az storage account create -g $Rg -n $Storage -l $Loc `
  --sku Standard_LRS --kind StorageV2 --allow-blob-public-access false | Out-Null
$accountUri = "https://$Storage.blob.core.windows.net/"

az acr create -g $Rg -n $Acr -l $Loc --sku Basic --admin-enabled false | Out-Null

az identity create -g $Rg -n $Uami -l $Loc | Out-Null
$uamiId     = az identity show -g $Rg -n $Uami --query id -o tsv
$uamiClient = az identity show -g $Rg -n $Uami --query clientId -o tsv
$uamiPrinc  = az identity show -g $Rg -n $Uami --query principalId -o tsv

$storageId = az storage account show -g $Rg -n $Storage --query id -o tsv
az role assignment create `
  --assignee-object-id $uamiPrinc --assignee-principal-type ServicePrincipal `
  --role 'Storage Blob Data Contributor' --scope $storageId | Out-Null

# Build the image directly in ACR from the repo root.
az acr build --registry $Acr --image dwp-blob-load:latest `
  --file tools/AzDocDBProxy_DualWrt.BlobLoad/Dockerfile .

# Grant the UAMI AcrPull on the registry so ACI can pull as that identity.
$acrId = az acr show -g $Rg -n $Acr --query id -o tsv
az role assignment create `
  --assignee-object-id $uamiPrinc --assignee-principal-type ServicePrincipal `
  --role AcrPull --scope $acrId | Out-Null

# 1 pod, mode=both, 20 M envelopes. CPU/Mem sized for the workload.
$loginServer = az acr show -g $Rg -n $Acr --query loginServer -o tsv
az container create -g $Rg -n dwp-blobload-both -l $Loc `
  --image "$loginServer/dwp-blob-load:latest" `
  --acr-identity $uamiId `
  --assign-identity $uamiId `
  --cpu 4 --memory 8 `
  --os-type Linux --restart-policy Never `
  --environment-variables `
      AZURE_CLIENT_ID=$uamiClient `
      BLOBLOAD_ACCOUNT_URI=$accountUri `
      BLOBLOAD_N=$N `
      BLOBLOAD_MODE=both `
  --command-line "dotnet dwp-blob-load.dll --container $Container --lanes 8 --batch-size 200 --flush-interval-ms 25 --janitor-interval-s 1 --reader-poll-ms 25 --payload-size 64 --timeout-min 60"

# Tail logs (the tool emits a 'RESULT both n=... total_ms=...' line on success).
az container logs -g $Rg -n dwp-blobload-both --follow
```

### Split sink/drain across pods (more representative)

To remove single-process scheduling contention, run the sink and drain in
separate containers. Two replicas in the sink lets you exercise the per-replica
folder lease path.

```powershell
# Sink replica A
az container create -g $Rg -n dwp-blobload-sink-a -l $Loc `
  --image "$loginServer/dwp-blob-load:latest" `
  --acr-identity $uamiId --assign-identity $uamiId `
  --cpu 2 --memory 4 --os-type Linux --restart-policy Never `
  --environment-variables `
      AZURE_CLIENT_ID=$uamiClient `
      BLOBLOAD_ACCOUNT_URI=$accountUri `
      BLOBLOAD_N=$N BLOBLOAD_MODE=sink `
  --command-line "dotnet dwp-blob-load.dll --container $Container --replica-id RA --lanes 8 --batch-size 200"

# Drain replica A
az container create -g $Rg -n dwp-blobload-drain-a -l $Loc `
  --image "$loginServer/dwp-blob-load:latest" `
  --acr-identity $uamiId --assign-identity $uamiId `
  --cpu 4 --memory 8 --os-type Linux --restart-policy Never `
  --environment-variables `
      AZURE_CLIENT_ID=$uamiClient `
      BLOBLOAD_ACCOUNT_URI=$accountUri `
      BLOBLOAD_N=$N BLOBLOAD_MODE=drain `
  --command-line "dotnet dwp-blob-load.dll --container $Container --lanes 8 --reader-poll-ms 25 --janitor-interval-s 1 --timeout-min 60"
```

## Cleanup

```powershell
az group delete -n $Rg --yes --no-wait
```

## Output format

Each run prints periodic progress lines and ends with one of:

```
RESULT sink  n=20000000 enqueue_ms=<ms> flush_ms=<ms> rate_env_s=<rate>
RESULT drain n=20000000 total_ms=<ms>            rate_env_s=<rate>
RESULT both  n=20000000 enqueue_ms=<ms> total_ms=<ms> drain_tail_ms=<ms> enq_rate_env_s=<r1> e2e_rate_env_s=<r2>
```

Use `az container logs ... | Select-String RESULT` to extract the headline.
