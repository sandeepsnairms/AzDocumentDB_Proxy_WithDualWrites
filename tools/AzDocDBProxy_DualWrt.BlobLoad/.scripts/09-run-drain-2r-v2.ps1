$ErrorActionPreference = 'Stop'
$Rg          = '<resource-group>'
$Loc         = 'westus2'
$Image       = '<acr-name>.azurecr.io/dwp-blob-load:v2'
$AccountUri  = 'https://<storage-account>.blob.core.windows.net/'
$Container   = 'load-20m-2r-v2'
$NPerReplica = 10000000
$UamiId      = '/subscriptions/<subscription-id>/resourcegroups/<resource-group>/providers/Microsoft.ManagedIdentity/userAssignedIdentities/<uami-name>'
$UamiClient  = '<uami-client-id>'

function New-DrainPod {
  param([string]$Name)
  Write-Host "Creating drain pod $Name (n=$NPerReplica, max-leases=1)"
  az container create `
    -g $Rg -n $Name -l $Loc `
    --image $Image `
    --acr-identity $UamiId `
    --assign-identity $UamiId `
    --cpu 4 --memory 8 `
    --os-type Linux --restart-policy Never `
    --environment-variables AZURE_CLIENT_ID=$UamiClient BLOBLOAD_ACCOUNT_URI=$AccountUri BLOBLOAD_N=$NPerReplica BLOBLOAD_MODE=drain `
    --command-line "dotnet dwp-blob-load.dll --container $Container --lanes 8 --reader-poll-ms 25 --janitor-interval-s 1 --max-leases-per-drainer 1 --timeout-min 60" `
    --no-wait `
    -o none
}

New-DrainPod -Name 'dwp-blobload-drain-r0'
New-DrainPod -Name 'dwp-blobload-drain-r1'
Write-Host "Both drain pods submitted."
