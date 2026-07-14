$ErrorActionPreference = 'Stop'
$Rg          = '<resource-group>'
$Loc         = 'westus2'
$Image       = '<acr-name>.azurecr.io/dwp-blob-load:v1'
$AccountUri  = 'https://<storage-account>.blob.core.windows.net/'
$Container   = 'load-20m-2r'
$NPerReplica = 10000000
$UamiId      = '/subscriptions/<subscription-id>/resourcegroups/<resource-group>/providers/Microsoft.ManagedIdentity/userAssignedIdentities/<uami-name>'
$UamiClient  = '<uami-client-id>'

function New-SinkPod {
  param([string]$Name, [string]$Replica)
  Write-Host "Creating sink pod $Name (replica=$Replica n=$NPerReplica)"
  az container create `
    -g $Rg -n $Name -l $Loc `
    --image $Image `
    --acr-identity $UamiId `
    --assign-identity $UamiId `
    --cpu 4 --memory 16 `
    --os-type Linux --restart-policy Never `
    --environment-variables AZURE_CLIENT_ID=$UamiClient BLOBLOAD_ACCOUNT_URI=$AccountUri BLOBLOAD_N=$NPerReplica BLOBLOAD_MODE=sink `
    --command-line "dotnet dwp-blob-load.dll --container $Container --replica-id $Replica --lanes 8 --batch-size 200 --flush-interval-ms 25 --payload-size 64 --timeout-min 60" `
    --no-wait `
    -o none
}

New-SinkPod -Name 'dwp-blobload-sink-r0' -Replica 'R0'
New-SinkPod -Name 'dwp-blobload-sink-r1' -Replica 'R1'
Write-Host "Both sink pods submitted (no-wait). Use ./.scripts/poll.ps1 sink to check."
