$ErrorActionPreference = 'Stop'
# Reads $env:TEMP\dwp-blobload-state.json so it works against whatever ACR/storage 01-provision.ps1 created.
$state = Get-Content (Join-Path $env:TEMP 'dwp-blobload-state.json') -Raw | ConvertFrom-Json
$Rg          = $state.Rg
$Loc         = $state.Loc
$Image       = "$($state.LoginServer)/dwp-blob-load:v6"
$AccountUri  = $state.AccountUri
$Container   = 'load-20m-2r-v5'
$NPerReplica = 10000000
$ReplicaCount = 2
$UamiId      = $state.UamiId
$UamiClient  = $state.UamiClient

function New-SinkPod {
  param([string]$Name, [string]$Replica, [int]$ReplicaIndex)
  Write-Host "Creating sink pod $Name (replica=$Replica idx=$ReplicaIndex/$ReplicaCount n=$NPerReplica image=$Image)"
  az container create `
    -g $Rg -n $Name -l $Loc `
    --image $Image `
    --acr-identity $UamiId `
    --assign-identity $UamiId `
    --cpu 4 --memory 16 `
    --os-type Linux --restart-policy Never `
    --environment-variables AZURE_CLIENT_ID=$UamiClient BLOBLOAD_ACCOUNT_URI=$AccountUri BLOBLOAD_N=$NPerReplica BLOBLOAD_MODE=sink `
    --command-line "dotnet dwp-blob-load.dll --container $Container --replica-id $Replica --replica-index $ReplicaIndex --replica-count $ReplicaCount --lanes 8 --batch-size 200 --flush-interval-ms 25 --payload-size 64 --target-db lat --target-coll items --timeout-min 60" `
    --no-wait `
    -o none
}

New-SinkPod -Name 'dwp-blobload-sink-r0' -Replica 'R0' -ReplicaIndex 0
New-SinkPod -Name 'dwp-blobload-sink-r1' -Replica 'R1' -ReplicaIndex 1
Write-Host "Both sink pods submitted (container=$Container, _id partitioned across $ReplicaCount replicas)."
