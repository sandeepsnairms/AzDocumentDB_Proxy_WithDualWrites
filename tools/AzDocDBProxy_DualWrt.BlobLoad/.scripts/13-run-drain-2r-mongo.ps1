$ErrorActionPreference = 'Stop'

# Why YAML and not CLI flags:
#   The DocumentDB Mongo connection string contains '&' separators (e.g. ...?tls=true&authMechanism=...).
#   `az` on Windows is `az.cmd`, which is invoked via cmd.exe and re-parses '&' as command separators
#   BEFORE the python CLI sees them. That truncates --secure-environment-variables and drops
#   --command-line entirely (resulting in pods with command=null running the default entrypoint).
#   Passing the whole spec via `az container create --file <yaml>` sidesteps all of that.

if (-not $env:MONGOLOAD_CONN_STRING) {
  throw "Set `$env:MONGOLOAD_CONN_STRING (DocumentDB Mongo URI) in this pwsh session before invoking. Do NOT commit it."
}

$state = Get-Content (Join-Path $env:TEMP 'dwp-blobload-state.json') -Raw | ConvertFrom-Json
$Rg           = $state.Rg
$Loc          = $state.Loc
$Image        = "$($state.LoginServer)/dwp-blob-load:v6"
$AccountUri   = $state.AccountUri
$Container    = 'load-20m-2r-v5'
$NPerReplica  = 10000000
$ReplicaCount = 2
$UamiId       = $state.UamiId
$UamiClient   = $state.UamiClient
$LoginServer  = $state.LoginServer

function New-DrainPodYaml {
  param(
    [string]$Name,
    [int]$ReplicaIndex
  )
  # NOTE: --ensure-empty-target intentionally NOT passed here. Drop the target collection
  # out-of-band first (via 10a-drop-target-mongo.ps1) so neither replica races a drop
  # against the other replica's first inserts.
  $cmd = "dotnet dwp-blob-load.dll --container $Container --lanes 8 --reader-poll-ms 25 --janitor-interval-s 1 --max-leases-per-drainer 1 --target-db lat --target-coll items --apply-timeout-ms 60000 --max-bulk-batch 1000 --replica-index $ReplicaIndex --replica-count $ReplicaCount --timeout-min 90"
  $argv = $cmd -split ' '
  $argvYaml = ($argv | ForEach-Object { "        - `"$_`"" }) -join "`n"

  $connEsc = $env:MONGOLOAD_CONN_STRING -replace "'", "''"

  $yaml = @"
apiVersion: '2021-10-01'
location: $Loc
name: $Name
type: Microsoft.ContainerInstance/containerGroups
identity:
  type: UserAssigned
  userAssignedIdentities:
    $($UamiId): {}
properties:
  imageRegistryCredentials:
    - server: $LoginServer
      identity: $UamiId
  osType: Linux
  restartPolicy: Never
  containers:
    - name: $Name
      properties:
        image: $Image
        command:
$argvYaml
        resources:
          requests:
            cpu: 8.0
            memoryInGB: 24.0
        environmentVariables:
          - name: AZURE_CLIENT_ID
            value: '$UamiClient'
          - name: BLOBLOAD_ACCOUNT_URI
            value: '$AccountUri'
          - name: BLOBLOAD_N
            value: '$NPerReplica'
          - name: BLOBLOAD_MODE
            value: 'drain'
          - name: BLOBLOAD_APPLY_MODE
            value: 'mongo'
          - name: MONGOLOAD_CONN_STRING
            secureValue: '$connEsc'
"@

  $yamlPath = Join-Path $env:TEMP "$Name.yaml"
  Set-Content -Path $yamlPath -Value $yaml -Encoding utf8
  Write-Host "Creating drain pod $Name (8 vCPU / 24 GB, idx=$ReplicaIndex/$ReplicaCount) from $yamlPath"
  az container create -g $Rg --file $yamlPath --no-wait -o none
}

New-DrainPodYaml -Name 'dwp-blobload-drain-r0' -ReplicaIndex 0
New-DrainPodYaml -Name 'dwp-blobload-drain-r1' -ReplicaIndex 1
Write-Host "Both drain pods submitted (container=$Container apply-mode=mongo 8vCPU/24GB)."
