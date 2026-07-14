$ErrorActionPreference = 'Stop'

# One-shot synchronous helper: launches a tiny ACI pod that runs
# `dwp-blob-load --mode drop-target --apply-mode mongo ...` and waits for it
# to terminate. Removes the race between two drainers calling DropCollection.
# Must be run BEFORE 13-run-drain-2r-mongo.ps1.

if (-not $env:MONGOLOAD_CONN_STRING) {
  throw "Set `$env:MONGOLOAD_CONN_STRING (DocumentDB Mongo URI) in this pwsh session before invoking. Do NOT commit it."
}

$state = Get-Content (Join-Path $env:TEMP 'dwp-blobload-state.json') -Raw | ConvertFrom-Json
$Rg          = $state.Rg
$Loc         = $state.Loc
$Image       = "$($state.LoginServer)/dwp-blob-load:v6"
$UamiId      = $state.UamiId
$UamiClient  = $state.UamiClient
$LoginServer = $state.LoginServer
$Name        = 'dwp-blobload-drop'

$cmd  = 'dotnet dwp-blob-load.dll --mode drop-target --apply-mode mongo --target-db lat --target-coll items'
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
            cpu: 1.0
            memoryInGB: 1.0
        environmentVariables:
          - name: AZURE_CLIENT_ID
            value: '$UamiClient'
          - name: MONGOLOAD_CONN_STRING
            secureValue: '$connEsc'
"@

$yamlPath = Join-Path $env:TEMP "$Name.yaml"
Set-Content -Path $yamlPath -Value $yaml -Encoding utf8

# Make sure no stale pod from a previous run is sitting around.
az container delete -g $Rg -n $Name --yes -o none 2>$null | Out-Null

Write-Host "Creating drop-target pod $Name (synchronous wait)..."
az container create -g $Rg --file $yamlPath -o none

# Poll until it terminates so the caller can chain the drain script right after.
for ($i = 0; $i -lt 60; $i++) {
  $state = az container show -g $Rg -n $Name --query 'containers[0].instanceView.currentState.state' -o tsv 2>$null
  if ($state -eq 'Terminated') { break }
  Start-Sleep -Seconds 2
}
$exit = az container show -g $Rg -n $Name --query 'containers[0].instanceView.currentState.exitCode' -o tsv
Write-Host "drop-target pod state=$state exit=$exit"
Write-Host '--- drop-target logs ---'
az container logs -g $Rg -n $Name
az container delete -g $Rg -n $Name --yes -o none | Out-Null

if ($exit -ne '0') {
  throw "drop-target pod exited non-zero ($exit). Aborting before drain."
}
Write-Host "drop-target OK. Safe to run 13-run-drain-2r-mongo.ps1 now."
