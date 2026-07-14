# Azure Container Instance - Load Generator Deployment (West US 3)
#
# Builds and pushes the load-gen image to ACR, then fans out N ACI container
# groups (one per replica) that bombard the Azure DocumentDB proxy and measure
# secondary replication lag.
#
# Secret handling: prompt for the connection strings inside this script with
#   * Read-Host -AsSecureString once (never taken via a script param, never
#     retyped per replica).
#   * Marshal SecureString -> plain via BSTR only long enough to serialize
#     into a per-replica temp ACI JSON manifest file.
#   * Invoke `az container create --file <tmp>` so cmd.exe (az.cmd shim)
#     never sees the '&' characters in a MongoDB URI.
#   * Zero out and delete each temp file, and scrub variables in finally.
#
# ACR pull auth uses a user-assigned managed identity (UAMI) with AcrPull.
#
# Typical uses
# ------------
# Single-replica smoke run (mixed workload, 5 min):
#   .\deploy-to-aci.ps1 -ResourceGroupName Sandy_DPW_WUS3
#
# Scale test: 4 replicas of the mixed workload:
#   .\deploy-to-aci.ps1 -ResourceGroupName Sandy_DPW_WUS3 -Workload mixed -Replicas 4
#
# One-off 20M-doc seed (dedicated large ACI, no workload after):
#   .\deploy-to-aci.ps1 -ResourceGroupName Sandy_DPW_WUS3 -Workload seed_only `
#       -SeedCount 20000000 -SeedThreads 32 -SeedSkipIfCountGe 20000000 `
#       -CpuCores 4 -MemoryGb 8 -DurationSec 10
#
# Transaction test after the seed is in place:
#   .\deploy-to-aci.ps1 -ResourceGroupName Sandy_DPW_WUS3 -Workload txn -Replicas 2 `
#       -SeedCount 0 -SeedSkipIfCountGe 1
#
# Bulk-insert with forced dup-key failures:
#   .\deploy-to-aci.ps1 -ResourceGroupName Sandy_DPW_WUS3 -Workload bulk_fail `
#       -Replicas 2 -BatchSize 200 -BulkFailureRatio 0.15
#
# Large-doc throughput (4 MiB docs):
#   .\deploy-to-aci.ps1 -ResourceGroupName Sandy_DPW_WUS3 -Workload large `
#       -Replicas 2 -LargeDocBytes 4194304 -Threads 8 -CpuCores 2 -MemoryGb 8
#
# Complex-query throughput:
#   .\deploy-to-aci.ps1 -ResourceGroupName Sandy_DPW_WUS3 -Workload query `
#       -Replicas 2 -QueryLimit 100 -SeedCount 0 -SeedSkipIfCountGe 1
#
# After the run:
#   az container logs    -g Sandy_DPW_WUS3 -n <ContainerName> --follow
#   az container delete  -g Sandy_DPW_WUS3 -n <ContainerName> --yes
#
# For the exec-summary report across all replicas:
#   .\collect-summary.ps1 -ResourceGroupName Sandy_DPW_WUS3

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$ResourceGroupName,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z0-9]+$')]
    [string]$Location = 'westus3',

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z0-9]{3,8}$')]
    [string]$NamePrefix = 'dwp',

    [Parameter(Mandatory = $false)]
    [ValidateSet('mixed','txn','bulk','bulk_fail','large','query','seed_only')]
    [string]$Workload = 'mixed',

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 50)]
    [int]$Replicas = 1,

    [Parameter(Mandatory = $false)]
    [string]$AcrName,

    [Parameter(Mandatory = $false)]
    [string]$UamiName = 'dwp-mi',

    [Parameter(Mandatory = $false)]
    [string]$ImageRepository = 'dwp-loadgen',

    [Parameter(Mandatory = $false)]
    [string]$ImageTag = (Get-Date -Format 'yyyyMMdd-HHmmss'),

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 512)]
    [int]$Threads = 16,

    [Parameter(Mandatory = $false)]
    [ValidateRange(10, 86400)]
    [int]$DurationSec = 300,

    # --- seed knobs ---
    [Parameter(Mandatory = $false)]
    [ValidateRange(0, 100000000)]
    [int]$SeedCount = 20000,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 128)]
    [int]$SeedThreads = 8,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0, 100000000)]
    [int]$SeedSkipIfCountGe = 0,

    # --- doc-size knobs ---
    [Parameter(Mandatory = $false)]
    [ValidateRange(64, 16777216)]
    [int]$DocSizeBytes = 512,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1024, 15000000)]
    [int]$LargeDocBytes = 4194304,

    # --- mixed-mode ratios ---
    [Parameter(Mandatory = $false)]
    [ValidateRange(0.0, 1.0)]
    [double]$InsertRatio = 0.25,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0.0, 1.0)]
    [double]$UpdateRatio = 0.25,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0.0, 1.0)]
    [double]$ReadRatio = 0.50,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0.0, 1.0)]
    [double]$DeleteRatio = 0.00,

    # --- bulk-mode knobs ---
    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 10000)]
    [int]$BatchSize = 100,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0.0, 1.0)]
    [double]$BulkFailureRatio = 0.10,

    # --- txn-mode knobs ---
    [Parameter(Mandatory = $false)]
    [ValidateRange(0.0, 1.0)]
    [double]$TxnAbortRatio = 0.20,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 100)]
    [int]$TxnOpsPerTxn = 4,

    # --- query-mode knobs ---
    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 10000)]
    [int]$QueryLimit = 50,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 100000)]
    [int]$QueryAggMatchLimit = 1000,

    # --- lag-probe knobs ---
    [Parameter(Mandatory = $false)]
    [ValidateRange(0.0, 100.0)]
    [double]$LagProbeHz = 1.0,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 300)]
    [int]$LagProbeTimeoutSec = 30,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0, 3600)]
    [int]$WarmupSec = 10,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0, 600)]
    [int]$RampConnectionsSec = 0,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 60)]
    [int]$LogEverySec = 5,

    [Parameter(Mandatory = $false)]
    [string]$DbName = 'loadgen',

    [Parameter(Mandatory = $false)]
    [string]$CollName = 'records',

    # --- ACI sizing ---
    [Parameter(Mandatory = $false)]
    [ValidateRange(0.5, 16.0)]
    [double]$CpuCores = 2.0,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0.5, 32.0)]
    [double]$MemoryGb = 4.0,

    [Parameter(Mandatory = $false)]
    [ValidateSet('Never','OnFailure','Always')]
    [string]$RestartPolicy = 'Never',

    [Parameter(Mandatory = $false)]
    [string]$OwnerTag = $env:USERNAME,

    [Parameter(Mandatory = $false)]
    [switch]$SkipBuild
)

$ErrorActionPreference = 'Stop'
$InformationPreference = 'Continue'

function ConvertFrom-SecureStringToPlain {
    param([Parameter(Mandatory = $true)][SecureString]$Secure)
    $isWindowsPlatform = ($env:OS -eq 'Windows_NT') -or ((Get-Variable IsWindows -ErrorAction SilentlyContinue) -and $IsWindows)
    if ($isWindowsPlatform) {
        return [Runtime.InteropServices.Marshal]::PtrToStringAuto(
            [Runtime.InteropServices.Marshal]::SecureStringToBSTR($Secure)
        )
    }
    $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($Secure)
    try {
        return [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr)
    } finally {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
    }
}

$scriptDir  = Split-Path -Parent $MyInvocation.MyCommand.Definition
$dockerfile = Join-Path $scriptDir 'Dockerfile'
$contextDir = $scriptDir

$runId          = Get-Date -Format 'yyyyMMdd-HHmmss'
$baseName       = "$NamePrefix-loadgen-$Workload-$runId"
$containerNames = @()
for ($r = 1; $r -le $Replicas; $r++) {
    $containerNames += ("{0}-r{1:D2}" -f $baseName, $r)
}

Write-Host ""
Write-Host "=== Load-Gen ACI Deployment ($Location) ===" -ForegroundColor Cyan
Write-Host "Resource Group : $ResourceGroupName" -ForegroundColor White
Write-Host "Location       : $Location"          -ForegroundColor White
Write-Host "Workload Mode  : $Workload"          -ForegroundColor White
Write-Host "Replicas       : $Replicas"          -ForegroundColor White
Write-Host "Run Id         : $runId"             -ForegroundColor White
Write-Host "Image Repo:Tag : ${ImageRepository}:${ImageTag}" -ForegroundColor White
Write-Host "Threads/repl   : $Threads"           -ForegroundColor White
Write-Host "Duration       : ${DurationSec}s (warmup ${WarmupSec}s)" -ForegroundColor White
Write-Host "Seed           : count=$SeedCount threads=$SeedThreads skip_if_ge=$SeedSkipIfCountGe" -ForegroundColor White
Write-Host "Doc Sizes      : mixed/bulk/txn=$DocSizeBytes B  large=$LargeDocBytes B" -ForegroundColor White
if ($Workload -eq 'mixed') {
    Write-Host "Op Mix         : insert=$InsertRatio update=$UpdateRatio read=$ReadRatio delete=$DeleteRatio" -ForegroundColor White
}
if ($Workload -eq 'bulk' -or $Workload -eq 'bulk_fail') {
    Write-Host "Bulk           : batch_size=$BatchSize failure_ratio=$BulkFailureRatio" -ForegroundColor White
}
if ($Workload -eq 'txn') {
    Write-Host "Txn            : ops_per_txn=$TxnOpsPerTxn abort_ratio=$TxnAbortRatio" -ForegroundColor White
}
if ($Workload -eq 'query') {
    Write-Host "Query          : find_limit=$QueryLimit agg_match_limit=$QueryAggMatchLimit" -ForegroundColor White
}
Write-Host "Lag Probe      : $LagProbeHz Hz (timeout ${LagProbeTimeoutSec}s)" -ForegroundColor White
Write-Host "CPU / Memory   : $CpuCores cores / ${MemoryGb} GiB per replica" -ForegroundColor White
Write-Host "Restart Policy : $RestartPolicy"     -ForegroundColor White

# --- Subscription context ---
$subId = az account show --query id -o tsv
if (-not $subId) { throw 'az CLI is not logged in.' }
Write-Host "Subscription   : $subId" -ForegroundColor White

# --- Discover / validate ACR ---
if (-not $AcrName) {
    Write-Host "`nDiscovering ACR in resource group '$ResourceGroupName'..." -ForegroundColor Cyan
    $AcrName = az acr list -g $ResourceGroupName --query "[0].name" -o tsv
    if (-not $AcrName) { throw "No ACR found in RG '$ResourceGroupName'. Pass -AcrName explicitly." }
}
$acrLoginServer = az acr show -n $AcrName -g $ResourceGroupName --query loginServer -o tsv
if (-not $acrLoginServer) { throw "ACR '$AcrName' not found in '$ResourceGroupName'." }
Write-Host "ACR            : $AcrName ($acrLoginServer)" -ForegroundColor White

# --- Discover / create UAMI, grant AcrPull ---
Write-Host "`nEnsuring UAMI '$UamiName' exists with AcrPull on '$AcrName'..." -ForegroundColor Cyan
$uamiJson = az identity show -g $ResourceGroupName -n $UamiName 2>$null
if (-not $uamiJson) {
    Write-Host "  Creating UAMI '$UamiName'..." -ForegroundColor Yellow
    $uamiJson = az identity create -g $ResourceGroupName -n $UamiName -l $Location
}
$uami = $uamiJson | ConvertFrom-Json
$uamiId      = $uami.id
$uamiPrincId = $uami.principalId
$acrId = az acr show -n $AcrName -g $ResourceGroupName --query id -o tsv
$existing = az role assignment list --assignee $uamiPrincId --scope $acrId --query "[?roleDefinitionName=='AcrPull'] | [0]" -o tsv
if (-not $existing) {
    Write-Host "  Granting AcrPull to UAMI on ACR..." -ForegroundColor Yellow
    az role assignment create --assignee-object-id $uamiPrincId `
        --assignee-principal-type ServicePrincipal --role AcrPull --scope $acrId -o none
} else {
    Write-Host "  AcrPull already granted." -ForegroundColor Green
}

# --- Build & push image (skipped with -SkipBuild) ---
if ($SkipBuild) {
    Write-Host "`nSkipping ACR build (-SkipBuild). Assuming image is present." -ForegroundColor Yellow
} else {
    Write-Host "`nBuilding and pushing image '${ImageRepository}:${ImageTag}' to ACR..." -ForegroundColor Cyan
    # Force UTF-8 for az's log streamer to avoid the Windows cp1252 crash in colorama
    # when the ACR build log contains characters outside cp1252.
    $prevPyIo   = $env:PYTHONIOENCODING
    $prevOutEnc = [Console]::OutputEncoding
    $env:PYTHONIOENCODING = 'utf-8'
    try {
        [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
        az acr build --registry $AcrName --resource-group $ResourceGroupName `
            --image "${ImageRepository}:${ImageTag}" --image "${ImageRepository}:latest" `
            --file $dockerfile $contextDir | Out-Host
        if ($LASTEXITCODE -ne 0) { throw "az acr build failed with exit code $LASTEXITCODE" }
    }
    finally {
        $env:PYTHONIOENCODING = $prevPyIo
        [Console]::OutputEncoding = $prevOutEnc
    }
}

$fullImage = "${acrLoginServer}/${ImageRepository}:${ImageTag}"

# --- Prompt for connection strings ONCE (all replicas share them) ---
# Dev/E2E convenience: if $env:DWP_PROXY_CONNSTR is already set (e.g. by
# run-full-sweep.ps1), reuse it and skip the prompt. Loud warning because
# per-user policy: production paths must use Managed Identity, and Mongo
# connection strings are only permitted as a dev fallback.
if ($env:DWP_PROXY_CONNSTR) {
    Write-Warning "Reusing PROXY connection string from `$env:DWP_PROXY_CONNSTR (dev/E2E fallback; not for production paths)."
    $proxyPlain = $env:DWP_PROXY_CONNSTR
    if ($env:DWP_SECONDARY_CONNSTR) {
        Write-Warning "Reusing SECONDARY connection string from `$env:DWP_SECONDARY_CONNSTR."
        $secPlain = $env:DWP_SECONDARY_CONNSTR
    } else {
        $secPlain = ''
    }
} else {
    Write-Host "`nPrompting for target connection strings (asked once, reused for all $Replicas replicas)..." -ForegroundColor Yellow
    $secureProxy = Read-Host -Prompt "PROXY connection string (mongodb://... to the AzDocDB proxy). Enter" -AsSecureString
    $secureSec   = Read-Host -Prompt "SECONDARY connection string (direct handle to the secondary; blank to disable lag probe). Enter" -AsSecureString

    $proxyPlain = ConvertFrom-SecureStringToPlain -Secure $secureProxy
    $secPlain   = ConvertFrom-SecureStringToPlain -Secure $secureSec
}

if ([string]::IsNullOrWhiteSpace($proxyPlain)) {
    Remove-Variable proxyPlain, secPlain, secureProxy, secureSec -ErrorAction Ignore
    throw 'PROXY connection string is required.'
}
$lagEnabled = -not [string]::IsNullOrWhiteSpace($secPlain)
Write-Host "Lag Probe      : $(if ($lagEnabled) { 'ENABLED (secondary connection provided)' } else { 'disabled (no secondary connection string)' })" -ForegroundColor White

# --- Build & submit per-replica ACI manifests ---
$createdReplicas = @()
$manifestFiles   = @()
try {
    for ($r = 1; $r -le $Replicas; $r++) {
        $cname = $containerNames[$r - 1]

        $envVars = @(
            @{ name = 'WORKLOAD_MODE';         value = $Workload }
            @{ name = 'DB_NAME';               value = $DbName }
            @{ name = 'COLL_NAME';             value = $CollName }
            @{ name = 'THREADS';               value = "$Threads" }
            @{ name = 'DURATION_SEC';          value = "$DurationSec" }
            @{ name = 'SEED_COUNT';            value = "$SeedCount" }
            @{ name = 'SEED_THREADS';          value = "$SeedThreads" }
            @{ name = 'SEED_SKIP_IF_COUNT_GE'; value = "$SeedSkipIfCountGe" }
            @{ name = 'DOC_SIZE_BYTES';        value = "$DocSizeBytes" }
            @{ name = 'LARGE_DOC_BYTES';       value = "$LargeDocBytes" }
            @{ name = 'INSERT_RATIO';          value = "$InsertRatio" }
            @{ name = 'UPDATE_RATIO';          value = "$UpdateRatio" }
            @{ name = 'READ_RATIO';            value = "$ReadRatio" }
            @{ name = 'DELETE_RATIO';          value = "$DeleteRatio" }
            @{ name = 'BATCH_SIZE';            value = "$BatchSize" }
            @{ name = 'BULK_FAILURE_RATIO';    value = "$BulkFailureRatio" }
            @{ name = 'TXN_ABORT_RATIO';       value = "$TxnAbortRatio" }
            @{ name = 'TXN_OPS_PER_TXN';       value = "$TxnOpsPerTxn" }
            @{ name = 'QUERY_LIMIT';           value = "$QueryLimit" }
            @{ name = 'QUERY_AGG_MATCH_LIMIT'; value = "$QueryAggMatchLimit" }
            @{ name = 'LAG_PROBE_HZ';          value = "$LagProbeHz" }
            @{ name = 'LAG_PROBE_TIMEOUT';     value = "$LagProbeTimeoutSec" }
            @{ name = 'LOG_EVERY_SEC';         value = "$LogEverySec" }
            @{ name = 'WARMUP_SEC';            value = "$WarmupSec" }
            @{ name = 'RAMP_CONNECTIONS';      value = "$RampConnectionsSec" }
            @{ name = 'REPLICA_INDEX';         value = "$r" }
            @{ name = 'RUN_ID';                value = $runId }
            @{ name = 'PROXY_CONNSTR';         secureValue = $proxyPlain }
        )
        if ($lagEnabled) {
            $envVars += @{ name = 'SECONDARY_CONNSTR'; secureValue = $secPlain }
        }

        $manifest = [ordered]@{
            apiVersion = '2023-05-01'
            location   = $Location
            name       = $cname
            type       = 'Microsoft.ContainerInstance/containerGroups'
            identity   = @{
                type                    = 'UserAssigned'
                userAssignedIdentities  = @{ "$uamiId" = @{} }
            }
            tags = @{
                owner     = $OwnerTag
                purpose   = 'proxy-loadgen'
                workload  = $Workload
                runId     = $runId
                replica   = "$r"
                createdBy = 'deploy-to-aci.ps1'
            }
            properties = @{
                osType                    = 'Linux'
                restartPolicy             = $RestartPolicy
                imageRegistryCredentials  = @(
                    @{ server = $acrLoginServer; identity = $uamiId }
                )
                containers = @(
                    @{
                        name       = $ImageRepository
                        properties = @{
                            image     = $fullImage
                            resources = @{
                                requests = @{
                                    cpu        = $CpuCores
                                    memoryInGB = $MemoryGb
                                }
                            }
                            environmentVariables = $envVars
                        }
                    }
                )
            }
        }

        $manifestJson = $manifest | ConvertTo-Json -Depth 20
        $manifestFile = Join-Path ([System.IO.Path]::GetTempPath()) ("dwp-loadgen-aci-$([Guid]::NewGuid().ToString('N')).json")
        Set-Content -Path $manifestFile -Value $manifestJson -Encoding UTF8 -NoNewline
        $manifestFiles += $manifestFile

        Write-Host ("`n[{0}/{1}] Creating {2}..." -f $r, $Replicas, $cname) -ForegroundColor Cyan
        az container create --resource-group $ResourceGroupName --file $manifestFile -o none
        if ($LASTEXITCODE -ne 0) { throw "az container create failed for $cname (exit $LASTEXITCODE)" }
        $createdReplicas += $cname
    }
}
finally {
    # Scrub secrets before removing the manifest files.
    foreach ($mf in $manifestFiles) {
        if (Test-Path $mf) {
            try {
                $zeros = [byte[]]::new((Get-Item $mf).Length)
                [System.IO.File]::WriteAllBytes($mf, $zeros)
            } catch { }
            Remove-Item -Path $mf -Force -ErrorAction Ignore
        }
    }
    Remove-Variable proxyPlain, secPlain, secureProxy, secureSec,
                     manifest, manifestJson, envVars -ErrorAction Ignore
}

# --- Summary + convenience commands ---
Write-Host "`n=========================================================" -ForegroundColor Green
Write-Host " Load generator deployed ($Workload x $Replicas replicas)" -ForegroundColor Green
Write-Host "=========================================================" -ForegroundColor Green
Write-Host " Resource Group  : $ResourceGroupName"
Write-Host " Location        : $Location"
Write-Host " Image           : $fullImage"
Write-Host " Run Id          : $runId"
Write-Host " Container names :"
foreach ($cn in $createdReplicas) {
    $state = az container show -g $ResourceGroupName -n $cn --query "instanceView.state" -o tsv 2>$null
    Write-Host ("   $cn  [state=$state]")
}
Write-Host ""
Write-Host " Watch one replica live:" -ForegroundColor Cyan
Write-Host "   az container logs -g $ResourceGroupName -n $($createdReplicas[0]) --follow"
Write-Host ""
Write-Host " List all load-gen containers for this run:" -ForegroundColor Cyan
Write-Host "   az container list -g $ResourceGroupName --query `"[?tags.runId=='$runId'].{name:name,state:instanceView.state}`" -o table"
Write-Host ""
Write-Host " Aggregate exec summary once all replicas finish:" -ForegroundColor Cyan
Write-Host "   .\collect-summary.ps1 -ResourceGroupName $ResourceGroupName -RunId $runId"
Write-Host ""
Write-Host " Delete this run when done:" -ForegroundColor Cyan
Write-Host "   az container list -g $ResourceGroupName --query `"[?tags.runId=='$runId'].name`" -o tsv | ForEach-Object { az container delete -g $ResourceGroupName -n `$_ --yes }"
Write-Host "========================================================="
