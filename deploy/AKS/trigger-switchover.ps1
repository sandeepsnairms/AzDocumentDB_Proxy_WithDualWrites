# Azure Kubernetes Service - In-place switchover trigger (migration Step 3).
#
# Flips the proxy's primary in place by rewriting the runtime ConfigMap
# (<prefix>-proxy-runtime, key switchover.json). No pod restart: the kubelet
# refreshes the mounted file and the proxy reloads it via IOptionsMonitor, so
# only NEW client sessions dial the new primary. Sessions already forwarding
# keep their upstream socket and drain naturally as clients reconnect.
#
# The ConfigMap is the HIGHEST-precedence config source, so writing a
# Backends:PrimaryWrite override there overrides the pod's env-configured
# (source) primary. Rollback simply CLEARS that override, so the env value
# (source) drives the dial again.
#
# IMPORTANT — dial the flip only AFTER the forward mirror backlog has fully
# drained (worker caught the target up to the source). Check backlog first with
# tools/backlog-by-lane.ps1.
#
#   -Direction cutover   (default): point PrimaryWrite at -TargetFqdn (DocumentDB
#                        becomes primary). Turns the reverse mirror ON and scales
#                        the worker to -WorkerReplicas. This is safe because the
#                        staging deploy already pointed the worker Secret at the
#                        SOURCE and kept the worker at 0, so enabling now drains
#                        DocumentDB -> source (no self-loop) and keeps the source
#                        current for rollback. Requires -TargetFqdn.
#
#   -Direction rollback: clear the PrimaryWrite override (source becomes primary
#                        again via the pod env). Turns the mirror OFF and scales
#                        the worker to 0 — with the worker Secret still pointed at
#                        the source, leaving it on would be a source -> source
#                        self-loop. Re-establishing forward protection (source ->
#                        DocumentDB) after a rollback needs a redeploy that
#                        repoints the worker Secret back at DocumentDB. No
#                        -TargetFqdn needed.
#
#   -Direction disable-dualwrites (migration Step 4): KEEP the current primary
#                        (DocumentDB) but turn the mirror OFF and scale the worker
#                        to 0 — in place, no redeploy. Preserves the PrimaryWrite
#                        override read from the live ConfigMap (or -TargetFqdn if
#                        given), so DocumentDB stays authoritative. Unlike rollback
#                        it does NOT drop the override. Use it to retire the source
#                        once DocumentDB is authoritative. No -TargetFqdn needed.
#
# The flip is a config change only; roll back at any time by re-running with the
# opposite -Direction.

param(
    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z0-9]{3,8}$')]
    [string]$NamePrefix = "dwp",

    [Parameter(Mandatory = $false)]
    [string]$K8sNamespace = 'dwp',

    [Parameter(Mandatory = $false)]
    [ValidateSet('cutover','rollback','disable-dualwrites')]
    [string]$Direction = 'cutover',

    # Cutover only: the primary to flip TO (e.g. the Azure DocumentDB FQDN). Treated
    # as an SRV FQDN (UseSrv/UseTls true). Required when -Direction cutover.
    [Parameter(Mandatory = $false)]
    [string]$TargetFqdn = "",

    # Cutover only: TLS SNI for -TargetFqdn. Defaults to the FQDN with any '.global.'
    # segment collapsed (matching deploy-to-aks.ps1's primary-SNI default).
    [Parameter(Mandatory = $false)]
    [string]$TargetTlsSni = "",

    [Parameter(Mandatory = $false)]
    [ValidateRange(0, 10)]
    [int]$WorkerReplicas = 2,

    [Parameter(Mandatory = $false)]
    [switch]$SkipWorkerScale,

    # Optional: refresh kubeconfig for the target cluster before acting.
    [Parameter(Mandatory = $false)]
    [string]$ResourceGroupName = "",

    [Parameter(Mandatory = $false)]
    [string]$AksClusterName = "",

    [Parameter(Mandatory = $false)]
    [string]$SubscriptionId = ""
)

$ErrorActionPreference = "Stop"

$proxyAppName    = "$NamePrefix-proxy"
$workerAppName   = "$NamePrefix-worker"
$configMapName   = "$proxyAppName-runtime"

# cutover: DocumentDB is primary; reverse mirror (DocumentDB -> source) ON, worker up.
# rollback: source is primary again; mirror OFF, worker down (staged Secret points at
# the source, so leaving the mirror on would self-loop).
if ($Direction -eq 'cutover') {
    if ([string]::IsNullOrWhiteSpace($TargetFqdn)) {
        Write-Host "Error: -Direction cutover requires -TargetFqdn (the DocumentDB FQDN to flip to)." -ForegroundColor Red
        exit 1
    }
    if ([string]::IsNullOrWhiteSpace($TargetTlsSni)) {
        $TargetTlsSni = $TargetFqdn -replace '\.global\.', '.'
    }
    $mirrorEnabled  = 'true'
    $workerTarget   = $WorkerReplicas
    # Override PrimaryWrite to the target so NEW sessions dial DocumentDB.
    $switchoverJson = @"
{
  "Backends": {
    "PrimaryWrite": {
      "ForwardEndpoint": "$TargetFqdn",
      "TlsServerName": "$TargetTlsSni",
      "UseSrv": true,
      "UseTls": true
    }
  },
  "BlobMirror": { "Enabled": $mirrorEnabled }
}
"@
    $primaryLabel = "PrimaryWrite -> $TargetFqdn"
} elseif ($Direction -eq 'rollback') {
    $mirrorEnabled  = 'false'
    $workerTarget   = 0
    # Clear the override: no Backends key, so the pod's env (source) primary drives the dial.
    $switchoverJson = @"
{
  "BlobMirror": { "Enabled": $mirrorEnabled }
}
"@
    $primaryLabel = "PrimaryWrite -> source (env default)"
} else {
    # disable-dualwrites (migration Step 4): keep the CURRENT primary (DocumentDB) but turn the
    # mirror OFF and scale the worker to 0 — in place, no redeploy. The Backends override is read
    # from the live ConfigMap after kubeconfig is ready (below), so the primary is retained
    # verbatim; here we only fix the mirror/worker targets. This is NOT rollback: rollback drops
    # the override (source becomes primary again), whereas Step 4 leaves DocumentDB authoritative.
    $mirrorEnabled  = 'false'
    $workerTarget   = 0
    $switchoverJson = $null   # built after reading the live ConfigMap
    $primaryLabel   = 'PrimaryWrite -> retained (current primary kept)'
}

Write-Host ""
Write-Host "=== In-place switchover trigger ===" -ForegroundColor Cyan
Write-Host "  Direction     : $Direction"
Write-Host "  Namespace     : $K8sNamespace"
Write-Host "  ConfigMap     : $configMapName"
Write-Host "  Primary       : $primaryLabel"
Write-Host "  BlobMirror    : $mirrorEnabled"
if ($SkipWorkerScale) {
    Write-Host "  Worker scale  : skipped (-SkipWorkerScale)"
} else {
    Write-Host "  Worker scale  : $workerAppName -> $workerTarget replicas"
}
Write-Host ""

if ($SubscriptionId) {
    az account set --subscription $SubscriptionId | Out-Null
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: failed to set subscription." -ForegroundColor Red; exit 1 }
}

if ($ResourceGroupName -and $AksClusterName) {
    Write-Host "Refreshing kubeconfig for $AksClusterName ..." -ForegroundColor DarkGray
    az aks get-credentials --resource-group $ResourceGroupName --name $AksClusterName --overwrite-existing | Out-Null
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: az aks get-credentials failed." -ForegroundColor Red; exit 1 }
}

# Confirm the ConfigMap exists (deployed by deploy-to-aks.ps1). A missing map
# means the proxy predates the in-place-flip feature — redeploy before flipping.
kubectl get configmap $configMapName -n $K8sNamespace *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Host "Error: ConfigMap '$configMapName' not found in namespace '$K8sNamespace'." -ForegroundColor Red
    Write-Host "       Redeploy with deploy-to-aks.ps1 (it seeds the runtime switchover ConfigMap)." -ForegroundColor Red
    exit 1
}

# disable-dualwrites: build the payload from the LIVE ConfigMap so the current primary override
# (DocumentDB) is preserved verbatim; only the mirror flag flips to false. -TargetFqdn overrides
# the read if the operator wants to be explicit.
if ($Direction -eq 'disable-dualwrites') {
    $retainFqdn = ''
    $retainSni  = ''
    if (-not [string]::IsNullOrWhiteSpace($TargetFqdn)) {
        $retainFqdn = $TargetFqdn
        $retainSni  = if (-not [string]::IsNullOrWhiteSpace($TargetTlsSni)) { $TargetTlsSni } else { $TargetFqdn -replace '\.global\.', '.' }
    }
    else {
        $existingJson = kubectl get configmap $configMapName -n $K8sNamespace -o "jsonpath={.data.switchover\.json}" 2>$null
        if ($existingJson) {
            try {
                $existingCfg = $existingJson | ConvertFrom-Json
                $retainFqdn  = [string]$existingCfg.Backends.PrimaryWrite.ForwardEndpoint
                $retainSni   = [string]$existingCfg.Backends.PrimaryWrite.TlsServerName
            }
            catch { }
        }
    }
    if (-not [string]::IsNullOrWhiteSpace($retainFqdn)) {
        if ([string]::IsNullOrWhiteSpace($retainSni)) { $retainSni = $retainFqdn -replace '\.global\.', '.' }
        $switchoverJson = @"
{
  "Backends": {
    "PrimaryWrite": {
      "ForwardEndpoint": "$retainFqdn",
      "TlsServerName": "$retainSni",
      "UseSrv": true,
      "UseTls": true
    }
  },
  "BlobMirror": { "Enabled": false }
}
"@
        $primaryLabel = "PrimaryWrite -> $retainFqdn (retained)"
    }
    else {
        # No override in the live ConfigMap and no -TargetFqdn: the pod env already drives the
        # primary, so just turn the mirror off.
        $switchoverJson = @"
{
  "BlobMirror": { "Enabled": false }
}
"@
        $primaryLabel = 'PrimaryWrite -> env default (no override found)'
    }
    Write-Host "Primary to retain: $primaryLabel" -ForegroundColor DarkGray
}

# Rewrite switchover.json. Build the ConfigMap YAML from a temp file via
# --from-file so we never hand JSON (with its braces/quotes) to the shell, then
# pipe through kubectl apply for an idempotent in-place update. ($switchoverJson
# was built above from -Direction.)
$tmpFile = [System.IO.Path]::GetTempFileName()
try {
    [System.IO.File]::WriteAllText($tmpFile, $switchoverJson, [System.Text.UTF8Encoding]::new($false))

    $yaml = kubectl create configmap $configMapName `
        --namespace $K8sNamespace `
        --from-file "switchover.json=$tmpFile" `
        --dry-run=client -o yaml
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: kubectl create configmap (dry-run) failed." -ForegroundColor Red; exit 1 }

    $yaml | kubectl apply -f -
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: kubectl apply of ConfigMap failed." -ForegroundColor Red; exit 1 }
    Write-Host "ConfigMap '$configMapName' updated ($primaryLabel, BlobMirror.Enabled=$mirrorEnabled)." -ForegroundColor Green
}
finally {
    Remove-Item $tmpFile -ErrorAction SilentlyContinue
}

if (-not $SkipWorkerScale) {
    kubectl scale deployment/$workerAppName -n $K8sNamespace --replicas $workerTarget
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: kubectl scale of $workerAppName failed." -ForegroundColor Red; exit 1 }
    Write-Host "Scaled $workerAppName to $workerTarget replicas." -ForegroundColor Green
}

Write-Host ""
Write-Host "Done. The mounted ConfigMap refreshes on the pods in ~60-90s, then the" -ForegroundColor Cyan
Write-Host "proxy reloads it (IOptionsMonitor). New sessions dial '$primaryLabel';" -ForegroundColor Cyan
Write-Host "existing sessions drain as clients reconnect. Watch the proxy logs for" -ForegroundColor Cyan
Write-Host "'Mirror gate OPEN/CLOSED' and confirm new connections land on the target." -ForegroundColor Cyan
Write-Host ""
