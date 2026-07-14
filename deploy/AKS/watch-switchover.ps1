# Azure Kubernetes Service - Watch the in-place switchover to completion (migration Step 3).
#
# Run this right after trigger-switchover.ps1. It polls the live cluster and declares
# "SWITCHOVER COMPLETE" once the flip has fully propagated and the fleet has converged on
# the new primary (DocumentDB). It is READ-ONLY: it never mutates the cluster.
#
# What "complete" means here (all must hold for -StableWindows consecutive windows):
#   1. Every proxy pod has the flip applied. The authoritative per-pod signal is the mounted
#      runtime file /etc/dwp/runtime/switchover.json showing PrimaryWrite -> -TargetFqdn AND
#      BlobMirror.Enabled=true. (The "Mirror gate OPEN" log only prints on the first mirrored
#      write, so it is unreliable under sparse traffic — the mounted file is what the proxy
#      actually acts on.)
#   2. No NEW client session is dialing the OLD primary (source). New sessions log
#      "SRV resolved _mongodb._tcp.<fqdn>"; the monitor counts source vs target dials and
#      requires zero new source dials. Sessions that were already forwarding to the source
#      drain naturally as their clients reconnect (a SCRAM wire session can't be re-pointed
#      mid-stream), so the fleet converges onto DocumentDB.
#
# The reverse-mirror apply rate (worker "Bulk applied" envelopes/s) is reported each window so
# you can see the source staying current for rollback, but it is informational: the reverse
# mirror runs continuously until Step 4, so a non-zero rate is healthy, not incomplete.
#
# NOTE on residual source sessions: this monitor confirms the flip is fully propagated and that
# no NEW traffic reaches the source. Fully draining any long-lived pre-flip sessions depends on
# client reconnect behavior; watch the source cluster's own connection count if you need to
# confirm every straggler has moved.

param(
    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z0-9]{3,8}$')]
    [string]$NamePrefix = "dwp",

    [Parameter(Mandatory = $false)]
    [string]$K8sNamespace = 'dwp',

    # The primary the cutover flipped TO (the Azure DocumentDB FQDN passed to
    # trigger-switchover.ps1 -TargetFqdn). Used to confirm each pod is on the target.
    [Parameter(Mandatory = $true)]
    [string]$TargetFqdn,

    # The OLD primary (source) FQDN. Auto-detected from the proxy pod env
    # (Backends__PrimaryWrite__ForwardEndpoint) when left blank.
    [Parameter(Mandatory = $false)]
    [string]$SourceFqdn = "",

    [Parameter(Mandatory = $false)]
    [ValidateRange(5, 300)]
    [int]$WindowSeconds = 20,

    # Consecutive good windows required before declaring the switchover complete.
    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 20)]
    [int]$StableWindows = 3,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 240)]
    [int]$MaxMinutes = 30,

    # Optional: refresh kubeconfig for the target cluster before watching.
    [Parameter(Mandatory = $false)]
    [string]$ResourceGroupName = "",

    [Parameter(Mandatory = $false)]
    [string]$AksClusterName = "",

    [Parameter(Mandatory = $false)]
    [string]$SubscriptionId = ""
)

$ErrorActionPreference = "Stop"

$proxyApp  = "$NamePrefix-proxy"
$workerApp = "$NamePrefix-worker"

if ($SubscriptionId) {
    az account set --subscription $SubscriptionId | Out-Null
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: failed to set subscription." -ForegroundColor Red; exit 1 }
}

if ($ResourceGroupName -and $AksClusterName) {
    Write-Host "Refreshing kubeconfig for $AksClusterName ..." -ForegroundColor DarkGray
    az aks get-credentials --resource-group $ResourceGroupName --name $AksClusterName --overwrite-existing | Out-Null
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: az aks get-credentials failed." -ForegroundColor Red; exit 1 }
}

# Auto-detect the source (old primary) from the proxy StatefulSet env if not supplied.
if ([string]::IsNullOrWhiteSpace($SourceFqdn)) {
    $SourceFqdn = kubectl -n $K8sNamespace get statefulset $proxyApp `
        -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="Backends__PrimaryWrite__ForwardEndpoint")].value}' 2>$null
    if ([string]::IsNullOrWhiteSpace($SourceFqdn)) {
        Write-Host "Warning: could not auto-detect the source FQDN from proxy env; source-dial detection is disabled." -ForegroundColor Yellow
    }
}

Write-Host ""
Write-Host "=== Watch in-place switchover to completion ===" -ForegroundColor Cyan
Write-Host "  Namespace     : $K8sNamespace"
Write-Host "  Target (new)  : $TargetFqdn"
Write-Host "  Source (old)  : $(if ($SourceFqdn) { $SourceFqdn } else { '(unknown)' })"
Write-Host "  Window        : ${WindowSeconds}s   stable-windows=$StableWindows   max=${MaxMinutes}min"
Write-Host "  Complete when : all proxy pods on target + BlobMirror.Enabled=true, and zero new"
Write-Host "                  source dials, for $StableWindows consecutive windows."
Write-Host ""
Write-Host "Time UTC              pods_on_target  new_target_dials  new_source_dials  apply_env/s  streak  note"
Write-Host "--------------------  --------------  ----------------  ----------------  -----------  ------  ----"

$deadline = (Get-Date).AddMinutes($MaxMinutes)
$streak = 0

# Regexes over the resolver + worker log lines.
$targetPattern = "SRV resolved _mongodb\._tcp\.$([Regex]::Escape($TargetFqdn))"
$sourcePattern = if ($SourceFqdn) { "SRV resolved _mongodb\._tcp\.$([Regex]::Escape($SourceFqdn))" } else { $null }

while ((Get-Date) -lt $deadline) {
    $tSample = Get-Date

    # --- 1. Per-pod: is the mounted runtime file on the target with the mirror enabled? ---
    $podsRaw = kubectl -n $K8sNamespace get pods -l "app=$proxyApp" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>$null
    $pods = @($podsRaw -split "`n" | Where-Object { $_ -and $_.Trim() })
    $totalPods = $pods.Count
    $onTarget = 0
    foreach ($pod in $pods) {
        $json = kubectl -n $K8sNamespace exec $pod -- cat /etc/dwp/runtime/switchover.json 2>$null
        if (-not $json) { continue }
        try {
            $cfg = ($json | ConvertFrom-Json)
            $fwd = $cfg.Backends.PrimaryWrite.ForwardEndpoint
            $enabled = [bool]$cfg.BlobMirror.Enabled
            if ($fwd -eq $TargetFqdn -and $enabled) { $onTarget++ }
        }
        catch { }
    }

    # --- 2. New session dials this window (SRV resolutions across all proxy pods) ---
    $plogs = kubectl -n $K8sNamespace logs -l "app=$proxyApp" --since="${WindowSeconds}s" --tail=-1 --prefix=false 2>$null
    if (-not $plogs) { $plogs = @() }
    $newTargetDials = @($plogs | Select-String -Pattern $targetPattern).Count
    $newSourceDials = if ($sourcePattern) { @($plogs | Select-String -Pattern $sourcePattern).Count } else { 0 }

    # --- 3. Reverse-mirror apply rate (informational) ---
    $wlogs = kubectl -n $K8sNamespace logs -l "app=$workerApp" --since="${WindowSeconds}s" --tail=-1 --prefix=false 2>$null
    if (-not $wlogs) { $wlogs = @() }
    $applyMatches = @($wlogs | Select-String -Pattern 'Bulk applied to .* ops=(\d+) .* elapsedMs=(\d+)' -AllMatches)
    $applyEnv = 0L
    foreach ($m in $applyMatches) { $applyEnv += [long]$m.Matches[0].Groups[1].Value }
    $applyRate = if ($WindowSeconds -gt 0) { [math]::Round($applyEnv / $WindowSeconds, 1) } else { 0.0 }

    # --- Completion test ---
    $allOnTarget = ($totalPods -gt 0 -and $onTarget -eq $totalPods)
    $noSourceDials = ($newSourceDials -eq 0)
    $good = ($allOnTarget -and $noSourceDials)
    if ($good) { $streak++ } else { $streak = 0 }

    $note = ''
    if (-not $allOnTarget) { $note = 'waiting: pods not all on target' }
    elseif (-not $noSourceDials) { $note = 'waiting: new sessions still hitting source' }
    else { $note = "converged x$streak" }

    Write-Host ("{0}  {1,14}  {2,16}  {3,16}  {4,11}  {5,6}  {6}" -f `
        (Get-Date -Format 'yyyy-MM-ddTHH:mm:ssZ'),
        ("$onTarget/$totalPods"), $newTargetDials, $newSourceDials, $applyRate, $streak, $note)

    if ($streak -ge $StableWindows) {
        Write-Host ""
        Write-Host "=== SWITCHOVER COMPLETE ===" -ForegroundColor Green
        Write-Host ("All {0} proxy pods are on the target primary ({1}) with the reverse mirror enabled," -f $totalPods, $TargetFqdn) -ForegroundColor Green
        Write-Host ("and no new client session dialed the source for {0} consecutive {1}s windows." -f $StableWindows, $WindowSeconds) -ForegroundColor Green
        Write-Host ""
        Write-Host "The fleet has converged on DocumentDB. The reverse mirror keeps the source current" -ForegroundColor Gray
        Write-Host "as a rollback fallback until you run Step 4. If long-lived pre-flip sessions may still" -ForegroundColor Gray
        Write-Host "exist, confirm the source cluster's own connection count has dropped to the worker only." -ForegroundColor Gray
        exit 0
    }

    Start-Sleep -Seconds $WindowSeconds
}

Write-Host ""
Write-Host "=== Deadline reached without declaring complete ===" -ForegroundColor Yellow
Write-Host ("Last window: pods_on_target=$onTarget/$totalPods  new_source_dials=$newSourceDials  streak=$streak") -ForegroundColor Gray
Write-Host "Re-run with a longer -MaxMinutes, or investigate: are all pods showing the target in" -ForegroundColor Gray
Write-Host "/etc/dwp/runtime/switchover.json, and is a client still opening sessions against the source?" -ForegroundColor Gray
exit 1
