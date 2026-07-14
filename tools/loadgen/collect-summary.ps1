# collect-summary.ps1 — Aggregate load-gen ACI runs into an executive-ready Markdown summary.
#
# Pulls the log stream from every ACI container tagged purpose=proxy-loadgen in the
# resource group (optionally filtered by -RunId or -Workload), extracts the last
# `"kind":"final_summary"` JSON line, aggregates across replicas per workload mode,
# and prints/writes a Markdown report showing:
#   * throughput (ops/sec across replicas)
#   * per-op p50/p95/p99 latency
#   * error rate
#   * replication lag (p50/p95/p99, timeouts)
#   * mode_unsupported callouts (e.g. transactions rejected by the server)
#
# Usage
#   .\collect-summary.ps1 -ResourceGroupName Sandy_DPW_WUS3
#   .\collect-summary.ps1 -ResourceGroupName Sandy_DPW_WUS3 -RunId 20260701-135500 -OutFile exec-summary.md
#   .\collect-summary.ps1 -ResourceGroupName Sandy_DPW_WUS3 -Workload mixed,txn,bulk

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$ResourceGroupName,

    [Parameter(Mandatory = $false)]
    [string]$RunId,

    [Parameter(Mandatory = $false)]
    [string[]]$Workload,

    [Parameter(Mandatory = $false)]
    [string]$OutFile,

    [Parameter(Mandatory = $false)]
    [switch]$IncludeRunning
)

$ErrorActionPreference = 'Stop'

function Get-LoadgenContainers {
    param([string]$Rg, [string]$RunIdFilter, [string[]]$WorkloadFilter, [switch]$AllStates)

    $filters = @("tags.purpose=='proxy-loadgen'")
    if ($RunIdFilter)   { $filters += "tags.runId=='$RunIdFilter'" }
    if ($WorkloadFilter) {
        $wf = ($WorkloadFilter | ForEach-Object { "'$_'" }) -join ','
        $filters += "contains([$wf], tags.workload)"
    }
    # `az container list` does not populate instanceView.state; select fields we
    # can rely on and fetch instanceView per-container below.
    $jq   = "[?" + ($filters -join ' && ') + "].{name:name,tags:tags,provisioningState:provisioningState}"
    $list = az container list -g $Rg --query $jq -o json | ConvertFrom-Json
    if (-not $list) { return @() }

    $results = @()
    foreach ($c in $list) {
        $state = az container show -g $Rg -n $c.name --query "instanceView.state" -o tsv 2>$null
        if (-not $state) { $state = $c.provisioningState }
        if (-not $AllStates -and $state -notin @('Succeeded','Terminated','Stopped')) {
            continue
        }
        $results += [pscustomobject]@{
            name  = $c.name
            tags  = $c.tags
            state = $state
        }
    }
    return ,$results
}

function Get-FinalSummary {
    param([string]$Rg, [string]$Name)
    $raw = az container logs -g $Rg -n $Name 2>$null
    if (-not $raw) { return $null }
    # Iterate lines from the bottom to grab the last "kind":"final_summary".
    $lines = $raw -split "`n"
    for ($i = $lines.Length - 1; $i -ge 0; $i--) {
        $ln = $lines[$i].Trim()
        if ($ln.StartsWith('{') -and $ln.Contains('"kind": "final_summary"')) {
            try { return ($ln | ConvertFrom-Json) } catch { continue }
        }
    }
    return $null
}

function Merge-OpStats {
    # Merge a list of per-replica {count,errors,p50_ms,p95_ms,p99_ms,max_ms,mean_ms}
    # into an aggregate. Latency percentiles are combined via weighted mean by count
    # (approximation — not a true merged tdigest, but adequate for exec-level reporting).
    param([array]$Rows)
    if (-not $Rows -or $Rows.Count -eq 0) { return $null }
    $totalCount  = 0
    $totalErrors = 0
    $wSum = @{ p50 = 0.0; p95 = 0.0; p99 = 0.0; mean = 0.0 }
    $maxMs = 0.0
    foreach ($r in $Rows) {
        if ($null -eq $r) { continue }
        $c = [int]$r.count
        $e = [int]$r.errors
        $totalCount  += $c
        $totalErrors += $e
        if ($r.max_ms -and [double]$r.max_ms -gt $maxMs) { $maxMs = [double]$r.max_ms }
        if ($c -gt 0 -and $r.p50_ms -ne $null) {
            $wSum.p50  += ([double]$r.p50_ms)  * $c
            $wSum.p95  += ([double]$r.p95_ms)  * $c
            $wSum.p99  += ([double]$r.p99_ms)  * $c
            $wSum.mean += ([double]$r.mean_ms) * $c
        }
    }
    $agg = [ordered]@{
        count   = $totalCount
        errors  = $totalErrors
        p50_ms  = if ($totalCount) { [math]::Round($wSum.p50  / $totalCount, 3) } else { $null }
        p95_ms  = if ($totalCount) { [math]::Round($wSum.p95  / $totalCount, 3) } else { $null }
        p99_ms  = if ($totalCount) { [math]::Round($wSum.p99  / $totalCount, 3) } else { $null }
        max_ms  = [math]::Round($maxMs, 3)
        mean_ms = if ($totalCount) { [math]::Round($wSum.mean / $totalCount, 3) } else { $null }
    }
    return [pscustomobject]$agg
}

function Format-Rate {
    param([long]$Count, [int]$DurationSec)
    if ($DurationSec -le 0) { return $null }
    return [math]::Round($Count / [double]$DurationSec, 1)
}

function Format-ErrorPct {
    param([long]$Count, [long]$Errors)
    $total = $Count + $Errors
    if ($total -le 0) { return "n/a" }
    $pct = 100.0 * $Errors / $total
    return ("{0:N3}%" -f $pct)
}

# --- Gather ---
Write-Host "Enumerating load-gen containers in '$ResourceGroupName'..." -ForegroundColor Cyan
$containers = Get-LoadgenContainers -Rg $ResourceGroupName `
    -RunIdFilter $RunId -WorkloadFilter $Workload -AllStates:$IncludeRunning
if (-not $containers -or $containers.Count -eq 0) {
    Write-Warning "No load-gen containers matched. Check filters, or pass -IncludeRunning to include still-running replicas."
    return
}
Write-Host ("Found {0} container(s). Pulling final_summary from each..." -f $containers.Count) -ForegroundColor Cyan

$rows = @()
foreach ($c in $containers) {
    $summary = Get-FinalSummary -Rg $ResourceGroupName -Name $c.name
    if (-not $summary) {
        Write-Warning "  $($c.name) [$($c.state)] — no final_summary yet (still running?)"
        continue
    }
    $rows += [pscustomobject]@{
        Name     = $c.name
        Workload = $c.tags.workload
        RunId    = $c.tags.runId
        Replica  = $c.tags.replica
        Summary  = $summary
    }
    Write-Host ("  {0} [{1}] workload={2} replica={3}  OK" -f $c.name, $c.state, $c.tags.workload, $c.tags.replica) -ForegroundColor Green
}
if ($rows.Count -eq 0) { Write-Warning "No completed runs to report on."; return }

# --- Aggregate ---
$byWorkload = $rows | Group-Object Workload

$md = New-Object System.Text.StringBuilder
[void]$md.AppendLine("# Azure DocumentDB Proxy - Load Test Executive Summary")
[void]$md.AppendLine("")
[void]$md.AppendLine(("Generated: {0} UTC" -f (Get-Date).ToUniversalTime().ToString("s")))
[void]$md.AppendLine(("Subscription resource group: ``{0}``" -f $ResourceGroupName))
if ($RunId)    { [void]$md.AppendLine(("Filter runId: ``{0}``" -f $RunId)) }
if ($Workload) { [void]$md.AppendLine(("Filter workload: ``{0}``" -f ($Workload -join ', '))) }
[void]$md.AppendLine("")
[void]$md.AppendLine(("Total replicas summarized: **{0}**" -f $rows.Count))
[void]$md.AppendLine(("Workload scenarios covered: **{0}**" -f $byWorkload.Count))
[void]$md.AppendLine("")

# High-level scoreboard.
[void]$md.AppendLine("## Scoreboard")
[void]$md.AppendLine("")
[void]$md.AppendLine("| Workload | Replicas | Duration (s) | Total ops | Aggregate ops/sec | Error rate | Notes |")
[void]$md.AppendLine("|---|---:|---:|---:|---:|---:|---|")

$workloadSections = @()
foreach ($g in $byWorkload) {
    $wl = $g.Name
    $replicaCount = $g.Count
    # Assume all replicas in a workload used the same duration; pick first.
    $duration = [int]($g.Group[0].Summary.duration_sec)
    # Sum per-op counts and errors across all replicas.
    $opsMap = @{}
    foreach ($row in $g.Group) {
        $opsProp = $row.Summary.ops
        if ($null -eq $opsProp) { continue }
        foreach ($opName in $opsProp.PSObject.Properties.Name) {
            if (-not $opsMap.ContainsKey($opName)) { $opsMap[$opName] = @() }
            $opsMap[$opName] += $opsProp.$opName
        }
    }
    $totalOps  = 0
    $totalErrs = 0
    foreach ($k in $opsMap.Keys) {
        foreach ($rec in $opsMap[$k]) {
            $totalOps  += [long]$rec.count
            $totalErrs += [long]$rec.errors
        }
    }
    $aggRate = Format-Rate -Count $totalOps -DurationSec $duration
    $errPct  = Format-ErrorPct -Count $totalOps -Errors $totalErrs
    $notes = @()
    # Roll up unsupported markers.
    foreach ($row in $g.Group) {
        if ($row.Summary.mode_unsupported) {
            foreach ($p in $row.Summary.mode_unsupported.PSObject.Properties) {
                $notes += "**${p.Name} unsupported**: $($p.Value)"
            }
        }
    }
    $notesTxt = if ($notes.Count) { ($notes | Select-Object -Unique) -join '<br>' } else { '' }
    [void]$md.AppendLine(("| ``{0}`` | {1} | {2} | {3:N0} | {4:N1} | {5} | {6} |" -f `
        $wl, $replicaCount, $duration, $totalOps, $aggRate, $errPct, $notesTxt))

    # Build the per-workload section for the appendix.
    $sec = New-Object System.Text.StringBuilder
    [void]$sec.AppendLine("")
    [void]$sec.AppendLine(("### {0}" -f $wl))
    [void]$sec.AppendLine("")
    [void]$sec.AppendLine(("Replicas: {0}; duration per replica: {1} s" -f $replicaCount, $duration))
    [void]$sec.AppendLine("")
    [void]$sec.AppendLine("| Op | Count | Errors | Err % | ops/sec (agg) | p50 ms | p95 ms | p99 ms | max ms |")
    [void]$sec.AppendLine("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    foreach ($opName in ($opsMap.Keys | Sort-Object)) {
        $agg = Merge-OpStats -Rows $opsMap[$opName]
        if ($null -eq $agg) { continue }
        $rate = Format-Rate -Count $agg.count -DurationSec $duration
        $ep   = Format-ErrorPct -Count $agg.count -Errors $agg.errors
        [void]$sec.AppendLine(("| ``{0}`` | {1:N0} | {2:N0} | {3} | {4:N1} | {5} | {6} | {7} | {8} |" -f `
            $opName, $agg.count, $agg.errors, $ep, $rate,
            $agg.p50_ms, $agg.p95_ms, $agg.p99_ms, $agg.max_ms))
    }
    # Lag aggregation (one number per replica; combine).
    $lagRows = @()
    $timeoutSum = 0
    foreach ($row in $g.Group) {
        if ($row.Summary.lag_secondary) { $lagRows += $row.Summary.lag_secondary }
        if ($row.Summary.probe_timeouts) { $timeoutSum += [int]$row.Summary.probe_timeouts }
    }
    if ($lagRows.Count -gt 0) {
        $lagAgg = Merge-OpStats -Rows $lagRows
        [void]$sec.AppendLine("")
        [void]$sec.AppendLine("Secondary replication lag (probe insertions visible on secondary):")
        [void]$sec.AppendLine("")
        [void]$sec.AppendLine("| Samples | Probe timeouts | Lag p50 ms | Lag p95 ms | Lag p99 ms | Lag max ms |")
        [void]$sec.AppendLine("|---:|---:|---:|---:|---:|---:|")
        [void]$sec.AppendLine(("| {0:N0} | {1:N0} | {2} | {3} | {4} | {5} |" -f `
            $lagAgg.count, $timeoutSum, $lagAgg.p50_ms, $lagAgg.p95_ms, $lagAgg.p99_ms, $lagAgg.max_ms))
    } elseif ($timeoutSum -gt 0) {
        [void]$sec.AppendLine("")
        [void]$sec.AppendLine(("Secondary replication lag: no successful probe samples; **{0} probe timeouts**." -f $timeoutSum))
    }
    $workloadSections += $sec.ToString()
}

[void]$md.AppendLine("")
[void]$md.AppendLine("## Per-scenario detail")
foreach ($sec in $workloadSections) { [void]$md.Append($sec) }

$report = $md.ToString()
Write-Host ""
Write-Host $report
if ($OutFile) {
    Set-Content -Path $OutFile -Value $report -Encoding UTF8
    Write-Host ("`nWrote {0} bytes to {1}" -f $report.Length, $OutFile) -ForegroundColor Green
}
