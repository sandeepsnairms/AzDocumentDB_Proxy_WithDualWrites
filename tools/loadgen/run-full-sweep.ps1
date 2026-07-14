# run-full-sweep.ps1 — Prompt once, run the full scenario sweep, then produce the exec summary.
#
# Prompts for the PROXY and SECONDARY connection strings ONCE, exports them
# to the current process as $env:DWP_PROXY_CONNSTR / $env:DWP_SECONDARY_CONNSTR,
# then loops through the scenarios calling deploy-to-aci.ps1 for each. Waits for
# each ACI batch to finish (poll instanceView.state) before starting the next
# so metrics are cleanly attributed per workload.
#
# When all runs complete, calls collect-summary.ps1 to build the executive
# summary and writes it next to this script.
#
# Env-var reuse is a dev/E2E fallback per team policy — production paths use
# Managed Identity. The env vars are scrubbed in the finally block.
#
# Usage
#   .\run-full-sweep.ps1 -ResourceGroupName Sandy_DPW_WUS3
#   .\run-full-sweep.ps1 -ResourceGroupName Sandy_DPW_WUS3 -Replicas 2 -DurationSec 180
#
# Add or remove scenarios by editing the $scenarios array below.

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$ResourceGroupName,

    [Parameter(Mandatory = $false)]
    [string]$ImageTag = 'latest',

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 20)]
    [int]$Replicas = 2,

    [Parameter(Mandatory = $false)]
    [ValidateRange(30, 3600)]
    [int]$DurationSec = 180,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 100000000)]
    [int]$SeedCount = 20000,

    [Parameter(Mandatory = $false)]
    [ValidateRange(0, 100000000)]
    [int]$SeedSkipIfCountGe = 20000,

    [Parameter(Mandatory = $false)]
    [ValidateSet('mixed','txn','bulk','bulk_fail','large','query')]
    [string[]]$Scenarios = @('mixed','bulk','bulk_fail','query','large','txn'),

    [Parameter(Mandatory = $false)]
    [string]$OutFile = (Join-Path (Split-Path -Parent $MyInvocation.MyCommand.Definition) 'exec-summary.md')
)

$ErrorActionPreference = 'Stop'

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Definition
$deploy    = Join-Path $scriptDir 'deploy-to-aci.ps1'
$collect   = Join-Path $scriptDir 'collect-summary.ps1'

function ConvertFrom-SecureStringToPlain {
    param([Parameter(Mandatory = $true)][SecureString]$Secure)
    $isWin = ($env:OS -eq 'Windows_NT') -or ((Get-Variable IsWindows -ErrorAction SilentlyContinue) -and $IsWindows)
    if ($isWin) {
        return [Runtime.InteropServices.Marshal]::PtrToStringAuto(
            [Runtime.InteropServices.Marshal]::SecureStringToBSTR($Secure)
        )
    }
    $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($Secure)
    try { return [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr) }
    finally { [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr) }
}

function Wait-ForRunCompletion {
    param([string]$Rg, [string]$RunId, [int]$TimeoutSec, [int]$PollSec = 15)
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        $rows = az container list -g $Rg --query "[?tags.runId=='$RunId'].{n:name,p:provisioningState}" -o json | ConvertFrom-Json
        if (-not $rows -or $rows.Count -eq 0) { return $false }
        $states = @()
        foreach ($r in $rows) {
            $s = az container show -g $Rg -n $r.n --query "instanceView.state" -o tsv 2>$null
            $states += ($s ?? '')
        }
        $running = $states | Where-Object { $_ -notin @('Succeeded','Terminated','Stopped','Failed') }
        if (-not $running -or $running.Count -eq 0) {
            Write-Host ("    all {0} replicas finished: {1}" -f $rows.Count, ($states -join ',')) -ForegroundColor Green
            return $true
        }
        Write-Host ("    {0}/{1} finished, {2} still running ({3})" -f `
            ($states.Count - $running.Count), $states.Count, $running.Count, ($states -join ',')) -ForegroundColor DarkGray
        Start-Sleep -Seconds $PollSec
    }
    Write-Warning "Timeout after $TimeoutSec s waiting for runId=$RunId"
    return $false
}

# --- Prompt secrets once ---
Write-Host "`n=== Load-Gen Full Sweep ===" -ForegroundColor Cyan
Write-Host "Scenarios : $($Scenarios -join ', ')" -ForegroundColor White
Write-Host "Replicas  : $Replicas per scenario" -ForegroundColor White
Write-Host "Duration  : $DurationSec s per scenario" -ForegroundColor White
Write-Host ""
$secureProxy = Read-Host -Prompt "PROXY connection string (asked ONCE for all scenarios). Enter" -AsSecureString
$secureSec   = Read-Host -Prompt "SECONDARY connection string (blank to disable lag probe). Enter" -AsSecureString
$proxyPlain  = ConvertFrom-SecureStringToPlain -Secure $secureProxy
$secPlain    = ConvertFrom-SecureStringToPlain -Secure $secureSec
if ([string]::IsNullOrWhiteSpace($proxyPlain)) {
    throw 'PROXY connection string is required.'
}

try {
    # Expose to child processes.
    $env:DWP_PROXY_CONNSTR     = $proxyPlain
    $env:DWP_SECONDARY_CONNSTR = $secPlain

    $runIds = @{}
    foreach ($wl in $Scenarios) {
        Write-Host "`n---- Launching scenario: $wl ----" -ForegroundColor Cyan
        # For query mode, seed is optional (workload runs on existing data).
        # For txn/mixed/bulk we still want a working set present.
        $seedArgs = @{
            SeedCount         = $SeedCount
            SeedSkipIfCountGe = $SeedSkipIfCountGe
        }
        # Sensible per-workload defaults. Hashtable-splat so named binding works
        # (array-splat only fills positional params — bites hard here).
        $extraArgs = @{}
        switch ($wl) {
            'large'     { $extraArgs = @{ Threads = 8;  LargeDocBytes = 4194304 } }
            'bulk'      { $extraArgs = @{ Threads = 16; BatchSize = 100 } }
            'bulk_fail' { $extraArgs = @{ Threads = 16; BatchSize = 100; BulkFailureRatio = 0.10 } }
            'txn'       { $extraArgs = @{ Threads = 8;  TxnOpsPerTxn = 4; TxnAbortRatio = 0.20 } }
            'query'     { $extraArgs = @{ Threads = 16; QueryLimit = 100 } }
            default     { $extraArgs = @{ Threads = 16 } }
        }

        & $deploy `
            -ResourceGroupName $ResourceGroupName `
            -Workload $wl `
            -Replicas $Replicas `
            -ImageTag $ImageTag -SkipBuild `
            -DurationSec $DurationSec -WarmupSec 10 -LagProbeHz 1 `
            @seedArgs @extraArgs
        if ($LASTEXITCODE -ne 0) { throw "deploy-to-aci failed for scenario $wl (exit $LASTEXITCODE)" }

        # The just-created run's runId is the timestamp inside the container names.
        $recent = az container list -g $ResourceGroupName --query "[?tags.workload=='$wl'] | sort_by(@, &name) | [-1].tags.runId" -o tsv
        $runIds[$wl] = $recent
        Write-Host "  scenario=$wl runId=$recent" -ForegroundColor Green

        Write-Host "  waiting for scenario '$wl' to finish (poll every 15s)..." -ForegroundColor Cyan
        $ok = Wait-ForRunCompletion -Rg $ResourceGroupName -RunId $recent `
                                     -TimeoutSec ($DurationSec + 300)
        if (-not $ok) { Write-Warning "Scenario $wl did not complete within timeout; continuing." }
    }
}
finally {
    # Scrub env vars so they don't leak to later sessions.
    $env:DWP_PROXY_CONNSTR     = $null
    $env:DWP_SECONDARY_CONNSTR = $null
    if ($proxyPlain) { $proxyPlain = 'x' * $proxyPlain.Length }
    if ($secPlain)   { $secPlain   = 'x' * $secPlain.Length }
    Remove-Variable proxyPlain, secPlain, secureProxy, secureSec -ErrorAction Ignore
}

Write-Host "`n=== All scenarios complete. Building exec summary ===" -ForegroundColor Cyan
# Aggregate every run this sweep produced. Filter by scenario names to avoid
# picking up unrelated runs sitting in the RG.
& $collect -ResourceGroupName $ResourceGroupName -Workload $Scenarios -OutFile $OutFile
if ($LASTEXITCODE -ne 0) { throw "collect-summary failed (exit $LASTEXITCODE)" }
Write-Host ("`nExec summary written to: {0}" -f $OutFile) -ForegroundColor Green
