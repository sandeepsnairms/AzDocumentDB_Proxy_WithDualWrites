$ws = '<law-workspace-id>'
$tmp = Join-Path $env:TEMP "dwp-kql"
New-Item -ItemType Directory -Path $tmp -Force | Out-Null

$writeStart = '2026-07-06T11:55:00Z'
$writeEnd   = '2026-07-06T12:30:00Z'
$applyStart = '2026-07-06T11:55:00Z'
$applyEnd   = '2026-07-07T05:30:00Z'   # apply lane still catching up

function Save-Query([string]$name, [string]$text) {
    $p = Join-Path $tmp "$name.kql"
    Set-Content -Path $p -Value $text -Encoding UTF8
    return $p
}

# --- Proxy write intake ---
$qProxyTotal = Save-Query "proxy-total" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($writeEnd))
| where LogEntry has "Forwarded" and LogEntry has "(Write)"
| summarize writes=count(),
            firstSeen=min(TimeGenerated),
            lastSeen =max(TimeGenerated)
"@

$qProxyByReplica = Save-Query "proxy-by-replica" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($writeEnd))
| where LogEntry has "Forwarded" and LogEntry has "(Write)"
| parse ContainerID with * // dummy, keep Computer
| summarize writes=count() by Computer
| order by writes desc
"@

$qProxyRate = Save-Query "proxy-rate" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($writeEnd))
| where LogEntry has "Forwarded" and LogEntry has "(Write)"
| summarize writes=count() by bin(TimeGenerated, 30s)
| order by TimeGenerated asc
"@

# --- Worker apply (bulk-applied) ---
$qApplyTotal = Save-Query "apply-total" @"
ContainerLog
| where TimeGenerated between (datetime($applyStart) .. datetime($applyEnd))
| where LogEntry startswith "      Bulk applied to "
| extend Ops     = toint(extract("ops=([0-9]+)", 1, LogEntry))
| extend Ins     = toint(extract("inserted=([0-9]+)", 1, LogEntry))
| extend Mod     = toint(extract("modified=([0-9]+)", 1, LogEntry))
| extend Mat     = toint(extract("matched=([0-9]+)", 1, LogEntry))
| extend Ups     = toint(extract("upserted=([0-9]+)", 1, LogEntry))
| extend Err     = toint(extract("errors=([0-9]+)", 1, LogEntry))
| summarize batches=count(),
            envelopes=sum(Ops),
            inserted=sum(Ins),
            modified=sum(Mod),
            matched=sum(Mat),
            upserted=sum(Ups),
            errors=sum(Err),
            firstSeen=min(TimeGenerated),
            lastSeen =max(TimeGenerated)
"@

$qApplyByReplica = Save-Query "apply-by-replica" @"
ContainerLog
| where TimeGenerated between (datetime($applyStart) .. datetime($applyEnd))
| where LogEntry startswith "      Bulk applied to "
| extend Ops = toint(extract("ops=([0-9]+)", 1, LogEntry))
| summarize batches=count(), envelopes=sum(Ops) by Computer
| order by batches desc
"@

$qApplyRate = Save-Query "apply-rate" @"
ContainerLog
| where TimeGenerated between (datetime($applyStart) .. datetime($applyEnd))
| where LogEntry startswith "      Bulk applied to "
| extend Ops = toint(extract("ops=([0-9]+)", 1, LogEntry))
| summarize batches=count(), envelopes=sum(Ops) by bin(TimeGenerated, 30s)
| order by TimeGenerated asc
"@

# --- Errors / warns / lease events over the same span ---
$qErrors = Save-Query "errors" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($applyEnd))
| where LogEntry has_any ("fail", "error", "ERROR", "warn", "transient", "timeout", "DLQ", "poison", "PermErr")
| summarize c=count() by tostring(substring(LogEntry, 0, 80))
| order by c desc
| take 20
"@

$qLease = Save-Query "lease" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($applyEnd))
| where LogEntry has_any ("Leased folder", "Released lease", "Tombstoned", "IdleRel", "LeaseAcq")
| summarize c=count() by tostring(substring(LogEntry, 0, 90))
| order by c desc
| take 20
"@

Write-Host "`n=== Proxy write intake — total ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qProxyTotal" -o table

Write-Host "`n=== Proxy write intake — by node (proxy pods) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qProxyByReplica" -o table

Write-Host "`n=== Worker apply — total (whole apply window) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qApplyTotal" -o table

Write-Host "`n=== Worker apply — by node ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qApplyByReplica" -o table

Write-Host "`n=== Proxy write rate — per 30s (LAW-sampled) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qProxyRate" -o table

Write-Host "`n=== Worker apply rate — per 30s across whole apply window ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qApplyRate" -o table

Write-Host "`n=== Errors / warns / transients / DLQ ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qErrors" -o table

Write-Host "`n=== Lease events ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qLease" -o table
