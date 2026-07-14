$ws = '<law-workspace-id>'
$tmp = Join-Path $env:TEMP "dwp-kql"

$writeStart = '2026-07-06T11:55:00Z'
$writeEnd   = '2026-07-06T12:30:00Z'
$applyStart = '2026-07-06T11:55:00Z'
$applyEnd   = '2026-07-07T05:35:00Z'

function Save([string]$name, [string]$text) {
    $p = Join-Path $tmp "$name.kql"
    Set-Content -Path $p -Value $text -Encoding UTF8
    return $p
}

$qProxyTotal = Save "wb-proxy-total" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($writeEnd))
| where LogEntry has "Forwarded" and LogEntry has "(Write)"
| summarize writes=count(), firstSeen=min(TimeGenerated), lastSeen=max(TimeGenerated)
"@

$qProxyByReplica = Save "wb-proxy-repl" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($writeEnd))
| where LogEntry has "Forwarded" and LogEntry has "(Write)"
| summarize writes=count() by Computer
| order by writes desc
"@

$qApplyTotal = Save "wb-apply-total" @"
ContainerLog
| where TimeGenerated between (datetime($applyStart) .. datetime($applyEnd))
| where LogEntry startswith "      Bulk applied to "
| extend Ops = toint(extract("ops=([0-9]+)", 1, LogEntry))
| extend Ins = toint(extract("inserted=([0-9]+)", 1, LogEntry))
| extend Mod = toint(extract("modified=([0-9]+)", 1, LogEntry))
| extend Mat = toint(extract("matched=([0-9]+)", 1, LogEntry))
| extend Ups = toint(extract("upserted=([0-9]+)", 1, LogEntry))
| extend Err = toint(extract("errors=([0-9]+)", 1, LogEntry))
| summarize batches=count(), envelopes=sum(Ops), inserted=sum(Ins), modified=sum(Mod), matched=sum(Mat), upserted=sum(Ups), errors=sum(Err), firstSeen=min(TimeGenerated), lastSeen=max(TimeGenerated)
"@

$qApplyByReplica = Save "wb-apply-repl" @"
ContainerLog
| where TimeGenerated between (datetime($applyStart) .. datetime($applyEnd))
| where LogEntry startswith "      Bulk applied to "
| extend Ops = toint(extract("ops=([0-9]+)", 1, LogEntry))
| summarize batches=count(), envelopes=sum(Ops) by Computer
| order by batches desc
"@

# Aggregate apply-rate over the write burst window only (30 min) so table is small.
$qApplyRateShort = Save "wb-apply-rate-short" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($writeEnd))
| where LogEntry startswith "      Bulk applied to "
| extend Ops = toint(extract("ops=([0-9]+)", 1, LogEntry))
| summarize batches=count(), envelopes=sum(Ops) by bin(TimeGenerated, 30s)
| order by TimeGenerated asc
"@

# Peaks & averages across whole apply span, condensed.
$qApplyStats = Save "wb-apply-stats" @"
ContainerLog
| where TimeGenerated between (datetime($applyStart) .. datetime($applyEnd))
| where LogEntry startswith "      Bulk applied to "
| extend Ops = toint(extract("ops=([0-9]+)", 1, LogEntry))
| summarize batches=count(), envelopes=sum(Ops) by bin(TimeGenerated, 30s)
| summarize min_env=min(envelopes), avg_env=avg(envelopes), p50_env=percentile(envelopes,50), p95_env=percentile(envelopes,95), max_env=max(envelopes)
"@

$qErrors = Save "wb-errors" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($applyEnd))
| where LogEntry has_any ("Exception", "PermErr", "DLQ", "Mirror aborted", "transient", "poison")
| summarize c=count() by tostring(substring(LogEntry, 0, 100))
| order by c desc
| take 15
"@

$qLease = Save "wb-lease" @"
ContainerLog
| where TimeGenerated between (datetime($writeStart) .. datetime($applyEnd))
| where LogEntry has_any ("Leased folder", "Released lease", "IdleRel", "LeaseAcq", "Tombstoned")
| summarize events=count() by Computer, tostring(extract("Rdwp-proxy-[a-z0-9-]+", 0, LogEntry))
| order by events desc
"@

Write-Host "`n=== Proxy write intake — TOTAL (11:55-12:30 UTC) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qProxyTotal" -o table

Write-Host "`n=== Proxy write intake — per proxy pod (via node) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qProxyByReplica" -o table

Write-Host "`n=== Worker apply — TOTAL over whole catch-up window ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qApplyTotal" -o table

Write-Host "`n=== Worker apply — per worker node ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qApplyByReplica" -o table

Write-Host "`n=== Apply rate stats (30s buckets across full span) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qApplyStats" -o table

Write-Host "`n=== Apply rate during the burst window only (11:55-12:30 UTC, 30s) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qApplyRateShort" -o table

Write-Host "`n=== Errors / warns / Mirror aborted ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qErrors" -o table

Write-Host "`n=== Lease events per worker + folder ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$qLease" -o table
