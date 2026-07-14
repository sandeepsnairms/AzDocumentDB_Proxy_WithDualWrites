$ws = '<law-workspace-id>'
$tmp = Join-Path $env:TEMP "dwp-kql"
if (-not (Test-Path $tmp)) { New-Item -ItemType Directory -Path $tmp | Out-Null }

$hours = 2
if ($args.Count -ge 1) { $hours = [int]$args[0] }

$kqlFile = Join-Path $tmp "apply-latency.kql"
Set-Content -Path $kqlFile -Encoding UTF8 -Value @"
ContainerLog
| where TimeGenerated > ago(${hours}h)
| where LogEntry startswith "      Bulk applied to "
| extend Ops       = toint(extract("ops=([0-9]+)", 1, LogEntry))
| extend ElapsedMs = tolong(extract("elapsedMs=([0-9]+)", 1, LogEntry))
| where isnotnull(ElapsedMs)
| summarize
    batches   = count(),
    envelopes = sum(Ops),
    p50_ms    = percentile(ElapsedMs, 50),
    p95_ms    = percentile(ElapsedMs, 95),
    p99_ms    = percentile(ElapsedMs, 99),
    max_ms    = max(ElapsedMs),
    avg_ms    = round(avg(ElapsedMs), 1),
    avg_batch = round(avg(Ops), 1)
    by bin(TimeGenerated, 5m)
| order by TimeGenerated asc
"@

Write-Host "=== BulkWriteAsync latency (5-min buckets, last ${hours}h) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$kqlFile" -o table

$overall = Join-Path $tmp "apply-latency-overall.kql"
Set-Content -Path $overall -Encoding UTF8 -Value @"
ContainerLog
| where TimeGenerated > ago(${hours}h)
| where LogEntry startswith "      Bulk applied to "
| extend Ops       = toint(extract("ops=([0-9]+)", 1, LogEntry))
| extend ElapsedMs = tolong(extract("elapsedMs=([0-9]+)", 1, LogEntry))
| where isnotnull(ElapsedMs)
| summarize
    batches   = count(),
    envelopes = sum(Ops),
    p50_ms    = percentile(ElapsedMs, 50),
    p95_ms    = percentile(ElapsedMs, 95),
    p99_ms    = percentile(ElapsedMs, 99),
    max_ms    = max(ElapsedMs),
    avg_ms    = round(avg(ElapsedMs), 1),
    avg_batch = round(avg(Ops), 1)
"@

Write-Host "`n=== BulkWriteAsync latency (overall, last ${hours}h) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$overall" -o table
