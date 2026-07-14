$ws = '<law-workspace-id>'
$tmp = Join-Path $env:TEMP "dwp-kql"
New-Item -ItemType Directory -Path $tmp -Force | Out-Null

$q1 = @'
ContainerLog
| where TimeGenerated between (datetime(2026-07-06T00:00:00Z) .. datetime(2026-07-07T05:30:00Z))
| where LogEntry has "Forwarded"
| summarize forwarded=count(),
            writes=countif(LogEntry has "(Write)"),
            reads=countif(LogEntry has "(Read)")
    by bin(TimeGenerated, 5m)
| where forwarded > 100
| order by TimeGenerated asc
'@
$f1 = Join-Path $tmp "q1.kql"
Set-Content -Path $f1 -Value $q1 -Encoding UTF8

$q2 = @'
ContainerLog
| where TimeGenerated between (datetime(2026-07-06T00:00:00Z) .. datetime(2026-07-07T05:30:00Z))
| where LogEntry startswith "      Bulk applied to "
| extend Ops = toint(extract("ops=([0-9]+)", 1, LogEntry))
| summarize batches=count(), envelopes=sum(Ops)
    by bin(TimeGenerated, 5m)
| where batches > 0
| order by TimeGenerated asc
'@
$f2 = Join-Path $tmp "q2.kql"
Set-Content -Path $f2 -Value $q2 -Encoding UTF8

Write-Host "`n=== Proxy Forwarded per 5m (buckets with >100 events) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$f1" -o table

Write-Host "`n=== Bulk applied per 5m (non-zero buckets) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query "@$f2" -o table
