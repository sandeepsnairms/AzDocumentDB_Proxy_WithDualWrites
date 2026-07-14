$ws = '<law-workspace-id>'

# The Locust report says 6/7/2026 5:06:12 pm — 5:21:12 pm.
# Assume local = AEST (UTC+10) -> 2026-07-06T07:06:12Z to 07:21:12Z.
# Also probe UTC interpretation (17:06 UTC) just in case.

# Q-timeline: proxy forwarding activity per 1-min across the whole day, so we can *see* the burst.
$qLine = @"
ContainerLog
| where TimeGenerated between (datetime(2026-07-06T00:00:00Z) .. datetime(2026-07-07T05:30:00Z))
| where LogEntry has 'Forwarded'
| summarize forwarded=count() by bin(TimeGenerated, 5m)
| order by TimeGenerated asc
"@
Write-Host "`n=== Timeline: Proxy 'Forwarded' events per 5m (whole day) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $qLine -o table

# Bulk-applied timeline over same span, so we can align proxy->apply visually.
$qApply = @"
ContainerLog
| where TimeGenerated between (datetime(2026-07-06T00:00:00Z) .. datetime(2026-07-07T05:30:00Z))
| where LogEntry startswith '      Bulk applied to '
| summarize batches=count(), envelopes=sum(toint(extract('ops=(\d+)', 1, LogEntry))) by bin(TimeGenerated, 5m)
| order by TimeGenerated asc
"@
Write-Host "`n=== Timeline: Bulk applied per 5m (whole day) ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $qApply -o table

# Focus on AEST hypothesis: 07:06-07:21 UTC on 06-Jul-2026
$qAEST = @"
ContainerLog
| where TimeGenerated between (datetime(2026-07-06T07:00:00Z) .. datetime(2026-07-06T07:30:00Z))
| summarize entries=count(), forwarded=countif(LogEntry has 'Forwarded'), applied=countif(LogEntry startswith '      Bulk applied to '), errors=countif(LogEntry has_any('fail','error','ERROR','warn','transient','timeout')) by bin(TimeGenerated,1m), Computer
| order by TimeGenerated asc
"@
Write-Host "`n=== Detail: AEST hypothesis window 07:00-07:30 UTC / per 1m per pod ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $qAEST -o table

# Focus on UTC hypothesis: 17:06-17:21 UTC on 06-Jul-2026
$qUTC = @"
ContainerLog
| where TimeGenerated between (datetime(2026-07-06T17:00:00Z) .. datetime(2026-07-06T17:30:00Z))
| summarize entries=count(), forwarded=countif(LogEntry has 'Forwarded'), applied=countif(LogEntry startswith '      Bulk applied to '), errors=countif(LogEntry has_any('fail','error','ERROR','warn','transient','timeout')) by bin(TimeGenerated,1m), Computer
| order by TimeGenerated asc
"@
Write-Host "`n=== Detail: UTC hypothesis window 17:00-17:30 UTC / per 1m per pod ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $qUTC -o table
