$ws = '<law-workspace-id>'

# Q3: Batch applied summary
$q3 = "ContainerLog | where TimeGenerated > ago(6h) | where LogEntry has 'Batch applied' | parse LogEntry with '      Batch applied: total=' Total:int ' dlq-class=' DlqClass:int * | summarize batches=count(), envelopes=sum(Total), dlq=sum(DlqClass) by bin(TimeGenerated, 15m) | order by TimeGenerated asc"

# Q4: Look at the biggest / lowest 5 apply intervals to confirm sustained rate
$q4 = "ContainerLog | where TimeGenerated > ago(6h) | where LogEntry startswith '      Bulk applied to ' | summarize c=count() by bin(TimeGenerated, 1m) | summarize min=min(c), p50=percentile(c,50), avg=avg(c), max=max(c)"

# Q5: Any worker-side errors / warnings in the last 6h
$q5 = "ContainerLog | where TimeGenerated > ago(6h) | where LogEntry has_any ('fail', 'error', 'ERROR', 'warn', 'transient', 'timeout', 'DLQ', 'poison') | summarize c=count() by tostring(substring(LogEntry,0,80)) | order by c desc | take 20"

# Q6: Proxy-side mirror flush signals (SessionLoop) — anything with EnqueuedAt or spill?
$q6 = "ContainerLog | where TimeGenerated > ago(6h) | where LogEntry has_any ('MirrorEnvelope', 'EnqueuedAt', 'Spill', 'BlobLaneWriter', 'flushed lane') | summarize c=count() by tostring(substring(LogEntry,0,80)) | order by c desc | take 20"

Write-Host "`n=== Q3: Batch applied per 15m ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $q3 -o table

Write-Host "`n=== Q4: Bulk-apply rate distribution per 1-min bucket ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $q4 -o table

Write-Host "`n=== Q5: Errors / warnings / transient ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $q5 -o table

Write-Host "`n=== Q6: Proxy-side mirror-flush signals ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $q6 -o table
