param(
    [int]$Hours = 6
)

$ws = '<law-workspace-id>'

# 1) Apply throughput per 5-min bucket (workers writing to secondary)
$q1 = "ContainerLog | where TimeGenerated > ago(${Hours}h) | where LogEntry startswith '      Bulk applied to ' | parse LogEntry with '      Bulk applied to ' Coll ': ops=' Ops:int ' inserted=' Ins:int ' modified=' Mod:int ' matched=' Mat:int ' upserted=' Ups:int ' deleted=' Del:int ' errors=' Err:int | summarize batches=count(), envelopes=sum(Ops), inserted=sum(Ins), modified=sum(Mod), workers=dcount(Computer) by bin(TimeGenerated, 5m) | order by TimeGenerated asc"

# 2) Which lanes/folders are being leased by which worker
$q2 = "ContainerLog | where TimeGenerated > ago(${Hours}h) | where LogEntry has 'Leased folder' | parse LogEntry with * 'Leased folder ' Folder:string ' — starting reader pool' * | summarize firstSeen=min(TimeGenerated), lastSeen=max(TimeGenerated), count() by Folder, Computer | order by lastSeen desc"

# 3) Batch summary lines (throw/dlq/success)
$q3 = "ContainerLog | where TimeGenerated > ago(${Hours}h) | where LogEntry has 'Batch applied' | parse LogEntry with '      Batch applied: total=' Total:int ' dlq-class=' DlqClass:int * | summarize batches=count(), envelopes=sum(Total), dlq=sum(DlqClass) by bin(TimeGenerated, 5m), Computer | order by TimeGenerated asc"

Write-Host "`n=== Q1: Apply throughput (Bulk applied) per 5m ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $q1 -o table

Write-Host "`n=== Q2: Folder leases ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $q2 -o table

Write-Host "`n=== Q3: Batch summary per 5m per worker ===" -ForegroundColor Cyan
az monitor log-analytics query -w $ws --analytics-query $q3 -o table
