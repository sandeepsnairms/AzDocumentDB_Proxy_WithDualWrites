$ws = '<law-workspace-id>'
$q = @'
ContainerLog
| where TimeGenerated > ago(6h)
| where LogEntry startswith "      Bulk applied to "
| parse LogEntry with "      Bulk applied to " Coll ": ops=" Ops:int " inserted=" Ins:int " modified=" Mod:int " matched=" Mat:int " upserted=" Ups:int " deleted=" Del:int " errors=" Err:int
| summarize batches=count(), envelopes=sum(Ops), workers=dcount(Computer) by bin(TimeGenerated, 5m)
| order by TimeGenerated asc
'@
az monitor log-analytics query -w $ws --analytics-query $q -o table
