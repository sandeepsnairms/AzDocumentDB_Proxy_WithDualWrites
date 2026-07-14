param(
    [string]$StorageAccount = '<storage-account>',
    [string]$Container = 'dwp-mirror-log'
)

$now = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
Write-Host "now (epoch ms) = $now"
Write-Host ("now UTC        = {0:o}" -f [DateTimeOffset]::FromUnixTimeMilliseconds($now).UtcDateTime)
Write-Host ""

$names = az storage blob list --account-name $StorageAccount --container-name $Container --auth-mode login --num-results 10000 --query "[].name" -o tsv
$total = ($names | Measure-Object).Count
Write-Host "Total blobs in container : $total"

$data = @()
foreach ($n in $names) {
    if ($n -match '/L\d{2}/(\d{13})-\d{10}\.bin$') {
        $data += [long]$Matches[1]
    }
}
$data = $data | Sort-Object
$n = ($data | Measure-Object).Count
Write-Host "Data batch blobs         : $n"
Write-Host ""

if ($n -eq 0) {
    Write-Host "No pending data blobs — worker fully caught up."
    return
}

$ages = @()
foreach ($e in $data) { $ages += ($now - $e) }
$sorted = $ages | Sort-Object
$min = $sorted[0]
$max = $sorted[-1]
$p50 = $sorted[[int]([Math]::Floor($n * 0.50))]
$p95 = $sorted[[int]([Math]::Floor($n * 0.95))]
$p99 = $sorted[[int]([Math]::Floor($n * 0.99))]
$avg = ($sorted | Measure-Object -Average).Average

Write-Host "Pending blob age = now - blob.epochMs (batch-level lag between proxy flush and secondary apply)"
Write-Host ""
Write-Host ("  ms  : min={0}  p50={1}  p95={2}  p99={3}  max={4}  avg={5:N0}" -f $min,$p50,$p95,$p99,$max,$avg)
Write-Host ("  sec : min={0:N2}  p50={1:N2}  p95={2:N2}  p99={3:N2}  max={4:N2}  avg={5:N2}" -f ($min/1000),($p50/1000),($p95/1000),($p99/1000),($max/1000),($avg/1000))
Write-Host ""
Write-Host ("Oldest pending epochMs = {0}  ({1:o})" -f $data[0],    ([DateTimeOffset]::FromUnixTimeMilliseconds($data[0]).UtcDateTime))
Write-Host ("Newest pending epochMs = {0}  ({1:o})" -f $data[-1],   ([DateTimeOffset]::FromUnixTimeMilliseconds($data[-1]).UtcDateTime))

# Per-lane breakdown
Write-Host ""
Write-Host "Per-lane backlog:"
$laneMap = @{}
foreach ($n2 in $names) {
    if ($n2 -match '(R[^/]+/L\d{2})/(\d{13})-\d{10}\.bin$') {
        $lane = $Matches[1]
        if (-not $laneMap.ContainsKey($lane)) { $laneMap[$lane] = @() }
        $laneMap[$lane] += [long]$Matches[2]
    }
}
foreach ($lane in ($laneMap.Keys | Sort-Object)) {
    $arr = $laneMap[$lane] | Sort-Object
    $c = $arr.Count
    $oldestAge = $now - $arr[0]
    $newestAge = $now - $arr[-1]
    Write-Host ("  {0}  count={1,4}  oldestAge={2,7}ms  newestAge={3,7}ms" -f $lane,$c,$oldestAge,$newestAge)
}
