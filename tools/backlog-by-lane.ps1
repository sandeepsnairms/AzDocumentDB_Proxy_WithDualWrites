param(
    [string]$StorageAccount = '<storage-account>',
    [string]$Container = 'dwp-mirror-log'
)
$now = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
Write-Host ("now UTC = {0:o}" -f [DateTimeOffset]::FromUnixTimeMilliseconds($now).UtcDateTime)

$jmes = "[?ends_with(name, '.bin')].name"
$json  = az storage blob list --account-name $StorageAccount --container-name $Container --auth-mode login --num-results * --query $jmes -o json 2>$null
$names = $json | ConvertFrom-Json
Write-Host "`nTotal data blobs: $($names.Count)"

$byLane = @{}
foreach ($n in $names) {
    if ($n -match '(R[^/]+/L\d{2})/(\d{13})-\d{10}\.bin$') {
        $lane = $Matches[1]; $ep = [long]$Matches[2]
        if (-not $byLane.ContainsKey($lane)) { $byLane[$lane] = New-Object System.Collections.Generic.List[long] }
        [void]$byLane[$lane].Add($ep)
    }
}

"`n{0,-55} {1,8} {2,15} {3,15}" -f "Lane","Count","OldestAge(s)","NewestAge(s)" | Write-Host
foreach ($k in ($byLane.Keys | Sort-Object)) {
    $arr = $byLane[$k].ToArray() | Sort-Object
    $c = $arr.Count
    $oldAgeSec = ($now - $arr[0]) / 1000.0
    $newAgeSec = ($now - $arr[-1]) / 1000.0
    "{0,-55} {1,8} {2,15:N1} {3,15:N1}" -f $k,$c,$oldAgeSec,$newAgeSec | Write-Host
}
