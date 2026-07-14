$ErrorActionPreference = 'Stop'
$Rg = '<resource-group>'
$Phase = if ($args.Count -gt 0) { $args[0] } else { 'sink' }
$names = switch ($Phase) {
  'sink'  { @('dwp-blobload-sink-r0','dwp-blobload-sink-r1') }
  'drain' { @('dwp-blobload-drain-r0','dwp-blobload-drain-r1') }
  default { @($Phase) }
}
foreach ($n in $names) {
  $status = az container show -g $Rg -n $n --query "{state:containers[0].instanceView.currentState.state,exitCode:containers[0].instanceView.currentState.exitCode,start:containers[0].instanceView.currentState.startTime}" -o json | ConvertFrom-Json
  Write-Host "=== $n state=$($status.state) exitCode=$($status.exitCode) start=$($status.start) ==="
  az container logs -g $Rg -n $n 2>$null | Select-Object -Last 6
  Write-Host ''
}
