<#
.SYNOPSIS
Measures per-op latency (avg / p50 / p95 / p99) for reads and writes both
DIRECT to the primary Mongo and THROUGH the proxy, and reports the delta
introduced by the proxy layer.

.DESCRIPTION
Runs a single mongosh session in a throwaway container holding TWO Mongo
handles (direct and proxy) and INTERLEAVES the timed calls so JIT warmup,
GC pauses, WSL/Docker network jitter, and scheduling noise apply equally
to both configurations. Sequential runs are dominated by such noise at
localhost scale; interleaving isolates the true proxy hop cost.

Workload:
  1. warmup:   $Warmup insertOne + $Warmup findOne against BOTH endpoints
  2. inserts:  $N iterations, each times one direct + one proxy insert
               (order alternates every iteration)
  3. finds:    $N iterations, same interleave pattern against the ids from
               step 2

Timing: process.hrtime.bigint() (nanosecond resolution) inside mongosh.

.PARAMETER N
Timed iterations per op-kind. Each iteration exercises BOTH endpoints. Default 2000.

.PARAMETER Warmup
Warmup iterations per endpoint per op-kind. Default 200.

.PARAMETER DocSize
Approximate BSON payload size in bytes. Default 256.

.EXAMPLE
  ./bench-latency.ps1
  ./bench-latency.ps1 -N 5000 -DocSize 1024
#>

[CmdletBinding()]
param(
  [int]$N       = 2000,
  [int]$Warmup  = 200,
  [int]$DocSize = 256
)

$ErrorActionPreference = 'Stop'

$runId = [Guid]::NewGuid().ToString('N').Substring(0,8)
$db    = "bench_$runId"

Write-Host "Latency bench  runId=$runId  N=$N  warmup=$Warmup  docSize~${DocSize}B" -ForegroundColor Cyan
Write-Host "  Interleaved: each iteration times one direct op then one proxy op." -ForegroundColor DarkGray
Write-Host ""

# Sacrificial initial URI for mongosh — the script opens its own two clients.
$initUri = 'mongodb://host.docker.internal:27018/?directConnection=true'

$script = @"
(function () {
  var N = $N, W = $Warmup, SIZE = $DocSize;
  var directCli = new Mongo('mongodb://host.docker.internal:27018/?directConnection=true');
  var proxyCli  = new Mongo('mongodb://host.docker.internal:27017/?directConnection=true');
  var directColl = directCli.getDB('$db').getCollection('direct');
  var proxyColl  = proxyCli.getDB('$db').getCollection('proxy');
  directColl.drop();
  proxyColl.drop();
  var pad = 'x'.repeat(Math.max(1, SIZE - 32));

  function pctl(sorted, p) {
    if (sorted.length === 0) return 0;
    var idx = Math.min(sorted.length - 1, Math.floor(sorted.length * p));
    return sorted[idx];
  }
  function stats(arr) {
    arr.sort(function (a, b) { return a - b; });
    var sum = 0; for (var i = 0; i < arr.length; i++) sum += arr[i];
    return {
      count: arr.length,
      avg_us: sum / arr.length / 1000,
      p50_us: pctl(arr, 0.50) / 1000,
      p95_us: pctl(arr, 0.95) / 1000,
      p99_us: pctl(arr, 0.99) / 1000,
      min_us: arr[0] / 1000,
      max_us: arr[arr.length - 1] / 1000
    };
  }

  // warmup: prime both connections + JIT
  for (var i = 0; i < W; i++) {
    directColl.insertOne({ _id: 'wd' + i, k: 'warm', p: pad });
    proxyColl.insertOne({  _id: 'wp' + i, k: 'warm', p: pad });
    directColl.findOne({ _id: 'wd' + i });
    proxyColl.findOne({  _id: 'wp' + i });
  }

  // timed inserts, interleaved, order alternates
  var d_ins = new Array(N);
  var p_ins = new Array(N);
  for (var i = 0; i < N; i++) {
    var t0, t1;
    if (i % 2 === 0) {
      t0 = process.hrtime.bigint();
      directColl.insertOne({ _id: 'd' + i, k: 't', p: pad });
      t1 = process.hrtime.bigint();
      d_ins[i] = Number(t1 - t0);
      t0 = process.hrtime.bigint();
      proxyColl.insertOne({ _id: 'p' + i, k: 't', p: pad });
      t1 = process.hrtime.bigint();
      p_ins[i] = Number(t1 - t0);
    } else {
      t0 = process.hrtime.bigint();
      proxyColl.insertOne({ _id: 'p' + i, k: 't', p: pad });
      t1 = process.hrtime.bigint();
      p_ins[i] = Number(t1 - t0);
      t0 = process.hrtime.bigint();
      directColl.insertOne({ _id: 'd' + i, k: 't', p: pad });
      t1 = process.hrtime.bigint();
      d_ins[i] = Number(t1 - t0);
    }
  }

  // timed finds, same interleave pattern
  var d_fnd = new Array(N);
  var p_fnd = new Array(N);
  for (var i = 0; i < N; i++) {
    var t0, t1;
    if (i % 2 === 0) {
      t0 = process.hrtime.bigint();
      directColl.findOne({ _id: 'd' + i });
      t1 = process.hrtime.bigint();
      d_fnd[i] = Number(t1 - t0);
      t0 = process.hrtime.bigint();
      proxyColl.findOne({ _id: 'p' + i });
      t1 = process.hrtime.bigint();
      p_fnd[i] = Number(t1 - t0);
    } else {
      t0 = process.hrtime.bigint();
      proxyColl.findOne({ _id: 'p' + i });
      t1 = process.hrtime.bigint();
      p_fnd[i] = Number(t1 - t0);
      t0 = process.hrtime.bigint();
      directColl.findOne({ _id: 'd' + i });
      t1 = process.hrtime.bigint();
      d_fnd[i] = Number(t1 - t0);
    }
  }

  var out = {
    insert_direct: stats(d_ins),
    insert_proxy:  stats(p_ins),
    find_direct:   stats(d_fnd),
    find_proxy:    stats(p_fnd)
  };
  print('BENCH_JSON_START' + JSON.stringify(out) + 'BENCH_JSON_END');
})();
"@

Write-Host "Running interleaved bench in mongosh (throwaway container) ..." -ForegroundColor Cyan
$raw = docker run --rm --add-host=host.docker.internal:host-gateway mongo:7 `
  mongosh --quiet $initUri --eval $script 2>&1
if ($LASTEXITCODE -ne 0) {
  Write-Host $raw -ForegroundColor Red
  throw "mongosh failed"
}
$text = ($raw | Out-String)
if ($text -notmatch 'BENCH_JSON_START(?<j>\{.*\})BENCH_JSON_END') {
  Write-Host $text -ForegroundColor Red
  throw "Could not parse BENCH_JSON from output"
}
$r = $Matches['j'] | ConvertFrom-Json

function Format-Row {
  param([string]$Op, [string]$Kind, $S)
  '{0,-8} {1,-8} {2,10:N1} {3,10:N1} {4,10:N1} {5,10:N1} {6,10:N1} {7,10:N1}' -f `
    $Op, $Kind, $S.avg_us, $S.p50_us, $S.p95_us, $S.p99_us, $S.min_us, $S.max_us
}

Write-Host ""
Write-Host "Per-op latency (microseconds)" -ForegroundColor Green
'{0,-8} {1,-8} {2,10} {3,10} {4,10} {5,10} {6,10} {7,10}' -f 'op','path','avg','p50','p95','p99','min','max' | Write-Host
'-' * 84 | Write-Host
Format-Row 'insert' 'direct' $r.insert_direct | Write-Host
Format-Row 'insert' 'proxy'  $r.insert_proxy  | Write-Host
Format-Row 'find'   'direct' $r.find_direct   | Write-Host
Format-Row 'find'   'proxy'  $r.find_proxy    | Write-Host

function Delta { param($a, $b) return @{ abs_us = $b - $a; pct = if ($a -gt 0) { 100.0 * ($b - $a) / $a } else { 0 } } }
function Format-Delta { param($d)
  $s  = if ($d.abs_us -ge 0) { '+' } else { '' }
  $ps = if ($d.pct    -ge 0) { '+' } else { '' }
  return ('{0}{1:N1} us ({2}{3:N1}%)' -f $s, $d.abs_us, $ps, $d.pct)
}

$insAvg = Delta $r.insert_direct.avg_us $r.insert_proxy.avg_us
$insP50 = Delta $r.insert_direct.p50_us $r.insert_proxy.p50_us
$insP95 = Delta $r.insert_direct.p95_us $r.insert_proxy.p95_us
$insP99 = Delta $r.insert_direct.p99_us $r.insert_proxy.p99_us
$fndAvg = Delta $r.find_direct.avg_us   $r.find_proxy.avg_us
$fndP50 = Delta $r.find_direct.p50_us   $r.find_proxy.p50_us
$fndP95 = Delta $r.find_direct.p95_us   $r.find_proxy.p95_us
$fndP99 = Delta $r.find_direct.p99_us   $r.find_proxy.p99_us

Write-Host ""
Write-Host "Overhead added by proxy (interleaved)" -ForegroundColor Green
'{0,-8} {1,-8} {2,12} {3,12} {4,26}' -f 'op','metric','direct_us','proxy_us','delta' | Write-Host
'-' * 72 | Write-Host
'{0,-8} {1,-8} {2,12:N1} {3,12:N1} {4,26}' -f 'insert','avg',$r.insert_direct.avg_us,$r.insert_proxy.avg_us,(Format-Delta $insAvg) | Write-Host
'{0,-8} {1,-8} {2,12:N1} {3,12:N1} {4,26}' -f 'insert','p50',$r.insert_direct.p50_us,$r.insert_proxy.p50_us,(Format-Delta $insP50) | Write-Host
'{0,-8} {1,-8} {2,12:N1} {3,12:N1} {4,26}' -f 'insert','p95',$r.insert_direct.p95_us,$r.insert_proxy.p95_us,(Format-Delta $insP95) | Write-Host
'{0,-8} {1,-8} {2,12:N1} {3,12:N1} {4,26}' -f 'insert','p99',$r.insert_direct.p99_us,$r.insert_proxy.p99_us,(Format-Delta $insP99) | Write-Host
'{0,-8} {1,-8} {2,12:N1} {3,12:N1} {4,26}' -f 'find',  'avg',$r.find_direct.avg_us,  $r.find_proxy.avg_us,  (Format-Delta $fndAvg) | Write-Host
'{0,-8} {1,-8} {2,12:N1} {3,12:N1} {4,26}' -f 'find',  'p50',$r.find_direct.p50_us,  $r.find_proxy.p50_us,  (Format-Delta $fndP50) | Write-Host
'{0,-8} {1,-8} {2,12:N1} {3,12:N1} {4,26}' -f 'find',  'p95',$r.find_direct.p95_us,  $r.find_proxy.p95_us,  (Format-Delta $fndP95) | Write-Host
'{0,-8} {1,-8} {2,12:N1} {3,12:N1} {4,26}' -f 'find',  'p99',$r.find_direct.p99_us,  $r.find_proxy.p99_us,  (Format-Delta $fndP99) | Write-Host

Write-Host ""
Write-Host "Notes:" -ForegroundColor DarkGray
Write-Host "  - Interleaved: each iteration times one direct op then one proxy op, order alternates." -ForegroundColor DarkGray
Write-Host "  - Absolute numbers include mongosh + Node driver overhead; the DELTA isolates the proxy hop." -ForegroundColor DarkGray
Write-Host "  - 'find' delta ~ pure proxy hop (TCP accept + wire parse + forward)." -ForegroundColor DarkGray
Write-Host "  - 'insert' delta ~ proxy hop + mirror-tee (blob-log enqueue), inline before reply is released." -ForegroundColor DarkGray
