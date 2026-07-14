using System.Diagnostics;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Mirror.Blob;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.BlobLogPoc;

/// <summary>
/// Each scenario asserts ONE design claim end-to-end. All scenarios share the same container;
/// each one runs <see cref="BlobLogClient.WipeAsync"/> at start so they're independent.
/// </summary>
public sealed class Scenarios
{
    private readonly BlobLogClient _log;
    private readonly ILoggerFactory _lf;
    private readonly ILogger<Scenarios> _logger;

    public Scenarios(BlobLogClient log, ILoggerFactory lf)
    {
        _log = log;
        _lf = lf;
        _logger = lf.CreateLogger<Scenarios>();
    }

    public async Task<bool> RunAllAsync(CancellationToken ct)
    {
        bool ok = true;
        ok &= await OrderingWithinLaneAsync(ct);
        ok &= await MultiLaneFanoutAsync(ct);
        ok &= await CrashAndTakeoverAsync(ct);
        ok &= await OptimeConvergenceAsync(ct);
        ok &= await HighVolumeAsync(ct);
        ok &= await LifecycleAsync(ct);
        return ok;
    }

    // ----- 1. Ordering within a lane -----
    public async Task<bool> OrderingWithinLaneAsync(CancellationToken ct)
    {
        const int N = 10_000;
        Banner("ordering-within-lane",
            $"Single replica, single _id => lane L. {N} sequential updates. " +
            "Verify final value = last optime's value, and no skipped applies.");
        await _log.WipeAsync(ct);

        InMemorySecondary secondary = new();
        ClusterClock clock = new();
        await using Replica r = new("001", _log, secondary, laneCount: 4,
            batchSize: 200, flushInterval: TimeSpan.FromMilliseconds(50), _lf);
        r.StartReaders(TimeSpan.FromMilliseconds(100));

        string id = "doc-A";
        r.Submit(EnvelopeFactory.Make(id, clock.Next(), "insert", "v0", r.Id));
        for (int i = 1; i < N; i++)
        {
            r.Submit(EnvelopeFactory.Make(id, clock.Next(), "update", $"v{i}", r.Id));
        }
        await r.FlushWritersAsync();
        await WaitForAppliedAsync(() => secondary.Applies, N, TimeSpan.FromSeconds(30), ct);

        Doc? final = secondary.Get(id);
        bool ok = final is { Value: var v, Optime: var t } &&
                  v == $"v{N - 1}" && t == N &&
                  secondary.Applies == N &&
                  secondary.IdempotentReplays == 0 &&
                  secondary.TargetMissing == 0;
        return Verdict("ordering-within-lane", ok, $"final value={final?.Value} optime={final?.Optime} applies={secondary.Applies}");
    }

    // ----- 2. Multi-lane fan-out -----
    public async Task<bool> MultiLaneFanoutAsync(CancellationToken ct)
    {
        const int laneCount = 16;
        const int idsPerLane = 100;
        const int writesPerId = 50;
        Banner("multi-lane-fanout",
            $"Single replica, {laneCount} lanes, {idsPerLane * writesPerId * laneCount} envelopes across {idsPerLane * laneCount} _ids. " +
            "Verify all envelopes land, no TargetMissing.");
        await _log.WipeAsync(ct);

        InMemorySecondary secondary = new();
        ClusterClock clock = new();
        await using Replica r = new("002", _log, secondary, laneCount,
            batchSize: 200, flushInterval: TimeSpan.FromMilliseconds(50), _lf);
        r.StartReaders(TimeSpan.FromMilliseconds(100));

        Dictionary<int, List<string>> perLane = new();
        int idCounter = 0;
        while (perLane.Values.Sum(v => v.Count) < idsPerLane * laneCount)
        {
            string candidate = $"id-{idCounter++}";
            int lane = BlobLaneHasher.LaneFor(new BsonString(candidate), laneCount);
            if (!perLane.TryGetValue(lane, out List<string>? list))
            {
                perLane[lane] = list = new List<string>();
            }
            if (list.Count < idsPerLane) list.Add(candidate);
        }
        List<string> ids = perLane.Values.SelectMany(v => v).ToList();

        foreach (string id in ids)
        {
            r.Submit(EnvelopeFactory.Make(id, clock.Next(), "insert", "v0", r.Id));
        }
        for (int w = 1; w < writesPerId; w++)
        {
            foreach (string id in ids)
            {
                r.Submit(EnvelopeFactory.Make(id, clock.Next(), "update", $"v{w}", r.Id));
            }
        }
        long total = (long)ids.Count * writesPerId;
        await r.FlushWritersAsync();
        await WaitForAppliedAsync(() => secondary.Applies, total, TimeSpan.FromSeconds(60), ct);

        bool ok = secondary.Applies == total &&
                  secondary.TargetMissing == 0 &&
                  secondary.DocCount == ids.Count;
        return Verdict("multi-lane-fanout", ok,
            $"applies={secondary.Applies}/{total} docs={secondary.DocCount}/{ids.Count} targetMissing={secondary.TargetMissing}");
    }

    // ----- 3. Crash + folder takeover via lease -----
    public async Task<bool> CrashAndTakeoverAsync(CancellationToken ct)
    {
        const int N = 5_000;
        Banner("crash-and-takeover",
            $"Replica A writes & drains 50% of {N} envelopes, then 'crashes'. Survivor B leases " +
            "A's folder and drains the remainder. Verify final state and no data loss.");
        await _log.WipeAsync(ct);

        InMemorySecondary secondary = new();
        ClusterClock clock = new();
        Replica r1 = new("A01", _log, secondary, laneCount: 4,
            batchSize: 100, flushInterval: TimeSpan.FromMilliseconds(30), _lf);
        r1.StartReaders(TimeSpan.FromMilliseconds(50));

        await using BlobLeaseManager? leaseA = await BlobLeaseManager.TryAcquireAsync(
            _log.Container, r1.Folder, TimeSpan.FromSeconds(15), _logger, ct);
        if (leaseA is null)
        {
            return Verdict("crash-and-takeover", false, "could not acquire initial lease on A");
        }

        for (int i = 0; i < N; i++)
        {
            string id = $"id-{i % 200}";
            r1.Submit(EnvelopeFactory.Make(id, clock.Next(), i < 200 ? "insert" : "update", $"v-{i}", r1.Id));
        }
        await WaitForAtLeastAsync(() => secondary.Applies, N / 2, TimeSpan.FromSeconds(15), ct);
        long appliedBeforeCrash = secondary.Applies;
        _logger.LogInformation("Crashing A after {Applied} applies", appliedBeforeCrash);

        await r1.SimulateCrashAsync();
        await leaseA.DisposeAsync();
        await r1.FlushWritersAsync();

        await using BlobLeaseManager? leaseB = await BlobLeaseManager.TryAcquireAsync(
            _log.Container, r1.Folder, TimeSpan.FromSeconds(15), _logger, ct);
        if (leaseB is null)
        {
            await r1.DisposeAsync();
            return Verdict("crash-and-takeover", false, "B could not lease A's folder");
        }
        BlobLaneReader[] takeoverReaders = Enumerable.Range(0, r1.LaneCount)
            .Select(l => new BlobLaneReader(_log, r1.Folder, l, secondary.ApplyBatchAsync, _lf.CreateLogger<BlobLaneReader>()))
            .ToArray();
        foreach (BlobLaneReader rdr in takeoverReaders) await rdr.DrainOnceAsync(ct);

        long totalEnqueued = r1.TotalEnvelopesQueued();
        long totalApplied = secondary.Applies + secondary.IdempotentReplays;

        bool ok = totalApplied == totalEnqueued && secondary.TargetMissing == 0;
        await r1.DisposeAsync();
        return Verdict("crash-and-takeover", ok,
            $"enqueued={totalEnqueued} applied={secondary.Applies} replays={secondary.IdempotentReplays} missing={secondary.TargetMissing}");
    }

    // ----- 4. Optime convergence on out-of-order drain -----
    public async Task<bool> OptimeConvergenceAsync(CancellationToken ct)
    {
        Banner("optime-convergence",
            "_id 'X' pinned to A. A applies 25 envs, then crashes mid-batch (envs 26..50 left on A's folder). " +
            "Client reconnects on B. B writes envs 51..100 and applies them (X has optime=100). " +
            "A's orphaned tail is drained LAST. Verify final state still optime=100 + correct value, " +
            "and the 25 stale envs report as IdempotentReplay (NOT corruption).");
        await _log.WipeAsync(ct);

        InMemorySecondary secondary = new();
        ClusterClock clock = new();
        const string id = "X";

        Replica a = new("A02", _log, secondary, laneCount: 4,
            batchSize: 50, flushInterval: TimeSpan.FromMilliseconds(20), _lf);
        a.StartReaders(TimeSpan.FromMilliseconds(30));
        a.Submit(EnvelopeFactory.Make(id, clock.Next(), "insert", "v0", a.Id));
        for (int i = 1; i <= 25; i++)
            a.Submit(EnvelopeFactory.Make(id, clock.Next(), "update", $"a-v{i}", a.Id));
        await WaitForAtLeastAsync(() => secondary.Applies, 26, TimeSpan.FromSeconds(15), ct);

        await a.SimulateCrashAsync();
        for (int i = 26; i <= 50; i++)
            a.Submit(EnvelopeFactory.Make(id, clock.Next(), "update", $"a-v{i}", a.Id));
        await a.FlushWritersAsync();

        await using Replica b = new("B02", _log, secondary, laneCount: 4,
            batchSize: 50, flushInterval: TimeSpan.FromMilliseconds(20), _lf);
        b.StartReaders(TimeSpan.FromMilliseconds(30));
        for (int i = 51; i <= 100; i++)
            b.Submit(EnvelopeFactory.Make(id, clock.Next(), "update", $"b-v{i}", b.Id));
        await b.FlushWritersAsync();
        await WaitForAtLeastAsync(() => secondary.Get(id)?.Optime ?? 0, 101, TimeSpan.FromSeconds(15), ct);

        Doc? mid = secondary.Get(id);
        _logger.LogInformation("After B drain: optime={Optime} value={Value} applies={A} replays={R}",
            mid?.Optime, mid?.Value, secondary.Applies, secondary.IdempotentReplays);

        BlobLaneReader[] aReaders = Enumerable.Range(0, a.LaneCount)
            .Select(l => new BlobLaneReader(_log, a.Folder, l, secondary.ApplyBatchAsync, _lf.CreateLogger<BlobLaneReader>()))
            .ToArray();
        long staleReplaysBefore = secondary.IdempotentReplays;
        foreach (BlobLaneReader rdr in aReaders) await rdr.DrainOnceAsync(ct);
        long staleReplaysAfter = secondary.IdempotentReplays;
        long stalesObserved = staleReplaysAfter - staleReplaysBefore;

        Doc? final = secondary.Get(id);
        bool ok = final is { Value: "b-v100", Optime: 101, Deleted: false } &&
                  stalesObserved == 25 &&
                  secondary.TargetMissing == 0;

        await a.DisposeAsync();
        return Verdict("optime-convergence", ok,
            $"final.value={final?.Value} final.optime={final?.Optime} stale-replays-from-A-tail={stalesObserved}/25");
    }

    // ----- 5. High-volume sustained writes -----
    public async Task<bool> HighVolumeAsync(CancellationToken ct)
    {
        const int laneCount = 16;
        const int writersConcurrency = 8;
        const int targetEnvelopes = 200_000;
        const int distinctIds = 5_000;
        Banner("high-volume",
            $"{laneCount} lanes, {writersConcurrency} concurrent producers, {targetEnvelopes} envelopes. " +
            "Measure end-to-end throughput.");
        await _log.WipeAsync(ct);

        InMemorySecondary secondary = new();
        ClusterClock clock = new();
        await using Replica r = new("H01", _log, secondary, laneCount,
            batchSize: 500, flushInterval: TimeSpan.FromMilliseconds(50), _lf);
        r.StartReaders(TimeSpan.FromMilliseconds(50));

        for (int i = 0; i < distinctIds; i++)
        {
            r.Submit(EnvelopeFactory.Make($"hv-{i}", clock.Next(), "insert", "seed", r.Id));
        }

        Stopwatch sw = Stopwatch.StartNew();
        Task[] producers = new Task[writersConcurrency];
        int perProducer = (targetEnvelopes - distinctIds) / writersConcurrency;
        for (int p = 0; p < writersConcurrency; p++)
        {
            int producerId = p;
            producers[p] = Task.Run(() =>
            {
                for (int i = 0; i < perProducer; i++)
                {
                    string id = $"hv-{(producerId * perProducer + i) % distinctIds}";
                    r.Submit(EnvelopeFactory.Make(id, clock.Next(), "update", "x", r.Id));
                }
            }, ct);
        }
        await Task.WhenAll(producers);
        sw.Stop();
        TimeSpan produceElapsed = sw.Elapsed;

        await r.FlushWritersAsync();
        Stopwatch drain = Stopwatch.StartNew();
        await WaitForAppliedAsync(() => secondary.Applies + secondary.IdempotentReplays + secondary.TargetMissing,
            r.TotalEnvelopesQueued(), TimeSpan.FromSeconds(120), ct);
        drain.Stop();

        long produced = r.TotalEnvelopesQueued();
        long applied = secondary.Applies + secondary.IdempotentReplays + secondary.TargetMissing;
        double produceRate = produced / produceElapsed.TotalSeconds;
        double drainRate = applied / (produceElapsed + drain.Elapsed).TotalSeconds;
        bool ok = applied == produced && secondary.TargetMissing == 0;

        return Verdict("high-volume", ok,
            $"produced={produced} produce_rate={produceRate:N0}/s end_to_end_rate={drainRate:N0}/s " +
            $"blobs={r.TotalBlobsWritten()} drain_tail={drain.Elapsed.TotalSeconds:F1}s");
    }

    // ----- 6. Lifecycle (delete-after-apply) -----
    public async Task<bool> LifecycleAsync(CancellationToken ct)
    {
        const int N = 2_000;
        Banner("lifecycle",
            $"Reader deletes blobs after applying. {N} envelopes. " +
            "After full drain, blob count in the folder should equal only the markers (_lease, _checkpoint*).");
        await _log.WipeAsync(ct);

        InMemorySecondary secondary = new();
        ClusterClock clock = new();
        await using Replica r = new("L01", _log, secondary, laneCount: 4,
            batchSize: 100, flushInterval: TimeSpan.FromMilliseconds(20), _lf,
            readersDeleteAfterApply: true);
        r.StartReaders(TimeSpan.FromMilliseconds(50));

        for (int i = 0; i < N; i++)
        {
            string id = $"lc-{i % 100}";
            r.Submit(EnvelopeFactory.Make(id, clock.Next(), i < 100 ? "insert" : "update", "x", r.Id));
        }
        await r.FlushWritersAsync();
        await WaitForAppliedAsync(() => secondary.Applies, N, TimeSpan.FromSeconds(60), ct);
        await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

        long total = await _log.CountBlobsAsync($"{r.Folder}/", ct);
        bool ok = secondary.Applies == N && total <= r.LaneCount + 1;
        return Verdict("lifecycle", ok,
            $"applies={secondary.Applies}/{N} residual_blobs={total} expected≤{r.LaneCount + 1}");
    }

    // ---------- Helpers ----------

    private void Banner(string name, string body)
    {
        _logger.LogInformation("\n=== [{Name}] {Body}", name, body);
    }

    private bool Verdict(string name, bool ok, string detail)
    {
        if (ok) _logger.LogInformation("PASS [{Name}] {Detail}", name, detail);
        else _logger.LogError("FAIL [{Name}] {Detail}", name, detail);
        return ok;
    }

    private static async Task WaitForAppliedAsync(Func<long> read, long target, TimeSpan timeout, CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (read() >= target) return;
            await Task.Delay(50, ct);
        }
    }

    private static async Task WaitForAtLeastAsync(Func<long> read, long target, TimeSpan timeout, CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (read() >= target) return;
            await Task.Delay(20, ct);
        }
    }
}
