using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Mirror.Blob;
using Microsoft.Extensions.Logging;

namespace AzDocDBProxy_DualWrt.BlobLogPoc;

/// <summary>
/// Models one ACA replica. Owns a fixed pool of <see cref="BlobLaneWriter"/>s (one per lane)
/// and a matching pool of <see cref="BlobLaneReader"/>s draining its own folder. The reader
/// pool can be stopped independently (simulating a crashed replica whose writes are still
/// on disk but nobody is reading) via <see cref="SimulateCrashAsync"/>.
/// </summary>
public sealed class Replica : IAsyncDisposable
{
    public string Id { get; }
    public string Folder => BlobLogPaths.ReplicaFolder(Id);

    private readonly BlobLogClient _log;
    private readonly InMemorySecondary _secondary;
    private readonly ILogger _logger;
    private readonly BlobLaneWriter[] _writers;
    private readonly BlobLaneReader[] _readers;
    private readonly CancellationTokenSource _readerCts = new();
    private Task? _readerLoop;

    public int LaneCount => _writers.Length;

    public Replica(string id, BlobLogClient log, InMemorySecondary secondary,
        int laneCount, int batchSize, TimeSpan flushInterval,
        ILoggerFactory loggerFactory, bool readersDeleteAfterApply = false)
    {
        Id = id;
        _log = log;
        _secondary = secondary;
        _logger = loggerFactory.CreateLogger<Replica>();
        _writers = new BlobLaneWriter[laneCount];
        _readers = new BlobLaneReader[laneCount];
        ILogger<BlobLaneWriter> wLog = loggerFactory.CreateLogger<BlobLaneWriter>();
        ILogger<BlobLaneReader> rLog = loggerFactory.CreateLogger<BlobLaneReader>();
        for (int i = 0; i < laneCount; i++)
        {
            _writers[i] = new BlobLaneWriter(log, Folder, i, batchSize, flushInterval, wLog);
            _readers[i] = new BlobLaneReader(log, Folder, i, secondary.ApplyBatchAsync, rLog, readersDeleteAfterApply);
        }
    }

    public void Submit(MirrorEnvelope env)
    {
        int lane = BlobLaneHasher.LaneFor(env.DocumentKey!["_id"], LaneCount);
        _writers[lane].Enqueue(env);
    }

    public void StartReaders(TimeSpan pollInterval)
    {
        _readerLoop = Task.Run(async () =>
        {
            Task[] all = _readers.Select(r => r.DrainUntilCancelledAsync(pollInterval, _readerCts.Token)).ToArray();
            await Task.WhenAll(all);
        });
    }

    /// <summary>Simulate replica death: stop reading. Writers are flushed via <see cref="FlushWritersAsync"/>.</summary>
    public async Task SimulateCrashAsync()
    {
        _readerCts.Cancel();
        if (_readerLoop is not null)
        {
            try { await _readerLoop; } catch { }
        }
    }

    public async Task FlushWritersAsync()
    {
        foreach (BlobLaneWriter w in _writers) await w.DisposeAsync();
    }

    public long TotalBlobsWritten() => _writers.Sum(w => w.BlobsWritten);
    public long TotalEnvelopesQueued() => _writers.Sum(w => w.EnvelopesQueued);
    public long TotalEnvelopesFlushed() => _writers.Sum(w => w.EnvelopesFlushed);
    public long TotalEnvelopesApplied() => _readers.Sum(r => r.EnvelopesApplied);

    public async ValueTask DisposeAsync()
    {
        _readerCts.Cancel();
        if (_readerLoop is not null)
        {
            try { await _readerLoop; } catch { }
        }
        foreach (BlobLaneWriter w in _writers) await w.DisposeAsync();
        _readerCts.Dispose();
    }
}
