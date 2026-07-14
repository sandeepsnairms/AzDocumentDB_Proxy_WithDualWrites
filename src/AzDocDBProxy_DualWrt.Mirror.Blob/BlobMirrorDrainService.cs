using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Worker-side <see cref="IHostedService"/> that drains the blob-log transport. The replica
/// scanner ("janitor") periodically lists every <c>R{Rid}/L{lane}</c> lane folder in the
/// container and tries to acquire a per-lane lease via <see cref="BlobLeaseManager.TryAcquireAsync"/>.
/// Each acquired lane runs one <see cref="BlobLaneReader"/>, invoking the injected
/// <see cref="BlobBatchApplier"/> delegate for every decoded batch. Readers run until either
/// the host stops or the lease is lost.
/// </summary>
/// <remarks>
/// Lease unit is the lane, not the replica folder. This lets worker replicas scale
/// independently of proxy replicas: with P proxies × <c>LaneCount</c> lanes each = P·L leases,
/// so a fleet of W workers actively drains min(P·L, W) lanes. With P=8 proxies and L=32 the
/// pool exposes 256 lease units — comfortably more than any realistic worker fleet — so
/// every worker holds at least one lane.
/// </remarks>
public sealed partial class BlobMirrorDrainService : IHostedService, IAsyncDisposable
{
    private readonly BlobLogClient _log;
    private readonly BlobMirrorOptions _options;
    private readonly BlobBatchApplier _applier;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger<BlobMirrorDrainService> _logger;

    private readonly ConcurrentDictionary<string, ActiveDrain> _active =
        new(StringComparer.Ordinal);

    private CancellationTokenSource? _stopCts;
    private Task? _janitorLoop;
    private int _started;
    private int _disposed;

    public int ActiveDrainCount => _active.Count;

    public BlobMirrorDrainService(
        BlobLogClient log,
        IOptions<BlobMirrorOptions> options,
        BlobBatchApplier applier,
        ILoggerFactory loggerFactory,
        ILogger<BlobMirrorDrainService> logger)
    {
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(applier);
        ArgumentNullException.ThrowIfNull(loggerFactory);
        ArgumentNullException.ThrowIfNull(logger);
        _log = log;
        _options = options.Value;
        _applier = applier;
        _loggerFactory = loggerFactory;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref _started, 1) != 0)
        {
            return;
        }
        await _log.EnsureContainerAsync(cancellationToken).ConfigureAwait(false);
        _stopCts = new CancellationTokenSource();
        TimeSpan interval = TimeSpan.FromSeconds(Math.Max(1, _options.JanitorIntervalSeconds));
        CancellationToken stopToken = _stopCts.Token;
        _janitorLoop = Task.Run(() => JanitorLoopAsync(interval, stopToken), stopToken);
        LogStarted(_logger, interval, _options.LaneCount);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_stopCts is null)
        {
            return;
        }
        try
        {
            _stopCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // Already disposed.
        }

        if (_janitorLoop is not null)
        {
            try
            {
                await _janitorLoop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected on shutdown.
            }
        }

        await StopAllActiveAsync().ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
        _stopCts?.Dispose();
    }

    private async Task JanitorLoopAsync(TimeSpan interval, CancellationToken ct)
    {
        TimeSpan leaseDuration = TimeSpan.FromSeconds(Math.Max(15, _options.LeaseDurationSeconds));
        TimeSpan staleThreshold = _options.FolderStaleAfterSeconds > 0
            ? TimeSpan.FromSeconds(_options.FolderStaleAfterSeconds)
            : Timeout.InfiniteTimeSpan;
        TimeSpan tombstoneThreshold = _options.FolderTombstoneAfterSeconds > 0
            ? TimeSpan.FromSeconds(_options.FolderTombstoneAfterSeconds)
            : Timeout.InfiniteTimeSpan;
        ILogger<BlobLeaseManager> leaseLogger = _loggerFactory.CreateLogger<BlobLeaseManager>();

        while (!ct.IsCancellationRequested)
        {
            try
            {
                IReadOnlyList<string> lanes = await _log
                    .ListLaneFoldersAsync(ct)
                    .ConfigureAwait(false);

                // Group lanes by parent replica folder so we heartbeat-check each folder
                // exactly once per scan (instead of once per lane, which would be 32x too
                // many GetPropertiesAsync round-trips per iteration).
                Dictionary<string, List<string>> lanesByFolder = new(StringComparer.Ordinal);
                foreach (string lane in lanes)
                {
                    string parent = BlobLogPaths.ReplicaFolderFromLane(lane);
                    if (!lanesByFolder.TryGetValue(parent, out List<string>? bucket))
                    {
                        bucket = new List<string>(capacity: 16);
                        lanesByFolder[parent] = bucket;
                    }
                    bucket.Add(lane);
                }

                foreach (KeyValuePair<string, List<string>> kv in lanesByFolder)
                {
                    if (ct.IsCancellationRequested)
                    {
                        break;
                    }
                    string folder = kv.Key;

                    // Freshness gate: skip (or tombstone) folders whose writer is not alive.
                    // Never GC a folder that has any lane we currently hold — readers may
                    // still be catching up on other lanes.
                    TimeSpan? hbAge = null;
                    if (staleThreshold != Timeout.InfiniteTimeSpan || tombstoneThreshold != Timeout.InfiniteTimeSpan)
                    {
                        try
                        {
                            hbAge = await _log.GetHeartbeatAgeAsync(folder, ct).ConfigureAwait(false);
                        }
                        catch (Azure.RequestFailedException ex)
                        {
                            LogJanitorError(_logger, ex);
                            continue;
                        }
                    }

                    bool anyActiveInFolder = false;
                    foreach (string laneCheck in kv.Value)
                    {
                        if (_active.ContainsKey(laneCheck))
                        {
                            anyActiveInFolder = true;
                            break;
                        }
                    }

                    if (!anyActiveInFolder
                        && tombstoneThreshold != Timeout.InfiniteTimeSpan
                        && (hbAge is null || hbAge.Value > tombstoneThreshold))
                    {
                        try
                        {
                            int deleted = await _log.DeleteFolderAsync(folder, ct).ConfigureAwait(false);
                            if (deleted > 0)
                            {
                                LogTombstonedFolder(_logger, folder, deleted, hbAge ?? TimeSpan.Zero);
                            }
                        }
                        catch (Azure.RequestFailedException ex)
                        {
                            LogJanitorError(_logger, ex);
                        }
                        continue;
                    }

                    if (staleThreshold != Timeout.InfiniteTimeSpan &&
                        (hbAge is null || hbAge.Value > staleThreshold))
                    {
                        LogSkippedStaleFolder(_logger, folder, hbAge ?? TimeSpan.Zero);
                        continue;
                    }

                    // Try to lease each lane in this folder we don't already hold.
                    foreach (string lane in kv.Value)
                    {
                        if (ct.IsCancellationRequested)
                        {
                            break;
                        }
                        if (_active.ContainsKey(lane))
                        {
                            continue;
                        }
                        if (_options.MaxLeasesPerDrainer > 0 && _active.Count >= _options.MaxLeasesPerDrainer)
                        {
                            break;
                        }

                        BlobLeaseManager? lease;
                        try
                        {
                            lease = await BlobLeaseManager
                                .TryAcquireAsync(_log.Container, lane, leaseDuration, leaseLogger, ct)
                                .ConfigureAwait(false);
                        }
                        catch (Azure.RequestFailedException ex)
                        {
                            LogJanitorError(_logger, ex);
                            continue;
                        }
                        if (lease is null)
                        {
                            continue;
                        }

                        CancellationTokenSource laneCts =
                            CancellationTokenSource.CreateLinkedTokenSource(ct);
                        Task drainTask = Task.Run(() => DrainLaneAsync(lane, lease, laneCts), laneCts.Token);
                        if (!_active.TryAdd(lane, new ActiveDrain(lease, laneCts, drainTask)))
                        {
                            await lease.DisposeAsync().ConfigureAwait(false);
                            await laneCts.CancelAsync().ConfigureAwait(false);
                            laneCts.Dispose();
                            continue;
                        }
                        LogLeasedLane(_logger, lane);
                    }

                    if (_options.MaxLeasesPerDrainer > 0 && _active.Count >= _options.MaxLeasesPerDrainer)
                    {
                        break;
                    }
                }

                // Reap completed drains (e.g. lease lost).
                foreach (KeyValuePair<string, ActiveDrain> kv in _active.ToArray())
                {
                    if (kv.Value.DrainTask.IsCompleted)
                    {
                        if (_active.TryRemove(kv.Key, out ActiveDrain? a))
                        {
                            await a.DisposeAsync().ConfigureAwait(false);
                            LogReleasedLane(_logger, kv.Key);
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Azure.RequestFailedException ex)
            {
                LogJanitorError(_logger, ex);
            }

            try
            {
                await Task.Delay(interval, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    private async Task DrainLaneAsync(string laneFolder, BlobLeaseManager lease, CancellationTokenSource laneCts)
    {
        CancellationToken ct = laneCts.Token;
        TimeSpan poll = TimeSpan.FromMilliseconds(Math.Max(10, _options.ReaderPollIntervalMs));
        bool deleteAfter = _options.DeleteAfterApply;
        TimeSpan idleReleaseThreshold = _options.IdleLeaseReleaseSeconds > 0
            ? TimeSpan.FromSeconds(_options.IdleLeaseReleaseSeconds)
            : Timeout.InfiniteTimeSpan;
        ILogger<BlobLaneReader> rLog = _loggerFactory.CreateLogger<BlobLaneReader>();

        // Parse the lane index from "R{Rid}/L{lane:D2}". The BlobLaneReader ctor still takes
        // an int lane so it can rebuild the lane path via BlobLogPaths.
        string parent = BlobLogPaths.ReplicaFolderFromLane(laneFolder);
        int laneIndex = 0;
        int lSlash = laneFolder.IndexOf('/', StringComparison.Ordinal);
        if (lSlash > 0 && lSlash + 2 <= laneFolder.Length && laneFolder[lSlash + 1] == 'L')
        {
            _ = int.TryParse(
                laneFolder.AsSpan(lSlash + 2),
                System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture,
                out laneIndex);
        }
        // Strip the "R" prefix from parent to recover the replica id the reader ctor wants
        // (BlobLaneReader takes a replicaFolder string like "R0" and lane int; it builds
        // "R0/L05" internally via BlobLogPaths.LaneFolderUnderReplica).
        BlobLaneReader reader = new(_log, parent, laneIndex, _applier, rLog, deleteAfter);
        Task readerTask = Task.Run(() => reader.DrainUntilCancelledAsync(poll, ct), ct);

        Task leaseWatchdog = Task.Run(async () =>
        {
            while (!ct.IsCancellationRequested)
            {
                if (lease.LeaseLost)
                {
                    return;
                }
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(1), ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }, ct);

        Task idleWatchdog = idleReleaseThreshold == Timeout.InfiniteTimeSpan
            ? Task.CompletedTask
            : Task.Run(async () =>
            {
                while (!ct.IsCancellationRequested)
                {
                    try
                    {
                        await Task.Delay(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }

                    DateTime cutoff = DateTime.UtcNow - idleReleaseThreshold;
                    if (reader.LastActivityUtc <= cutoff)
                    {
                        LogIdleRelease(_logger, laneFolder, idleReleaseThreshold);
                        try { laneCts.Cancel(); } catch (ObjectDisposedException) { }
                        return;
                    }
                }
            }, ct);

        await Task.WhenAny(readerTask, leaseWatchdog, idleWatchdog).ConfigureAwait(false);
        try
        {
            await readerTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Expected on cancellation.
        }
    }

    private async Task StopAllActiveAsync()
    {
        foreach (KeyValuePair<string, ActiveDrain> kv in _active.ToArray())
        {
            if (_active.TryRemove(kv.Key, out ActiveDrain? a))
            {
                await a.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private sealed class ActiveDrain : IAsyncDisposable
    {
        private readonly BlobLeaseManager _lease;
        private readonly CancellationTokenSource _cts;
        public Task DrainTask { get; }

        public ActiveDrain(BlobLeaseManager lease, CancellationTokenSource cts, Task drainTask)
        {
            _lease = lease;
            _cts = cts;
            DrainTask = drainTask;
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await _cts.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                // Already disposed.
            }
            try
            {
                await DrainTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected.
            }
            catch (Azure.RequestFailedException)
            {
                // Already logged downstream.
            }
            await _lease.DisposeAsync().ConfigureAwait(false);
            _cts.Dispose();
        }
    }

    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Information,
        Message = "BlobMirrorDrainService started: janitorInterval={Interval} lanesPerFolder={LaneCount} (lease unit = lane)")]
    private static partial void LogStarted(ILogger logger, TimeSpan interval, int laneCount);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Information,
        Message = "Leased lane {Lane} — starting reader")]
    private static partial void LogLeasedLane(ILogger logger, string lane);

    [LoggerMessage(
        EventId = 3,
        Level = LogLevel.Information,
        Message = "Released lane {Lane}")]
    private static partial void LogReleasedLane(ILogger logger, string lane);

    [LoggerMessage(
        EventId = 4,
        Level = LogLevel.Warning,
        Message = "Janitor iteration failed")]
    private static partial void LogJanitorError(ILogger logger, Exception exception);

    [LoggerMessage(
        EventId = 5,
        Level = LogLevel.Debug,
        Message = "Skipping stale folder {Folder} (heartbeat age {Age})")]
    private static partial void LogSkippedStaleFolder(ILogger logger, string folder, TimeSpan age);

    [LoggerMessage(
        EventId = 6,
        Level = LogLevel.Information,
        Message = "Tombstoned folder {Folder} ({BlobsDeleted} blobs; heartbeat age {Age})")]
    private static partial void LogTombstonedFolder(ILogger logger, string folder, int blobsDeleted, TimeSpan age);

    [LoggerMessage(
        EventId = 7,
        Level = LogLevel.Information,
        Message = "Releasing idle lease on {Lane} (no reader activity for {Threshold})")]
    private static partial void LogIdleRelease(ILogger logger, string lane, TimeSpan threshold);
}
