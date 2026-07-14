using AzDocDBProxy_DualWrt.Core.Mirror;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Proxy-side <see cref="IMirrorSink"/> backed by the blob-log transport. Owns one
/// <see cref="BlobLaneWriter"/> per lane under this replica's folder. Envelopes are routed
/// to a lane by <see cref="BlobLaneHasher.LaneFor"/> of <c>DocumentKey._id</c>.
///
/// Lifecycle is bound to <see cref="IHostedService"/>: <see cref="StartAsync"/> ensures the
/// container exists and stands up the writer pool; <see cref="StopAsync"/> flushes the writers.
///
/// Backpressure: each lane writer uses an unbounded channel, so enqueue is always
/// <see cref="MirrorEnqueueOutcome.Accepted"/>. Capacity bounding is enforced by the
/// downstream blob throughput (writers spend time in <c>UploadBatchAsync</c>); if the proxy
/// outpaces blob storage, memory grows. A future slice can switch to a bounded channel
/// with the same overflow policies as <c>ChannelMirrorDispatcher</c>.
/// </summary>
public sealed partial class BlobMirrorSink : IMirrorSink, IHostedService, IAsyncDisposable
{
    private readonly BlobLogClient _log;
    private readonly BlobMirrorOptions _options;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger<BlobMirrorSink> _logger;
    private BlobLaneWriter[]? _writers;
    private string _replicaFolder = "";
    private int _started;
    private int _disposed;
    private long _accepted;
    private CancellationTokenSource? _heartbeatCts;
    private Task? _heartbeatLoop;

    public long AcceptedTotal => Interlocked.Read(ref _accepted);
    public string ReplicaFolder => _replicaFolder;
    public int LaneCount => _writers?.Length ?? 0;

    public BlobMirrorSink(
        BlobLogClient log,
        IOptions<BlobMirrorOptions> options,
        ILoggerFactory loggerFactory,
        ILogger<BlobMirrorSink> logger)
    {
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(loggerFactory);
        ArgumentNullException.ThrowIfNull(logger);
        _log = log;
        _options = options.Value;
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

        string replicaId = ResolveReplicaId(_options.ReplicaId);
        _replicaFolder = BlobLogPaths.ReplicaFolder(replicaId);

        int lanes = Math.Max(1, _options.LaneCount);
        int batchSize = Math.Max(1, _options.BatchSize);
        TimeSpan flush = TimeSpan.FromMilliseconds(Math.Max(1, _options.FlushIntervalMs));

        BlobLaneWriter[] writers = new BlobLaneWriter[lanes];
        ILogger<BlobLaneWriter> wlog = _loggerFactory.CreateLogger<BlobLaneWriter>();
        for (int i = 0; i < lanes; i++)
        {
            writers[i] = new BlobLaneWriter(_log, _replicaFolder, i, batchSize, flush, wlog);
        }
        Volatile.Write(ref _writers, writers);

        if (_options.HeartbeatIntervalSeconds > 0)
        {
            _heartbeatCts = new CancellationTokenSource();
            TimeSpan interval = TimeSpan.FromSeconds(_options.HeartbeatIntervalSeconds);
            CancellationToken hbToken = _heartbeatCts.Token;
            _heartbeatLoop = Task.Run(() => HeartbeatLoopAsync(interval, hbToken), hbToken);
        }

        LogStarted(_logger, _replicaFolder, lanes, batchSize, flush);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_heartbeatCts is not null)
        {
            try { _heartbeatCts.Cancel(); } catch (ObjectDisposedException) { }
        }
        if (_heartbeatLoop is not null)
        {
            try { await _heartbeatLoop.ConfigureAwait(false); }
            catch (OperationCanceledException) { }
        }
        await DrainWritersAsync().ConfigureAwait(false);
    }

    public ValueTask<MirrorEnqueueOutcome> EnqueueAsync(MirrorEnvelope envelope, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        BlobLaneWriter[]? writers = Volatile.Read(ref _writers);
        if (writers is null)
        {
            // Not started yet (or already disposed). The proxy treats this like spill-full:
            // surface a reject so the caller can apply the configured overflow policy.
            return ValueTask.FromResult(MirrorEnqueueOutcome.Rejected);
        }

        int lane = BlobLaneHasher.LaneForDocumentKey(envelope.DocumentKey, writers.Length);
        writers[lane].Enqueue(envelope);
        Interlocked.Increment(ref _accepted);
        return ValueTask.FromResult(MirrorEnqueueOutcome.Accepted);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        if (_heartbeatCts is not null)
        {
            try { _heartbeatCts.Cancel(); } catch (ObjectDisposedException) { }
        }
        if (_heartbeatLoop is not null)
        {
            try { await _heartbeatLoop.ConfigureAwait(false); }
            catch (OperationCanceledException) { }
        }
        _heartbeatCts?.Dispose();
        await DrainWritersAsync().ConfigureAwait(false);
    }

    private async Task HeartbeatLoopAsync(TimeSpan interval, CancellationToken ct)
    {
        // Write once immediately so newly-started sinks are discoverable without waiting.
        try
        {
            await _log.WriteHeartbeatAsync(_replicaFolder, ct).ConfigureAwait(false);
        }
        catch (Azure.RequestFailedException ex)
        {
            LogHeartbeatError(_logger, ex, _replicaFolder);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(interval, ct).ConfigureAwait(false);
                await _log.WriteHeartbeatAsync(_replicaFolder, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Azure.RequestFailedException ex)
            {
                LogHeartbeatError(_logger, ex, _replicaFolder);
            }
        }
    }

    private async Task DrainWritersAsync()
    {
        BlobLaneWriter[]? writers = Interlocked.Exchange(ref _writers, null);
        if (writers is null)
        {
            return;
        }
        foreach (BlobLaneWriter w in writers)
        {
            await w.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static string ResolveReplicaId(string? configured)
    {
        if (!string.IsNullOrWhiteSpace(configured))
        {
            return configured;
        }
        return Environment.GetEnvironmentVariable("HOSTNAME")
            ?? Environment.GetEnvironmentVariable("COMPUTERNAME")
            ?? Environment.MachineName;
    }

    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Information,
        Message = "BlobMirrorSink started: folder={Folder} lanes={LaneCount} batchSize={BatchSize} flush={FlushInterval}")]
    private static partial void LogStarted(ILogger logger, string folder, int laneCount, int batchSize, TimeSpan flushInterval);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Warning,
        Message = "Heartbeat write failed for {Folder}")]
    private static partial void LogHeartbeatError(ILogger logger, Exception exception, string folder);
}
