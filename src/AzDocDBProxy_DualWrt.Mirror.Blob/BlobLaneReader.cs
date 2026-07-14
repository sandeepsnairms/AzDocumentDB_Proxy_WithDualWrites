using Azure;
using AzDocDBProxy_DualWrt.Core.Mirror;
using Microsoft.Extensions.Logging;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Applier invoked by <see cref="BlobLaneReader"/> for each decoded batch. The reader waits
/// for the task to complete before advancing the checkpoint, so the apply must be synchronous
/// w.r.t. the reader's loop.
/// </summary>
public delegate Task BlobBatchApplier(IReadOnlyList<MirrorEnvelope> envelopes, CancellationToken ct);

/// <summary>
/// Drains one (replica, lane) folder in lex-name order: list past checkpoint → for each
/// blob, download + decode + apply + advance checkpoint + optionally delete.
/// Caller is responsible for holding the folder lease (see <see cref="BlobLeaseManager"/>).
/// </summary>
public sealed partial class BlobLaneReader
{
    private readonly BlobLogClient _log;
    private readonly string _replicaFolder;
    private readonly int _lane;
    private readonly BlobBatchApplier _applier;
    private readonly bool _deleteAfterApply;
    private readonly ILogger _logger;

    private long _envelopesApplied;
    private long _blobsApplied;
    private string? _lastAppliedBlob;
    private long _lastActivityUtcTicks;

    public long EnvelopesApplied => Interlocked.Read(ref _envelopesApplied);
    public long BlobsApplied => Interlocked.Read(ref _blobsApplied);
    public string? LastAppliedBlob => Volatile.Read(ref _lastAppliedBlob);
    /// <summary>
    /// UTC timestamp of the last time this reader applied a blob (or the reader ctor if no
    /// blob has been applied yet). Used by <see cref="BlobMirrorDrainService"/> to detect
    /// idle folder leases and voluntarily release them.
    /// </summary>
    public DateTime LastActivityUtc => new(Interlocked.Read(ref _lastActivityUtcTicks), DateTimeKind.Utc);
    public string LaneFolder => BlobLogPaths.LaneFolderUnderReplica(_replicaFolder, _lane);

    public BlobLaneReader(BlobLogClient log, string replicaFolder, int lane,
        BlobBatchApplier applier, ILogger logger, bool deleteAfterApply = false)
    {
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(replicaFolder);
        ArgumentOutOfRangeException.ThrowIfNegative(lane);
        ArgumentNullException.ThrowIfNull(applier);
        ArgumentNullException.ThrowIfNull(logger);
        _log = log;
        _replicaFolder = replicaFolder;
        _lane = lane;
        _applier = applier;
        _logger = logger;
        _deleteAfterApply = deleteAfterApply;
        Interlocked.Exchange(ref _lastActivityUtcTicks, DateTime.UtcNow.Ticks);
    }

    public async Task DrainOnceAsync(CancellationToken ct)
    {
        string prefix = LaneFolder + "/";
        string? checkpoint = await _log.ReadCheckpointAsync(LaneFolder, ct).ConfigureAwait(false);
        List<string> processed = new();

        await foreach (string fullName in _log.ListBlobsAsync(prefix, checkpoint, ct).ConfigureAwait(false))
        {
            byte[] data = await _log.DownloadAsync(fullName, ct).ConfigureAwait(false);
            MirrorEnvelope[] envs = BlobLogBatchCodec.Decode(data);
            await _applier(envs, ct).ConfigureAwait(false);

            await _log.WriteCheckpointAsync(LaneFolder, fullName, ct).ConfigureAwait(false);
            Volatile.Write(ref _lastAppliedBlob, fullName);
            Interlocked.Add(ref _envelopesApplied, envs.Length);
            Interlocked.Increment(ref _blobsApplied);
            Interlocked.Exchange(ref _lastActivityUtcTicks, DateTime.UtcNow.Ticks);
            if (_deleteAfterApply)
            {
                processed.Add(fullName);
            }
        }

        foreach (string name in processed)
        {
            try
            {
                await _log.DeleteAsync(name, ct).ConfigureAwait(false);
            }
            catch (RequestFailedException ex)
            {
                LogPostApplyDeleteFailed(_logger, ex, name);
            }
        }
    }

    public async Task DrainUntilCancelledAsync(TimeSpan pollInterval, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await DrainOnceAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (RequestFailedException ex)
            {
                LogDrainError(_logger, ex, LaneFolder);
            }
            catch (InvalidDataException ex)
            {
                LogDrainError(_logger, ex, LaneFolder);
            }
            try
            {
                await Task.Delay(pollInterval, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Warning,
        Message = "Post-apply delete failed for {Blob} (will be retried on next drain)")]
    private static partial void LogPostApplyDeleteFailed(ILogger logger, Exception exception, string blob);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Warning,
        Message = "DrainOnce error on {LaneFolder}")]
    private static partial void LogDrainError(ILogger logger, Exception exception, string laneFolder);
}
