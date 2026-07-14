using System.Threading.Channels;
using Azure;
using AzDocDBProxy_DualWrt.Core.Mirror;
using Microsoft.Extensions.Logging;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// One single-writer task per (replica, lane). Drains <see cref="MirrorEnvelope"/>s from
/// an in-memory channel and flushes them as a batch blob using the names produced by
/// <see cref="BlobLogPaths.BlobName"/>.
///
/// Monotonic-name guarantee: <c>seq</c> increments per blob via <see cref="Interlocked.Increment(ref long)"/>,
/// and <c>epochMs</c> is clamped against the previous epoch — so an NTP slew can never
/// produce a smaller blob name than the previous one within a lane.
/// </summary>
public sealed partial class BlobLaneWriter : IAsyncDisposable
{
    private readonly BlobLogClient _log;
    private readonly string _replicaFolder;
    private readonly int _lane;
    private readonly int _batchSize;
    private readonly TimeSpan _flushInterval;
    private readonly ILogger _logger;
    private readonly Channel<MirrorEnvelope> _channel;
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _runner;

    private long _seq;
    private long _lastEpochMs;
    private long _blobsWritten;
    private long _envelopesQueued;
    private long _envelopesFlushed;

    public long BlobsWritten => Interlocked.Read(ref _blobsWritten);
    public long EnvelopesQueued => Interlocked.Read(ref _envelopesQueued);
    public long EnvelopesFlushed => Interlocked.Read(ref _envelopesFlushed);

    public string LaneFolder => BlobLogPaths.LaneFolderUnderReplica(_replicaFolder, _lane);

    public BlobLaneWriter(BlobLogClient log, string replicaFolder, int lane,
        int batchSize, TimeSpan flushInterval, ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(replicaFolder);
        ArgumentOutOfRangeException.ThrowIfNegative(lane);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentNullException.ThrowIfNull(logger);
        _log = log;
        _replicaFolder = replicaFolder;
        _lane = lane;
        _batchSize = batchSize;
        _flushInterval = flushInterval;
        _logger = logger;
        _channel = Channel.CreateUnbounded<MirrorEnvelope>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false,
        });
        _runner = Task.Run(() => RunAsync(_cts.Token));
    }

    public void Enqueue(MirrorEnvelope env)
    {
        ArgumentNullException.ThrowIfNull(env);
        Interlocked.Increment(ref _envelopesQueued);
        _channel.Writer.TryWrite(env);
    }

    public async ValueTask DisposeAsync()
    {
        _channel.Writer.TryComplete();
        try
        {
            await _runner.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Expected on shutdown.
        }
        _cts.Dispose();
    }

    private async Task RunAsync(CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                MirrorEnvelope first;
                try
                {
                    first = await _channel.Reader.ReadAsync(ct).ConfigureAwait(false);
                }
                catch (ChannelClosedException)
                {
                    break;
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                List<MirrorEnvelope> batch = new(_batchSize) { first };
                DateTimeOffset deadline = DateTimeOffset.UtcNow + _flushInterval;

                while (batch.Count < _batchSize)
                {
                    if (_channel.Reader.TryRead(out MirrorEnvelope? more))
                    {
                        batch.Add(more);
                        continue;
                    }
                    TimeSpan remaining = deadline - DateTimeOffset.UtcNow;
                    if (remaining <= TimeSpan.Zero)
                    {
                        break;
                    }
                    using CancellationTokenSource wait = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    wait.CancelAfter(remaining);
                    try
                    {
                        if (!await _channel.Reader.WaitToReadAsync(wait.Token).ConfigureAwait(false))
                        {
                            break;
                        }
                    }
                    catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                    {
                        break;
                    }
                }

                await FlushAsync(batch, ct).ConfigureAwait(false);
            }
        }
        finally
        {
            List<MirrorEnvelope> tail = new();
            while (_channel.Reader.TryRead(out MirrorEnvelope? e))
            {
                tail.Add(e);
            }
            if (tail.Count > 0)
            {
                try
                {
                    await FlushAsync(tail, CancellationToken.None).ConfigureAwait(false);
                }
                catch (RequestFailedException ex)
                {
                    LogShutdownFlushFailed(_logger, ex, LaneFolder);
                }
                catch (IOException ex)
                {
                    LogShutdownFlushFailed(_logger, ex, LaneFolder);
                }
            }
        }
    }

    private async Task FlushAsync(List<MirrorEnvelope> batch, CancellationToken ct)
    {
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        long epochMs = Math.Max(now, Interlocked.Read(ref _lastEpochMs));
        Interlocked.Exchange(ref _lastEpochMs, epochMs);
        long seq = Interlocked.Increment(ref _seq);
        string fileName = BlobLogPaths.BlobName(epochMs, seq);
        byte[] payload = BlobLogBatchCodec.Encode(batch);
        await _log.UploadBatchAsync(LaneFolder, fileName, payload, ct).ConfigureAwait(false);
        Interlocked.Increment(ref _blobsWritten);
        Interlocked.Add(ref _envelopesFlushed, batch.Count);
    }

    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Warning,
        Message = "BlobLaneWriter shutdown flush failed for {LaneFolder}")]
    private static partial void LogShutdownFlushFailed(ILogger logger, Exception exception, string laneFolder);
}
