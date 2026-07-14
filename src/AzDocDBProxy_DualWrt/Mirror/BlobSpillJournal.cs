using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Threading.Channels;
using Azure;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Mirror;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.Mirror;

/// <summary>
/// Append Blob backed <see cref="ISpillJournal"/>. Replaces the 2 GiB node-local file cap with
/// effectively unlimited storage (~195 GiB per blob, rolling over on drain). Auth uses
/// Managed Identity (User-Assigned MI via <c>AZURE_CLIENT_ID</c>, falling back to
/// <see cref="DefaultAzureCredential"/>).
///
/// Pipeline:
/// <list type="number">
///   <item><see cref="TryWrite"/> serializes the envelope to a <see cref="SpillFrame"/> and
///         enqueues onto a bounded in-process <see cref="Channel{T}"/>. Returns <c>false</c>
///         only when the channel is full (back-pressure already absorbed by the in-proc ring
///         and the channel together).</item>
///   <item>A background appender drains the channel, packs up to
///         <see cref="JournalOptions.BlobMaxBlockBytes"/> of frames per <c>AppendBlock</c>
///         call, and bumps <c>_writeOffset</c> on success.</item>
///   <item><see cref="ReadBatchAsync"/> issues a ranged blob download from <c>_readOffset</c>
///         and parses contiguous frames.</item>
///   <item><see cref="AckAsync"/> advances <c>_readOffset</c>; when the blob is fully drained
///         the appender rolls over to a fresh blob (old one is deleted async).</item>
/// </list>
///
/// Durability semantics: equivalent to <see cref="JournalMode.Async"/>. Frames in the channel
/// are NOT durable until the appender flushes; loss window bounded by
/// <see cref="JournalOptions.BlobFlushIntervalMs"/> + the AppendBlock latency.
/// </summary>
public sealed partial class BlobSpillJournal : ISpillJournal
{
    private readonly JournalOptions _options;
    private readonly ILogger<BlobSpillJournal> _logger;
    private readonly BlobContainerClient _container;
    private readonly string _replicaId;
    private readonly Channel<PendingFrame> _channel;
    private readonly CancellationTokenSource _stopCts = new();
    private readonly Task _appenderTask;

    // Mutated only by the appender, read by hot path + drain (volatile reads).
    private long _writeOffset;
    private long _readOffset;
    private AppendBlobClient _activeBlob;
    private bool _disposed;

    public BlobSpillJournal(IOptions<JournalOptions> options, ILogger<BlobSpillJournal> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));

        if (_options.Mode == JournalMode.Off)
        {
            throw new InvalidOperationException(
                $"{nameof(BlobSpillJournal)} must not be constructed when {nameof(JournalOptions)}.{nameof(JournalOptions.Mode)} is Off.");
        }
        if (string.IsNullOrWhiteSpace(_options.BlobAccountUri))
        {
            throw new InvalidOperationException(
                $"{nameof(JournalOptions)}.{nameof(JournalOptions.BlobAccountUri)} must be set when {nameof(JournalOptions.Backend)} is AzureBlob.");
        }
        if (string.IsNullOrWhiteSpace(_options.BlobContainer))
        {
            throw new InvalidOperationException(
                $"{nameof(JournalOptions)}.{nameof(JournalOptions.BlobContainer)} must be set when {nameof(JournalOptions.Backend)} is AzureBlob.");
        }
        if (_options.BlobBufferEnvelopes <= 0)
        {
            throw new InvalidOperationException(
                $"{nameof(JournalOptions)}.{nameof(JournalOptions.BlobBufferEnvelopes)} must be > 0.");
        }
        if (_options.BlobMaxBlockBytes is <= 0 or > 4 * 1024 * 1024)
        {
            throw new InvalidOperationException(
                $"{nameof(JournalOptions)}.{nameof(JournalOptions.BlobMaxBlockBytes)} must be in (0, 4 MiB] (got {_options.BlobMaxBlockBytes}).");
        }

        _replicaId = ResolveReplicaId(_options.BlobReplicaId);

        Uri serviceUri = new(BuildContainerUri(_options.BlobAccountUri, _options.BlobContainer));
        string? clientId = Environment.GetEnvironmentVariable("AZURE_CLIENT_ID");
        if (!string.IsNullOrWhiteSpace(clientId))
        {
            _container = new BlobContainerClient(serviceUri, new ManagedIdentityCredential(clientId));
        }
        else
        {
            _container = new BlobContainerClient(serviceUri, new DefaultAzureCredential());
        }

        try
        {
            _container.CreateIfNotExists(PublicAccessType.None);
        }
        catch (RequestFailedException ex) when (ex.Status is 409 or 403)
        {
            // 409 = already exists (race), 403 = RBAC denies Create but container exists.
            // Either case, the container is usable.
        }

        _activeBlob = CreateNewBlob();
        _writeOffset = 0;
        _readOffset = 0;

        _channel = Channel.CreateBounded<PendingFrame>(new BoundedChannelOptions(_options.BlobBufferEnvelopes)
        {
            FullMode = BoundedChannelFullMode.DropWrite,
            SingleReader = true,
            SingleWriter = false,
        });

        LogOpened(_logger, _activeBlob.Uri.OriginalString, _options.BlobBufferEnvelopes, _options.BlobMaxBlockBytes);

        _appenderTask = Task.Run(() => AppenderLoopAsync(_stopCts.Token));
    }

    public long BytesPending
    {
        get
        {
            long w = Interlocked.Read(ref _writeOffset);
            long r = Interlocked.Read(ref _readOffset);
            return Math.Max(0, w - r);
        }
    }

    public long LostEnvelopesEstimate => 0;

    public bool TryWrite(MirrorEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ObjectDisposedException.ThrowIf(_disposed, this);

        int frameSize = SpillFrame.ComputeSize(envelope);
        if (frameSize > _options.BlobMaxBlockBytes)
        {
            LogFrameTooLarge(_logger, frameSize, _options.BlobMaxBlockBytes);
            return false;
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(frameSize);
        SpillFrame.Write(envelope, rented.AsSpan(0, frameSize));

        if (!_channel.Writer.TryWrite(new PendingFrame(rented, frameSize)))
        {
            ArrayPool<byte>.Shared.Return(rented);
            LogChannelFull(_logger, _options.BlobBufferEnvelopes);
            return false;
        }
        return true;
    }

    public async ValueTask<IReadOnlyList<SpillEntry>> ReadBatchAsync(int maxCount, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (maxCount <= 0)
        {
            return Array.Empty<SpillEntry>();
        }

        long writeSnap = Interlocked.Read(ref _writeOffset);
        long readSnap = Interlocked.Read(ref _readOffset);
        if (readSnap >= writeSnap)
        {
            return Array.Empty<SpillEntry>();
        }

        long available = writeSnap - readSnap;
        int chunkSize = (int)Math.Min(available, _options.BlobReadChunkBytes);
        AppendBlobClient blob = _activeBlob;

        byte[] buffer = ArrayPool<byte>.Shared.Rent(chunkSize);
        try
        {
            HttpRange range = new(readSnap, chunkSize);
            BlobDownloadOptions opts = new() { Range = range };
            Response<BlobDownloadStreamingResult> resp;
            try
            {
                resp = await blob.DownloadStreamingAsync(opts, cancellationToken).ConfigureAwait(false);
            }
            catch (RequestFailedException ex) when (ex.Status == 416)
            {
                // Range past EOF — caller's view of _writeOffset is stale (rollover happened).
                return Array.Empty<SpillEntry>();
            }

            int filled;
            using (resp.Value)
            using (Stream s = resp.Value.Content)
            {
                filled = await ReadFullyAsync(s, buffer, chunkSize, cancellationToken).ConfigureAwait(false);
            }

            List<SpillEntry> result = new(capacity: Math.Min(maxCount, 64));
            int cursor = 0;
            long absoluteCursor = readSnap;
            while (result.Count < maxCount && cursor < filled)
            {
                if (filled - cursor < SpillFrame.HeaderSize)
                {
                    break;
                }
                uint bodyLen = BinaryPrimitives.ReadUInt32LittleEndian(buffer.AsSpan(cursor, SpillFrame.HeaderSize));
                if (bodyLen == 0 || bodyLen > SpillFrame.MaxBodyBytes)
                {
                    LogFrameCorrupt(_logger, absoluteCursor, bodyLen);
                    break;
                }
                int total = SpillFrame.HeaderSize + (int)bodyLen + SpillFrame.TrailerSize;
                if (cursor + total > filled)
                {
                    break; // partial frame at chunk boundary — caller reads again next round
                }
                MirrorEnvelope env = SpillFrame.Read(buffer.AsSpan(cursor, total), out int consumed);
                cursor += consumed;
                absoluteCursor += consumed;
                result.Add(new SpillEntry(env, absoluteCursor));
            }
            return result;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public ValueTask AckAsync(IReadOnlyList<SpillEntry> entries, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entries);
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (entries.Count == 0)
        {
            return ValueTask.CompletedTask;
        }

        long highest = 0;
        for (int i = 0; i < entries.Count; i++)
        {
            if (entries[i].EndOffset > highest)
            {
                highest = entries[i].EndOffset;
            }
        }

        // Advance the read cursor monotonically.
        long current;
        do
        {
            current = Interlocked.Read(ref _readOffset);
            if (highest <= current)
            {
                return ValueTask.CompletedTask;
            }
        }
        while (Interlocked.CompareExchange(ref _readOffset, highest, current) != current);

        return ValueTask.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;

        _channel.Writer.TryComplete();
        try
        {
            _stopCts.Cancel();
        }
        catch (ObjectDisposedException) { /* fine */ }

        try
        {
            await _appenderTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException) { /* expected */ }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogAppenderShutdownFailed(_logger, ex);
        }

        _stopCts.Dispose();
    }

    // ----- appender ---------------------------------------------------------

    private async Task AppenderLoopAsync(CancellationToken cancellationToken)
    {
        TimeSpan flushInterval = TimeSpan.FromMilliseconds(Math.Max(1, _options.BlobFlushIntervalMs));
        List<PendingFrame> pending = new(capacity: 256);
        int pendingBytes = 0;

        try
        {
            while (await _channel.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
            {
                // Drain whatever's immediately available into the local batch.
                while (_channel.Reader.TryRead(out PendingFrame frame))
                {
                    // Flush early if adding this frame would exceed the block cap.
                    if (pendingBytes > 0 && pendingBytes + frame.Length > _options.BlobMaxBlockBytes)
                    {
                        await FlushPendingAsync(pending, pendingBytes, cancellationToken).ConfigureAwait(false);
                        pending.Clear();
                        pendingBytes = 0;
                    }
                    pending.Add(frame);
                    pendingBytes += frame.Length;
                }

                // Either we hit the byte cap above, or we drained the channel; in the latter case
                // wait briefly to coalesce more frames before issuing the AppendBlock.
                if (pendingBytes > 0 && pendingBytes < _options.BlobMaxBlockBytes)
                {
                    try
                    {
                        await Task.Delay(flushInterval, cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        // Final flush below.
                    }

                    while (_channel.Reader.TryRead(out PendingFrame frame))
                    {
                        if (pendingBytes + frame.Length > _options.BlobMaxBlockBytes)
                        {
                            await FlushPendingAsync(pending, pendingBytes, cancellationToken).ConfigureAwait(false);
                            pending.Clear();
                            pendingBytes = 0;
                        }
                        pending.Add(frame);
                        pendingBytes += frame.Length;
                    }
                }

                if (pendingBytes > 0)
                {
                    await FlushPendingAsync(pending, pendingBytes, cancellationToken).ConfigureAwait(false);
                    pending.Clear();
                    pendingBytes = 0;
                }

                MaybeRollover();
            }
        }
        catch (OperationCanceledException)
        {
            // Shutdown.
        }
        finally
        {
            // Return any frames we didn't get to flush.
            foreach (PendingFrame frame in pending)
            {
                ArrayPool<byte>.Shared.Return(frame.Bytes);
            }
            while (_channel.Reader.TryRead(out PendingFrame frame))
            {
                ArrayPool<byte>.Shared.Return(frame.Bytes);
            }
        }
    }

    private async Task FlushPendingAsync(List<PendingFrame> pending, int pendingBytes, CancellationToken cancellationToken)
    {
        if (pending.Count == 0 || pendingBytes == 0)
        {
            return;
        }

        byte[] block = ArrayPool<byte>.Shared.Rent(pendingBytes);
        try
        {
            int offset = 0;
            for (int i = 0; i < pending.Count; i++)
            {
                PendingFrame frame = pending[i];
                Buffer.BlockCopy(frame.Bytes, 0, block, offset, frame.Length);
                offset += frame.Length;
                ArrayPool<byte>.Shared.Return(frame.Bytes);
            }

            using MemoryStream ms = new(block, 0, pendingBytes, writable: false);
            try
            {
                await _activeBlob.AppendBlockAsync(ms, cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            catch (RequestFailedException ex) when (IsBlockLimitError(ex))
            {
                LogBlockLimitRollover(_logger, _activeBlob.Uri.OriginalString);
                _activeBlob = CreateNewBlob();
                Interlocked.Exchange(ref _writeOffset, 0);
                Interlocked.Exchange(ref _readOffset, 0);
                ms.Position = 0;
                await _activeBlob.AppendBlockAsync(ms, cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            Interlocked.Add(ref _writeOffset, pendingBytes);
            long newWriteOffset = Interlocked.Read(ref _writeOffset);
            LogAppendOk(_logger, pending.Count, pendingBytes, newWriteOffset);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogAppendFailed(_logger, pending.Count, pendingBytes, ex);
            // Frames in this batch are lost; their pool buffers were already returned above.
            // The drain service will continue with whatever was previously committed.
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(block);
        }
    }

    private void MaybeRollover()
    {
        long w = Interlocked.Read(ref _writeOffset);
        long r = Interlocked.Read(ref _readOffset);
        if (w == 0 || r < w)
        {
            return;
        }

        AppendBlobClient old = _activeBlob;
        _activeBlob = CreateNewBlob();
        Interlocked.Exchange(ref _writeOffset, 0);
        Interlocked.Exchange(ref _readOffset, 0);
        string oldUri = old.Uri.OriginalString;
        LogRollover(_logger, oldUri, _activeBlob.Uri.OriginalString);

        // Fire-and-forget delete of the drained blob.
        _ = Task.Run(async () =>
        {
            try
            {
                await old.DeleteIfExistsAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                LogDeleteFailed(_logger, oldUri, ex);
            }
        });
    }

    private AppendBlobClient CreateNewBlob()
    {
        string stamp = DateTime.UtcNow.ToString("yyyyMMddTHHmmssfff", CultureInfo.InvariantCulture);
        string name = $"{_options.BlobNamePrefix}/{_replicaId}/{stamp}-{Guid.NewGuid():N}.bin";
        AppendBlobClient blob = _container.GetAppendBlobClient(name);
        blob.CreateIfNotExists();
        return blob;
    }

    private static bool IsBlockLimitError(RequestFailedException ex)
        => string.Equals(ex.ErrorCode, "BlockCountExceedsLimit", StringComparison.Ordinal);

    private static async Task<int> ReadFullyAsync(Stream s, byte[] buffer, int count, CancellationToken cancellationToken)
    {
        int total = 0;
        while (total < count)
        {
            int read = await s.ReadAsync(buffer.AsMemory(total, count - total), cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }
            total += read;
        }
        return total;
    }

    private static string ResolveReplicaId(string configured)
    {
        if (!string.IsNullOrWhiteSpace(configured))
        {
            return Sanitize(configured);
        }
        string? host = Environment.GetEnvironmentVariable("HOSTNAME")
            ?? Environment.GetEnvironmentVariable("COMPUTERNAME")
            ?? Environment.MachineName;
        if (!string.IsNullOrWhiteSpace(host))
        {
            return Sanitize(host);
        }
        return Guid.NewGuid().ToString("N");
    }

    private static string Sanitize(string s)
    {
        Span<char> buf = stackalloc char[s.Length];
        for (int i = 0; i < s.Length; i++)
        {
            char c = s[i];
            buf[i] = (char.IsLetterOrDigit(c) || c is '-' or '_') ? c : '-';
        }
        return new string(buf);
    }

    private static string BuildContainerUri(string accountUri, string container)
    {
        string trimmed = accountUri.TrimEnd('/');
        return $"{trimmed}/{container}";
    }

    private readonly record struct PendingFrame(byte[] Bytes, int Length);

    [LoggerMessage(EventId = 3110, Level = LogLevel.Information,
        Message = "Blob spill journal opened: blob={BlobUri}, bufferEnvelopes={BufferEnvelopes}, maxBlockBytes={MaxBlockBytes}")]
    private static partial void LogOpened(ILogger logger, string blobUri, int bufferEnvelopes, int maxBlockBytes);

    [LoggerMessage(EventId = 3111, Level = LogLevel.Warning,
        Message = "Blob spill channel full: capacityEnvelopes={Capacity}; envelope dropped")]
    private static partial void LogChannelFull(ILogger logger, int capacity);

    [LoggerMessage(EventId = 3112, Level = LogLevel.Warning,
        Message = "Blob spill frame too large: frameBytes={FrameBytes}, maxBlockBytes={MaxBlockBytes}; envelope dropped")]
    private static partial void LogFrameTooLarge(ILogger logger, int frameBytes, int maxBlockBytes);

    [LoggerMessage(EventId = 3113, Level = LogLevel.Debug,
        Message = "Blob spill appended: frames={Frames}, bytes={Bytes}, writeOffset={WriteOffset}")]
    private static partial void LogAppendOk(ILogger logger, int frames, int bytes, long writeOffset);

    [LoggerMessage(EventId = 3114, Level = LogLevel.Warning,
        Message = "Blob spill append failed: frames={Frames}, bytes={Bytes}; batch lost")]
    private static partial void LogAppendFailed(ILogger logger, int frames, int bytes, Exception exception);

    [LoggerMessage(EventId = 3115, Level = LogLevel.Information,
        Message = "Blob spill rollover: drainedBlob={DrainedBlob}, newBlob={NewBlob}")]
    private static partial void LogRollover(ILogger logger, string drainedBlob, string newBlob);

    [LoggerMessage(EventId = 3116, Level = LogLevel.Warning,
        Message = "Blob spill delete failed: blob={Blob}")]
    private static partial void LogDeleteFailed(ILogger logger, string blob, Exception exception);

    [LoggerMessage(EventId = 3117, Level = LogLevel.Information,
        Message = "Blob spill block-count cap hit; rolling over: blob={Blob}")]
    private static partial void LogBlockLimitRollover(ILogger logger, string blob);

    [LoggerMessage(EventId = 3118, Level = LogLevel.Warning,
        Message = "Blob spill corrupt frame at offset={Offset}, bodyLen={BodyLen}; stopping batch")]
    private static partial void LogFrameCorrupt(ILogger logger, long offset, uint bodyLen);

    [LoggerMessage(EventId = 3119, Level = LogLevel.Warning,
        Message = "Blob spill appender shutdown failed")]
    private static partial void LogAppenderShutdownFailed(ILogger logger, Exception exception);
}
