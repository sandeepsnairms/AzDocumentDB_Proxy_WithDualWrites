using System.Buffers;
using System.Buffers.Binary;
using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Mirror;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.Mirror;

/// <summary>
/// File-backed implementation of <see cref="ISpillJournal"/> (Fixes.md §5.5).
///
/// Disk layout:
///   - A single append-only data file at <c>JournalOptions.SpillPath</c>.
///   - Writers append <see cref="SpillFrame"/>-encoded envelopes under a per-instance lock.
///   - The single reader (SB sender) advances an in-memory <c>_readOffset</c>; on full drain
///     the file is truncated to length zero so disk usage stays bounded.
///
/// Concurrency:
///   - <see cref="TryWrite"/> is multi-writer safe (lock on _gate).
///   - <see cref="ReadBatchAsync"/> / <see cref="AckAsync"/> are single-reader by contract.
///
/// Durability:
///   - <see cref="JournalMode.Async"/>: write to FileStream buffer, no fsync. Loss window
///     bounded by OS pagecache flush (~ms).
///   - <see cref="JournalMode.Sync"/>: <c>FileStream.Flush(flushToDisk: true)</c> after every
///     accepted envelope. ~100–300 µs per write.
///
/// Recovery: on construction, any pre-existing file at <c>SpillPath</c> is scanned to rebuild
/// <c>_writeOffset</c>. Frames are replayed from the start (<c>_readOffset = 0</c>). On the
/// first malformed / truncated frame the file is truncated to the last good boundary.
/// </summary>
public sealed partial class FileSpillJournal : ISpillJournal
{
    private readonly JournalOptions _options;
    private readonly ILogger<FileSpillJournal> _logger;
    private readonly FileStream _file;
    private readonly Lock _gate = new();
    private readonly bool _syncFlush;
    private long _writeOffset;
    private long _readOffset;
    private bool _disposed;

    public FileSpillJournal(IOptions<JournalOptions> options, ILogger<FileSpillJournal> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));

        if (_options.Mode == JournalMode.Off)
        {
            throw new InvalidOperationException(
                $"{nameof(FileSpillJournal)} must not be constructed when {nameof(JournalOptions)}.{nameof(JournalOptions.Mode)} is Off. Use NoopSpillJournal.");
        }
        if (string.IsNullOrWhiteSpace(_options.SpillPath))
        {
            throw new InvalidOperationException(
                $"{nameof(JournalOptions)}.{nameof(JournalOptions.SpillPath)} must be set when Mode != Off.");
        }
        if (_options.MaxBytes <= 0)
        {
            throw new InvalidOperationException(
                $"{nameof(JournalOptions)}.{nameof(JournalOptions.MaxBytes)} must be > 0 (got {_options.MaxBytes}).");
        }

        string? dir = Path.GetDirectoryName(Path.GetFullPath(_options.SpillPath));
        if (!string.IsNullOrEmpty(dir))
        {
            Directory.CreateDirectory(dir);
        }

        _syncFlush = _options.Mode == JournalMode.Sync;
        _file = new FileStream(
            _options.SpillPath,
            FileMode.OpenOrCreate,
            FileAccess.ReadWrite,
            FileShare.None,
            bufferSize: 64 * 1024,
            options: FileOptions.SequentialScan);

        _writeOffset = RecoverWriteOffset();
        _readOffset = 0;

        LogOpened(_logger, _options.SpillPath, _options.Mode, _options.MaxBytes, _writeOffset);
    }

    private long RecoverWriteOffset()
    {
        long fileLen = _file.Length;
        if (fileLen == 0)
        {
            return 0;
        }

        long cursor = 0;
        _file.Seek(0, SeekOrigin.Begin);
        byte[] header = new byte[SpillFrame.HeaderSize];

        while (cursor < fileLen)
        {
            long remaining = fileLen - cursor;
            if (remaining < SpillFrame.HeaderSize + SpillFrame.TrailerSize)
            {
                break; // partial trailing frame; truncate below
            }

            int headerRead = _file.Read(header, 0, SpillFrame.HeaderSize);
            if (headerRead != SpillFrame.HeaderSize)
            {
                break;
            }

            uint bodyLen = BinaryPrimitives.ReadUInt32LittleEndian(header);
            if (bodyLen == 0 || bodyLen > SpillFrame.MaxBodyBytes)
            {
                break; // unrecoverable: rewind to last good boundary
            }

            int total = SpillFrame.HeaderSize + (int)bodyLen + SpillFrame.TrailerSize;
            if (cursor + total > fileLen)
            {
                break; // truncated frame
            }

            byte[] frame = ArrayPool<byte>.Shared.Rent(total);
            try
            {
                header.AsSpan().CopyTo(frame);
                _file.ReadExactly(frame, SpillFrame.HeaderSize, total - SpillFrame.HeaderSize);
                try
                {
                    SpillFrame.Read(frame.AsSpan(0, total), out int consumed);
                    cursor += consumed;
                }
                catch (InvalidDataException)
                {
                    // CRC mismatch or malformed content — stop at the last good boundary.
                    break;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(frame);
            }
        }

        if (cursor < fileLen)
        {
            LogRecoveryTruncate(_logger, _options.SpillPath, fileLen, cursor);
            _file.SetLength(cursor);
            _file.Seek(cursor, SeekOrigin.Begin);
        }

        return cursor;
    }

    public long BytesPending
    {
        get
        {
            lock (_gate)
            {
                return _writeOffset - _readOffset;
            }
        }
    }

    public long LostEnvelopesEstimate => 0; // checkpoint-diff tracking is a follow-up slice

    public bool TryWrite(MirrorEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ObjectDisposedException.ThrowIf(_disposed, this);

        int frameSize = SpillFrame.ComputeSize(envelope);
        byte[] rented = ArrayPool<byte>.Shared.Rent(frameSize);
        try
        {
            SpillFrame.Write(envelope, rented.AsSpan(0, frameSize));

            lock (_gate)
            {
                if (_writeOffset + frameSize > _options.MaxBytes)
                {
                    LogFull(_logger, _options.SpillPath, _writeOffset, frameSize, _options.MaxBytes);
                    return false;
                }

                _file.Seek(_writeOffset, SeekOrigin.Begin);
                _file.Write(rented, 0, frameSize);
                if (_syncFlush)
                {
                    _file.Flush(flushToDisk: true);
                }
                else
                {
                    _file.Flush(flushToDisk: false);
                }
                _writeOffset += frameSize;
            }
            return true;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    public ValueTask<IReadOnlyList<SpillEntry>> ReadBatchAsync(int maxCount, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (maxCount <= 0)
        {
            return ValueTask.FromResult<IReadOnlyList<SpillEntry>>(Array.Empty<SpillEntry>());
        }

        cancellationToken.ThrowIfCancellationRequested();

        List<SpillEntry> result = new(capacity: Math.Min(maxCount, 64));
        lock (_gate)
        {
            if (_readOffset >= _writeOffset)
            {
                return ValueTask.FromResult<IReadOnlyList<SpillEntry>>(Array.Empty<SpillEntry>());
            }

            long cursor = _readOffset;
            _file.Seek(cursor, SeekOrigin.Begin);

            byte[] header = new byte[SpillFrame.HeaderSize];
            while (result.Count < maxCount && cursor < _writeOffset)
            {
                _file.ReadExactly(header, 0, SpillFrame.HeaderSize);
                uint bodyLen = BinaryPrimitives.ReadUInt32LittleEndian(header);
                int total = SpillFrame.HeaderSize + (int)bodyLen + SpillFrame.TrailerSize;

                byte[] frame = ArrayPool<byte>.Shared.Rent(total);
                try
                {
                    header.AsSpan().CopyTo(frame);
                    _file.ReadExactly(frame, SpillFrame.HeaderSize, total - SpillFrame.HeaderSize);
                    MirrorEnvelope env = SpillFrame.Read(frame.AsSpan(0, total), out int consumed);
                    cursor += consumed;
                    result.Add(new SpillEntry(env, cursor));
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(frame);
                }
            }
        }
        return ValueTask.FromResult<IReadOnlyList<SpillEntry>>(result);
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

        lock (_gate)
        {
            if (highest > _readOffset)
            {
                _readOffset = highest;
            }
            if (_readOffset >= _writeOffset)
            {
                // Drained — truncate to keep disk usage at zero.
                _file.SetLength(0);
                _readOffset = 0;
                _writeOffset = 0;
            }
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return ValueTask.CompletedTask;
        }
        _disposed = true;
        try
        {
            _file.Flush(flushToDisk: true);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogFlushFailed(_logger, ex);
        }
        _file.Dispose();
        return ValueTask.CompletedTask;
    }

    [LoggerMessage(EventId = 3100, Level = LogLevel.Information,
        Message = "Spill journal opened: path={Path}, mode={Mode}, maxBytes={MaxBytes}, recoveredBytes={RecoveredBytes}")]
    private static partial void LogOpened(ILogger logger, string path, JournalMode mode, long maxBytes, long recoveredBytes);

    [LoggerMessage(EventId = 3101, Level = LogLevel.Warning,
        Message = "Spill journal full: path={Path}, currentBytes={CurrentBytes}, requiredBytes={RequiredBytes}, maxBytes={MaxBytes}")]
    private static partial void LogFull(ILogger logger, string path, long currentBytes, int requiredBytes, long maxBytes);

    [LoggerMessage(EventId = 3102, Level = LogLevel.Warning,
        Message = "Spill journal final flush failed on dispose")]
    private static partial void LogFlushFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 3103, Level = LogLevel.Warning,
        Message = "Spill journal recovery truncated trailing bytes: path={Path}, fileLength={FileLength}, lastGoodOffset={LastGoodOffset}")]
    private static partial void LogRecoveryTruncate(ILogger logger, string path, long fileLength, long lastGoodOffset);
}
