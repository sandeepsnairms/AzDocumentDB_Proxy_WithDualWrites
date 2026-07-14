namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// Node-local, append-only spill journal between the in-proc mirror ring and the
/// Service Bus sender (Fixes.md §5.5). Implementations MUST be safe to call from
/// multiple writer threads concurrently; readers are single-threaded by contract
/// (only the <c>ServiceBusSenderService</c> drains).
/// </summary>
public interface ISpillJournal : IAsyncDisposable
{
    /// <summary>
    /// Append a single envelope. Returns <c>true</c> if accepted, <c>false</c> if the journal is
    /// full (per <c>JournalOptions.MaxBytes</c>) or disabled. Must not block on I/O for &gt; 1 ms
    /// in <c>JournalMode.Async</c>; may block for the fsync window in <c>JournalMode.Sync</c>.
    /// </summary>
    bool TryWrite(MirrorEnvelope envelope);

    /// <summary>
    /// Read up to <paramref name="maxCount"/> pending envelopes starting from the read cursor.
    /// Does NOT advance the cursor — call <see cref="AckAsync"/> after a successful downstream send.
    /// </summary>
    ValueTask<IReadOnlyList<SpillEntry>> ReadBatchAsync(int maxCount, CancellationToken cancellationToken);

    /// <summary>
    /// Advance the read cursor past the given entries. Caller MUST pass entries in the order
    /// returned by <see cref="ReadBatchAsync"/>; the journal advances to the highest
    /// <see cref="SpillEntry.EndOffset"/> in the set.
    /// </summary>
    ValueTask AckAsync(IReadOnlyList<SpillEntry> entries, CancellationToken cancellationToken);

    /// <summary>Bytes currently on disk between the read cursor and the write cursor.</summary>
    long BytesPending { get; }

    /// <summary>Estimated envelopes lost on prior pod death (from checkpoint diff). Zero in the initial slice.</summary>
    long LostEnvelopesEstimate { get; }
}

/// <summary>An envelope read from the journal plus the on-disk offset immediately past it.</summary>
public readonly record struct SpillEntry(MirrorEnvelope Envelope, long EndOffset);

/// <summary>
/// No-op journal used when <c>JournalOptions.Mode == Off</c> or no spill path is configured.
/// <see cref="TryWrite"/> always returns <c>false</c>, so callers fall back to the normal
/// <c>OverflowPolicy</c> behavior on ring overflow.
/// </summary>
public sealed class NoopSpillJournal : ISpillJournal
{
    public bool TryWrite(MirrorEnvelope envelope) => false;

    public ValueTask<IReadOnlyList<SpillEntry>> ReadBatchAsync(int maxCount, CancellationToken cancellationToken)
        => ValueTask.FromResult<IReadOnlyList<SpillEntry>>(Array.Empty<SpillEntry>());

    public ValueTask AckAsync(IReadOnlyList<SpillEntry> entries, CancellationToken cancellationToken)
        => ValueTask.CompletedTask;

    public long BytesPending => 0;

    public long LostEnvelopesEstimate => 0;

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
