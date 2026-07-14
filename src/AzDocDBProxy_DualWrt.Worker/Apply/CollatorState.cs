using AzDocDBProxy_DualWrt.Worker.Apply;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Per-<c>(db, coll)</c> buffer used by <see cref="CollatingMirrorApplier"/>. Pending CRUD
/// envelopes are accumulated until a time- or size-trigger fires, then drained as a single
/// list for dispatch to the inner applier (PLAN.md Phase 1).
///
/// <para><b>Ordering &amp; correctness.</b> Envelopes are appended in arrival order and drained
/// in arrival order. The collator does NOT dedup by <c>DocumentKey</c> in Phase 1: wire-level
/// commands are pre-image, not post-image, so last-write-wins on the same key would silently
/// drop intent (e.g. an insert before an update). Phase 1 collation is a pure batching layer.
/// The <c>DocumentKey</c> field on the envelope is still required (carried via wire) so a
/// future phase can layer dedup or change-stream-style consolidation on top.</para>
///
/// <para><b>Thread-safety.</b> All members are guarded by a single intrinsic lock. The
/// state is shared by N session-processor tasks producing envelopes (writers) and one
/// background flush loop (drainer). Locks are held only for O(1) work — Add appends,
/// Drain swaps the list reference.</para>
/// </summary>
internal sealed class CollatorState
{
    private readonly object _lock = new();
    private List<PendingEnvelope> _buffer = new();
    private DateTime _firstAddedUtc = DateTime.MinValue;

    /// <summary>Number of pending envelopes (snapshot, no lock required to be exact).</summary>
    public int Count
    {
        get { lock (_lock) { return _buffer.Count; } }
    }

    /// <summary>UTC timestamp of the oldest pending envelope (or MinValue if empty).</summary>
    public DateTime FirstAddedUtc
    {
        get { lock (_lock) { return _firstAddedUtc; } }
    }

    public void Add(PendingEnvelope pending)
    {
        lock (_lock)
        {
            if (_buffer.Count == 0)
            {
                _firstAddedUtc = DateTime.UtcNow;
            }
            _buffer.Add(pending);
        }
    }

    /// <summary>
    /// If the buffer is non-empty AND either the time- or size-trigger condition is met,
    /// atomically swap the buffer for an empty one and return the drained list; otherwise
    /// return null.
    /// </summary>
    public List<PendingEnvelope>? DrainIfDue(DateTime nowUtc, int flushIntervalMs, int flushMaxDocs)
    {
        lock (_lock)
        {
            if (_buffer.Count == 0)
            {
                return null;
            }
            bool sizeReady = _buffer.Count >= flushMaxDocs;
            bool timeReady = (nowUtc - _firstAddedUtc).TotalMilliseconds >= flushIntervalMs;
            if (!sizeReady && !timeReady)
            {
                return null;
            }
            return SwapLocked();
        }
    }

    /// <summary>
    /// Unconditionally drain whatever is buffered (used for DDL barriers and shutdown).
    /// Returns an empty list if nothing is pending.
    /// </summary>
    public List<PendingEnvelope> DrainAll()
    {
        lock (_lock)
        {
            if (_buffer.Count == 0)
            {
                return new List<PendingEnvelope>(0);
            }
            return SwapLocked();
        }
    }

    private List<PendingEnvelope> SwapLocked()
    {
        List<PendingEnvelope> drained = _buffer;
        _buffer = new List<PendingEnvelope>();
        _firstAddedUtc = DateTime.MinValue;
        return drained;
    }
}

/// <summary>
/// One CRUD envelope awaiting flush, with the TCS that resolves when the envelope's
/// outcome is known (success or failure of the eventual bulk dispatch).
/// </summary>
internal readonly record struct PendingEnvelope(
    Core.Mirror.MirrorEnvelope Envelope,
    TaskCompletionSource<MirrorApplyOutcome> Tcs);
