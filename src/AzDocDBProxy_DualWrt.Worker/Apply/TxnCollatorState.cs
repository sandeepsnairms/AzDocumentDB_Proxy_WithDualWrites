using AzDocDBProxy_DualWrt.Core.Mirror;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Per-<c>(lsid, txnNumber)</c> buffer for in-flight transactional writes
/// (PLAN.md Phase 3). Holds pending envelopes (with TCSes) and the UTC moment the
/// transaction was first seen so the watchdog can expire stale entries.
///
/// <para><b>Lifecycle.</b>
/// <list type="bullet">
///   <item><b>Add:</b> CRUD envelope carrying matching <c>Lsid</c> + <c>TxnNumber</c>
///         is buffered in arrival order across all <c>(db, coll)</c> the txn touches.</item>
///   <item><b>DrainAll:</b> called on commit OR abort OR timeout — returns every pending
///         envelope; the buffer is emptied. The caller decides the outcome (commit:
///         re-route through normal collator; abort: complete TCS as <c>Completed</c>;
///         timeout: complete TCS as <c>TransientFailure</c>).</item>
/// </list></para>
///
/// <para><b>Thread-safety.</b> Single intrinsic lock; lock-held work is O(1) add or
/// O(n) list swap. Same pattern as <see cref="CollatorState"/>.</para>
/// </summary>
internal sealed class TxnCollatorState
{
    private readonly object _lock = new();
    private List<PendingEnvelope> _buffer = new();
    private DateTime _firstAddedUtc = DateTime.MinValue;

    /// <summary>UTC timestamp of the first buffered envelope (or MinValue if empty).</summary>
    public DateTime FirstAddedUtc
    {
        get { lock (_lock) { return _firstAddedUtc; } }
    }

    public int Count
    {
        get { lock (_lock) { return _buffer.Count; } }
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

    public List<PendingEnvelope> DrainAll()
    {
        lock (_lock)
        {
            if (_buffer.Count == 0)
            {
                return new List<PendingEnvelope>(0);
            }
            List<PendingEnvelope> drained = _buffer;
            _buffer = new List<PendingEnvelope>();
            _firstAddedUtc = DateTime.MinValue;
            return drained;
        }
    }
}
