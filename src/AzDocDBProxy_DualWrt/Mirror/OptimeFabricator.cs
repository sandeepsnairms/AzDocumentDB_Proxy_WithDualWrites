using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Mirror;

/// <summary>
/// Produces a strictly-monotonic <see cref="BsonTimestamp"/> for use as a fallback
/// <c>operationTime</c> when the primary's reply omits one (Fixes.md §3.1).
///
/// Encoding: <c>T = unix_seconds(now)</c>, <c>I = counter</c>. Within the same wall-clock
/// second, the counter increments by 1 per call. Across seconds, <c>T</c> advances and
/// <c>I</c> resets to 1. Wall-clock regressions (NTP step back) are clamped so the
/// generator NEVER emits a value &lt;= the previous one — this preserves the
/// monotone-per-_id invariant the worker's §2.4 idempotency guard depends on.
/// </summary>
public interface IOptimeFabricator
{
    BsonTimestamp NextOptime();
}

/// <summary>
/// Default implementation. Uses a single packed <c>long</c> ((T &lt;&lt; 32) | I) so the
/// CAS loop is lock-free and the read/update is one atomic word.
/// </summary>
public sealed class OptimeFabricator : IOptimeFabricator
{
    private readonly TimeProvider _timeProvider;
    private long _state; // upper 32 bits = T (seconds), lower 32 bits = I (counter)

    public OptimeFabricator(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
    }

    public BsonTimestamp NextOptime()
    {
        long nowSec = _timeProvider.GetUtcNow().ToUnixTimeSeconds();
        int nowT = (int)nowSec; // BsonTimestamp.Timestamp is int per spec; wraps in 2038 like real Mongo

        while (true)
        {
            long current = Interlocked.Read(ref _state);
            int prevT = (int)(current >> 32);
            int prevI = (int)(current & 0xFFFFFFFFL);

            int newT;
            int newI;
            if (nowT > prevT)
            {
                newT = nowT;
                newI = 1;
            }
            else
            {
                // Clock did not advance (or regressed) — keep T, bump I.
                newT = prevT;
                newI = prevI + 1;
            }

            long next = ((long)newT << 32) | ((uint)newI);
            if (Interlocked.CompareExchange(ref _state, next, current) == current)
            {
                return new BsonTimestamp(newT, newI);
            }
        }
    }
}
