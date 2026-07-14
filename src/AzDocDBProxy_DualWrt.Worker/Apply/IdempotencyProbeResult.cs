using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Outcome of a single-doc probe used by the applier to disambiguate
/// <c>matched=0, upserted=0</c> on a guarded update (Fixes.md §2.4 decision row):
/// either the target document is genuinely absent (lost insert → <c>target_missing</c>)
/// or it exists with a stored optime that already met the envelope's optime
/// (stale redelivery → idempotent replay; complete the message).
///
/// <see cref="StoredOptimeSource"/> is consulted by Phase 8c (mixed_optime_source
/// detection): when the stored doc's optime provenance differs from the envelope's, the
/// applier DLQs rather than corrupting the per-_id ordering invariant.
/// </summary>
public readonly record struct IdempotencyProbeResult
{
    /// <summary>True when the document was found in the target collection.</summary>
    public bool Exists { get; init; }

    /// <summary>
    /// Stored <c>__dwp_optime__</c> when present. Null when the document exists but has
    /// no stored optime (legacy doc inserted before the mirror started writing riders)
    /// OR when the document is missing.
    /// </summary>
    public BsonTimestamp? StoredOpTime { get; init; }

    /// <summary>
    /// Stored <c>__dwp_optime_source__</c> when present. Null when the document is missing
    /// OR when the doc predates Phase 8c riders. Phase 8c treats a null stored source as
    /// compatible with any envelope source (i.e. no mismatch).
    /// </summary>
    public string? StoredOptimeSource { get; init; }

    public static IdempotencyProbeResult Missing { get; } = new()
    {
        Exists = false,
        StoredOpTime = null,
        StoredOptimeSource = null,
    };

    public static IdempotencyProbeResult Present(BsonTimestamp? storedOpTime, string? storedOptimeSource = null)
        => new() { Exists = true, StoredOpTime = storedOpTime, StoredOptimeSource = storedOptimeSource };
}
