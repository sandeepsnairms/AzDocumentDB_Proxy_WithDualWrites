using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Inspects the target collection for the document referenced by an envelope so
/// the applier can resolve ambiguous bulk outcomes (Fixes.md §2.4 decision row 5):
/// either treat <c>matched=0, upserted=0</c> as a stale redelivery (idempotent
/// replay → complete) or flag it as <c>target_missing</c> (lost insert → DLQ).
/// Also reused on DuplicateKey-on-insert to detect idempotent insert replays.
/// </summary>
public interface IIdempotencyProbe
{
    /// <summary>
    /// Returns the probe result for the document with the given <c>_id</c>:
    /// <see cref="IdempotencyProbeResult.Missing"/> when the document is absent,
    /// or <see cref="IdempotencyProbeResult.Present"/> with the stored
    /// <c>__dwp__.optime</c> (null when the doc exists but carries no marker).
    /// </summary>
    Task<IdempotencyProbeResult> ProbeAsync(string db, string coll, BsonValue id, CancellationToken cancellationToken);
}
