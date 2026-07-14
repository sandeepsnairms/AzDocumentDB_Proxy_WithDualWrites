using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// SB-bound message describing a single write to be applied to the secondary.
/// Schema follows PLAN.md §6.1.4 with additions from Fixes.md §2.4 (operationTime for the optime guard).
///
/// Notes:
/// - <see cref="BsonPayload"/> is the per-document BSON pulled by <c>WritePayloadExtractor</c>
///   (an inserted doc for inserts; the <c>{q,u,...}</c> sub-doc for updates; the <c>{q,limit}</c>
///   sub-doc for deletes). It does NOT carry top-level command fields such as <c>lsid</c> or
///   <c>txnNumber</c>; those are stripped from the payload but are surfaced separately on the
///   envelope as <see cref="Lsid"/> / <see cref="TxnNumber"/> when present (Phase 3).
/// - <see cref="SessionId"/> = <c>hash(_id) mod K</c> with K from config; computed by
///   <c>SessionBucketing</c> on the proxy from the extracted <c>_id</c>.
/// - <see cref="OpId"/> is reserved for non-idempotent operators ($inc/$push/$pull); Phase 4.
/// - <see cref="OptimeSource"/> tells the worker whether <see cref="OperationTime"/> came from
///   the primary reply (<c>"backend"</c>) or was fabricated by the proxy (<c>"proxy"</c>) per
///   Fixes.md §3.1. Defaults to <c>"backend"</c> for back-compat with older call sites/tests.
/// - <see cref="DocumentKey"/> is the MongoDB-change-stream-style identity for the write
///   (Phase 1, PLAN.md): <c>{_id}</c> for inserts; the equality-predicate fields of <c>q</c>
///   for updates/deletes. Used by the worker's collator as the dedup key so multiple writes
///   targeting the same document within a flush window collapse to one bulk op.
/// - <see cref="Lsid"/> and <see cref="TxnNumber"/> are populated only for writes inside a
///   multi-document transaction (Phase 3). Wire format reserved in Phase 1; logic activates
///   in Phase 3.
/// - <see cref="DurabilityTracker"/> is set ONLY for envelopes the proxy must wait on
///   before writing the client's reply (PLAN.md Phase 4 opt-in <c>writeConcern:{w:"secondary"}</c>).
///   In-proc only — never serialized to Service Bus or the spill journal.
/// </summary>
public sealed record MirrorEnvelope(
    string Db,
    string Coll,
    string OpType,
    ReadOnlyMemory<byte> BsonPayload,
    long EnqueuedAtUnixMs,
    string SessionId,
    BsonTimestamp OperationTime,
    string? OpId = null,
    string OptimeSource = OptimeSources.Backend,
    BsonDocument? DocumentKey = null,
    Guid? Lsid = null,
    long? TxnNumber = null)
{
    /// <summary>
    /// In-proc only ack channel for Phase 4 synchronous mirror durability. Null on
    /// async-mirror envelopes (the common path).
    /// </summary>
    public MirrorDurabilityTracker? DurabilityTracker { get; init; }
}
