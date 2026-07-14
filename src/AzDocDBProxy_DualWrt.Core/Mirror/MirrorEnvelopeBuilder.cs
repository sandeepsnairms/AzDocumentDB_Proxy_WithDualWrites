using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// Pure builder that materializes <see cref="MirrorEnvelope"/> instances for a
/// write command's per-doc payload list. Extracted from <c>SessionLoop</c> so the
/// partial-bulk filter (PLAN.md Phase 2) is unit-testable without spinning up the
/// TCP listener or backend.
/// </summary>
public static class MirrorEnvelopeBuilder
{
    /// <summary>
    /// Builds one <see cref="MirrorEnvelope"/> per <see cref="WriteOpDoc"/>, in input order,
    /// SKIPPING any index present in <paramref name="failedIndices"/>. <paramref name="failedIndices"/>
    /// is sourced from the primary reply's <c>writeErrors[].index</c> (see <see cref="ReplyVerdict"/>),
    /// so the secondary cluster never receives ops the primary refused.
    ///
    /// <para>PLAN.md Phase 3: when <paramref name="txn"/>.<see cref="TransactionContext.InTransaction"/>
    /// is true, every envelope is routed to the per-txn SB session id
    /// (<see cref="TransactionContextExtractor.SessionIdFor"/>) and carries the
    /// <c>Lsid</c>/<c>TxnNumber</c> coordinates. Otherwise the normal _id-bucketed
    /// session id is used.</para>
    /// </summary>
    public static IReadOnlyList<MirrorEnvelope> BuildWriteEnvelopes(
        string command,
        string db,
        IReadOnlyList<WriteOpDoc> docs,
        IReadOnlySet<int>? failedIndices,
        BsonTimestamp optime,
        string optimeSource,
        long enqueuedAtUnixMs,
        int sessionBucketCount,
        TransactionContext txn = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(db);
        ArgumentNullException.ThrowIfNull(docs);
        ArgumentNullException.ThrowIfNull(optime);
        ArgumentNullException.ThrowIfNull(optimeSource);

        if (docs.Count == 0)
        {
            return Array.Empty<MirrorEnvelope>();
        }

        bool inTxn = txn.InTransaction;
        string? txnSessionId = inTxn
            ? TransactionContextExtractor.SessionIdFor(txn.Lsid!.Value, txn.TxnNumber!.Value)
            : null;
        Guid? lsid = inTxn ? txn.Lsid : null;
        long? txnNumber = inTxn ? txn.TxnNumber : null;

        int expected = failedIndices is null ? docs.Count : Math.Max(0, docs.Count - failedIndices.Count);
        List<MirrorEnvelope> envs = new(expected);
        for (int i = 0; i < docs.Count; i++)
        {
            if (failedIndices is not null && failedIndices.Contains(i))
            {
                continue;
            }
            WriteOpDoc d = docs[i];
            // Prefer DocumentKey-based bucketing so filter-by-business-key updates/deletes
            // (no top-level _id) fan out across buckets instead of collapsing onto the single
            // "<no-id>" bucket. BucketForDocumentKey still prefers _id when the key carries it,
            // so _id-keyed writes keep their existing bucket. Matches the blob-lane hasher
            // (BlobLaneHasher.LaneForDocumentKey). Fall back to id-only when no DocumentKey.
            string sessionId = txnSessionId ?? (d.DocumentKey is not null
                ? SessionBucketing.BucketForDocumentKey(d.DocumentKey, sessionBucketCount)
                : SessionBucketing.BucketFor(d.Id, sessionBucketCount));
            envs.Add(new MirrorEnvelope(
                Db: db,
                Coll: d.Coll,
                OpType: command,
                BsonPayload: d.Bson,
                EnqueuedAtUnixMs: enqueuedAtUnixMs,
                SessionId: sessionId,
                OperationTime: optime,
                OpId: null,
                OptimeSource: optimeSource,
                DocumentKey: d.DocumentKey,
                Lsid: lsid,
                TxnNumber: txnNumber));
        }
        return envs;
    }

    /// <summary>
    /// PLAN.md Phase 3: builds the synthetic control envelope for <c>commitTransaction</c>
    /// or <c>abortTransaction</c>. <see cref="MirrorEnvelope.Coll"/> is <c>"$cmd"</c> (the
    /// op is database-scoped, not collection-scoped), <see cref="MirrorEnvelope.BsonPayload"/>
    /// is empty (the worker only needs the OpType + lsid/txnNumber to decide commit-vs-abort),
    /// and <see cref="MirrorEnvelope.SessionId"/> matches the per-txn session id so it arrives
    /// strictly after every in-txn write on the same SB session.
    /// </summary>
    public static MirrorEnvelope BuildTxnControlEnvelope(
        string command,
        string db,
        Guid lsid,
        long txnNumber,
        BsonTimestamp optime,
        string optimeSource,
        long enqueuedAtUnixMs)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(db);
        ArgumentNullException.ThrowIfNull(optime);
        ArgumentNullException.ThrowIfNull(optimeSource);

        if (command is not ("commitTransaction" or "abortTransaction"))
        {
            throw new ArgumentException(
                $"MirrorEnvelopeBuilder: unsupported txn control command '{command}'", nameof(command));
        }

        return new MirrorEnvelope(
            Db: db,
            Coll: "$cmd",
            OpType: command,
            BsonPayload: ReadOnlyMemory<byte>.Empty,
            EnqueuedAtUnixMs: enqueuedAtUnixMs,
            SessionId: TransactionContextExtractor.SessionIdFor(lsid, txnNumber),
            OperationTime: optime,
            OpId: null,
            OptimeSource: optimeSource,
            DocumentKey: null,
            Lsid: lsid,
            TxnNumber: txnNumber);
    }
}
