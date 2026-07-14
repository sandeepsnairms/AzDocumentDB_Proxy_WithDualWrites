using System.Buffers.Binary;
using AzDocDBProxy_DualWrt.Core.Wire;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// PLAN.md Phase 3: parses the session / transaction header out of an OP_MSG body —
/// <c>lsid.id</c> (UUID), <c>txnNumber</c>, and <c>autocommit</c>. Used both for
/// write commands (so per-doc envelopes can be routed to a per-txn SB session) and
/// for <c>commitTransaction</c> / <c>abortTransaction</c> control envelopes.
///
/// <para><b>Wire shape</b> (per MongoDB <c>sessions</c> spec):</para>
/// <code>
/// { ..., lsid: { id: BinData(4, &lt;16-byte uuid&gt;) }, txnNumber: NumberLong(...), autocommit: false, ... }
/// </code>
///
/// <para><see cref="InTransaction"/> is true when ALL of <see cref="Lsid"/>,
/// <see cref="TxnNumber"/> and <see cref="AutocommitFalse"/> are present. Single-statement
/// writes still carry <c>lsid</c> in modern drivers but omit <c>txnNumber</c> /
/// <c>autocommit:false</c> — those MUST NOT be treated as transactional.</para>
/// </summary>
public readonly record struct TransactionContext(Guid? Lsid, long? TxnNumber, bool AutocommitFalse)
{
    public static readonly TransactionContext None = new(null, null, false);

    public bool InTransaction =>
        Lsid.HasValue && TxnNumber.HasValue && AutocommitFalse;
}

/// <summary>
/// Extracts <see cref="TransactionContext"/> from a raw OP_MSG payload. The proxy
/// never authors transactions — it observes them flowing primary-ward and routes the
/// matching mirror envelopes to a per-txn SB session id so the worker collator can
/// buffer them until commit/abort.
/// </summary>
public static class TransactionContextExtractor
{
    private const byte SectionKindBody = 0;
    private const byte SectionKindDocumentSequence = 1;

    /// <summary>
    /// Parses the body document out of <paramref name="payload"/> (the OP_MSG payload,
    /// NOT including the 16-byte header) and extracts session / txn fields. Returns
    /// <see cref="TransactionContext.None"/> when the body is unavailable or unparsable
    /// (callers must NOT promote a missing context into a failure: per Fixes.md §3.1
    /// non-transactional writes are the common case and have no lsid).
    /// </summary>
    public static TransactionContext Extract(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < 5)
        {
            return TransactionContext.None;
        }

        uint flags = BinaryPrimitives.ReadUInt32LittleEndian(payload[..4]);
        bool checksumPresent = (flags & (uint)OpMsgFlags.ChecksumPresent) != 0;
        int end = checksumPresent ? payload.Length - 4 : payload.Length;
        int cursor = 4;

        while (cursor < end)
        {
            byte kind = payload[cursor++];
            switch (kind)
            {
                case SectionKindBody:
                {
                    if (cursor + 4 > end)
                    {
                        return TransactionContext.None;
                    }
                    int docLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
                    if (docLen < 5 || cursor + docLen > end)
                    {
                        return TransactionContext.None;
                    }
                    return ExtractFromBody(payload.Slice(cursor, docLen));
                }
                case SectionKindDocumentSequence:
                {
                    if (cursor + 4 > end)
                    {
                        return TransactionContext.None;
                    }
                    int sectionLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
                    cursor += sectionLen;
                    break;
                }
                default:
                    return TransactionContext.None;
            }
        }

        return TransactionContext.None;
    }

    /// <summary>
    /// Parses a deserialized body document. Exposed for callers that already have a
    /// <see cref="BsonDocument"/> in hand (avoids re-decoding).
    /// </summary>
    public static TransactionContext FromBody(BsonDocument body)
    {
        ArgumentNullException.ThrowIfNull(body);
        return ExtractFromBson(body);
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design", "CA1031:Do not catch general exception types",
        Justification = "Best-effort body parser: any BSON deserialization failure must " +
            "degrade to TransactionContext.None so the caller treats it as non-transactional " +
            "rather than surfacing a partial parse to the client.")]
    private static TransactionContext ExtractFromBody(ReadOnlySpan<byte> bodyDoc)
    {
        BsonDocument doc;
        try
        {
            using MemoryStream ms = new(bodyDoc.ToArray());
            using BsonBinaryReader reader = new(ms);
            doc = BsonSerializer.Deserialize<BsonDocument>(reader);
        }
        catch (Exception)
        {
            return TransactionContext.None;
        }
        return ExtractFromBson(doc);
    }

    private static TransactionContext ExtractFromBson(BsonDocument doc)
    {
        Guid? lsid = TryReadLsid(doc);
        long? txnNumber = TryReadTxnNumber(doc);
        bool autocommitFalse =
            doc.TryGetValue("autocommit", out BsonValue ac) && ac.IsBoolean && !ac.AsBoolean;
        return new TransactionContext(lsid, txnNumber, autocommitFalse);
    }

    private static Guid? TryReadLsid(BsonDocument doc)
    {
        if (!doc.TryGetValue("lsid", out BsonValue lsidVal) || !lsidVal.IsBsonDocument)
        {
            return null;
        }
        BsonDocument lsidDoc = lsidVal.AsBsonDocument;
        if (!lsidDoc.TryGetValue("id", out BsonValue idVal) || idVal.BsonType != BsonType.Binary)
        {
            return null;
        }
        BsonBinaryData bin = idVal.AsBsonBinaryData;
        if (bin.Bytes.Length != 16)
        {
            return null;
        }
        // Drivers MAY use subtype 4 (UUID) or subtype 3 (legacy UUID). Accept either —
        // we only need a stable 16-byte identifier for SB session routing.
        return new Guid(bin.Bytes);
    }

    private static long? TryReadTxnNumber(BsonDocument doc)
    {
        if (!doc.TryGetValue("txnNumber", out BsonValue txnVal))
        {
            return null;
        }
        return txnVal.BsonType switch
        {
            BsonType.Int64 => txnVal.AsInt64,
            BsonType.Int32 => txnVal.AsInt32,
            _ => null,
        };
    }

    /// <summary>
    /// Canonical SB session id for a transactional envelope: <c>"txn-{lsid:N}-{txnNumber}"</c>.
    /// All writes inside the same transaction route to this session, in arrival order, and
    /// the worker collator buffers them until commit/abort.
    /// </summary>
    public static string SessionIdFor(Guid lsid, long txnNumber) =>
        $"txn-{lsid:N}-{txnNumber}";
}
