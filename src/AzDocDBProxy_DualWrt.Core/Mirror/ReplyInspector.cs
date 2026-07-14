using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using AzDocDBProxy_DualWrt.Core.Wire;

namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// Decision returned by <see cref="ReplyInspector"/> about whether to release
/// the speculative mirror envelope. Per Fixes.md §3.1 (R9): envelope must NOT
/// be enqueued unless primary ok==1 AND operationTime is present.
///
/// <para><see cref="FailedIndices"/> (PLAN.md Phase 2): when the primary reply contains
/// a <c>writeErrors</c> array (partial-bulk failure), these are the zero-based
/// <c>index</c> values of the per-doc operations the primary rejected. The caller MUST
/// skip these indices when building mirror envelopes so the secondary cluster does not
/// receive docs the primary refused. Null when the reply has no <c>writeErrors</c>.</para>
/// </summary>
public readonly record struct ReplyVerdict(
    bool Ok,
    BsonTimestamp? OperationTime,
    string? ErrMsg,
    IReadOnlySet<int>? FailedIndices = null)
{
    public static ReplyVerdict Failed(string errmsg) => new(false, null, errmsg);
}

/// <summary>
/// Parses an OP_MSG reply body and extracts <c>ok</c> + <c>operationTime</c>.
/// Allocates a BsonDocument — acceptable on the reply path; the request hot path
/// (§4.1 budget) is unaffected.
/// </summary>
public static class ReplyInspector
{
    /// <summary>
    /// Inspects a full OP_MSG reply frame (header included). Returns the verdict;
    /// throws <see cref="FrameParseException"/> only if the reply itself is malformed.
    /// </summary>
    public static ReplyVerdict Inspect(ReadOnlySpan<byte> replyFrame)
    {
        MessageHeader header = MessageHeader.Parse(replyFrame[..MessageHeader.Size]);
        if (header.OpCode != OpCode.Msg)
        {
            return ReplyVerdict.Failed($"unexpected primary reply opcode {(int)header.OpCode}");
        }

        ReadOnlySpan<byte> payload = replyFrame[MessageHeader.Size..header.MessageLength];
        OpMsgLayout layout = OpMsgParser.Parse(payload);
        ReadOnlySpan<byte> bodyDoc = payload.Slice(layout.BodyDocumentOffset, layout.BodyDocumentLength);

        BsonDocument doc;
        using (MemoryStream ms = new(bodyDoc.ToArray()))
        using (BsonBinaryReader reader = new(ms))
        {
            doc = BsonSerializer.Deserialize<BsonDocument>(reader);
        }

        double okValue = doc.TryGetValue("ok", out BsonValue okVal) ? okVal.ToDouble() : 0.0;
        BsonTimestamp? operationTime = doc.TryGetValue("operationTime", out BsonValue tsVal) && tsVal.IsBsonTimestamp
            ? tsVal.AsBsonTimestamp
            : null;
        string? errmsg = doc.TryGetValue("errmsg", out BsonValue errVal) && errVal.IsString
            ? errVal.AsString
            : null;
        IReadOnlySet<int>? failedIndices = ExtractFailedIndices(doc);

        return new ReplyVerdict(okValue >= 0.9999, operationTime, errmsg, failedIndices);
    }

    /// <summary>
    /// Parses <c>writeErrors[].index</c> from the reply body. Returns null when the
    /// array is absent, empty, or contains no parsable indices. Negative or duplicate
    /// indices are filtered out by the HashSet semantics.
    /// </summary>
    private static HashSet<int>? ExtractFailedIndices(BsonDocument reply)
    {
        if (!reply.TryGetValue("writeErrors", out BsonValue weVal) || !weVal.IsBsonArray)
        {
            return null;
        }
        BsonArray we = weVal.AsBsonArray;
        if (we.Count == 0)
        {
            return null;
        }
        HashSet<int>? indices = null;
        foreach (BsonValue entry in we)
        {
            if (!entry.IsBsonDocument)
            {
                continue;
            }
            BsonDocument errDoc = entry.AsBsonDocument;
            if (!errDoc.TryGetValue("index", out BsonValue idxVal) || !idxVal.IsNumeric)
            {
                continue;
            }
            int idx = idxVal.ToInt32();
            if (idx < 0)
            {
                continue;
            }
            indices ??= new HashSet<int>();
            indices.Add(idx);
        }
        return indices;
    }
}
