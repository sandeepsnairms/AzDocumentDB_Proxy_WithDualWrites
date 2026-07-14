using System.Buffers.Binary;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Pass-through hello reply editor. Takes a hello reply frame produced by the backend
/// (either OP_MSG, or OP_REPLY when the client's request came in over legacy OP_QUERY)
/// and returns a client-facing reply frame with a small set of mandatory safety edits
/// applied to the body:
/// <list type="bullet">
///   <item>Clamp <c>maxWireVersion</c> down to <see cref="BackendCapabilities.ProxySupportedMaxWireVersion"/></item>
///   <item>Clamp <c>minWireVersion</c> up to <see cref="BackendCapabilities.ProxySupportedMinWireVersion"/></item>
///   <item>Remove <c>topologyVersion</c> — the proxy does not implement streaming SDAM
///         (drivers otherwise issue awaited hellos and expect <c>moreToCome</c>-streamed replies).</item>
///   <item>Replace <c>compression</c> with an empty array — the proxy does not negotiate
///         wire-level compression (Fixes.md §3.6).</item>
///   <item>Strip replica-set topology gossip fields (<c>hosts</c>, <c>primary</c>,
///         <c>secondaries</c>, <c>setName</c>, ...) as a safety net so drivers never try
///         to dial listed hosts directly, bypassing the proxy.</item>
/// </list>
/// Everything else — <c>msg</c>, <c>saslSupportedMechs</c>, <c>operationTime</c>,
/// <c>$clusterTime</c>, <c>internal.*</c>, <c>connectionId</c>,
/// <c>logicalSessionTimeoutMinutes</c>, <c>maxBsonObjectSize</c>, <c>maxMessageSizeBytes</c>,
/// <c>maxWriteBatchSize</c>, <c>readOnly</c>, <c>localTime</c>, <c>helloOk</c>,
/// <c>ismaster</c>/<c>isWritablePrimary</c>, ... — passes through verbatim so drivers
/// see backend fidelity.
/// </summary>
public static class HelloReplyEditor
{
    private static readonly string[] ReplsetFieldsToStrip =
    {
        "hosts", "primary", "secondaries", "setName", "setVersion",
        "electionId", "me", "passives", "arbiters", "hidden", "tags",
    };

    /// <summary>
    /// Edits an OP_MSG hello reply frame from the backend and produces a new OP_MSG
    /// frame with the client's requestId as its <c>responseTo</c>.
    /// </summary>
    /// <param name="backendFrame">Full OP_MSG reply frame from the backend, including header.</param>
    /// <param name="clientRequestId">
    /// The client's original hello request id — becomes the new frame's <c>responseTo</c>.
    /// </param>
    public static byte[] EditOpMsg(ReadOnlySpan<byte> backendFrame, int clientRequestId)
    {
        MessageHeader header = ParseHeaderOrThrow(backendFrame);
        if (header.OpCode != OpCode.Msg)
        {
            throw new FrameParseException(
                FrameRejectReason.LegacyOpCode,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: expected OP_MSG hello reply from backend, got {header.OpCode}");
        }

        BsonDocument body = ExtractOpMsgBody(backendFrame, header);
        ApplySafetyEdits(body);
        return OpMsgFrameBuilder.Build(requestId: 0, responseTo: clientRequestId, body);
    }

    /// <summary>
    /// Edits an OP_REPLY hello reply frame from the backend (produced in response to a
    /// legacy OP_QUERY initial-handshake hello) and produces a new OP_REPLY frame with
    /// the client's requestId as its <c>responseTo</c>.
    /// </summary>
    public static byte[] EditOpReply(ReadOnlySpan<byte> backendFrame, int clientRequestId)
    {
        MessageHeader header = ParseHeaderOrThrow(backendFrame);
        if (header.OpCode != OpCode.Reply)
        {
            throw new FrameParseException(
                FrameRejectReason.LegacyOpCode,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: expected OP_REPLY hello reply from backend, got {header.OpCode}");
        }

        BsonDocument body = ExtractOpReplyBody(backendFrame, header);
        ApplySafetyEdits(body);
        return OpReplyFrameBuilder.Build(requestId: 0, responseTo: clientRequestId, body);
    }

    private static void ApplySafetyEdits(BsonDocument body)
    {
        if (body.TryGetValue("maxWireVersion", out BsonValue maxWireVal) && maxWireVal.IsNumeric)
        {
            int clamped = Math.Min(maxWireVal.ToInt32(), BackendCapabilities.ProxySupportedMaxWireVersion);
            body.Set("maxWireVersion", clamped);
        }
        if (body.TryGetValue("minWireVersion", out BsonValue minWireVal) && minWireVal.IsNumeric)
        {
            int clamped = Math.Max(minWireVal.ToInt32(), BackendCapabilities.ProxySupportedMinWireVersion);
            body.Set("minWireVersion", clamped);
        }

        body.Remove("topologyVersion");
        body.Set("compression", new BsonArray());

        foreach (string field in ReplsetFieldsToStrip)
        {
            body.Remove(field);
        }
    }

    private static MessageHeader ParseHeaderOrThrow(ReadOnlySpan<byte> frame)
    {
        if (frame.Length < MessageHeader.Size)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: hello reply frame smaller than header ({frame.Length} < {MessageHeader.Size})");
        }
        MessageHeader header = MessageHeader.Parse(frame[..MessageHeader.Size]);
        if (header.MessageLength > frame.Length)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: hello reply declaredLen={header.MessageLength} bufferLen={frame.Length}");
        }
        return header;
    }

    private static BsonDocument ExtractOpMsgBody(ReadOnlySpan<byte> frame, MessageHeader header)
    {
        ReadOnlySpan<byte> payload = frame.Slice(MessageHeader.Size, header.MessageLength - MessageHeader.Size);
        OpMsgLayout layout = OpMsgParser.Parse(payload);
        if (layout.BodyDocumentOffset < 0 || layout.BodyDocumentLength <= 0)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_MSG hello reply missing kind-0 body section");
        }
        ReadOnlySpan<byte> bodyBytes = payload.Slice(layout.BodyDocumentOffset, layout.BodyDocumentLength);
        return Deserialize(bodyBytes);
    }

    private static BsonDocument ExtractOpReplyBody(ReadOnlySpan<byte> frame, MessageHeader header)
    {
        // OP_REPLY payload layout: int32 responseFlags + int64 cursorId + int32 startingFrom +
        // int32 numberReturned + one-or-more BSON docs. For hello, exactly one doc.
        const int OpReplyHeaderBytes = 4 + 8 + 4 + 4;
        int docOffset = MessageHeader.Size + OpReplyHeaderBytes;
        if (docOffset + 4 > header.MessageLength)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_REPLY hello reply payload too short for BSON length prefix");
        }
        int docLen = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(docOffset, 4));
        if (docLen < 5 || docOffset + docLen > header.MessageLength)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: OP_REPLY hello reply body length {docLen} invalid (docOffset={docOffset}, msgLen={header.MessageLength})");
        }
        return Deserialize(frame.Slice(docOffset, docLen));
    }

    private static BsonDocument Deserialize(ReadOnlySpan<byte> bodyBytes)
    {
        using MemoryStream ms = new(bodyBytes.ToArray(), writable: false);
        using BsonBinaryReader reader = new(ms);
        return BsonSerializer.Deserialize<BsonDocument>(reader);
    }
}
