using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Parsed view of a backend's hello reply. Optional numeric/text fields are <c>null</c>
/// when the backend omitted them; the caller substitutes the current snapshot's value.
/// </summary>
public readonly record struct HelloProbeSnapshot(
    int MaxWireVersion,
    int MinWireVersion,
    int? MaxBsonObjectSize,
    int? MaxMessageSizeBytes,
    int? MaxWriteBatchSize,
    int? LogicalSessionTimeoutMinutes,
    IReadOnlyList<string>? SaslSupportedMechs);

/// <summary>
/// Parses an OP_MSG or single-document OP_REPLY hello response into a
/// <see cref="HelloProbeSnapshot"/>. Throws <see cref="FrameParseException"/> on
/// malformed frames and <see cref="InvalidOperationException"/> when <c>ok != 1</c>
/// or required wire-version fields are missing.
/// </summary>
public static class HelloProbeReplyParser
{
    public static HelloProbeSnapshot Parse(ReadOnlySpan<byte> frame)
    {
        if (frame.Length >= MessageHeader.Size && MessageHeader.Parse(frame).OpCode == OpCode.Reply)
        {
            frame = LegacyCommandCodec.NormalizeReply(frame);
        }
        MessageHeader header = MessageHeader.Parse(frame[..MessageHeader.Size]);
        if (header.OpCode != OpCode.Msg || header.MessageLength > frame.Length)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: hello reply opcode={header.OpCode} declaredLen={header.MessageLength} bufferLen={frame.Length}");
        }

        ReadOnlySpan<byte> payload = frame.Slice(MessageHeader.Size, header.MessageLength - MessageHeader.Size);
        OpMsgLayout layout = OpMsgParser.Parse(payload);
        ReadOnlySpan<byte> bodyBytes = payload.Slice(layout.BodyDocumentOffset, layout.BodyDocumentLength);

        BsonDocument doc;
        using (MemoryStream ms = new(bodyBytes.ToArray()))
        using (BsonBinaryReader reader = new(ms))
        {
            doc = BsonSerializer.Deserialize<BsonDocument>(reader);
        }

        if (!doc.TryGetValue("ok", out BsonValue okValue) || okValue.ToDouble() != 1.0)
        {
            string? errmsg = doc.TryGetValue("errmsg", out BsonValue ev) ? ev.AsString : null;
            throw new InvalidOperationException(
                $"AzDocDBProxy_DualWrt: hello reply ok!=1 ({errmsg ?? "<no errmsg>"})");
        }

        if (!doc.TryGetValue("maxWireVersion", out BsonValue maxWireVal) ||
            !doc.TryGetValue("minWireVersion", out BsonValue minWireVal))
        {
            throw new InvalidOperationException(
                "AzDocDBProxy_DualWrt: hello reply missing maxWireVersion/minWireVersion");
        }

        return new HelloProbeSnapshot(
            MaxWireVersion: maxWireVal.ToInt32(),
            MinWireVersion: minWireVal.ToInt32(),
            MaxBsonObjectSize: TryReadInt(doc, "maxBsonObjectSize"),
            MaxMessageSizeBytes: TryReadInt(doc, "maxMessageSizeBytes"),
            MaxWriteBatchSize: TryReadInt(doc, "maxWriteBatchSize"),
            LogicalSessionTimeoutMinutes: TryReadInt(doc, "logicalSessionTimeoutMinutes"),
            SaslSupportedMechs: TryReadStringArray(doc, "saslSupportedMechs"));
    }

    private static int? TryReadInt(BsonDocument doc, string field)
    {
        if (!doc.TryGetValue(field, out BsonValue value))
        {
            return null;
        }
        return value.IsNumeric ? value.ToInt32() : null;
    }

    private static List<string>? TryReadStringArray(BsonDocument doc, string field)
    {
        if (!doc.TryGetValue(field, out BsonValue value) || value is not BsonArray arr)
        {
            return null;
        }

        List<string> list = new(arr.Count);
        foreach (BsonValue v in arr)
        {
            if (v is BsonString s)
            {
                list.Add(s.Value);
            }
        }
        return list;
    }
}
