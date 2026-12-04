using System.Buffers.Binary;
using System.Text;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Adapts single-command OP_QUERY/OP_REPLY frames to the existing OP_MSG inspection
/// pipeline. The primary still receives the original legacy protocol.
/// </summary>
public static class LegacyCommandCodec
{
    public static byte[] BuildQuery(int requestId, string database, BsonDocument command, int flags = 0)
    {
        ArgumentException.ThrowIfNullOrEmpty(database);
        ArgumentNullException.ThrowIfNull(command);
        if (database.Contains('\0'))
        {
            throw Invalid("OP_QUERY database contains a nul character");
        }

        byte[] ns = Encoding.UTF8.GetBytes(database + ".$cmd\0");
        byte[] bson = command.ToBson();
        byte[] frame = new byte[MessageHeader.Size + 12 + ns.Length + bson.Length];
        new MessageHeader(frame.Length, requestId, 0, OpCode.Query).WriteTo(frame);
        Span<byte> payload = frame.AsSpan(MessageHeader.Size);
        BinaryPrimitives.WriteInt32LittleEndian(payload, flags);
        ns.CopyTo(payload[4..]);
        int cursor = 4 + ns.Length;
        BinaryPrimitives.WriteInt32LittleEndian(payload.Slice(cursor, 4), 0);
        BinaryPrimitives.WriteInt32LittleEndian(payload.Slice(cursor + 4, 4), -1);
        bson.CopyTo(payload[(cursor + 8)..]);
        return frame;
    }

    public static byte[] NormalizeQuery(ReadOnlySpan<byte> frame)
    {
        MessageHeader header = ValidateFrame(frame, OpCode.Query);
        ReadOnlySpan<byte> payload = frame[MessageHeader.Size..];
        OpQueryLayout layout = OpQueryParser.Parse(payload);
        if (!layout.FullCollectionName.EndsWith(".$cmd", StringComparison.Ordinal) ||
            layout.FullCollectionName.Length <= 5)
        {
            throw Invalid("OP_QUERY requires a command namespace (<database>.$cmd); use find/getMore commands for reads");
        }
        if ((layout.Flags & ~4) != 0 || layout.NumberToSkip != 0 ||
            layout.NumberToReturn is not (-1 or 1) ||
            layout.QueryDocOffset + layout.QueryDocLength != payload.Length)
        {
            throw Invalid("OP_QUERY command flags, skip, return count or projection are unsupported");
        }

        BsonDocument body = ReadBson(payload.Slice(layout.QueryDocOffset, layout.QueryDocLength));
        if (body.TryGetValue("$query", out BsonValue wrapped))
        {
            if (!wrapped.IsBsonDocument || body.GetElement(0).Name != "$query" ||
                body.Names.Any(name => name is not ("$query" or "$readPreference")))
            {
                throw Invalid("OP_QUERY command wrapper must contain $query and optional $readPreference only");
            }
            BsonDocument outer = body;
            body = wrapped.AsBsonDocument;
            if (outer.TryGetValue("$readPreference", out BsonValue readPreference))
            {
                body["$readPreference"] = readPreference;
            }
        }

        _ = BsonPeek.FirstKey(body.ToBson());
        if (body.TryGetValue("writeConcern", out BsonValue concern) && concern.IsBsonDocument &&
            concern.AsBsonDocument.TryGetValue("w", out BsonValue w) && w.IsNumeric && w.ToDouble() == 0)
        {
            throw Invalid("unacknowledged writes (writeConcern.w=0) are unsupported");
        }
        body["$db"] = layout.FullCollectionName[..^5];
        return OpMsgFrameBuilder.Build(header.RequestId, 0, body);
    }

    public static byte[] RewriteQuery(ReadOnlySpan<byte> original, ReadOnlySpan<byte> normalized)
    {
        MessageHeader header = ValidateFrame(original, OpCode.Query);
        ReadOnlySpan<byte> payload = original[MessageHeader.Size..];
        OpQueryLayout layout = OpQueryParser.Parse(payload);
        OpMsgLayout msg = OpMsgParser.Parse(normalized[MessageHeader.Size..]);
        BsonDocument body = ReadBson(normalized.Slice(MessageHeader.Size + msg.BodyDocumentOffset, msg.BodyDocumentLength));
        body.Remove("$db");
        BsonDocument outer = ReadBson(payload.Slice(layout.QueryDocOffset, layout.QueryDocLength));
        if (outer.Contains("$query"))
        {
            if (outer.Contains("$readPreference"))
            {
                if (outer["$query"].AsBsonDocument.TryGetValue("$readPreference", out BsonValue originalPreference))
                {
                    body["$readPreference"] = originalPreference;
                }
                else
                {
                    body.Remove("$readPreference");
                }
            }
            outer["$query"] = body;
            body = outer;
        }
        return BuildQuery(header.RequestId, layout.FullCollectionName[..^5], body, layout.Flags);
    }

    public static byte[] NormalizeReply(ReadOnlySpan<byte> frame)
    {
        MessageHeader header = ValidateFrame(frame, OpCode.Reply);
        return OpMsgFrameBuilder.Build(header.RequestId, header.ResponseTo, ReadReplyBody(frame));
    }

    public static BsonDocument ReadReplyBody(ReadOnlySpan<byte> frame)
    {
        _ = ValidateFrame(frame, OpCode.Reply);
        const int offset = MessageHeader.Size + 20;
        if (frame.Length < offset + 5)
        {
            throw Invalid("OP_REPLY command response is truncated");
        }
        int flags = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(MessageHeader.Size, 4));
        long cursor = BinaryPrimitives.ReadInt64LittleEndian(frame.Slice(MessageHeader.Size + 4, 8));
        int start = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(MessageHeader.Size + 12, 4));
        int count = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(MessageHeader.Size + 16, 4));
        const int allowedFlags = 2 | 8; // QueryFailure and the informational AwaitCapable bit.
        if ((flags & ~allowedFlags) != 0 || cursor != 0 || start != 0 || count != 1)
        {
            throw Invalid($"OP_REPLY command response must contain one document and no wire cursor (flags={flags}, cursor={cursor}, start={start}, count={count})");
        }
        BsonDocument body = ReadBson(frame[offset..]);
        if ((flags & 2) != 0)
        {
            body["ok"] = 0.0;
            if (body.TryGetValue("$err", out BsonValue error))
            {
                body["errmsg"] = error;
            }
        }
        return body;
    }

    private static MessageHeader ValidateFrame(ReadOnlySpan<byte> frame, OpCode expected)
    {
        if (frame.Length < MessageHeader.Size)
        {
            throw Invalid("legacy frame is smaller than its header");
        }
        MessageHeader header = MessageHeader.Parse(frame);
        if (header.OpCode != expected || header.MessageLength != frame.Length)
        {
            throw Invalid($"expected {expected} frame with matching declared length");
        }
        return header;
    }

    internal static BsonDocument ReadBson(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length < 5 || BinaryPrimitives.ReadInt32LittleEndian(bytes) != bytes.Length || bytes[^1] != 0)
        {
            throw Invalid("legacy command BSON has an invalid length or terminator");
        }
        try
        {
            return BsonSerializer.Deserialize<BsonDocument>(bytes.ToArray());
        }
        catch (Exception ex) when (ex is FormatException or EndOfStreamException or BsonSerializationException or ArgumentException)
        {
            throw Invalid($"legacy command BSON is malformed: {ex.Message}");
        }
    }

    private static FrameParseException Invalid(string message)
        => new(FrameRejectReason.MalformedBson, MongoErrorCode.FailedToParse, $"AzDocDBProxy_DualWrt: {message}");
}
