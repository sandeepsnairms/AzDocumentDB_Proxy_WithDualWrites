using System.Buffers.Binary;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Builds a single-document OP_REPLY frame (header + responseFlags + cursorId + startingFrom +
/// numberReturned + one BSON document). Used for legacy OP_QUERY handshake and command
/// responses. Command errors use a normal single-document reply with <c>ok:0</c>;
/// query-level failures use <see cref="BuildError"/> and the QueryFailure flag.
///
/// Response flags layout: bit 0 = CursorNotFound, bit 1 = QueryFailure, bit 3 = AwaitCapable.
/// For successful single-document replies the proxy emits flags=0; for error replies the
/// driver expects bit 1 set and a single error document containing <c>$err</c>/<c>code</c>.
/// </summary>
public static class OpReplyFrameBuilder
{
    private const int ResponseFlagsSuccess = 0;
    private const int ResponseFlagsQueryFailure = 1 << 1;

    public static byte[] Build(int requestId, int responseTo, BsonDocument body)
        => BuildInternal(requestId, responseTo, body, ResponseFlagsSuccess);

    public static byte[] BuildError(int requestId, int responseTo, int code, string codeName, string errmsg)
    {
        ArgumentException.ThrowIfNullOrEmpty(codeName);
        ArgumentException.ThrowIfNullOrEmpty(errmsg);

        BsonDocument doc = new()
        {
            { "$err", errmsg },
            { "code", code },
            { "codeName", codeName },
            { "ok", 0.0 },
        };
        return BuildInternal(requestId, responseTo, doc, ResponseFlagsQueryFailure);
    }

    private static byte[] BuildInternal(int requestId, int responseTo, BsonDocument body, int responseFlags)
    {
        ArgumentNullException.ThrowIfNull(body);

        byte[] bsonBytes = SerializeBson(body);

        // Payload: int32 responseFlags + int64 cursorId + int32 startingFrom + int32 numberReturned + body.
        int payloadLen = sizeof(int) + sizeof(long) + sizeof(int) + sizeof(int) + bsonBytes.Length;
        int totalLen = MessageHeader.Size + payloadLen;

        byte[] frame = new byte[totalLen];
        Span<byte> span = frame;

        new MessageHeader(totalLen, requestId, responseTo, OpCode.Reply).WriteTo(span);

        int cursor = MessageHeader.Size;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(cursor, 4), responseFlags);
        cursor += 4;
        BinaryPrimitives.WriteInt64LittleEndian(span.Slice(cursor, 8), 0L); // cursorId
        cursor += 8;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(cursor, 4), 0); // startingFrom
        cursor += 4;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(cursor, 4), 1); // numberReturned
        cursor += 4;
        bsonBytes.CopyTo(span[cursor..]);

        return frame;
    }

    private static byte[] SerializeBson(BsonDocument doc)
    {
        using MemoryStream ms = new();
        using BsonBinaryWriter writer = new(ms);
        BsonSerializer.Serialize(writer, doc);
        return ms.ToArray();
    }
}
