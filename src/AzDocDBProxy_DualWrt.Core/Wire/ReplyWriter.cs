using System.Buffers.Binary;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Builds synthetic command replies in the client's protocol. Used when the proxy short-circuits
/// a request (gate failure, classifier reject, or — in early phases — the
/// "backend not yet implemented" placeholder).
/// </summary>
public static class ReplyWriter
{
    /// <summary>
    /// Builds OP_MSG (default) or OP_REPLY for an OP_QUERY request, carrying
    /// <c>{ok: 0, errmsg, code, codeName}</c> — the canonical Mongo error envelope.
    /// </summary>
    public static byte[] BuildError(
        int requestId, int responseTo, int code, string codeName, string errmsg, OpCode requestOpCode = OpCode.Msg)
    {
        ArgumentException.ThrowIfNullOrEmpty(codeName);
        ArgumentException.ThrowIfNullOrEmpty(errmsg);

        BsonDocument doc = new()
        {
            { "ok", 0.0 },
            { "errmsg", errmsg },
            { "code", code },
            { "codeName", codeName },
        };

        if (requestOpCode == OpCode.Query)
        {
            return OpReplyFrameBuilder.Build(requestId, responseTo, doc);
        }

        byte[] bsonBytes = SerializeBson(doc);

        // OP_MSG payload = uint32 flagBits + byte sectionKind + bsonDoc
        int payloadLen = sizeof(uint) + sizeof(byte) + bsonBytes.Length;
        int totalLen = MessageHeader.Size + payloadLen;

        byte[] frame = new byte[totalLen];
        Span<byte> span = frame;

        new MessageHeader(totalLen, requestId, responseTo, OpCode.Msg).WriteTo(span);

        BinaryPrimitives.WriteUInt32LittleEndian(span.Slice(MessageHeader.Size, 4), 0u);
        span[MessageHeader.Size + 4] = 0; // section kind 0 (body)
        bsonBytes.CopyTo(span[(MessageHeader.Size + 4 + 1)..]);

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
