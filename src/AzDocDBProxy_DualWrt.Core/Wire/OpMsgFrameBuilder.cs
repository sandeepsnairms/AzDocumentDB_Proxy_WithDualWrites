using System.Buffers.Binary;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Builds a single-section OP_MSG frame (header + flagBits + kind-0 body document) from a
/// <see cref="BsonDocument"/>. Shared by the handshake reply writer (proxy → client) and the
/// hello probe request builder (proxy → backend). Always emits flagBits=0, no checksum.
/// </summary>
public static class OpMsgFrameBuilder
{
    public static byte[] Build(int requestId, int responseTo, BsonDocument body)
    {
        ArgumentNullException.ThrowIfNull(body);

        byte[] bsonBytes = SerializeBson(body);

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
