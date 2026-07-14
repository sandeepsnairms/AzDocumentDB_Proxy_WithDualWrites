using System.Buffers.Binary;
using System.Text;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using AzDocDBProxy_DualWrt.Core.Wire;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

/// <summary>
/// Builds raw OP_MSG byte buffers for tests. Mirrors what mongosh/drivers put on the wire.
/// </summary>
internal static class OpMsgBuilder
{
    public static byte[] Frame(
        BsonDocument body,
        uint flags = 0,
        int requestId = 1,
        int responseTo = 0,
        IReadOnlyList<(string Identifier, IReadOnlyList<BsonDocument> Documents)>? sequences = null)
    {
        byte[] bodyBytes = SerializeBson(body);

        int sequencesLen = 0;
        List<byte[]> serializedSequences = [];
        if (sequences is not null)
        {
            foreach ((string id, IReadOnlyList<BsonDocument> docs) in sequences)
            {
                serializedSequences.Add(BuildKind1Section(id, docs));
            }
            foreach (byte[] seq in serializedSequences)
            {
                sequencesLen += seq.Length;
            }
        }

        int payloadLen = 4 /*flags*/ + 1 /*kind*/ + bodyBytes.Length + sequencesLen;
        int totalLen = 16 + payloadLen;
        byte[] frame = new byte[totalLen];
        Span<byte> span = frame;

        new MessageHeader(totalLen, requestId, responseTo, OpCode.Msg).WriteTo(span);
        BinaryPrimitives.WriteUInt32LittleEndian(span.Slice(16, 4), flags);
        span[20] = 0; // section kind 0
        bodyBytes.CopyTo(span[21..]);

        int offset = 21 + bodyBytes.Length;
        foreach (byte[] seq in serializedSequences)
        {
            seq.CopyTo(span[offset..]);
            offset += seq.Length;
        }

        return frame;
    }

    public static byte[] HeaderOnly(int messageLength, OpCode opCode, int requestId = 1, int responseTo = 0)
    {
        byte[] buf = new byte[16];
        new MessageHeader(messageLength, requestId, responseTo, opCode).WriteTo(buf);
        return buf;
    }

    public static byte[] RawPayload(uint flags, params byte[][] sectionsRaw)
    {
        int payloadLen = 4;
        foreach (byte[] s in sectionsRaw)
        {
            payloadLen += s.Length;
        }

        byte[] buf = new byte[payloadLen];
        BinaryPrimitives.WriteUInt32LittleEndian(buf.AsSpan(0, 4), flags);
        int offset = 4;
        foreach (byte[] s in sectionsRaw)
        {
            s.CopyTo(buf.AsSpan(offset));
            offset += s.Length;
        }

        return buf;
    }

    public static byte[] Kind1Section(string identifier, params BsonDocument[] documents)
    {
        return BuildKind1Section(identifier, documents);
    }

    public static byte[] Kind0SectionRaw(byte[] bsonBytes)
    {
        byte[] section = new byte[1 + bsonBytes.Length];
        section[0] = 0;
        bsonBytes.CopyTo(section.AsSpan(1));
        return section;
    }

    public static byte[] SerializeBson(BsonDocument doc)
    {
        using MemoryStream ms = new();
        using BsonBinaryWriter writer = new(ms);
        BsonSerializer.Serialize(writer, doc);
        return ms.ToArray();
    }

    private static byte[] BuildKind1Section(string identifier, IReadOnlyList<BsonDocument> documents)
    {
        byte[] idBytes = Encoding.UTF8.GetBytes(identifier);
        // section layout: kind(1) + int32 sectionLength + cstring(identifier) + concatenated BSON docs
        // sectionLength includes its own 4 bytes + cstring + docs
        int docsLen = 0;
        List<byte[]> docBytes = [];
        foreach (BsonDocument d in documents)
        {
            byte[] b = SerializeBson(d);
            docBytes.Add(b);
            docsLen += b.Length;
        }
        int sectionLen = 4 + idBytes.Length + 1 + docsLen;
        byte[] section = new byte[1 + sectionLen];
        section[0] = 1; // kind
        BinaryPrimitives.WriteInt32LittleEndian(section.AsSpan(1, 4), sectionLen);
        idBytes.CopyTo(section.AsSpan(5));
        section[5 + idBytes.Length] = 0; // cstring nul
        int offset = 5 + idBytes.Length + 1;
        foreach (byte[] b in docBytes)
        {
            b.CopyTo(section.AsSpan(offset));
            offset += b.Length;
        }

        return section;
    }
}
