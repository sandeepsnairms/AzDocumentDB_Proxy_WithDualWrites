using System.Buffers.Binary;
using System.Text;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public sealed class OpQueryParserTests
{
    [Fact]
    public void Parse_legacy_handshake_returns_layout()
    {
        BsonDocument body = new()
        {
            { "isMaster", 1 },
            { "client", new BsonDocument { { "application", new BsonDocument { { "name", "test" } } } } },
        };

        byte[] payload = BuildOpQueryPayload("admin.$cmd", body, flags: 0, numberToSkip: 0, numberToReturn: -1);

        OpQueryLayout layout = OpQueryParser.Parse(payload);

        layout.Flags.Should().Be(0);
        layout.FullCollectionName.Should().Be("admin.$cmd");
        layout.NumberToSkip.Should().Be(0);
        layout.NumberToReturn.Should().Be(-1);

        ReadOnlySpan<byte> queryBody = payload.AsSpan(layout.QueryDocOffset, layout.QueryDocLength);
        BsonPeek.FirstKey(queryBody).Should().Be("isMaster");
    }

    [Fact]
    public void Parse_truncated_payload_throws()
    {
        Action act = () => OpQueryParser.Parse(new byte[4]);
        act.Should().Throw<FrameParseException>()
            .Which.Reason.Should().Be(FrameRejectReason.Truncated);
    }

    [Fact]
    public void Parse_missing_cstring_terminator_throws()
    {
        byte[] payload = new byte[24];
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(0, 4), 0); // flags
        // bytes 4..end have no NUL terminator (all 0x41 'A')
        for (int i = 4; i < payload.Length; i++)
        {
            payload[i] = (byte)'A';
        }

        Action act = () => OpQueryParser.Parse(payload);
        act.Should().Throw<FrameParseException>()
            .Which.Reason.Should().Be(FrameRejectReason.MalformedBson);
    }

    [Fact]
    public void Parse_bson_length_out_of_range_throws()
    {
        BsonDocument body = new() { { "isMaster", 1 } };
        byte[] valid = BuildOpQueryPayload("admin.$cmd", body);

        // Corrupt the BSON length to an absurd value.
        int bsonOffset = valid.Length - SerializeBson(body).Length;
        BinaryPrimitives.WriteInt32LittleEndian(valid.AsSpan(bsonOffset, 4), 1_000_000);

        Action act = () => OpQueryParser.Parse(valid);
        act.Should().Throw<FrameParseException>()
            .Which.Reason.Should().Be(FrameRejectReason.MalformedBson);
    }

    private static byte[] BuildOpQueryPayload(
        string fullCollectionName,
        BsonDocument query,
        int flags = 0,
        int numberToSkip = 0,
        int numberToReturn = -1)
    {
        byte[] nameBytes = Encoding.UTF8.GetBytes(fullCollectionName);
        byte[] bsonBytes = SerializeBson(query);

        int len = 4 + nameBytes.Length + 1 + 4 + 4 + bsonBytes.Length;
        byte[] buf = new byte[len];
        Span<byte> span = buf;

        int o = 0;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(o, 4), flags); o += 4;
        nameBytes.CopyTo(span[o..]); o += nameBytes.Length;
        span[o++] = 0; // cstring nul
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(o, 4), numberToSkip); o += 4;
        BinaryPrimitives.WriteInt32LittleEndian(span.Slice(o, 4), numberToReturn); o += 4;
        bsonBytes.CopyTo(span[o..]);

        return buf;
    }

    private static byte[] SerializeBson(BsonDocument doc)
    {
        using MemoryStream ms = new();
        using BsonBinaryWriter writer = new(ms);
        BsonSerializer.Serialize(writer, doc);
        return ms.ToArray();
    }
}
