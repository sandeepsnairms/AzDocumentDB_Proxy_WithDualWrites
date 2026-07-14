using System.Buffers.Binary;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class ReplyWriterTests
{
    [Fact]
    public void BuildError_produces_valid_OpMsg_with_canonical_envelope()
    {
        byte[] frame = ReplyWriter.BuildError(
            requestId: 42,
            responseTo: 100,
            code: MongoErrorCode.FailedToParse,
            codeName: "FailedToParse",
            errmsg: "AzDocDBProxy_DualWrt: unit test");

        // Header sanity.
        int declaredLen = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(0, 4));
        declaredLen.Should().Be(frame.Length);

        MessageHeader header = MessageHeader.Parse(frame.AsSpan(0, 16));
        header.OpCode.Should().Be(OpCode.Msg);
        header.RequestId.Should().Be(42);
        header.ResponseTo.Should().Be(100);

        // Payload should parse as a valid OP_MSG with a kind-0 body.
        OpMsgLayout layout = OpMsgParser.Parse(frame.AsSpan(16));
        layout.Flags.Should().Be(0u);

        ReadOnlySpan<byte> bodyDoc = frame.AsSpan(16 + layout.BodyDocumentOffset, layout.BodyDocumentLength);
        BsonDocument doc;
        using (MemoryStream ms = new(bodyDoc.ToArray()))
        using (BsonBinaryReader reader = new(ms))
        {
            doc = BsonSerializer.Deserialize<BsonDocument>(reader);
        }

        doc["ok"].AsDouble.Should().Be(0.0);
        doc["code"].AsInt32.Should().Be(MongoErrorCode.FailedToParse);
        doc["codeName"].AsString.Should().Be("FailedToParse");
        doc["errmsg"].AsString.Should().Contain("unit test");
    }
}
