using System.Buffers.Binary;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public sealed class OpReplyFrameBuilderTests
{
    [Fact]
    public void Build_emits_well_formed_single_document_reply()
    {
        BsonDocument doc = new()
        {
            { "ismaster", true },
            { "maxWireVersion", 17 },
            { "ok", 1.0 },
        };

        byte[] frame = OpReplyFrameBuilder.Build(requestId: 0, responseTo: 42, doc);

        // Header
        MessageHeader header = MessageHeader.Parse(frame);
        header.MessageLength.Should().Be(frame.Length);
        header.RequestId.Should().Be(0);
        header.ResponseTo.Should().Be(42);
        header.OpCode.Should().Be(OpCode.Reply);

        // Reply prologue
        ReadOnlySpan<byte> body = frame.AsSpan(MessageHeader.Size);
        BinaryPrimitives.ReadInt32LittleEndian(body[..4]).Should().Be(0); // responseFlags
        BinaryPrimitives.ReadInt64LittleEndian(body.Slice(4, 8)).Should().Be(0L); // cursorId
        BinaryPrimitives.ReadInt32LittleEndian(body.Slice(12, 4)).Should().Be(0); // startingFrom
        BinaryPrimitives.ReadInt32LittleEndian(body.Slice(16, 4)).Should().Be(1); // numberReturned

        // BSON round-trip
        ReadOnlySpan<byte> bson = body[20..];
        int bsonLen = BinaryPrimitives.ReadInt32LittleEndian(bson[..4]);
        bsonLen.Should().Be(bson.Length);

        using MemoryStream ms = new(bson.ToArray());
        using BsonBinaryReader reader = new(ms);
        BsonDocument decoded = BsonSerializer.Deserialize<BsonDocument>(reader);
        decoded["ismaster"].AsBoolean.Should().BeTrue();
        decoded["maxWireVersion"].AsInt32.Should().Be(17);
        decoded["ok"].AsDouble.Should().Be(1.0);
    }

    [Fact]
    public void BuildError_sets_query_failure_flag_and_error_fields()
    {
        byte[] frame = OpReplyFrameBuilder.BuildError(
            requestId: 0,
            responseTo: 7,
            code: MongoErrorCode.FailedToParse,
            codeName: "FailedToParse",
            errmsg: "test error");

        MessageHeader header = MessageHeader.Parse(frame);
        header.OpCode.Should().Be(OpCode.Reply);
        header.ResponseTo.Should().Be(7);

        ReadOnlySpan<byte> body = frame.AsSpan(MessageHeader.Size);
        BinaryPrimitives.ReadInt32LittleEndian(body[..4]).Should().Be(1 << 1); // QueryFailure bit
        BinaryPrimitives.ReadInt32LittleEndian(body.Slice(16, 4)).Should().Be(1); // numberReturned

        ReadOnlySpan<byte> bson = body[20..];
        using MemoryStream ms = new(bson.ToArray());
        using BsonBinaryReader reader = new(ms);
        BsonDocument decoded = BsonSerializer.Deserialize<BsonDocument>(reader);
        decoded["$err"].AsString.Should().Be("test error");
        decoded["code"].AsInt32.Should().Be(MongoErrorCode.FailedToParse);
        decoded["codeName"].AsString.Should().Be("FailedToParse");
        decoded["ok"].AsDouble.Should().Be(0.0);
    }
}
