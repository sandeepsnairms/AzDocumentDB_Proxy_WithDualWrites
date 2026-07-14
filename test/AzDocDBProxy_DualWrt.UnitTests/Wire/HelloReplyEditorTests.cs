using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class HelloReplyEditorTests
{
    private static readonly string[] ReplsetGossipFields =
    {
        "setName", "setVersion", "hosts", "primary", "secondaries",
        "me", "electionId", "passives", "arbiters", "hidden", "tags",
    };

    private static readonly string[] ExpectedSaslMechs = { "SCRAM-SHA-256", "SCRAM-SHA-1" };

    private static BsonDocument SampleBackendHelloBody()
        => new()
        {
            { "isWritablePrimary", true },
            { "ismaster", true },
            { "helloOk", true },
            { "msg", "isdbgrid" },
            { "maxBsonObjectSize", 16 * 1024 * 1024 },
            { "maxMessageSizeBytes", 48_000_000 },
            { "maxWriteBatchSize", 100_000 },
            { "localTime", DateTime.UtcNow },
            { "logicalSessionTimeoutMinutes", 30 },
            { "connectionId", 12345 },
            { "minWireVersion", 0 },
            { "maxWireVersion", 25 },
            { "readOnly", false },
            { "compression", new BsonArray { "zstd", "zlib" } },
            {
                "topologyVersion",
                new BsonDocument
                {
                    { "processId", ObjectId.GenerateNewId() },
                    { "counter", 0L },
                }
            },
            { "saslSupportedMechs", new BsonArray { "SCRAM-SHA-256", "SCRAM-SHA-1" } },
            { "operationTime", new BsonTimestamp(1_700_000_000, 1) },
            {
                "$clusterTime",
                new BsonDocument
                {
                    { "clusterTime", new BsonTimestamp(1_700_000_000, 1) },
                    {
                        "signature",
                        new BsonDocument
                        {
                            { "hash", new BsonBinaryData(new byte[] { 1, 2, 3 }) },
                            { "keyId", 0L },
                        }
                    },
                }
            },
            {
                "internal",
                new BsonDocument
                {
                    { "documentdb_versions", new BsonArray { "1.0" } },
                }
            },
            // Replset gossip that MUST be stripped so drivers can't dial around the proxy.
            { "setName", "rs0" },
            { "setVersion", 3 },
            { "hosts", new BsonArray { "backend-a:27017", "backend-b:27017" } },
            { "primary", "backend-a:27017" },
            { "secondaries", new BsonArray { "backend-b:27017" } },
            { "me", "backend-a:27017" },
            { "electionId", ObjectId.GenerateNewId() },
            { "ok", 1.0 },
        };

    private static BsonDocument DeserializeOpMsgBody(byte[] frame)
    {
        MessageHeader header = MessageHeader.Parse(frame.AsSpan(0, MessageHeader.Size));
        ReadOnlySpan<byte> payload = frame.AsSpan(MessageHeader.Size, header.MessageLength - MessageHeader.Size);
        OpMsgLayout layout = OpMsgParser.Parse(payload);
        byte[] bodyBytes = payload.Slice(layout.BodyDocumentOffset, layout.BodyDocumentLength).ToArray();
        using MemoryStream ms = new(bodyBytes, writable: false);
        using BsonBinaryReader reader = new(ms);
        return BsonSerializer.Deserialize<BsonDocument>(reader);
    }

    private static BsonDocument DeserializeOpReplyBody(byte[] frame)
    {
        MessageHeader header = MessageHeader.Parse(frame.AsSpan(0, MessageHeader.Size));
        const int OpReplyPayloadHeader = 4 + 8 + 4 + 4;
        int docOffset = MessageHeader.Size + OpReplyPayloadHeader;
        int docLen = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(docOffset, 4));
        byte[] bodyBytes = frame.AsSpan(docOffset, docLen).ToArray();
        using MemoryStream ms = new(bodyBytes, writable: false);
        using BsonBinaryReader reader = new(ms);
        return BsonSerializer.Deserialize<BsonDocument>(reader);
    }

    private static MessageHeader ReadHeader(byte[] frame)
        => MessageHeader.Parse(frame.AsSpan(0, MessageHeader.Size));

    [Fact]
    public void EditOpMsg_clamps_wire_versions_and_strips_streaming_sdam()
    {
        byte[] backendFrame = OpMsgFrameBuilder.Build(requestId: 42, responseTo: 0, SampleBackendHelloBody());

        byte[] edited = HelloReplyEditor.EditOpMsg(backendFrame, clientRequestId: 99);

        MessageHeader header = ReadHeader(edited);
        header.OpCode.Should().Be(OpCode.Msg);
        header.ResponseTo.Should().Be(99);
        header.RequestId.Should().Be(0);

        BsonDocument body = DeserializeOpMsgBody(edited);
        body["maxWireVersion"].AsInt32.Should().Be(BackendCapabilities.ProxySupportedMaxWireVersion);
        body["minWireVersion"].AsInt32.Should().Be(BackendCapabilities.ProxySupportedMinWireVersion);
        body.Contains("topologyVersion").Should().BeFalse();
        body["compression"].AsBsonArray.Should().BeEmpty();
    }

    [Fact]
    public void EditOpMsg_strips_all_replset_gossip_fields()
    {
        byte[] backendFrame = OpMsgFrameBuilder.Build(requestId: 0, responseTo: 0, SampleBackendHelloBody());

        byte[] edited = HelloReplyEditor.EditOpMsg(backendFrame, clientRequestId: 0);
        BsonDocument body = DeserializeOpMsgBody(edited);

        foreach (string field in ReplsetGossipFields)
        {
            body.Contains(field).Should().BeFalse($"field '{field}' must be stripped so drivers cannot dial past the proxy");
        }
    }

    [Fact]
    public void EditOpMsg_preserves_backend_fidelity_fields()
    {
        byte[] backendFrame = OpMsgFrameBuilder.Build(requestId: 0, responseTo: 0, SampleBackendHelloBody());

        byte[] edited = HelloReplyEditor.EditOpMsg(backendFrame, clientRequestId: 0);
        BsonDocument body = DeserializeOpMsgBody(edited);

        body["msg"].AsString.Should().Be("isdbgrid");
        body["saslSupportedMechs"].AsBsonArray.Select(v => v.AsString)
            .Should().Contain(ExpectedSaslMechs);
        body["operationTime"].AsBsonTimestamp.Timestamp.Should().Be(1_700_000_000);
        body["operationTime"].AsBsonTimestamp.Increment.Should().Be(1);
        body["$clusterTime"].IsBsonDocument.Should().BeTrue();
        body["internal"]["documentdb_versions"].AsBsonArray[0].AsString.Should().Be("1.0");
        body["logicalSessionTimeoutMinutes"].AsInt32.Should().Be(30);
        body["maxBsonObjectSize"].AsInt32.Should().Be(16 * 1024 * 1024);
        body["maxMessageSizeBytes"].AsInt32.Should().Be(48_000_000);
        body["maxWriteBatchSize"].AsInt32.Should().Be(100_000);
        body["connectionId"].AsInt32.Should().Be(12345);
        body["isWritablePrimary"].AsBoolean.Should().BeTrue();
        body["ismaster"].AsBoolean.Should().BeTrue();
        body["helloOk"].AsBoolean.Should().BeTrue();
        body["ok"].AsDouble.Should().Be(1.0);
    }

    [Fact]
    public void EditOpMsg_raises_below_min_wire_version()
    {
        BsonDocument backendBody = SampleBackendHelloBody();
        backendBody.Set("minWireVersion", 0);
        backendBody.Set("maxWireVersion", 25);
        byte[] backendFrame = OpMsgFrameBuilder.Build(requestId: 0, responseTo: 0, backendBody);

        BsonDocument edited = DeserializeOpMsgBody(HelloReplyEditor.EditOpMsg(backendFrame, 0));

        // Backend advertises minWireVersion=0; proxy floor is ProxySupportedMinWireVersion.
        edited["minWireVersion"].AsInt32.Should().Be(BackendCapabilities.ProxySupportedMinWireVersion);
    }

    [Fact]
    public void EditOpMsg_leaves_wire_versions_alone_when_already_within_proxy_range()
    {
        BsonDocument backendBody = SampleBackendHelloBody();
        backendBody.Set("minWireVersion", BackendCapabilities.ProxySupportedMinWireVersion + 1);
        backendBody.Set("maxWireVersion", BackendCapabilities.ProxySupportedMaxWireVersion - 1);
        byte[] backendFrame = OpMsgFrameBuilder.Build(requestId: 0, responseTo: 0, backendBody);

        BsonDocument edited = DeserializeOpMsgBody(HelloReplyEditor.EditOpMsg(backendFrame, 0));

        edited["minWireVersion"].AsInt32.Should().Be(BackendCapabilities.ProxySupportedMinWireVersion + 1);
        edited["maxWireVersion"].AsInt32.Should().Be(BackendCapabilities.ProxySupportedMaxWireVersion - 1);
    }

    [Fact]
    public void EditOpReply_edits_body_and_sets_responseTo()
    {
        byte[] backendFrame = OpReplyFrameBuilder.Build(requestId: 77, responseTo: 0, SampleBackendHelloBody());

        byte[] edited = HelloReplyEditor.EditOpReply(backendFrame, clientRequestId: 500);

        MessageHeader header = ReadHeader(edited);
        header.OpCode.Should().Be(OpCode.Reply);
        header.ResponseTo.Should().Be(500);
        header.RequestId.Should().Be(0);

        BsonDocument body = DeserializeOpReplyBody(edited);
        body["maxWireVersion"].AsInt32.Should().Be(BackendCapabilities.ProxySupportedMaxWireVersion);
        body["compression"].AsBsonArray.Should().BeEmpty();
        body.Contains("topologyVersion").Should().BeFalse();
        body.Contains("hosts").Should().BeFalse();
        body["msg"].AsString.Should().Be("isdbgrid");
    }

    [Fact]
    public void EditOpMsg_throws_on_non_op_msg_frame()
    {
        byte[] frame = OpReplyFrameBuilder.Build(requestId: 0, responseTo: 0, SampleBackendHelloBody());

        Action act = () => HelloReplyEditor.EditOpMsg(frame, clientRequestId: 0);

        act.Should().Throw<FrameParseException>();
    }

    [Fact]
    public void EditOpReply_throws_on_non_op_reply_frame()
    {
        byte[] frame = OpMsgFrameBuilder.Build(requestId: 0, responseTo: 0, SampleBackendHelloBody());

        Action act = () => HelloReplyEditor.EditOpReply(frame, clientRequestId: 0);

        act.Should().Throw<FrameParseException>();
    }
}
