using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class HelloProbeRequestBuilderTests
{
    private static BsonDocument ParseRequestBody(byte[] frame)
    {
        MessageHeader header = MessageHeader.Parse(frame.AsSpan(0, MessageHeader.Size));
        header.OpCode.Should().Be(OpCode.Query);
        header.ResponseTo.Should().Be(0);

        ReadOnlySpan<byte> payload = frame.AsSpan(MessageHeader.Size, header.MessageLength - MessageHeader.Size);
        OpQueryLayout layout = OpQueryParser.Parse(payload);
        layout.Flags.Should().Be(0);
        layout.FullCollectionName.Should().Be("admin.$cmd");
        layout.NumberToReturn.Should().Be(-1);

        byte[] bodyBytes = payload.Slice(layout.QueryDocOffset, layout.QueryDocLength).ToArray();
        using MemoryStream ms = new(bodyBytes);
        using BsonBinaryReader reader = new(ms);
        return BsonSerializer.Deserialize<BsonDocument>(reader);
    }

    [Fact]
    public void Build_emits_legacy_hello_for_MongoDB_32_and_newer()
    {
        byte[] frame = HelloProbeRequestBuilder.Build(requestId: 17, saslSupportedMechs: null);

        BsonDocument body = ParseRequestBody(frame);
        body.GetElement(0).Name.Should().Be("isMaster");
        body["isMaster"].ToInt32().Should().Be(1);
        body.Contains("hello").Should().BeFalse();
        body.Contains("$db").Should().BeFalse();
        body["helloOk"].AsBoolean.Should().BeTrue();
        body.Contains("saslSupportedMechs").Should().BeFalse();
    }

    [Fact]
    public void Build_includes_saslSupportedMechs_when_provided()
    {
        byte[] frame = HelloProbeRequestBuilder.Build(
            requestId: 17,
            saslSupportedMechs: HelloProbeRequestBuilder.DefaultSaslSupportedMechs);

        BsonDocument body = ParseRequestBody(frame);
        body["saslSupportedMechs"].AsString.Should().Be("admin.__dwp_probe__");
    }

    [Fact]
    public void Build_carries_request_id_into_header()
    {
        byte[] frame = HelloProbeRequestBuilder.Build(requestId: 99, saslSupportedMechs: null);

        MessageHeader header = MessageHeader.Parse(frame.AsSpan(0, MessageHeader.Size));
        header.RequestId.Should().Be(99);
        header.MessageLength.Should().Be(frame.Length);
    }

    [Fact]
    public void Build_treats_empty_saslSupportedMechs_as_absent()
    {
        byte[] frame = HelloProbeRequestBuilder.Build(requestId: 1, saslSupportedMechs: string.Empty);

        BsonDocument body = ParseRequestBody(frame);
        body.Contains("saslSupportedMechs").Should().BeFalse();
    }
}
