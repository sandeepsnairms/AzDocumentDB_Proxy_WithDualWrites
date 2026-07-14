using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class HelloProbeReplyParserTests
{
    private static byte[] BuildReplyFrame(BsonDocument body)
        => OpMsgFrameBuilder.Build(requestId: 0, responseTo: 0, body);

    [Fact]
    public void Parse_extracts_wire_versions_and_limits_from_hello_reply()
    {
        // Build a hello reply body that matches what real backends emit, then round-trip
        // through the parser.
        BsonDocument body = new()
        {
            { "isWritablePrimary", true },
            { "helloOk", true },
            { "ok", 1.0 },
            { "maxWireVersion", 21 },
            { "minWireVersion", 7 },
            { "maxBsonObjectSize", 16 * 1024 * 1024 },
            { "maxMessageSizeBytes", 48_000_000 },
            { "maxWriteBatchSize", 100_000 },
            { "logicalSessionTimeoutMinutes", 30 },
            { "saslSupportedMechs", new BsonArray { "SCRAM-SHA-256" } },
        };
        byte[] frame = BuildReplyFrame(body);

        HelloProbeSnapshot snap = HelloProbeReplyParser.Parse(frame);

        snap.MaxWireVersion.Should().Be(21);
        snap.MinWireVersion.Should().Be(7);
        snap.MaxBsonObjectSize.Should().Be(16 * 1024 * 1024);
        snap.MaxMessageSizeBytes.Should().Be(48_000_000);
        snap.MaxWriteBatchSize.Should().Be(100_000);
        snap.LogicalSessionTimeoutMinutes.Should().Be(30);
        snap.SaslSupportedMechs.Should().BeEquivalentTo(["SCRAM-SHA-256"]);
    }

    [Fact]
    public void Parse_returns_null_for_optional_fields_when_absent()
    {
        BsonDocument body = new()
        {
            { "ok", 1.0 },
            { "maxWireVersion", 17 },
            { "minWireVersion", 6 },
        };
        byte[] frame = BuildReplyFrame(body);

        HelloProbeSnapshot snap = HelloProbeReplyParser.Parse(frame);

        snap.MaxWireVersion.Should().Be(17);
        snap.MinWireVersion.Should().Be(6);
        snap.MaxBsonObjectSize.Should().BeNull();
        snap.MaxMessageSizeBytes.Should().BeNull();
        snap.MaxWriteBatchSize.Should().BeNull();
        snap.LogicalSessionTimeoutMinutes.Should().BeNull();
        snap.SaslSupportedMechs.Should().BeNull();
    }

    [Fact]
    public void Parse_throws_when_ok_is_not_one()
    {
        BsonDocument body = new()
        {
            { "ok", 0.0 },
            { "errmsg", "primary unreachable" },
            { "maxWireVersion", 17 },
            { "minWireVersion", 6 },
        };
        byte[] frame = BuildReplyFrame(body);

        Action act = () => HelloProbeReplyParser.Parse(frame);

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("*ok!=1*primary unreachable*");
    }

    [Fact]
    public void Parse_throws_when_wire_version_fields_missing()
    {
        BsonDocument body = new() { { "ok", 1.0 } };
        byte[] frame = BuildReplyFrame(body);

        Action act = () => HelloProbeReplyParser.Parse(frame);

        act.Should().Throw<InvalidOperationException>()
            .WithMessage("*missing maxWireVersion/minWireVersion*");
    }
}
