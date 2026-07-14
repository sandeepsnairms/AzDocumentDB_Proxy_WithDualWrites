using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class OpMsgParserTests
{
    [Fact]
    public void Parses_minimal_kind0_only()
    {
        byte[] frame = OpMsgBuilder.Frame(new BsonDocument("ping", 1));
        ReadOnlySpan<byte> payload = frame.AsSpan(16);

        OpMsgLayout layout = OpMsgParser.Parse(payload);

        layout.Flags.Should().Be(0u);
        layout.BodyDocumentOffset.Should().Be(5); // 4 byte flags + 1 byte kind
        payload.Slice(layout.BodyDocumentOffset, layout.BodyDocumentLength).Length.Should().Be(layout.BodyDocumentLength);
    }

    [Fact]
    public void Parses_kind0_followed_by_kind1_documents()
    {
        byte[] frame = OpMsgBuilder.Frame(
            new BsonDocument { { "insert", "coll" }, { "$db", "test" } },
            sequences: [("documents", [new BsonDocument("a", 1), new BsonDocument("b", 2)])]);

        OpMsgLayout layout = OpMsgParser.Parse(frame.AsSpan(16));
        layout.BodyDocumentLength.Should().BeGreaterThan(0);
    }

    [Fact]
    public void Rejects_unknown_section_kind()
    {
        byte[] payload = OpMsgBuilder.RawPayload(
            flags: 0,
            sectionsRaw: [new byte[] { 7, 0, 0, 0, 0 }]); // section kind 7

        FluentActions.Invoking(() => OpMsgParser.Parse(payload))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.UnsupportedSectionKind);
    }

    [Fact]
    public void Rejects_kind1_with_unsupported_identifier()
    {
        byte[] section = OpMsgBuilder.Kind1Section("widgets", new BsonDocument("x", 1));
        byte[] body = OpMsgBuilder.Kind0SectionRaw(OpMsgBuilder.SerializeBson(new BsonDocument("insert", "c")));
        byte[] payload = OpMsgBuilder.RawPayload(0, body, section);

        FluentActions.Invoking(() => OpMsgParser.Parse(payload))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.UnsupportedKind1Identifier);
    }

    [Fact]
    public void Rejects_disallowed_flag_bits_inside_parse()
    {
        byte[] body = OpMsgBuilder.Kind0SectionRaw(OpMsgBuilder.SerializeBson(new BsonDocument("ping", 1)));
        byte[] payload = OpMsgBuilder.RawPayload(flags: 1u << 5, body);

        FluentActions.Invoking(() => OpMsgParser.Parse(payload))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.UnsupportedFlagBits);
    }

    [Fact]
    public void Rejects_missing_body_section()
    {
        byte[] section = OpMsgBuilder.Kind1Section("documents", new BsonDocument("a", 1));
        byte[] payload = OpMsgBuilder.RawPayload(0, section);

        FluentActions.Invoking(() => OpMsgParser.Parse(payload))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.MissingBodySection);
    }

    [Fact]
    public void Rejects_duplicate_body_section()
    {
        byte[] body1 = OpMsgBuilder.Kind0SectionRaw(OpMsgBuilder.SerializeBson(new BsonDocument("ping", 1)));
        byte[] body2 = OpMsgBuilder.Kind0SectionRaw(OpMsgBuilder.SerializeBson(new BsonDocument("ping", 2)));
        byte[] payload = OpMsgBuilder.RawPayload(0, body1, body2);

        FluentActions.Invoking(() => OpMsgParser.Parse(payload))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.DuplicateBodySection);
    }
}
