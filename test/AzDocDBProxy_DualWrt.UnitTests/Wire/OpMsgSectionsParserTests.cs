using System.Buffers.Binary;
using System.Text;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

/// <summary>
/// Validates the full-layout shallow parser used by the raw-command mirror path.
/// Asserts zero-copy invariants: every reported document slice points back at the
/// original payload bytes verbatim.
/// </summary>
public sealed class OpMsgSectionsParserTests
{
    [Fact]
    public void ParseSections_Insert_WithKind1Documents_ReturnsBodyAndDocumentSlices()
    {
        BsonDocument body = new()
        {
            ["insert"] = "users",
            ["$db"] = "app",
            ["ordered"] = true,
        };
        BsonDocument d1 = new() { ["_id"] = 1, ["name"] = "Ada" };
        BsonDocument d2 = new() { ["_id"] = 2, ["name"] = "Bob" };
        byte[] frame = OpMsgBuilder.Frame(
            body,
            sequences: new[] { ("documents", (IReadOnlyList<BsonDocument>)new[] { d1, d2 }) });

        // Payload is everything after the 16-byte MessageHeader.
        ReadOnlySpan<byte> payload = frame.AsSpan(16);
        OpMsgSections layout = OpMsgParser.ParseSections(payload);

        layout.Flags.Should().Be(0u);
        layout.ChecksumPresent.Should().BeFalse();
        layout.Body.Length.Should().BeGreaterThan(5);
        layout.PayloadSections.Should().HaveCount(1);

        OpMsgPayloadSection section = layout.PayloadSections[0];
        section.Identifier.Should().Be("documents");
        section.Documents.Should().HaveCount(2);

        // Zero-copy invariant: re-deserializing the slice yields the original document.
        BsonDocument round1 = BsonSerializer.Deserialize<BsonDocument>(
            payload.Slice(section.Documents[0].Offset, section.Documents[0].Length).ToArray());
        round1["_id"].AsInt32.Should().Be(1);
        round1["name"].AsString.Should().Be("Ada");

        BsonDocument round2 = BsonSerializer.Deserialize<BsonDocument>(
            payload.Slice(section.Documents[1].Offset, section.Documents[1].Length).ToArray());
        round2["_id"].AsInt32.Should().Be(2);
    }

    [Fact]
    public void ParseSections_Update_AcceptsUpdatesIdentifier()
    {
        BsonDocument body = new() { ["update"] = "users", ["$db"] = "app" };
        BsonDocument u1 = new()
        {
            ["q"] = new BsonDocument("_id", 1),
            ["u"] = new BsonDocument("$set", new BsonDocument("v", 99)),
        };
        byte[] frame = OpMsgBuilder.Frame(
            body,
            sequences: new[] { ("updates", (IReadOnlyList<BsonDocument>)new[] { u1 }) });

        OpMsgSections layout = OpMsgParser.ParseSections(frame.AsSpan(16));

        layout.PayloadSections.Should().ContainSingle();
        layout.PayloadSections[0].Identifier.Should().Be("updates");
        layout.PayloadSections[0].Documents.Should().HaveCount(1);
    }

    [Fact]
    public void ParseSections_Delete_AcceptsDeletesIdentifier()
    {
        BsonDocument body = new() { ["delete"] = "users", ["$db"] = "app" };
        BsonDocument del = new()
        {
            ["q"] = new BsonDocument("_id", 7),
            ["limit"] = 1,
        };
        byte[] frame = OpMsgBuilder.Frame(
            body,
            sequences: new[] { ("deletes", (IReadOnlyList<BsonDocument>)new[] { del }) });

        OpMsgSections layout = OpMsgParser.ParseSections(frame.AsSpan(16));

        layout.PayloadSections.Should().ContainSingle();
        layout.PayloadSections[0].Identifier.Should().Be("deletes");
    }

    [Fact]
    public void ParseSections_BulkWrite_AcceptsArbitraryKind1Identifiers()
    {
        // bulkWrite uses identifiers 'ops' and 'nsInfo' which the proxy-side Parse()
        // rejects. ParseSections must accept them so the raw-command applier can replay.
        BsonDocument body = new() { ["bulkWrite"] = 1, ["$db"] = "admin" };
        BsonDocument op = new() { ["insert"] = 0, ["document"] = new BsonDocument("_id", 1) };
        BsonDocument ns = new() { ["ns"] = "app.users" };
        byte[] frame = OpMsgBuilder.Frame(
            body,
            sequences: new[]
            {
                ("ops", (IReadOnlyList<BsonDocument>)new[] { op }),
                ("nsInfo", (IReadOnlyList<BsonDocument>)new[] { ns }),
            });

        OpMsgSections layout = OpMsgParser.ParseSections(frame.AsSpan(16));

        layout.PayloadSections.Should().HaveCount(2);
        layout.PayloadSections[0].Identifier.Should().Be("ops");
        layout.PayloadSections[1].Identifier.Should().Be("nsInfo");
    }

    [Fact]
    public void ParseSections_NoPayloadSections_ReturnsEmptyList()
    {
        // DDL: createIndexes embeds the index spec inline in the body; no Kind-1 sections.
        BsonDocument body = new()
        {
            ["createIndexes"] = "users",
            ["$db"] = "app",
            ["indexes"] = new BsonArray
            {
                new BsonDocument { ["key"] = new BsonDocument("email", 1), ["name"] = "email_1" },
            },
        };
        byte[] frame = OpMsgBuilder.Frame(body);

        OpMsgSections layout = OpMsgParser.ParseSections(frame.AsSpan(16));

        layout.PayloadSections.Should().BeEmpty();
        layout.Body.Length.Should().BeGreaterThan(5);
    }

    [Fact]
    public void ParseSections_ChecksumPresent_StripsTrailerFromScan()
    {
        BsonDocument body = new() { ["insert"] = "users", ["$db"] = "app" };
        BsonDocument d1 = new() { ["_id"] = 1 };
        byte[] frame = OpMsgBuilder.Frame(
            body,
            flags: (uint)OpMsgFlags.ChecksumPresent,
            sequences: new[] { ("documents", (IReadOnlyList<BsonDocument>)new[] { d1 }) });
        // Append a fake CRC32C trailer so the payload is well-formed.
        byte[] withCrc = new byte[frame.Length + 4];
        frame.AsSpan().CopyTo(withCrc);
        BinaryPrimitives.WriteUInt32LittleEndian(withCrc.AsSpan(frame.Length, 4), 0xDEADBEEF);
        // Patch the MessageHeader length to include the trailer.
        BinaryPrimitives.WriteInt32LittleEndian(withCrc.AsSpan(0, 4), withCrc.Length);

        OpMsgSections layout = OpMsgParser.ParseSections(withCrc.AsSpan(16));

        layout.ChecksumPresent.Should().BeTrue();
        layout.PayloadSections.Should().ContainSingle();
        layout.PayloadSections[0].Identifier.Should().Be("documents");
    }

    [Fact]
    public void ParseSections_MissingBody_Throws()
    {
        // Only flagBits + one kind-1 section, no kind-0 body.
        BsonDocument d1 = new() { ["_id"] = 1 };
        byte[] kind1 = OpMsgBuilder.Kind1Section("documents", d1);
        byte[] payload = OpMsgBuilder.RawPayload(flags: 0u, kind1);

        Action act = () => OpMsgParser.ParseSections(payload);

        act.Should().Throw<FrameParseException>()
           .Where(e => e.Reason == FrameRejectReason.MissingBodySection);
    }

    [Fact]
    public void ParseSections_DuplicateBody_Throws()
    {
        byte[] bodyBytes = OpMsgBuilder.SerializeBson(new BsonDocument { ["ping"] = 1 });
        byte[] kind0a = OpMsgBuilder.Kind0SectionRaw(bodyBytes);
        byte[] kind0b = OpMsgBuilder.Kind0SectionRaw(bodyBytes);
        byte[] payload = OpMsgBuilder.RawPayload(flags: 0u, kind0a, kind0b);

        Action act = () => OpMsgParser.ParseSections(payload);

        act.Should().Throw<FrameParseException>()
           .Where(e => e.Reason == FrameRejectReason.DuplicateBodySection);
    }

    [Fact]
    public void ParseSections_TruncatedKind1DocumentLength_Throws()
    {
        // Hand-craft a kind-1 section whose document declares a length larger than what's
        // actually present so the per-doc scanner trips Truncated.
        const string identifier = "documents";
        byte[] idBytes = Encoding.UTF8.GetBytes(identifier);

        // Document body: declared 50 bytes but only 8 actual bytes follow (4-byte length
        // prefix saying 50 + 4 trailing bytes).
        int actualDocBytes = 8;
        byte[] badDoc = new byte[actualDocBytes];
        BinaryPrimitives.WriteInt32LittleEndian(badDoc.AsSpan(0, 4), 50);

        int sectionLen = 4 + idBytes.Length + 1 + actualDocBytes;
        byte[] kind1 = new byte[1 + sectionLen];
        kind1[0] = 1;
        BinaryPrimitives.WriteInt32LittleEndian(kind1.AsSpan(1, 4), sectionLen);
        idBytes.CopyTo(kind1.AsSpan(5));
        kind1[5 + idBytes.Length] = 0; // nul-terminate identifier
        badDoc.CopyTo(kind1.AsSpan(5 + idBytes.Length + 1));

        byte[] bodyBytes = OpMsgBuilder.SerializeBson(new BsonDocument { ["insert"] = "u", ["$db"] = "d" });
        byte[] kind0 = OpMsgBuilder.Kind0SectionRaw(bodyBytes);
        byte[] payload = OpMsgBuilder.RawPayload(flags: 0u, kind0, kind1);

        Action act = () => OpMsgParser.ParseSections(payload);

        act.Should().Throw<FrameParseException>()
           .Where(e => e.Reason == FrameRejectReason.Truncated);
    }
}
