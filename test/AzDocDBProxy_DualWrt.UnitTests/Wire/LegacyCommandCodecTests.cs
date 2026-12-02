using System.Buffers.Binary;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class LegacyCommandCodecTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Normalize_and_rewrite_preserve_command_wrapper_and_routing(bool wrapped)
    {
        BsonDocument insert = new()
        {
            ["insert"] = "docs",
            ["documents"] = new BsonArray { new BsonDocument("_id", 1) },
            ["writeConcern"] = new BsonDocument("w", "secondary"),
            ["$readPreference"] = new BsonDocument("mode", "secondary"),
        };
        BsonDocument query = wrapped
            ? new BsonDocument { ["$query"] = insert, ["$readPreference"] = new BsonDocument("mode", "primary") }
            : insert;
        byte[] original = LegacyCommandCodec.BuildQuery(29, "source", query, flags: 4);
        byte[] normalized = LegacyCommandCodec.NormalizeQuery(original);
        BsonDocument command = ReadMsg(normalized);
        command.GetElement(0).Name.Should().Be("insert");
        command["$db"].AsString.Should().Be("source");
        command["documents"].Should().Be(insert["documents"]);

        command["writeConcern"]["w"] = 1;
        byte[] rewritten = LegacyCommandCodec.RewriteQuery(original, OpMsgFrameBuilder.Build(29, 0, command));
        OpQueryLayout layout = OpQueryParser.Parse(rewritten.AsSpan(MessageHeader.Size));
        layout.Flags.Should().Be(4);
        layout.FullCollectionName.Should().Be("source.$cmd");
        BsonDocument actual = BsonSerializer.Deserialize<BsonDocument>(
            rewritten.AsSpan(MessageHeader.Size + layout.QueryDocOffset, layout.QueryDocLength).ToArray());
        actual.Contains("$query").Should().Be(wrapped);
        BsonDocument inner = wrapped ? actual["$query"].AsBsonDocument : actual;
        inner.Contains("$db").Should().BeFalse();
        inner["writeConcern"]["w"].AsInt32.Should().Be(1);
        inner["$readPreference"].Should().Be(insert["$readPreference"]);
        if (wrapped)
        {
            actual["$readPreference"].Should().Be(query["$readPreference"]);
        }
    }

    [Theory]
    [InlineData(2, 0, -1)]
    [InlineData(64, 0, -1)]
    [InlineData(0, 1, -1)]
    [InlineData(0, 0, 0)]
    public void Normalize_rejects_non_command_query_modes(int flags, int skip, int count)
    {
        byte[] frame = LegacyCommandCodec.BuildQuery(1, "db", new BsonDocument("find", "docs"), flags);
        OpQueryLayout layout = OpQueryParser.Parse(frame.AsSpan(MessageHeader.Size));
        int skipOffset = MessageHeader.Size + layout.QueryDocOffset - 8;
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(skipOffset, 4), skip);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(skipOffset + 4, 4), count);
        Action act = () => LegacyCommandCodec.NormalizeQuery(frame);
        act.Should().Throw<FrameParseException>();
    }

    [Fact]
    public void Normalize_rejects_unacknowledged_writes()
    {
        byte[] frame = LegacyCommandCodec.BuildQuery(1, "db", new BsonDocument
        {
            ["insert"] = "docs",
            ["writeConcern"] = new BsonDocument("w", 0),
        });
        Action act = () => LegacyCommandCodec.NormalizeQuery(frame);
        act.Should().Throw<FrameParseException>().WithMessage("*unacknowledged*");
    }

    [Theory]
    [InlineData("namespace")]
    [InlineData("projection")]
    [InlineData("wrapper")]
    [InlineData("bson")]
    public void Normalize_rejects_unsupported_or_malformed_shapes(string shape)
    {
        byte[] frame = LegacyCommandCodec.BuildQuery(1, "db", new BsonDocument("ping", 1));
        if (shape == "namespace")
        {
            frame[MessageHeader.Size + 4 + 3] = (byte)'x';
        }
        else if (shape == "projection")
        {
            frame = [.. frame, .. new BsonDocument("field", 1).ToBson()];
            new MessageHeader(frame.Length, 1, 0, OpCode.Query).WriteTo(frame);
        }
        else if (shape == "wrapper")
        {
            frame = LegacyCommandCodec.BuildQuery(1, "db", new BsonDocument
            {
                ["$query"] = new BsonDocument("ping", 1),
                ["$explain"] = true,
            });
        }
        else
        {
            frame[^1] = 1;
        }
        Action act = () => LegacyCommandCodec.NormalizeQuery(frame);
        act.Should().Throw<FrameParseException>();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(8)]
    public void Legacy_reply_preserves_failed_write_indices_and_missing_operation_time(int flags)
    {
        byte[] frame = OpReplyFrameBuilder.Build(7, 29, new BsonDocument
        {
            ["ok"] = 1,
            ["n"] = 1,
            ["writeErrors"] = new BsonArray { new BsonDocument { ["index"] = 0, ["code"] = 11000 } },
        });
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(MessageHeader.Size, 4), flags);
        ReplyVerdict result = ReplyInspector.Inspect(LegacyCommandCodec.NormalizeReply(frame));
        result.Ok.Should().BeTrue();
        result.OperationTime.Should().BeNull();
        result.FailedIndices.Should().BeEquivalentTo([0]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Legacy_command_and_query_errors_do_not_become_successes(bool queryFailure)
    {
        byte[] frame = queryFailure
            ? OpReplyFrameBuilder.BuildError(0, 29, 2, "BadValue", "rejected")
            : ReplyWriter.BuildError(0, 29, 2, "BadValue", "rejected", OpCode.Query);
        MessageHeader.Parse(frame).OpCode.Should().Be(OpCode.Reply);
        MessageHeader.Parse(frame).ResponseTo.Should().Be(29);
        ReplyVerdict result = ReplyInspector.Inspect(LegacyCommandCodec.NormalizeReply(frame));
        result.Ok.Should().BeFalse();
        result.ErrMsg.Should().Be("rejected");
    }

    [Fact]
    public void Legacy_reply_rejects_multiple_documents_or_wire_cursors()
    {
        byte[] frame = OpReplyFrameBuilder.Build(0, 1, new BsonDocument("ok", 1));
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(MessageHeader.Size + 16, 4), 2);
        Action act = () => LegacyCommandCodec.ReadReplyBody(frame);
        act.Should().Throw<FrameParseException>();
    }

    private static BsonDocument ReadMsg(byte[] frame)
    {
        OpMsgLayout layout = OpMsgParser.Parse(frame.AsSpan(MessageHeader.Size));
        return BsonSerializer.Deserialize<BsonDocument>(
            frame.AsSpan(MessageHeader.Size + layout.BodyDocumentOffset, layout.BodyDocumentLength).ToArray());
    }
}
