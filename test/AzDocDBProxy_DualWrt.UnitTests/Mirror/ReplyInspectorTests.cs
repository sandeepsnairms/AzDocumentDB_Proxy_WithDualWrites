using System.Buffers.Binary;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

public class ReplyInspectorTests
{
    private static readonly int[] ExpectedTwoIndices = new[] { 42, 777 };
    private static readonly int[] ExpectedDedupIndices = new[] { 5, 7 };
    private static readonly int[] ExpectedSingleIndex = new[] { 9 };
    [Fact]
    public void Returns_ok_true_when_primary_reports_ok_1_and_operationTime()
    {
        BsonTimestamp opTime = new(0x0123_4567, 0x4ABC_DEF0);
        BsonDocument reply = new()
        {
            { "n", 1 },
            { "operationTime", opTime },
            { "ok", 1.0 },
        };
        byte[] frame = Wire.OpMsgBuilder.Frame(reply, requestId: 99, responseTo: 1);

        ReplyVerdict verdict = ReplyInspector.Inspect(frame);

        verdict.Ok.Should().BeTrue();
        verdict.OperationTime.Should().NotBeNull();
        verdict.OperationTime!.Timestamp.Should().Be(opTime.Timestamp);
        verdict.OperationTime.Increment.Should().Be(opTime.Increment);
        verdict.ErrMsg.Should().BeNull();
    }

    [Fact]
    public void Returns_ok_false_when_primary_reports_ok_0_with_errmsg()
    {
        BsonDocument reply = new()
        {
            { "ok", 0.0 },
            { "errmsg", "duplicate key" },
            { "code", 11000 },
        };
        byte[] frame = Wire.OpMsgBuilder.Frame(reply, requestId: 99, responseTo: 1);

        ReplyVerdict verdict = ReplyInspector.Inspect(frame);

        verdict.Ok.Should().BeFalse();
        verdict.OperationTime.Should().BeNull();
        verdict.ErrMsg.Should().Be("duplicate key");
    }

    [Fact]
    public void Returns_failed_when_reply_opcode_is_not_OP_MSG()
    {
        byte[] frame = new byte[16];
        new MessageHeader(16, 1, 1, OpCode.Reply).WriteTo(frame);

        ReplyVerdict verdict = ReplyInspector.Inspect(frame);

        verdict.Ok.Should().BeFalse();
        verdict.ErrMsg.Should().Contain("opcode");
    }

    // -----------------------------------------------------------------------
    // PLAN.md Phase 2: writeErrors[] filter — primary returns ok:1 with partial
    // bulk failures. FailedIndices must list the rejected indices so the caller
    // can skip them when building mirror envelopes.
    // -----------------------------------------------------------------------

    [Fact]
    public void FailedIndices_is_null_when_no_writeErrors_array()
    {
        BsonTimestamp opTime = new(1, 1);
        BsonDocument reply = new()
        {
            { "n", 5 },
            { "operationTime", opTime },
            { "ok", 1.0 },
        };
        byte[] frame = Wire.OpMsgBuilder.Frame(reply, requestId: 1, responseTo: 1);

        ReplyVerdict verdict = ReplyInspector.Inspect(frame);

        verdict.Ok.Should().BeTrue();
        verdict.FailedIndices.Should().BeNull();
    }

    [Fact]
    public void FailedIndices_is_null_when_writeErrors_is_empty()
    {
        BsonTimestamp opTime = new(1, 1);
        BsonDocument reply = new()
        {
            { "n", 5 },
            { "writeErrors", new BsonArray() },
            { "operationTime", opTime },
            { "ok", 1.0 },
        };
        byte[] frame = Wire.OpMsgBuilder.Frame(reply, requestId: 1, responseTo: 1);

        ReplyVerdict verdict = ReplyInspector.Inspect(frame);

        verdict.Ok.Should().BeTrue();
        verdict.FailedIndices.Should().BeNull();
    }

    [Fact]
    public void FailedIndices_extracts_indices_from_partial_bulk_reply()
    {
        BsonTimestamp opTime = new(1, 1);
        BsonDocument reply = new()
        {
            { "n", 998 },
            {
                "writeErrors", new BsonArray
                {
                    new BsonDocument { { "index", 42 }, { "code", 11000 }, { "errmsg", "dup key" } },
                    new BsonDocument { { "index", 777 }, { "code", 11000 }, { "errmsg", "dup key" } },
                }
            },
            { "operationTime", opTime },
            { "ok", 1.0 },
        };
        byte[] frame = Wire.OpMsgBuilder.Frame(reply, requestId: 1, responseTo: 1);

        ReplyVerdict verdict = ReplyInspector.Inspect(frame);

        verdict.Ok.Should().BeTrue();
        verdict.FailedIndices.Should().NotBeNull();
        verdict.FailedIndices!.Should().BeEquivalentTo(ExpectedTwoIndices);
    }

    [Fact]
    public void FailedIndices_ignores_negative_indices_and_dedups()
    {
        BsonTimestamp opTime = new(1, 1);
        BsonDocument reply = new()
        {
            { "n", 3 },
            {
                "writeErrors", new BsonArray
                {
                    new BsonDocument { { "index", -1 } },
                    new BsonDocument { { "index", 5 } },
                    new BsonDocument { { "index", 5 } },
                    new BsonDocument { { "index", 7 } },
                }
            },
            { "operationTime", opTime },
            { "ok", 1.0 },
        };
        byte[] frame = Wire.OpMsgBuilder.Frame(reply, requestId: 1, responseTo: 1);

        ReplyVerdict verdict = ReplyInspector.Inspect(frame);

        verdict.FailedIndices.Should().NotBeNull();
        verdict.FailedIndices!.Should().BeEquivalentTo(ExpectedDedupIndices);
    }

    [Fact]
    public void FailedIndices_skips_entries_without_numeric_index()
    {
        BsonTimestamp opTime = new(1, 1);
        BsonDocument reply = new()
        {
            { "n", 2 },
            {
                "writeErrors", new BsonArray
                {
                    new BsonDocument { { "code", 11000 } },                       // no index
                    new BsonDocument { { "index", "not-a-number" } },             // non-numeric
                    new BsonDocument { { "index", 9 } },
                }
            },
            { "operationTime", opTime },
            { "ok", 1.0 },
        };
        byte[] frame = Wire.OpMsgBuilder.Frame(reply, requestId: 1, responseTo: 1);

        ReplyVerdict verdict = ReplyInspector.Inspect(frame);

        verdict.FailedIndices.Should().NotBeNull();
        verdict.FailedIndices!.Should().BeEquivalentTo(ExpectedSingleIndex);
    }
}
