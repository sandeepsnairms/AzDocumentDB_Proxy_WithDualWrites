using System.Buffers.Binary;
using System.Text;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class LegacyReadValidatorTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(2 | 4 | 8 | 16 | 32 | 128)]
    public void Accepts_collection_queries_with_projection_and_read_flags(int flags)
    {
        byte[] frame = Query(flags);
        LegacyReadValidator.Validate(frame);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(64)]
    [InlineData(256)]
    public void Rejects_reserved_exhaust_and_unknown_query_flags(int flags)
        => Rejects(Query(flags));

    [Fact]
    public void Rejects_malformed_query_and_projection_BSON()
    {
        byte[] frame = Query(0);
        frame[^1] = 1;
        Rejects(frame);
        frame = Query(0);
        int queryOffset = MessageHeader.Size + OpQueryParser.Parse(frame.AsSpan(MessageHeader.Size)).QueryDocOffset;
        frame[queryOffset + 4] = 0xff;
        Rejects(frame);
    }

    [Theory]
    [InlineData("d.c")]
    [InlineData("shop.orders.archive")]
    public void Accepts_getMore_with_collection_namespace(string ns)
        => LegacyReadValidator.Validate(GetMore(ns));

    [Theory]
    [InlineData("orders")]
    [InlineData(".orders")]
    [InlineData("shop.")]
    [InlineData("shop.$cmd")]
    public void Rejects_getMore_without_collection_namespace(string ns)
        => Rejects(GetMore(ns));

    [Fact]
    public void Rejects_malformed_getMore_envelopes()
    {
        byte[] frame = GetMore("d.c");
        frame[MessageHeader.Size] = 1;
        Rejects(frame);
        frame = GetMore("d.c");
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(frame.Length - 12), -1);
        Rejects(frame);
        Rejects(Frame(OpCode.GetMore, new byte[8]));
        Rejects(Frame(OpCode.GetMore, [.. GetMore("d.c").AsSpan(MessageHeader.Size).ToArray(), 0]));
    }

    [Fact]
    public void Accepts_killCursors_only_with_matching_bounded_count_and_reserved_field()
    {
        byte[] payload = new byte[24];
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(4), 2);
        LegacyReadValidator.Validate(Frame(OpCode.KillCursors, payload));
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(4), int.MaxValue);
        Rejects(Frame(OpCode.KillCursors, payload));
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(4), 0);
        Rejects(Frame(OpCode.KillCursors, payload));
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(4), 2);
        payload[0] = 1;
        Rejects(Frame(OpCode.KillCursors, payload));
    }

    private static void Rejects(byte[] frame)
        => FluentActions.Invoking(() => LegacyReadValidator.Validate(frame))
            .Should().Throw<FrameParseException>();

    private static byte[] Query(int flags)
    {
        byte[] ns = Encoding.UTF8.GetBytes("shop.orders\0");
        byte[] query = new BsonDocument("$query", new BsonDocument("_id", 1)).ToBson();
        byte[] projection = new BsonDocument("_id", 1).ToBson();
        byte[] payload = new byte[4 + ns.Length + 8 + query.Length + projection.Length];
        BinaryPrimitives.WriteInt32LittleEndian(payload, flags);
        ns.CopyTo(payload, 4);
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(4 + ns.Length), 1);
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(8 + ns.Length), -1);
        query.CopyTo(payload, 12 + ns.Length);
        projection.CopyTo(payload, 12 + ns.Length + query.Length);
        return Frame(OpCode.Query, payload);
    }

    private static byte[] GetMore(string ns)
    {
        byte[] name = Encoding.UTF8.GetBytes(ns + "\0");
        byte[] payload = new byte[4 + name.Length + 12];
        name.CopyTo(payload, 4);
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(4 + name.Length), 1);
        BinaryPrimitives.WriteInt64LittleEndian(payload.AsSpan(8 + name.Length), 42);
        return Frame(OpCode.GetMore, payload);
    }

    private static byte[] Frame(OpCode opcode, byte[] payload)
    {
        byte[] frame = new byte[MessageHeader.Size + payload.Length];
        new MessageHeader(frame.Length, 7, 0, opcode).WriteTo(frame);
        payload.CopyTo(frame, MessageHeader.Size);
        return frame;
    }
}
