using AzDocDBProxy_DualWrt.Core.Mirror;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

public class SpillFrameTests
{
    private static MirrorEnvelope MakeEnv(
        string db = "shop",
        string coll = "orders",
        string opType = "insert",
        string sessionId = "s42",
        string? opId = null,
        byte[]? payload = null,
        int optimeT = 1700_000_000,
        int optimeI = 7,
        long enqueuedAt = 1700_000_001_123L,
        string optimeSource = OptimeSources.Backend)
    {
        payload ??= new byte[] { 0x05, 0, 0, 0, 0 }; // minimal valid BSON: empty doc
        return new MirrorEnvelope(
            Db: db,
            Coll: coll,
            OpType: opType,
            BsonPayload: payload,
            EnqueuedAtUnixMs: enqueuedAt,
            SessionId: sessionId,
            OperationTime: new BsonTimestamp(optimeT, optimeI),
            OpId: opId,
            OptimeSource: optimeSource);
    }

    [Fact]
    public void Roundtrip_without_opid_preserves_all_fields()
    {
        MirrorEnvelope original = MakeEnv();
        byte[] buffer = new byte[SpillFrame.ComputeSize(original)];

        int written = SpillFrame.Write(original, buffer);
        written.Should().Be(buffer.Length);

        MirrorEnvelope restored = SpillFrame.Read(buffer, out int consumed);
        consumed.Should().Be(written);

        restored.Db.Should().Be(original.Db);
        restored.Coll.Should().Be(original.Coll);
        restored.OpType.Should().Be(original.OpType);
        restored.SessionId.Should().Be(original.SessionId);
        restored.OpId.Should().BeNull();
        restored.EnqueuedAtUnixMs.Should().Be(original.EnqueuedAtUnixMs);
        restored.OperationTime.Timestamp.Should().Be(original.OperationTime.Timestamp);
        restored.OperationTime.Increment.Should().Be(original.OperationTime.Increment);
        restored.BsonPayload.ToArray().Should().Equal(original.BsonPayload.ToArray());
    }

    [Fact]
    public void Roundtrip_with_opid_preserves_opid()
    {
        MirrorEnvelope original = MakeEnv(opId: "op-uuid-1234");
        byte[] buffer = new byte[SpillFrame.ComputeSize(original)];
        SpillFrame.Write(original, buffer);

        MirrorEnvelope restored = SpillFrame.Read(buffer, out _);
        restored.OpId.Should().Be("op-uuid-1234");
    }

    [Fact]
    public void Roundtrip_handles_unicode_in_string_fields()
    {
        MirrorEnvelope original = MakeEnv(db: "测试库", coll: "Ärûng", sessionId: "セッション-7", opId: "öpîd");
        byte[] buffer = new byte[SpillFrame.ComputeSize(original)];
        SpillFrame.Write(original, buffer);

        MirrorEnvelope restored = SpillFrame.Read(buffer, out _);
        restored.Db.Should().Be("测试库");
        restored.Coll.Should().Be("Ärûng");
        restored.SessionId.Should().Be("セッション-7");
        restored.OpId.Should().Be("öpîd");
    }

    [Fact]
    public void Roundtrip_handles_large_payload()
    {
        byte[] payload = new byte[256 * 1024];
        new Random(42).NextBytes(payload);
        MirrorEnvelope original = MakeEnv(payload: payload);

        byte[] buffer = new byte[SpillFrame.ComputeSize(original)];
        SpillFrame.Write(original, buffer);

        MirrorEnvelope restored = SpillFrame.Read(buffer, out _);
        restored.BsonPayload.ToArray().Should().Equal(payload);
    }

    [Theory]
    [InlineData(OptimeSources.Backend)]
    [InlineData(OptimeSources.Proxy)]
    public void Roundtrip_preserves_optime_source(string optimeSource)
    {
        // Fixes.md §3.1: spill journal must preserve the OptimeSource tag so a
        // restart-induced drain produces identical envelopes to the original send.
        MirrorEnvelope original = MakeEnv(optimeSource: optimeSource);
        byte[] buffer = new byte[SpillFrame.ComputeSize(original)];
        SpillFrame.Write(original, buffer);

        MirrorEnvelope restored = SpillFrame.Read(buffer, out _);
        restored.OptimeSource.Should().Be(optimeSource);
    }

    [Fact]
    public void Write_throws_when_destination_too_small()
    {
        MirrorEnvelope env = MakeEnv();
        byte[] tooSmall = new byte[SpillFrame.ComputeSize(env) - 1];
        FluentActions.Invoking(() => SpillFrame.Write(env, tooSmall))
            .Should().Throw<ArgumentException>();
    }

    [Fact]
    public void Read_throws_on_crc_mismatch()
    {
        MirrorEnvelope env = MakeEnv();
        byte[] buffer = new byte[SpillFrame.ComputeSize(env)];
        SpillFrame.Write(env, buffer);

        // Flip a bit inside the body.
        buffer[10] ^= 0x80;

        FluentActions.Invoking(() => SpillFrame.Read(buffer, out _))
            .Should().Throw<InvalidDataException>()
            .WithMessage("*CRC mismatch*");
    }

    [Fact]
    public void Read_throws_on_truncated_buffer()
    {
        MirrorEnvelope env = MakeEnv();
        byte[] buffer = new byte[SpillFrame.ComputeSize(env)];
        SpillFrame.Write(env, buffer);

        byte[] truncated = buffer.AsSpan(0, buffer.Length - 5).ToArray();
        FluentActions.Invoking(() => SpillFrame.Read(truncated, out _))
            .Should().Throw<InvalidDataException>()
            .WithMessage("*truncated*");
    }

    [Fact]
    public void Read_throws_on_zero_body_length()
    {
        byte[] buffer = new byte[SpillFrame.HeaderSize + SpillFrame.TrailerSize];
        // body_len = 0 (already zero), CRC trailing
        FluentActions.Invoking(() => SpillFrame.Read(buffer, out _))
            .Should().Throw<InvalidDataException>()
            .WithMessage("*body length*");
    }

    [Fact]
    public void Read_throws_on_invalid_opid_present_byte()
    {
        MirrorEnvelope env = MakeEnv();
        byte[] buffer = new byte[SpillFrame.ComputeSize(env)];
        SpillFrame.Write(env, buffer);

        // Locate and corrupt the opid_present byte (just after the five length-prefixed strings:
        // db, coll, opType, sessionId, optimeSource — Fixes.md §3.1).
        int offset = SpillFrame.HeaderSize;
        for (int i = 0; i < 5; i++)
        {
            uint len = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(buffer.AsSpan(offset));
            offset += sizeof(uint) + (int)len;
        }
        buffer[offset] = 0x7F; // not 0 or 1

        // Recompute and rewrite the CRC so the failure comes from the opid byte, not CRC.
        uint bodyLen = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(buffer);
        int crcOffset = SpillFrame.HeaderSize + (int)bodyLen;
        uint newCrc = System.IO.Hashing.Crc32.HashToUInt32(buffer.AsSpan(0, crcOffset));
        System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(buffer.AsSpan(crcOffset), newCrc);

        FluentActions.Invoking(() => SpillFrame.Read(buffer, out _))
            .Should().Throw<InvalidDataException>()
            .WithMessage("*opid_present*");
    }

    [Fact]
    public void Roundtrip_preserves_DocumentKey_Lsid_and_TxnNumber()
    {
        Guid lsid = Guid.NewGuid();
        BsonDocument key = new() { ["_id"] = 17 };
        MirrorEnvelope original = MakeEnv() with { DocumentKey = key, Lsid = lsid, TxnNumber = 99L };

        byte[] buffer = new byte[SpillFrame.ComputeSize(original)];
        SpillFrame.Write(original, buffer);

        MirrorEnvelope restored = SpillFrame.Read(buffer, out _);
        restored.DocumentKey.Should().NotBeNull();
        restored.DocumentKey!["_id"].AsInt32.Should().Be(17);
        restored.Lsid.Should().Be(lsid);
        restored.TxnNumber.Should().Be(99L);
    }

    [Fact]
    public void Roundtrip_with_only_DocumentKey_set_omits_other_extension_fields()
    {
        BsonDocument key = new() { ["_id"] = 1, ["region"] = "us-west" };
        MirrorEnvelope original = MakeEnv() with { DocumentKey = key };

        byte[] buffer = new byte[SpillFrame.ComputeSize(original)];
        SpillFrame.Write(original, buffer);

        MirrorEnvelope restored = SpillFrame.Read(buffer, out _);
        restored.DocumentKey.Should().NotBeNull();
        restored.DocumentKey!["region"].AsString.Should().Be("us-west");
        restored.Lsid.Should().BeNull();
        restored.TxnNumber.Should().BeNull();
    }

    [Fact]
    public void Roundtrip_with_no_extension_fields_set_keeps_them_null()
    {
        MirrorEnvelope original = MakeEnv();
        byte[] buffer = new byte[SpillFrame.ComputeSize(original)];
        SpillFrame.Write(original, buffer);

        MirrorEnvelope restored = SpillFrame.Read(buffer, out _);
        restored.DocumentKey.Should().BeNull();
        restored.Lsid.Should().BeNull();
        restored.TxnNumber.Should().BeNull();
    }
}
