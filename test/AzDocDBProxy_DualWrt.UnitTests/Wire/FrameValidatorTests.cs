using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class FrameValidatorTests
{
    private const int MaxBytes = 48 * 1024 * 1024;

    [Fact]
    public void Accepts_OpMsg_within_size_limit()
    {
        MessageHeader header = new(48, 1, 0, OpCode.Msg);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: false))
            .Should().NotThrow();
    }

    [Fact]
    public void Rejects_OpMsg_above_max_message_bytes()
    {
        MessageHeader header = new(MaxBytes + 1, 1, 0, OpCode.Msg);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: false))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.OversizeMessage && e.MongoCode == MongoErrorCode.FailedToParse);
    }

    [Fact]
    public void Rejects_OpMsg_below_header_size()
    {
        MessageHeader header = new(8, 1, 0, OpCode.Msg);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: false))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.Truncated);
    }

    [Theory]
    [InlineData(OpCode.Insert)]
    [InlineData(OpCode.Update)]
    [InlineData(OpCode.Delete)]
    [InlineData(OpCode.Reply)]
    public void Rejects_legacy_opcodes(OpCode opCode)
    {
        MessageHeader header = new(32, 1, 0, opCode);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: false))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.LegacyOpCode);
    }

    [Theory]
    [InlineData(OpCode.Query)]
    [InlineData(OpCode.GetMore)]
    [InlineData(OpCode.KillCursors)]
    public void Accepts_legacy_read_headers_for_body_validation(OpCode opCode)
    {
        // OP_QUERY is conditionally accepted at the header level so the session loop can
        // serve the legacy initial-handshake hello/isMaster (MongoDB Handshake spec).
        MessageHeader header = new(64, 1, 0, opCode);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: false))
            .Should().NotThrow();
    }

    [Fact]
    public void Accepts_OpReply_when_allowOpReply_true()
    {
        // Backend replies to forwarded OP_QUERY (legacy handshake / SASL) with OP_REPLY.
        // PrimaryConnection.ReadFrameAsync opts in via allowOpReply:true. Clients sending
        // OP_REPLY upstream are still rejected (covered by Rejects_legacy_opcodes).
        MessageHeader header = new(32, 1, 0, OpCode.Reply);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: false, allowOpReply: true))
            .Should().NotThrow();
    }

    [Fact]
    public void Rejects_OpCompressed_when_disabled()
    {
        MessageHeader header = new(32, 1, 0, OpCode.Compressed);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: false))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.CompressedNotAllowed);
    }

    [Fact]
    public void Accepts_OpCompressed_when_enabled()
    {
        MessageHeader header = new(32, 1, 0, OpCode.Compressed);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: true))
            .Should().NotThrow();
    }

    [Fact]
    public void Rejects_unknown_opcode()
    {
        MessageHeader header = new(32, 1, 0, (OpCode)9999);
        FluentActions.Invoking(() => FrameValidator.ValidateHeader(header, MaxBytes, allowCompression: false))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.InvalidOpCode);
    }

    [Theory]
    [InlineData(0u)]                        // no flags
    [InlineData(1u)]                        // checksumPresent
    [InlineData(2u)]                        // moreToCome
    [InlineData(1u << 16)]                  // exhaustAllowed
    [InlineData(1u | 2u | (1u << 16))]      // all allowed
    public void Accepts_allowed_flag_bits(uint flags)
    {
        FluentActions.Invoking(() => FrameValidator.ValidateFlagBits(flags))
            .Should().NotThrow();
    }

    [Theory]
    [InlineData(4u)]               // bit 2
    [InlineData(1u << 3)]          // bit 3
    [InlineData(1u << 15)]         // bit 15
    [InlineData(1u << 31)]         // bit 31
    public void Rejects_disallowed_flag_bits(uint flags)
    {
        FluentActions.Invoking(() => FrameValidator.ValidateFlagBits(flags))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.UnsupportedFlagBits);
    }
}
