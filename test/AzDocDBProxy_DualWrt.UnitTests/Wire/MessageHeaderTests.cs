using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class MessageHeaderTests
{
    [Fact]
    public void Parse_round_trips_fields()
    {
        byte[] buf = new byte[16];
        new MessageHeader(48, 100, 200, OpCode.Msg).WriteTo(buf);

        MessageHeader parsed = MessageHeader.Parse(buf);

        parsed.MessageLength.Should().Be(48);
        parsed.RequestId.Should().Be(100);
        parsed.ResponseTo.Should().Be(200);
        parsed.OpCode.Should().Be(OpCode.Msg);
    }

    [Fact]
    public void Parse_throws_on_short_buffer()
    {
        FluentActions.Invoking(() => MessageHeader.Parse(new byte[8]))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.Truncated);
    }
}
