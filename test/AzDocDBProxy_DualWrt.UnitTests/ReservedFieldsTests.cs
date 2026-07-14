using AzDocDBProxy_DualWrt.Core;
using FluentAssertions;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests;

public class ReservedFieldsTests
{
    [Fact]
    public void Reserved_fields_are_grouped_under_the_dwp_container()
    {
        ReservedFields.Root.Should().StartWith(ReservedFields.Prefix);
        ReservedFields.OpTime.Should().Be(ReservedFields.Root + "." + ReservedFields.OpTimeChild);
        ReservedFields.OpTimeSource.Should().Be(ReservedFields.Root + "." + ReservedFields.OpTimeSourceChild);
        ReservedFields.OpId.Should().Be(ReservedFields.Root + "." + ReservedFields.OpIdChild);
    }
}
