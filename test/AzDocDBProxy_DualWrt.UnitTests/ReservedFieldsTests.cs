using AzDocDBProxy_DualWrt.Core;
using FluentAssertions;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests;

public class ReservedFieldsTests
{
    [Fact]
    public void Prefix_matches_optime_and_opid_field_names()
    {
        ReservedFields.OpTime.Should().StartWith(ReservedFields.Prefix);
        ReservedFields.OpId.Should().StartWith(ReservedFields.Prefix);
    }
}
