using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class CommandClassifierTests
{
    private static readonly RouterOptions RejectUnknown = new() { UnknownCommandPolicy = UnknownCommandPolicy.Reject };
    private static readonly RouterOptions PassThroughUnknown = new() { UnknownCommandPolicy = UnknownCommandPolicy.PassThrough };

    [Theory]
    [InlineData("hello", CommandKind.Hello)]
    [InlineData("isMaster", CommandKind.Hello)]
    [InlineData("ismaster", CommandKind.Hello)]
    [InlineData("saslStart", CommandKind.SaslStart)]
    [InlineData("find", CommandKind.Read)]
    [InlineData("aggregate", CommandKind.Read)]
    [InlineData("getMore", CommandKind.Read)]
    [InlineData("insert", CommandKind.Write)]
    [InlineData("update", CommandKind.Write)]
    [InlineData("delete", CommandKind.Write)]
    [InlineData("findAndModify", CommandKind.FindAndModify)]
    [InlineData("findandmodify", CommandKind.FindAndModify)]
    [InlineData("create", CommandKind.Ddl)]
    [InlineData("dropIndexes", CommandKind.Ddl)]
    [InlineData("commitTransaction", CommandKind.Transaction)]
    [InlineData("ping", CommandKind.Admin)]
    [InlineData("buildInfo", CommandKind.Admin)]
    public void Classifies_known_commands(string name, CommandKind expected)
    {
        CommandClassification cls = CommandClassifier.Classify(name, RejectUnknown);
        cls.Kind.Should().Be(expected);
        cls.Name.Should().Be(name);
    }

    [Fact]
    public void Unknown_command_under_reject_policy_still_classifies_as_unknown()
    {
        // Legacy `Reject` policy is now inert: the proxy always forwards to primary.
        CommandClassification cls = CommandClassifier.Classify("frobnicate", RejectUnknown);
        cls.Kind.Should().Be(CommandKind.Unknown);
        cls.Name.Should().Be("frobnicate");
    }

    [Fact]
    public void Returns_unknown_kind_under_passthrough_policy()
    {
        CommandClassification cls = CommandClassifier.Classify("frobnicate", PassThroughUnknown);
        cls.Kind.Should().Be(CommandKind.Unknown);
    }

    [Fact]
    public void GateClassifierLevel_rejects_moreToCome_on_write()
    {
        CommandClassification cls = CommandClassifier.Classify("insert", RejectUnknown);
        FluentActions.Invoking(() => CommandClassifier.GateClassifierLevel(cls, OpMsgFlags.MoreToCome))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.UnsupportedFlagOnCommand);
    }

    [Fact]
    public void GateClassifierLevel_rejects_moreToCome_on_findAndModify()
    {
        CommandClassification cls = CommandClassifier.Classify("findAndModify", RejectUnknown);
        FluentActions.Invoking(() => CommandClassifier.GateClassifierLevel(cls, OpMsgFlags.MoreToCome))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.UnsupportedFlagOnCommand);
    }

    [Fact]
    public void GateClassifierLevel_allows_moreToCome_on_read()
    {
        CommandClassification cls = CommandClassifier.Classify("find", RejectUnknown);
        FluentActions.Invoking(() => CommandClassifier.GateClassifierLevel(cls, OpMsgFlags.MoreToCome))
            .Should().NotThrow();
    }

    [Fact]
    public void GateClassifierLevel_rejects_exhaustAllowed_on_getMore()
    {
        CommandClassification cls = CommandClassifier.Classify("getMore", RejectUnknown);
        FluentActions.Invoking(() => CommandClassifier.GateClassifierLevel(cls, OpMsgFlags.ExhaustAllowed))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.UnsupportedFlagOnCommand);
    }

    [Fact]
    public void GateClassifierLevel_allows_exhaustAllowed_on_find()
    {
        CommandClassification cls = CommandClassifier.Classify("find", RejectUnknown);
        FluentActions.Invoking(() => CommandClassifier.GateClassifierLevel(cls, OpMsgFlags.ExhaustAllowed))
            .Should().NotThrow();
    }
}
