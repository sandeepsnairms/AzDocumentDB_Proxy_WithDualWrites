using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class RouteDeciderTests
{
    private static readonly RouterOptions DefaultRouter = new();
    private static readonly DdlOptions DefaultDdl = new();

    private static ReadOnlySpan<byte> BodyOf(BsonDocument doc) => OpMsgBuilder.SerializeBson(doc);

    [Theory]
    [InlineData("insert", CommandKind.Write)]
    [InlineData("update", CommandKind.Write)]
    [InlineData("delete", CommandKind.Write)]
    [InlineData("findAndModify", CommandKind.FindAndModify)]
    [InlineData("commitTransaction", CommandKind.Transaction)]
    [InlineData("abortTransaction", CommandKind.Transaction)]
    [InlineData("serverStatus", CommandKind.Admin)]
    public void Writes_and_admin_forward(string name, CommandKind kind)
    {
        CommandClassification c = new(name, kind);
        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument(name, 1)), DefaultRouter, DefaultDdl);

        r.IsForward.Should().BeTrue();
    }

    [Theory]
    [InlineData("find")]
    [InlineData("count")]
    [InlineData("distinct")]
    [InlineData("listCollections")]
    public void Reads_forward(string name)
    {
        CommandClassification c = new(name, CommandKind.Read);
        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument(name, 1)), DefaultRouter, DefaultDdl);

        r.IsForward.Should().BeTrue();
    }

    [Theory]
    [InlineData("getMore")]
    [InlineData("killCursors")]
    public void Cursor_ops_forward(string name)
    {
        CommandClassification c = new(name, CommandKind.Read);
        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument(name, 42L)), DefaultRouter, DefaultDdl);

        r.IsForward.Should().BeTrue();
    }

    [Fact]
    public void Aggregate_with_dollar_out_forwards()
    {
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", new BsonArray
                {
                    new BsonDocument("$match", new BsonDocument("flag", true)),
                    new BsonDocument("$out", "users_archive"),
                }
            },
            { "$db", "app" },
        };
        CommandClassification c = new("aggregate", CommandKind.Read);

        RouteDecision r = RouteDecider.Decide(c, BodyOf(body), DefaultRouter, DefaultDdl);

        // $out/$merge are forwarded to primary; the proxy never rejects.
        // They will not be mirrored (mirror selection covers only Write/FAM/DDL).
        r.IsForward.Should().BeTrue();
    }

    [Fact]
    public void Aggregate_read_only_forwards()
    {
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", new BsonArray
                {
                    new BsonDocument("$match", new BsonDocument("flag", true)),
                    new BsonDocument("$group", new BsonDocument("_id", "$status")),
                }
            },
            { "$db", "app" },
        };
        CommandClassification c = new("aggregate", CommandKind.Read);

        RouteDecision r = RouteDecider.Decide(c, BodyOf(body), DefaultRouter, DefaultDdl);

        r.IsForward.Should().BeTrue();
    }

    [Theory]
    [InlineData("createIndexes")]
    [InlineData("create")]
    [InlineData("drop")]
    [InlineData("dropDatabase")]
    [InlineData("collMod")]
    public void Ddl_with_default_Mirror_policy_forwards_mirrorable(string name)
    {
        CommandClassification c = new(name, CommandKind.Ddl);
        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument(name, 1)), DefaultRouter, DefaultDdl);

        r.IsForward.Should().BeTrue();
    }

    [Theory]
    [InlineData("shardCollection")]
    [InlineData("reshardCollection")]
    [InlineData("setFeatureCompatibilityVersion")]
    [InlineData("convertToCapped")]
    public void Ddl_non_mirrorable_still_forwards(string name)
    {
        // Non-mirrorable DDL is forwarded to primary; it just isn't replicated to secondary.
        CommandClassification c = new(name, CommandKind.Ddl);
        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument(name, 1)), DefaultRouter, DefaultDdl);

        r.IsForward.Should().BeTrue();
    }

    [Theory]
    [InlineData("createIndexes")]
    [InlineData("create")]
    [InlineData("drop")]
    [InlineData("dropDatabase")]
    [InlineData("collMod")]
    public void Ddl_with_explicit_Reject_policy_still_forwards(string name)
    {
        // Legacy DdlPolicy.Reject is inert: proxy always forwards. Mirror selection downstream
        // gates replication on DdlPolicy.Mirror so Reject simply means "primary only, no mirror".
        DdlOptions ddl = new() { Policy = DdlPolicy.Reject };
        CommandClassification c = new(name, CommandKind.Ddl);
        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument(name, 1)), DefaultRouter, ddl);

        r.IsForward.Should().BeTrue();
    }

    [Fact]
    public void Ddl_with_PrimaryOnlyWarn_and_allowlist_match_forwards()
    {
        DdlOptions ddl = new()
        {
            Policy = DdlPolicy.PrimaryOnlyWarn,
            AllowCommands = new List<string> { "createIndexes" },
        };
        CommandClassification c = new("createIndexes", CommandKind.Ddl);

        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument("createIndexes", "users")), DefaultRouter, ddl);

        r.IsForward.Should().BeTrue();
    }

    [Fact]
    public void Ddl_with_PrimaryOnlyWarn_and_non_allowlisted_still_forwards()
    {
        DdlOptions ddl = new()
        {
            Policy = DdlPolicy.PrimaryOnlyWarn,
            AllowCommands = new List<string> { "createIndexes" }, // dropDatabase NOT allowlisted
        };
        CommandClassification c = new("dropDatabase", CommandKind.Ddl);

        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument("dropDatabase", 1)), DefaultRouter, ddl);

        // The allowlist no longer gates routing: everything forwards. The allowlist now
        // only affects which DDLs are mirrored (handled in SessionLoop / mirror selection).
        r.IsForward.Should().BeTrue();
    }

    [Fact]
    public void Unknown_command_with_Reject_policy_still_forwards()
    {
        // Legacy `Reject` policy is inert; the proxy always forwards to primary.
        RouterOptions router = new() { UnknownCommandPolicy = UnknownCommandPolicy.Reject };
        CommandClassification c = new("somethingNew", CommandKind.Unknown);

        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument("somethingNew", 1)), router, DefaultDdl);

        r.IsForward.Should().BeTrue();
    }

    [Fact]
    public void Unknown_command_with_PassThrough_policy_forwards_to_primary()
    {
        RouterOptions router = new() { UnknownCommandPolicy = UnknownCommandPolicy.PassThrough };
        CommandClassification c = new("somethingNew", CommandKind.Unknown);

        RouteDecision r = RouteDecider.Decide(c, BodyOf(new BsonDocument("somethingNew", 1)), router, DefaultDdl);

        r.IsForward.Should().BeTrue();
    }
}
