using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class AggregatePipelineWalkerTests
{
    private const int DefaultMaxBytes = 1 * 1024 * 1024;
    private const int DefaultMaxDepth = 50;

    private static ReadOnlySpan<byte> BodyOf(BsonDocument doc)
        => OpMsgBuilder.SerializeBson(doc);

    [Fact]
    public void Empty_pipeline_is_Read()
    {
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", new BsonArray() },
            { "cursor", new BsonDocument() },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, DefaultMaxDepth, out int count, out string? last);

        decision.Should().Be(AggregatePipelineDecision.Read);
        count.Should().Be(0);
        last.Should().BeNull();
    }

    [Fact]
    public void Read_only_pipeline_is_Read()
    {
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", new BsonArray
                {
                    new BsonDocument("$match", new BsonDocument("status", "active")),
                    new BsonDocument("$project", new BsonDocument("name", 1)),
                    new BsonDocument("$limit", 100),
                }
            },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, DefaultMaxDepth, out int count, out string? last);

        decision.Should().Be(AggregatePipelineDecision.Read);
        count.Should().Be(3);
        last.Should().Be("$limit");
    }

    [Fact]
    public void Pipeline_ending_in_dollar_out_is_rejected()
    {
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", new BsonArray
                {
                    new BsonDocument("$match", new BsonDocument("status", "active")),
                    new BsonDocument("$out", "users_archive"),
                }
            },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, DefaultMaxDepth, out _, out string? last);

        decision.Should().Be(AggregatePipelineDecision.RejectOutOrMerge);
        last.Should().Be("$out");
    }

    [Theory]
    [InlineData("fail")]
    [InlineData("keepExisting")]
    [InlineData("merge")]
    [InlineData("replace")]
    public void Pipeline_ending_in_dollar_merge_is_rejected_regardless_of_whenMatched(string whenMatched)
    {
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", new BsonArray
                {
                    new BsonDocument("$match", new BsonDocument("status", "active")),
                    new BsonDocument("$merge", new BsonDocument
                    {
                        { "into", "users_warehouse" },
                        { "whenMatched", whenMatched },
                        { "whenNotMatched", "insert" },
                    }),
                }
            },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, DefaultMaxDepth, out _, out string? last);

        decision.Should().Be(AggregatePipelineDecision.RejectOutOrMerge);
        last.Should().Be("$merge");
    }

    [Fact]
    public void Pipeline_with_intermediate_dollar_out_is_NOT_rejected_only_last_stage_matters()
    {
        // Pathological / illegal pipeline (server would reject for other reasons), but per
        // Fixes.md §1.2 the walker only checks the last stage's first key. This documents
        // the exact algorithm.
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", new BsonArray
                {
                    new BsonDocument("$out", "tmp"), // not last → ignored by walker
                    new BsonDocument("$match", new BsonDocument("flag", true)),
                }
            },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, DefaultMaxDepth, out _, out string? last);

        decision.Should().Be(AggregatePipelineDecision.Read);
        last.Should().Be("$match");
    }

    [Fact]
    public void Missing_pipeline_field_is_malformed()
    {
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, DefaultMaxDepth, out _, out _);

        decision.Should().Be(AggregatePipelineDecision.RejectMalformed);
    }

    [Fact]
    public void Pipeline_that_is_not_an_array_is_malformed()
    {
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", "not-an-array" }, // string, not BSON array
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, DefaultMaxDepth, out _, out _);

        decision.Should().Be(AggregatePipelineDecision.RejectMalformed);
    }

    [Fact]
    public void Pipeline_byte_length_above_cap_is_rejected_without_walking()
    {
        // 60 stages each carrying a 200-byte $match — well past the 1 KiB cap we'll set here.
        BsonArray pipeline = new();
        for (int i = 0; i < 60; i++)
        {
            pipeline.Add(new BsonDocument("$match", new BsonDocument("filler", new string('x', 200))));
        }
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", pipeline },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), maxPipelineBytes: 1024, maxPipelineDepth: 50,
            out int count, out string? last);

        decision.Should().Be(AggregatePipelineDecision.RejectExceedsBytes);
        count.Should().Be(0); // no walk performed
        last.Should().BeNull();
    }

    [Fact]
    public void Pipeline_depth_above_cap_is_rejected()
    {
        BsonArray pipeline = new();
        for (int i = 0; i < 52; i++) // depth cap of 50; 52 stages exceeds it
        {
            pipeline.Add(new BsonDocument("$match", new BsonDocument("n", i)));
        }
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", pipeline },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, maxPipelineDepth: 50,
            out _, out _);

        decision.Should().Be(AggregatePipelineDecision.RejectExceedsDepth);
    }

    [Fact]
    public void Exactly_at_depth_cap_is_accepted()
    {
        BsonArray pipeline = new();
        for (int i = 0; i < 50; i++)
        {
            pipeline.Add(new BsonDocument("$match", new BsonDocument("n", i)));
        }
        BsonDocument body = new()
        {
            { "aggregate", "users" },
            { "pipeline", pipeline },
            { "$db", "app" },
        };

        AggregatePipelineDecision decision = AggregatePipelineWalker.Inspect(
            BodyOf(body), DefaultMaxBytes, maxPipelineDepth: 50,
            out int count, out string? last);

        decision.Should().Be(AggregatePipelineDecision.Read);
        count.Should().Be(50);
        last.Should().Be("$match");
    }
}
