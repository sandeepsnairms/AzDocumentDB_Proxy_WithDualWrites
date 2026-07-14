using AzDocDBProxy_DualWrt.Core;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Worker.Apply;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Worker;

public sealed class MongoBulkMirrorApplierTests
{
    [Fact]
    public void BuildModel_translates_insert_to_InsertOneModel()
    {
        BsonDocument doc = new() { ["_id"] = 1, ["v"] = "x" };
        MirrorEnvelope env = Envelope("insert", doc);

        WriteModel<BsonDocument> model = MongoBulkMirrorApplier.BuildModelForTest(env);

        InsertOneModel<BsonDocument> insert = model.Should().BeOfType<InsertOneModel<BsonDocument>>().Subject;
        insert.Document["_id"].AsInt32.Should().Be(1);
        insert.Document["v"].AsString.Should().Be("x");
    }

    [Fact]
    public void BuildModel_translates_update_with_operators_to_UpdateOneModel()
    {
        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("_id", 1),
            ["u"] = new BsonDocument("$set", new BsonDocument("v", 2)),
        };
        MirrorEnvelope env = Envelope("update", body);

        WriteModel<BsonDocument> model = MongoBulkMirrorApplier.BuildModelForTest(env);

        UpdateOneModel<BsonDocument> update = model.Should().BeOfType<UpdateOneModel<BsonDocument>>().Subject;
        update.IsUpsert.Should().BeFalse();
    }

    [Fact]
    public void BuildModel_translates_update_multi_true_to_UpdateManyModel()
    {
        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("status", "pending"),
            ["u"] = new BsonDocument("$set", new BsonDocument("status", "done")),
            ["multi"] = true,
        };
        MirrorEnvelope env = Envelope("update", body);

        WriteModel<BsonDocument> model = MongoBulkMirrorApplier.BuildModelForTest(env);

        model.Should().BeOfType<UpdateManyModel<BsonDocument>>();
    }

    [Fact]
    public void BuildModel_translates_update_replacement_to_ReplaceOneModel()
    {
        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("_id", 1),
            ["u"] = new BsonDocument { ["_id"] = 1, ["name"] = "alpha" },
            ["upsert"] = true,
        };
        MirrorEnvelope env = Envelope("update", body);

        WriteModel<BsonDocument> model = MongoBulkMirrorApplier.BuildModelForTest(env);

        ReplaceOneModel<BsonDocument> replace = model.Should().BeOfType<ReplaceOneModel<BsonDocument>>().Subject;
        replace.IsUpsert.Should().BeTrue();
        replace.Replacement["name"].AsString.Should().Be("alpha");
    }

    [Fact]
    public void BuildModel_translates_delete_limit_0_to_DeleteManyModel()
    {
        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("status", "expired"),
            ["limit"] = 0,
        };
        MirrorEnvelope env = Envelope("delete", body);

        WriteModel<BsonDocument> model = MongoBulkMirrorApplier.BuildModelForTest(env);

        model.Should().BeOfType<DeleteManyModel<BsonDocument>>();
    }

    [Fact]
    public void BuildModel_translates_delete_limit_1_to_DeleteOneModel()
    {
        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("_id", 1),
            ["limit"] = 1,
        };
        MirrorEnvelope env = Envelope("delete", body);

        WriteModel<BsonDocument> model = MongoBulkMirrorApplier.BuildModelForTest(env);

        model.Should().BeOfType<DeleteOneModel<BsonDocument>>();
    }

    [Fact]
    public void BuildModel_throws_for_findAndModify_in_Phase6()
    {
        MirrorEnvelope env = Envelope("findAndModify", new BsonDocument("_id", 1));

        FluentActions.Invoking(() => MongoBulkMirrorApplier.BuildModelForTest(env))
            .Should().Throw<NotSupportedException>()
            .WithMessage("*Phase 8*");
    }

    [Fact]
    public void BuildModel_throws_when_update_missing_filter()
    {
        BsonDocument body = new() { ["u"] = new BsonDocument("$set", new BsonDocument("v", 1)) };
        MirrorEnvelope env = Envelope("update", body);

        FluentActions.Invoking(() => MongoBulkMirrorApplier.BuildModelForTest(env))
            .Should().Throw<MirrorApplyException>()
            .WithMessage("*missing 'q'*");
    }

    [Fact]
    public void BuildModel_throws_when_pipeline_update_is_used()
    {
        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("_id", 1),
            ["u"] = new BsonArray { new BsonDocument("$set", new BsonDocument("v", 2)) },
        };
        MirrorEnvelope env = Envelope("update", body);

        FluentActions.Invoking(() => MongoBulkMirrorApplier.BuildModelForTest(env))
            .Should().Throw<NotSupportedException>()
            .WithMessage("*Pipeline*");
    }

    [Fact]
    public void Insert_model_carries_optime_and_opid_riders_on_doc_body()
    {
        BsonDocument doc = new() { ["_id"] = 1, ["v"] = "x" };
        MirrorEnvelope env = Envelope("insert", doc, opId: "01HXYZULIDULID");

        InsertOneModel<BsonDocument> insert = MongoBulkMirrorApplier
            .BuildModelForTest(env)
            .Should().BeOfType<InsertOneModel<BsonDocument>>().Subject;

        insert.Document[ReservedFields.Root].AsBsonDocument[ReservedFields.OpTimeChild].AsBsonTimestamp.Timestamp.Should().Be(1);
        insert.Document[ReservedFields.Root].AsBsonDocument[ReservedFields.OpIdChild].AsString.Should().Be("01HXYZULIDULID");
    }

    [Fact]
    public void Update_model_filter_is_optime_guarded_and_update_carries_rider()
    {
        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("_id", 1),
            ["u"] = new BsonDocument("$set", new BsonDocument("v", 2)),
        };
        MirrorEnvelope env = Envelope("update", body);

        UpdateOneModel<BsonDocument> update = MongoBulkMirrorApplier
            .BuildModelForTest(env)
            .Should().BeOfType<UpdateOneModel<BsonDocument>>().Subject;

        BsonDocument renderedFilter = update.Filter.Render(
            new MongoDB.Driver.RenderArgs<BsonDocument>(
                BsonSerializer.SerializerRegistry.GetSerializer<BsonDocument>(),
                BsonSerializer.SerializerRegistry));
        renderedFilter.Contains("$and").Should().BeTrue(
            "filter should be wrapped with the §2.4 optime $and/$or guard");

        BsonDocument renderedUpdate = update.Update.Render(
            new MongoDB.Driver.RenderArgs<BsonDocument>(
                BsonSerializer.SerializerRegistry.GetSerializer<BsonDocument>(),
                BsonSerializer.SerializerRegistry)).AsBsonDocument;
        renderedUpdate["$set"].AsBsonDocument[ReservedFields.OpTime].AsBsonTimestamp.Timestamp.Should().Be(1);
    }

    private static MirrorEnvelope Envelope(string opType, BsonDocument body, string? opId = null)
        => new(
            Db: "shop",
            Coll: "items",
            OpType: opType,
            BsonPayload: SerializeBson(body),
            EnqueuedAtUnixMs: 1,
            SessionId: "bucket-1",
            OperationTime: new BsonTimestamp(1, 0),
            OpId: opId);

    private static byte[] SerializeBson(BsonDocument doc)
    {
        using MemoryStream ms = new();
        using BsonBinaryWriter writer = new(ms);
        BsonSerializer.Serialize(writer, doc);
        return ms.ToArray();
    }
}
