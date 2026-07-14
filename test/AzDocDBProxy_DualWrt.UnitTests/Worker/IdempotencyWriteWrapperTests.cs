using AzDocDBProxy_DualWrt.Core;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Worker.Apply;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Worker;

public sealed class IdempotencyWriteWrapperTests
{
    private static readonly BsonTimestamp Optime = new(1_700_000_000, 7);
    private const string OpId = "01HXYZULIDULID";

    [Fact]
    public void StampInsertBody_adds_optime_optime_source_and_opid_when_present()
    {
        BsonDocument body = new() { ["_id"] = 1, ["name"] = "alpha" };

        IdempotencyWriteWrapper.StampInsertBody(body, Envelope("insert", new BsonDocument(), opId: OpId));

        BsonDocument marker = body[ReservedFields.Root].AsBsonDocument;
        marker[ReservedFields.OpTimeChild].AsBsonTimestamp.Should().Be(Optime);
        marker[ReservedFields.OpTimeSourceChild].AsString.Should().Be(OptimeSources.Backend);
        marker[ReservedFields.OpIdChild].AsString.Should().Be(OpId);
    }

    [Fact]
    public void StampInsertBody_omits_opid_when_envelope_has_none()
    {
        BsonDocument body = new() { ["_id"] = 1 };

        IdempotencyWriteWrapper.StampInsertBody(body, Envelope("insert", new BsonDocument(), opId: null));

        BsonDocument marker = body[ReservedFields.Root].AsBsonDocument;
        marker[ReservedFields.OpTimeChild].AsBsonTimestamp.Should().Be(Optime);
        marker[ReservedFields.OpTimeSourceChild].AsString.Should().Be(OptimeSources.Backend);
        marker.Contains(ReservedFields.OpIdChild).Should().BeFalse();
    }

    [Fact]
    public void StampInsertBody_stamps_proxy_source_for_proxy_optime_envelope()
    {
        BsonDocument body = new() { ["_id"] = 1 };

        IdempotencyWriteWrapper.StampInsertBody(body, Envelope("insert", new BsonDocument(), optimeSource: OptimeSources.Proxy));

        body[ReservedFields.Root].AsBsonDocument[ReservedFields.OpTimeSourceChild].AsString.Should().Be(OptimeSources.Proxy);
    }

    [Fact]
    public void WrapFilter_produces_and_with_optime_and_source_guards()
    {
        BsonDocument originalFilter = new("_id", 42);

        BsonDocument wrapped = IdempotencyWriteWrapper.WrapFilter(originalFilter, Envelope("update", new BsonDocument()));

        BsonArray and = wrapped["$and"].AsBsonArray;
        and.Should().HaveCount(3);
        and[0].AsBsonDocument.Should().BeSameAs(originalFilter);

        BsonArray optimeOr = and[1].AsBsonDocument["$or"].AsBsonArray;
        optimeOr.Should().HaveCount(2);
        optimeOr[0].AsBsonDocument[ReservedFields.OpTime].AsBsonDocument["$lt"].AsBsonTimestamp.Should().Be(Optime);
        optimeOr[1].AsBsonDocument[ReservedFields.OpTime].AsBsonDocument["$exists"].AsBoolean.Should().BeFalse();

        BsonArray sourceOr = and[2].AsBsonDocument["$or"].AsBsonArray;
        sourceOr.Should().HaveCount(2);
        sourceOr[0].AsBsonDocument[ReservedFields.OpTimeSource].AsString.Should().Be(OptimeSources.Backend);
        sourceOr[1].AsBsonDocument[ReservedFields.OpTimeSource].AsBsonDocument["$exists"].AsBoolean.Should().BeFalse();
    }

    [Fact]
    public void WrapFilter_uses_envelope_optime_source_in_source_guard()
    {
        BsonDocument originalFilter = new("_id", 42);

        BsonDocument wrapped = IdempotencyWriteWrapper.WrapFilter(
            originalFilter,
            Envelope("update", new BsonDocument(), optimeSource: OptimeSources.Proxy));

        BsonArray sourceOr = wrapped["$and"].AsBsonArray[2].AsBsonDocument["$or"].AsBsonArray;
        sourceOr[0].AsBsonDocument[ReservedFields.OpTimeSource].AsString.Should().Be(OptimeSources.Proxy);
    }

    [Fact]
    public void StampUpdateRider_adds_set_stage_when_missing()
    {
        BsonDocument update = new("$inc", new BsonDocument("counter", 1));

        IdempotencyWriteWrapper.StampUpdateRider(update, Envelope("update", new BsonDocument(), opId: OpId));

        BsonDocument set = update["$set"].AsBsonDocument;
        set[ReservedFields.OpTime].AsBsonTimestamp.Should().Be(Optime);
        set[ReservedFields.OpTimeSource].AsString.Should().Be(OptimeSources.Backend);
        set[ReservedFields.OpId].AsString.Should().Be(OpId);
        update.Contains("$inc").Should().BeTrue();
    }

    [Fact]
    public void StampUpdateRider_merges_into_existing_set_stage()
    {
        BsonDocument update = new("$set", new BsonDocument("status", "done"));

        IdempotencyWriteWrapper.StampUpdateRider(update, Envelope("update", new BsonDocument(), opId: OpId));

        BsonDocument set = update["$set"].AsBsonDocument;
        set["status"].AsString.Should().Be("done");
        set[ReservedFields.OpTime].AsBsonTimestamp.Should().Be(Optime);
        set[ReservedFields.OpTimeSource].AsString.Should().Be(OptimeSources.Backend);
        set[ReservedFields.OpId].AsString.Should().Be(OpId);
        update.ElementCount.Should().Be(1, "no new top-level stage should be added when $set already exists");
    }

    [Fact]
    public void StampReplacementBody_stamps_fields_directly()
    {
        BsonDocument replacement = new() { ["_id"] = 1, ["name"] = "beta" };

        IdempotencyWriteWrapper.StampReplacementBody(replacement, Envelope("update", new BsonDocument()));

        BsonDocument marker = replacement[ReservedFields.Root].AsBsonDocument;
        marker[ReservedFields.OpTimeChild].AsBsonTimestamp.Should().Be(Optime);
        marker[ReservedFields.OpTimeSourceChild].AsString.Should().Be(OptimeSources.Backend);
    }

    private static MirrorEnvelope Envelope(string opType, BsonDocument body, string? opId = null, string optimeSource = OptimeSources.Backend)
        => new(
            Db: "shop",
            Coll: "items",
            OpType: opType,
            BsonPayload: Array.Empty<byte>(),
            EnqueuedAtUnixMs: 1,
            SessionId: "bucket-1",
            OperationTime: Optime,
            OpId: opId,
            OptimeSource: optimeSource);
}
