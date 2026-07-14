using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Worker.Apply;
using AzDocDBProxy_DualWrt.Worker.Config;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using NSubstitute;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Worker;

/// <summary>
/// Outcome-routing coverage for <see cref="MongoBulkMirrorApplier"/> — Fixes.md §2.4
/// decision row 5 (target_missing detection on non-upsert single-doc updates) and the
/// per-envelope <see cref="MirrorApplyOutcome"/> contract introduced in Phase 8b.
/// The collection's BulkWriteAsync is faked with a hand-built
/// <see cref="FakeAcknowledgedBulkWriteResult"/> so we can drive specific
/// matched/upserted shapes without a live MongoDB.
/// </summary>
public sealed class MongoBulkMirrorApplierOutcomeTests
{
    [Fact]
    public async Task NonUpsert_singledoc_update_matched_one_completes_without_probing()
    {
        FakeProbe probe = new();
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 1, modified: 1),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 1, opTime: 10);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes.Should().HaveCount(1);
        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
        probe.Calls.Should().Be(0, "probe should be skipped when matched accounts for all updates");
    }

    [Fact]
    public async Task NonUpsert_singledoc_update_matched_zero_and_doc_missing_dlqs_with_target_missing()
    {
        FakeProbe probe = new() { Result = IdempotencyProbeResult.Missing };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 42, opTime: 10);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.TargetMissing);
        outcomes[0].Reason.Should().Be("target_missing");
        probe.Calls.Should().Be(1);
        probe.LastId!.AsInt32.Should().Be(42);
    }

    [Fact]
    public async Task NonUpsert_singledoc_update_matched_zero_and_stored_optime_ge_env_completes_as_idempotent_replay()
    {
        FakeProbe probe = new()
        {
            Result = IdempotencyProbeResult.Present(new BsonTimestamp(20, 0)),
        };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 7, opTime: 10);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
        probe.Calls.Should().Be(1);
    }

    [Fact]
    public async Task NonUpsert_singledoc_update_matched_zero_and_doc_exists_with_lower_stored_optime_completes_as_predicate_nomatch()
    {
        FakeProbe probe = new()
        {
            Result = IdempotencyProbeResult.Present(new BsonTimestamp(5, 0)),
        };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 7, opTime: 10);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed, "doc exists with lower optime — original filter excluded it; benign no-op");
    }

    [Fact]
    public async Task NonUpsert_singledoc_update_matched_zero_and_policy_RetryWithBackoff_returns_transient_failure()
    {
        FakeProbe probe = new() { Result = IdempotencyProbeResult.Missing };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.RetryWithBackoff);

        MirrorEnvelope env = UpdateEnvelope(id: 1, opTime: 10);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.TransientFailure);
        outcomes[0].Reason.Should().Be("target_missing");
    }

    [Fact]
    public async Task Multidoc_update_matched_zero_completes_without_probing()
    {
        FakeProbe probe = new() { Result = IdempotencyProbeResult.Missing };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 1, opTime: 10, multi: true);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
        probe.Calls.Should().Be(0, "multi=true updates do not trigger target_missing — matched=0 is benign");
    }

    [Fact]
    public async Task Upsert_update_matched_zero_completes_without_probing()
    {
        FakeProbe probe = new() { Result = IdempotencyProbeResult.Missing };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 1, opTime: 10, upsert: true);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
        probe.Calls.Should().Be(0, "upsert updates are out of scope for target_missing");
    }

    [Fact]
    public async Task Insert_completes_without_probing()
    {
        FakeProbe probe = new() { Result = IdempotencyProbeResult.Missing };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, inserted: 1),
            policy: TargetMissingPolicy.Dlq);

        BsonDocument doc = new() { ["_id"] = 99, ["v"] = "x" };
        MirrorEnvelope env = Envelope("insert", doc, opTime: 10);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
        probe.Calls.Should().Be(0);
    }

    [Fact]
    public async Task Delete_matched_zero_completes_without_probing()
    {
        FakeProbe probe = new() { Result = IdempotencyProbeResult.Missing };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, deleted: 0),
            policy: TargetMissingPolicy.Dlq);

        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("_id", 1),
            ["limit"] = 1,
        };
        MirrorEnvelope env = Envelope("delete", body, opTime: 10);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
        probe.Calls.Should().Be(0, "deletes against a missing doc are no-ops, not target_missing");
    }

    [Fact]
    public async Task NonUpsert_singledoc_update_with_non_id_filter_completes_without_dlq()
    {
        FakeProbe probe = new() { Result = IdempotencyProbeResult.Missing };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("status", "pending"),
            ["u"] = new BsonDocument("$set", new BsonDocument("status", "done")),
        };
        MirrorEnvelope env = Envelope("update", body, opTime: 10);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed,
            "filter without top-level _id cannot be safely probed; treat as benign no-op");
        probe.Calls.Should().Be(0);
    }

    // ---- Phase 8c: mixed_optime_source DLQ producer (Fixes.md §3.1) -----------

    [Fact]
    public async Task NonUpsert_singledoc_update_with_mismatched_stored_source_dlqs_as_mixed_optime_source()
    {
        FakeProbe probe = new()
        {
            Result = IdempotencyProbeResult.Present(
                storedOpTime: new BsonTimestamp(5, 0),
                storedOptimeSource: OptimeSources.Proxy),
        };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 7, opTime: 10, optimeSource: OptimeSources.Backend);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.MixedOptimeSource);
        outcomes[0].Reason.Should().Be("mixed_optime_source");
        probe.Calls.Should().Be(1);
    }

    [Fact]
    public async Task NonUpsert_singledoc_update_with_mismatched_source_dlqs_regardless_of_stored_optime()
    {
        // Even when the stored optime is higher (would otherwise be idempotent replay),
        // a source mismatch takes precedence — the per-_id ordering invariant is broken.
        FakeProbe probe = new()
        {
            Result = IdempotencyProbeResult.Present(
                storedOpTime: new BsonTimestamp(99, 0),
                storedOptimeSource: OptimeSources.Backend),
        };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 7, opTime: 10, optimeSource: OptimeSources.Proxy);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.MixedOptimeSource);
        outcomes[0].Reason.Should().Be("mixed_optime_source");
    }

    [Fact]
    public async Task NonUpsert_singledoc_update_with_null_stored_source_does_not_trip_mixed_optime_source()
    {
        // Doc predates Phase 8c riders — stored source absent. Compatible with any envelope
        // source. Falls through to the normal stored-optime decision (higher stored → replay).
        FakeProbe probe = new()
        {
            Result = IdempotencyProbeResult.Present(
                storedOpTime: new BsonTimestamp(99, 0),
                storedOptimeSource: null),
        };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 7, opTime: 10, optimeSource: OptimeSources.Proxy);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed,
            "absent stored source = legacy doc; treat as compatible, fall through to optime replay logic");
    }

    [Fact]
    public async Task NonUpsert_singledoc_update_with_matching_source_continues_normal_disambiguation()
    {
        FakeProbe probe = new()
        {
            Result = IdempotencyProbeResult.Present(
                storedOpTime: new BsonTimestamp(20, 0),
                storedOptimeSource: OptimeSources.Backend),
        };
        IMirrorApplier applier = BuildApplier(
            probe,
            bulkResult: AckResult(matched: 0, modified: 0),
            policy: TargetMissingPolicy.Dlq);

        MirrorEnvelope env = UpdateEnvelope(id: 7, opTime: 10, optimeSource: OptimeSources.Backend);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed,
            "matching source → idempotent replay path (stored optime ≥ env optime)");
    }

    // ---- Helpers ------------------------------------------------------------

    private static IMirrorApplier BuildApplier(
        IIdempotencyProbe probe,
        BulkWriteResult<BsonDocument> bulkResult,
        TargetMissingPolicy policy)
    {
        IMongoCollection<BsonDocument> collection = Substitute.For<IMongoCollection<BsonDocument>>();
        collection
            .BulkWriteAsync(Arg.Any<IEnumerable<WriteModel<BsonDocument>>>(),
                Arg.Any<BulkWriteOptions>(),
                Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(bulkResult));

        IMongoDatabase database = Substitute.For<IMongoDatabase>();
        database.GetCollection<BsonDocument>(Arg.Any<string>(), Arg.Any<MongoCollectionSettings>())
            .Returns(collection);

        IMongoClient client = Substitute.For<IMongoClient>();
        client.GetDatabase(Arg.Any<string>(), Arg.Any<MongoDatabaseSettings>()).Returns(database);

        WorkerMongoOptions opts = new()
        {
            MaxBulkBatchSize = 100,
            BulkOrdered = false,
            ApplyTimeoutMs = 30_000,
            TargetMissingPolicy = policy,
        };
        return new MongoBulkMirrorApplier(
            client,
            probe,
            Options.Create(opts),
            NullLogger<MongoBulkMirrorApplier>.Instance);
    }

    private static BulkWriteResult<BsonDocument> AckResult(
        long matched = 0,
        long modified = 0,
        long inserted = 0,
        long deleted = 0)
    {
        return new FakeAcknowledgedBulkWriteResult(
            requestCount: 1,
            matchedCount: matched,
            deletedCount: deleted,
            insertedCount: inserted,
            modifiedCount: modified,
            upserts: Array.Empty<BulkWriteUpsert>());
    }

    private static MirrorEnvelope UpdateEnvelope(int id, int opTime, bool multi = false, bool upsert = false, string optimeSource = OptimeSources.Backend)
    {
        BsonDocument body = new()
        {
            ["q"] = new BsonDocument("_id", id),
            ["u"] = new BsonDocument("$set", new BsonDocument("v", "x")),
        };
        if (multi) { body["multi"] = true; }
        if (upsert) { body["upsert"] = true; }
        return Envelope("update", body, opTime, optimeSource);
    }

    private static MirrorEnvelope Envelope(string opType, BsonDocument body, int opTime, string optimeSource = OptimeSources.Backend)
        => new(
            Db: "shop",
            Coll: "items",
            OpType: opType,
            BsonPayload: SerializeBson(body),
            EnqueuedAtUnixMs: 1,
            SessionId: "bucket-1",
            OperationTime: new BsonTimestamp(opTime, 0),
            OpId: null,
            OptimeSource: optimeSource);

    private static byte[] SerializeBson(BsonDocument doc)
    {
        using MemoryStream ms = new();
        using BsonBinaryWriter writer = new(ms);
        BsonSerializer.Serialize(writer, doc);
        return ms.ToArray();
    }

    private sealed class FakeProbe : IIdempotencyProbe
    {
        public IdempotencyProbeResult Result { get; set; } = IdempotencyProbeResult.Missing;
        public int Calls { get; private set; }
        public BsonValue? LastId { get; private set; }

        public Task<IdempotencyProbeResult> ProbeAsync(string db, string coll, BsonValue id, CancellationToken cancellationToken)
        {
            Calls++;
            LastId = id;
            return Task.FromResult(Result);
        }
    }

    private sealed class FakeAcknowledgedBulkWriteResult : BulkWriteResult<BsonDocument>
    {
        private readonly long _deletedCount;
        private readonly long _insertedCount;
        private readonly long _matchedCount;
        private readonly long _modifiedCount;
        private readonly IReadOnlyList<BulkWriteUpsert> _upserts;

        public FakeAcknowledgedBulkWriteResult(
            int requestCount,
            long matchedCount,
            long deletedCount,
            long insertedCount,
            long modifiedCount,
            IReadOnlyList<BulkWriteUpsert> upserts)
            : base(requestCount, Array.Empty<WriteModel<BsonDocument>>())
        {
            _matchedCount = matchedCount;
            _deletedCount = deletedCount;
            _insertedCount = insertedCount;
            _modifiedCount = modifiedCount;
            _upserts = upserts;
        }

        public override long DeletedCount => _deletedCount;
        public override long InsertedCount => _insertedCount;
        public override bool IsAcknowledged => true;
        public override bool IsModifiedCountAvailable => true;
        public override long MatchedCount => _matchedCount;
        public override long ModifiedCount => _modifiedCount;
        public override IReadOnlyList<BulkWriteUpsert> Upserts => _upserts;
    }
}
