using AzDocDBProxy_DualWrt.Core;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Worker.Apply;
using AzDocDBProxy_DualWrt.Worker.Config;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace AzDocDBProxy_DualWrt.IntegrationTests;

/// <summary>
/// Phase 8b/8c integration coverage for <see cref="MongoBulkMirrorApplier"/>'s
/// DuplicateKey-on-insert resolution paths, against a real Mongo 7 container.
/// Pins the live behavior observed during the 2026-06-28 E2E re-run (legacy doc with
/// no rider → <see cref="MirrorApplyStatus.PermanentFailure"/>) and the Phase 8c
/// mixed-source detection that needs a real <see cref="MongoBulkWriteException{T}"/>
/// (not easily fabricated in unit tests because the relevant ctors require
/// ConnectionId/ServerId plumbing).
/// </summary>
public sealed class WorkerApplierDuplicateKeyTests : IAsyncLifetime, IDisposable
{
    private const string MongoImage = "mongo:7";
    private const ushort MongoContainerPort = 27017;

    private IContainer? _mongo;
    private IMongoClient _client = null!;
    private MongoBulkMirrorApplier _applier = null!;

    public async Task InitializeAsync()
    {
        _mongo = new ContainerBuilder()
            .WithImage(MongoImage)
            .WithPortBinding(MongoContainerPort, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilPortIsAvailable(MongoContainerPort))
            .Build();
        await _mongo.StartAsync().ConfigureAwait(false);

        int port = _mongo.GetMappedPublicPort(MongoContainerPort);
        _client = new MongoClient($"mongodb://{_mongo.Hostname}:{port}/?directConnection=true");

        MongoIdempotencyProbe probe = new(_client);
        WorkerMongoOptions opts = new()
        {
            ApplyTimeoutMs = 30000,
            MaxBulkBatchSize = 100,
            BulkOrdered = false,
        };
        _applier = new MongoBulkMirrorApplier(
            _client,
            probe,
            Options.Create(opts),
            NullLogger<MongoBulkMirrorApplier>.Instance);
    }

    public async Task DisposeAsync()
    {
        if (_mongo is not null)
        {
            await _mongo.DisposeAsync().ConfigureAwait(false);
            _mongo = null;
        }
    }

    public void Dispose()
    {
        (_client as IDisposable)?.Dispose();
    }

    [Fact]
    public async Task Insert_into_legacy_doc_without_rider_routes_to_PermanentFailure()
    {
        // Live behavior on 2026-06-28: proxy passed insert through; mirror lost the race.
        // No __dwp__ container rider on the existing doc.
        string db = NewDbName();
        const string coll = "xfer";
        ObjectId id = ObjectId.GenerateNewId();

        await _client.GetDatabase(db).GetCollection<BsonDocument>(coll).InsertOneAsync(
            new BsonDocument { { "_id", id }, { "x", 1 } });

        MirrorEnvelope env = BuildInsertEnvelope(db, coll, id,
            optime: new BsonTimestamp(1_700_000_100, 1));
        IReadOnlyList<MirrorApplyOutcome> outcomes = await _applier
            .ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes.Should().ContainSingle();
        outcomes[0].Status.Should().Be(MirrorApplyStatus.PermanentFailure);
        outcomes[0].Reason.Should().StartWith("bulk write error 11000");
    }

    [Fact]
    public async Task Insert_idempotent_replay_when_stored_optime_is_higher_routes_to_Completed()
    {
        // Pre-seed: doc already carries a rider whose optime ≥ envelope.optime — the
        // canonical post-redelivery state. Mixed-source check is bypassed (sources match);
        // replay check returns Completed.
        string db = NewDbName();
        const string coll = "xfer";
        ObjectId id = ObjectId.GenerateNewId();

        await _client.GetDatabase(db).GetCollection<BsonDocument>(coll).InsertOneAsync(
            new BsonDocument
            {
                { "_id", id },
                { "x", 1 },
                { ReservedFields.Root, new BsonDocument
                    {
                        { ReservedFields.OpTimeChild, new BsonTimestamp(1_700_000_200, 5) },
                        { ReservedFields.OpTimeSourceChild, OptimeSources.Backend },
                    }
                },
            });

        MirrorEnvelope env = BuildInsertEnvelope(db, coll, id,
            optime: new BsonTimestamp(1_700_000_100, 1),
            source: OptimeSources.Backend);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await _applier
            .ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes.Should().ContainSingle();
        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
    }

    [Fact]
    public async Task Insert_with_mixed_optime_source_routes_to_MixedOptimeSource()
    {
        // Pre-seed: doc previously stamped by "proxy" source. Envelope claims "backend".
        // Mixed-source check fires BEFORE the idempotent-replay check (Phase 8c rule).
        string db = NewDbName();
        const string coll = "xfer";
        ObjectId id = ObjectId.GenerateNewId();

        await _client.GetDatabase(db).GetCollection<BsonDocument>(coll).InsertOneAsync(
            new BsonDocument
            {
                { "_id", id },
                { "x", 1 },
                { ReservedFields.Root, new BsonDocument
                    {
                        { ReservedFields.OpTimeChild, new BsonTimestamp(1_700_000_100, 1) },
                        { ReservedFields.OpTimeSourceChild, OptimeSources.Proxy },
                    }
                },
            });

        MirrorEnvelope env = BuildInsertEnvelope(db, coll, id,
            optime: new BsonTimestamp(1_700_000_200, 1),
            source: OptimeSources.Backend);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await _applier
            .ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes.Should().ContainSingle();
        outcomes[0].Status.Should().Be(MirrorApplyStatus.MixedOptimeSource);
        outcomes[0].Reason.Should().Be("mixed_optime_source");
    }

    [Fact]
    public async Task Insert_fresh_doc_completes_and_stamps_riders()
    {
        // Happy path: no pre-existing doc. Insert succeeds; applier should stamp both
        // __dwp__ container (optime + source) on the inserted body.
        string db = NewDbName();
        const string coll = "xfer";
        ObjectId id = ObjectId.GenerateNewId();
        BsonTimestamp envOptime = new(1_700_000_100, 1);

        MirrorEnvelope env = BuildInsertEnvelope(db, coll, id,
            optime: envOptime, source: OptimeSources.Backend);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await _applier
            .ApplyAsync(new[] { env }, CancellationToken.None);

        outcomes.Should().ContainSingle();
        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);

        BsonDocument stored = await _client.GetDatabase(db).GetCollection<BsonDocument>(coll)
            .Find(new BsonDocument("_id", id)).FirstAsync();

        BsonDocument storedMarker = stored[ReservedFields.Root].AsBsonDocument;
        storedMarker[ReservedFields.OpTimeChild].AsBsonTimestamp.Value.Should().Be(envOptime.Value);
        storedMarker[ReservedFields.OpTimeSourceChild].AsString.Should().Be(OptimeSources.Backend);
    }

    private static MirrorEnvelope BuildInsertEnvelope(
        string db,
        string coll,
        ObjectId id,
        BsonTimestamp optime,
        string source = OptimeSources.Backend)
    {
        BsonDocument doc = new() { { "_id", id }, { "x", 99 } };
        byte[] payload = doc.ToBson();
        return new MirrorEnvelope(
            Db: db,
            Coll: coll,
            OpType: "insert",
            BsonPayload: payload,
            EnqueuedAtUnixMs: DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            SessionId: "0",
            OperationTime: optime,
            OpId: null,
            OptimeSource: source);
    }

    private static string NewDbName() => "wai_" + Guid.NewGuid().ToString("N")[..8];
}
