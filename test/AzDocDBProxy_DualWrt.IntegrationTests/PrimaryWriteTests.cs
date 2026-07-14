using AzDocDBProxy_DualWrt.IntegrationTests.Infrastructure;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace AzDocDBProxy_DualWrt.IntegrationTests;

/// <summary>
/// Phase 5 — Synchronous primary writes (per docs/PLAN.md §15 Phase 5 + §18.3 WP-*).
///
/// Confirms primary writes still work end-to-end now that the OP_MSG parser, classifier,
/// route decider, and handshake synthesizer all sit in the data path. The mirror pipeline
/// is intentionally inert (Noop SB adapter + Off journal) so any divergence between
/// proxy-mediated writes and direct-to-backend writes is attributable to the proxy
/// data path itself, not to the fan-out layer.
///
/// Acceptance per <c>README.md</c> Phase 5 section: <em>the Phase 1 + Phase 2 smoke
/// suite passes unchanged with the classifier active</em>.
/// </summary>
[Collection("ProxyCollection")]
[Trait("Category", "Integration")]
public sealed class PrimaryWriteTests
{
    private readonly ProxyFixture _fixture;

    public PrimaryWriteTests(ProxyFixture fixture)
    {
        _fixture = fixture;
    }

    private IMongoCollection<BsonDocument> ProxyCollection(string suffix)
    {
        IMongoClient client = new MongoClient(_fixture.ProxyConnectionString);
        IMongoDatabase db = client.GetDatabase($"phase5_{suffix}");
        return db.GetCollection<BsonDocument>("docs");
    }

    private IMongoCollection<BsonDocument> BackendCollection(string suffix)
    {
        IMongoClient client = new MongoClient(_fixture.BackendConnectionString);
        IMongoDatabase db = client.GetDatabase($"phase5_{suffix}");
        return db.GetCollection<BsonDocument>("docs");
    }

    // ---- WP-01: insertOne / insertMany ----

    [Fact]
    public async Task WP01_InsertOne_persists_through_proxy()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp01a");
        BsonDocument doc = new() { ["_id"] = 1, ["name"] = "alpha" };

        await coll.InsertOneAsync(doc);

        BsonDocument? roundtrip = await BackendCollection("wp01a").Find(Builders<BsonDocument>.Filter.Eq("_id", 1)).FirstOrDefaultAsync();
        roundtrip.Should().NotBeNull();
        roundtrip!["name"].AsString.Should().Be("alpha");
    }

    [Fact]
    public async Task WP01_InsertMany_persists_all_documents()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp01b");
        BsonDocument[] docs = Enumerable.Range(1, 25)
            .Select(i => new BsonDocument { ["_id"] = i, ["n"] = i })
            .ToArray();

        await coll.InsertManyAsync(docs);

        long count = await BackendCollection("wp01b").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);
        count.Should().Be(25);
    }

    // ---- WP-02: updateOne / updateMany / upsert ----

    [Fact]
    public async Task WP02_UpdateOne_modifies_matched_document()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp02a");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1, ["v"] = 10 });

        UpdateResult result = await coll.UpdateOneAsync(
            Builders<BsonDocument>.Filter.Eq("_id", 1),
            Builders<BsonDocument>.Update.Set("v", 20));

        result.MatchedCount.Should().Be(1);
        result.ModifiedCount.Should().Be(1);

        BsonDocument back = await BackendCollection("wp02a").Find(Builders<BsonDocument>.Filter.Eq("_id", 1)).FirstAsync();
        back["v"].AsInt32.Should().Be(20);
    }

    [Fact]
    public async Task WP02_UpdateMany_modifies_all_matches()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp02b");
        await coll.InsertManyAsync(Enumerable.Range(1, 5).Select(i =>
            new BsonDocument { ["_id"] = i, ["bucket"] = "x", ["v"] = i }));

        UpdateResult result = await coll.UpdateManyAsync(
            Builders<BsonDocument>.Filter.Eq("bucket", "x"),
            Builders<BsonDocument>.Update.Set("touched", true));

        result.MatchedCount.Should().Be(5);
        result.ModifiedCount.Should().Be(5);
    }

    [Fact]
    public async Task WP02_Upsert_creates_when_missing_returns_id()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp02c");
        UpdateOptions opts = new() { IsUpsert = true };

        UpdateResult result = await coll.UpdateOneAsync(
            Builders<BsonDocument>.Filter.Eq("k", "first"),
            Builders<BsonDocument>.Update.Set("v", 1),
            opts);

        result.UpsertedId.Should().NotBeNull();
        long count = await BackendCollection("wp02c").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);
        count.Should().Be(1);
    }

    // ---- WP-03: replaceOne ----

    [Fact]
    public async Task WP03_ReplaceOne_preserves_id_replaces_other_fields()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp03");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1, ["old"] = true });

        ReplaceOneResult result = await coll.ReplaceOneAsync(
            Builders<BsonDocument>.Filter.Eq("_id", 1),
            new BsonDocument { ["_id"] = 1, ["fresh"] = "yes" });

        result.MatchedCount.Should().Be(1);
        BsonDocument back = await BackendCollection("wp03").Find(Builders<BsonDocument>.Filter.Eq("_id", 1)).FirstAsync();
        back.Contains("old").Should().BeFalse();
        back["fresh"].AsString.Should().Be("yes");
    }

    // ---- WP-04: deleteOne / deleteMany ----

    [Fact]
    public async Task WP04_DeleteOne_removes_single_match()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp04a");
        await coll.InsertManyAsync(Enumerable.Range(1, 3).Select(i => new BsonDocument { ["_id"] = i }));

        DeleteResult result = await coll.DeleteOneAsync(Builders<BsonDocument>.Filter.Eq("_id", 2));

        result.DeletedCount.Should().Be(1);
        long count = await BackendCollection("wp04a").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);
        count.Should().Be(2);
    }

    [Fact]
    public async Task WP04_DeleteMany_removes_all_matches()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp04b");
        await coll.InsertManyAsync(Enumerable.Range(1, 10).Select(i =>
            new BsonDocument { ["_id"] = i, ["tag"] = i % 2 == 0 ? "even" : "odd" }));

        DeleteResult result = await coll.DeleteManyAsync(Builders<BsonDocument>.Filter.Eq("tag", "even"));

        result.DeletedCount.Should().Be(5);
        long count = await BackendCollection("wp04b").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);
        count.Should().Be(5);
    }

    // ---- WP-05: findAndModify (FindOneAndUpdate / FindOneAndReplace / FindOneAndDelete) ----

    [Fact]
    public async Task WP05_FindOneAndUpdate_returns_postimage_when_requested()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp05a");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1, ["v"] = 1 });

        BsonDocument? post = await coll.FindOneAndUpdateAsync(
            Builders<BsonDocument>.Filter.Eq("_id", 1),
            Builders<BsonDocument>.Update.Inc("v", 5),
            new FindOneAndUpdateOptions<BsonDocument> { ReturnDocument = ReturnDocument.After });

        post.Should().NotBeNull();
        post!["v"].AsInt32.Should().Be(6);
    }

    [Fact]
    public async Task WP05_FindOneAndReplace_returns_preimage_by_default()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp05b");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1, ["v"] = "before" });

        BsonDocument? pre = await coll.FindOneAndReplaceAsync(
            Builders<BsonDocument>.Filter.Eq("_id", 1),
            new BsonDocument { ["_id"] = 1, ["v"] = "after" });

        pre.Should().NotBeNull();
        pre!["v"].AsString.Should().Be("before");
    }

    [Fact]
    public async Task WP05_FindOneAndDelete_returns_deleted_doc()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp05c");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1, ["v"] = 99 });

        BsonDocument? gone = await coll.FindOneAndDeleteAsync(
            Builders<BsonDocument>.Filter.Eq("_id", 1));

        gone.Should().NotBeNull();
        gone!["v"].AsInt32.Should().Be(99);
        long count = await BackendCollection("wp05c").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);
        count.Should().Be(0);
    }

    // ---- WP-06: BulkWrite ordered — first failure stops the batch ----

    [Fact]
    public async Task WP06_BulkWrite_ordered_stops_on_first_failure()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp06");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1 });

        List<WriteModel<BsonDocument>> ops =
        [
            new InsertOneModel<BsonDocument>(new BsonDocument { ["_id"] = 2 }),
            new InsertOneModel<BsonDocument>(new BsonDocument { ["_id"] = 1 }), // dup
            new InsertOneModel<BsonDocument>(new BsonDocument { ["_id"] = 3 }),
        ];

        Func<Task> act = async () => await coll.BulkWriteAsync(ops, new BulkWriteOptions { IsOrdered = true });

        await act.Should().ThrowAsync<MongoBulkWriteException<BsonDocument>>();

        long count = await BackendCollection("wp06").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);
        count.Should().Be(2); // _id=1 (pre-seeded) + _id=2; _id=3 never executed
    }

    // ---- WP-07: BulkWrite unordered — all ops attempted ----

    [Fact]
    public async Task WP07_BulkWrite_unordered_attempts_all_ops()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp07");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1 });

        List<WriteModel<BsonDocument>> ops =
        [
            new InsertOneModel<BsonDocument>(new BsonDocument { ["_id"] = 2 }),
            new InsertOneModel<BsonDocument>(new BsonDocument { ["_id"] = 1 }), // dup
            new InsertOneModel<BsonDocument>(new BsonDocument { ["_id"] = 3 }),
        ];

        try
        {
            await coll.BulkWriteAsync(ops, new BulkWriteOptions { IsOrdered = false });
        }
        catch (MongoBulkWriteException<BsonDocument> ex)
        {
            ex.WriteErrors.Should().ContainSingle(e => e.Code == 11000);
        }

        long count = await BackendCollection("wp07").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);
        count.Should().Be(3); // 1 (pre-seeded), 2, 3
    }

    // ---- WP-09: DuplicateKey surfaces verbatim (E11000) ----

    [Fact]
    public async Task WP09_DuplicateKey_from_backend_surfaces_to_client()
    {
        IMongoCollection<BsonDocument> coll = ProxyCollection("wp09");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1 });

        Func<Task> act = async () => await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1 });

        MongoWriteException ex = (await act.Should().ThrowAsync<MongoWriteException>()).Which;
        ex.WriteError.Code.Should().Be(11000);
    }

    // ---- WP-11: Unacknowledged write (w:0) — rejected per Fixes.md §3.6 ----
    //
    // Authored against PLAN.md §18.3 WP-11 (older), which said w:0 writes would be
    // forwarded and mirrored. Fixes.md §3.6 supersedes: moreToCome on writes is
    // rejected at the classifier because the mirror pipeline needs operationTime
    // from the primary reply for the §2.4 idempotency guard. PLAN.md WP-11 has been
    // updated to match. Kept as documentation of the contract; un-skip only if the
    // mirror idempotency model changes.

    [Fact(Skip = "Per Fixes.md §3.6: moreToCome on writes is rejected (mirror requires operationTime from primary reply). See PLAN.md §18.3 WP-11.")]
    public async Task WP11_Unacknowledged_write_persists_on_backend()
    {
        IMongoClient client = new MongoClient(_fixture.ProxyConnectionString);
        IMongoDatabase db = client.GetDatabase("phase5_wp11");
        IMongoCollection<BsonDocument> coll = db
            .GetCollection<BsonDocument>("docs")
            .WithWriteConcern(WriteConcern.Unacknowledged);

        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1, ["v"] = "fire-and-forget" });

        IMongoCollection<BsonDocument> backend = BackendCollection("wp11");
        BsonDocument? doc = null;
        for (int i = 0; i < 50 && doc is null; i++)
        {
            doc = await backend.Find(Builders<BsonDocument>.Filter.Eq("_id", 1)).FirstOrDefaultAsync();
            if (doc is null)
            {
                await Task.Delay(50);
            }
        }

        doc.Should().NotBeNull();
        doc!["v"].AsString.Should().Be("fire-and-forget");
    }
}
