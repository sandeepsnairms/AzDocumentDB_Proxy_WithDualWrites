using AzDocDBProxy_DualWrt.IntegrationTests.Infrastructure;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace AzDocDBProxy_DualWrt.IntegrationTests;

/// <summary>
/// Phase 1 + Phase 2 smoke surface that the Phase 5 regression gate must keep green.
/// The proxy must:
///   - synthesize <c>hello</c> / <c>ping</c> / <c>buildInfo</c> locally (Phase 3 §2.2)
///   - forward reads to the upstream backend with cursor lifecycle intact (Phase 4a §2.1)
///   - keep handshake + classifier in the data path without distorting payloads
/// </summary>
[Collection("ProxyCollection")]
[Trait("Category", "Integration")]
public sealed class HandshakeAndReadSmokeTests
{
    private readonly ProxyFixture _fixture;

    public HandshakeAndReadSmokeTests(ProxyFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task HS01_Ping_through_proxy_returns_ok_one()
    {
        IMongoClient client = new MongoClient(_fixture.ProxyConnectionString);
        BsonDocument result = await client.GetDatabase("admin")
            .RunCommandAsync<BsonDocument>(new BsonDocument("ping", 1));

        result["ok"].ToDouble().Should().Be(1.0);
    }

    [Fact]
    public async Task RD01_FindOne_simple_filter_returns_expected_doc()
    {
        IMongoClient client = new MongoClient(_fixture.ProxyConnectionString);
        IMongoCollection<BsonDocument> coll = client.GetDatabase("smoke_rd01").GetCollection<BsonDocument>("docs");
        await coll.InsertOneAsync(new BsonDocument { ["_id"] = 1, ["name"] = "alpha" });

        BsonDocument? doc = await coll.Find(Builders<BsonDocument>.Filter.Eq("_id", 1)).FirstOrDefaultAsync();

        doc.Should().NotBeNull();
        doc!["name"].AsString.Should().Be("alpha");
    }

    [Fact]
    public async Task RD03_Find_batchSize_10_iterates_100_docs_via_getMore()
    {
        IMongoClient client = new MongoClient(_fixture.ProxyConnectionString);
        IMongoCollection<BsonDocument> coll = client.GetDatabase("smoke_rd03").GetCollection<BsonDocument>("docs");
        await coll.InsertManyAsync(Enumerable.Range(1, 100).Select(i => new BsonDocument { ["_id"] = i, ["v"] = i }));

        List<BsonDocument> all = await coll
            .Find(FilterDefinition<BsonDocument>.Empty, new FindOptions { BatchSize = 10 })
            .Sort(Builders<BsonDocument>.Sort.Ascending("_id"))
            .ToListAsync();

        all.Should().HaveCount(100);
        all.Select(d => d["_id"].AsInt32).Should().BeInAscendingOrder();
    }

    [Fact]
    public async Task RD05_Count_routes_through_proxy_and_matches_backend()
    {
        IMongoClient proxyClient = new MongoClient(_fixture.ProxyConnectionString);
        IMongoCollection<BsonDocument> coll = proxyClient.GetDatabase("smoke_rd05").GetCollection<BsonDocument>("docs");
        await coll.InsertManyAsync(Enumerable.Range(1, 17).Select(i => new BsonDocument { ["_id"] = i }));

        long viaProxy = await coll.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);

        IMongoClient backendClient = new MongoClient(_fixture.BackendConnectionString);
        long viaBackend = await backendClient.GetDatabase("smoke_rd05")
            .GetCollection<BsonDocument>("docs")
            .CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty);

        viaProxy.Should().Be(17).And.Be(viaBackend);
    }
}
