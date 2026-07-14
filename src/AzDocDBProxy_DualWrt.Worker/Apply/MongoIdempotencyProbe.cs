using AzDocDBProxy_DualWrt.Core;
using MongoDB.Bson;
using MongoDB.Driver;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// MongoDB-backed implementation of <see cref="IIdempotencyProbe"/>.
/// Issues <c>findOne({_id}, {__dwp_optime__: 1, __dwp_optime_source__: 1})</c> against the
/// target collection. The source field is consulted by Phase 8c mixed-source detection.
/// </summary>
public sealed class MongoIdempotencyProbe : IIdempotencyProbe
{
    private static readonly ProjectionDefinition<BsonDocument> RiderProjection =
        Builders<BsonDocument>.Projection
            .Include(ReservedFields.OpTime)
            .Include(ReservedFields.OpTimeSource)
            .Include("_id");

    private readonly IMongoClient _client;

    public MongoIdempotencyProbe(IMongoClient client)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
    }

    public async Task<IdempotencyProbeResult> ProbeAsync(
        string db, string coll, BsonValue id, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(db);
        ArgumentException.ThrowIfNullOrEmpty(coll);
        ArgumentNullException.ThrowIfNull(id);

        IMongoCollection<BsonDocument> collection = _client
            .GetDatabase(db)
            .GetCollection<BsonDocument>(coll);

        FilterDefinition<BsonDocument> filter = Builders<BsonDocument>.Filter.Eq("_id", id);

        BsonDocument? doc = await collection
            .Find(filter)
            .Project(RiderProjection)
            .Limit(1)
            .FirstOrDefaultAsync(cancellationToken)
            .ConfigureAwait(false);

        if (doc is null)
        {
            return IdempotencyProbeResult.Missing;
        }

        BsonTimestamp? storedOpTime =
            doc.TryGetValue(ReservedFields.OpTime, out BsonValue stored) && stored.BsonType == BsonType.Timestamp
                ? stored.AsBsonTimestamp
                : null;

        string? storedSource =
            doc.TryGetValue(ReservedFields.OpTimeSource, out BsonValue src) && src.BsonType == BsonType.String
                ? src.AsString
                : null;

        return IdempotencyProbeResult.Present(storedOpTime, storedSource);
    }
}
