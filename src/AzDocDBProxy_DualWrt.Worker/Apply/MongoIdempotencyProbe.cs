using AzDocDBProxy_DualWrt.Core;
using MongoDB.Bson;
using MongoDB.Driver;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// MongoDB-backed implementation of <see cref="IIdempotencyProbe"/>.
/// Issues <c>findOne({_id}, {__dwp__: 1})</c> against the target collection and reads the
/// <c>optime</c> / <c>source</c> children from the container. The source field is consulted
/// by Phase 8c mixed-source detection.
/// </summary>
public sealed class MongoIdempotencyProbe : IIdempotencyProbe
{
    private static readonly ProjectionDefinition<BsonDocument> RiderProjection =
        Builders<BsonDocument>.Projection
            .Include(ReservedFields.Root)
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

        BsonTimestamp? storedOpTime = null;
        string? storedSource = null;
        if (doc.TryGetValue(ReservedFields.Root, out BsonValue markerVal) && markerVal.IsBsonDocument)
        {
            BsonDocument marker = markerVal.AsBsonDocument;
            if (marker.TryGetValue(ReservedFields.OpTimeChild, out BsonValue stored) && stored.BsonType == BsonType.Timestamp)
            {
                storedOpTime = stored.AsBsonTimestamp;
            }
            if (marker.TryGetValue(ReservedFields.OpTimeSourceChild, out BsonValue src) && src.BsonType == BsonType.String)
            {
                storedSource = src.AsString;
            }
        }

        return IdempotencyProbeResult.Present(storedOpTime, storedSource);
    }
}
