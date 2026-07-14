using AzDocDBProxy_DualWrt.Core.Mirror;
using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Picks the lane for an <c>_id</c>. Reuses the same xxHash32 logic the production session
/// bucketing uses, so the blob transport keeps the same
/// per-<c>_id</c> partitioning behavior.
/// </summary>
public static class BlobLaneHasher
{
    public static int LaneFor(BsonValue? id, int laneCount)
        => SessionBucketing.BucketIndexFor(id, laneCount);

    /// <summary>
    /// Lane for a full change-stream-style DocumentKey. Prefers <c>_id</c> when present;
    /// otherwise hashes the whole DocumentKey so filter-based updates/deletes that only
    /// carry shard-key equality predicates still fan out across lanes instead of pinning
    /// to the shared <c>&lt;no-id&gt;</c> bucket.
    /// </summary>
    public static int LaneForDocumentKey(BsonDocument? documentKey, int laneCount)
        => SessionBucketing.BucketIndexForDocumentKey(documentKey, laneCount);
}
