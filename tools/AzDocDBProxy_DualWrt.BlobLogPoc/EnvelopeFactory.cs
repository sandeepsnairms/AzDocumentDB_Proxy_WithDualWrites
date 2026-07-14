using AzDocDBProxy_DualWrt.Core;
using AzDocDBProxy_DualWrt.Core.Mirror;
using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.BlobLogPoc;

/// <summary>
/// Builds real <see cref="MirrorEnvelope"/>s from the POC's scenario parameters.
/// Layout matches what the real proxy emits: BSON-encoded payload with <c>_id</c>+<c>value</c>,
/// DocumentKey populated, OperationTime carrying the cluster optime.
/// </summary>
public static class EnvelopeFactory
{
    public const string Db = "poc";
    public const string Coll = "test";

    public static MirrorEnvelope Make(string id, long optime, string opType, string value, string sourceReplica)
    {
        BsonDocument payload = new()
        {
            ["_id"] = id,
            ["value"] = value,
        };
        BsonTimestamp ts = new((int)(optime >> 32), (int)(optime & 0xFFFFFFFFL));
        return new MirrorEnvelope(
            Db: Db,
            Coll: Coll,
            OpType: opType,
            BsonPayload: payload.ToBson(),
            EnqueuedAtUnixMs: DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            SessionId: sourceReplica,
            OperationTime: ts,
            OpId: id,
            OptimeSource: OptimeSources.Backend,
            DocumentKey: new BsonDocument("_id", id));
    }
}

/// <summary>Cluster-clock simulator. Stand-in for the primary backend's monotonic operationTime.</summary>
public sealed class ClusterClock
{
    private long _t;

    public long Next() => Interlocked.Increment(ref _t);
    public long Current => Interlocked.Read(ref _t);
}
