using System.Collections.Concurrent;
using AzDocDBProxy_DualWrt.Core.Mirror;
using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.BlobLogPoc;

/// <summary>
/// In-memory stand-in for the secondary Azure DocumentDB cluster. Implements the
/// <c>__dwp_optime__</c> guard logic the real applier uses, so we can test
/// idempotent-replay behavior end-to-end without Mongo.
///
/// Wired as a <c>BlobBatchApplier</c> via <see cref="ApplyBatchAsync"/>.
/// </summary>
public sealed class InMemorySecondary
{
    private readonly ConcurrentDictionary<string, Doc> _docs = new(StringComparer.Ordinal);
    private long _applies;
    private long _idempotentReplays;
    private long _targetMissing;
    private long _stalePostDelete;

    public long Applies => Interlocked.Read(ref _applies);
    public long IdempotentReplays => Interlocked.Read(ref _idempotentReplays);
    public long TargetMissing => Interlocked.Read(ref _targetMissing);
    public long StalePostDelete => Interlocked.Read(ref _stalePostDelete);
    public int DocCount => _docs.Count;

    public Task ApplyBatchAsync(IReadOnlyList<MirrorEnvelope> envs, CancellationToken ct)
    {
        for (int i = 0; i < envs.Count; i++)
        {
            Apply(envs[i]);
        }
        return Task.CompletedTask;
    }

    public ApplyResult Apply(MirrorEnvelope env)
    {
        string id = env.DocumentKey!["_id"].AsString;
        long optime = env.OperationTime.Value;
        string value = ReadValueField(env.BsonPayload);

        return env.OpType switch
        {
            "insert" => ApplyInsert(id, optime, value),
            "update" => ApplyUpdate(id, optime, value),
            "delete" => ApplyDelete(id, optime),
            _ => ApplyResult.Permanent,
        };
    }

    private static string ReadValueField(ReadOnlyMemory<byte> payload)
    {
        using MongoDB.Bson.IO.BsonBinaryReader reader = new(new MemoryStream(payload.ToArray()));
        BsonDocument doc = MongoDB.Bson.Serialization.BsonSerializer.Deserialize<BsonDocument>(reader);
        return doc.TryGetValue("value", out BsonValue? v) ? v.AsString : "";
    }

    public Doc? Get(string id) => _docs.TryGetValue(id, out Doc? doc) ? doc.Clone() : null;

    public IReadOnlyDictionary<string, Doc> Snapshot() =>
        _docs.ToDictionary(kv => kv.Key, kv => kv.Value.Clone(), StringComparer.Ordinal);

    private ApplyResult ApplyInsert(string id, long optime, string value)
    {
        Doc doc = _docs.GetOrAdd(id, _ => new Doc());
        lock (doc)
        {
            if (doc.Initialized && doc.Optime >= optime)
            {
                Interlocked.Increment(ref _idempotentReplays);
                return ApplyResult.IdempotentReplay;
            }
            doc.Value = value;
            doc.Optime = optime;
            doc.Deleted = false;
            doc.Initialized = true;
            Interlocked.Increment(ref _applies);
            return ApplyResult.Applied;
        }
    }

    private ApplyResult ApplyUpdate(string id, long optime, string value)
    {
        if (!_docs.TryGetValue(id, out Doc? doc))
        {
            Interlocked.Increment(ref _targetMissing);
            return ApplyResult.TargetMissing;
        }
        lock (doc)
        {
            if (doc.Deleted)
            {
                Interlocked.Increment(ref _stalePostDelete);
                return ApplyResult.IdempotentReplay;
            }
            if (doc.Optime >= optime)
            {
                Interlocked.Increment(ref _idempotentReplays);
                return ApplyResult.IdempotentReplay;
            }
            doc.Value = value;
            doc.Optime = optime;
            Interlocked.Increment(ref _applies);
            return ApplyResult.Applied;
        }
    }

    private ApplyResult ApplyDelete(string id, long optime)
    {
        if (!_docs.TryGetValue(id, out Doc? doc))
        {
            Interlocked.Increment(ref _idempotentReplays);
            return ApplyResult.IdempotentReplay;
        }
        lock (doc)
        {
            if (doc.Optime >= optime)
            {
                Interlocked.Increment(ref _idempotentReplays);
                return ApplyResult.IdempotentReplay;
            }
            doc.Deleted = true;
            doc.Optime = optime;
            Interlocked.Increment(ref _applies);
            return ApplyResult.Applied;
        }
    }
}

public sealed class Doc
{
    public string Value { get; set; } = "";
    public long Optime { get; set; }
    public bool Deleted { get; set; }
    public bool Initialized { get; set; }

    public Doc Clone() => new()
    {
        Value = Value,
        Optime = Optime,
        Deleted = Deleted,
        Initialized = Initialized,
    };
}

public enum ApplyResult
{
    Applied,
    IdempotentReplay,
    TargetMissing,
    Permanent,
}
