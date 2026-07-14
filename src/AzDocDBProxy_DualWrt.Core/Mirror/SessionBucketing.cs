using System.Globalization;
using System.IO.Hashing;
using System.Text;
using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// Hashes a BSON <c>_id</c> into one of K Service Bus session buckets.
/// Per Fixes.md §4.2 SB sessions preserve per-message receive order; co-locating
/// all ops for the same <c>_id</c> on one session preserves per-<c>_id</c> FIFO.
///
/// Uses xxHash32 (System.IO.Hashing) — stable across processes and pods so a single
/// <c>_id</c> always lands on the same bucket regardless of which proxy pod handled it.
/// </summary>
public static class SessionBucketing
{
    /// <summary>
    /// Returns the integer bucket index for an _id in <c>[0, bucketCount)</c>. Shared by the
    /// SB-session-key path (<see cref="BucketFor"/>) and the blob-log lane hasher so both
    /// transports route a given _id to the same partition.
    /// </summary>
    public static int BucketIndexFor(BsonValue? id, int bucketCount)
    {
        if (bucketCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(bucketCount), "Bucket count must be positive.");
        }

        byte[] bytes = SerializeIdForHashing(id);
        uint h = XxHash32.HashToUInt32(bytes);
        return (int)(h % (uint)bucketCount);
    }

    /// <summary>
    /// Returns the bucket string for an _id. Format: zero-padded decimal in [0, K).
    /// Pads to the digit width of <paramref name="bucketCount"/> for stable lexical sort.
    /// </summary>
    public static string BucketFor(BsonValue? id, int bucketCount)
    {
        return PadBucket(BucketIndexFor(id, bucketCount), bucketCount);
    }

    /// <summary>
    /// Returns the bucket string for a change-stream-style DocumentKey, using the same
    /// zero-padded format as <see cref="BucketFor"/>. Prefers <c>_id</c>; else hashes the
    /// full DocumentKey (equality-predicate fields) so filter-based updates/deletes that
    /// carry no <c>_id</c> still fan out across buckets instead of collapsing onto the
    /// single <c>&lt;no-id&gt;</c> bucket. Mirrors <see cref="BucketIndexForDocumentKey"/>.
    /// </summary>
    public static string BucketForDocumentKey(BsonDocument? documentKey, int bucketCount)
    {
        return PadBucket(BucketIndexForDocumentKey(documentKey, bucketCount), bucketCount);
    }

    private static string PadBucket(int bucket, int bucketCount)
    {
        int width = bucketCount switch
        {
            <= 10 => 1,
            <= 100 => 2,
            <= 1000 => 3,
            <= 10_000 => 4,
            _ => 5,
        };
        return bucket.ToString(CultureInfo.InvariantCulture).PadLeft(width, '0');
    }

    /// <summary>
    /// Returns the integer bucket index for a change-stream-style DocumentKey. Prefers
    /// <c>_id</c> when present; otherwise hashes the full DocumentKey (equality-predicate
    /// fields the driver included in <c>q</c>, e.g. shard-key components) so writes to
    /// distinct keys fan out across buckets while writes to the same key stay co-located
    /// for per-key FIFO. Falls back to the <c>&lt;no-id&gt;</c> bucket only when the
    /// DocumentKey is null or empty (truly identity-less filters).
    /// </summary>
    public static int BucketIndexForDocumentKey(BsonDocument? documentKey, int bucketCount)
    {
        if (bucketCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(bucketCount), "Bucket count must be positive.");
        }

        if (documentKey is null || documentKey.ElementCount == 0)
        {
            return BucketIndexFor(null, bucketCount);
        }

        if (documentKey.TryGetValue("_id", out BsonValue idValue)
            && idValue is not null
            && idValue.BsonType != BsonType.Null)
        {
            return BucketIndexFor(idValue, bucketCount);
        }

        byte[] bytes = SerializeDocumentKeyForHashing(documentKey);
        uint h = XxHash32.HashToUInt32(bytes);
        return (int)(h % (uint)bucketCount);
    }

    private static byte[] SerializeIdForHashing(BsonValue? id)
    {
        if (id is null)
        {
            // No _id (filter-based update/delete). All such ops share one bucket — they
            // preserve per-_id ordering only by virtue of single-doc filters touching
            // disjoint _ids; multi-doc filters are inherently un-orderable.
            return [(byte)'<', (byte)'n', (byte)'o', (byte)'-', (byte)'i', (byte)'d', (byte)'>'];
        }

        return id.BsonType switch
        {
            BsonType.ObjectId => id.AsObjectId.ToByteArray(),
            BsonType.String => Encoding.UTF8.GetBytes(id.AsString),
            BsonType.Int32 => BitConverter.GetBytes(id.AsInt32),
            BsonType.Int64 => BitConverter.GetBytes(id.AsInt64),
            BsonType.Binary => id.AsBsonBinaryData.Bytes,
            _ => Encoding.UTF8.GetBytes(id.ToString() ?? string.Empty),
        };
    }

    private static byte[] SerializeDocumentKeyForHashing(BsonDocument key)
    {
        // Sort field names so the hash is stable regardless of the order the driver
        // laid out the equality predicates in q.
        string[] names = new string[key.ElementCount];
        int i = 0;
        foreach (BsonElement e in key)
        {
            names[i++] = e.Name;
        }
        Array.Sort(names, StringComparer.Ordinal);

        using MemoryStream ms = new();
        foreach (string name in names)
        {
            byte[] nameBytes = Encoding.UTF8.GetBytes(name);
            ms.Write(nameBytes, 0, nameBytes.Length);
            ms.WriteByte(0x1F); // unit separator
            byte[] valueBytes = SerializeIdForHashing(key[name]);
            ms.Write(valueBytes, 0, valueBytes.Length);
            ms.WriteByte(0x1E); // record separator
        }
        return ms.ToArray();
    }
}
