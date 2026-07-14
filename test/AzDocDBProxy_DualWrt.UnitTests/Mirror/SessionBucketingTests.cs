using AzDocDBProxy_DualWrt.Core.Mirror;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

public class SessionBucketingTests
{
    [Fact]
    public void Same_objectId_always_maps_to_same_bucket()
    {
        BsonObjectId id = new(ObjectId.GenerateNewId());

        string b1 = SessionBucketing.BucketFor(id, 256);
        string b2 = SessionBucketing.BucketFor(id, 256);

        b1.Should().Be(b2);
    }

    [Theory]
    [InlineData(256, 3)]
    [InlineData(64, 2)]
    [InlineData(1000, 3)]
    [InlineData(20000, 5)]
    public void Bucket_string_is_zero_padded(int bucketCount, int expectedWidth)
    {
        string bucket = SessionBucketing.BucketFor(BsonInt32.Create(123), bucketCount);
        bucket.Length.Should().Be(expectedWidth);
        int parsed = int.Parse(bucket, System.Globalization.CultureInfo.InvariantCulture);
        parsed.Should().BeInRange(0, bucketCount - 1);
    }

    [Fact]
    public void Null_id_maps_to_a_fixed_bucket()
    {
        string b1 = SessionBucketing.BucketFor(null, 256);
        string b2 = SessionBucketing.BucketFor(null, 256);
        b1.Should().Be(b2);
    }

    [Fact]
    public void Throws_on_non_positive_bucket_count()
    {
        FluentActions.Invoking(() => SessionBucketing.BucketFor(BsonInt32.Create(1), 0))
            .Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void Distinct_ids_spread_across_buckets()
    {
        HashSet<string> seen = new(StringComparer.Ordinal);
        for (int i = 0; i < 1000; i++)
        {
            seen.Add(SessionBucketing.BucketFor(BsonInt32.Create(i), 256));
        }
        // Statistically should hit most of the 256 buckets.
        seen.Count.Should().BeGreaterThan(200);
    }

    [Fact]
    public void DocumentKey_with_id_matches_id_only_hashing()
    {
        BsonObjectId id = new(ObjectId.GenerateNewId());
        BsonDocument key = new() { { "_id", id }, { "shardKey", "az-east" } };

        int fromKey = SessionBucketing.BucketIndexForDocumentKey(key, 32);
        int fromId = SessionBucketing.BucketIndexFor(id, 32);

        fromKey.Should().Be(fromId);
    }

    [Fact]
    public void DocumentKey_without_id_fans_out_across_buckets()
    {
        HashSet<int> seen = new();
        for (int i = 0; i < 1000; i++)
        {
            BsonDocument key = new() { { "shardKey", $"k-{i}" } };
            seen.Add(SessionBucketing.BucketIndexForDocumentKey(key, 32));
        }
        // Should hit essentially all 32 lanes rather than pinning to one.
        seen.Count.Should().BeGreaterThan(25);
    }

    [Fact]
    public void DocumentKey_field_order_does_not_affect_bucket()
    {
        BsonDocument a = new() { { "region", "east" }, { "tenant", 42 } };
        BsonDocument b = new() { { "tenant", 42 }, { "region", "east" } };

        SessionBucketing.BucketIndexForDocumentKey(a, 64)
            .Should().Be(SessionBucketing.BucketIndexForDocumentKey(b, 64));
    }

    [Fact]
    public void Null_or_empty_DocumentKey_falls_back_to_no_id_bucket()
    {
        int noKey = SessionBucketing.BucketIndexForDocumentKey(null, 32);
        int emptyKey = SessionBucketing.BucketIndexForDocumentKey(new BsonDocument(), 32);
        int noId = SessionBucketing.BucketIndexFor(null, 32);

        noKey.Should().Be(noId);
        emptyKey.Should().Be(noId);
    }
}
