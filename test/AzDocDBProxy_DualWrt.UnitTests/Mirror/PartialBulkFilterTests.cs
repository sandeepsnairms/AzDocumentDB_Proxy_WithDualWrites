using AzDocDBProxy_DualWrt.Core.Mirror;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

/// <summary>
/// PLAN.md Phase 2: end-to-end behavior of <see cref="MirrorEnvelopeBuilder"/>.
/// Verifies indices listed in <c>writeErrors[].index</c> are NOT mirrored to the secondary.
/// </summary>
public class PartialBulkFilterTests
{
    private const string Db = "tenant_a";
    private const string Coll = "orders";

    private static WriteOpDoc Doc(int i) =>
        new(Coll: Coll, Bson: BuildBson(i), Id: new BsonInt32(i), DocumentKey: null);

    private static byte[] BuildBson(int i)
    {
        BsonDocument d = new() { { "_id", i }, { "v", i * 10 } };
        return d.ToBson();
    }

    [Fact]
    public void Builds_one_envelope_per_doc_when_no_writeErrors()
    {
        WriteOpDoc[] docs = new[] { Doc(0), Doc(1), Doc(2) };

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "insert",
            db: Db,
            docs: docs,
            failedIndices: null,
            optime: new BsonTimestamp(1, 1),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 100,
            sessionBucketCount: 4);

        envs.Should().HaveCount(3);
        envs.Select(e => e.OpType).Should().AllBe("insert");
    }

    [Fact]
    public void Skips_indices_in_FailedIndices()
    {
        WriteOpDoc[] docs = new[] { Doc(0), Doc(1), Doc(2), Doc(3), Doc(4) };
        IReadOnlySet<int> failed = new HashSet<int> { 1, 3 };

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "insert",
            db: Db,
            docs: docs,
            failedIndices: failed,
            optime: new BsonTimestamp(1, 1),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 100,
            sessionBucketCount: 4);

        envs.Should().HaveCount(3);
        envs.Select(e => e.BsonPayload.ToArray())
            .Should().BeEquivalentTo(new[] { BuildBson(0), BuildBson(2), BuildBson(4) });
    }

    [Fact]
    public void Bulk_of_1000_with_two_writeErrors_yields_998_envelopes()
    {
        // Exact scenario called out in PLAN.md Phase 2.
        const int total = 1000;
        WriteOpDoc[] docs = new WriteOpDoc[total];
        for (int i = 0; i < total; i++)
        {
            docs[i] = Doc(i);
        }
        IReadOnlySet<int> failed = new HashSet<int> { 42, 777 };

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "insert",
            db: Db,
            docs: docs,
            failedIndices: failed,
            optime: new BsonTimestamp(1, 1),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 100,
            sessionBucketCount: 4);

        envs.Should().HaveCount(998);
        // Verify rejected indices are NOT present (by their _id payload).
        byte[] rejected42 = BuildBson(42);
        byte[] rejected777 = BuildBson(777);
        envs.Any(e => e.BsonPayload.Span.SequenceEqual(rejected42)).Should().BeFalse();
        envs.Any(e => e.BsonPayload.Span.SequenceEqual(rejected777)).Should().BeFalse();
        // Verify a neighbor that should still be present.
        byte[] kept41 = BuildBson(41);
        envs.Any(e => e.BsonPayload.Span.SequenceEqual(kept41)).Should().BeTrue();
    }

    [Fact]
    public void Returns_empty_list_when_all_indices_rejected()
    {
        WriteOpDoc[] docs = new[] { Doc(0), Doc(1) };
        IReadOnlySet<int> failed = new HashSet<int> { 0, 1 };

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "insert",
            db: Db,
            docs: docs,
            failedIndices: failed,
            optime: new BsonTimestamp(1, 1),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 100,
            sessionBucketCount: 4);

        envs.Should().BeEmpty();
    }

    [Fact]
    public void Returns_empty_list_for_empty_input()
    {
        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "insert",
            db: Db,
            docs: Array.Empty<WriteOpDoc>(),
            failedIndices: null,
            optime: new BsonTimestamp(1, 1),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 100,
            sessionBucketCount: 4);

        envs.Should().BeEmpty();
    }

    [Fact]
    public void Preserves_input_order()
    {
        WriteOpDoc[] docs = new[] { Doc(10), Doc(20), Doc(30), Doc(40) };
        IReadOnlySet<int> failed = new HashSet<int> { 2 };

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "update",
            db: Db,
            docs: docs,
            failedIndices: failed,
            optime: new BsonTimestamp(1, 1),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 100,
            sessionBucketCount: 4);

        envs.Should().HaveCount(3);
        envs[0].BsonPayload.Span.SequenceEqual(BuildBson(10)).Should().BeTrue();
        envs[1].BsonPayload.Span.SequenceEqual(BuildBson(20)).Should().BeTrue();
        envs[2].BsonPayload.Span.SequenceEqual(BuildBson(40)).Should().BeTrue();
    }

    [Fact]
    public void Carries_DocumentKey_to_envelope()
    {
        BsonDocument key = new() { { "tenantId", "t1" }, { "_id", "x" } };
        WriteOpDoc doc = new(Coll: Coll, Bson: BuildBson(1), Id: new BsonString("x"), DocumentKey: key);

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "update",
            db: Db,
            docs: new[] { doc },
            failedIndices: null,
            optime: new BsonTimestamp(1, 1),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 100,
            sessionBucketCount: 4);

        envs.Should().HaveCount(1);
        envs[0].DocumentKey.Should().BeSameAs(key);
    }

    [Fact]
    public void Sets_SessionId_via_SessionBucketing()
    {
        WriteOpDoc doc = new(Coll: Coll, Bson: BuildBson(7), Id: new BsonInt32(7), DocumentKey: null);
        string expected = SessionBucketing.BucketFor(doc.Id, bucketCount: 8);

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "insert",
            db: Db,
            docs: new[] { doc },
            failedIndices: null,
            optime: new BsonTimestamp(1, 1),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 100,
            sessionBucketCount: 8);

        envs[0].SessionId.Should().Be(expected);
    }
}
