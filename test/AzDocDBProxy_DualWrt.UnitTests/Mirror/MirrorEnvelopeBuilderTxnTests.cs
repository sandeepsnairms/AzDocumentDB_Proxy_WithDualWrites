using AzDocDBProxy_DualWrt.Core.Mirror;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

/// <summary>
/// PLAN.md Phase 3: <see cref="MirrorEnvelopeBuilder"/> behavior with a
/// <see cref="TransactionContext"/>.
/// </summary>
public class MirrorEnvelopeBuilderTxnTests
{
    private static WriteOpDoc Doc(int i, BsonDocument? key = null) =>
        new(
            Coll: "orders",
            Bson: new byte[] { 0x05, 0, 0, 0, 0 },
            Id: new BsonInt32(i),
            DocumentKey: key);

    [Fact]
    public void Default_TransactionContext_uses_bucketed_SessionId_and_omits_lsid()
    {
        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "insert",
            db: "shop",
            docs: new[] { Doc(1) },
            failedIndices: null,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1,
            sessionBucketCount: 4);

        envs.Should().HaveCount(1);
        envs[0].Lsid.Should().BeNull();
        envs[0].TxnNumber.Should().BeNull();
        envs[0].SessionId.Should().NotStartWith("txn-");
    }

    [Fact]
    public void Transactional_context_routes_every_envelope_to_txn_session_and_carries_coords()
    {
        Guid lsid = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        long txnNumber = 17;
        TransactionContext txn = new(lsid, txnNumber, AutocommitFalse: true);

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "update",
            db: "shop",
            docs: new[] { Doc(1), Doc(2), Doc(3) },
            failedIndices: null,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1,
            sessionBucketCount: 4,
            txn: txn);

        string expectedSession = TransactionContextExtractor.SessionIdFor(lsid, txnNumber);
        envs.Should().HaveCount(3);
        envs.Should().AllSatisfy(e =>
        {
            e.SessionId.Should().Be(expectedSession);
            e.Lsid.Should().Be(lsid);
            e.TxnNumber.Should().Be(txnNumber);
        });
    }

    [Fact]
    public void Incomplete_TransactionContext_does_not_route_as_txn()
    {
        // Lsid present but autocommit=true: NOT a transaction. Must NOT route to txn session.
        TransactionContext partial = new(Guid.NewGuid(), TxnNumber: 1, AutocommitFalse: false);
        partial.InTransaction.Should().BeFalse();

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "insert",
            db: "shop",
            docs: new[] { Doc(1) },
            failedIndices: null,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1,
            sessionBucketCount: 4,
            txn: partial);

        envs[0].Lsid.Should().BeNull();
        envs[0].TxnNumber.Should().BeNull();
        envs[0].SessionId.Should().NotStartWith("txn-");
    }

    [Fact]
    public void BuildTxnControlEnvelope_carries_lsid_txnNumber_and_session_id()
    {
        Guid lsid = Guid.NewGuid();
        long txnNumber = 42;

        MirrorEnvelope env = MirrorEnvelopeBuilder.BuildTxnControlEnvelope(
            command: "commitTransaction",
            db: "shop",
            lsid: lsid,
            txnNumber: txnNumber,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1);

        env.Coll.Should().Be("$cmd");
        env.OpType.Should().Be("commitTransaction");
        env.BsonPayload.IsEmpty.Should().BeTrue();
        env.Lsid.Should().Be(lsid);
        env.TxnNumber.Should().Be(txnNumber);
        env.SessionId.Should().Be(TransactionContextExtractor.SessionIdFor(lsid, txnNumber));
    }

    [Fact]
    public void BuildTxnControlEnvelope_supports_abortTransaction()
    {
        Guid lsid = Guid.NewGuid();
        MirrorEnvelope env = MirrorEnvelopeBuilder.BuildTxnControlEnvelope(
            command: "abortTransaction",
            db: "shop",
            lsid: lsid,
            txnNumber: 1,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1);

        env.OpType.Should().Be("abortTransaction");
        env.Lsid.Should().Be(lsid);
    }

    [Fact]
    public void BuildTxnControlEnvelope_rejects_unsupported_command()
    {
        Action act = () => MirrorEnvelopeBuilder.BuildTxnControlEnvelope(
            command: "ping",
            db: "shop",
            lsid: Guid.NewGuid(),
            txnNumber: 1,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1);

        act.Should().Throw<ArgumentException>().WithMessage("*ping*");
    }

    // A filter-by-business-key update carries no top-level _id (Id == null) but the proxy
    // populates DocumentKey from the equality predicate. This mirrors risprod.inventory.
    private static WriteOpDoc KeyOnlyDoc(string keyField, string keyValue) =>
        new(
            Coll: "inventory",
            Bson: new byte[] { 0x05, 0, 0, 0, 0 },
            Id: null,
            DocumentKey: new BsonDocument(keyField, keyValue));

    [Fact]
    public void Filter_by_business_key_updates_fan_out_across_buckets()
    {
        // Regression: previously these collapsed onto the single "<no-id>" bucket because
        // sessionId was derived from Id only. With DocumentKey-based bucketing, distinct
        // business keys must spread across multiple buckets.
        const int buckets = 256;
        WriteOpDoc[] docs = Enumerable.Range(0, 500)
            .Select(i => KeyOnlyDoc("sku", $"sku-{i}"))
            .ToArray();

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "update",
            db: "risprod",
            docs: docs,
            failedIndices: null,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1,
            sessionBucketCount: buckets);

        int distinctBuckets = envs.Select(e => e.SessionId).Distinct().Count();
        distinctBuckets.Should().BeGreaterThan(50,
            "distinct business keys must fan out, not collapse onto <no-id>");
        envs.Select(e => e.SessionId).Should().Equal(
            docs.Select(d => SessionBucketing.BucketForDocumentKey(d.DocumentKey, buckets)),
            "each business key must use its own hash, which may collide with the fallback bucket");
    }

    [Fact]
    public void Same_business_key_updates_stay_co_located_for_fifo()
    {
        const int buckets = 256;
        WriteOpDoc[] docs = Enumerable.Range(0, 20)
            .Select(_ => KeyOnlyDoc("sku", "sku-hot"))
            .ToArray();

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "update",
            db: "risprod",
            docs: docs,
            failedIndices: null,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1,
            sessionBucketCount: buckets);

        envs.Select(e => e.SessionId).Distinct().Should().ContainSingle(
            "same key must map to one bucket to preserve per-key FIFO");
    }

    [Fact]
    public void Id_keyed_writes_still_bucket_by_id()
    {
        // No regression: when DocumentKey carries _id (or is absent) bucketing matches
        // the id-based result exactly.
        const int buckets = 256;
        WriteOpDoc withKey = new(
            Coll: "orders",
            Bson: new byte[] { 0x05, 0, 0, 0, 0 },
            Id: new BsonInt32(12345),
            DocumentKey: new BsonDocument("_id", new BsonInt32(12345)));

        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: "update",
            db: "shop",
            docs: new[] { withKey },
            failedIndices: null,
            optime: new BsonTimestamp(1, 0),
            optimeSource: OptimeSources.Backend,
            enqueuedAtUnixMs: 1,
            sessionBucketCount: buckets);

        envs[0].SessionId.Should().Be(SessionBucketing.BucketFor(new BsonInt32(12345), buckets));
    }
}