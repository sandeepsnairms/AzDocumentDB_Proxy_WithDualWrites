using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Core.Wire;
using AzDocDBProxy_DualWrt.UnitTests.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

/// <summary>
/// PLAN.md Phase 3: <see cref="TransactionContextExtractor"/> reads lsid+txnNumber+autocommit
/// from an OP_MSG body. Verifies wire-shape compatibility with real driver emission.
/// </summary>
public class TransactionContextExtractorTests
{
    [Fact]
    public void Extract_returns_None_when_payload_is_empty()
    {
        TransactionContext ctx = TransactionContextExtractor.Extract(ReadOnlySpan<byte>.Empty);
        ctx.Should().Be(TransactionContext.None);
        ctx.InTransaction.Should().BeFalse();
    }

    [Fact]
    public void Extract_returns_None_when_body_has_no_lsid()
    {
        BsonDocument body = new()
        {
            { "insert", "orders" },
            { "$db", "shop" },
        };
        byte[] frame = OpMsgBuilder.Frame(body, requestId: 1, responseTo: 0);
        ReadOnlySpan<byte> payload = frame.AsSpan(MessageHeader.Size);

        TransactionContext ctx = TransactionContextExtractor.Extract(payload);

        ctx.Lsid.Should().BeNull();
        ctx.TxnNumber.Should().BeNull();
        ctx.AutocommitFalse.Should().BeFalse();
        ctx.InTransaction.Should().BeFalse();
    }

    [Fact]
    public void Extract_parses_lsid_only_when_no_txnNumber()
    {
        // Modern drivers send lsid on every command for session tracking; that alone
        // is NOT a transaction.
        Guid lsid = Guid.NewGuid();
        BsonDocument body = new()
        {
            { "insert", "orders" },
            { "lsid", new BsonDocument("id", new BsonBinaryData(lsid.ToByteArray(), BsonBinarySubType.UuidStandard)) },
            { "$db", "shop" },
        };
        byte[] frame = OpMsgBuilder.Frame(body, requestId: 1, responseTo: 0);

        TransactionContext ctx = TransactionContextExtractor.Extract(frame.AsSpan(MessageHeader.Size));

        ctx.Lsid.Should().Be(lsid);
        ctx.TxnNumber.Should().BeNull();
        ctx.InTransaction.Should().BeFalse();
    }

    [Fact]
    public void Extract_parses_full_transaction_context()
    {
        Guid lsid = Guid.NewGuid();
        BsonDocument body = new()
        {
            { "insert", "orders" },
            { "lsid", new BsonDocument("id", new BsonBinaryData(lsid.ToByteArray(), BsonBinarySubType.UuidStandard)) },
            { "txnNumber", new BsonInt64(123) },
            { "autocommit", false },
            { "$db", "shop" },
        };
        byte[] frame = OpMsgBuilder.Frame(body, requestId: 1, responseTo: 0);

        TransactionContext ctx = TransactionContextExtractor.Extract(frame.AsSpan(MessageHeader.Size));

        ctx.Lsid.Should().Be(lsid);
        ctx.TxnNumber.Should().Be(123);
        ctx.AutocommitFalse.Should().BeTrue();
        ctx.InTransaction.Should().BeTrue();
    }

    [Fact]
    public void Extract_parses_txnNumber_when_emitted_as_Int32()
    {
        // Some legacy paths emit small txn numbers as Int32; the extractor must accept either.
        Guid lsid = Guid.NewGuid();
        BsonDocument body = new()
        {
            { "lsid", new BsonDocument("id", new BsonBinaryData(lsid.ToByteArray(), BsonBinarySubType.UuidStandard)) },
            { "txnNumber", new BsonInt32(5) },
            { "autocommit", false },
            { "$db", "shop" },
        };
        byte[] frame = OpMsgBuilder.Frame(body, requestId: 1, responseTo: 0);

        TransactionContext ctx = TransactionContextExtractor.Extract(frame.AsSpan(MessageHeader.Size));

        ctx.TxnNumber.Should().Be(5);
        ctx.InTransaction.Should().BeTrue();
    }

    [Fact]
    public void InTransaction_is_false_when_autocommit_is_true()
    {
        Guid lsid = Guid.NewGuid();
        BsonDocument body = new()
        {
            { "lsid", new BsonDocument("id", new BsonBinaryData(lsid.ToByteArray(), BsonBinarySubType.UuidStandard)) },
            { "txnNumber", new BsonInt64(1) },
            { "autocommit", true },
            { "$db", "shop" },
        };
        byte[] frame = OpMsgBuilder.Frame(body, requestId: 1, responseTo: 0);

        TransactionContext ctx = TransactionContextExtractor.Extract(frame.AsSpan(MessageHeader.Size));

        ctx.AutocommitFalse.Should().BeFalse();
        ctx.InTransaction.Should().BeFalse();
    }

    [Fact]
    public void SessionIdFor_returns_stable_txn_routing_string()
    {
        Guid lsid = Guid.Parse("11111111-2222-3333-4444-555555555555");
        string id = TransactionContextExtractor.SessionIdFor(lsid, txnNumber: 42);
        id.Should().Be("txn-11111111222233334444555555555555-42");
    }

    [Fact]
    public void FromBody_returns_same_result_as_Extract()
    {
        Guid lsid = Guid.NewGuid();
        BsonDocument body = new()
        {
            { "lsid", new BsonDocument("id", new BsonBinaryData(lsid.ToByteArray(), BsonBinarySubType.UuidStandard)) },
            { "txnNumber", new BsonInt64(7) },
            { "autocommit", false },
        };
        byte[] frame = OpMsgBuilder.Frame(body, requestId: 1, responseTo: 0);

        TransactionContext fromPayload = TransactionContextExtractor.Extract(frame.AsSpan(MessageHeader.Size));
        TransactionContext fromBson = TransactionContextExtractor.FromBody(body);

        fromBson.Should().Be(fromPayload);
        fromBson.InTransaction.Should().BeTrue();
    }
}
