using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Wire;

public class BsonPeekTests
{
    [Fact]
    public void Returns_first_key_for_well_formed_command()
    {
        byte[] bytes = OpMsgBuilder.SerializeBson(new BsonDocument { { "find", "coll" }, { "filter", new BsonDocument() } });
        BsonPeek.FirstKey(bytes).Should().Be("find");
    }

    [Fact]
    public void Throws_on_empty_document()
    {
        byte[] bytes = OpMsgBuilder.SerializeBson(new BsonDocument());
        FluentActions.Invoking(() => BsonPeek.FirstKey(bytes))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.MalformedBson);
    }

    [Fact]
    public void Throws_on_length_mismatch()
    {
        byte[] bytes = OpMsgBuilder.SerializeBson(new BsonDocument("ping", 1));
        bytes[0] = 99; // corrupt declared length
        FluentActions.Invoking(() => BsonPeek.FirstKey(bytes))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.MalformedBson);
    }

    [Fact]
    public void FindStringField_returns_value_at_first_position()
    {
        byte[] bytes = OpMsgBuilder.SerializeBson(new BsonDocument { { "$db", "shop" } });
        BsonPeek.FindStringField(bytes, "$db").Should().Be("shop");
    }

    [Fact]
    public void FindStringField_walks_past_non_matching_fields_of_varied_types()
    {
        BsonDocument doc = new()
        {
            { "insert", "orders" },
            { "documents", new BsonArray { new BsonDocument("_id", 1) } },
            { "ordered", true },
            { "writeConcern", new BsonDocument("w", 1) },
            { "lsid", new BsonDocument("id", BsonBinaryData.Create(new byte[16])) },
            { "txnNumber", 42L },
            { "$db", "shop" },
        };
        byte[] bytes = OpMsgBuilder.SerializeBson(doc);

        BsonPeek.FindStringField(bytes, "$db").Should().Be("shop");
        BsonPeek.FindStringField(bytes, "insert").Should().Be("orders");
    }

    [Fact]
    public void FindStringField_returns_null_when_absent()
    {
        byte[] bytes = OpMsgBuilder.SerializeBson(new BsonDocument { { "ping", 1 } });
        BsonPeek.FindStringField(bytes, "$db").Should().BeNull();
    }

    [Fact]
    public void FindStringField_returns_null_when_field_is_not_a_string()
    {
        byte[] bytes = OpMsgBuilder.SerializeBson(new BsonDocument { { "$db", 42 } });
        BsonPeek.FindStringField(bytes, "$db").Should().BeNull();
    }

    [Fact]
    public void FindStringField_handles_unicode_keys()
    {
        byte[] bytes = OpMsgBuilder.SerializeBson(new BsonDocument { { "ünıcödé", "value" }, { "$db", "测试" } });
        BsonPeek.FindStringField(bytes, "$db").Should().Be("测试");
        BsonPeek.FindStringField(bytes, "ünıcödé").Should().Be("value");
    }

    [Fact]
    public void FindStringField_throws_on_malformed_doc()
    {
        byte[] bytes = OpMsgBuilder.SerializeBson(new BsonDocument { { "$db", "shop" } });
        bytes[0] = 99; // corrupt declared length
        FluentActions.Invoking(() => BsonPeek.FindStringField(bytes, "$db"))
            .Should().Throw<FrameParseException>()
            .Where(e => e.Reason == FrameRejectReason.MalformedBson);
    }
}
