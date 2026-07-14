using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.UnitTests.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

public class WritePayloadExtractorTests
{
    private static readonly string[] TenantIdKey = new[] { "tenant", "_id" };
    private static readonly string[] IdOnlyKey = new[] { "_id" };
    [Fact]
    public void Extracts_insert_documents_with_ids_and_collection()
    {
        BsonDocument body = new() { { "insert", "users" }, { "$db", "app" } };
        BsonDocument doc1 = new() { { "_id", 1 }, { "name", "alice" } };
        BsonDocument doc2 = new() { { "_id", 2 }, { "name", "bob" } };
        byte[] frame = OpMsgBuilder.Frame(body, sequences: [("documents", [doc1, doc2])]);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("insert", frame.AsSpan(16));

        docs.Should().HaveCount(2);
        docs[0].Coll.Should().Be("users");
        docs[0].Id!.AsInt32.Should().Be(1);
        docs[1].Coll.Should().Be("users");
        docs[1].Id!.AsInt32.Should().Be(2);
    }

    [Fact]
    public void Extracts_update_with_id_from_q_filter()
    {
        BsonDocument body = new() { { "update", "users" }, { "$db", "app" } };
        BsonDocument upd1 = new()
        {
            { "q", new BsonDocument("_id", 42) },
            { "u", new BsonDocument("$set", new BsonDocument("name", "carol")) },
        };
        byte[] frame = OpMsgBuilder.Frame(body, sequences: [("updates", [upd1])]);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("update", frame.AsSpan(16));

        docs.Should().HaveCount(1);
        docs[0].Coll.Should().Be("users");
        docs[0].Id!.AsInt32.Should().Be(42);
    }

    [Fact]
    public void Extracts_update_with_null_id_when_filter_lacks_id()
    {
        BsonDocument body = new() { { "update", "users" }, { "$db", "app" } };
        BsonDocument upd1 = new()
        {
            { "q", new BsonDocument("name", "anyone") },
            { "u", new BsonDocument("$set", new BsonDocument("active", true)) },
        };
        byte[] frame = OpMsgBuilder.Frame(body, sequences: [("updates", [upd1])]);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("update", frame.AsSpan(16));

        docs.Should().HaveCount(1);
        docs[0].Id.Should().BeNull();
    }

    [Fact]
    public void Returns_empty_when_command_has_no_matching_section()
    {
        BsonDocument body = new() { { "insert", "users" }, { "$db", "app" } };
        // No kind-1 section AND no body-embedded array.
        byte[] frame = OpMsgBuilder.Frame(body);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("insert", frame.AsSpan(16));

        docs.Should().BeEmpty();
    }

    [Fact]
    public void Extracts_insert_documents_from_body_embedded_array_when_no_kind1_section_present()
    {
        // mongosh and the official Node driver embed the `documents` array inline in the body
        // (kind=0) for small batches rather than emitting a kind=1 document-sequence section.
        BsonDocument doc1 = new() { { "_id", 1 }, { "name", "alice" } };
        BsonDocument doc2 = new() { { "_id", 2 }, { "name", "bob" } };
        BsonDocument body = new()
        {
            { "insert", "users" },
            { "$db", "app" },
            { "documents", new BsonArray { doc1, doc2 } },
        };
        byte[] frame = OpMsgBuilder.Frame(body);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("insert", frame.AsSpan(16));

        docs.Should().HaveCount(2);
        docs[0].Coll.Should().Be("users");
        docs[0].Id!.AsInt32.Should().Be(1);
        docs[1].Coll.Should().Be("users");
        docs[1].Id!.AsInt32.Should().Be(2);
    }

    [Fact]
    public void Extracts_update_from_body_embedded_array_with_id_from_q_filter()
    {
        BsonDocument upd = new()
        {
            { "q", new BsonDocument("_id", 42) },
            { "u", new BsonDocument("$set", new BsonDocument("name", "carol")) },
        };
        BsonDocument body = new()
        {
            { "update", "users" },
            { "$db", "app" },
            { "updates", new BsonArray { upd } },
        };
        byte[] frame = OpMsgBuilder.Frame(body);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("update", frame.AsSpan(16));

        docs.Should().HaveCount(1);
        docs[0].Coll.Should().Be("users");
        docs[0].Id!.AsInt32.Should().Be(42);
    }

    [Fact]
    public void Kind1_section_wins_over_body_embedded_array_when_both_present()
    {
        // Drivers shouldn't emit both, but if they do, the kind=1 section is authoritative.
        BsonDocument bodyDoc = new() { { "_id", 100 }, { "src", "body" } };
        BsonDocument seqDoc = new() { { "_id", 200 }, { "src", "sequence" } };
        BsonDocument body = new()
        {
            { "insert", "users" },
            { "$db", "app" },
            { "documents", new BsonArray { bodyDoc } },
        };
        byte[] frame = OpMsgBuilder.Frame(body, sequences: [("documents", [seqDoc])]);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("insert", frame.AsSpan(16));

        docs.Should().HaveCount(1);
        docs[0].Id!.AsInt32.Should().Be(200);
    }

    [Fact]
    public void Insert_sets_DocumentKey_to_id_field()
    {
        BsonDocument body = new() { { "insert", "users" }, { "$db", "app" } };
        BsonDocument doc = new() { { "_id", 5 }, { "name", "alice" } };
        byte[] frame = OpMsgBuilder.Frame(body, sequences: [("documents", [doc])]);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("insert", frame.AsSpan(16));

        docs.Should().HaveCount(1);
        docs[0].DocumentKey.Should().NotBeNull();
        docs[0].DocumentKey!["_id"].AsInt32.Should().Be(5);
        docs[0].DocumentKey!.ElementCount.Should().Be(1);
    }

    [Fact]
    public void Update_sets_DocumentKey_from_q_equality_fields_only()
    {
        BsonDocument body = new() { { "update", "users" }, { "$db", "app" } };
        BsonDocument upd = new()
        {
            { "q", new BsonDocument { { "tenant", "acme" }, { "_id", 7 }, { "$comment", "ignored" } } },
            { "u", new BsonDocument("$set", new BsonDocument("v", 1)) },
        };
        byte[] frame = OpMsgBuilder.Frame(body, sequences: [("updates", [upd])]);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("update", frame.AsSpan(16));

        docs.Should().HaveCount(1);
        BsonDocument key = docs[0].DocumentKey!;
        key.Should().NotBeNull();
        key.Names.Should().BeEquivalentTo(TenantIdKey);
        key["tenant"].AsString.Should().Be("acme");
        key["_id"].AsInt32.Should().Be(7);
    }

    [Fact]
    public void Update_with_operator_valued_filter_skips_value_operator_subdocs()
    {
        BsonDocument body = new() { { "update", "items" }, { "$db", "app" } };
        BsonDocument upd = new()
        {
            { "q", new BsonDocument { { "_id", 1 }, { "ver", new BsonDocument("$gt", 5) } } },
            { "u", new BsonDocument("$set", new BsonDocument("v", 2)) },
        };
        byte[] frame = OpMsgBuilder.Frame(body, sequences: [("updates", [upd])]);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("update", frame.AsSpan(16));

        docs.Should().HaveCount(1);
        BsonDocument key = docs[0].DocumentKey!;
        key.Should().NotBeNull();
        key.Names.Should().BeEquivalentTo(IdOnlyKey);
    }

    [Fact]
    public void Delete_sets_DocumentKey_from_q_equality_fields()
    {
        BsonDocument body = new() { { "delete", "items" }, { "$db", "app" } };
        BsonDocument del = new()
        {
            { "q", new BsonDocument { { "_id", 9 } } },
            { "limit", 1 },
        };
        byte[] frame = OpMsgBuilder.Frame(body, sequences: [("deletes", [del])]);

        IReadOnlyList<WriteOpDoc> docs = WritePayloadExtractor.Extract("delete", frame.AsSpan(16));

        docs.Should().HaveCount(1);
        docs[0].DocumentKey.Should().NotBeNull();
        docs[0].DocumentKey!["_id"].AsInt32.Should().Be(9);
    }
}
