using System.Buffers.Binary;
using System.Text;
using AzDocDBProxy_DualWrt.Core.Wire;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// One write document extracted from an OP_MSG insert/update/delete command.
/// For insert: <see cref="Bson"/> is the document being inserted; <see cref="Id"/> is its <c>_id</c>.
/// For update: <see cref="Bson"/> is the <c>{q,u,multi?,upsert?}</c> sub-document; <see cref="Id"/> is <c>q._id</c> if present.
/// For delete: <see cref="Bson"/> is the <c>{q,limit}</c> sub-document; <see cref="Id"/> is <c>q._id</c> if present.
/// <see cref="DocumentKey"/> is the change-stream-style identity used by the worker collator
/// (Phase 1): <c>{_id}</c> for inserts; the top-level equality-predicate fields of <c>q</c> for
/// update/delete (includes <c>_id</c> AND any shard-key fields driver included in the filter).
/// Null when neither <c>_id</c> nor any equality field is available.
/// </summary>
public readonly record struct WriteOpDoc(string Coll, ReadOnlyMemory<byte> Bson, BsonValue? Id, BsonDocument? DocumentKey = null);

/// <summary>
/// Pulls per-document mirror inputs out of an OP_MSG insert/update/delete frame.
/// Walks kind-1 document-sequence sections AND falls back to body-embedded
/// <c>documents</c>/<c>updates</c>/<c>deletes</c> arrays — which is what
/// mongosh and the official Node driver emit for small batches.
/// </summary>
public static class WritePayloadExtractor
{
    private const byte SectionKindBody = 0;
    private const byte SectionKindDocumentSequence = 1;

    public static IReadOnlyList<WriteOpDoc> Extract(string commandName, ReadOnlySpan<byte> payload)
    {
        string expectedIdentifier = commandName switch
        {
            "insert" => "documents",
            "update" => "updates",
            "delete" => "deletes",
            _ => throw new ArgumentException($"WritePayloadExtractor: unsupported command '{commandName}'", nameof(commandName)),
        };

        if (payload.Length < 5)
        {
            return Array.Empty<WriteOpDoc>();
        }

        uint flags = BinaryPrimitives.ReadUInt32LittleEndian(payload[..4]);
        bool checksumPresent = (flags & (uint)OpMsgFlags.ChecksumPresent) != 0;
        int end = checksumPresent ? payload.Length - 4 : payload.Length;

        string? coll = null;
        List<WriteOpDoc>? docs = null;
        List<WriteOpDoc>? bodyDocs = null;
        int cursor = 4;

        while (cursor < end)
        {
            byte kind = payload[cursor++];
            switch (kind)
            {
                case SectionKindBody:
                {
                    int docLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
                    ParseBody(payload.Slice(cursor, docLen), commandName, expectedIdentifier, ref coll, ref bodyDocs);
                    cursor += docLen;
                    break;
                }
                case SectionKindDocumentSequence:
                {
                    int sectionLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
                    int sectionEnd = cursor + sectionLen;
                    int idStart = cursor + 4;
                    int nul = payload.Slice(idStart, sectionEnd - idStart).IndexOf((byte)0);
                    string identifier = Encoding.UTF8.GetString(payload.Slice(idStart, nul));
                    int docsStart = idStart + nul + 1;

                    if (identifier == expectedIdentifier)
                    {
                        docs ??= new List<WriteOpDoc>(capacity: 8);
                        ExtractDocs(payload[docsStart..sectionEnd], commandName, docs);
                    }

                    cursor = sectionEnd;
                    break;
                }
                default:
                    throw new FrameParseException(
                        FrameRejectReason.UnsupportedSectionKind,
                        MongoErrorCode.FailedToParse,
                        $"AzDocDBProxy_DualWrt: unexpected OP_MSG section kind {kind} during write extraction");
            }
        }

        // Prefer kind-1 docs when present (modern drivers). Otherwise fall back to body-embedded
        // array (mongosh and many drivers' small-batch path). Per OP_MSG spec these are mutually
        // exclusive — drivers pull a field out of the body into a kind-1 section or leave it inline,
        // but never both.
        if (docs is null && bodyDocs is not null)
        {
            docs = bodyDocs;
        }

        if (coll is null || docs is null || docs.Count == 0)
        {
            return Array.Empty<WriteOpDoc>();
        }

        // Fill in coll on each doc (since we may have seen sections before body).
        for (int i = 0; i < docs.Count; i++)
        {
            WriteOpDoc d = docs[i];
            if (d.Coll.Length == 0)
            {
                docs[i] = d with { Coll = coll };
            }
        }

        return docs;
    }

    private static void ExtractDocs(ReadOnlySpan<byte> docsSpan, string commandName, List<WriteOpDoc> sink)
    {
        int cursor = 0;
        while (cursor < docsSpan.Length)
        {
            if (cursor + 4 > docsSpan.Length)
            {
                throw new FrameParseException(
                    FrameRejectReason.MalformedBson,
                    MongoErrorCode.FailedToParse,
                    "AzDocDBProxy_DualWrt: truncated kind-1 document length");
            }

            int docLen = BinaryPrimitives.ReadInt32LittleEndian(docsSpan.Slice(cursor, 4));
            if (docLen < 5 || cursor + docLen > docsSpan.Length)
            {
                throw new FrameParseException(
                    FrameRejectReason.MalformedBson,
                    MongoErrorCode.FailedToParse,
                    $"AzDocDBProxy_DualWrt: malformed kind-1 document length {docLen}");
            }

            ReadOnlySpan<byte> docSpan = docsSpan.Slice(cursor, docLen);
            BsonDocument doc = DeserializeDocument(docSpan);
            (BsonValue? id, BsonDocument? key) = GetIdAndKey(doc, commandName);
            byte[] bsonCopy = docSpan.ToArray();
            sink.Add(new WriteOpDoc(Coll: "", Bson: bsonCopy, Id: id, DocumentKey: key));
            cursor += docLen;
        }
    }

    private static void ParseBody(
        ReadOnlySpan<byte> bodyDoc,
        string commandName,
        string expectedIdentifier,
        ref string? coll,
        ref List<WriteOpDoc>? bodyDocs)
    {
        BsonDocument doc = DeserializeDocument(bodyDoc);

        if (coll is null && doc.TryGetValue(commandName, out BsonValue collVal) && collVal.IsString)
        {
            coll = collVal.AsString;
        }

        if (coll is null)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: command body missing '{commandName}: <coll>' field");
        }

        // Body-embedded array path (mongosh / Node driver small batches).
        if (doc.TryGetValue(expectedIdentifier, out BsonValue arrVal) && arrVal.IsBsonArray)
        {
            BsonArray arr = arrVal.AsBsonArray;
            bodyDocs ??= new List<WriteOpDoc>(capacity: arr.Count);
            foreach (BsonValue elem in arr)
            {
                if (!elem.IsBsonDocument)
                {
                    continue;
                }

                BsonDocument elemDoc = elem.AsBsonDocument;
                byte[] elemBytes = SerializeBsonDocument(elemDoc);
                (BsonValue? id, BsonDocument? key) = GetIdAndKey(elemDoc, commandName);
                bodyDocs.Add(new WriteOpDoc(Coll: coll, Bson: elemBytes, Id: id, DocumentKey: key));
            }
        }
    }

    private static byte[] SerializeBsonDocument(BsonDocument doc)
    {
        using MemoryStream ms = new();
        using BsonBinaryWriter writer = new(ms);
        BsonSerializer.Serialize(writer, doc);
        return ms.ToArray();
    }

    /// <summary>
    /// Computes both the legacy <c>_id</c> (used for SB session bucketing) and the
    /// change-stream-style <c>DocumentKey</c> (used as the worker collator's dedup key) from
    /// a single deserialized command sub-document. Single deserialization, both outputs.
    /// </summary>
    private static (BsonValue? Id, BsonDocument? DocumentKey) GetIdAndKey(BsonDocument doc, string commandName)
    {
        if (commandName == "insert")
        {
            BsonValue? id = doc.TryGetValue("_id", out BsonValue insertId) ? insertId : null;
            // Limitation: for sharded collections with a non-_id shard key, the true change-stream
            // DocumentKey would include the shard-key fields too. Without a shard-key registry
            // at the proxy, we ship _id alone and accept the dedup-collision risk on cross-shard
            // identical-_id inserts (extremely rare in practice).
            BsonDocument? key = id is not null ? new BsonDocument("_id", id) : null;
            return (id, key);
        }

        if (doc.TryGetValue("q", out BsonValue qVal) && qVal.IsBsonDocument)
        {
            BsonDocument filter = qVal.AsBsonDocument;
            BsonValue? id = filter.TryGetValue("_id", out BsonValue idVal) ? idVal : null;
            BsonDocument? key = BuildKeyFromFilter(filter);
            return (id, key);
        }

        return (null, null);
    }

    /// <summary>
    /// Extracts the equality-predicate subset of an update/delete <c>q</c> filter. Skips
    /// top-level $-operators (e.g. <c>$and</c>) and any field whose value is a sub-document
    /// composed entirely of $-operator keys (e.g. <c>{age: {$gt: 5}}</c>) — those are
    /// matching predicates, not equalities, and cannot identify a specific document.
    /// </summary>
    private static BsonDocument? BuildKeyFromFilter(BsonDocument filter)
    {
        BsonDocument? key = null;
        foreach (BsonElement el in filter)
        {
            if (el.Name.Length > 0 && el.Name[0] == '$')
            {
                continue;
            }
            if (el.Value.IsBsonDocument)
            {
                BsonDocument sub = el.Value.AsBsonDocument;
                if (sub.ElementCount > 0)
                {
                    bool allKeysDollar = true;
                    foreach (BsonElement sel in sub)
                    {
                        if (sel.Name.Length == 0 || sel.Name[0] != '$')
                        {
                            allKeysDollar = false;
                            break;
                        }
                    }
                    if (allKeysDollar)
                    {
                        continue;
                    }
                }
            }
            (key ??= new BsonDocument()).Add(el.Name, el.Value);
        }
        return key is { ElementCount: > 0 } ? key : null;
    }

    private static BsonDocument DeserializeDocument(ReadOnlySpan<byte> span)
    {
        using MemoryStream ms = new(span.ToArray());
        using BsonBinaryReader reader = new(ms);
        return BsonSerializer.Deserialize<BsonDocument>(reader);
    }
}
