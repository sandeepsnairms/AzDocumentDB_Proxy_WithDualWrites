using System.Buffers.Binary;
using System.Text;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Zero-copy BSON helpers limited to what the hot-path classifier needs.
/// Full BSON traversal lives in <c>BsonWalker</c> (Phase 4, for $out/$merge detection).
/// </summary>
public static class BsonPeek
{
    // BSON element type bytes referenced by the streaming walker. Only types that
    // appear at the top level of a Mongo command body are listed; embedded docs
    // are skipped by length, so we don't need every subtype.
    private const byte TypeDouble    = 0x01;
    private const byte TypeString    = 0x02;
    private const byte TypeDocument  = 0x03;
    private const byte TypeArray     = 0x04;
    private const byte TypeBinary    = 0x05;
    private const byte TypeUndefined = 0x06;
    private const byte TypeObjectId  = 0x07;
    private const byte TypeBoolean   = 0x08;
    private const byte TypeDateTime  = 0x09;
    private const byte TypeNull      = 0x0A;
    private const byte TypeRegex     = 0x0B;
    private const byte TypeDbPointer = 0x0C;
    private const byte TypeJsCode    = 0x0D;
    private const byte TypeSymbol    = 0x0E;
    private const byte TypeJsScope   = 0x0F;
    private const byte TypeInt32     = 0x10;
    private const byte TypeTimestamp = 0x11;
    private const byte TypeInt64     = 0x12;
    private const byte TypeDecimal   = 0x13;
    private const byte TypeMinKey    = 0xFF;
    private const byte TypeMaxKey    = 0x7F;

    /// <summary>
    /// Returns the name of the first element in a BSON document. Mongo command documents
    /// place the command name as the first key, so this is the cheapest valid classifier input.
    /// </summary>
    public static string FirstKey(ReadOnlySpan<byte> bsonDocument)
    {
        if (bsonDocument.Length < 5)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: BSON document smaller than minimum (5 bytes)");
        }

        int declaredLen = BinaryPrimitives.ReadInt32LittleEndian(bsonDocument[..4]);
        if (declaredLen != bsonDocument.Length)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: BSON length mismatch (header={declaredLen}, span={bsonDocument.Length})");
        }

        // 5-byte document = empty document {}; no command name to read.
        if (declaredLen <= 5)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: BSON command document is empty");
        }

        // byte 4: element type
        // bytes 5+: cstring (element name), nul-terminated
        ReadOnlySpan<byte> nameRegion = bsonDocument[5..];
        int nul = nameRegion.IndexOf((byte)0);
        if (nul < 0)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: first BSON element name not nul-terminated");
        }

        return Encoding.UTF8.GetString(nameRegion[..nul]);
    }

    /// <summary>
    /// Streaming walk over a top-level BSON document looking for a string-valued field
    /// with the supplied <paramref name="fieldName"/>. Returns the value if found, or
    /// <c>null</c> if the field is absent or has a non-string type. Allocation-free
    /// except for the returned UTF-8 string.
    ///
    /// Used by the proxy hot path to extract <c>$db</c> from a command body without
    /// materializing a <c>BsonDocument</c> (saves ~1 µs and one heap allocation per frame).
    /// </summary>
    public static string? FindStringField(ReadOnlySpan<byte> bsonDocument, string fieldName)
    {
        ArgumentException.ThrowIfNullOrEmpty(fieldName);
        if (bsonDocument.Length < 5)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: BSON document smaller than minimum (5 bytes)");
        }

        int declaredLen = BinaryPrimitives.ReadInt32LittleEndian(bsonDocument[..4]);
        if (declaredLen != bsonDocument.Length || declaredLen < 5)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: BSON length mismatch (header={declaredLen}, span={bsonDocument.Length})");
        }

        Span<byte> nameBytes = stackalloc byte[64];
        int nameByteLen = Encoding.UTF8.GetByteCount(fieldName);
        byte[]? rented = null;
        Span<byte> nameKey = nameByteLen <= nameBytes.Length
            ? nameBytes[..nameByteLen]
            : (rented = System.Buffers.ArrayPool<byte>.Shared.Rent(nameByteLen)).AsSpan(0, nameByteLen);

        try
        {
            Encoding.UTF8.GetBytes(fieldName, nameKey);

            // Skip 4-byte length header; walk elements until the document terminator (0x00).
            int cursor = 4;
            while (cursor < declaredLen - 1)
            {
                byte type = bsonDocument[cursor++];
                if (type == 0x00)
                {
                    // Premature terminator before declared end.
                    return null;
                }

                ReadOnlySpan<byte> rest = bsonDocument[cursor..];
                int nul = rest.IndexOf((byte)0);
                if (nul < 0)
                {
                    throw new FrameParseException(
                        FrameRejectReason.MalformedBson,
                        MongoErrorCode.FailedToParse,
                        "AzDocDBProxy_DualWrt: element name not nul-terminated");
                }

                ReadOnlySpan<byte> key = rest[..nul];
                cursor += nul + 1;

                if (type == TypeString && key.SequenceEqual(nameKey))
                {
                    int strLen = BinaryPrimitives.ReadInt32LittleEndian(bsonDocument.Slice(cursor, 4));
                    if (strLen <= 0 || cursor + 4 + strLen > declaredLen)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.MalformedBson,
                            MongoErrorCode.FailedToParse,
                            $"AzDocDBProxy_DualWrt: malformed BSON string length {strLen} for field '{fieldName}'");
                    }

                    // String value is `strLen` bytes including the trailing nul.
                    return Encoding.UTF8.GetString(bsonDocument.Slice(cursor + 4, strLen - 1));
                }

                cursor += SkipValue(bsonDocument, cursor, type);
            }

            return null;
        }
        finally
        {
            if (rented is not null)
            {
                System.Buffers.ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    /// <summary>
    /// Two-level nested lookup: finds a subdocument named <paramref name="parentField"/>
    /// in <paramref name="bsonDocument"/>, then a string-valued field named
    /// <paramref name="childField"/> inside it. Returns the string value or <c>null</c>
    /// if either field is missing or has the wrong type.
    ///
    /// Used by the Phase 4 mirror-sync path to peek <c>writeConcern.w</c> without
    /// materializing a <see cref="MongoDB.Bson.BsonDocument"/>.
    /// </summary>
    public static string? FindNestedStringField(ReadOnlySpan<byte> bsonDocument, string parentField, string childField)
    {
        ArgumentException.ThrowIfNullOrEmpty(parentField);
        ArgumentException.ThrowIfNullOrEmpty(childField);
        if (bsonDocument.Length < 5)
        {
            return null;
        }

        int declaredLen = BinaryPrimitives.ReadInt32LittleEndian(bsonDocument[..4]);
        if (declaredLen != bsonDocument.Length || declaredLen < 5)
        {
            return null;
        }

        Span<byte> parentBytes = stackalloc byte[64];
        int parentByteLen = Encoding.UTF8.GetByteCount(parentField);
        byte[]? rentedParent = null;
        Span<byte> parentKey = parentByteLen <= parentBytes.Length
            ? parentBytes[..parentByteLen]
            : (rentedParent = System.Buffers.ArrayPool<byte>.Shared.Rent(parentByteLen)).AsSpan(0, parentByteLen);

        try
        {
            Encoding.UTF8.GetBytes(parentField, parentKey);

            int cursor = 4;
            while (cursor < declaredLen - 1)
            {
                byte type = bsonDocument[cursor++];
                if (type == 0x00)
                {
                    return null;
                }

                ReadOnlySpan<byte> rest = bsonDocument[cursor..];
                int nul = rest.IndexOf((byte)0);
                if (nul < 0)
                {
                    return null;
                }

                ReadOnlySpan<byte> key = rest[..nul];
                cursor += nul + 1;

                if (type == TypeDocument && key.SequenceEqual(parentKey))
                {
                    int subLen = BinaryPrimitives.ReadInt32LittleEndian(bsonDocument.Slice(cursor, 4));
                    if (subLen < 5 || cursor + subLen > declaredLen)
                    {
                        return null;
                    }
                    return FindStringField(bsonDocument.Slice(cursor, subLen), childField);
                }

                cursor += SkipValue(bsonDocument, cursor, type);
            }

            return null;
        }
        finally
        {
            if (rentedParent is not null)
            {
                System.Buffers.ArrayPool<byte>.Shared.Return(rentedParent);
            }
        }
    }

    /// <summary>
    /// Returns the byte length of a BSON value with the given <paramref name="type"/>
    /// starting at <paramref name="offset"/>. Embedded documents and arrays are skipped
    /// by their length prefix without walking their contents.
    /// </summary>
    private static int SkipValue(ReadOnlySpan<byte> doc, int offset, byte type)
    {
        switch (type)
        {
            case TypeDouble:
            case TypeDateTime:
            case TypeInt64:
            case TypeTimestamp:
                return 8;
            case TypeInt32:
                return 4;
            case TypeBoolean:
                return 1;
            case TypeNull:
            case TypeUndefined:
            case TypeMinKey:
            case TypeMaxKey:
                return 0;
            case TypeObjectId:
                return 12;
            case TypeDecimal:
                return 16;
            case TypeString:
            case TypeSymbol:
            case TypeJsCode:
            {
                int len = BinaryPrimitives.ReadInt32LittleEndian(doc.Slice(offset, 4));
                return 4 + len;
            }
            case TypeDocument:
            case TypeArray:
            case TypeJsScope:
            {
                int len = BinaryPrimitives.ReadInt32LittleEndian(doc.Slice(offset, 4));
                return len;
            }
            case TypeBinary:
            {
                int len = BinaryPrimitives.ReadInt32LittleEndian(doc.Slice(offset, 4));
                return 4 + 1 + len; // length + subtype byte + bytes
            }
            case TypeRegex:
            {
                // Two consecutive cstrings.
                ReadOnlySpan<byte> tail = doc[offset..];
                int firstNul = tail.IndexOf((byte)0);
                int secondNul = tail[(firstNul + 1)..].IndexOf((byte)0);
                return firstNul + 1 + secondNul + 1;
            }
            case TypeDbPointer:
            {
                int len = BinaryPrimitives.ReadInt32LittleEndian(doc.Slice(offset, 4));
                return 4 + len + 12; // string + ObjectId
            }
            default:
                throw new FrameParseException(
                    FrameRejectReason.MalformedBson,
                    MongoErrorCode.FailedToParse,
                    $"AzDocDBProxy_DualWrt: unsupported BSON element type 0x{type:X2} at offset {offset}");
        }
    }
}
