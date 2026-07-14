using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// On-disk frame format for the spill journal (Fixes.md §5.5). Hand-rolled, AOT-safe,
/// little-endian throughout.
///
/// Layout (all u32 / i32 / i64 are little-endian; strings are UTF-8, NOT nul-terminated):
/// <code>
/// [0..4)            u32 body_len      (length of the body that follows, NOT counting the trailing CRC)
/// [4..4+body_len)   body:
///                     u32 db_len           + db bytes
///                     u32 coll_len         + coll bytes
///                     u32 optype_len       + optype bytes
///                     u32 sessid_len       + sessid bytes
///                     u32 optimesrc_len    + optimesrc bytes  (Fixes.md §3.1)
///                     u8  opid_present (0 or 1)
///                       if 1: u32 opid_len + opid bytes
///                     i64 enqueued_at_unix_ms
///                     i32 optime_t
///                     i32 optime_i
///                     u32 payload_len + payload bytes
///                     // Phase 1 additions — absent on legacy frames; bit-flagged for forward-compat.
///                     u8  extension_flags                   (only present on new frames)
///                       bit 0: DocumentKey present
///                         u32 docKey_len + docKey bytes (serialized BSON document)
///                       bit 1: Lsid present
///                         16 bytes (UUID big-endian as Guid.ToByteArray())
///                       bit 2: TxnNumber present
///                         i64 txnNumber
///                       bits 3-7: reserved (must be zero)
/// [end..end+4)      u32 crc32         (over [0..end), i.e. header + body)
/// </code>
///
/// Forward-compat read rule: after parsing payload, if the body has trailing bytes, the next
/// byte is the extension flags. Legacy frames (pre-Phase-1) have no trailing bytes and decode
/// with all three optional fields null.
/// </summary>
public static class SpillFrame
{
    /// <summary>Length of the leading body-length prefix.</summary>
    public const int HeaderSize = 4;

    /// <summary>Length of the trailing CRC-32 trailer.</summary>
    public const int TrailerSize = 4;

    /// <summary>Hard cap on a single envelope's serialized length. Protects readers from corruption.</summary>
    public const int MaxBodyBytes = 64 * 1024 * 1024;

    private const byte ExtFlagDocumentKey = 0x01;
    private const byte ExtFlagLsid = 0x02;
    private const byte ExtFlagTxnNumber = 0x04;

    private const int LsidByteLength = 16;

    /// <summary>Returns the exact serialized size on disk for <paramref name="envelope"/>.</summary>
    public static int ComputeSize(MirrorEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        int body = ComputeBodyLength(envelope);
        return HeaderSize + body + TrailerSize;
    }

    /// <summary>
    /// Serializes <paramref name="envelope"/> into <paramref name="destination"/>. Returns the
    /// number of bytes written. Throws if the destination is too small.
    /// </summary>
    public static int Write(MirrorEnvelope envelope, Span<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        int bodyLen = ComputeBodyLength(envelope);
        int total = HeaderSize + bodyLen + TrailerSize;
        if (destination.Length < total)
        {
            throw new ArgumentException(
                $"Destination too small: need {total} bytes, have {destination.Length}", nameof(destination));
        }

        // [0..4) body length
        BinaryPrimitives.WriteUInt32LittleEndian(destination, (uint)bodyLen);

        int offset = HeaderSize;
        offset += WriteString(destination[offset..], envelope.Db);
        offset += WriteString(destination[offset..], envelope.Coll);
        offset += WriteString(destination[offset..], envelope.OpType);
        offset += WriteString(destination[offset..], envelope.SessionId);
        offset += WriteString(destination[offset..], envelope.OptimeSource);

        if (envelope.OpId is null)
        {
            destination[offset++] = 0;
        }
        else
        {
            destination[offset++] = 1;
            offset += WriteString(destination[offset..], envelope.OpId);
        }

        BinaryPrimitives.WriteInt64LittleEndian(destination[offset..], envelope.EnqueuedAtUnixMs);
        offset += sizeof(long);

        BinaryPrimitives.WriteInt32LittleEndian(destination[offset..], envelope.OperationTime.Timestamp);
        offset += sizeof(int);
        BinaryPrimitives.WriteInt32LittleEndian(destination[offset..], envelope.OperationTime.Increment);
        offset += sizeof(int);

        ReadOnlySpan<byte> payload = envelope.BsonPayload.Span;
        BinaryPrimitives.WriteUInt32LittleEndian(destination[offset..], (uint)payload.Length);
        offset += sizeof(uint);
        payload.CopyTo(destination[offset..]);
        offset += payload.Length;

        // Phase 1 extension trailer — always emitted by new writers, even when all flags zero,
        // so the format remains self-describing and future additions don't need another version bump.
        byte extFlags = 0;
        byte[]? docKeyBytes = null;
        if (envelope.DocumentKey is not null)
        {
            extFlags |= ExtFlagDocumentKey;
            docKeyBytes = SerializeBsonDocument(envelope.DocumentKey);
        }
        if (envelope.Lsid is not null)
        {
            extFlags |= ExtFlagLsid;
        }
        if (envelope.TxnNumber is not null)
        {
            extFlags |= ExtFlagTxnNumber;
        }
        destination[offset++] = extFlags;
        if (docKeyBytes is not null)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(destination[offset..], (uint)docKeyBytes.Length);
            offset += sizeof(uint);
            docKeyBytes.CopyTo(destination[offset..]);
            offset += docKeyBytes.Length;
        }
        if (envelope.Lsid is not null)
        {
            byte[] lsidBytes = envelope.Lsid.Value.ToByteArray();
            lsidBytes.CopyTo(destination[offset..]);
            offset += LsidByteLength;
        }
        if (envelope.TxnNumber is not null)
        {
            BinaryPrimitives.WriteInt64LittleEndian(destination[offset..], envelope.TxnNumber.Value);
            offset += sizeof(long);
        }

        // CRC over [0..offset) (header + body).
        uint crc = Crc32.HashToUInt32(destination[..offset]);
        BinaryPrimitives.WriteUInt32LittleEndian(destination[offset..], crc);
        offset += sizeof(uint);

        return offset;
    }

    /// <summary>
    /// Reads a single frame starting at index 0 of <paramref name="source"/>. Returns the envelope
    /// and the total bytes consumed via <paramref name="bytesRead"/>. Throws on CRC mismatch or malformed input.
    /// </summary>
    public static MirrorEnvelope Read(ReadOnlySpan<byte> source, out int bytesRead)
    {
        if (source.Length < HeaderSize + TrailerSize)
        {
            throw new InvalidDataException($"Spill frame truncated: {source.Length} bytes < minimum {HeaderSize + TrailerSize}");
        }

        uint bodyLen = BinaryPrimitives.ReadUInt32LittleEndian(source);
        if (bodyLen == 0 || bodyLen > MaxBodyBytes)
        {
            throw new InvalidDataException($"Spill frame body length out of range: {bodyLen}");
        }

        int total = HeaderSize + (int)bodyLen + TrailerSize;
        if (source.Length < total)
        {
            throw new InvalidDataException($"Spill frame truncated: have {source.Length} bytes, need {total}");
        }

        uint expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(HeaderSize + (int)bodyLen, TrailerSize));
        uint actualCrc = Crc32.HashToUInt32(source[..(HeaderSize + (int)bodyLen)]);
        if (expectedCrc != actualCrc)
        {
            throw new InvalidDataException($"Spill frame CRC mismatch: expected 0x{expectedCrc:X8}, got 0x{actualCrc:X8}");
        }

        ReadOnlySpan<byte> body = source.Slice(HeaderSize, (int)bodyLen);
        int offset = 0;

        string db = ReadString(body, ref offset);
        string coll = ReadString(body, ref offset);
        string opType = ReadString(body, ref offset);
        string sessionId = ReadString(body, ref offset);
        string optimeSource = ReadString(body, ref offset);

        if (offset >= body.Length)
        {
            throw new InvalidDataException("Spill frame truncated before opid_present byte");
        }
        byte opIdPresent = body[offset++];
        string? opId = opIdPresent switch
        {
            0 => null,
            1 => ReadString(body, ref offset),
            _ => throw new InvalidDataException($"Spill frame invalid opid_present byte: 0x{opIdPresent:X2}"),
        };

        if (offset + sizeof(long) + sizeof(int) * 2 + sizeof(uint) > body.Length)
        {
            throw new InvalidDataException("Spill frame truncated before fixed-width tail");
        }

        long enqueuedAtUnixMs = BinaryPrimitives.ReadInt64LittleEndian(body[offset..]);
        offset += sizeof(long);
        int optimeT = BinaryPrimitives.ReadInt32LittleEndian(body[offset..]);
        offset += sizeof(int);
        int optimeI = BinaryPrimitives.ReadInt32LittleEndian(body[offset..]);
        offset += sizeof(int);

        uint payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(body[offset..]);
        offset += sizeof(uint);

        if (offset + payloadLen > body.Length)
        {
            throw new InvalidDataException(
                $"Spill frame payload length out of range: body has {body.Length - offset} bytes left, header says {payloadLen}");
        }

        byte[] payload = body.Slice(offset, (int)payloadLen).ToArray();
        offset += (int)payloadLen;

        // Phase 1 extension trailer. Legacy frames have no trailing bytes — all three optional
        // fields decode as null. New frames carry an extFlags byte followed by the present fields
        // in fixed order: docKey, lsid, txnNumber.
        BsonDocument? documentKey = null;
        Guid? lsid = null;
        long? txnNumber = null;
        if (offset < body.Length)
        {
            byte extFlags = body[offset++];
            if ((extFlags & ExtFlagDocumentKey) != 0)
            {
                if (offset + sizeof(uint) > body.Length)
                {
                    throw new InvalidDataException("Spill frame truncated before docKey length");
                }
                uint dkLen = BinaryPrimitives.ReadUInt32LittleEndian(body[offset..]);
                offset += sizeof(uint);
                if (offset + dkLen > body.Length)
                {
                    throw new InvalidDataException($"Spill frame truncated reading docKey of length {dkLen}");
                }
                ReadOnlySpan<byte> dkBytes = body.Slice(offset, (int)dkLen);
                offset += (int)dkLen;
                try
                {
                    using MemoryStream ms = new(dkBytes.ToArray());
                    using BsonBinaryReader reader = new(ms);
                    documentKey = BsonSerializer.Deserialize<BsonDocument>(reader);
                }
                catch (Exception ex)
                {
                    throw new InvalidDataException($"Spill frame docKey is not valid BSON: {ex.Message}", ex);
                }
            }
            if ((extFlags & ExtFlagLsid) != 0)
            {
                if (offset + LsidByteLength > body.Length)
                {
                    throw new InvalidDataException("Spill frame truncated before lsid bytes");
                }
                lsid = new Guid(body.Slice(offset, LsidByteLength));
                offset += LsidByteLength;
            }
            if ((extFlags & ExtFlagTxnNumber) != 0)
            {
                if (offset + sizeof(long) > body.Length)
                {
                    throw new InvalidDataException("Spill frame truncated before txnNumber");
                }
                txnNumber = BinaryPrimitives.ReadInt64LittleEndian(body[offset..]);
                offset += sizeof(long);
            }
            // Reject unknown bits so a future writer can't silently feed garbage to an older reader.
            const byte knownFlagsMask = ExtFlagDocumentKey | ExtFlagLsid | ExtFlagTxnNumber;
            if ((extFlags & ~knownFlagsMask) != 0)
            {
                throw new InvalidDataException($"Spill frame has unknown extension flags: 0x{extFlags:X2}");
            }
        }

        if (offset != body.Length)
        {
            throw new InvalidDataException(
                $"Spill frame trailing-byte mismatch: {body.Length - offset} bytes unaccounted for");
        }

        bytesRead = total;
        return new MirrorEnvelope(
            Db: db,
            Coll: coll,
            OpType: opType,
            BsonPayload: payload,
            EnqueuedAtUnixMs: enqueuedAtUnixMs,
            SessionId: sessionId,
            OperationTime: new BsonTimestamp(optimeT, optimeI),
            OpId: opId,
            OptimeSource: optimeSource,
            DocumentKey: documentKey,
            Lsid: lsid,
            TxnNumber: txnNumber);
    }

    private static int ComputeBodyLength(MirrorEnvelope envelope)
    {
        int len = 0;
        len += sizeof(uint) + Encoding.UTF8.GetByteCount(envelope.Db);
        len += sizeof(uint) + Encoding.UTF8.GetByteCount(envelope.Coll);
        len += sizeof(uint) + Encoding.UTF8.GetByteCount(envelope.OpType);
        len += sizeof(uint) + Encoding.UTF8.GetByteCount(envelope.SessionId);
        len += sizeof(uint) + Encoding.UTF8.GetByteCount(envelope.OptimeSource);
        len += 1; // opid_present
        if (envelope.OpId is not null)
        {
            len += sizeof(uint) + Encoding.UTF8.GetByteCount(envelope.OpId);
        }
        len += sizeof(long);             // enqueued_at_unix_ms
        len += sizeof(int) + sizeof(int); // optime_t, optime_i
        len += sizeof(uint) + envelope.BsonPayload.Length; // payload
        // Phase 1 extension trailer (always present on new writes).
        len += 1; // extension_flags
        if (envelope.DocumentKey is not null)
        {
            len += sizeof(uint) + SerializeBsonDocument(envelope.DocumentKey).Length;
        }
        if (envelope.Lsid is not null)
        {
            len += LsidByteLength;
        }
        if (envelope.TxnNumber is not null)
        {
            len += sizeof(long);
        }
        return len;
    }

    private static byte[] SerializeBsonDocument(BsonDocument doc)
    {
        using MemoryStream ms = new();
        using BsonBinaryWriter writer = new(ms);
        BsonSerializer.Serialize(writer, doc);
        return ms.ToArray();
    }

    private static int WriteString(Span<byte> destination, string value)
    {
        int byteCount = Encoding.UTF8.GetByteCount(value);
        BinaryPrimitives.WriteUInt32LittleEndian(destination, (uint)byteCount);
        Encoding.UTF8.GetBytes(value, destination[sizeof(uint)..]);
        return sizeof(uint) + byteCount;
    }

    private static string ReadString(ReadOnlySpan<byte> body, ref int offset)
    {
        if (offset + sizeof(uint) > body.Length)
        {
            throw new InvalidDataException("Spill frame truncated before string length");
        }
        uint len = BinaryPrimitives.ReadUInt32LittleEndian(body[offset..]);
        offset += sizeof(uint);
        if (offset + len > body.Length)
        {
            throw new InvalidDataException($"Spill frame truncated reading string of length {len}");
        }
        string value = Encoding.UTF8.GetString(body.Slice(offset, (int)len));
        offset += (int)len;
        return value;
    }
}
