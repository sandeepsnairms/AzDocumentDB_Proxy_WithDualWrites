using System.Buffers.Binary;
using System.Text;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Header-less OP_QUERY parser. Operates on the payload after the 16-byte message header.
/// Layout (little-endian):
///   int32 flags
///   cstring fullCollectionName  (e.g. "admin.$cmd")
///   int32 numberToSkip
///   int32 numberToReturn
///   document query              (BSON document)
///   [optional] document returnFieldsSelector
///
/// Locates the query document. Command-level validation (including rejecting an
/// unexpected returnFieldsSelector) is performed by <see cref="LegacyCommandCodec"/>;
/// collection reads and their optional projections use <see cref="LegacyReadValidator"/>.
/// </summary>
public static class OpQueryParser
{
    public static OpQueryLayout Parse(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < 4 + 1 + 4 + 4 + 5)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: OP_QUERY payload too small ({payload.Length} bytes)");
        }

        int flags = BinaryPrimitives.ReadInt32LittleEndian(payload[..4]);
        int cursor = 4;

        int nul = payload[cursor..].IndexOf((byte)0);
        if (nul < 0)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_QUERY fullCollectionName not nul-terminated");
        }

        string fullCollectionName = Encoding.UTF8.GetString(payload.Slice(cursor, nul));
        cursor += nul + 1; // skip cstring + nul

        if (payload.Length < cursor + 4 + 4 + 5)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_QUERY truncated before numberToSkip/numberToReturn");
        }

        int numberToSkip = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
        cursor += 4;
        int numberToReturn = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
        cursor += 4;

        int queryDocOffset = cursor;
        int queryDocLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
        if (queryDocLen < 5 || queryDocLen > payload.Length - queryDocOffset)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: OP_QUERY query document length {queryDocLen} invalid (payload remainder {payload.Length - queryDocOffset})");
        }

        return new OpQueryLayout(
            Flags: flags,
            FullCollectionName: fullCollectionName,
            NumberToSkip: numberToSkip,
            NumberToReturn: numberToReturn,
            QueryDocOffset: queryDocOffset,
            QueryDocLength: queryDocLen);
    }
}
