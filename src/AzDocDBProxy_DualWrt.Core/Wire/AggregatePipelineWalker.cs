using System.Buffers.Binary;
using System.Text;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Outcome of <see cref="AggregatePipelineWalker.Inspect"/> over an <c>aggregate</c>
/// command body. Maps directly to the §1.2 routing classes plus the byte/depth caps.
/// </summary>
public enum AggregatePipelineDecision
{
    /// <summary>Pipeline is legal: route as Read.</summary>
    Read,

    /// <summary>Last stage is <c>$out</c> or <c>$merge</c>. Reject with code 13 (Unauthorized) per Fixes.md §1.2.</summary>
    RejectOutOrMerge,

    /// <summary>Pipeline array byte length exceeds <c>router.max_pipeline_bytes</c>. Reject with code 168.</summary>
    RejectExceedsBytes,

    /// <summary>Pipeline stage count exceeds <c>router.max_pipeline_depth</c>. Reject with code 168.</summary>
    RejectExceedsDepth,

    /// <summary>Pipeline field is missing, not an array, or has a non-document element. Reject with code 9 (FailedToParse).</summary>
    RejectMalformed,
}

/// <summary>
/// Bounded walker for the top-level <c>pipeline</c> array of an <c>aggregate</c> command,
/// implementing the §1.2 algorithm: byte cap fail-fast, then a depth-capped walk that
/// peeks each stage's first key. Returns the last stage's first key so the caller can
/// classify <c>$out</c>/<c>$merge</c> rejection vs. plain Read.
///
/// No stage body is materialized; the walker reads one type byte, one short cstring,
/// one int32 length, one type byte and one cstring per stage, then skips by length.
/// </summary>
public static class AggregatePipelineWalker
{
    public static AggregatePipelineDecision Inspect(
        ReadOnlySpan<byte> bodyDoc,
        int maxPipelineBytes,
        int maxPipelineDepth,
        out int stageCount,
        out string? lastStageFirstKey)
    {
        stageCount = 0;
        lastStageFirstKey = null;

        if (!TryLocatePipelineArray(bodyDoc, out int arrayOffset, out int arrayLength))
        {
            return AggregatePipelineDecision.RejectMalformed;
        }

        if (arrayLength > maxPipelineBytes)
        {
            return AggregatePipelineDecision.RejectExceedsBytes;
        }

        // The array doc occupies bodyDoc[arrayOffset .. arrayOffset+arrayLength].
        // Its byte layout: int32 length (=arrayLength) + elements + 0x00 terminator.
        ReadOnlySpan<byte> arr = bodyDoc.Slice(arrayOffset, arrayLength);
        int cursor = 4; // past the length prefix
        int end = arrayLength - 1; // exclude trailing terminator

        // Bounded loop: at most maxPipelineDepth + 1 iterations so we can detect "over cap"
        // (the +1 iteration is observed and rejected).
        int iterations = 0;
        while (cursor < arrayLength)
        {
            if (iterations++ > maxPipelineDepth)
            {
                return AggregatePipelineDecision.RejectExceedsDepth;
            }

            if (cursor >= arrayLength)
            {
                return AggregatePipelineDecision.RejectMalformed;
            }

            byte type = arr[cursor++];
            if (type == 0x00)
            {
                // End-of-array terminator. Normal exit.
                break;
            }

            if (type != 0x03) // BSON embedded document
            {
                return AggregatePipelineDecision.RejectMalformed;
            }

            // Skip array-index cstring ("0", "1", "2", ...). Bounded by a few bytes.
            int nul = arr[cursor..end].IndexOf((byte)0);
            if (nul < 0)
            {
                return AggregatePipelineDecision.RejectMalformed;
            }
            cursor += nul + 1;

            if (cursor + 4 > arrayLength)
            {
                return AggregatePipelineDecision.RejectMalformed;
            }
            int stageLen = BinaryPrimitives.ReadInt32LittleEndian(arr.Slice(cursor, 4));
            if (stageLen < 5 || cursor + stageLen > arrayLength)
            {
                return AggregatePipelineDecision.RejectMalformed;
            }

            // Peek the first element of the stage doc: bytes [cursor+4 ..]
            // Layout: int32 length, type byte, cstring key, value..., 0x00 terminator.
            int stagePeek = cursor + 4;
            if (stagePeek >= cursor + stageLen)
            {
                return AggregatePipelineDecision.RejectMalformed;
            }
            byte stageType = arr[stagePeek];
            if (stageType == 0x00)
            {
                // Empty stage doc {} — malformed aggregation stage.
                return AggregatePipelineDecision.RejectMalformed;
            }
            int keyStart = stagePeek + 1;
            int keyScanEnd = cursor + stageLen;
            int keyNul = arr[keyStart..keyScanEnd].IndexOf((byte)0);
            if (keyNul < 0)
            {
                return AggregatePipelineDecision.RejectMalformed;
            }
            lastStageFirstKey = Encoding.UTF8.GetString(arr.Slice(keyStart, keyNul));

            cursor += stageLen;
            stageCount++;
        }

        if (stageCount > maxPipelineDepth)
        {
            return AggregatePipelineDecision.RejectExceedsDepth;
        }

        if (stageCount > 0 &&
            lastStageFirstKey is not null &&
            (lastStageFirstKey == "$out" || lastStageFirstKey == "$merge"))
        {
            return AggregatePipelineDecision.RejectOutOrMerge;
        }

        return AggregatePipelineDecision.Read;
    }

    /// <summary>
    /// Locates the top-level <c>pipeline</c> field's array value. Returns the array
    /// doc's offset into <paramref name="bodyDoc"/> and its declared byte length.
    /// </summary>
    private static bool TryLocatePipelineArray(ReadOnlySpan<byte> bodyDoc, out int arrayOffset, out int arrayLength)
    {
        arrayOffset = 0;
        arrayLength = 0;

        if (bodyDoc.Length < 5)
        {
            return false;
        }

        int declaredLen = BinaryPrimitives.ReadInt32LittleEndian(bodyDoc[..4]);
        if (declaredLen != bodyDoc.Length || declaredLen < 5)
        {
            return false;
        }

        ReadOnlySpan<byte> nameKey = "pipeline"u8;
        int cursor = 4;
        while (cursor < declaredLen - 1)
        {
            byte type = bodyDoc[cursor++];
            if (type == 0x00)
            {
                return false;
            }

            int nul = bodyDoc[cursor..].IndexOf((byte)0);
            if (nul < 0)
            {
                return false;
            }
            ReadOnlySpan<byte> key = bodyDoc.Slice(cursor, nul);
            cursor += nul + 1;

            bool isPipeline = key.SequenceEqual(nameKey);

            if (isPipeline)
            {
                if (type != 0x04) // BSON array
                {
                    return false;
                }
                if (cursor + 4 > declaredLen)
                {
                    return false;
                }
                int arrayLen = BinaryPrimitives.ReadInt32LittleEndian(bodyDoc.Slice(cursor, 4));
                if (arrayLen < 5 || cursor + arrayLen > declaredLen)
                {
                    return false;
                }
                arrayOffset = cursor;
                arrayLength = arrayLen;
                return true;
            }

            int valueLen = SkipValueLength(bodyDoc, cursor, type, declaredLen);
            if (valueLen < 0)
            {
                return false;
            }
            cursor += valueLen;
        }

        return false;
    }

    private static int SkipValueLength(ReadOnlySpan<byte> doc, int offset, byte type, int docEnd)
    {
        switch (type)
        {
            case 0x01: // double
            case 0x09: // datetime
            case 0x11: // timestamp
            case 0x12: // int64
                return 8;
            case 0x10: // int32
                return 4;
            case 0x08: // bool
                return 1;
            case 0x0A: // null
            case 0x06: // undefined
            case 0xFF: // minKey
            case 0x7F: // maxKey
                return 0;
            case 0x07: // ObjectId
                return 12;
            case 0x13: // decimal128
                return 16;
            case 0x02: // string
            case 0x0D: // js code
            case 0x0E: // symbol
            {
                if (offset + 4 > docEnd)
                {
                    return -1;
                }
                int strLen = BinaryPrimitives.ReadInt32LittleEndian(doc.Slice(offset, 4));
                if (strLen < 1 || offset + 4 + strLen > docEnd)
                {
                    return -1;
                }
                return 4 + strLen;
            }
            case 0x03: // embedded doc
            case 0x04: // array
            case 0x0F: // js code with scope
            {
                if (offset + 4 > docEnd)
                {
                    return -1;
                }
                int subLen = BinaryPrimitives.ReadInt32LittleEndian(doc.Slice(offset, 4));
                if (subLen < 5 || offset + subLen > docEnd)
                {
                    return -1;
                }
                return subLen;
            }
            case 0x05: // binary
            {
                if (offset + 5 > docEnd)
                {
                    return -1;
                }
                int binLen = BinaryPrimitives.ReadInt32LittleEndian(doc.Slice(offset, 4));
                if (binLen < 0 || offset + 5 + binLen > docEnd)
                {
                    return -1;
                }
                return 5 + binLen;
            }
            case 0x0B: // regex: two cstrings
            {
                int n1 = doc[offset..docEnd].IndexOf((byte)0);
                if (n1 < 0)
                {
                    return -1;
                }
                int n2 = doc[(offset + n1 + 1)..docEnd].IndexOf((byte)0);
                if (n2 < 0)
                {
                    return -1;
                }
                return n1 + 1 + n2 + 1;
            }
            case 0x0C: // dbpointer
            {
                if (offset + 4 > docEnd)
                {
                    return -1;
                }
                int dbLen = BinaryPrimitives.ReadInt32LittleEndian(doc.Slice(offset, 4));
                if (dbLen < 1 || offset + 4 + dbLen + 12 > docEnd)
                {
                    return -1;
                }
                return 4 + dbLen + 12;
            }
            default:
                return -1;
        }
    }
}
