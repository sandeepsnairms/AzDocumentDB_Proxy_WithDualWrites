using System.Buffers.Binary;
using System.Text;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Offsets/lengths of the kind-0 body document inside the OP_MSG payload
/// (the bytes that follow the 16-byte <see cref="MessageHeader"/>).
/// </summary>
public readonly record struct OpMsgLayout(uint Flags, int BodyDocumentOffset, int BodyDocumentLength);

/// <summary>
/// Parses OP_MSG payloads (everything after the 16-byte header) into a layout descriptor
/// pointing at the kind-0 body document. Applies Fixes.md §3.6 framer-level gates for
/// flag bits, section kinds and kind-1 identifiers. Does NOT deserialize BSON.
/// </summary>
public static class OpMsgParser
{
    private const byte SectionKindBody = 0;
    private const byte SectionKindDocumentSequence = 1;

    public static OpMsgLayout Parse(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < 5)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_MSG payload smaller than flagBits + section header");
        }

        uint flags = BinaryPrimitives.ReadUInt32LittleEndian(payload[..4]);
        FrameValidator.ValidateFlagBits(flags);

        bool checksumPresent = (flags & (uint)OpMsgFlags.ChecksumPresent) != 0;
        int end = checksumPresent ? payload.Length - 4 : payload.Length;
        if (checksumPresent && end < 4)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_MSG declared checksumPresent but payload too short");
        }

        int cursor = 4;
        int bodyOffset = -1;
        int bodyLength = 0;

        while (cursor < end)
        {
            byte kind = payload[cursor];
            cursor++;

            switch (kind)
            {
                case SectionKindBody:
                {
                    if (bodyOffset >= 0)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.DuplicateBodySection,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: OP_MSG contains more than one kind-0 section");
                    }
                    if (cursor + 4 > end)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: truncated kind-0 section header");
                    }
                    int docLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
                    if (docLen < 5 || cursor + docLen > end)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            $"AzDocDBProxy_DualWrt: kind-0 BSON length {docLen} invalid (cursor={cursor}, end={end})");
                    }
                    bodyOffset = cursor;
                    bodyLength = docLen;
                    cursor += docLen;
                    break;
                }

                case SectionKindDocumentSequence:
                {
                    if (cursor + 4 > end)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: truncated kind-1 section header");
                    }
                    int sectionLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
                    if (sectionLen < 5 || cursor + sectionLen > end)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            $"AzDocDBProxy_DualWrt: kind-1 section length {sectionLen} invalid");
                    }
                    int sectionEnd = cursor + sectionLen;
                    int idStart = cursor + 4;
                    int idScanLen = sectionEnd - idStart;
                    if (idScanLen < 1)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: kind-1 section missing identifier");
                    }
                    int nul = payload.Slice(idStart, idScanLen).IndexOf((byte)0);
                    if (nul < 0)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: kind-1 identifier not nul-terminated");
                    }
                    string identifier = Encoding.UTF8.GetString(payload.Slice(idStart, nul));
                    if (!IsAllowedKind1Identifier(identifier))
                    {
                        throw new FrameParseException(
                            FrameRejectReason.UnsupportedKind1Identifier,
                            MongoErrorCode.FailedToParse,
                            $"AzDocDBProxy_DualWrt: kind-1 identifier '{identifier}' not allowed (expected documents/updates/deletes)");
                    }
                    cursor = sectionEnd;
                    break;
                }

                default:
                    throw new FrameParseException(
                        FrameRejectReason.UnsupportedSectionKind,
                        MongoErrorCode.FailedToParse,
                        $"AzDocDBProxy_DualWrt: OP_MSG section kind {kind} not supported");
            }
        }

        if (bodyOffset < 0)
        {
            throw new FrameParseException(
                FrameRejectReason.MissingBodySection,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_MSG is missing a kind-0 body document");
        }

        return new OpMsgLayout(flags, bodyOffset, bodyLength);
    }

    private static bool IsAllowedKind1Identifier(string identifier) =>
        identifier is "documents" or "updates" or "deletes";

    /// <summary>
    /// Full-layout shallow parse of an OP_MSG payload. Returns the body document slice plus
    /// every Kind-1 payload section with per-document offsets, without deserializing any BSON.
    ///
    /// Unlike <see cref="Parse"/>, this method does NOT enforce the proxy-side Kind-1
    /// identifier allow-list — it accepts any non-empty identifier so that the raw-command
    /// mirror path can replay arbitrary write commands (including <c>bulkWrite</c> which uses
    /// <c>ops</c>/<c>nsInfo</c>, and any future write verbs that introduce new identifiers).
    /// All other framing invariants (flag bits, section kinds, BSON length sanity, single
    /// Kind-0 body) are still enforced.
    /// </summary>
    public static OpMsgSections ParseSections(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < 5)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_MSG payload smaller than flagBits + section header");
        }

        uint flags = BinaryPrimitives.ReadUInt32LittleEndian(payload[..4]);
        FrameValidator.ValidateFlagBits(flags);

        bool checksumPresent = (flags & (uint)OpMsgFlags.ChecksumPresent) != 0;
        int end = checksumPresent ? payload.Length - 4 : payload.Length;
        if (checksumPresent && end < 4)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_MSG declared checksumPresent but payload too short");
        }

        int cursor = 4;
        int bodyOffset = -1;
        int bodyLength = 0;
        List<OpMsgPayloadSection>? sections = null;

        while (cursor < end)
        {
            byte kind = payload[cursor];
            cursor++;

            switch (kind)
            {
                case SectionKindBody:
                {
                    if (bodyOffset >= 0)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.DuplicateBodySection,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: OP_MSG contains more than one kind-0 section");
                    }
                    if (cursor + 4 > end)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: truncated kind-0 section header");
                    }
                    int docLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
                    if (docLen < 5 || cursor + docLen > end)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            $"AzDocDBProxy_DualWrt: kind-0 BSON length {docLen} invalid (cursor={cursor}, end={end})");
                    }
                    bodyOffset = cursor;
                    bodyLength = docLen;
                    cursor += docLen;
                    break;
                }

                case SectionKindDocumentSequence:
                {
                    if (cursor + 4 > end)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: truncated kind-1 section header");
                    }
                    int sectionLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(cursor, 4));
                    if (sectionLen < 5 || cursor + sectionLen > end)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            $"AzDocDBProxy_DualWrt: kind-1 section length {sectionLen} invalid");
                    }
                    int sectionEnd = cursor + sectionLen;
                    int idStart = cursor + 4;
                    int idScanLen = sectionEnd - idStart;
                    if (idScanLen < 1)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: kind-1 section missing identifier");
                    }
                    int nul = payload.Slice(idStart, idScanLen).IndexOf((byte)0);
                    if (nul < 0)
                    {
                        throw new FrameParseException(
                            FrameRejectReason.Truncated,
                            MongoErrorCode.FailedToParse,
                            "AzDocDBProxy_DualWrt: kind-1 identifier not nul-terminated");
                    }
                    string identifier = Encoding.UTF8.GetString(payload.Slice(idStart, nul));
                    int docsStart = idStart + nul + 1;
                    int docsLen = sectionEnd - docsStart;
                    List<OpMsgDocumentSlice> docs = ScanDocumentSlices(payload[docsStart..sectionEnd], docsStart);

                    sections ??= new List<OpMsgPayloadSection>(capacity: 2);
                    sections.Add(new OpMsgPayloadSection(identifier, docsStart, docsLen, docs));
                    cursor = sectionEnd;
                    break;
                }

                default:
                    throw new FrameParseException(
                        FrameRejectReason.UnsupportedSectionKind,
                        MongoErrorCode.FailedToParse,
                        $"AzDocDBProxy_DualWrt: OP_MSG section kind {kind} not supported");
            }
        }

        if (bodyOffset < 0)
        {
            throw new FrameParseException(
                FrameRejectReason.MissingBodySection,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_MSG is missing a kind-0 body document");
        }

        return new OpMsgSections(
            flags,
            new OpMsgDocumentSlice(bodyOffset, bodyLength),
            (IReadOnlyList<OpMsgPayloadSection>?)sections ?? Array.Empty<OpMsgPayloadSection>(),
            checksumPresent);
    }

    private static List<OpMsgDocumentSlice> ScanDocumentSlices(ReadOnlySpan<byte> docsSpan, int spanStartOffset)
    {
        List<OpMsgDocumentSlice> result = new(capacity: 8);
        int cursor = 0;
        while (cursor < docsSpan.Length)
        {
            if (cursor + 4 > docsSpan.Length)
            {
                throw new FrameParseException(
                    FrameRejectReason.Truncated,
                    MongoErrorCode.FailedToParse,
                    "AzDocDBProxy_DualWrt: truncated kind-1 document length prefix");
            }
            int docLen = BinaryPrimitives.ReadInt32LittleEndian(docsSpan.Slice(cursor, 4));
            if (docLen < 5 || cursor + docLen > docsSpan.Length)
            {
                throw new FrameParseException(
                    FrameRejectReason.Truncated,
                    MongoErrorCode.FailedToParse,
                    $"AzDocDBProxy_DualWrt: malformed kind-1 document length {docLen}");
            }
            result.Add(new OpMsgDocumentSlice(spanStartOffset + cursor, docLen));
            cursor += docLen;
        }
        return result;
    }
}
