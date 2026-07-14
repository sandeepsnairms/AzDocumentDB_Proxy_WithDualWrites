using System.Buffers.Binary;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// PLAN.md Phase 4 helper. Rewrites the kind-0 body of an OP_MSG frame in place,
/// preserving flag bits, all kind-1 doc-seq sections, and the optional checksum.
/// The header's <c>messageLength</c> is recomputed; <c>requestId</c>, <c>responseTo</c>
/// and <c>opCode</c> are passed through.
///
/// Used to strip / rewrite <c>writeConcern.w</c> before forwarding a write to the
/// primary when the client opted in to synchronous mirror durability via
/// <c>writeConcern:{w:"secondary"}</c>.
/// </summary>
public static class OpMsgBodyRewriter
{
    /// <summary>
    /// Returns a new frame whose kind-0 body is replaced by the mutator's result.
    /// </summary>
    /// <param name="frame">The full incoming OP_MSG frame including the 16-byte header.</param>
    /// <param name="mutate">Callback that may mutate the deserialized body in place.</param>
    public static byte[] Rewrite(ReadOnlySpan<byte> frame, Action<BsonDocument> mutate)
    {
        ArgumentNullException.ThrowIfNull(mutate);
        if (frame.Length < MessageHeader.Size)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: frame smaller than header for body rewrite");
        }

        MessageHeader header = MessageHeader.Parse(frame);
        ReadOnlySpan<byte> payload = frame[MessageHeader.Size..];
        OpMsgLayout layout = OpMsgParser.Parse(payload);

        if (layout.BodyDocumentOffset < 0 || layout.BodyDocumentLength <= 0)
        {
            throw new FrameParseException(
                FrameRejectReason.MalformedBson,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: OP_MSG missing kind-0 body section");
        }

        // Deserialize, mutate, reserialize the body.
        ReadOnlySpan<byte> bodyBytes = payload.Slice(layout.BodyDocumentOffset, layout.BodyDocumentLength);
        BsonDocument body;
        using (MemoryStream ms = new(bodyBytes.ToArray(), writable: false))
        using (BsonBinaryReader reader = new(ms))
        {
            body = BsonSerializer.Deserialize<BsonDocument>(reader);
        }
        mutate(body);

        byte[] newBodyBytes;
        using (MemoryStream outMs = new())
        {
            using (BsonBinaryWriter writer = new(outMs))
            {
                BsonSerializer.Serialize(writer, body);
            }
            newBodyBytes = outMs.ToArray();
        }

        // Splice: header + flags(4) + kind-byte-up-through-old-body-end region rewritten,
        // then everything after the old body verbatim.
        // The kind-0 section is [kindByte=0x00][int32 length][bson...]; OpMsgLayout's
        // BodyDocumentOffset points at the int32 length (the first byte of the BSON doc),
        // so the kind byte sits at BodyDocumentOffset - 1.
        int kindByteOffsetInPayload = layout.BodyDocumentOffset - 1;
        int bodyEndOffsetInPayload = layout.BodyDocumentOffset + layout.BodyDocumentLength;

        // Output payload:
        //   payload[0 .. kindByteOffsetInPayload + 1)     // flags + kind byte
        //   newBodyBytes                                  // replacement BSON
        //   payload[bodyEndOffsetInPayload ..]            // trailing kind-1 sections + optional checksum
        int prefixLen = kindByteOffsetInPayload + 1;
        int suffixLen = payload.Length - bodyEndOffsetInPayload;
        int newPayloadLen = prefixLen + newBodyBytes.Length + suffixLen;
        int newFrameLen = MessageHeader.Size + newPayloadLen;

        byte[] outFrame = new byte[newFrameLen];
        Span<byte> outSpan = outFrame;

        new MessageHeader(newFrameLen, header.RequestId, header.ResponseTo, header.OpCode).WriteTo(outSpan);

        payload[..prefixLen].CopyTo(outSpan[MessageHeader.Size..]);
        newBodyBytes.CopyTo(outSpan[(MessageHeader.Size + prefixLen)..]);
        if (suffixLen > 0)
        {
            payload[bodyEndOffsetInPayload..].CopyTo(outSpan[(MessageHeader.Size + prefixLen + newBodyBytes.Length)..]);
        }

        // Re-validate the new frame's body length declaration just in case the BSON
        // serializer produced something inconsistent (should never happen but cheap).
        int writtenBodyLen = BinaryPrimitives.ReadInt32LittleEndian(
            outSpan.Slice(MessageHeader.Size + prefixLen, 4));
        if (writtenBodyLen != newBodyBytes.Length)
        {
            throw new InvalidOperationException(
                $"AzDocDBProxy_DualWrt: rewritten body length mismatch (declared={writtenBodyLen}, actual={newBodyBytes.Length})");
        }

        return outFrame;
    }
}
