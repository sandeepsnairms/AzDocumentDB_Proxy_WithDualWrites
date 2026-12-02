namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Header-level frame validation (no body inspection). Applies the Fixes.md §3.6
/// framer-level matrix that runs as soon as the 16-byte header has been buffered.
/// </summary>
public static class FrameValidator
{
    public static void ValidateHeader(in MessageHeader header, int maxMessageBytes, bool allowCompression)
        => ValidateHeader(header, maxMessageBytes, allowCompression, allowOpReply: false);

    public static void ValidateHeader(in MessageHeader header, int maxMessageBytes, bool allowCompression, bool allowOpReply)
    {
        if (header.MessageLength < MessageHeader.Size)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: frame size {header.MessageLength} smaller than header ({MessageHeader.Size})");
        }

        if (header.MessageLength > maxMessageBytes)
        {
            throw new FrameParseException(
                FrameRejectReason.OversizeMessage,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: frame size {header.MessageLength} exceeds wire.max_message_bytes={maxMessageBytes}");
        }

        switch (header.OpCode)
        {
            case OpCode.Msg:
                return;

            case OpCode.Query:
                // The session loop accepts command namespaces only; collection queries
                // and streaming modes are not supported.
                return;

            case OpCode.Reply when allowOpReply:
                // Allowed only when reading from a trusted backend in reply to an OP_QUERY
                // we forwarded. Clients are still forbidden from sending OP_REPLY upstream.
                return;

            case OpCode.Compressed when allowCompression:
                return;

            case OpCode.Compressed:
                throw new FrameParseException(
                    FrameRejectReason.CompressedNotAllowed,
                    MongoErrorCode.FailedToParse,
                    "AzDocDBProxy_DualWrt: OP_COMPRESSED not supported (wire.allow_compression=false)");

            case OpCode.GetMore:
            case OpCode.KillCursors:
            case OpCode.Update:
            case OpCode.Insert:
            case OpCode.Delete:
            case OpCode.Reply:
                throw new FrameParseException(
                    FrameRejectReason.LegacyOpCode,
                    MongoErrorCode.FailedToParse,
                    $"AzDocDBProxy_DualWrt: legacy opcode {(int)header.OpCode} not supported (use OP_MSG or acknowledged OP_QUERY commands)");

            default:
                throw new FrameParseException(
                    FrameRejectReason.InvalidOpCode,
                    MongoErrorCode.FailedToParse,
                    $"AzDocDBProxy_DualWrt: unknown opcode {(int)header.OpCode}");
        }
    }

    public static void ValidateFlagBits(uint flagBits)
    {
        uint disallowed = flagBits & ~(uint)OpMsgFlags.AllowedMask;
        if (disallowed != 0)
        {
            throw new FrameParseException(
                FrameRejectReason.UnsupportedFlagBits,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: unsupported OP_MSG flag bits 0x{disallowed:X8}");
        }
    }
}
