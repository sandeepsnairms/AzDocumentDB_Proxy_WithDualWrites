using System.Buffers.Binary;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>Validates non-streaming legacy reads before byte-for-byte forwarding.</summary>
public static class LegacyReadValidator
{
    public static void Validate(ReadOnlySpan<byte> frame)
    {
        if (frame.Length < MessageHeader.Size)
        {
            throw Invalid("legacy read frame is truncated");
        }
        MessageHeader header = MessageHeader.Parse(frame);
        if (header.MessageLength != frame.Length)
        {
            throw Invalid("legacy read frame length does not match its header");
        }
        ReadOnlySpan<byte> payload = frame[MessageHeader.Size..];
        switch (header.OpCode)
        {
            case OpCode.Query:
                OpQueryLayout query = OpQueryParser.Parse(payload);
                ValidateNamespace(query.FullCollectionName);
                const int allowedFlags = 2 | 4 | 8 | 16 | 32 | 128;
                if ((query.Flags & ~allowedFlags) != 0 || query.NumberToSkip < 0)
                {
                    throw Invalid("OP_QUERY exhaust, unknown flags and negative skip are unsupported");
                }
                _ = LegacyCommandCodec.ReadBson(payload.Slice(query.QueryDocOffset, query.QueryDocLength));
                int end = query.QueryDocOffset + query.QueryDocLength;
                if (end < payload.Length)
                {
                    _ = LegacyCommandCodec.ReadBson(payload[end..]);
                }
                return;

            case OpCode.GetMore:
                if (payload.Length < 4 + 1 + 4 + 8 ||
                    BinaryPrimitives.ReadInt32LittleEndian(payload) != 0)
                {
                    throw Invalid("OP_GET_MORE is truncated or its reserved field is nonzero");
                }
                int nul = payload[4..].IndexOf((byte)0);
                if (nul < 0 || payload.Length != 4 + nul + 1 + 4 + 8)
                {
                    throw Invalid("OP_GET_MORE namespace or payload length is invalid");
                }
                ValidateNamespace(System.Text.Encoding.UTF8.GetString(payload.Slice(4, nul)));
                if (BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(5 + nul, 4)) < 0)
                {
                    throw Invalid("OP_GET_MORE return count must be nonnegative");
                }
                return;

            case OpCode.KillCursors:
                if (payload.Length < 8 || BinaryPrimitives.ReadInt32LittleEndian(payload) != 0)
                {
                    throw Invalid("OP_KILL_CURSORS is truncated or its reserved field is nonzero");
                }
                int count = BinaryPrimitives.ReadInt32LittleEndian(payload[4..]);
                if (count is < 1 or > 30_000 || payload.Length != 8L + count * 8L)
                {
                    throw Invalid("OP_KILL_CURSORS cursor count or payload length is invalid");
                }
                return;

            default:
                throw Invalid($"unexpected legacy read opcode {header.OpCode}");
        }
    }

    private static void ValidateNamespace(string value)
    {
        int dot = value.IndexOf('.');
        if (dot <= 0 || dot == value.Length - 1 ||
            value[(dot + 1)..].Equals("$cmd", StringComparison.Ordinal))
        {
            throw Invalid("legacy read requires a collection namespace (<database>.<collection>)");
        }
    }

    private static FrameParseException Invalid(string message)
        => new(FrameRejectReason.MalformedBson, MongoErrorCode.FailedToParse, $"AzDocDBProxy_DualWrt: {message}");
}
