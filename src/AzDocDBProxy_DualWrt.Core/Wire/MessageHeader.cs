using System.Buffers.Binary;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// The 16-byte MongoDB wire-protocol message header that prefixes every frame.
/// Layout: int32 messageLength, int32 requestId, int32 responseTo, int32 opCode.
/// All fields are little-endian.
/// </summary>
public readonly record struct MessageHeader(int MessageLength, int RequestId, int ResponseTo, OpCode OpCode)
{
    public const int Size = 16;

    public static MessageHeader Parse(ReadOnlySpan<byte> source)
    {
        if (source.Length < Size)
        {
            throw new FrameParseException(
                FrameRejectReason.Truncated,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: header needs {Size} bytes, got {source.Length}");
        }

        return new MessageHeader(
            MessageLength: BinaryPrimitives.ReadInt32LittleEndian(source[..4]),
            RequestId:     BinaryPrimitives.ReadInt32LittleEndian(source.Slice(4, 4)),
            ResponseTo:    BinaryPrimitives.ReadInt32LittleEndian(source.Slice(8, 4)),
            OpCode:        (OpCode)BinaryPrimitives.ReadInt32LittleEndian(source.Slice(12, 4)));
    }

    public void WriteTo(Span<byte> destination)
    {
        if (destination.Length < Size)
        {
            throw new ArgumentException($"Destination must be at least {Size} bytes.", nameof(destination));
        }

        BinaryPrimitives.WriteInt32LittleEndian(destination[..4], MessageLength);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(4, 4), RequestId);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(8, 4), ResponseTo);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(12, 4), (int)OpCode);
    }
}
