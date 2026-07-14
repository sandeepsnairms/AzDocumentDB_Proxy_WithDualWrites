using System.Buffers.Binary;
using AzDocDBProxy_DualWrt.Core.Mirror;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// On-the-wire format for a batch of <see cref="MirrorEnvelope"/> inside a single blob.
///
/// Layout: <c>u32 count</c> followed by N concatenated <see cref="SpillFrame"/> records.
/// The frame format is shared with the file/blob spill journals, so a future tool can
/// merge or replay blob-log content against the same decoder path. Each frame carries
/// its own CRC-32; the container layer adds nothing on top.
/// </summary>
public static class BlobLogBatchCodec
{
    private const int CountPrefixSize = 4;
    public const int MaxBatchEnvelopes = 1_000_000;

    public static byte[] Encode(IReadOnlyList<MirrorEnvelope> envelopes)
    {
        ArgumentNullException.ThrowIfNull(envelopes);
        if (envelopes.Count == 0)
        {
            throw new ArgumentException("Batch must contain at least one envelope.", nameof(envelopes));
        }
        if (envelopes.Count > MaxBatchEnvelopes)
        {
            throw new ArgumentException(
                $"Batch size {envelopes.Count} exceeds cap {MaxBatchEnvelopes}.", nameof(envelopes));
        }

        int total = CountPrefixSize;
        for (int i = 0; i < envelopes.Count; i++)
        {
            total += SpillFrame.ComputeSize(envelopes[i]);
        }

        byte[] buffer = new byte[total];
        BinaryPrimitives.WriteInt32LittleEndian(buffer, envelopes.Count);
        int offset = CountPrefixSize;
        for (int i = 0; i < envelopes.Count; i++)
        {
            offset += SpillFrame.Write(envelopes[i], buffer.AsSpan(offset));
        }
        return buffer;
    }

    public static MirrorEnvelope[] Decode(ReadOnlySpan<byte> data)
    {
        if (data.Length < CountPrefixSize)
        {
            throw new InvalidDataException(
                $"Blob log batch truncated: {data.Length} bytes < {CountPrefixSize} byte count prefix.");
        }
        int count = BinaryPrimitives.ReadInt32LittleEndian(data);
        if (count <= 0 || count > MaxBatchEnvelopes)
        {
            throw new InvalidDataException($"Blob log batch count out of range: {count}.");
        }

        MirrorEnvelope[] result = new MirrorEnvelope[count];
        int offset = CountPrefixSize;
        for (int i = 0; i < count; i++)
        {
            result[i] = SpillFrame.Read(data[offset..], out int consumed);
            offset += consumed;
        }
        if (offset != data.Length)
        {
            throw new InvalidDataException(
                $"Blob log batch trailing bytes: parsed {count} frames consuming {offset} bytes, blob has {data.Length}.");
        }
        return result;
    }
}
