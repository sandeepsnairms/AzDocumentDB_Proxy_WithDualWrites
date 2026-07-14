using System.Globalization;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Folder layout and blob-name conventions for the blob mirror log. Centralized so a
/// reader and a writer can't drift on names.
///
/// Layout (within the container):
/// <code>
///   R{replicaId}/
///     _lease                         (anchor blob holding the folder lease)
///     L{lane:D2}/
///       _checkpoint                  (last applied blob name, advanced by the reader)
///       {epochMs:D13}-{seq:D10}.bin  (one batch of N MirrorEnvelopes)
/// </code>
///
/// All numeric components are zero-padded fixed width so lexical ordering = numeric ordering.
/// The marker names start with <c>_</c> which sorts before any digit in ASCII, so a naive
/// prefix listing filtered by <c>EndsWith</c> can skip them.
/// </summary>
public static class BlobLogPaths
{
    public const string LeaseMarker = "_lease";
    public const string CheckpointMarker = "_checkpoint";
    public const string HeartbeatMarker = "_heartbeat";

    public static string ReplicaFolder(string replicaId)
    {
        ArgumentException.ThrowIfNullOrEmpty(replicaId);
        return $"R{replicaId}";
    }

    public static string LaneFolder(string replicaId, int lane)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(lane);
        return $"R{replicaId}/L{lane.ToString("D2", CultureInfo.InvariantCulture)}";
    }

    public static string LaneFolderUnderReplica(string replicaFolder, int lane)
    {
        ArgumentException.ThrowIfNullOrEmpty(replicaFolder);
        ArgumentOutOfRangeException.ThrowIfNegative(lane);
        return $"{replicaFolder}/L{lane.ToString("D2", CultureInfo.InvariantCulture)}";
    }

    public static string BlobName(long epochMs, long seq)
        => string.Create(CultureInfo.InvariantCulture, $"{epochMs:D13}-{seq:D10}.bin");

    public static string LeaseBlobUnder(string folder) => $"{folder}/{LeaseMarker}";

    public static string CheckpointBlobUnder(string laneFolder) => $"{laneFolder}/{CheckpointMarker}";

    public static string HeartbeatBlobUnder(string replicaFolder) => $"{replicaFolder}/{HeartbeatMarker}";

    /// <summary>
    /// Extracts the parent replica folder from a lane path (e.g. <c>R0/L05</c> → <c>R0</c>).
    /// Returns the original string unchanged when it contains no slash.
    /// </summary>
    public static string ReplicaFolderFromLane(string laneFolder)
    {
        ArgumentException.ThrowIfNullOrEmpty(laneFolder);
        int slash = laneFolder.IndexOf('/', StringComparison.Ordinal);
        return slash > 0 ? laneFolder[..slash] : laneFolder;
    }

    /// <summary>Returns true for the per-folder marker blobs that readers must skip.</summary>
    public static bool IsMarker(string blobName)
    {
        ArgumentNullException.ThrowIfNull(blobName);
        return blobName.EndsWith("/" + LeaseMarker, StringComparison.Ordinal)
            || blobName.EndsWith("/" + CheckpointMarker, StringComparison.Ordinal)
            || blobName.EndsWith("/" + HeartbeatMarker, StringComparison.Ordinal);
    }
}
