using System.Runtime.CompilerServices;
using Azure;
using Azure.Core;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using Microsoft.Extensions.Logging;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Thin wrapper over <see cref="BlobContainerClient"/> providing the operations the blob-log
/// transport needs: block-blob upload, lex-ordered listing past a marker, ranged download,
/// delete, and atomic checkpoint read/write.
/// </summary>
public sealed partial class BlobLogClient
{
    private readonly BlobContainerClient _container;
    private readonly ILogger<BlobLogClient> _logger;

    public BlobLogClient(BlobContainerClient container, ILogger<BlobLogClient> logger)
    {
        ArgumentNullException.ThrowIfNull(container);
        ArgumentNullException.ThrowIfNull(logger);
        _container = container;
        _logger = logger;
    }

    public BlobContainerClient Container => _container;

    /// <summary>
    /// Builds a <see cref="BlobLogClient"/> from <see cref="BlobMirrorOptions"/>. Picks
    /// <see cref="ManagedIdentityCredential"/> when <c>AZURE_CLIENT_ID</c> is set, else
    /// <see cref="DefaultAzureCredential"/>. Falls back to <see cref="BlobMirrorOptions.ConnectionString"/>
    /// only when <see cref="BlobMirrorOptions.AccountUri"/> is unset — intended for Azurite / dev.
    /// </summary>
    public static BlobLogClient Create(BlobMirrorOptions options, ILogger<BlobLogClient> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentException.ThrowIfNullOrEmpty(options.ContainerName);

        BlobContainerClient container;
        if (!string.IsNullOrWhiteSpace(options.AccountUri))
        {
            Uri accountUri = new(options.AccountUri);
            Uri serviceUri = new(accountUri, options.ContainerName);
            string? clientId = Environment.GetEnvironmentVariable("AZURE_CLIENT_ID");
            TokenCredential credential = !string.IsNullOrWhiteSpace(clientId)
                ? new ManagedIdentityCredential(clientId)
                : new DefaultAzureCredential();
            container = new BlobContainerClient(serviceUri, credential);
        }
        else if (!string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            LogConnectionStringWarning(logger);
            container = new BlobContainerClient(options.ConnectionString, options.ContainerName);
        }
        else
        {
            throw new InvalidOperationException(
                "BlobMirrorOptions must set either AccountUri (production, managed identity) or ConnectionString (dev/Azurite).");
        }
        return new BlobLogClient(container, logger);
    }

    public async Task EnsureContainerAsync(CancellationToken ct)
    {
        await _container.CreateIfNotExistsAsync(cancellationToken: ct).ConfigureAwait(false);
    }

    /// <summary>Drops every blob in the container. Use only for tests / wipes.</summary>
    public async Task WipeAsync(CancellationToken ct)
    {
        try
        {
            await foreach (BlobItem b in _container.GetBlobsAsync(cancellationToken: ct).ConfigureAwait(false))
            {
                await _container.DeleteBlobIfExistsAsync(b.Name, cancellationToken: ct).ConfigureAwait(false);
            }
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            // Container doesn't exist; nothing to wipe.
        }
    }

    public async Task UploadBatchAsync(string laneFolder, string fileName, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(laneFolder);
        ArgumentException.ThrowIfNullOrEmpty(fileName);
        string fullName = $"{laneFolder}/{fileName}";
        BlockBlobClient blob = _container.GetBlockBlobClient(fullName);
        using MemoryStream ms = new(payload.ToArray(), writable: false);
        await blob.UploadAsync(ms, cancellationToken: ct).ConfigureAwait(false);
    }

    public async IAsyncEnumerable<string> ListBlobsAsync(
        string prefix, string? afterName, [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(prefix);
        await foreach (BlobItem b in _container.GetBlobsAsync(prefix: prefix, cancellationToken: ct).ConfigureAwait(false))
        {
            if (BlobLogPaths.IsMarker(b.Name))
            {
                continue;
            }
            if (afterName is not null && string.CompareOrdinal(b.Name, afterName) <= 0)
            {
                continue;
            }
            yield return b.Name;
        }
    }

    public async Task<byte[]> DownloadAsync(string fullName, CancellationToken ct)
    {
        BlobDownloadResult r = await _container
            .GetBlockBlobClient(fullName)
            .DownloadContentAsync(ct).ConfigureAwait(false);
        return r.Content.ToArray();
    }

    public async Task DeleteAsync(string fullName, CancellationToken ct)
    {
        await _container.DeleteBlobIfExistsAsync(fullName, cancellationToken: ct).ConfigureAwait(false);
    }

    public async Task<long> CountBlobsAsync(string prefix, CancellationToken ct)
    {
        long count = 0;
        await foreach (BlobItem _ in _container.GetBlobsAsync(prefix: prefix, cancellationToken: ct).ConfigureAwait(false))
        {
            count++;
        }
        return count;
    }

    public async Task WriteCheckpointAsync(string laneFolder, string lastAppliedBlobName, CancellationToken ct)
    {
        string blobName = BlobLogPaths.CheckpointBlobUnder(laneFolder);
        byte[] payload = System.Text.Encoding.UTF8.GetBytes(lastAppliedBlobName);
        using MemoryStream ms = new(payload, writable: false);
        await _container.GetBlobClient(blobName).UploadAsync(ms, overwrite: true, ct).ConfigureAwait(false);
    }

    public async Task<string?> ReadCheckpointAsync(string laneFolder, CancellationToken ct)
    {
        string blobName = BlobLogPaths.CheckpointBlobUnder(laneFolder);
        try
        {
            BlobDownloadResult r = await _container.GetBlobClient(blobName).DownloadContentAsync(ct).ConfigureAwait(false);
            return r.Content.ToString();
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            return null;
        }
    }

    public async Task<IReadOnlyList<string>> ListReplicaFoldersAsync(CancellationToken ct)
    {
        HashSet<string> folders = new(StringComparer.Ordinal);
        await foreach (BlobItem b in _container.GetBlobsAsync(prefix: "R", cancellationToken: ct).ConfigureAwait(false))
        {
            int slash = b.Name.IndexOf('/', StringComparison.Ordinal);
            if (slash > 0)
            {
                folders.Add(b.Name[..slash]);
            }
        }
        return [.. folders.OrderBy(f => f, StringComparer.Ordinal)];
    }

    /// <summary>
    /// Enumerates every <c>R{Rid}/L{lane:D2}</c> folder that has at least one blob under it.
    /// This is the leasing unit for the drainer (lane-scoped lease design): a worker leases
    /// a single lane folder rather than the whole replica folder, so worker replicas can
    /// scale independently of proxy replicas.
    /// </summary>
    public async Task<IReadOnlyList<string>> ListLaneFoldersAsync(CancellationToken ct)
    {
        HashSet<string> lanes = new(StringComparer.Ordinal);
        await foreach (BlobItem b in _container.GetBlobsAsync(prefix: "R", cancellationToken: ct).ConfigureAwait(false))
        {
            string name = b.Name;
            int slash1 = name.IndexOf('/', StringComparison.Ordinal);
            if (slash1 <= 0)
            {
                continue;
            }
            int slash2 = name.IndexOf('/', slash1 + 1);
            if (slash2 <= 0)
            {
                continue;
            }
            // The second segment must start with 'L' to be a lane folder. The proxy sink
            // never writes anything else under a replica folder that could be confused
            // with a lane (heartbeat and folder-scoped lease markers live at depth 1).
            if (name[slash1 + 1] != 'L')
            {
                continue;
            }
            lanes.Add(name[..slash2]);
        }
        return [.. lanes.OrderBy(f => f, StringComparer.Ordinal)];
    }

    /// <summary>
    /// Overwrites the per-replica <c>_heartbeat</c> marker blob with the current epoch millis.
    /// The proxy sink calls this on a timer so drainers can gate lease acquisition on the age
    /// of the blob's server-side <c>LastModified</c> (see <see cref="GetHeartbeatAgeAsync"/>).
    /// </summary>
    public async Task WriteHeartbeatAsync(string replicaFolder, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(replicaFolder);
        string blobName = BlobLogPaths.HeartbeatBlobUnder(replicaFolder);
        byte[] payload = System.Text.Encoding.UTF8.GetBytes(
            DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture));
        using MemoryStream ms = new(payload, writable: false);
        await _container.GetBlobClient(blobName).UploadAsync(ms, overwrite: true, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the age of the per-replica <c>_heartbeat</c> marker based on the server-side
    /// <c>LastModified</c> (never the client clock, so no cross-pod skew). <c>null</c> means the
    /// heartbeat blob does not exist — treat as "no live writer" for freshness checks.
    /// </summary>
    public async Task<TimeSpan?> GetHeartbeatAgeAsync(string replicaFolder, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(replicaFolder);
        string blobName = BlobLogPaths.HeartbeatBlobUnder(replicaFolder);
        try
        {
            Response<BlobProperties> props = await _container
                .GetBlobClient(blobName)
                .GetPropertiesAsync(cancellationToken: ct)
                .ConfigureAwait(false);
            return DateTimeOffset.UtcNow - props.Value.LastModified;
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            return null;
        }
    }

    /// <summary>
    /// Deletes every blob under a replica folder prefix (lanes, checkpoints, lease, heartbeat).
    /// Used by the drainer janitor to tombstone folders whose heartbeat has aged past the
    /// configured tombstone window.
    /// </summary>
    public async Task<int> DeleteFolderAsync(string replicaFolder, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(replicaFolder);
        string prefix = replicaFolder + "/";
        int deleted = 0;
        await foreach (BlobItem b in _container.GetBlobsAsync(prefix: prefix, cancellationToken: ct).ConfigureAwait(false))
        {
            try
            {
                if (await _container.DeleteBlobIfExistsAsync(b.Name, cancellationToken: ct).ConfigureAwait(false))
                {
                    deleted++;
                }
            }
            catch (RequestFailedException)
            {
                // Best-effort housekeeping. Individual failures fall through to the next scan.
            }
        }
        return deleted;
    }

    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Warning,
        Message = "BlobLogClient is using ConnectionString auth. Dev/Azurite only — never set ConnectionString in production.")]
    private static partial void LogConnectionStringWarning(ILogger logger);
}
