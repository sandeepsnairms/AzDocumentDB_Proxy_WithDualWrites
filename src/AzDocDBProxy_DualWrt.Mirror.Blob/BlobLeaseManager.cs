using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using Microsoft.Extensions.Logging;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Acquires and auto-renews a blob lease on a folder's <c>_lease</c> marker. Exactly one
/// process holds the lease at a time, which means exactly one process drains a given
/// replica folder.
/// </summary>
public sealed partial class BlobLeaseManager : IAsyncDisposable
{
    private readonly BlobLeaseClient _leaseClient;
    private readonly TimeSpan _duration;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _renewalCts = new();
    private readonly Task _renewalTask;
    private int _disposed;
    private int _leaseLost;

    public string LeaseId { get; }
    public string LeaseBlobName { get; }

    /// <summary>True once the renewal loop has observed a non-recoverable failure.</summary>
    public bool LeaseLost => Volatile.Read(ref _leaseLost) != 0;

    private BlobLeaseManager(BlobLeaseClient leaseClient, string leaseId, string leaseBlobName,
        TimeSpan duration, ILogger logger)
    {
        _leaseClient = leaseClient;
        LeaseId = leaseId;
        LeaseBlobName = leaseBlobName;
        _duration = duration;
        _logger = logger;
        _renewalTask = Task.Run(() => RenewLoopAsync(_renewalCts.Token));
    }

    public static async Task<BlobLeaseManager?> TryAcquireAsync(
        BlobContainerClient container, string folder, TimeSpan duration, ILogger logger, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(container);
        ArgumentException.ThrowIfNullOrEmpty(folder);
        ArgumentNullException.ThrowIfNull(logger);

        string leaseBlobName = BlobLogPaths.LeaseBlobUnder(folder);
        BlobClient blob = container.GetBlobClient(leaseBlobName);
        try
        {
            using MemoryStream empty = new(Array.Empty<byte>(), writable: false);
            await blob.UploadAsync(empty, overwrite: false, ct).ConfigureAwait(false);
        }
        catch (RequestFailedException ex) when (
            ex.Status == 409 || ex.ErrorCode == "BlobAlreadyExists" ||
            ex.Status == 412 || ex.ErrorCode == "LeaseIdMissing")
        {
            // Marker already exists (possibly leased by another drainer). Fall through and let
            // AcquireAsync decide; if another holder has the lease it returns 409 → null.
        }

        BlobLeaseClient leaseClient = blob.GetBlobLeaseClient();
        try
        {
            BlobLease lease = await leaseClient.AcquireAsync(duration, cancellationToken: ct).ConfigureAwait(false);
            return new BlobLeaseManager(leaseClient, lease.LeaseId, leaseBlobName, duration, logger);
        }
        catch (RequestFailedException ex) when (ex.Status == 409 || ex.ErrorCode == "LeaseAlreadyPresent")
        {
            return null;
        }
    }

    private async Task RenewLoopAsync(CancellationToken ct)
    {
        TimeSpan every = TimeSpan.FromSeconds(Math.Max(1, _duration.TotalSeconds / 3));
        try
        {
            while (!ct.IsCancellationRequested)
            {
                await Task.Delay(every, ct).ConfigureAwait(false);
                try
                {
                    await _leaseClient.RenewAsync(cancellationToken: ct).ConfigureAwait(false);
                }
                catch (RequestFailedException ex)
                {
                    Interlocked.Exchange(ref _leaseLost, 1);
                    LogRenewFailed(_logger, ex, LeaseBlobName);
                    return;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        try
        {
            _renewalCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // CTS already disposed.
        }
        try
        {
            await _renewalTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Expected.
        }
        try
        {
            await _leaseClient.ReleaseAsync().ConfigureAwait(false);
        }
        catch (RequestFailedException)
        {
            // Lease expired or stolen.
        }
        _renewalCts.Dispose();
    }

    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Warning,
        Message = "Lease renewal failed on {LeaseBlobName}; LeaseLost=true. Drainers should observe and stop.")]
    private static partial void LogRenewFailed(ILogger logger, Exception exception, string leaseBlobName);
}
