using AzDocDBProxy_DualWrt.Core.Mirror;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Runtime on/off gate in front of a real <see cref="IMirrorSink"/>. Reads
/// <see cref="BlobMirrorOptions.Enabled"/> from an <see cref="IOptionsMonitor{T}"/> on every
/// enqueue, so the mirror can be turned on in place — via the mounted runtime ConfigMap that
/// drives the migration Step 3 flip — without restarting the proxy.
///
/// When the gate is <b>closed</b> (<c>Enabled=false</c>) envelopes are dropped and reported as
/// <see cref="MirrorEnqueueOutcome.Accepted"/> so the proxy hot path keeps delivering the
/// primary reply to the client unaffected — no data envelopes reach blob storage. When
/// <b>open</b>, envelopes pass straight through to <paramref name="inner"/>.
///
/// The inner sink's <see cref="IHostedService"/> lifecycle is still driven at host start/stop
/// (it stays idle while the gate is closed), so opening the gate needs no cold start.
/// </summary>
public sealed partial class GatedMirrorSink : IMirrorSink, IHostedService, IAsyncDisposable
{
    private readonly IMirrorSink _inner;
    private readonly IOptionsMonitor<BlobMirrorOptions> _options;
    private readonly ILogger<GatedMirrorSink> _logger;
    private long _dropped;
    private int _lastEnabled = -1;

    public GatedMirrorSink(
        IMirrorSink inner,
        IOptionsMonitor<BlobMirrorOptions> options,
        ILogger<GatedMirrorSink> logger)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>Envelopes dropped while the gate was closed (Enabled=false).</summary>
    public long DroppedWhileGated => Interlocked.Read(ref _dropped);

    public ValueTask<MirrorEnqueueOutcome> EnqueueAsync(MirrorEnvelope envelope, CancellationToken cancellationToken)
    {
        bool enabled = _options.CurrentValue.Enabled;

        // Log the first time we observe each state so a flip is visible in the proxy logs.
        int enabledFlag = enabled ? 1 : 0;
        if (Interlocked.Exchange(ref _lastEnabled, enabledFlag) != enabledFlag)
        {
            if (enabled)
            {
                LogGateOpen();
            }
            else
            {
                LogGateClosed();
            }
        }

        if (!enabled)
        {
            Interlocked.Increment(ref _dropped);
            // Report Accepted: a closed gate is a deliberate "no dual writes" state, not an
            // overflow — the client reply must not be suppressed.
            return ValueTask.FromResult(MirrorEnqueueOutcome.Accepted);
        }

        return _inner.EnqueueAsync(envelope, cancellationToken);
    }

    public Task StartAsync(CancellationToken cancellationToken) =>
        _inner is IHostedService hs ? hs.StartAsync(cancellationToken) : Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) =>
        _inner is IHostedService hs ? hs.StopAsync(cancellationToken) : Task.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        if (_inner is IAsyncDisposable ad)
        {
            await ad.DisposeAsync().ConfigureAwait(false);
        }
        else if (_inner is IDisposable d)
        {
            d.Dispose();
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Mirror gate OPEN: dual writes are now flowing to the secondary.")]
    private partial void LogGateOpen();

    [LoggerMessage(Level = LogLevel.Information, Message = "Mirror gate CLOSED: envelopes are dropped (no dual writes).")]
    private partial void LogGateClosed();
}
