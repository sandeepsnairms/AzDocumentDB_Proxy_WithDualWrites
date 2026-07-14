using Microsoft.Extensions.Hosting;

namespace AzDocDBProxy_DualWrt.Mirror;

/// <summary>
/// Bridges the <see cref="IMirrorSink"/> singleton's <see cref="IHostedService"/> surface
/// (when present, e.g. <c>BlobMirrorSink</c>) into the host's start/stop chain. When the
/// resolved sink doesn't implement <see cref="IHostedService"/> (e.g. <c>NoopMirrorSink</c>),
/// the bridge degrades to a tiny no-op so the same DI graph works in both configured and
/// unconfigured modes.
/// </summary>
internal sealed class MirrorSinkLifecycleBridge : IHostedService
{
    private readonly IHostedService? _inner;

    public MirrorSinkLifecycleBridge(IHostedService? inner)
    {
        _inner = inner;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        return _inner is null
            ? Task.CompletedTask
            : _inner.StartAsync(cancellationToken);
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return _inner is null
            ? Task.CompletedTask
            : _inner.StopAsync(cancellationToken);
    }
}
