using AzDocDBProxy_DualWrt.Core.Wire;

namespace AzDocDBProxy_DualWrt.Backend;

/// <summary>
/// First-boot capabilities provider. Returns <see cref="BackendCapabilities.Default"/>
/// until the (future) health-probe service replaces it. Wired as a singleton in DI;
/// the probe service updates <see cref="Snapshot"/> via <see cref="Update"/>.
/// </summary>
public sealed class StaticBackendCapabilitiesProvider : IBackendCapabilitiesProvider
{
    private BackendCapabilities _snapshot = BackendCapabilities.Default;

    public BackendCapabilities Current => Volatile.Read(ref _snapshot);

    public void Update(BackendCapabilities snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        Volatile.Write(ref _snapshot, snapshot);
    }
}
