using AzDocDBProxy_DualWrt.Core.Config;

namespace AzDocDBProxy_DualWrt.Core.Backend;

/// <summary>
/// Resolved dial coordinates for a <see cref="BackendEndpoint"/>.
/// </summary>
/// <param name="DialHost">Host to open the TCP socket against. With SRV, this is the SRV target.</param>
/// <param name="DialPort">Port to dial. With SRV, this comes from the SRV record.</param>
/// <param name="SniHost">
/// Hostname to send in the TLS SNI extension AND validate the server cert against.
/// With SRV enabled, this is typically the original user-facing FQDN (covered by the
/// cluster's wildcard cert) rather than the SRV target — this matches what
/// <c>mongodb+srv://</c> drivers do. Null/empty means "use DialHost".
/// </param>
public readonly record struct ResolvedBackendEndpoint(string DialHost, int DialPort, string? SniHost);

/// <summary>
/// Resolves a configured <see cref="BackendEndpoint"/> to concrete dial coordinates,
/// transparently handling SRV lookups for <c>mongodb+srv://</c>-style backends like
/// Azure DocumentDB. Implementations are expected to cache results respecting
/// the DNS TTL and to support explicit invalidation when a dial fails.
/// </summary>
public interface IBackendEndpointResolver
{
    /// <summary>
    /// Returns a (possibly cached) resolution of <paramref name="endpoint"/>. Throws
    /// when the backend cannot be resolved (e.g., SRV record not found, hostname not
    /// in DNS, malformed configuration) — caller decides whether to retry/back off.
    /// </summary>
    ValueTask<ResolvedBackendEndpoint> ResolveAsync(BackendEndpoint endpoint, CancellationToken cancellationToken);

    /// <summary>
    /// Forces the next <see cref="ResolveAsync"/> for <paramref name="endpoint"/> to
    /// re-query DNS rather than serving a cached result. Call this when a dial/probe
    /// against a previously-resolved target fails — Azure DocumentDB can change the SRV target on
    /// cluster restart/failover and a stale cache entry would otherwise mask recovery.
    /// </summary>
    void Invalidate(BackendEndpoint endpoint);
}
