using System.Collections.Concurrent;
using AzDocDBProxy_DualWrt.Core.Backend;
using AzDocDBProxy_DualWrt.Core.Config;
using DnsClient;
using DnsClient.Protocol;
using Microsoft.Extensions.Logging;

namespace AzDocDBProxy_DualWrt.Backend;

/// <summary>
/// Default <see cref="IBackendEndpointResolver"/> implementation. For
/// <c>UseSrv=false</c> endpoints, parses the configured <c>host:port</c> literal. For
/// <c>UseSrv=true</c>, queries <c>_mongodb._tcp.&lt;host&gt;</c> SRV records via DnsClient,
/// picks the highest-priority (lowest numeric Priority) target, and caches the result
/// for the SRV record's TTL. Cache entries are also invalidatable on dial failure so
/// transient Azure DocumentDB failovers self-heal on the next session.
/// </summary>
public sealed partial class SrvBackendEndpointResolver : IBackendEndpointResolver
{
    private const string SrvServiceLabel = "_mongodb._tcp.";
    private static readonly TimeSpan MinCacheTtl = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan MaxCacheTtl = TimeSpan.FromMinutes(5);

    private readonly ILookupClient _dns;
    private readonly TimeProvider _time;
    private readonly ILogger<SrvBackendEndpointResolver> _logger;

    private readonly ConcurrentDictionary<string, CacheEntry> _cache = new(StringComparer.OrdinalIgnoreCase);

    public SrvBackendEndpointResolver(
        ILookupClient dns,
        TimeProvider time,
        ILogger<SrvBackendEndpointResolver> logger)
    {
        ArgumentNullException.ThrowIfNull(dns);
        ArgumentNullException.ThrowIfNull(time);
        ArgumentNullException.ThrowIfNull(logger);
        _dns = dns;
        _time = time;
        _logger = logger;
    }

    public async ValueTask<ResolvedBackendEndpoint> ResolveAsync(
        BackendEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (!endpoint.UseSrv)
        {
            return ResolveStatic(endpoint);
        }

        string cacheKey = CacheKeyFor(endpoint);
        DateTimeOffset now = _time.GetUtcNow();
        if (_cache.TryGetValue(cacheKey, out CacheEntry cached) && cached.ExpiresAt > now)
        {
            return cached.Value;
        }

        ResolvedBackendEndpoint fresh = await ResolveSrvAsync(endpoint, cancellationToken).ConfigureAwait(false);
        return fresh;
    }

    public void Invalidate(BackendEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        if (!endpoint.UseSrv)
        {
            return; // nothing cached for static endpoints
        }

        string cacheKey = CacheKeyFor(endpoint);
        if (_cache.TryRemove(cacheKey, out _))
        {
            LogInvalidated(cacheKey);
        }
    }

    private static ResolvedBackendEndpoint ResolveStatic(BackendEndpoint endpoint)
    {
        string hostPort = endpoint.ForwardEndpoint ?? string.Empty;
        int colon = hostPort.LastIndexOf(':');
        if (colon <= 0 || colon >= hostPort.Length - 1)
        {
            throw new InvalidOperationException(
                $"AzDocDBProxy_DualWrt: backend ForwardEndpoint '{hostPort}' is not host:port (UseSrv=false)");
        }
        string host = hostPort[..colon];
        if (!int.TryParse(hostPort.AsSpan(colon + 1), out int port) || port is <= 0 or > 65535)
        {
            throw new InvalidOperationException(
                $"AzDocDBProxy_DualWrt: backend ForwardEndpoint '{hostPort}' has invalid port");
        }

        string? sni = string.IsNullOrWhiteSpace(endpoint.TlsServerName) ? null : endpoint.TlsServerName;
        return new ResolvedBackendEndpoint(host, port, sni);
    }

    private async Task<ResolvedBackendEndpoint> ResolveSrvAsync(BackendEndpoint endpoint, CancellationToken ct)
    {
        string original = (endpoint.ForwardEndpoint ?? string.Empty).Trim();
        if (string.IsNullOrWhiteSpace(original))
        {
            throw new InvalidOperationException(
                "AzDocDBProxy_DualWrt: ForwardEndpoint must be a bare FQDN when UseSrv=true");
        }
        if (original.Contains(':', StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"AzDocDBProxy_DualWrt: ForwardEndpoint '{original}' must NOT include a port when UseSrv=true; port comes from the SRV record");
        }

        string srvName = SrvServiceLabel + original;
        IDnsQueryResponse response = await _dns.QueryAsync(srvName, QueryType.SRV, QueryClass.IN, ct)
            .ConfigureAwait(false);

        if (response.HasError)
        {
            throw new InvalidOperationException(
                $"AzDocDBProxy_DualWrt: SRV lookup of '{srvName}' failed: {response.ErrorMessage}");
        }

        SrvRecord? best = response.Answers.SrvRecords()
            .OrderBy(r => r.Priority)
            .ThenByDescending(r => r.Weight)
            .FirstOrDefault();

        if (best is null)
        {
            throw new InvalidOperationException(
                $"AzDocDBProxy_DualWrt: SRV lookup of '{srvName}' returned no records");
        }

        string target = best.Target.Value.TrimEnd('.');
        string sni = string.IsNullOrWhiteSpace(endpoint.TlsServerName) ? original : endpoint.TlsServerName!;
        ResolvedBackendEndpoint value = new(target, best.Port, sni);

        TimeSpan ttl = ClampTtl(TimeSpan.FromSeconds(best.TimeToLive));
        DateTimeOffset expires = _time.GetUtcNow().Add(ttl);
        _cache[CacheKeyFor(endpoint)] = new CacheEntry(value, expires);
        LogResolved(srvName, target, best.Port, (int)ttl.TotalSeconds);
        return value;
    }

    private static TimeSpan ClampTtl(TimeSpan ttl)
    {
        if (ttl < MinCacheTtl) { return MinCacheTtl; }
        if (ttl > MaxCacheTtl) { return MaxCacheTtl; }
        return ttl;
    }

    private static string CacheKeyFor(BackendEndpoint endpoint)
        => (endpoint.ForwardEndpoint ?? string.Empty).Trim().ToLowerInvariant();

    private readonly record struct CacheEntry(ResolvedBackendEndpoint Value, DateTimeOffset ExpiresAt);

    [LoggerMessage(EventId = 5200, Level = LogLevel.Information,
        Message = "SRV resolved {SrvName} -> {Target}:{Port} (cached for {TtlSeconds}s)")]
    private partial void LogResolved(string srvName, string target, int port, int ttlSeconds);

    [LoggerMessage(EventId = 5201, Level = LogLevel.Debug,
        Message = "SRV cache invalidated for {CacheKey}")]
    private partial void LogInvalidated(string cacheKey);
}
