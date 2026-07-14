using AzDocDBProxy_DualWrt.Core.Backend;
using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Wire;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.Backend;

/// <summary>
/// Probes the configured primary (and optional read backend) on a fixed cadence per
/// Fixes.md §2.2 + §2.3, intersects each side's wire-version range with the proxy's own
/// supported range, and publishes the result into <see cref="StaticBackendCapabilitiesProvider"/>.
///
/// On any probe failure the service keeps the previous snapshot and logs at warning level —
/// the proxy continues serving with stale-but-known capabilities until the next successful probe.
/// </summary>
public sealed partial class BackendHealthProbeService : BackgroundService
{
    private readonly IBackendHelloProber _prober;
    private readonly IBackendEndpointResolver _resolver;
    private readonly StaticBackendCapabilitiesProvider _provider;
    private readonly IOptionsMonitor<BackendsOptions> _backendsMonitor;
    private readonly IOptions<WireOptions> _wireOptions;
    private readonly ILogger<BackendHealthProbeService> _logger;

    private long _probesTotal;
    private long _probesFailed;

    public BackendHealthProbeService(
        IBackendHelloProber prober,
        IBackendEndpointResolver resolver,
        StaticBackendCapabilitiesProvider provider,
        IOptionsMonitor<BackendsOptions> backendsMonitor,
        IOptions<WireOptions> wireOptions,
        ILogger<BackendHealthProbeService> logger)
    {
        ArgumentNullException.ThrowIfNull(prober);
        ArgumentNullException.ThrowIfNull(resolver);
        ArgumentNullException.ThrowIfNull(provider);
        ArgumentNullException.ThrowIfNull(backendsMonitor);
        ArgumentNullException.ThrowIfNull(wireOptions);
        ArgumentNullException.ThrowIfNull(logger);

        _prober = prober;
        _resolver = resolver;
        _provider = provider;
        _backendsMonitor = backendsMonitor;
        _wireOptions = wireOptions;
        _logger = logger;
    }

    public long ProbesTotal => Interlocked.Read(ref _probesTotal);
    public long ProbesFailed => Interlocked.Read(ref _probesFailed);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (string.IsNullOrWhiteSpace(_backendsMonitor.CurrentValue.PrimaryWrite.ForwardEndpoint))
        {
            LogDisabled();
            return;
        }

        LogStarted(_backendsMonitor.CurrentValue.ProbeIntervalMs);

        // Run the first probe immediately so synthesized hello replies reflect a live
        // snapshot before clients connect.
        await TryProbeAsync(_backendsMonitor.CurrentValue, stoppingToken).ConfigureAwait(false);

        while (!stoppingToken.IsCancellationRequested)
        {
            // Re-read the live config each cycle so the migration Step 3 flip (runtime
            // ConfigMap hot-edit of Backends:PrimaryWrite) retargets the probe onto the new
            // primary instead of probing the pre-flip primary forever.
            BackendsOptions opts = _backendsMonitor.CurrentValue;
            TimeSpan interval = TimeSpan.FromMilliseconds(opts.ProbeIntervalMs);
            try
            {
                await Task.Delay(interval, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            await TryProbeAsync(_backendsMonitor.CurrentValue, stoppingToken).ConfigureAwait(false);
        }

        LogStopped();
    }

    internal async Task<bool> TryProbeAsync(BackendsOptions opts, CancellationToken ct)
    {
        Interlocked.Increment(ref _probesTotal);
        HelloProbeSnapshot primary;
        try
        {
            primary = await ProbeEndpointAsync(opts.PrimaryWrite, opts.ProbeSaslSupportedMechs, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            Interlocked.Increment(ref _probesFailed);
            LogPrimaryProbeFailed(ex);
            return false;
        }

        int maxWire = Math.Min(BackendCapabilities.ProxySupportedMaxWireVersion, primary.MaxWireVersion);
        int minWire = Math.Max(BackendCapabilities.ProxySupportedMinWireVersion, primary.MinWireVersion);

        if (maxWire < minWire)
        {
            LogIntersectionInvalid(minWire, maxWire);
            return false;
        }

        BackendCapabilities current = _provider.Current;
        BackendCapabilities next = current with
        {
            MaxWireVersion = maxWire,
            MinWireVersion = minWire,
            MaxBsonObjectSizeBytes = primary.MaxBsonObjectSize ?? current.MaxBsonObjectSizeBytes,
            MaxMessageSizeBytes = primary.MaxMessageSizeBytes ?? current.MaxMessageSizeBytes,
            MaxWriteBatchSize = primary.MaxWriteBatchSize ?? current.MaxWriteBatchSize,
            LogicalSessionTimeoutMinutes = primary.LogicalSessionTimeoutMinutes ?? current.LogicalSessionTimeoutMinutes,
            SaslSupportedMechs = primary.SaslSupportedMechs ?? current.SaslSupportedMechs,
        };

        if (next.MaxWireVersion < current.MaxWireVersion)
        {
            LogWireVersionDowngrade(current.MaxWireVersion, next.MaxWireVersion);
        }

        _provider.Update(next);
        LogProbed(next.MaxWireVersion, next.MinWireVersion);
        return true;
    }

    private async Task<HelloProbeSnapshot> ProbeEndpointAsync(BackendEndpoint endpoint, string? saslMechs, CancellationToken ct)
    {
        ResolvedBackendEndpoint resolved = await _resolver.ResolveAsync(endpoint, ct).ConfigureAwait(false);
        try
        {
            return await _prober.ProbeAsync(
                resolved.DialHost,
                resolved.DialPort,
                endpoint.UseTls,
                resolved.SniHost,
                TimeSpan.FromMilliseconds(endpoint.ConnectTimeoutMs),
                saslMechs,
                _wireOptions.Value.MaxMessageBytes,
                ct).ConfigureAwait(false);
        }
        catch
        {
            // SRV target may have changed (Azure DocumentDB failover/scale) — drop the cached
            // resolution so the next probe re-queries DNS.
            _resolver.Invalidate(endpoint);
            throw;
        }
    }

    [LoggerMessage(EventId = 5100, Level = LogLevel.Information,
        Message = "BackendHealthProbe started (intervalMs={IntervalMs})")]
    private partial void LogStarted(int intervalMs);

    [LoggerMessage(EventId = 5101, Level = LogLevel.Information,
        Message = "BackendHealthProbe stopped")]
    private partial void LogStopped();

    [LoggerMessage(EventId = 5102, Level = LogLevel.Information,
        Message = "BackendHealthProbe disabled (no primary ForwardEndpoint configured)")]
    private partial void LogDisabled();

    [LoggerMessage(EventId = 5103, Level = LogLevel.Information,
        Message = "BackendHealthProbe applied snapshot (maxWireVersion={MaxWire} minWireVersion={MinWire})")]
    private partial void LogProbed(int maxWire, int minWire);

    [LoggerMessage(EventId = 5104, Level = LogLevel.Warning,
        Message = "BackendHealthProbe primary probe failed; keeping last snapshot")]
    private partial void LogPrimaryProbeFailed(Exception ex);

    [LoggerMessage(EventId = 5106, Level = LogLevel.Error,
        Message = "BackendHealthProbe wire-version intersection invalid (min={MinWire} > max={MaxWire}); keeping last snapshot")]
    private partial void LogIntersectionInvalid(int minWire, int maxWire);

    [LoggerMessage(EventId = 5107, Level = LogLevel.Warning,
        Message = "BackendHealthProbe wire-version downgrade detected (prev={PrevMax} -> next={NextMax})")]
    private partial void LogWireVersionDowngrade(int prevMax, int nextMax);
}
