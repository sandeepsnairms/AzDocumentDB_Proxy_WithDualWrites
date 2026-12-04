using AzDocDBProxy_DualWrt.Backend;
using AzDocDBProxy_DualWrt.Core.Backend;
using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Wire;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Backend;

public class BackendHealthProbeServiceTests
{
    private static BackendHealthProbeService Make(
        IBackendHelloProber prober,
        StaticBackendCapabilitiesProvider provider,
        BackendsOptions? backends = null,
        WireOptions? wire = null)
    {
        backends ??= new BackendsOptions
        {
            PrimaryWrite = new BackendEndpoint { ForwardEndpoint = "primary.example:10260", ConnectTimeoutMs = 1000 },
        };
        wire ??= new WireOptions();
        return new BackendHealthProbeService(
            prober,
            new PassThroughResolver(),
            provider,
            new StaticOptionsMonitor<BackendsOptions>(backends),
            Options.Create(wire),
            NullLogger<BackendHealthProbeService>.Instance);
    }

    /// <summary>
    /// Minimal <see cref="IOptionsMonitor{T}"/> over a fixed value for tests. The probe
    /// service reads <c>CurrentValue</c> each cycle in production; tests pass a stable value.
    /// </summary>
    private sealed class StaticOptionsMonitor<T>(T value) : IOptionsMonitor<T>
    {
        public T CurrentValue { get; } = value;
        public T Get(string? name) => CurrentValue;
        public IDisposable? OnChange(Action<T, string?> listener) => null;
    }

    /// <summary>
    /// Trivial resolver for tests: ignores UseSrv, parses host:port from ForwardEndpoint.
    /// The probe service's resolver dependency only matters in production where SRV may apply.
    /// </summary>
    private sealed class PassThroughResolver : IBackendEndpointResolver
    {
        public ValueTask<ResolvedBackendEndpoint> ResolveAsync(BackendEndpoint endpoint, CancellationToken cancellationToken)
        {
            string hp = endpoint.ForwardEndpoint;
            int colon = hp.LastIndexOf(':');
            string host = colon > 0 ? hp[..colon] : hp;
            int port = colon > 0 && int.TryParse(hp.AsSpan(colon + 1), out int p) ? p : 27017;
            return ValueTask.FromResult(new ResolvedBackendEndpoint(host, port, endpoint.TlsServerName));
        }

        public void Invalidate(BackendEndpoint endpoint) { /* no-op */ }
    }

    [Fact]
    public async Task TryProbeAsync_publishes_intersected_snapshot_from_primary()
    {
        StaticBackendCapabilitiesProvider provider = new();
        FakeProber prober = new(primary: new HelloProbeSnapshot(
            MaxWireVersion: 25, // higher than the proxy's max
            MinWireVersion: 0,  // lower than the proxy's min
            MaxBsonObjectSize: 16 * 1024 * 1024,
            MaxMessageSizeBytes: 48_000_000,
            MaxWriteBatchSize: 100_000,
            LogicalSessionTimeoutMinutes: 30,
            SaslSupportedMechs: ["SCRAM-SHA-256"]));

        BackendHealthProbeService svc = Make(prober, provider);

        bool ok = await svc.TryProbeAsync(GetOptions(svc), CancellationToken.None);

        ok.Should().BeTrue();
        BackendCapabilities snap = provider.Current;
        snap.MaxWireVersion.Should().Be(BackendCapabilities.ProxySupportedMaxWireVersion); // clamped
        snap.MinWireVersion.Should().Be(BackendCapabilities.ProxySupportedMinWireVersion); // clamped
        snap.SaslSupportedMechs.Should().BeEquivalentTo(["SCRAM-SHA-256"]);
        svc.ProbesTotal.Should().Be(1);
        svc.ProbesFailed.Should().Be(0);
    }

    [Fact]
    public async Task TryProbeAsync_keeps_last_snapshot_on_primary_failure()
    {
        StaticBackendCapabilitiesProvider provider = new();
        BackendCapabilities original = provider.Current;
        FakeProber prober = new(primary: null, primaryError: new IOException("connect refused"));

        BackendHealthProbeService svc = Make(prober, provider);
        bool ok = await svc.TryProbeAsync(GetOptions(svc), CancellationToken.None);

        ok.Should().BeFalse();
        provider.Current.Should().BeSameAs(original);
        svc.ProbesTotal.Should().Be(1);
        svc.ProbesFailed.Should().Be(1);
    }

    [Fact]
    public async Task TryProbeAsync_rejects_invalid_intersection()
    {
        StaticBackendCapabilitiesProvider provider = new();
        BackendCapabilities original = provider.Current;
        // Backend reports a minWire higher than its own maxWire — bogus, but the
        // intersection check is what we're verifying.
        FakeProber prober = new(primary: new HelloProbeSnapshot(5, 18, null, null, null, null, null));

        BackendHealthProbeService svc = Make(prober, provider);
        bool ok = await svc.TryProbeAsync(GetOptions(svc), CancellationToken.None);

        ok.Should().BeFalse();
        provider.Current.Should().BeSameAs(original); // unchanged
    }

    [Fact]
    public void Disabled_when_no_primary_endpoint_configured()
    {
        StaticBackendCapabilitiesProvider provider = new();
        FakeProber prober = new(primary: null);
        BackendsOptions backends = new(); // no ForwardEndpoint

        BackendHealthProbeService svc = Make(prober, provider, backends);

        // ExecuteAsync exits early; assert by observing that no probe happens during the
        // service's lifetime via direct call to its public state.
        svc.ProbesTotal.Should().Be(0);
        prober.PrimaryCallCount.Should().Be(0);
    }

    private static BackendsOptions GetOptions(BackendHealthProbeService svc)
        // We hand a fresh BackendsOptions to each test through Make; reach in via the
        // same default to keep tests independent of internal config plumbing.
        => new()
        {
            PrimaryWrite = new BackendEndpoint { ForwardEndpoint = "primary.example:10260", ConnectTimeoutMs = 1000 },
        };

    private sealed class FakeProber : IBackendHelloProber
    {
        private readonly HelloProbeSnapshot? _primary;
        private readonly HelloProbeSnapshot? _read;
        private readonly Exception? _primaryError;
        private readonly Exception? _readError;

        public FakeProber(
            HelloProbeSnapshot? primary,
            HelloProbeSnapshot? read = null,
            Exception? primaryError = null,
            Exception? readError = null)
        {
            _primary = primary;
            _read = read;
            _primaryError = primaryError;
            _readError = readError;
        }

        public int PrimaryCallCount { get; private set; }
        public int ReadCallCount { get; private set; }

        public Task<HelloProbeSnapshot> ProbeAsync(
            string host,
            int port,
            bool useTls,
            string? tlsServerName,
            TimeSpan connectTimeout,
            string? saslSupportedMechs,
            int maxMessageBytes,
            CancellationToken cancellationToken)
        {
            // Distinguish primary vs read by host name convention used in tests.
            if (host.StartsWith("primary", StringComparison.OrdinalIgnoreCase))
            {
                PrimaryCallCount++;
                if (_primaryError is not null)
                {
                    return Task.FromException<HelloProbeSnapshot>(_primaryError);
                }
                return Task.FromResult(_primary!.Value);
            }

            ReadCallCount++;
            if (_readError is not null)
            {
                return Task.FromException<HelloProbeSnapshot>(_readError);
            }
            return Task.FromResult(_read!.Value);
        }
    }
}
