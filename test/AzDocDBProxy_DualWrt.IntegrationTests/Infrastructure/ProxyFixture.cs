using System.Net;
using System.Net.Sockets;
using AzDocDBProxy_DualWrt;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Driver;
using Xunit;

namespace AzDocDBProxy_DualWrt.IntegrationTests.Infrastructure;

/// <summary>
/// Phase 5 regression harness: spins up an auth-less MongoDB 7 container, boots the proxy
/// host in-process pointing <c>Backends:PrimaryWrite</c> at it on a free loopback port, and
/// hands tests a connection string that resolves through the proxy.
///
/// Mirror pipeline is intentionally left in a no-op configuration (blob-log sink absent,
/// Journal mode Off) so writes stop at the primary — Phase 5 is the regression gate
/// before fan-out begins.
///
/// Per-test DDL policy is the default (<see cref="AzDocDBProxy_DualWrt.Core.Config.DdlPolicy.Mirror"/>);
/// tests that need <c>Reject</c> or <c>PrimaryOnlyWarn</c> allowlist behaviour build
/// their own fixture via
/// <see cref="StartAsync"/>.
/// </summary>
public sealed class ProxyFixture : IAsyncLifetime, IAsyncDisposable
{
    private const string MongoImage = "mongo:7";
    private const ushort MongoContainerPort = 27017;

    private IContainer? _mongo;
    private IHost? _host;

    public string ProxyConnectionString { get; private set; } = string.Empty;

    public string BackendConnectionString { get; private set; } = string.Empty;

    public int ProxyPort { get; private set; }

    /// <summary>
    /// Service provider of the in-process proxy host. Tests use this to resolve
    /// pipeline singletons for assertion (metrics, tail state, mirror sinks).
    /// </summary>
    public IServiceProvider Services =>
        _host?.Services ?? throw new InvalidOperationException("Fixture not started.");

    public Task InitializeAsync() => StartAsync(extraConfig: null);

    /// <summary>
    /// Boots the fixture with optional extra <see cref="IConfiguration"/> overrides. Used by
    /// DDL-policy tests that need the allowlist active without affecting other suites.
    /// An optional image selects older primaries; an external connection string bypasses
    /// container creation and leaves ownership of that backend with the caller.
    /// </summary>
    public async Task StartAsync(
        IDictionary<string, string?>? extraConfig,
        string mongoImage = MongoImage,
        string? backendConnectionString = null)
    {
        string backendHost;
        int backendPort;
        if (backendConnectionString is null)
        {
            _mongo = new ContainerBuilder()
                .WithImage(mongoImage)
                .WithPortBinding(MongoContainerPort, true)
                .WithWaitStrategy(Wait.ForUnixContainer().UntilPortIsAvailable(MongoContainerPort))
                .Build();

            await _mongo.StartAsync().ConfigureAwait(false);
            backendHost = _mongo.Hostname;
            backendPort = _mongo.GetMappedPublicPort(MongoContainerPort);
            BackendConnectionString = $"mongodb://{backendHost}:{backendPort}/?directConnection=true";
        }
        else
        {
            MongoUrl url = new(backendConnectionString);
            backendHost = url.Server.Host;
            backendPort = url.Server.Port;
            BackendConnectionString = backendConnectionString;
        }

        int proxyPort = GetFreeLoopbackPort();
        ProxyPort = proxyPort;
        ProxyConnectionString = $"mongodb://127.0.0.1:{proxyPort}/?directConnection=true";

        HostApplicationBuilder builder = Host.CreateApplicationBuilder([]);
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection(BuildDefaultConfig(proxyPort, backendHost, backendPort, extraConfig));
        builder.Logging.ClearProviders();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);

        Program.ConfigureServices(builder);

        _host = builder.Build();
        await _host.StartAsync().ConfigureAwait(false);

        await WaitForProxyListeningAsync(proxyPort, TimeSpan.FromSeconds(10)).ConfigureAwait(false);
    }

    public async Task DisposeAsync()
    {
        await DisposeAsyncCore().ConfigureAwait(false);
    }

    async ValueTask IAsyncDisposable.DisposeAsync()
    {
        await DisposeAsyncCore().ConfigureAwait(false);
    }

    private async Task DisposeAsyncCore()
    {
        if (_host is not null)
        {
            try
            {
                await _host.StopAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            _host.Dispose();
            _host = null;
        }

        if (_mongo is not null)
        {
            await _mongo.DisposeAsync().ConfigureAwait(false);
            _mongo = null;
        }
    }

    private static Dictionary<string, string?> BuildDefaultConfig(
        int proxyPort,
        string backendHost,
        int backendPort,
        IDictionary<string, string?>? extra)
    {
        Dictionary<string, string?> dict = new(StringComparer.OrdinalIgnoreCase)
        {
            ["Listener:BindAddress"] = "127.0.0.1",
            ["Listener:Port"] = proxyPort.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["Listener:AcceptBacklog"] = "32",

            ["Wire:MaxMessageBytes"] = "50331648",
            ["Wire:MaxBsonDepth"] = "200",
            ["Wire:AllowCompression"] = "false",

            ["Router:MaxPipelineBytes"] = "1048576",
            ["Router:MaxPipelineDepth"] = "50",
            ["Router:UnknownCommandPolicy"] = "PassThrough",

            ["Backends:PrimaryWrite:ForwardEndpoint"] = $"{backendHost}:{backendPort}",
            ["Backends:PrimaryWrite:HealthProbeUri"] = string.Empty,
            ["Backends:PrimaryWrite:ConnectTimeoutMs"] = "5000",
            ["Backends:PrimaryWrite:SendTimeoutMs"] = "30000",
            ["Backends:PrimaryWrite:ReceiveTimeoutMs"] = "30000",
            ["Backends:ProbeIntervalMs"] = "60000",

            ["Ddl:Policy"] = "Reject",

            ["Mirror:SessionBucketCount"] = "256",
            ["Mirror:RingCapacityEnvelopes"] = "1024",
            ["Mirror:BlockTimeoutMs"] = "100",
            ["Mirror:OverflowPolicy"] = "Drop",

            ["Journal:Mode"] = "Off",
            ["Journal:SpillPath"] = string.Empty,
            ["Journal:MaxBytes"] = "0",
        };

        if (extra is not null)
        {
            foreach (KeyValuePair<string, string?> kv in extra)
            {
                dict[kv.Key] = kv.Value;
            }
        }

        return dict;
    }

    private static int GetFreeLoopbackPort()
    {
        TcpListener probe = new(IPAddress.Loopback, 0);
        probe.Start();
        try
        {
            return ((IPEndPoint)probe.LocalEndpoint).Port;
        }
        finally
        {
            probe.Stop();
        }
    }

    private static async Task WaitForProxyListeningAsync(int port, TimeSpan timeout)
    {
        DateTime deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            try
            {
                using TcpClient client = new();
                await client.ConnectAsync(IPAddress.Loopback, port).ConfigureAwait(false);
                return;
            }
            catch (SocketException)
            {
                await Task.Delay(50).ConfigureAwait(false);
            }
        }

        throw new TimeoutException($"Proxy did not start listening on 127.0.0.1:{port} within {timeout.TotalSeconds:N0}s.");
    }
}
