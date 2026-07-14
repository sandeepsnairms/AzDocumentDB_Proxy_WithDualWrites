using AzDocDBProxy_DualWrt.Backend;
using AzDocDBProxy_DualWrt.Core.Backend;
using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Core.Wire;
using AzDocDBProxy_DualWrt.Listener;
using AzDocDBProxy_DualWrt.Mirror;
using AzDocDBProxy_DualWrt.Mirror.Blob;
using AzDocDBProxy_DualWrt.Session;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder(args);
        ConfigureServices(builder);

        IHost host = builder.Build();
        await host.RunAsync().ConfigureAwait(false);
        return 0;
    }

    /// <summary>
    /// Registers every option, hosted service, and singleton the proxy needs. Exposed for
    /// integration tests so they can stand up the same DI graph against a Testcontainers
    /// Mongo backend without duplicating wiring.
    /// </summary>
    internal static void ConfigureServices(HostApplicationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        // Runtime override file for the in-place migration flip (Step 3). A mounted ConfigMap
        // supplies switchover.json with Backends:ActivePrimary and BlobMirror:Enabled. Added
        // LAST so it wins over appsettings + env vars, and reloadOnChange so kubectl-applying a
        // new ConfigMap flips the active primary and turns the mirror on with no pod restart.
        // Optional: absent in local/dev runs, where env/appsettings drive everything.
        string? runtimeConfigPath = Environment.GetEnvironmentVariable("DWP_RUNTIME_CONFIG_FILE");
        if (string.IsNullOrWhiteSpace(runtimeConfigPath))
        {
            runtimeConfigPath = "/etc/dwp/runtime/switchover.json";
        }
        builder.Configuration.AddJsonFile(runtimeConfigPath, optional: true, reloadOnChange: true);

        // Don't take the whole host down if one BackgroundService throws. A mirror-pipeline
        // crash must not sever live primary TCP sessions.
        builder.Services.Configure<HostOptions>(o =>
            o.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore);

        builder.Services.AddOptions<ListenerOptions>()
            .Bind(builder.Configuration.GetSection(ListenerOptions.SectionName));
        builder.Services.AddOptions<WireOptions>()
            .Bind(builder.Configuration.GetSection(WireOptions.SectionName));
        builder.Services.AddOptions<RouterOptions>()
            .Bind(builder.Configuration.GetSection(RouterOptions.SectionName));
        builder.Services.AddOptions<DdlOptions>()
            .Bind(builder.Configuration.GetSection(DdlOptions.SectionName));
        builder.Services.AddOptions<BackendsOptions>()
            .Bind(builder.Configuration.GetSection(BackendsOptions.SectionName));
        builder.Services.AddOptions<MirrorOptions>()
            .Bind(builder.Configuration.GetSection(MirrorOptions.SectionName));
        builder.Services.AddOptions<JournalOptions>()
            .Bind(builder.Configuration.GetSection(JournalOptions.SectionName));
        builder.Services.AddOptions<BlobMirrorOptions>()
            .Bind(builder.Configuration.GetSection(BlobMirrorOptions.SectionName));

        // Mirror pipeline (blob-log transport): proxy is write-only — it enqueues into
        // per-lane writers under R{ReplicaId}/L{lane}/. The worker process drains. When
        // BlobMirror is disabled (Enabled=false) or unconfigured (no AccountUri AND no
        // ConnectionString), we fall back to NoopMirrorSink so the proxy runs as a pure
        // pass-through — no envelopes are written and nothing accumulates in blob storage.
        //
        // Exception: when staged for the migration Step 3 flip (BlobMirror:StageForSwitchover)
        // we still build the real BlobMirrorSink even though the mirror is currently disabled —
        // but wrap it in a GatedMirrorSink whose gate reads BlobMirror:Enabled at runtime. The
        // flip then opens the gate (via the mounted ConfigMap) with no pod restart, instead of
        // needing a redeploy to swap Noop -> real sink.
        builder.Services.AddSingleton<IMirrorSink>(sp =>
        {
            BlobMirrorOptions opts = sp.GetRequiredService<IOptions<BlobMirrorOptions>>().Value;
            bool configured =
                !string.IsNullOrWhiteSpace(opts.AccountUri) || !string.IsNullOrWhiteSpace(opts.ConnectionString);
            if ((!opts.Enabled && !opts.StageForSwitchover) || !configured)
            {
                return new NoopMirrorSink();
            }
            BlobLogClient log = BlobLogClient.Create(opts, sp.GetRequiredService<ILogger<BlobLogClient>>());
            BlobMirrorSink inner = new(
                log,
                sp.GetRequiredService<IOptions<BlobMirrorOptions>>(),
                sp.GetRequiredService<ILoggerFactory>(),
                sp.GetRequiredService<ILogger<BlobMirrorSink>>());
            // Gate DATA writes on the live BlobMirror:Enabled flag so the flip can open the
            // mirror in place. The gate is a no-op forwarder once Enabled=true.
            return new GatedMirrorSink(
                inner,
                sp.GetRequiredService<IOptionsMonitor<BlobMirrorOptions>>(),
                sp.GetRequiredService<ILogger<GatedMirrorSink>>());
        });
        // Bridge the sink's IHostedService surface into the host's lifecycle chain. When
        // the resolved sink isn't hosted (i.e. NoopMirrorSink), Start/Stop are tiny no-ops
        // on the bridge. GatedMirrorSink forwards Start/Stop to the inner BlobMirrorSink.
        builder.Services.AddHostedService(sp =>
            sp.GetRequiredService<IMirrorSink>() is IHostedService hs
                ? new MirrorSinkLifecycleBridge(hs)
                : new MirrorSinkLifecycleBridge(null));

        // Spill journal (Fixes.md §5.5). The blob path doesn't use it (the blob itself
        // is the journal). Kept as compile-time scaffolding for any future non-blob sink.
        builder.Services.AddSingleton<ISpillJournal>(sp =>
        {
            JournalOptions opts = sp.GetRequiredService<IOptions<JournalOptions>>().Value;
            if (opts.Mode == JournalMode.Off)
            {
                return new NoopSpillJournal();
            }
            if (opts.Backend == JournalBackend.AzureBlob)
            {
                if (string.IsNullOrWhiteSpace(opts.BlobAccountUri) || string.IsNullOrWhiteSpace(opts.BlobContainer))
                {
                    return new NoopSpillJournal();
                }
                return new BlobSpillJournal(
                    sp.GetRequiredService<IOptions<JournalOptions>>(),
                    sp.GetRequiredService<ILogger<BlobSpillJournal>>());
            }
            if (string.IsNullOrWhiteSpace(opts.SpillPath))
            {
                return new NoopSpillJournal();
            }
            return new FileSpillJournal(
                sp.GetRequiredService<IOptions<JournalOptions>>(),
                sp.GetRequiredService<ILogger<FileSpillJournal>>());
        });

        // Backend capabilities snapshot (Fixes.md §2.2 + §2.3). Defaults until the first
        // probe lands; the synthesized hello uses the latest snapshot per request. The
        // probe refreshes on the configured cadence; new SessionLoop frames pick up the
        // new snapshot on their next hello.
        builder.Services.AddSingleton<StaticBackendCapabilitiesProvider>();
        builder.Services.AddSingleton<IBackendCapabilitiesProvider>(sp =>
            sp.GetRequiredService<StaticBackendCapabilitiesProvider>());
        builder.Services.AddSingleton<IBackendHelloProber, TcpBackendHelloProber>();

        // Backend endpoint resolver — transparent SRV lookup when UseSrv=true, literal
        // host:port otherwise. Uses DnsClient's default OS-resolver settings; cache TTL
        // comes from the SRV record itself (clamped 5s..5min).
        builder.Services.AddSingleton(TimeProvider.System);
        builder.Services.AddSingleton<DnsClient.ILookupClient>(_ => new DnsClient.LookupClient());
        builder.Services.AddSingleton<IBackendEndpointResolver, SrvBackendEndpointResolver>();

        builder.Services.AddHostedService<BackendHealthProbeService>();

        builder.Services.AddSingleton<IOptimeFabricator, OptimeFabricator>();
        builder.Services.AddSingleton<SessionLoop>();
        builder.Services.AddHostedService<TcpListenerService>();
    }
}
