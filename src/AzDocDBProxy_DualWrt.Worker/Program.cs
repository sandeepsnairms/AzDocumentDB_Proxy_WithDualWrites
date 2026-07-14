using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Mirror.Blob;
using AzDocDBProxy_DualWrt.Worker.Apply;
using AzDocDBProxy_DualWrt.Worker.Blob;
using AzDocDBProxy_DualWrt.Worker.Config;
using AzDocDBProxy_DualWrt.Worker.Mongo;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Driver;

namespace AzDocDBProxy_DualWrt.Worker;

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
    /// Shared DI graph so integration tests can stand the Worker up in-process
    /// without re-implementing wiring (mirrors the proxy's <c>ConfigureServices</c> pattern).
    /// </summary>
    internal static void ConfigureServices(HostApplicationBuilder builder)
    {
        // A single BackgroundService failure shouldn't stop the entire worker host.
        builder.Services.Configure<HostOptions>(o =>
            o.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore);

        builder.Services
            .AddOptions<WorkerMongoOptions>()
            .Bind(builder.Configuration.GetSection(WorkerMongoOptions.SectionName))
            .ValidateOnStart();

        builder.Services
            .AddOptions<WorkerCollatorOptions>()
            .Bind(builder.Configuration.GetSection(WorkerCollatorOptions.SectionName))
            .ValidateOnStart();

        builder.Services
            .AddOptions<BlobMirrorOptions>()
            .Bind(builder.Configuration.GetSection(BlobMirrorOptions.SectionName));

        builder.Services.AddSingleton<WorkerMongoClientFactory>();
        builder.Services.AddSingleton<IMongoClient>(sp =>
        {
            WorkerMongoClientFactory factory = sp.GetRequiredService<WorkerMongoClientFactory>();
            // Blocking wait at startup is acceptable: this only runs once during host build.
            return factory.CreateAsync(CancellationToken.None).GetAwaiter().GetResult();
        });

        // Concrete inner applier always registered; the public IMirrorApplier is either the
        // inner directly (collator disabled, today's behavior) or the collator decorator
        // (PLAN.md Phase 1). The decorator drains on host stop via IHostApplicationLifetime.
        builder.Services.AddSingleton<MongoBulkMirrorApplier>();
        builder.Services.AddSingleton<IMirrorApplier>(sp =>
        {
            Microsoft.Extensions.Options.IOptions<WorkerCollatorOptions> opts =
                sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<WorkerCollatorOptions>>();
            MongoBulkMirrorApplier inner = sp.GetRequiredService<MongoBulkMirrorApplier>();
            if (!opts.Value.Enabled)
            {
                return inner;
            }
            return new CollatingMirrorApplier(
                inner,
                opts,
                sp.GetRequiredService<IHostApplicationLifetime>(),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<CollatingMirrorApplier>>());
        });
        builder.Services.AddSingleton<IIdempotencyProbe, MongoIdempotencyProbe>();

        // Blob-log drain transport. Registered conditionally: when BlobMirror is unconfigured, the worker boots without a
        // drainer so existing integration tests that don't need one stay green.
        builder.Services.AddSingleton<BlobBatchApplierBridge>();
        builder.Services.AddSingleton<BlobBatchApplier>(sp =>
            sp.GetRequiredService<BlobBatchApplierBridge>().ApplyAsync);
        builder.Services.AddSingleton<BlobLogClient>(sp =>
        {
            BlobMirrorOptions opts = sp.GetRequiredService<IOptions<BlobMirrorOptions>>().Value;
            return BlobLogClient.Create(opts, sp.GetRequiredService<ILogger<BlobLogClient>>());
        });
        builder.Services.AddSingleton<BlobMirrorDrainService>();
        builder.Services.AddHostedService<BlobDrainLifecycleBridge>(sp =>
        {
            BlobMirrorOptions opts = sp.GetRequiredService<IOptions<BlobMirrorOptions>>().Value;
            BlobMirrorDrainService? inner =
                (string.IsNullOrWhiteSpace(opts.AccountUri) && string.IsNullOrWhiteSpace(opts.ConnectionString))
                    ? null
                    : sp.GetRequiredService<BlobMirrorDrainService>();
            return new BlobDrainLifecycleBridge(inner);
        });
    }
}

/// <summary>
/// Wraps an optional inner <see cref="IHostedService"/> in a concrete type so DI can
/// register it under a distinguishable implementation type. Mirrors the proxy-side
/// <c>MirrorSinkLifecycleBridge</c> pattern.
/// </summary>
internal sealed class BlobDrainLifecycleBridge : IHostedService
{
    private readonly IHostedService? _inner;
    public BlobDrainLifecycleBridge(IHostedService? inner) => _inner = inner;
    public Task StartAsync(CancellationToken cancellationToken) =>
        _inner?.StartAsync(cancellationToken) ?? Task.CompletedTask;
    public Task StopAsync(CancellationToken cancellationToken) =>
        _inner?.StopAsync(cancellationToken) ?? Task.CompletedTask;
}
