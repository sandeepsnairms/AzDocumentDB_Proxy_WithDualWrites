using System.Diagnostics;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Mirror.Blob;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using Xunit;
using Xunit.Abstractions;

namespace AzDocDBProxy_DualWrt.IntegrationTests;

/// <summary>
/// Throughput test for the blob-log transport: pushes <c>N</c> envelopes through
/// proxy-side <see cref="BlobMirrorSink"/> → Azurite → worker-side
/// <see cref="BlobMirrorDrainService"/> and reports the wall-clock time to
/// enqueue and to fully drain. Override the volume with the
/// <c>BLOB_LAT_N</c> env var (default 1_000_000).
///
/// Output is captured via <see cref="ITestOutputHelper"/> — run with
/// <c>--logger "console;verbosity=detailed"</c> to see it.
/// </summary>
[Trait("Category", "Integration")]
public sealed class BlobMirrorLatencyTests : IAsyncLifetime
{
    private const string AzuriteAccount = "devstoreaccount1";
    private const string AzuriteKey =
        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

    private readonly ITestOutputHelper _output;
    private IContainer? _azurite;
    private string _connectionString = string.Empty;

    public BlobMirrorLatencyTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        _azurite = new ContainerBuilder()
            .WithImage("mcr.microsoft.com/azure-storage/azurite")
            .WithPortBinding(10000, true)
            .WithCommand("azurite-blob", "--blobHost", "0.0.0.0", "--skipApiVersionCheck")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilPortIsAvailable(10000))
            .Build();
        await _azurite.StartAsync();
        ushort port = _azurite.GetMappedPublicPort(10000);
        _connectionString =
            $"DefaultEndpointsProtocol=http;AccountName={AzuriteAccount};AccountKey={AzuriteKey};" +
            $"BlobEndpoint=http://127.0.0.1:{port}/{AzuriteAccount};";
    }

    public async Task DisposeAsync()
    {
        if (_azurite is not null)
        {
            await _azurite.DisposeAsync();
        }
    }

    [Fact]
    public async Task Throughput_one_million_inserts_end_to_end()
    {
        // Default to 100k in CI so the test runs in ~10 s; override with
        // BLOB_LAT_N=1000000 (or higher) for headline throughput numbers.
        // Last measured locally against Azurite: 1,000,000 envelopes end-to-end
        // in 32.9 s (876 ms enqueue, 32.0 s drain tail, lanes=8, batch=200).
        int n = 100_000;
        if (int.TryParse(Environment.GetEnvironmentVariable("BLOB_LAT_N"), out int envN) && envN > 0)
        {
            n = envN;
        }

        BlobMirrorOptions options = new()
        {
            ConnectionString = _connectionString,
            ContainerName = $"lat-{Guid.NewGuid():N}",
            ReplicaId = "R0",
            LaneCount = 8,
            BatchSize = 200,
            FlushIntervalMs = 25,
            JanitorIntervalSeconds = 1,
            LeaseDurationSeconds = 30,
            ReaderPollIntervalMs = 25,
            DeleteAfterApply = true,
        };
        IOptions<BlobMirrorOptions> optsWrap = Options.Create(options);

        BlobLogClient client = BlobLogClient.Create(options, NullLogger<BlobLogClient>.Instance);

        int received = 0;
        BlobBatchApplier applier = (envelopes, ct) =>
        {
            Interlocked.Add(ref received, envelopes.Count);
            return Task.CompletedTask;
        };

        BlobMirrorDrainService drain = new(
            client,
            optsWrap,
            applier,
            NullLoggerFactory.Instance,
            NullLogger<BlobMirrorDrainService>.Instance);

        BlobMirrorSink sink = new(
            client,
            optsWrap,
            NullLoggerFactory.Instance,
            NullLogger<BlobMirrorSink>.Instance);

        await sink.StartAsync(CancellationToken.None);
        await drain.StartAsync(CancellationToken.None);

        BsonDocument templateDoc = new() { ["_id"] = "doc", ["payload"] = new string('x', 64) };
        byte[] templateBytes = templateDoc.ToBson();

        Stopwatch wall = Stopwatch.StartNew();
        for (int i = 0; i < n; i++)
        {
            MirrorEnvelope env = new(
                Db: "lat",
                Coll: "items",
                OpType: "insert",
                BsonPayload: templateBytes,
                EnqueuedAtUnixMs: 0L,
                SessionId: "s0",
                OperationTime: new BsonTimestamp(1, i + 1),
                DocumentKey: new BsonDocument { ["_id"] = i });
            MirrorEnqueueOutcome outcome = await sink.EnqueueAsync(env, CancellationToken.None);
            outcome.Should().NotBe(MirrorEnqueueOutcome.Dropped);
        }
        long enqueueMs = wall.ElapsedMilliseconds;

        // Drain the tail. Generous timeout so the test fails as "incomplete" rather
        // than hanging if the transport stalls under load.
        TimeSpan drainTimeout = TimeSpan.FromMinutes(10);
        DateTime deadline = DateTime.UtcNow + drainTimeout;
        while (DateTime.UtcNow < deadline && Volatile.Read(ref received) < n)
        {
            await Task.Delay(100);
        }
        long totalMs = wall.ElapsedMilliseconds;
        wall.Stop();

        await sink.StopAsync(CancellationToken.None);
        await drain.StopAsync(CancellationToken.None);
        await drain.DisposeAsync();

        received.Should().Be(n, "every envelope should drain within the timeout");

        double enqueueSec = enqueueMs / 1000.0;
        double totalSec = totalMs / 1000.0;
        double enqueueRate = n / enqueueSec;
        double e2eRate = n / totalSec;

        _output.WriteLine(
            $"Blob-log throughput (N={n:N0}, lanes={options.LaneCount}, batch={options.BatchSize}):");
        _output.WriteLine(
            $"  enqueue wall:        {enqueueMs:N0} ms  ({enqueueSec:F2} s)  → {enqueueRate:N0} env/s");
        _output.WriteLine(
            $"  end-to-end wall:     {totalMs:N0} ms  ({totalSec:F2} s)  → {e2eRate:N0} env/s");
        _output.WriteLine(
            $"  drain tail:          {totalMs - enqueueMs:N0} ms (last enqueue → last delivery)");
    }
}
