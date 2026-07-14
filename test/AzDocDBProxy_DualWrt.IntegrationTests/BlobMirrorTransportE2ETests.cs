using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Mirror.Blob;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using FluentAssertions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.IntegrationTests;

/// <summary>
/// End-to-end test for the blob-log transport: spins up Azurite via Testcontainers, drives
/// 100 envelopes through <see cref="BlobMirrorSink"/> (write side), then stands up
/// <see cref="BlobMirrorDrainService"/> (read side) and asserts every envelope arrives at
/// the configured applier delegate in deterministic order.
///
/// Note: this test exercises the transport pair only — there is no real Mongo target, the
/// applier is a local in-memory delegate that records what the drainer reads. The
/// <see cref="BlobBatchApplierBridge"/> + <c>IMirrorApplier</c> wiring is covered separately
/// by the worker-side tests; here we just need to confirm the transport delivers.
/// </summary>
[Trait("Category", "Integration")]
public sealed class BlobMirrorTransportE2ETests : IAsyncLifetime
{
    private const string AzuriteAccount = "devstoreaccount1";
    // Well-known dev key Azurite accepts (the placeholder in MS docs is NOT the one
    // Azurite actually validates against).
    private const string AzuriteKey =
        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

    private IContainer? _azurite;
    private string _connectionString = string.Empty;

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
    public async Task End_to_end_sink_then_drain_delivers_every_envelope()
    {
        BlobMirrorOptions options = new()
        {
            ConnectionString = _connectionString,
            ContainerName = $"e2e-{Guid.NewGuid():N}",
            ReplicaId = "R0",
            LaneCount = 4,
            BatchSize = 25,
            FlushIntervalMs = 25,
            JanitorIntervalSeconds = 1,
            LeaseDurationSeconds = 20,
            ReaderPollIntervalMs = 50,
            DeleteAfterApply = true,
        };
        IOptions<BlobMirrorOptions> optsWrap = Options.Create(options);
        ILoggerFactory lf = NullLoggerFactory.Instance;

        BlobLogClient client = BlobLogClient.Create(options, lf.CreateLogger<BlobLogClient>());

        // ----- WRITE -----
        BlobMirrorSink sink = new(
            client,
            optsWrap,
            lf,
            lf.CreateLogger<BlobMirrorSink>());
        await sink.StartAsync(CancellationToken.None);
        for (int i = 0; i < 100; i++)
        {
            string id = $"doc-{i:D4}";
            BsonDocument fullDoc = new() { ["_id"] = id, ["seq"] = i };
            MirrorEnvelope env = new(
                Db: "e2e",
                Coll: "items",
                OpType: "insert",
                BsonPayload: fullDoc.ToBson(),
                EnqueuedAtUnixMs: DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                SessionId: "s0",
                OperationTime: new BsonTimestamp(1, i + 1),
                DocumentKey: new BsonDocument { ["_id"] = id });
            (await sink.EnqueueAsync(env, CancellationToken.None))
                .Should().NotBe(MirrorEnqueueOutcome.Dropped);
        }
        await sink.StopAsync(CancellationToken.None);

        // ----- DRAIN -----
        List<MirrorEnvelope> received = new();
        SemaphoreSlim gate = new(1, 1);
        BlobBatchApplier applier = async (envelopes, ct) =>
        {
            await gate.WaitAsync(ct);
            try
            {
                received.AddRange(envelopes);
            }
            finally
            {
                gate.Release();
            }
        };

        BlobMirrorDrainService drain = new(
            client,
            optsWrap,
            applier,
            lf,
            lf.CreateLogger<BlobMirrorDrainService>());
        await drain.StartAsync(CancellationToken.None);

        DateTime deadline = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            int count;
            await gate.WaitAsync();
            try
            {
                count = received.Count;
            }
            finally
            {
                gate.Release();
            }
            if (count >= 100)
            {
                break;
            }
            await Task.Delay(100);
        }

        await drain.StopAsync(CancellationToken.None);
        await drain.DisposeAsync();

        received.Should().HaveCount(100);
        IEnumerable<string> ids = received.Select(e => e.DocumentKey!["_id"].AsString);
        ids.Should().BeEquivalentTo(Enumerable.Range(0, 100).Select(i => $"doc-{i:D4}"));
    }
}
