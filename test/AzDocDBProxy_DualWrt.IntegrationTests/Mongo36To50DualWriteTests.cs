using System.Net.Sockets;
using AzDocDBProxy_DualWrt.Backend;
using AzDocDBProxy_DualWrt.Core.Wire;
using AzDocDBProxy_DualWrt.IntegrationTests.Infrastructure;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Xunit;
using WorkerProgram = AzDocDBProxy_DualWrt.Worker.Program;

namespace AzDocDBProxy_DualWrt.IntegrationTests;

[Trait("Category", "Integration")]
public sealed class Mongo36To50DualWriteTests : IAsyncLifetime, IAsyncDisposable
{
    private readonly ProxyFixture _proxy = new();
    private IContainer? _secondary;
    private IContainer? _azurite;
    private IHost? _worker;

    public async Task InitializeAsync()
    {
        try
        {
            await StartAsync();
        }
        catch
        {
            await DisposeAsync();
            throw;
        }
    }

    private async Task StartAsync()
    {
        string? primaryUri = Environment.GetEnvironmentVariable("DWP_TEST_MONGO36_URI");
        string? secondaryUri = Environment.GetEnvironmentVariable("DWP_TEST_MONGO50_URI");
        string? connectionString = Environment.GetEnvironmentVariable("DWP_TEST_BLOB_CONNECTION_STRING");
        bool external = primaryUri is not null || secondaryUri is not null || connectionString is not null;
        if (external &&
            (string.IsNullOrWhiteSpace(primaryUri) || string.IsNullOrWhiteSpace(secondaryUri) ||
             string.IsNullOrWhiteSpace(connectionString)))
        {
            throw new InvalidOperationException(
                "Set all three DWP_TEST_MONGO36_URI, DWP_TEST_MONGO50_URI and DWP_TEST_BLOB_CONNECTION_STRING, or none.");
        }

        if (!external)
        {
            _secondary = new ContainerBuilder()
                .WithImage("mongo:5.0")
                .WithPortBinding(27017, true)
                .WithWaitStrategy(Wait.ForUnixContainer().UntilPortIsAvailable(27017))
                .Build();
            _azurite = new ContainerBuilder()
                .WithImage("mcr.microsoft.com/azure-storage/azurite")
                .WithPortBinding(10000, true)
                .WithCommand("azurite-blob", "--blobHost", "0.0.0.0", "--skipApiVersionCheck")
                .WithWaitStrategy(Wait.ForUnixContainer().UntilPortIsAvailable(10000))
                .Build();
            await Task.WhenAll(_secondary.StartAsync(), _azurite.StartAsync());
            secondaryUri =
                $"mongodb://{_secondary.Hostname}:{_secondary.GetMappedPublicPort(27017)}/?directConnection=true";
            const string key =
                "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
            connectionString =
                $"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey={key};" +
                $"BlobEndpoint=http://{_azurite.Hostname}:{_azurite.GetMappedPublicPort(10000)}/devstoreaccount1;";
        }
        Dictionary<string, string?> config = new()
        {
            ["BlobMirror:Enabled"] = "true",
            ["BlobMirror:ConnectionString"] = connectionString,
            ["BlobMirror:ContainerName"] = $"mongo36-{Guid.NewGuid():N}",
            ["BlobMirror:ReplicaId"] = "mongo36",
            ["BlobMirror:LaneCount"] = "1",
            ["BlobMirror:BatchSize"] = "1",
            ["BlobMirror:FlushIntervalMs"] = "25",
            ["BlobMirror:ReaderPollIntervalMs"] = "50",
            ["BlobMirror:JanitorIntervalSeconds"] = "1",
            ["BlobMirror:LeaseDurationSeconds"] = "15",
            ["Backends:ProbeIntervalMs"] = "1000",
        };
        await _proxy.StartAsync(config, mongoImage: "mongo:3.6", backendConnectionString: primaryUri);

        config["Mongo:Uri"] = secondaryUri;
        HostApplicationBuilder builder = Host.CreateApplicationBuilder([]);
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection(config);
        builder.Logging.ClearProviders();
        builder.Logging.AddConsole();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        WorkerProgram.ConfigureServices(builder);
        _worker = builder.Build();
        await _worker.StartAsync();
    }

    ValueTask IAsyncDisposable.DisposeAsync() => new(DisposeAsync());

    public async Task DisposeAsync()
    {
        try
        {
            await _proxy.DisposeAsync();
        }
        finally
        {
            try
            {
                if (_worker is not null)
                {
                    try
                    {
                        await _worker.StopAsync(TimeSpan.FromSeconds(10));
                    }
                    finally
                    {
                        _worker.Dispose();
                    }
                }
            }
            finally
            {
                try
                {
                    if (_secondary is not null)
                    {
                        await _secondary.DisposeAsync();
                    }
                }
                finally
                {
                    if (_azurite is not null)
                    {
                        await _azurite.DisposeAsync();
                    }
                }
            }
        }
    }

    [Fact]
    public async Task Mongo36_primary_probes_and_mirrors_CRUD_to_Mongo50()
    {
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(90));
        CancellationToken ct = timeout.Token;
        IBackendCapabilitiesProvider capabilities = _proxy.Services.GetRequiredService<IBackendCapabilitiesProvider>();
        while (capabilities.Current.MaxWireVersion != 6)
        {
            await Task.Delay(50, ct);
        }
        capabilities.Current.MinWireVersion.Should().Be(6);

        // The worker's current driver intentionally does not support a 3.6 primary.
        // Exercise that side with explicit OP_MSG commands instead of downgrading it.
        using TcpClient client = new();
        await client.ConnectAsync("127.0.0.1", _proxy.ProxyPort, ct);
        NetworkStream stream = client.GetStream();
        BsonDocument hello = await CommandAsync(stream, "admin", new BsonDocument("isMaster", 1), ct);
        hello["minWireVersion"].ToInt32().Should().Be(6);
        hello["maxWireVersion"].ToInt32().Should().Be(6);
        BsonDocument primaryBuild = await CommandAsync(stream, "admin", new BsonDocument("buildInfo", 1), ct);
        primaryBuild["version"].AsString.Should().StartWith("3.6.");

        IMongoClient secondaryClient = _worker!.Services.GetRequiredService<IMongoClient>();
        BsonDocument secondaryBuild = await secondaryClient.GetDatabase("admin")
            .RunCommandAsync<BsonDocument>(new BsonDocument("buildInfo", 1), cancellationToken: ct);
        secondaryBuild["version"].AsString.Should().StartWith("5.0.");
        MongoServerAddress secondaryAddress = secondaryClient.Settings.Server;
        HelloProbeSnapshot secondaryProbe = await new TcpBackendHelloProber().ProbeAsync(
            secondaryAddress.Host, secondaryAddress.Port, useTls: false, tlsServerName: null,
            connectTimeout: TimeSpan.FromSeconds(5), saslSupportedMechs: null,
            maxMessageBytes: 48_000_000, cancellationToken: ct);
        secondaryProbe.MaxWireVersion.Should().Be(13);
        string database = $"cross_version_{Guid.NewGuid():N}";
        IMongoCollection<BsonDocument> target = secondaryClient.GetDatabase(database).GetCollection<BsonDocument>("docs");

        BsonDocument[] initial =
        [
            new() { ["_id"] = 1, ["value"] = "initial" },
            new() { ["_id"] = 2, ["value"] = "delete-me" },
        ];
        await CommandAsync(stream, database, new BsonDocument
        {
            ["insert"] = "docs",
            ["documents"] = new BsonArray(initial),
            ["writeConcern"] = new BsonDocument("w", 1),
        }, ct);
        await WaitForDocumentsAsync(stream, target, initial, ct);

        await CommandAsync(stream, database, new BsonDocument
        {
            ["update"] = "docs",
            ["updates"] = new BsonArray
            {
                new BsonDocument
                {
                    ["q"] = new BsonDocument("_id", 1),
                    ["u"] = new BsonDocument("$set", new BsonDocument("value", "updated")),
                },
            },
            ["writeConcern"] = new BsonDocument("w", 1),
        }, ct);
        await WaitForDocumentsAsync(stream, target,
            [new() { ["_id"] = 1, ["value"] = "updated" }, initial[1]], ct);

        await CommandAsync(stream, database, new BsonDocument
        {
            ["update"] = "docs",
            ["updates"] = new BsonArray
            {
                new BsonDocument
                {
                    ["q"] = new BsonDocument("_id", 1),
                    ["u"] = new BsonDocument { ["_id"] = 1, ["replacement"] = true },
                },
            },
            ["writeConcern"] = new BsonDocument("w", 1),
        }, ct);
        BsonDocument replacement = new() { ["_id"] = 1, ["replacement"] = true };
        await WaitForDocumentsAsync(stream, target, [replacement, initial[1]], ct);

        await CommandAsync(stream, database, new BsonDocument
        {
            ["delete"] = "docs",
            ["deletes"] = new BsonArray
            {
                new BsonDocument { ["q"] = new BsonDocument("_id", 2), ["limit"] = 1 },
            },
            ["writeConcern"] = new BsonDocument("w", 1),
        }, ct);
        await WaitForDocumentsAsync(stream, target, [replacement], ct);
    }

    private static async Task WaitForDocumentsAsync(
        NetworkStream stream,
        IMongoCollection<BsonDocument> target,
        BsonDocument[] expected,
        CancellationToken ct)
    {
        BsonDocument result = await CommandAsync(stream, target.Database.DatabaseNamespace.DatabaseName, new BsonDocument
        {
            ["find"] = "docs",
            ["filter"] = new BsonDocument(),
            ["sort"] = new BsonDocument("_id", 1),
        }, ct);
        result["cursor"]["firstBatch"].AsBsonArray.Should().Equal(expected.Cast<BsonValue>());

        List<BsonDocument> actual;
        do
        {
            actual = await target.Find(FilterDefinition<BsonDocument>.Empty)
                .Sort(Builders<BsonDocument>.Sort.Ascending("_id")).ToListAsync(ct);
            foreach (BsonDocument doc in actual)
            {
                doc.Contains("__dwp__").Should().BeTrue();
                doc.Remove("__dwp__");
            }
            if (actual.SequenceEqual(expected))
            {
                break;
            }
            await Task.Delay(50, ct);
        }
        while (true);
        actual.Should().Equal(expected);
    }

    private static async Task<BsonDocument> CommandAsync(
        NetworkStream stream, string database, BsonDocument command, CancellationToken ct)
    {
        command["$db"] = database;
        byte[] request = OpMsgFrameBuilder.Build(requestId: 1, responseTo: 0, command);
        await stream.WriteAsync(request, ct);
        byte[] headerBytes = new byte[MessageHeader.Size];
        await stream.ReadExactlyAsync(headerBytes, ct);
        MessageHeader header = MessageHeader.Parse(headerBytes);
        header.OpCode.Should().Be(OpCode.Msg);
        header.ResponseTo.Should().Be(1);
        header.MessageLength.Should().BeInRange(MessageHeader.Size, 48_000_000);
        byte[] payload = new byte[header.MessageLength - MessageHeader.Size];
        await stream.ReadExactlyAsync(payload, ct);
        OpMsgLayout layout = OpMsgParser.Parse(payload);
        BsonDocument reply = BsonSerializer.Deserialize<BsonDocument>(
            payload.AsSpan(layout.BodyDocumentOffset, layout.BodyDocumentLength).ToArray());
        reply["ok"].ToDouble().Should().Be(1, reply.ToJson());
        reply.Contains("writeErrors").Should().BeFalse(reply.ToJson());
        reply.Contains("writeConcernError").Should().BeFalse(reply.ToJson());
        return reply;
    }
}
