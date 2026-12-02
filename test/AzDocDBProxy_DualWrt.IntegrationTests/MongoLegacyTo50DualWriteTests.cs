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
public sealed class MongoLegacyTo50DualWriteTests : IAsyncLifetime, IAsyncDisposable
{
    private readonly ProxyFixture _proxy = new();
    private IContainer? _secondary;
    private IContainer? _azurite;
    private IHost? _worker;
    private bool _legacyQuery;

    public Task InitializeAsync() => Task.CompletedTask;

    private async Task StartAsync(string version)
    {
        string primaryVariable = $"DWP_TEST_MONGO{version.Replace(".", string.Empty, StringComparison.Ordinal)}_URI";
        string? primaryUri = Environment.GetEnvironmentVariable(primaryVariable);
        string? secondaryUri = Environment.GetEnvironmentVariable("DWP_TEST_MONGO50_URI");
        string? connectionString = Environment.GetEnvironmentVariable("DWP_TEST_BLOB_CONNECTION_STRING");
        bool external = primaryUri is not null || secondaryUri is not null || connectionString is not null;
        if (external &&
            (string.IsNullOrWhiteSpace(primaryUri) || string.IsNullOrWhiteSpace(secondaryUri) ||
             string.IsNullOrWhiteSpace(connectionString)))
        {
            throw new InvalidOperationException(
                $"Set {primaryVariable}, DWP_TEST_MONGO50_URI and DWP_TEST_BLOB_CONNECTION_STRING, or none.");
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
            ["BlobMirror:ContainerName"] = $"legacy-{Guid.NewGuid():N}",
            ["BlobMirror:ReplicaId"] = "legacy",
            ["BlobMirror:LaneCount"] = "1",
            ["BlobMirror:BatchSize"] = "1",
            ["BlobMirror:FlushIntervalMs"] = "25",
            ["BlobMirror:ReaderPollIntervalMs"] = "50",
            ["BlobMirror:JanitorIntervalSeconds"] = "1",
            ["BlobMirror:LeaseDurationSeconds"] = "15",
            ["Backends:ProbeIntervalMs"] = "1000",
            ["Wire:SecondaryWriteConcernEnabled"] = "true",
            ["Wire:SecondaryWriteConcernTimeoutMs"] = "100",
        };
        await _proxy.StartAsync(config, mongoImage: $"mongo:{version}", backendConnectionString: primaryUri);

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

    [Theory]
    [InlineData("3.2")]
    [InlineData("3.4")]
    public async Task Legacy_primary_works_without_dual_writes(string version)
    {
        _legacyQuery = true;
        string variable = $"DWP_TEST_MONGO{version.Replace(".", string.Empty, StringComparison.Ordinal)}_URI";
        await _proxy.StartAsync(
            new Dictionary<string, string?> { ["BlobMirror:Enabled"] = "false" },
            mongoImage: $"mongo:{version}",
            backendConnectionString: Environment.GetEnvironmentVariable(variable));
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(15));
        using TcpClient client = new();
        await client.ConnectAsync("127.0.0.1", _proxy.ProxyPort, timeout.Token);
        NetworkStream stream = client.GetStream();
        string database = $"legacy_passthrough_{Guid.NewGuid():N}";
        await CommandAsync(stream, "admin", new BsonDocument("isMaster", 1), timeout.Token);
        BsonDocument doc = new("_id", 1);
        await CommandAsync(stream, database, new BsonDocument
        {
            ["insert"] = "docs",
            ["documents"] = new BsonArray { doc },
            ["writeConcern"] = new BsonDocument("w", 1),
        }, timeout.Token);
        BsonDocument found = await CommandAsync(stream, database, new BsonDocument
        {
            ["find"] = "docs",
            ["filter"] = new BsonDocument("_id", 1),
        }, timeout.Token);
        found["cursor"]["firstBatch"].AsBsonArray.Should().Equal(doc);
    }

    [Theory]
    [InlineData("3.2", 4, true)]
    [InlineData("3.4", 5, true)]
    [InlineData("3.6", 6, true)]
    [InlineData("3.6", 6, false)]
    public async Task Primary_probes_and_mirrors_CRUD_to_Mongo50(string version, int wireVersion, bool legacyQuery)
    {
        _legacyQuery = legacyQuery;
        await StartAsync(version);
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(90));
        CancellationToken ct = timeout.Token;
        MongoUrl primaryUrl = new(_proxy.BackendConnectionString);
        HelloProbeSnapshot primaryProbe = await new TcpBackendHelloProber().ProbeAsync(
            primaryUrl.Server.Host, primaryUrl.Server.Port, useTls: false, tlsServerName: null,
            connectTimeout: TimeSpan.FromSeconds(5), saslSupportedMechs: HelloProbeRequestBuilder.DefaultSaslSupportedMechs,
            maxMessageBytes: 48_000_000, cancellationToken: ct);
        primaryProbe.MaxWireVersion.Should().Be(wireVersion);
        IBackendCapabilitiesProvider capabilities = _proxy.Services.GetRequiredService<IBackendCapabilitiesProvider>();
        while (capabilities.Current.MaxWireVersion != wireVersion)
        {
            await Task.Delay(50, ct);
        }
        capabilities.Current.MinWireVersion.Should().Be(4);

        // The worker's current driver does not support these older primaries.
        // Exercise their negotiated wire protocol without downgrading the worker.
        using TcpClient client = new();
        await client.ConnectAsync("127.0.0.1", _proxy.ProxyPort, ct);
        NetworkStream stream = client.GetStream();
        BsonDocument hello = await CommandAsync(stream, "admin", new BsonDocument("isMaster", 1), ct);
        hello["minWireVersion"].ToInt32().Should().Be(4);
        hello["maxWireVersion"].ToInt32().Should().Be(wireVersion);
        BsonDocument primaryBuild = await CommandAsync(stream, "admin", new BsonDocument("buildInfo", 1), ct);
        primaryBuild["version"].AsString.Should().StartWith(version + ".");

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

        BsonDocument rejected = await CommandAsync(stream, database,
            new BsonDocument("unsupportedCompatibilityTestCommand", 1), ct, assertSuccess: false);
        rejected["ok"].ToDouble().Should().Be(0);
        if (legacyQuery)
        {
            BsonDocument unacknowledged = await CommandAsync(stream, database, new BsonDocument
            {
                ["insert"] = "docs",
                ["documents"] = new BsonArray { new BsonDocument("_id", 99) },
                ["writeConcern"] = new BsonDocument("w", 0),
            }, ct, assertSuccess: false);
            unacknowledged["ok"].ToDouble().Should().Be(0);
        }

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

        BsonDocument page = await CommandAsync(stream, database, new BsonDocument
        {
            ["find"] = "docs",
            ["filter"] = new BsonDocument(),
            ["sort"] = new BsonDocument("_id", 1),
            ["batchSize"] = 1,
        }, ct);
        long cursor = page["cursor"]["id"].ToInt64();
        cursor.Should().NotBe(0);
        BsonDocument nextPage = await CommandAsync(stream, database, new BsonDocument
        {
            ["getMore"] = cursor,
            ["collection"] = "docs",
        }, ct);
        nextPage["cursor"]["nextBatch"].AsBsonArray.Should().Equal(initial[1]);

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

        BsonDocument partial = await CommandAsync(stream, database, new BsonDocument
        {
            ["insert"] = "docs",
            ["ordered"] = false,
            ["documents"] = new BsonArray
            {
                new BsonDocument { ["_id"] = 1, ["shouldNotMirror"] = true },
                new BsonDocument { ["_id"] = 3, ["partialSuccess"] = true },
            },
            ["writeConcern"] = new BsonDocument("w", 1),
        }, ct, assertSuccess: false);
        partial["ok"].ToDouble().Should().Be(1);
        partial["writeErrors"].AsBsonArray.Should().HaveCount(1);
        partial["writeErrors"][0]["index"].AsInt32.Should().Be(0);
        await WaitForDocumentsAsync(stream, target,
            [replacement, new() { ["_id"] = 3, ["partialSuccess"] = true }], ct);

        // Blob sinks do not complete durability trackers. Preserve the existing
        // explicit timeout, but ensure the rewritten primary write and legacy error framing work.
        BsonDocument syncFailure = await CommandAsync(stream, database, new BsonDocument
        {
            ["insert"] = "docs",
            ["documents"] = new BsonArray { new BsonDocument("_id", 4) },
            ["writeConcern"] = new BsonDocument("w", "secondary"),
        }, ct, assertSuccess: false);
        syncFailure["ok"].ToDouble().Should().Be(0);
        syncFailure["code"].AsInt32.Should().Be(134);
        await WaitForDocumentsAsync(stream, target,
            [replacement, new() { ["_id"] = 3, ["partialSuccess"] = true }, new("_id", 4)], ct);
    }

    private async Task WaitForDocumentsAsync(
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

    private async Task<BsonDocument> CommandAsync(
        NetworkStream stream, string database, BsonDocument command, CancellationToken ct, bool assertSuccess = true)
    {
        byte[] request;
        if (_legacyQuery)
        {
            BsonDocument query = command.Contains("update")
                ? new BsonDocument { ["$query"] = command, ["$readPreference"] = new BsonDocument("mode", "primary") }
                : command;
            request = LegacyCommandCodec.BuildQuery(1, database, query);
        }
        else
        {
            command["$db"] = database;
            request = OpMsgFrameBuilder.Build(requestId: 1, responseTo: 0, command);
        }
        await stream.WriteAsync(request, ct);
        byte[] headerBytes = new byte[MessageHeader.Size];
        await stream.ReadExactlyAsync(headerBytes, ct);
        MessageHeader header = MessageHeader.Parse(headerBytes);
        header.OpCode.Should().Be(_legacyQuery ? OpCode.Reply : OpCode.Msg);
        header.ResponseTo.Should().Be(1);
        header.MessageLength.Should().BeInRange(MessageHeader.Size, 48_000_000);
        byte[] payload = new byte[header.MessageLength - MessageHeader.Size];
        await stream.ReadExactlyAsync(payload, ct);
        BsonDocument reply;
        if (_legacyQuery)
        {
            reply = LegacyCommandCodec.ReadReplyBody([.. headerBytes, .. payload]);
        }
        else
        {
            OpMsgLayout layout = OpMsgParser.Parse(payload);
            reply = BsonSerializer.Deserialize<BsonDocument>(
                payload.AsSpan(layout.BodyDocumentOffset, layout.BodyDocumentLength).ToArray());
        }
        if (assertSuccess)
        {
            reply["ok"].ToDouble().Should().Be(1, reply.ToJson());
            reply.Contains("writeErrors").Should().BeFalse(reply.ToJson());
            reply.Contains("writeConcernError").Should().BeFalse(reply.ToJson());
        }
        return reply;
    }
}
