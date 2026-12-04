using System.Buffers.Binary;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Text;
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
    private IContainer? _authenticatedPrimary;
    private IContainer? _azurite;
    private IHost? _worker;
    private bool _legacyQuery;
    private bool _legacyReads;
    private string? _authenticationMechanism;
    private string? _primaryUsername;
    private string? _primaryPassword;
    private bool _useTls;

    public Task InitializeAsync() => Task.CompletedTask;

    private async Task StartAsync(string version, string? authenticationMechanism, bool useTls)
    {
        _authenticationMechanism = authenticationMechanism;
        bool authenticated = authenticationMechanism is not null;
        _useTls = useTls;
        string prefix = useTls ? "DWP_TEST_TLS_MONGO" : authenticated ? "DWP_TEST_AUTH_MONGO" : "DWP_TEST_MONGO";
        string primaryVariable = version == "5.0"
            ? prefix + "50_PRIMARY_URI"
            : $"{prefix}{version.Replace(".", string.Empty, StringComparison.Ordinal)}_URI";
        string secondaryVariable = prefix + "50_URI";
        string? primaryUri = Environment.GetEnvironmentVariable(primaryVariable);
        string? secondaryUri = Environment.GetEnvironmentVariable(secondaryVariable);
        string? connectionString = Environment.GetEnvironmentVariable("DWP_TEST_BLOB_CONNECTION_STRING");
        bool external = primaryUri is not null || secondaryUri is not null || connectionString is not null;
        if (useTls && !external)
        {
            throw new InvalidOperationException("TLS cases require preconfigured endpoints and a trusted test CA.");
        }
        if (external &&
            (string.IsNullOrWhiteSpace(primaryUri) || string.IsNullOrWhiteSpace(secondaryUri) ||
             string.IsNullOrWhiteSpace(connectionString)))
        {
            throw new InvalidOperationException(
                $"Set {primaryVariable}, {secondaryVariable} and DWP_TEST_BLOB_CONNECTION_STRING, or none.");
        }

        if (!external)
        {
            _secondary = new ContainerBuilder()
                .WithImage("mongo:5.0")
                .WithCommand(authenticated ? ["--auth"] : [])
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
            if (authenticated)
            {
                _authenticatedPrimary = new ContainerBuilder()
                    .WithImage($"mongo:{version}")
                    .WithCommand("--auth")
                    .WithPortBinding(27017, true)
                    .WithWaitStrategy(Wait.ForUnixContainer().UntilPortIsAvailable(27017))
                    .Build();
                await _authenticatedPrimary.StartAsync();
                primaryUri = await CreateTestUserAsync(_authenticatedPrimary, version);
                secondaryUri = await CreateTestUserAsync(_secondary, "5.0") + "&authMechanism=SCRAM-SHA-256";
            }
        }
        if (authenticated)
        {
            MongoUrl primaryUrl = new(primaryUri!);
            _primaryUsername = primaryUrl.Username;
            _primaryPassword = primaryUrl.Password;
            _primaryUsername.Should().NotBeNullOrWhiteSpace("authenticated primary URIs must include credentials");
            _primaryPassword.Should().NotBeNullOrWhiteSpace("authenticated primary URIs must include credentials");
            MongoUrl secondaryUrl = new(secondaryUri!);
            secondaryUrl.Username.Should().NotBeNullOrWhiteSpace("the worker must authenticate independently");
            secondaryUrl.Password.Should().NotBeNullOrWhiteSpace("the worker must authenticate independently");
            secondaryUri = new MongoUrlBuilder(secondaryUri)
            {
                AuthenticationMechanism = "SCRAM-SHA-256",
            }.ToString();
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
        if (useTls)
        {
            MongoUrl primaryUrl = new(primaryUri!);
            primaryUrl.UseTls.Should().BeTrue();
            new MongoUrl(secondaryUri!).UseTls.Should().BeTrue();
            config["Backends:PrimaryWrite:UseTls"] = "true";
            config["Backends:PrimaryWrite:TlsServerName"] = primaryUrl.Server.Host;
        }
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

    private static async Task<string> CreateTestUserAsync(IContainer container, string version)
    {
        string username = "dwp_" + Guid.NewGuid().ToString("N");
        string password = Convert.ToHexString(RandomNumberGenerator.GetBytes(24));
        BsonDocument user = new()
        {
            ["user"] = username,
            ["pwd"] = password,
            ["roles"] = new BsonArray { new BsonDocument { ["role"] = "root", ["db"] = "admin" } },
        };
        string shell = version is "7" or "8.0" ? "mongosh" : "mongo";
        ExecResult result = await container.ExecAsync(
            [shell, "--quiet", "admin", "--eval", $"db.createUser({user.ToJson()})"]);
        result.ExitCode.Should().Be(0, "test users must be created via the container's localhost exception");
        return $"mongodb://{username}:{password}@{container.Hostname}:{container.GetMappedPublicPort(27017)}/" +
            "?directConnection=true&authSource=admin";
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
                    try
                    {
                        if (_authenticatedPrimary is not null)
                        {
                            await _authenticatedPrimary.DisposeAsync();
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
    }

    [Theory]
    [InlineData("2.6")]
    [InlineData("3.0")]
    [InlineData("3.2")]
    [InlineData("3.4")]
    public async Task Legacy_primary_works_without_dual_writes(string version)
    {
        _legacyQuery = true;
        _legacyReads = version is "2.6" or "3.0";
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
        BsonDocument[] found = await FindDocumentsAsync(stream, database, timeout.Token);
        found.Should().Equal(doc);

        byte[] malformedGetMore = BuildGetMore(database, 42);
        malformedGetMore[MessageHeader.Size] = 1;
        await stream.WriteAsync(malformedGetMore, timeout.Token);
        (long _, int flags, BsonDocument[] errors) = await ReadLegacyReplyAsync(stream, timeout.Token);
        (flags & 2).Should().Be(2);
        errors.Should().ContainSingle().Which["code"].ToInt32().Should().Be(MongoErrorCode.FailedToParse);
        await CommandAsync(stream, "admin", new BsonDocument("ping", 1), timeout.Token);

        // A malformed no-reply opcode closes the connection instead of injecting a reply.
        await stream.WriteAsync(BuildLegacyFrame(OpCode.KillCursors, new byte[8]), timeout.Token);
        byte[] unexpected = new byte[1];
        (await stream.ReadAsync(unexpected, timeout.Token)).Should().Be(0);
    }

    [Theory]
    [InlineData("2.6", 2, true)]
    [InlineData("3.0", 3, true)]
    [InlineData("3.2", 4, true)]
    [InlineData("3.4", 5, true)]
    [InlineData("3.6", 6, true)]
    [InlineData("3.6", 6, false)]
    [InlineData("5.0", 13, false)]
    [InlineData("7", 21, false)]
    [InlineData("8.0", 25, false)]
    public Task Primary_probes_and_mirrors_CRUD_to_Mongo50(string version, int wireVersion, bool legacyQuery)
        => VerifyPrimaryAndMirrorAsync(version, wireVersion, legacyQuery, authenticationMechanism: null);

    [Theory]
    [InlineData("2.6", 2, true, "MONGODB-CR")]
    [InlineData("3.0", 3, true, "SCRAM-SHA-1")]
    [InlineData("3.2", 4, true, "SCRAM-SHA-1")]
    [InlineData("3.4", 5, true, "SCRAM-SHA-1")]
    [InlineData("3.6", 6, true, "SCRAM-SHA-1")]
    [InlineData("3.6", 6, false, "SCRAM-SHA-1")]
    [InlineData("5.0", 13, false, "SCRAM-SHA-256")]
    [InlineData("7", 21, false, "SCRAM-SHA-256")]
    [InlineData("8.0", 25, false, "SCRAM-SHA-256")]
    public Task Authenticated_primary_and_worker_mirror_CRUD_to_Mongo50(
        string version, int wireVersion, bool legacyQuery, string authenticationMechanism)
        => VerifyPrimaryAndMirrorAsync(version, wireVersion, legacyQuery, authenticationMechanism);

    [TlsTheory]
    [InlineData("3.6", 6, true, "SCRAM-SHA-1")]
    [InlineData("3.6", 6, false, "SCRAM-SHA-1")]
    [InlineData("5.0", 13, false, "SCRAM-SHA-256")]
    [InlineData("7", 21, false, "SCRAM-SHA-256")]
    [InlineData("8.0", 25, false, "SCRAM-SHA-256")]
    public Task Tls_authenticated_primary_and_worker_mirror_CRUD_to_Mongo50(
        string version, int wireVersion, bool legacyQuery, string authenticationMechanism)
        => VerifyPrimaryAndMirrorAsync(version, wireVersion, legacyQuery, authenticationMechanism, useTls: true);

    [TlsTheory(requiresLegacyCipherProfile: true)]
    [InlineData("3.0", 3, true, "SCRAM-SHA-1")]
    [InlineData("3.2", 4, true, "SCRAM-SHA-1")]
    [InlineData("3.4", 5, true, "SCRAM-SHA-1")]
    public Task Legacy_tls_authenticated_primary_and_worker_mirror_CRUD_to_Mongo50(
        string version, int wireVersion, bool legacyQuery, string authenticationMechanism)
        => VerifyPrimaryAndMirrorAsync(version, wireVersion, legacyQuery, authenticationMechanism, useTls: true);

    private async Task VerifyPrimaryAndMirrorAsync(
        string version, int wireVersion, bool legacyQuery, string? authenticationMechanism, bool useTls = false)
    {
        _legacyQuery = legacyQuery;
        _legacyReads = version is "2.6" or "3.0";
        await StartAsync(version, authenticationMechanism, useTls);
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(90));
        CancellationToken ct = timeout.Token;
        MongoUrl primaryUrl = new(_proxy.BackendConnectionString);
        HelloProbeSnapshot primaryProbe = await new TcpBackendHelloProber().ProbeAsync(
            primaryUrl.Server.Host, primaryUrl.Server.Port, useTls, tlsServerName: primaryUrl.Server.Host,
            connectTimeout: TimeSpan.FromSeconds(5), saslSupportedMechs: HelloProbeRequestBuilder.DefaultSaslSupportedMechs,
            maxMessageBytes: 48_000_000, cancellationToken: ct);
        primaryProbe.MaxWireVersion.Should().Be(wireVersion);
        if (useTls)
        {
            using TcpClient primaryConnection = new();
            await primaryConnection.ConnectAsync(primaryUrl.Server.Host, primaryUrl.Server.Port, ct);
            await using Stream primaryStream = await OpenBackendStreamAsync(primaryConnection, primaryUrl.Server.Host, ct);
            Func<Task> mismatch = async () =>
            {
                await using PrimaryConnection connection = await PrimaryConnection.DialAsync(
                    primaryUrl.Server.Host, primaryUrl.Server.Port, useTls: true,
                    serverName: "wrong-name.invalid", connectTimeout: TimeSpan.FromSeconds(5),
                    cancellationToken: ct);
            };
            await mismatch.Should().ThrowAsync<AuthenticationException>("hostname validation must remain enabled");
        }
        IBackendCapabilitiesProvider capabilities = _proxy.Services.GetRequiredService<IBackendCapabilitiesProvider>();
        int advertisedWireVersion = Math.Min(wireVersion, BackendCapabilities.ProxySupportedMaxWireVersion);
        while (capabilities.Current.MaxWireVersion != advertisedWireVersion)
        {
            await Task.Delay(50, ct);
        }
        capabilities.Current.MinWireVersion.Should().Be(2);

        // The worker's current driver does not support these older primaries.
        // Exercise their negotiated wire protocol without downgrading the worker.
        using TcpClient client = new();
        await client.ConnectAsync("127.0.0.1", _proxy.ProxyPort, ct);
        NetworkStream stream = client.GetStream();
        BsonDocument hello = await CommandAsync(stream, "admin", new BsonDocument("isMaster", 1), ct);
        hello["minWireVersion"].ToInt32().Should().Be(2);
        hello["maxWireVersion"].ToInt32().Should().Be(advertisedWireVersion);
        string database = $"cross_version_{Guid.NewGuid():N}";
        if (_authenticationMechanism is not null)
        {
            await AssertAuthenticationRequiredAsync(stream, database, ct);
            await AssertWrongPasswordAsync(_proxy.ProxyConnectionString,
                _primaryUsername!, _primaryPassword!, _authenticationMechanism, ct);
            bool authenticated = await MongoWireAuthentication.AuthenticateAsync(
                command => CommandAsync(stream, "admin", command, ct, assertSuccess: false),
                _authenticationMechanism, _primaryUsername!, _primaryPassword!);
            authenticated.Should().BeTrue("the primary must authenticate through the proxy");
        }
        BsonDocument primaryBuild = await CommandAsync(stream, "admin", new BsonDocument("buildInfo", 1), ct);
        primaryBuild["version"].AsString.Should().StartWith(version + ".");

        IMongoClient secondaryClient = _worker!.Services.GetRequiredService<IMongoClient>();
        BsonDocument secondaryBuild = await secondaryClient.GetDatabase("admin")
            .RunCommandAsync<BsonDocument>(new BsonDocument("buildInfo", 1), cancellationToken: ct);
        secondaryBuild["version"].AsString.Should().StartWith("5.0.");
        MongoServerAddress secondaryAddress = secondaryClient.Settings.Server;
        HelloProbeSnapshot secondaryProbe = await new TcpBackendHelloProber().ProbeAsync(
            secondaryAddress.Host, secondaryAddress.Port, useTls, tlsServerName: secondaryAddress.Host,
            connectTimeout: TimeSpan.FromSeconds(5), saslSupportedMechs: null,
            maxMessageBytes: 48_000_000, cancellationToken: ct);
        secondaryProbe.MaxWireVersion.Should().Be(13);
        secondaryClient.Settings.UseTls.Should().Be(useTls);
        secondaryClient.Settings.AllowInsecureTls.Should().BeFalse();
        if (_authenticationMechanism is not null)
        {
            // Read the actual worker credential, including for automatically provisioned containers.
            MongoCredential credential = secondaryClient.Settings.Credential;
            credential.Should().NotBeNull();
            credential.Mechanism.Should().Be("SCRAM-SHA-256");
            using TcpClient targetConnection = new();
            await targetConnection.ConnectAsync(secondaryAddress.Host, secondaryAddress.Port, ct);
            await using Stream targetStream = await OpenBackendStreamAsync(targetConnection, secondaryAddress.Host, ct);
            await AssertAuthenticationRequiredAsync(targetStream, database, ct);
            await AssertWrongPasswordAsync(
                $"mongodb://{secondaryAddress.Host}:{secondaryAddress.Port}/?directConnection=true",
                credential.Username, Guid.NewGuid().ToString("N"), "SCRAM-SHA-256", ct, useTls);
        }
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
            new() { ["_id"] = 10, ["value"] = "cursor-tail" },
        ];
        await CommandAsync(stream, database, new BsonDocument
        {
            ["insert"] = "docs",
            ["documents"] = new BsonArray(initial),
            ["writeConcern"] = new BsonDocument("w", 1),
        }, ct);
        await WaitForDocumentsAsync(stream, target, initial, ct);

        if (wireVersion <= 13)
        {
            await VerifyLegacyReadsAsync(stream, database, initial, ct);
        }
        if (!_legacyReads)
        {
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
            nextPage["cursor"]["nextBatch"].AsBsonArray.Should().Equal(initial[1], initial[2]);
        }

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
            [new() { ["_id"] = 1, ["value"] = "updated" }, initial[1], initial[2]], ct);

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
        await WaitForDocumentsAsync(stream, target, [replacement, initial[1], initial[2]], ct);

        await CommandAsync(stream, database, new BsonDocument
        {
            ["delete"] = "docs",
            ["deletes"] = new BsonArray
            {
                new BsonDocument { ["q"] = new BsonDocument("_id", 2), ["limit"] = 1 },
            },
            ["writeConcern"] = new BsonDocument("w", 1),
        }, ct);
        await WaitForDocumentsAsync(stream, target, [replacement, initial[2]], ct);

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
            [replacement, new() { ["_id"] = 3, ["partialSuccess"] = true }, initial[2]], ct);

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
            [replacement, new() { ["_id"] = 3, ["partialSuccess"] = true }, new("_id", 4), initial[2]], ct);
    }

    private async Task AssertAuthenticationRequiredAsync(Stream stream, string database, CancellationToken ct)
    {
        BsonDocument denied = await CommandAsync(stream, database, new BsonDocument
        {
            ["insert"] = "docs",
            ["documents"] = new BsonArray { new BsonDocument("_id", "must-not-be-written") },
            ["writeConcern"] = new BsonDocument("w", 1),
        }, ct, assertSuccess: false);
        denied["ok"].ToDouble().Should().Be(0);
        denied["code"].ToInt32().Should().Be(13, "both servers must enforce authorization");
    }

    private async Task AssertWrongPasswordAsync(
        string uri, string username, string password, string mechanism, CancellationToken ct, bool useTls = false)
    {
        MongoUrl url = new(uri);
        using TcpClient connection = new();
        await connection.ConnectAsync(url.Server.Host, url.Server.Port, ct);
        await using Stream stream = useTls
            ? await OpenBackendStreamAsync(connection, url.Server.Host, ct)
            : connection.GetStream();
        bool authenticated = await MongoWireAuthentication.AuthenticateAsync(
            command => CommandAsync(stream, "admin", command, ct, assertSuccess: false),
            mechanism, username, password + "-incorrect");
        authenticated.Should().BeFalse("bad credentials must not authenticate");
    }

    private async Task<Stream> OpenBackendStreamAsync(TcpClient connection, string host, CancellationToken ct)
    {
        if (!_useTls)
        {
            return connection.GetStream();
        }
        SslStream stream = new(connection.GetStream());
        try
        {
            await stream.AuthenticateAsClientAsync(new SslClientAuthenticationOptions { TargetHost = host }, ct);
            stream.SslProtocol.Should().BeOneOf(SslProtocols.Tls12, SslProtocols.Tls13);
            return stream;
        }
        catch
        {
            await stream.DisposeAsync();
            throw;
        }
    }

    private async Task WaitForDocumentsAsync(
        Stream stream,
        IMongoCollection<BsonDocument> target,
        BsonDocument[] expected,
        CancellationToken ct)
    {
        BsonDocument[] result = await FindDocumentsAsync(stream, target.Database.DatabaseNamespace.DatabaseName, ct);
        result.Should().Equal(expected);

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

    private async Task<BsonDocument[]> FindDocumentsAsync(Stream stream, string database, CancellationToken ct)
    {
        if (_legacyReads)
        {
            await stream.WriteAsync(BuildCollectionQuery(database, -100), ct);
            (long cursor, int flags, BsonDocument[] documents) = await ReadLegacyReplyAsync(stream, ct);
            cursor.Should().Be(0);
            (flags & 3).Should().Be(0);
            return documents;
        }
        BsonDocument reply = await CommandAsync(stream, database, new BsonDocument
        {
            ["find"] = "docs",
            ["filter"] = new BsonDocument(),
            ["sort"] = new BsonDocument("_id", 1),
        }, ct);
        return reply["cursor"]["firstBatch"].AsBsonArray.Select(doc => doc.AsBsonDocument).ToArray();
    }

    private async Task VerifyLegacyReadsAsync(
        Stream stream, string database, BsonDocument[] expected, CancellationToken ct)
    {
        // Legacy numberToReturn=1 closes the cursor; use a two-document batch.
        await stream.WriteAsync(BuildCollectionQuery(database, 2), ct);
        (long cursor, int flags, BsonDocument[] first) = await ReadLegacyReplyAsync(stream, ct);
        cursor.Should().NotBe(0);
        (flags & 3).Should().Be(0);
        first.Should().Equal(expected.Take(2));
        await stream.WriteAsync(BuildGetMore(database, cursor), ct);
        (long _, int nextFlags, BsonDocument[] next) = await ReadLegacyReplyAsync(stream, ct);
        (nextFlags & 3).Should().Be(0);
        next.Should().Equal(expected.Skip(2));

        await stream.WriteAsync(BuildCollectionQuery(database, 2), ct);
        (long killedCursor, int _, BsonDocument[] _) = await ReadLegacyReplyAsync(stream, ct);
        killedCursor.Should().NotBe(0);
        byte[] kill = new byte[16];
        BinaryPrimitives.WriteInt32LittleEndian(kill.AsSpan(4), 1);
        BinaryPrimitives.WriteInt64LittleEndian(kill.AsSpan(8), killedCursor);
        await stream.WriteAsync(BuildLegacyFrame(OpCode.KillCursors, kill), ct);
        // OP_KILL_CURSORS has no reply. A following command must remain synchronized.
        await CommandAsync(stream, "admin", new BsonDocument("ping", 1), ct);
        await stream.WriteAsync(BuildGetMore(database, killedCursor), ct);
        (long missingCursor, int missingFlags, BsonDocument[] missing) = await ReadLegacyReplyAsync(stream, ct);
        missingCursor.Should().Be(0);
        (missingFlags & 1).Should().Be(1);
        missing.Should().BeEmpty();

        byte[] exhaust = BuildCollectionQuery(database, 1);
        BinaryPrimitives.WriteInt32LittleEndian(exhaust.AsSpan(MessageHeader.Size), 64);
        await stream.WriteAsync(exhaust, ct);
        (long _, int errorFlags, BsonDocument[] errors) = await ReadLegacyReplyAsync(stream, ct);
        (errorFlags & 2).Should().Be(2);
        errors.Should().ContainSingle().Which["code"].ToInt32().Should().Be(MongoErrorCode.FailedToParse);
        await CommandAsync(stream, "admin", new BsonDocument("ping", 1), ct);
    }

    private static byte[] BuildCollectionQuery(string database, int count)
    {
        byte[] ns = Encoding.UTF8.GetBytes(database + ".docs\0");
        byte[] query = new BsonDocument
        {
            ["$query"] = new BsonDocument(),
            ["$orderby"] = new BsonDocument("_id", 1),
        }.ToBson();
        byte[] payload = new byte[12 + ns.Length + query.Length];
        ns.CopyTo(payload, 4);
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(8 + ns.Length), count);
        query.CopyTo(payload, 12 + ns.Length);
        return BuildLegacyFrame(OpCode.Query, payload);
    }

    private static byte[] BuildGetMore(string database, long cursor)
    {
        byte[] ns = Encoding.UTF8.GetBytes(database + ".docs\0");
        byte[] payload = new byte[16 + ns.Length];
        ns.CopyTo(payload, 4);
        BinaryPrimitives.WriteInt64LittleEndian(payload.AsSpan(8 + ns.Length), cursor);
        return BuildLegacyFrame(OpCode.GetMore, payload);
    }

    private static byte[] BuildLegacyFrame(OpCode opcode, byte[] payload)
    {
        byte[] frame = new byte[MessageHeader.Size + payload.Length];
        new MessageHeader(frame.Length, 1, 0, opcode).WriteTo(frame);
        payload.CopyTo(frame, MessageHeader.Size);
        return frame;
    }

    private static async Task<(long Cursor, int Flags, BsonDocument[] Documents)> ReadLegacyReplyAsync(
        Stream stream, CancellationToken ct)
    {
        byte[] headerBytes = new byte[MessageHeader.Size];
        await stream.ReadExactlyAsync(headerBytes, ct);
        MessageHeader header = MessageHeader.Parse(headerBytes);
        header.OpCode.Should().Be(OpCode.Reply);
        header.ResponseTo.Should().Be(1);
        header.MessageLength.Should().BeInRange(MessageHeader.Size + 20, 48_000_000);
        byte[] payload = new byte[header.MessageLength - MessageHeader.Size];
        await stream.ReadExactlyAsync(payload, ct);
        int flags = BinaryPrimitives.ReadInt32LittleEndian(payload);
        long cursor = BinaryPrimitives.ReadInt64LittleEndian(payload.AsSpan(4));
        int count = BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(16));
        count.Should().BeGreaterThanOrEqualTo(0);
        List<BsonDocument> documents = [];
        int offset = 20;
        for (int i = 0; i < count; i++)
        {
            int length = BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(offset));
            documents.Add(BsonSerializer.Deserialize<BsonDocument>(payload.AsSpan(offset, length).ToArray()));
            offset += length;
        }
        offset.Should().Be(payload.Length);
        return (cursor, flags, documents.ToArray());
    }

    private async Task<BsonDocument> CommandAsync(
        Stream stream, string database, BsonDocument command, CancellationToken ct, bool assertSuccess = true)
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
