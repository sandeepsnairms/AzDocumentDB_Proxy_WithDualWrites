using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using AzDocDBProxy_DualWrt.Core.Backend;
using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Core.Wire;
using AzDocDBProxy_DualWrt.Mirror;
using AzDocDBProxy_DualWrt.Session;
using AzDocDBProxy_DualWrt.UnitTests.Backend;
using AzDocDBProxy_DualWrt.UnitTests.Wire;
using FluentAssertions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Session;

/// <summary>
/// PLAN.md Phase 4 coverage: opt-in synchronous mirror durability via
/// <c>writeConcern.w == "secondary"</c>.
///
/// Each test drives a real <see cref="SessionLoop"/> against a <see cref="FakePrimary"/>,
/// captures the exact bytes the primary received (so we can prove the
/// <c>writeConcern.w</c> rewrite happened), and the exact bytes the client received
/// (so we can prove the synthesized <c>{ok:0, code:134}</c> path triggers on
/// unavailable / timeout). A <see cref="TrackerCapturingSink"/> resolves the
/// <see cref="MirrorDurabilityTracker"/> per envelope according to a configurable
/// behavior, so we exercise SB-acked / spill-committed / unavailable / never-marked
/// (timeout) paths without standing up real Service Bus.
/// </summary>
public class SecondaryWriteConcernTests
{
    [Fact]
    public async Task OptIn_when_all_envelopes_SbAcked_forwards_primary_reply_and_rewrites_w_to_1()
    {
        byte[] reply = BuildInsertReply(responseTo: 42, ok: true);

        using TestHarness h = await TestHarness.StartAsync(
            reply,
            sinkBehavior: TrackerBehavior.MarkServiceBusAcked);

        byte[] insertFrame = BuildInsertFrame(
            requestId: 42,
            db: "shop",
            coll: "orders",
            id: new ObjectId("507f1f77bcf86cd799439011"),
            writeConcernW: "secondary");

        byte[] clientReply = await h.RoundTripAsync(insertFrame);

        // Primary must have received w:1 (rewritten), NOT "secondary" (which it would reject).
        byte[] primaryGot = await h.PrimaryReceived;
        BsonDocument primaryBody = ExtractOpMsgBody(primaryGot);
        primaryBody["writeConcern"].AsBsonDocument["w"].AsInt32.Should().Be(1,
            "the proxy must rewrite w:'secondary' to w:1 before forwarding so DocumentDB/Mongo accept the write");

        // Client must have received the primary's reply verbatim (ok=1).
        BsonDocument clientBody = ExtractOpMsgBody(clientReply);
        clientBody["ok"].ToDouble().Should().Be(1.0, "all trackers marked SB-acked → primary reply is forwarded");
        h.Sink.EnqueuedEnvelopes.Should().HaveCount(1);
    }

    [Fact]
    public async Task OptIn_when_spill_committed_forwards_primary_reply()
    {
        byte[] reply = BuildInsertReply(responseTo: 7, ok: true);

        using TestHarness h = await TestHarness.StartAsync(
            reply,
            sinkBehavior: TrackerBehavior.MarkSpillCommitted);

        byte[] frame = BuildInsertFrame(
            requestId: 7,
            db: "shop",
            coll: "orders",
            id: new ObjectId("507f1f77bcf86cd799439012"),
            writeConcernW: "secondary");

        byte[] clientReply = await h.RoundTripAsync(frame);

        BsonDocument body = ExtractOpMsgBody(clientReply);
        body["ok"].ToDouble().Should().Be(1.0,
            "spill commit is the overflow durability guarantee — client must see success");
    }

    [Fact]
    public async Task OptIn_when_any_tracker_marks_Unavailable_synthesizes_WriteConcernFailed()
    {
        byte[] reply = BuildInsertReply(responseTo: 13, ok: true);

        ListLogger<SessionLoop> logger = new();
        using TestHarness h = await TestHarness.StartAsync(
            reply,
            sinkBehavior: TrackerBehavior.MarkUnavailable,
            customLogger: logger);

        byte[] frame = BuildInsertFrame(
            requestId: 13,
            db: "shop",
            coll: "orders",
            id: new ObjectId("507f1f77bcf86cd799439013"),
            writeConcernW: "secondary");

        byte[] clientReply = await h.RoundTripAsync(frame);

        BsonDocument body = ExtractOpMsgBody(clientReply);
        body["ok"].ToDouble().Should().Be(0.0, "Unavailable tracker → ok=0");
        body["code"].AsInt32.Should().Be(134, "Mongo WriteConcernFailed code");
        body["codeName"].AsString.Should().Be("WriteConcernFailed");
        body["errmsg"].AsString.Should().Contain("mirror durability unavailable");

        // EventId 2013 = LogSyncAckUnavailable.
        logger.Entries.Should().Contain(e => e.EventId.Id == 2013 && e.Level == LogLevel.Warning);
    }

    [Fact]
    public async Task OptIn_when_tracker_never_marks_times_out_with_WriteConcernFailed()
    {
        byte[] reply = BuildInsertReply(responseTo: 21, ok: true);

        ListLogger<SessionLoop> logger = new();
        WireOptions wire = new()
        {
            SecondaryWriteConcernEnabled = true,
            SecondaryWriteConcernTimeoutMs = 150, // tight enough to keep the test fast
        };

        using TestHarness h = await TestHarness.StartAsync(
            reply,
            sinkBehavior: TrackerBehavior.NeverMark,
            wireOverride: wire,
            customLogger: logger);

        byte[] frame = BuildInsertFrame(
            requestId: 21,
            db: "shop",
            coll: "orders",
            id: new ObjectId("507f1f77bcf86cd799439014"),
            writeConcernW: "secondary");

        byte[] clientReply = await h.RoundTripAsync(frame);

        BsonDocument body = ExtractOpMsgBody(clientReply);
        body["ok"].ToDouble().Should().Be(0.0);
        body["code"].AsInt32.Should().Be(134);

        // EventId 2014 = LogSyncAckTimeout.
        logger.Entries.Should().Contain(e => e.EventId.Id == 2014 && e.Level == LogLevel.Warning);
    }

    [Fact]
    public async Task NoOptIn_uses_async_path_and_does_not_rewrite_body()
    {
        byte[] reply = BuildInsertReply(responseTo: 33, ok: true);

        using TestHarness h = await TestHarness.StartAsync(
            reply,
            // Async path won't await the tracker, so any behavior is fine. Mark-acked keeps
            // the background tail healthy for clean shutdown.
            sinkBehavior: TrackerBehavior.MarkServiceBusAcked);

        // No writeConcern field at all → SessionLoop must NOT enter the sync-ack branch.
        byte[] frame = BuildInsertFrame(
            requestId: 33,
            db: "shop",
            coll: "orders",
            id: new ObjectId("507f1f77bcf86cd799439015"),
            writeConcernW: null);

        byte[] clientReply = await h.RoundTripAsync(frame);

        // Primary must have received the ORIGINAL frame byte-for-byte.
        byte[] primaryGot = await h.PrimaryReceived;
        primaryGot.AsSpan().SequenceEqual(frame).Should().BeTrue(
            "without sync-ack opt-in the frame must reach the primary unmodified");

        BsonDocument clientBody = ExtractOpMsgBody(clientReply);
        clientBody["ok"].ToDouble().Should().Be(1.0);
    }

    [Fact]
    public async Task OptIn_with_feature_disabled_leaves_body_untouched_and_uses_async_path()
    {
        // Defense-in-depth: when the operator turns the feature off, a client that still
        // sends w:"secondary" will be served by the async path. The proxy must NOT rewrite
        // — the primary will be the one to reject "secondary" (FailedToParse), and the
        // client will see that primary error verbatim.
        byte[] reply = BuildInsertReply(responseTo: 44, ok: true);

        WireOptions wire = new() { SecondaryWriteConcernEnabled = false };

        using TestHarness h = await TestHarness.StartAsync(
            reply,
            sinkBehavior: TrackerBehavior.MarkServiceBusAcked,
            wireOverride: wire);

        byte[] frame = BuildInsertFrame(
            requestId: 44,
            db: "shop",
            coll: "orders",
            id: new ObjectId("507f1f77bcf86cd799439016"),
            writeConcernW: "secondary");

        await h.RoundTripAsync(frame);

        byte[] primaryGot = await h.PrimaryReceived;
        BsonDocument primaryBody = ExtractOpMsgBody(primaryGot);
        primaryBody["writeConcern"].AsBsonDocument["w"].AsString.Should().Be("secondary",
            "feature is disabled → no rewrite; the original w:'secondary' must reach the primary");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Frame + reply helpers
    // ─────────────────────────────────────────────────────────────────────────

    private static byte[] BuildInsertFrame(int requestId, string db, string coll, ObjectId id, string? writeConcernW)
    {
        BsonDocument body = new()
        {
            { "insert", coll },
            { "$db", db },
        };
        if (writeConcernW is not null)
        {
            body.Add("writeConcern", new BsonDocument { { "w", writeConcernW } });
        }
        BsonDocument doc = new() { { "_id", id }, { "x", 1 } };
        return OpMsgBuilder.Frame(
            body,
            requestId: requestId,
            sequences: new (string, IReadOnlyList<BsonDocument>)[] { ("documents", new[] { doc }) });
    }

    private static byte[] BuildInsertReply(int responseTo, bool ok)
    {
        BsonDocument body = ok
            ? new BsonDocument { { "n", 1 }, { "ok", 1.0 } }
            : new BsonDocument { { "n", 0 }, { "ok", 0.0 }, { "code", 11000 }, { "errmsg", "duplicate key" } };
        return OpMsgBuilder.Frame(body, requestId: 1, responseTo: responseTo);
    }

    private static BsonDocument ExtractOpMsgBody(byte[] frame)
    {
        // Skip 16-byte header + 4-byte flags + 1-byte section kind.
        ReadOnlySpan<byte> payload = frame.AsSpan(MessageHeader.Size);
        OpMsgLayout layout = OpMsgParser.Parse(payload);
        ReadOnlySpan<byte> bodyDoc = payload.Slice(layout.BodyDocumentOffset, layout.BodyDocumentLength);
        using MemoryStream ms = new(bodyDoc.ToArray());
        using BsonBinaryReader reader = new(ms);
        return BsonSerializer.Deserialize<BsonDocument>(reader);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test harness
    // ─────────────────────────────────────────────────────────────────────────

    private enum TrackerBehavior
    {
        MarkServiceBusAcked,
        MarkSpillCommitted,
        MarkUnavailable,
        NeverMark,
    }

    private sealed class TestHarness : IDisposable
    {
        public TrackerCapturingSink Sink { get; }
        public Task<byte[]> PrimaryReceived => _primary.GetReceivedAsync();

        private readonly FakePrimary _primary;
        private readonly Socket _serverSocket;
        private readonly TcpClient _client;
        private readonly NetworkStream _clientStream;
        private readonly CancellationTokenSource _cts;
        private readonly Task _runTask;

        private TestHarness(
            FakePrimary primary,
            Socket serverSocket,
            TcpClient client,
            NetworkStream clientStream,
            TrackerCapturingSink sink,
            CancellationTokenSource cts,
            Task runTask)
        {
            _primary = primary;
            _serverSocket = serverSocket;
            _client = client;
            _clientStream = clientStream;
            Sink = sink;
            _cts = cts;
            _runTask = runTask;
        }

        public static async Task<TestHarness> StartAsync(
            byte[] backendReply,
            TrackerBehavior sinkBehavior,
            WireOptions? wireOverride = null,
            ILogger<SessionLoop>? customLogger = null)
        {
            FakePrimary primary = new(backendReply);
            primary.Start();

            using TcpListener proxyListener = new(IPAddress.Loopback, 0);
            proxyListener.Start();
            int proxyPort = ((IPEndPoint)proxyListener.LocalEndpoint).Port;

            TcpClient client = new();
            Task connectTask = client.ConnectAsync(IPAddress.Loopback, proxyPort);
            Socket serverSocket = await proxyListener.AcceptSocketAsync();
            await connectTask;
            proxyListener.Stop();

            TrackerCapturingSink sink = new(sinkBehavior);
            FakeTimeProvider clock = new(DateTimeOffset.FromUnixTimeSeconds(1_700_000_000));
            OptimeFabricator fabricator = new(clock);
            FakeEndpointResolver resolver = new("127.0.0.1", primary.Port);

            BackendsOptions backends = new()
            {
                PrimaryWrite = new BackendEndpoint
                {
                    ForwardEndpoint = $"127.0.0.1:{primary.Port}",
                    UseTls = false,
                    ConnectTimeoutMs = 5_000,
                },
            };

            SessionLoop loop = new(
                Options.Create(wireOverride ?? new WireOptions()),
                Options.Create(new RouterOptions()),
                Options.Create(new DdlOptions()),
                StaticOptionsMonitor.Create(backends),
                Options.Create(new MirrorOptions()),
                sink,
                resolver,
                fabricator,
                new StubHostApplicationLifetime(),
                customLogger ?? NullLogger<SessionLoop>.Instance);

            CancellationTokenSource cts = new(TimeSpan.FromSeconds(15));
            Task runTask = Task.Run(() => loop.RunAsync(serverSocket, cts.Token));

            NetworkStream clientStream = client.GetStream();
            return new TestHarness(primary, serverSocket, client, clientStream, sink, cts, runTask);
        }

        /// <summary>
        /// Sends the frame to the proxy, reads exactly one reply back, then half-closes
        /// so the SessionLoop unwinds cleanly. Returns the full reply bytes for assertion.
        /// </summary>
        public async Task<byte[]> RoundTripAsync(byte[] frame)
        {
            await _clientStream.WriteAsync(frame);
            await _clientStream.FlushAsync();

            byte[] header = new byte[16];
            await ReadExactAsync(_clientStream, header, 16);
            int total = BinaryPrimitives.ReadInt32LittleEndian(header);
            byte[] full = new byte[total];
            header.CopyTo(full, 0);
            await ReadExactAsync(_clientStream, full.AsMemory(16, total - 16), total - 16);

            _client.Client.Shutdown(SocketShutdown.Send);

            await _runTask.WaitAsync(TimeSpan.FromSeconds(10));
            return full;
        }

        private static async Task ReadExactAsync(NetworkStream stream, byte[] buffer, int count)
        {
            int read = 0;
            while (read < count)
            {
                int n = await stream.ReadAsync(buffer.AsMemory(read, count - read));
                if (n == 0)
                {
                    throw new IOException("eof");
                }
                read += n;
            }
        }

        private static async Task ReadExactAsync(NetworkStream stream, Memory<byte> buffer, int count)
        {
            int read = 0;
            while (read < count)
            {
                int n = await stream.ReadAsync(buffer.Slice(read, count - read));
                if (n == 0)
                {
                    throw new IOException("eof");
                }
                read += n;
            }
        }

        public void Dispose()
        {
            try { _cts.Cancel(); } catch (ObjectDisposedException) { /* already disposed */ }
            try { _clientStream.Dispose(); } catch (SocketException) { } catch (IOException) { } catch (ObjectDisposedException) { }
            try { _client.Dispose(); } catch (SocketException) { } catch (ObjectDisposedException) { }
            try { _serverSocket.Dispose(); } catch (SocketException) { } catch (ObjectDisposedException) { }
            _primary.Dispose();
            _cts.Dispose();
        }
    }

    private sealed class TrackerCapturingSink : IMirrorSink
    {
        private readonly TrackerBehavior _behavior;
        private readonly ConcurrentQueue<MirrorEnvelope> _envs = new();

        public TrackerCapturingSink(TrackerBehavior behavior)
        {
            _behavior = behavior;
        }

        public IReadOnlyCollection<MirrorEnvelope> EnqueuedEnvelopes => _envs;

        public ValueTask<MirrorEnqueueOutcome> EnqueueAsync(MirrorEnvelope envelope, CancellationToken cancellationToken)
        {
            _envs.Enqueue(envelope);
            switch (_behavior)
            {
                case TrackerBehavior.MarkServiceBusAcked:
                    envelope.DurabilityTracker?.MarkServiceBusAcked();
                    break;
                case TrackerBehavior.MarkSpillCommitted:
                    envelope.DurabilityTracker?.MarkSpillCommitted();
                    break;
                case TrackerBehavior.MarkUnavailable:
                    envelope.DurabilityTracker?.MarkUnavailable();
                    break;
                case TrackerBehavior.NeverMark:
                    // Intentionally leave tracker pending so SessionLoop hits its WaitAsync timeout.
                    break;
            }
            return ValueTask.FromResult(MirrorEnqueueOutcome.Accepted);
        }
    }

    private sealed class FakeEndpointResolver : IBackendEndpointResolver
    {
        private readonly string _host;
        private readonly int _port;

        public FakeEndpointResolver(string host, int port) { _host = host; _port = port; }

        public ValueTask<ResolvedBackendEndpoint> ResolveAsync(BackendEndpoint endpoint, CancellationToken cancellationToken)
            => ValueTask.FromResult(new ResolvedBackendEndpoint(_host, _port, null));

        public void Invalidate(BackendEndpoint endpoint) { /* noop */ }
    }

    private sealed class StubHostApplicationLifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() { }
    }

    private sealed class ListLogger<T> : ILogger<T>
    {
        private readonly object _lock = new();
        private readonly List<LogEntry> _entries = new();

        public IReadOnlyList<LogEntry> Entries
        {
            get { lock (_lock) { return _entries.ToArray(); } }
        }

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            ArgumentNullException.ThrowIfNull(formatter);
            string message = formatter(state, exception);
            lock (_lock)
            {
                _entries.Add(new LogEntry(logLevel, eventId, message));
            }
        }

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }

    private sealed record LogEntry(LogLevel Level, EventId EventId, string Message);
}
