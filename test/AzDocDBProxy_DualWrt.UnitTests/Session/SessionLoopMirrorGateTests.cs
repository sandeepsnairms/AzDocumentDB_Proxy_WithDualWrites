using System.Buffers.Binary;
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
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Session;

/// <summary>
/// Integration coverage for the SessionLoop mirror gate (Fixes.md §3.1). Drives a real
/// SessionLoop instance over a loopback Socket pair against a FakePrimary that returns
/// canned replies, then asserts the IMirrorSink received the expected envelope (or
/// nothing, on backend error).
///
/// Three scenarios under test:
///   - Backend reply has operationTime → envelope.OptimeSource="backend"; fabricator
///     IS NOT called.
///   - Backend reply omits operationTime (Azure DocumentDB path) → envelope is
///     tagged "proxy" and carries the fabricator's value; fabricator IS called.
///   - Backend reply ok=0 → no envelope is enqueued; fabricator IS NOT called.
/// </summary>
public class SessionLoopMirrorGateTests
{
    [Fact]
    public async Task Insert_ok_with_operationTime_tags_envelope_backend_and_skips_fabricator()
    {
        BsonTimestamp backendOptime = new(1_700_000_500, 7);
        byte[] reply = BuildInsertReply(responseTo: 42, backendOptime: backendOptime, ok: true);

        using TestHarness h = await TestHarness.StartAsync(reply);
        byte[] insertFrame = BuildInsertFrame(requestId: 42, db: "shop", coll: "orders", id: new ObjectId("507f1f77bcf86cd799439011"));

        await h.RoundTripAsync(insertFrame);

        MirrorEnvelope env = await h.Sink.WaitForOneAsync();
        env.Db.Should().Be("shop");
        env.Coll.Should().Be("orders");
        env.OpType.Should().Be("insert");
        env.OptimeSource.Should().Be(OptimeSources.Backend);
        env.OperationTime.Value.Should().Be(backendOptime.Value);
        h.Fabricator.CallCount.Should().Be(0, "backend supplied operationTime, fabricator must not run");
    }

    [Fact]
    public async Task Insert_ok_without_operationTime_invokes_fabricator_and_tags_envelope_proxy()
    {
        byte[] reply = BuildInsertReply(responseTo: 99, backendOptime: null, ok: true);

        using TestHarness h = await TestHarness.StartAsync(reply, fabricatorEpochSeconds: 1_700_000_777);
        byte[] insertFrame = BuildInsertFrame(requestId: 99, db: "shop", coll: "orders", id: new ObjectId("507f1f77bcf86cd799439012"));

        await h.RoundTripAsync(insertFrame);

        MirrorEnvelope env = await h.Sink.WaitForOneAsync();
        env.OptimeSource.Should().Be(OptimeSources.Proxy);
        env.OperationTime.Timestamp.Should().Be(1_700_000_777, "fabricator T = current unix seconds");
        env.OperationTime.Increment.Should().Be(1, "first fabricator call in the second");
        h.Fabricator.CallCount.Should().Be(1, "exactly one fabricated optime per write");
    }

    [Fact]
    public async Task Insert_with_backend_error_skips_mirror_and_fabricator()
    {
        byte[] reply = BuildInsertReply(responseTo: 7, backendOptime: null, ok: false);

        using TestHarness h = await TestHarness.StartAsync(reply);
        byte[] insertFrame = BuildInsertFrame(requestId: 7, db: "shop", coll: "orders", id: new ObjectId("507f1f77bcf86cd799439013"));

        await h.RoundTripAsync(insertFrame);

        h.Sink.Count.Should().Be(0, "backend rejected the write; no mirror envelope must be produced");
        h.Fabricator.CallCount.Should().Be(0, "fabricator must not run when verdict.Ok is false");
    }

    [Fact]
    public async Task Client_abort_after_dial_is_not_logged_as_dial_failure()
    {
        // Reply we'd send if the request ever reached us. The client is going to RST
        // the connection mid-session, so this may or may not get written.
        byte[] reply = BuildInsertReply(responseTo: 1, backendOptime: new BsonTimestamp(1_700_000_000, 1), ok: true);

        ListLogger<SessionLoop> logger = new();
        using TestHarness h = await TestHarness.StartAsync(reply, customLogger: logger);

        byte[] frame = BuildInsertFrame(requestId: 1, db: "shop", coll: "orders", id: new ObjectId("507f1f77bcf86cd799439014"));
        await h.AbortAfterSendAsync(frame);

        // EventId 2007 = LogPrimaryDialFailed (Warning). Must not fire post-dial.
        logger.Entries.Should().NotContain(e => e.EventId.Id == 2007,
            "post-dial client resets are session-IO (Debug), not dial failures");
    }

    [Fact]
    public async Task Insert_with_no_top_level_id_logs_kl1_warning()
    {
        // KL-1 (docs/gaps.md): client-omitted _id will cause the secondary to assign a
        // different ObjectId than the primary. The proxy still mirrors the byte-for-byte
        // body, but emits Warning EventId 2011 so operators can spot the divergence.
        byte[] reply = BuildInsertReply(responseTo: 55, backendOptime: new BsonTimestamp(1_700_000_500, 7), ok: true);

        ListLogger<SessionLoop> logger = new();
        using TestHarness h = await TestHarness.StartAsync(reply, customLogger: logger);

        byte[] frame = BuildInsertFrameNoId(requestId: 55, db: "shop", coll: "orders");
        await h.RoundTripAsync(frame);

        await h.Sink.WaitForOneAsync();

        logger.Entries.Should().Contain(
            e => e.EventId.Id == 2011 && e.Level == LogLevel.Warning,
            "KL-1 detection must fire when an insert envelope has no _id");
    }

    private static byte[] BuildInsertFrame(int requestId, string db, string coll, ObjectId id)
    {
        // Send the documents array as a kind-1 section — the canonical Mongo driver wire form.
        BsonDocument body = new()
        {
            { "insert", coll },
            { "$db", db },
        };
        BsonDocument doc = new() { { "_id", id }, { "x", 1 } };
        return OpMsgBuilder.Frame(
            body,
            requestId: requestId,
            sequences: new (string, IReadOnlyList<BsonDocument>)[] { ("documents", new[] { doc }) });
    }

    private static byte[] BuildInsertFrameNoId(int requestId, string db, string coll)
    {
        BsonDocument body = new()
        {
            { "insert", coll },
            { "$db", db },
        };
        // Deliberately no _id field — simulates a client that relies on server-assigned _id.
        BsonDocument doc = new() { { "x", 1 } };
        return OpMsgBuilder.Frame(
            body,
            requestId: requestId,
            sequences: new (string, IReadOnlyList<BsonDocument>)[] { ("documents", new[] { doc }) });
    }

    private static byte[] BuildInsertReply(int responseTo, BsonTimestamp? backendOptime, bool ok)
    {
        BsonDocument body = ok
            ? new BsonDocument { { "n", 1 }, { "ok", 1.0 } }
            : new BsonDocument { { "n", 0 }, { "ok", 0.0 }, { "code", 11000 }, { "errmsg", "duplicate key" } };
        if (backendOptime is not null)
        {
            body.Add("operationTime", backendOptime);
        }

        return OpMsgBuilder.Frame(body, requestId: 1, responseTo: responseTo);
    }

    /// <summary>
    /// Owns the FakePrimary listener, the SessionLoop instance running on a loopback Socket
    /// pair, a CountingFabricator, and a CapturingMirrorSink. Disposing tears the whole rig
    /// down deterministically.
    /// </summary>
    private sealed class TestHarness : IDisposable
    {
        public CapturingMirrorSink Sink { get; }
        public CountingFabricator Fabricator { get; }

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
            CapturingMirrorSink sink,
            CountingFabricator fabricator,
            CancellationTokenSource cts,
            Task runTask)
        {
            _primary = primary;
            _serverSocket = serverSocket;
            _client = client;
            _clientStream = clientStream;
            Sink = sink;
            Fabricator = fabricator;
            _cts = cts;
            _runTask = runTask;
        }

        public static async Task<TestHarness> StartAsync(byte[] backendReply, long fabricatorEpochSeconds = 1_700_000_000, ILogger<SessionLoop>? customLogger = null)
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

            CapturingMirrorSink sink = new();
            FakeTimeProvider clock = new(DateTimeOffset.FromUnixTimeSeconds(fabricatorEpochSeconds));
            CountingFabricator fabricator = new(new OptimeFabricator(clock));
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
                Options.Create(new WireOptions()),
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
            return new TestHarness(primary, serverSocket, client, clientStream, sink, fabricator, cts, runTask);
        }

        /// <summary>
        /// Sends the given frame to the proxy, reads exactly one reply frame back, then
        /// closes the client side so the proxy session loop terminates cleanly. Waits
        /// for the run task to complete before returning.
        /// </summary>
        public async Task RoundTripAsync(byte[] frame)
        {
            await _clientStream.WriteAsync(frame);
            await _clientStream.FlushAsync();

            byte[] header = new byte[16];
            await ReadExactAsync(_clientStream, header, 16);
            int total = BinaryPrimitives.ReadInt32LittleEndian(header);
            byte[] rest = new byte[total - 16];
            await ReadExactAsync(_clientStream, rest, rest.Length);

            // Half-close to signal EOF to the proxy without aborting the in-flight mirror enqueue.
            _client.Client.Shutdown(SocketShutdown.Send);

            await _runTask.WaitAsync(TimeSpan.FromSeconds(10));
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

        /// <summary>
        /// Sends the frame, then RSTs the connection (LingerState 0 + close) to simulate a
        /// client process that died mid-session. Waits for the proxy run task to wind down.
        /// </summary>
        public async Task AbortAfterSendAsync(byte[] frame)
        {
            await _clientStream.WriteAsync(frame);
            await _clientStream.FlushAsync();

            _client.Client.LingerState = new LingerOption(true, 0);
            _client.Client.Close();

            try
            {
                await _runTask.WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch (OperationCanceledException)
            {
                // Timeout — let Dispose tear it down. The assertion below will catch the real bug.
            }
        }

        public void Dispose()
        {
            try { _cts.Cancel(); } catch (ObjectDisposedException) { /* already disposed */ }
            try { _clientStream.Dispose(); } catch (SocketException) { /* shutdown best-effort */ } catch (IOException) { /* shutdown best-effort */ } catch (ObjectDisposedException) { /* already disposed */ }
            try { _client.Dispose(); } catch (SocketException) { /* shutdown best-effort */ } catch (ObjectDisposedException) { /* already disposed */ }
            try { _serverSocket.Dispose(); } catch (SocketException) { /* shutdown best-effort */ } catch (ObjectDisposedException) { /* already disposed */ }
            _primary.Dispose();
            _cts.Dispose();
        }
    }

    private sealed class CapturingMirrorSink : IMirrorSink
    {
        private readonly Channel<MirrorEnvelope> _ch = Channel.CreateUnbounded<MirrorEnvelope>();
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public ValueTask<MirrorEnqueueOutcome> EnqueueAsync(MirrorEnvelope envelope, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _count);
            _ch.Writer.TryWrite(envelope);
            return ValueTask.FromResult(MirrorEnqueueOutcome.Accepted);
        }

        public async Task<MirrorEnvelope> WaitForOneAsync(TimeSpan? timeout = null)
        {
            using CancellationTokenSource cts = new(timeout ?? TimeSpan.FromSeconds(5));
            return await _ch.Reader.ReadAsync(cts.Token);
        }
    }

    private sealed class CountingFabricator : IOptimeFabricator
    {
        private readonly IOptimeFabricator _inner;
        private int _count;

        public CountingFabricator(IOptimeFabricator inner) { _inner = inner; }

        public int CallCount => Volatile.Read(ref _count);

        public BsonTimestamp NextOptime()
        {
            Interlocked.Increment(ref _count);
            return _inner.NextOptime();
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

    /// <summary>
    /// Captures log entries (EventId + Level + formatted message) for assertion.
    /// Avoids pulling in a heavier mocking framework just to inspect log calls.
    /// </summary>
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
