using System.Buffers;
using System.Net;
using System.Net.Sockets;
using AzDocDBProxy_DualWrt.Backend;
using AzDocDBProxy_DualWrt.UnitTests.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Backend;

public class PrimaryConnectionTests
{
    [Fact]
    public async Task Round_trips_a_frame_against_a_fake_primary()
    {
        byte[] expectedReply = OpMsgBuilder.Frame(
            new BsonDocument { { "n", 1 }, { "operationTime", new BsonTimestamp(1, 1) }, { "ok", 1.0 } },
            requestId: 200,
            responseTo: 1);

        using FakePrimary primary = new(expectedReply);
        primary.Start();

        byte[] request = OpMsgBuilder.Frame(
            new BsonDocument { { "insert", "c" }, { "$db", "test" } },
            requestId: 1);

        await using PrimaryConnection conn = await PrimaryConnection.DialAsync(
            "127.0.0.1",
            primary.Port,
            TimeSpan.FromSeconds(5),
            CancellationToken.None);

        await conn.SendAsync(request, CancellationToken.None);
        (byte[] buf, int len) = await conn.ReadFrameAsync(maxMessageBytes: 16 * 1024 * 1024, CancellationToken.None);

        try
        {
            buf.AsSpan(0, len).ToArray().Should().BeEquivalentTo(expectedReply);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }

        byte[] received = await primary.GetReceivedAsync();
        received.Should().BeEquivalentTo(request);
    }

    [Fact]
    public async Task Throws_when_primary_is_unreachable()
    {
        // 127.0.0.1:1 is reserved/unused — either an immediate RST (SocketException)
        // or a connect timeout (OperationCanceledException) is acceptable.
        Func<Task> act = async () => await PrimaryConnection.DialAsync(
            "127.0.0.1",
            port: 1,
            TimeSpan.FromMilliseconds(500),
            CancellationToken.None);

        Exception ex = await Record.ExceptionAsync(act);
        ex.Should().NotBeNull();
        (ex is SocketException || ex is OperationCanceledException)
            .Should().BeTrue($"got {ex!.GetType().Name}: {ex.Message}");
    }
}

/// <summary>
/// Test double — a single-connection TcpListener that captures the first frame it receives
/// and immediately responds with a canned reply.
/// </summary>
internal sealed class FakePrimary : IDisposable
{
    private readonly byte[] _reply;
    private readonly TcpListener _listener;
    private readonly TaskCompletionSource<byte[]> _receivedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public FakePrimary(byte[] reply)
    {
        _reply = reply;
        _listener = new TcpListener(IPAddress.Loopback, 0);
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public void Start()
    {
        _listener.Start();
        _ = Task.Run(AcceptOneAsync);
    }

    public Task<byte[]> GetReceivedAsync() => _receivedTcs.Task;

    private async Task AcceptOneAsync()
    {
        try
        {
            using TcpClient client = await _listener.AcceptTcpClientAsync();
            using NetworkStream stream = client.GetStream();

            byte[] header = new byte[16];
            await ReadExactAsync(stream, header, 16);
            int total = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(header);

            byte[] full = new byte[total];
            header.CopyTo(full, 0);
            await ReadExactAsync(stream, full.AsMemory(16, total - 16), total - 16);

            _receivedTcs.TrySetResult(full);

            await stream.WriteAsync(_reply);
            await stream.FlushAsync();
        }
        catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException)
        {
            _receivedTcs.TrySetException(ex);
        }
    }

    private static async Task ReadExactAsync(NetworkStream s, byte[] buf, int len)
    {
        int total = 0;
        while (total < len)
        {
            int n = await s.ReadAsync(buf.AsMemory(total, len - total));
            if (n == 0)
            {
                throw new IOException("eof");
            }

            total += n;
        }
    }

    private static async Task ReadExactAsync(NetworkStream s, Memory<byte> buf, int len)
    {
        int total = 0;
        while (total < len)
        {
            int n = await s.ReadAsync(buf.Slice(total, len - total));
            if (n == 0)
            {
                throw new IOException("eof");
            }

            total += n;
        }
    }

    public void Dispose()
    {
        _listener.Stop();
    }
}
