using System.Buffers;
using System.IO.Pipelines;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using AzDocDBProxy_DualWrt.Core.Wire;

namespace AzDocDBProxy_DualWrt.Backend;

/// <summary>
/// Per-client-session outbound TCP connection to a backend (primary or read).
/// Per Fixes.md §1.4 the proxy NEVER pools or re-authenticates these; each one
/// is dialed at client session start and torn down with the client. Optionally
/// wraps the socket in an <c>SslStream</c> when the backend requires TLS on the
/// wire (Azure DocumentDB is the canonical case).
/// </summary>
public sealed class PrimaryConnection : IAsyncDisposable
{
    private readonly Socket _socket;
    private readonly Stream _stream;
    private readonly PipeReader _reader;

    private PrimaryConnection(Socket socket, Stream stream)
    {
        _socket = socket;
        _stream = stream;
        _reader = PipeReader.Create(_stream, new StreamPipeReaderOptions(leaveOpen: true));
    }

    /// <summary>
    /// Production entry point. TLS is on when <paramref name="useTls"/> is true; the
    /// server's certificate is validated by the platform's default trust store and
    /// hostname-checked against <paramref name="serverName"/> (or <paramref name="host"/>
    /// when <paramref name="serverName"/> is null/empty).
    /// </summary>
    public static Task<PrimaryConnection> DialAsync(
        string host,
        int port,
        bool useTls,
        string? serverName,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken)
        => DialAsync(host, port, useTls, serverName, certValidator: null, connectTimeout, cancellationToken);

    /// <summary>
    /// Plaintext-only convenience overload (back-compat for existing call sites and
    /// non-TLS test backends). Equivalent to passing <c>useTls: false</c>.
    /// </summary>
    public static Task<PrimaryConnection> DialAsync(
        string host,
        int port,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken)
        => DialAsync(host, port, useTls: false, serverName: null, certValidator: null, connectTimeout, cancellationToken);

    /// <summary>
    /// Test-only overload that accepts a custom <see cref="RemoteCertificateValidationCallback"/>.
    /// Production code MUST go through the public overloads above so default platform
    /// validation applies — never expose this surface to a configuration knob.
    /// </summary>
    internal static async Task<PrimaryConnection> DialAsync(
        string host,
        int port,
        bool useTls,
        string? serverName,
        RemoteCertificateValidationCallback? certValidator,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(host);
        Socket socket = new(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
        };

        using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(connectTimeout);

        NetworkStream networkStream;
        try
        {
            await socket.ConnectAsync(host, port, cts.Token).ConfigureAwait(false);
            networkStream = new NetworkStream(socket, ownsSocket: true);
        }
        catch
        {
            socket.Dispose();
            throw;
        }

        if (!useTls)
        {
            return new PrimaryConnection(socket, networkStream);
        }

        // Wrap with SslStream. Disposing SslStream disposes the inner stream, which
        // in turn disposes the socket — the same dispose chain as the plaintext path.
        SslStream sslStream = new(networkStream, leaveInnerStreamOpen: false, certValidator);
        try
        {
            SslClientAuthenticationOptions tlsOpts = new()
            {
                TargetHost = string.IsNullOrWhiteSpace(serverName) ? host : serverName!,
                EnabledSslProtocols = SslProtocols.None, // let the platform negotiate (TLS 1.2+)
            };
            await sslStream.AuthenticateAsClientAsync(tlsOpts, cts.Token).ConfigureAwait(false);
        }
        catch
        {
            await sslStream.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        return new PrimaryConnection(socket, sslStream);
    }

    /// <summary>
    /// Writes the given MongoDB wire frame to the primary verbatim. Caller owns the byte buffer.
    /// </summary>
    public ValueTask SendAsync(ReadOnlyMemory<byte> frame, CancellationToken cancellationToken)
        => _stream.WriteAsync(frame, cancellationToken);

    /// <summary>
    /// Reads exactly one OP_MSG or OP_REPLY frame from the primary into the rented buffer.
    /// Returns the rented buffer (caller MUST return it to <see cref="ArrayPool{T}.Shared"/>) and the frame length.
    /// </summary>
    public async ValueTask<(byte[] Buffer, int Length)> ReadFrameAsync(
        int maxMessageBytes,
        CancellationToken cancellationToken)
    {
        // 1) header
        ReadResult headerResult = await _reader.ReadAtLeastAsync(MessageHeader.Size, cancellationToken).ConfigureAwait(false);
        ReadOnlySequence<byte> buffer = headerResult.Buffer;
        if (buffer.Length < MessageHeader.Size)
        {
            throw new IOException("Primary closed connection before sending a full message header.");
        }

        MessageHeader header = ParseHeader(buffer);
        // Backends answer legacy OP_QUERY commands and handshakes with OP_REPLY.
        FrameValidator.ValidateHeader(header, maxMessageBytes, allowCompression: false, allowOpReply: true);

        // 2) full frame
        while (buffer.Length < header.MessageLength)
        {
            _reader.AdvanceTo(buffer.Start, buffer.End);
            ReadResult more = await _reader.ReadAtLeastAsync(header.MessageLength, cancellationToken).ConfigureAwait(false);
            buffer = more.Buffer;
            if (more.IsCompleted && buffer.Length < header.MessageLength)
            {
                throw new IOException("Primary closed connection mid-frame.");
            }
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(header.MessageLength);
        buffer.Slice(0, header.MessageLength).CopyTo(rented);
        _reader.AdvanceTo(buffer.GetPosition(header.MessageLength));

        return (rented, header.MessageLength);
    }

    private static MessageHeader ParseHeader(ReadOnlySequence<byte> buffer)
    {
        if (buffer.First.Length >= MessageHeader.Size)
        {
            return MessageHeader.Parse(buffer.First.Span[..MessageHeader.Size]);
        }

        Span<byte> scratch = stackalloc byte[MessageHeader.Size];
        buffer.Slice(0, MessageHeader.Size).CopyTo(scratch);
        return MessageHeader.Parse(scratch);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _reader.CompleteAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Best-effort teardown.
        }

        await _stream.DisposeAsync().ConfigureAwait(false);
    }
}
