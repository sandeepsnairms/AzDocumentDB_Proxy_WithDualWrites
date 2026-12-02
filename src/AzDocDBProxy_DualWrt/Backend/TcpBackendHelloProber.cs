using System.Buffers;
using AzDocDBProxy_DualWrt.Core.Wire;

namespace AzDocDBProxy_DualWrt.Backend;

/// <summary>
/// Default <see cref="IBackendHelloProber"/>: dials a fresh TCP socket via
/// <see cref="PrimaryConnection"/>, exchanges a single OP_QUERY legacy hello, and disposes
/// the connection. Used by <see cref="BackendHealthProbeService"/> on the probe cadence.
/// </summary>
public sealed class TcpBackendHelloProber : IBackendHelloProber
{
    public async Task<HelloProbeSnapshot> ProbeAsync(
        string host,
        int port,
        bool useTls,
        string? tlsServerName,
        TimeSpan connectTimeout,
        string? saslSupportedMechs,
        int maxMessageBytes,
        CancellationToken cancellationToken)
    {
        await using PrimaryConnection connection = await PrimaryConnection
            .DialAsync(host, port, useTls, tlsServerName, connectTimeout, cancellationToken)
            .ConfigureAwait(false);

        byte[] request = HelloProbeRequestBuilder.Build(requestId: 1, saslSupportedMechs);
        await connection.SendAsync(request, cancellationToken).ConfigureAwait(false);

        (byte[] buffer, int length) = await connection
            .ReadFrameAsync(maxMessageBytes, cancellationToken)
            .ConfigureAwait(false);
        try
        {
            return HelloProbeReplyParser.Parse(buffer.AsSpan(0, length));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
