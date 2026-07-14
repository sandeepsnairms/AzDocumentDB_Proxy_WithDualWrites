using AzDocDBProxy_DualWrt.Core.Wire;

namespace AzDocDBProxy_DualWrt.Backend;

/// <summary>
/// Abstracts a one-shot <c>hello</c> probe against a backend endpoint so the health probe
/// loop can be unit-tested without spinning up a TCP listener. Implementations dial a
/// fresh socket, send the OP_MSG hello, read the reply, parse, and tear down.
/// </summary>
public interface IBackendHelloProber
{
    Task<HelloProbeSnapshot> ProbeAsync(
        string host,
        int port,
        bool useTls,
        string? tlsServerName,
        TimeSpan connectTimeout,
        string? saslSupportedMechs,
        int maxMessageBytes,
        CancellationToken cancellationToken);
}
