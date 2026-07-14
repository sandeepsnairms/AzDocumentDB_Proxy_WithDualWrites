namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Helpers for hello / isMaster handshake commands. All hello-class commands are now
/// forwarded to the backend (see <see cref="HelloReplyEditor"/>); this class only
/// distinguishes legacy vs modern hello for framing decisions elsewhere.
/// </summary>
public static class HandshakeCommands
{
    public static bool IsLegacyHello(string name)
        => string.Equals(name, "isMaster", StringComparison.OrdinalIgnoreCase)
           || string.Equals(name, "ismaster", StringComparison.OrdinalIgnoreCase);
}
