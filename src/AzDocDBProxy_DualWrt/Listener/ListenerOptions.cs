namespace AzDocDBProxy_DualWrt.Listener;

/// <summary>
/// TCP listener bind configuration. Bound to the <c>Listener</c> section.
/// </summary>
public sealed class ListenerOptions
{
    public const string SectionName = "Listener";

    public string BindAddress { get; set; } = "0.0.0.0";

    public int Port { get; set; } = 27017;

    public int AcceptBacklog { get; set; } = 512;
}
