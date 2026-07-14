namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// Canonical values for <see cref="MirrorEnvelope.OptimeSource"/>. Per Fixes.md §3.1:
/// <list type="bullet">
///   <item><see cref="Backend"/> — operationTime came directly from the primary's reply.</item>
///   <item><see cref="Proxy"/> — primary reply omitted operationTime; proxy fabricated one
///       via a strictly-monotonic (epochSec, counter) generator. Worker is allowed to apply
///       proxy-sourced optimes alongside backend ones, but per §3.1 mixing sources for the
///       SAME _id is a DLQ-routable condition tagged <c>mixed_optime_source</c>
///       (Phase 8c — not yet enforced).</item>
/// </list>
/// </summary>
public static class OptimeSources
{
    public const string Backend = "backend";
    public const string Proxy = "proxy";
}
