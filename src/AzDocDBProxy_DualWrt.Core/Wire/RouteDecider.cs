using AzDocDBProxy_DualWrt.Core.Config;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Pure decision function that maps a classified command + its body to a
/// <see cref="RouteDecision"/>.
///
/// <para>
/// The proxy never rejects a command at the routing layer: every classified command
/// is forwarded verbatim to the primary backend. Mirroring to the secondary is a
/// separate concern handled by the session loop and is restricted to DDL + CRUD
/// (Write / FindAndModify and mirrorable DDL); unknown / read-only / admin /
/// handshake / transaction commands are forwarded only.
/// </para>
/// </summary>
public static class RouteDecider
{
    public static RouteDecision Decide(
        in CommandClassification classification,
        ReadOnlySpan<byte> bodyDoc,
        RouterOptions router,
        DdlOptions ddl)
    {
        ArgumentNullException.ThrowIfNull(router);
        ArgumentNullException.ThrowIfNull(ddl);
        _ = bodyDoc;
        _ = classification;
        return RouteDecision.Forward();
    }
}
