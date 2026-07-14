namespace AzDocDBProxy_DualWrt.Core;

/// <summary>
/// Reserved field names stamped by the proxy/worker. See Fixes.md §2.4 / §3.1.
/// </summary>
public static class ReservedFields
{
    public const string OpTime = "__dwp_optime__";
    public const string OpId = "__dwp_opid__";

    /// <summary>
    /// Tracks the provenance of <see cref="OpTime"/> on the mirrored doc: "backend" when
    /// the primary's reply supplied <c>operationTime</c>, "proxy" when the proxy fabricated
    /// it. The Phase 8c worker uses this to detect <c>mixed_optime_source</c> for the same
    /// <c>_id</c> and DLQ the offending envelope (Fixes.md §2.4 / §3.1).
    /// </summary>
    public const string OpTimeSource = "__dwp_optime_source__";

    public const string Prefix = "__dwp_";
}
