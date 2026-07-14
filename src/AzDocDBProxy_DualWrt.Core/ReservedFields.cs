namespace AzDocDBProxy_DualWrt.Core;

/// <summary>
/// Reserved field names stamped by the proxy/worker. See Fixes.md §2.4 / §3.1.
///
/// All idempotency metadata is grouped under a single container field
/// (<see cref="Root"/> = <c>__dwp__</c>) holding a <c>{ optime, source, opid? }</c>
/// subdocument, rather than several top-level <c>__dwp_*</c> fields. Grouping keeps user
/// documents clean and makes the metadata trivial to hide at read time (one projection
/// exclusion) or remove after the mirror is retired (one <c>$unset: { __dwp__: "" }</c>).
/// </summary>
public static class ReservedFields
{
    /// <summary>
    /// Container field holding all proxy-stamped idempotency metadata as a subdocument:
    /// <c>{ optime, source, opid? }</c>.
    /// </summary>
    public const string Root = "__dwp__";

    // Child key names inside the Root container subdocument. Use these when building the
    // subdocument in-memory — the BsonDocument indexer treats keys literally, so a dotted
    // path would become a single field name containing a '.', not a nested path.
    public const string OpTimeChild = "optime";
    public const string OpTimeSourceChild = "source";
    public const string OpIdChild = "opid";

    // Dotted paths (Root + child). Use these in query filters, $set update operators, and
    // projections, where MongoDB interprets the '.' as nested-path traversal.

    /// <summary>Monotonic operation timestamp at <c>__dwp__.optime</c> (BsonTimestamp).</summary>
    public const string OpTime = Root + "." + OpTimeChild;

    /// <summary>
    /// Provenance of <see cref="OpTime"/> at <c>__dwp__.source</c>: "backend" when the
    /// primary's reply supplied <c>operationTime</c>, "proxy" when the proxy fabricated it.
    /// The Phase 8c worker uses this to detect <c>mixed_optime_source</c> for the same
    /// <c>_id</c> and DLQ the offending envelope (Fixes.md §2.4 / §3.1).
    /// </summary>
    public const string OpTimeSource = Root + "." + OpTimeSourceChild;

    /// <summary>Diagnostic proxy-supplied ULID at <c>__dwp__.opid</c> (optional).</summary>
    public const string OpId = Root + "." + OpIdChild;

    public const string Prefix = "__dwp_";
}
