namespace AzDocDBProxy_DualWrt.Core.Config;

/// <summary>
/// Wire-protocol limits and feature toggles. Per Fixes.md §3.6.
/// Bound to the <c>Wire</c> section of configuration.
/// </summary>
public sealed class WireOptions
{
    public const string SectionName = "Wire";

    /// <summary>Maximum accepted frame size in bytes. Default 48 MiB.</summary>
    public int MaxMessageBytes { get; set; } = 48 * 1024 * 1024;

    /// <summary>Maximum BSON nesting depth for SEC-01 BSON-bomb defence. Used in Phase 4 walker.</summary>
    public int MaxBsonDepth { get; set; } = 200;

    /// <summary>If false, OP_COMPRESSED frames are rejected at the framer. v1 default: false.</summary>
    public bool AllowCompression { get; set; }

    /// <summary>
    /// PLAN.md Phase 4 — opt-in synchronous mirror ack. When true (default), a client
    /// sending <c>writeConcern:{w:"secondary"}</c> on a mirrorable write causes the proxy
    /// to:
    /// <list type="number">
    ///   <item>Rewrite the body's <c>writeConcern.w</c> to <c>1</c> before forwarding to
    ///         the primary (the primary does not understand <c>"secondary"</c>).</item>
    ///   <item>After the primary replies with <c>ok=1</c>, await the mirror durability
    ///         tracker (Service Bus ack or spill commit) before writing the reply to the
    ///         client.</item>
    ///   <item>If both Service Bus send and spill journal fail, synthesize an
    ///         <c>{ok:0, errmsg:"mirror durability unavailable", code:134}</c> reply to
    ///         the client. The primary write has already landed; the client retry hits
    ///         the idempotency rider.</item>
    /// </list>
    /// When false, <c>w:"secondary"</c> is rewritten to <c>w:1</c> transparently and the
    /// proxy uses today's async mirror semantics.
    /// </summary>
    public bool SecondaryWriteConcernEnabled { get; set; } = true;

    /// <summary>
    /// PLAN.md Phase 4 — wall-clock cap for awaiting per-envelope mirror durability on
    /// opt-in <c>writeConcern:{w:"secondary"}</c> writes. On timeout the proxy treats the
    /// mirror as <see cref="AzDocDBProxy_DualWrt.Core.Mirror.MirrorDurabilityStatus.Unavailable"/>
    /// and surfaces <c>{ok:0, errmsg:"mirror durability unavailable", code:134}</c> to the
    /// client. Default 30 000 ms aligns with SB's default outbound retry envelope.
    /// </summary>
    public int SecondaryWriteConcernTimeoutMs { get; set; } = 30_000;
}
