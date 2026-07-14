namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Reason the router rejected a command before forwarding. Mapped to a Mongo error code
/// by <see cref="RouteRejectReasonExtensions.ToMongoCode"/>.
///
/// <para>
/// Note: the proxy is a single-upstream pass-through. Every non-rejected command is
/// forwarded to the same backend; there is no per-command backend selection. The
/// dual-write semantics live exclusively in the write-mirror pipeline (writes are
/// additionally enqueued onto Service Bus for the worker to apply to the secondary).
/// </para>
/// </summary>
public enum RouteRejectReason
{
    None,

    /// <summary>Aggregation pipeline ends in <c>$out</c> or <c>$merge</c> (Fixes.md §1.2).</summary>
    AggregateOutOrMerge,

    /// <summary>Aggregation pipeline exceeds <c>router.max_pipeline_bytes</c>.</summary>
    PipelineTooBig,

    /// <summary>Aggregation pipeline exceeds <c>router.max_pipeline_depth</c>.</summary>
    PipelineTooDeep,

    /// <summary>Aggregation pipeline malformed (non-array, bad stage type, ...).</summary>
    PipelineMalformed,

    /// <summary>DDL command rejected by policy (Fixes.md §1.5).</summary>
    DdlRejected,

    /// <summary>Unknown command and router policy is Reject.</summary>
    UnknownCommand,
}

public static class RouteRejectReasonExtensions
{
    public static int ToMongoCode(this RouteRejectReason reason) => reason switch
    {
        RouteRejectReason.AggregateOutOrMerge => MongoErrorCode.Unauthorized,
        RouteRejectReason.PipelineTooBig => MongoErrorCode.PipelineExceedsLimit,
        RouteRejectReason.PipelineTooDeep => MongoErrorCode.PipelineExceedsLimit,
        RouteRejectReason.PipelineMalformed => MongoErrorCode.FailedToParse,
        RouteRejectReason.DdlRejected => MongoErrorCode.Unauthorized,
        RouteRejectReason.UnknownCommand => MongoErrorCode.FailedToParse,
        _ => MongoErrorCode.FailedToParse,
    };

    public static string ToCodeName(this RouteRejectReason reason) =>
        MongoErrorCode.NameFor(reason.ToMongoCode());
}

/// <summary>
/// Routing decision for one client frame. Either the command should be forwarded to
/// the upstream backend (<see cref="IsForward"/>) or the proxy returns a synthetic
/// router-level error (<see cref="IsReject"/>).
/// </summary>
public readonly record struct RouteDecision(RouteRejectReason RejectReason, string? RejectMessage)
{
    public static RouteDecision Forward() => new(RouteRejectReason.None, null);

    public static RouteDecision Reject(RouteRejectReason reason, string message) =>
        new(reason, message);

    public bool IsReject => RejectReason != RouteRejectReason.None;
    public bool IsForward => RejectReason == RouteRejectReason.None;
}
