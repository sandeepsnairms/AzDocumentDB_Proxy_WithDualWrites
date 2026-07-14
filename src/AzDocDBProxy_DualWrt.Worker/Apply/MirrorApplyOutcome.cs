using AzDocDBProxy_DualWrt.Core.Mirror;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Final disposition the applier assigns to one envelope from a batch. The session
/// processor maps each status to a Service Bus action:
/// <list type="bullet">
///   <item><see cref="MirrorApplyStatus.Completed"/> → <c>CompleteMessageAsync</c></item>
///   <item><see cref="MirrorApplyStatus.TargetMissing"/> → <c>DeadLetterMessageAsync(reason: "target_missing")</c></item>
///   <item><see cref="MirrorApplyStatus.MixedOptimeSource"/> → <c>DeadLetterMessageAsync(reason: "mixed_optime_source")</c></item>
///   <item><see cref="MirrorApplyStatus.PermanentFailure"/> → <c>DeadLetterMessageAsync</c> with a generic reason</item>
///   <item><see cref="MirrorApplyStatus.TransientFailure"/> → <c>AbandonMessageAsync</c></item>
/// </list>
/// </summary>
public enum MirrorApplyStatus
{
    /// <summary>Op applied successfully OR was swallowed as an idempotent replay.</summary>
    Completed = 0,

    /// <summary>
    /// Guarded update against a non-upsert single-doc filter returned <c>matched=0</c>
    /// AND the per-_id probe found no document in the target collection. Indicates a
    /// lost insert upstream; operator action required (Fixes.md §2.4 row 5).
    /// </summary>
    TargetMissing = 1,

    /// <summary>
    /// Reserved for §8c — emitted when the worker observes a per-_id history with
    /// envelopes whose <c>optime_source</c> differs (one <c>backend</c>, one <c>proxy</c>).
    /// Not yet produced in 8b.
    /// </summary>
    MixedOptimeSource = 2,

    /// <summary>Permanent, non-retryable apply failure (validation, schema, etc.).</summary>
    PermanentFailure = 3,

    /// <summary>Retryable failure — the session processor abandons so SB redelivers.</summary>
    TransientFailure = 4,
}

/// <summary>
/// Per-envelope verdict returned from <see cref="IMirrorApplier.ApplyAsync"/>.
/// Indexed parallel to the input batch so callers can map back to their SB messages.
/// </summary>
/// <param name="Envelope">The envelope this outcome describes.</param>
/// <param name="Status">Disposition determined by the applier.</param>
/// <param name="Reason">
/// Optional human-readable reason (used as the DLQ reason for failing statuses).
/// Null for <see cref="MirrorApplyStatus.Completed"/>.
/// </param>
public sealed record MirrorApplyOutcome(
    MirrorEnvelope Envelope,
    MirrorApplyStatus Status,
    string? Reason = null);
