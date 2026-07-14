namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// Result of <see cref="IMirrorSink.EnqueueAsync"/>. Drives the §3.1 error-handling
/// matrix in the caller (the session loop). Maps to the <c>OverflowPolicy</c> options:
///
/// <list type="bullet">
///   <item><see cref="Accepted"/>: envelope is in the pipeline. Client gets primary's reply.</item>
///   <item><see cref="Dropped"/>: <c>overflow_policy=drop</c> kicked in. Client still gets primary's reply
///     (the write succeeded); a Warning is logged and the mirror metric counter increments.</item>
///   <item><see cref="Spilled"/>: ring was full but the envelope was durably persisted to the
///     spill journal. Caller treats this as accepted (the drain service will replay it once
///     the bus recovers); durability tracker remains pending.</item>
///   <item><see cref="Rejected"/>: <c>overflow_policy=reject_client</c> or <c>block</c>-timeout
///     and no spill capacity. Caller must suppress the primary reply and surface
///     MaxTimeMSExpired (code 50) instead.</item>
/// </list>
/// </summary>
public enum MirrorEnqueueOutcome
{
    Accepted,
    Dropped,
    Spilled,
    Rejected,
}
