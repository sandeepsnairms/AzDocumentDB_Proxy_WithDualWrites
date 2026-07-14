namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// PLAN.md Phase 4 — per-envelope durability ack for the opt-in synchronous
/// <c>writeConcern:{w:"secondary"}</c> path. The proxy attaches a tracker to a
/// mirror envelope and awaits <see cref="Task"/> before writing the primary's
/// reply to the client. The mirror pipeline marks the tracker:
/// <list type="bullet">
///   <item>
///     <see cref="MarkServiceBusAcked"/>: Service Bus <c>SendBatchAsync</c> returned
///     successfully. The strongest durability guarantee the proxy can offer.
///   </item>
///   <item>
///     <see cref="MarkSpillCommitted"/>: Service Bus rejected or was unavailable but the
///     envelope was accepted into the spill journal. The journal drain service will
///     deliver it once Service Bus recovers.
///   </item>
///   <item>
///     <see cref="MarkUnavailable"/>: both paths failed. Caller must surface a write
///     error to the client (code 134, <c>WriteConcernFailed</c>).
///   </item>
/// </list>
/// Trackers are single-shot: only the first <c>Mark*</c> wins. Subsequent calls are
/// silently no-op so the mirror pipeline doesn't need to coordinate exactly-once
/// signaling across Service Bus + spill paths.
/// </summary>
public sealed class MirrorDurabilityTracker
{
    private readonly TaskCompletionSource<MirrorDurabilityStatus> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task<MirrorDurabilityStatus> Task => _tcs.Task;

    public void MarkServiceBusAcked() => _tcs.TrySetResult(MirrorDurabilityStatus.ServiceBusAcked);

    public void MarkSpillCommitted() => _tcs.TrySetResult(MirrorDurabilityStatus.SpillCommitted);

    public void MarkUnavailable() => _tcs.TrySetResult(MirrorDurabilityStatus.Unavailable);
}

public enum MirrorDurabilityStatus
{
    ServiceBusAcked = 0,
    SpillCommitted = 1,
    Unavailable = 2,
}
