namespace AzDocDBProxy_DualWrt.Core.Mirror;

/// <summary>
/// Accepts mirror envelopes from the proxy hot path. Implementations decide what
/// backpressure / overflow / persistence semantics apply (see Fixes.md §3.1 + §4.2 + §5.5).
/// </summary>
public interface IMirrorSink
{
    /// <summary>
    /// Hands the envelope to the dispatch pipeline. The returned <see cref="MirrorEnqueueOutcome"/>
    /// tells the caller how to react per the configured <c>OverflowPolicy</c>:
    /// <list type="bullet">
    ///   <item><see cref="MirrorEnqueueOutcome.Accepted"/>: queued, no action needed.</item>
    ///   <item><see cref="MirrorEnqueueOutcome.Dropped"/>: silently dropped per <c>drop</c> policy;
    ///     caller continues to deliver the primary reply to the client.</item>
    ///   <item><see cref="MirrorEnqueueOutcome.Rejected"/>: rejected per <c>reject_client</c> policy
    ///     or block-timeout expiry; caller must suppress the primary reply and surface
    ///     <c>MaxTimeMSExpired</c> (code 50) to the client.</item>
    /// </list>
    /// </summary>
    ValueTask<MirrorEnqueueOutcome> EnqueueAsync(MirrorEnvelope envelope, CancellationToken cancellationToken);
}

/// <summary>
/// Test/bootstrap sink: counts envelopes, never overflows. Production code uses
/// <c>ChannelMirrorDispatcher</c> wired to the Service Bus sender.
/// </summary>
public sealed class NoopMirrorSink : IMirrorSink
{
    private long _accepted;

    public long Accepted => Interlocked.Read(ref _accepted);

    public ValueTask<MirrorEnqueueOutcome> EnqueueAsync(MirrorEnvelope envelope, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        Interlocked.Increment(ref _accepted);
        return ValueTask.FromResult(MirrorEnqueueOutcome.Accepted);
    }
}
