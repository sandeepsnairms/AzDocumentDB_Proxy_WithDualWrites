using AzDocDBProxy_DualWrt.Core.Mirror;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Applies a batch of decoded <see cref="MirrorEnvelope"/>s to DocumentDB. Implementations
/// must preserve per-<c>_id</c> ordering within the batch. Returns one
/// <see cref="MirrorApplyOutcome"/> per input envelope (in input order) so the caller
/// (session processor) can dispose each Service Bus message correctly. Throws only on
/// failures that are NOT envelope-specific (e.g. broker outages); the caller treats
/// thrown exceptions as transient for every envelope in the batch.
/// </summary>
public interface IMirrorApplier
{
    /// <summary>
    /// Apply <paramref name="batch"/>. All envelopes are expected to belong to the same
    /// SessionId (callers fan-in per session). The returned list has exactly
    /// <c>batch.Count</c> entries, in the same order.
    /// </summary>
    Task<IReadOnlyList<MirrorApplyOutcome>> ApplyAsync(IReadOnlyList<MirrorEnvelope> batch, CancellationToken cancellationToken);
}
