namespace AzDocDBProxy_DualWrt.Worker.Config;

/// <summary>
/// Worker policy for handling a <c>target_missing</c> verdict (Fixes.md §2.4 +
/// <c>idempotency.target_missing_policy</c> in worker.yaml). Default <see cref="Dlq"/>
/// because a missing target on an update almost always means a lost insert upstream
/// — operator action is required.
/// </summary>
public enum TargetMissingPolicy
{
    /// <summary>Dead-letter the envelope immediately with reason <c>target_missing</c>.</summary>
    Dlq = 0,

    /// <summary>
    /// Abandon the message so SB redelivers; after <c>MaxDeliveryCount</c> the queue's
    /// native DLQ takes over. Use only if the upstream is known to be eventually
    /// consistent and a missing target may resolve itself.
    /// </summary>
    RetryWithBackoff = 1,
}
