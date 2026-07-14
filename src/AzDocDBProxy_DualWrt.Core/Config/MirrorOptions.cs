namespace AzDocDBProxy_DualWrt.Core.Config;

/// <summary>
/// Mirror pipeline configuration. All three overflow policies are honored by the
/// blob-log sink; the spill journal (optional second tier) is wired via
/// <see cref="JournalOptions"/>.
/// </summary>
public sealed class MirrorOptions
{
    public const string SectionName = "Mirror";

    /// <summary>K in <c>sessionId = hash(_id) mod K</c>. Drives per-doc bucketing.</summary>
    public int SessionBucketCount { get; set; } = 256;

    /// <summary>Max envelopes the in-proc ring holds before overflow policy fires.</summary>
    public int RingCapacityEnvelopes { get; set; } = 10_000;

    /// <summary>How long the hot path will block waiting for ring capacity. Block policy only.</summary>
    public int BlockTimeoutMs { get; set; } = 1000;

    /// <summary>What happens when the ring is full (Fixes.md §3.1 overflow matrix).</summary>
    public OverflowPolicy OverflowPolicy { get; set; } = OverflowPolicy.Block;
}

public enum OverflowPolicy
{
    Block,
    Drop,
    RejectClient,
}
