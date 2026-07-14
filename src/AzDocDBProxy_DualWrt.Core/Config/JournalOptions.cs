namespace AzDocDBProxy_DualWrt.Core.Config;

/// <summary>
/// Configuration for the on-disk spill journal (Fixes.md §5.5). The journal is a
/// node-local, ephemeral, best-effort buffer that sits between the in-proc mirror
/// ring and the Service Bus sender. Operators who need zero loss MUST use
/// <see cref="JournalMode.Sync"/>.
/// </summary>
public sealed class JournalOptions
{
    public const string SectionName = "Journal";

    /// <summary>
    /// Off (no spill — ring overflow goes straight to <c>OverflowPolicy</c>), Async
    /// (append-only, no fsync per write — ≤ 10 ms loss window on SIGKILL), or Sync
    /// (fsync per write — durable but +100–300 µs per write).
    /// </summary>
    public JournalMode Mode { get; set; } = JournalMode.Off;

    /// <summary>
    /// Storage backend for the spill journal. <see cref="JournalBackend.Local"/> uses an
    /// append-only file at <see cref="SpillPath"/> (bounded by <see cref="MaxBytes"/>);
    /// <see cref="JournalBackend.AzureBlob"/> uses an Append Blob with effectively unlimited
    /// capacity (Managed Identity via <c>AZURE_CLIENT_ID</c>, falling back to
    /// <c>DefaultAzureCredential</c>).
    /// </summary>
    public JournalBackend Backend { get; set; } = JournalBackend.Local;

    /// <summary>
    /// Filesystem path to the spill data file. Helm chart mounts an emptyDir at
    /// <c>/var/lib/dwp/spill</c>. Empty string disables spill (equivalent to <see cref="JournalMode.Off"/>).
    /// </summary>
    public string SpillPath { get; set; } = "";

    /// <summary>Maximum on-disk size before the journal refuses new writes. Default 2 GiB.</summary>
    public long MaxBytes { get; set; } = 2L * 1024 * 1024 * 1024;

    /// <summary>
    /// Blob service URI for the Append Blob spill backend (e.g.
    /// <c>https://acct.blob.core.windows.net</c>). Required when <see cref="Backend"/> is
    /// <see cref="JournalBackend.AzureBlob"/>.
    /// </summary>
    public string BlobAccountUri { get; set; } = "";

    /// <summary>Container that holds spill blobs. Created on first use if missing. Default <c>dwp-spill</c>.</summary>
    public string BlobContainer { get; set; } = "dwp-spill";

    /// <summary>
    /// Prefix applied to every spill blob name. Final blob name is
    /// <c>{prefix}/{replicaId}/{utc-iso-stamp}-{guid}.bin</c>.
    /// </summary>
    public string BlobNamePrefix { get; set; } = "spill";

    /// <summary>
    /// Identifier for this replica (used as the second path segment so each replica writes to
    /// its own blob). Defaults to the pod / container hostname; empty falls back to a process
    /// GUID.
    /// </summary>
    public string BlobReplicaId { get; set; } = "";

    /// <summary>
    /// Maximum number of serialized frames the in-process channel will hold before
    /// <c>TryWrite</c> returns <c>false</c>. Each frame is ~1 KiB so the default ≈ 100 MiB
    /// of in-memory backlog while the appender flushes to the blob.
    /// </summary>
    public int BlobBufferEnvelopes { get; set; } = 100_000;

    /// <summary>
    /// Maximum delay before the appender flushes a partially-filled block to the blob, even
    /// if the block is below <see cref="BlobMaxBlockBytes"/>. Default 50 ms.
    /// </summary>
    public int BlobFlushIntervalMs { get; set; } = 50;

    /// <summary>
    /// Maximum bytes packed into a single AppendBlock call. The Azure cap is 4 MiB; the
    /// default leaves headroom so a single oversized frame never exceeds the cap.
    /// </summary>
    public int BlobMaxBlockBytes { get; set; } = 3 * 1024 * 1024 + 512 * 1024; // 3.5 MiB

    /// <summary>
    /// Maximum bytes downloaded by a single <c>ReadBatchAsync</c> call. Larger = fewer
    /// round-trips, more memory. Default 8 MiB.
    /// </summary>
    public int BlobReadChunkBytes { get; set; } = 8 * 1024 * 1024;
}

public enum JournalMode
{
    Off,
    Async,
    Sync,
}

public enum JournalBackend
{
    /// <summary>Append-only file on local disk (node-local, capped by <c>MaxBytes</c>).</summary>
    Local,
    /// <summary>Azure Append Blob (effectively unlimited capacity, Managed Identity auth).</summary>
    AzureBlob,
}
