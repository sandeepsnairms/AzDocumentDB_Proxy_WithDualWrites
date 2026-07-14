namespace AzDocDBProxy_DualWrt.Worker.Config;

/// <summary>
/// Options for the worker-side mirror collator (PLAN.md Phase 1). The collator sits between
/// the <c>SessionBatcher</c> and the <c>MongoBulkMirrorApplier</c> and buffers CRUD envelopes
/// per <c>(db, coll)</c> until either <see cref="FlushIntervalMs"/> elapses or
/// <see cref="FlushMaxDocs"/> envelopes have accumulated for that pair. On flush, the buffered
/// envelopes are dispatched to the inner applier as one batch (chunked by
/// <see cref="MaxBulkBatchSize"/>) so the secondary cluster receives larger, fewer bulks.
///
/// DDL envelopes are never collated: when one arrives, any pending CRUD for the affected
/// <c>(db, coll)</c> is drained and applied first (barrier), then the DDL runs inline.
///
/// When <see cref="Enabled"/> is false the collator is not registered and the worker
/// preserves the legacy per-session-immediate-bulk apply path.
/// </summary>
public sealed class WorkerCollatorOptions
{
    public const string SectionName = "Collator";

    /// <summary>
    /// When true, the collator decorator wraps <c>MongoBulkMirrorApplier</c>. When false the
    /// session batcher calls the inner applier directly (today's behavior).
    /// </summary>
    public bool Enabled { get; set; }

    /// <summary>
    /// Maximum age in milliseconds of the oldest envelope in a per-<c>(db, coll)</c> buffer
    /// before it is force-flushed. Default 120 000 (2 min). Cap suggested at 4 min so the
    /// Service Bus message lock (max 5 min after auto-renewal) cannot expire mid-flush.
    /// </summary>
    public int FlushIntervalMs { get; set; } = 120_000;

    /// <summary>
    /// Maximum number of envelopes accumulated for a single <c>(db, coll)</c> before a
    /// size-triggered flush fires. Default 50 000.
    /// </summary>
    public int FlushMaxDocs { get; set; } = 50_000;

    /// <summary>
    /// Maximum number of <c>(db, coll)</c> flushes that may run concurrently on this worker
    /// replica. Default 8. Limits parallel bulk writes against the secondary cluster.
    /// </summary>
    public int MaxParallelCollections { get; set; } = 8;

    /// <summary>
    /// Maximum number of envelopes handed to the inner applier in a single <c>ApplyAsync</c>
    /// call. Drained per-<c>(db, coll)</c> buffers larger than this are chunked. Default 500.
    /// </summary>
    public int MaxBulkBatchSize { get; set; } = 500;

    /// <summary>
    /// When a single <c>(db, coll)</c> flush chunks into multiple sub-batches, this many
    /// sub-batches may execute in parallel against the secondary. Envelopes are sharded by
    /// <c>SessionId</c> (which is <c>hash(_id) mod K</c>) so all writes for the same document
    /// stay in the same shard and per-document ordering is preserved. Default 4. Set to 1
    /// to keep the legacy serial-chunk behavior. Combined bulk-write concurrency against a
    /// single collection = <c>MaxBulkParallelismPerCollection × active workers holding that
    /// collection's lanes</c>.
    /// </summary>
    public int MaxBulkParallelismPerCollection { get; set; } = 4;

    /// <summary>
    /// How often the background flush loop wakes to inspect buffers. Smaller values reduce
    /// the size-trigger latency at the cost of more empty-scan cycles. Default 500.
    /// </summary>
    public int FlushPollIntervalMs { get; set; } = 500;

    /// <summary>
    /// PLAN.md Phase 3: maximum lifetime of an open transaction's per-<c>(lsid, txnNumber)</c>
    /// buffer before the watchdog drops its pending envelopes as
    /// <c>TransientFailure</c> (which lets SB redeliver and ultimately DLQ). Guards against
    /// a stuck client that committed/aborted on the primary but the control envelope never
    /// reached the worker. Default 60 000 (60 s).
    /// </summary>
    public int TxnTimeoutMs { get; set; } = 60_000;
}
