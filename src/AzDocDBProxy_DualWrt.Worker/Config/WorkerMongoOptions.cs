namespace AzDocDBProxy_DualWrt.Worker.Config;

/// <summary>
/// Worker-side Azure DocumentDB configuration.
///
/// Per <see href="../../../../docs/Fixes.md">Fixes.md §6</see> (line 942), DocumentDB
/// Azure DocumentDB does not (yet) support Managed Identity for the wire protocol.
/// The production pattern is therefore:
///   1. Worker pod has its own Managed Identity with <c>Key Vault Secrets User</c>
///      scoped to a single secret URI (<c>https://&lt;vault&gt;/secrets/documentdb-conn-str</c>).
///   2. Worker resolves the connection string from Key Vault at startup.
///   3. The resolved string is used with <c>MongoClient(string)</c>.
///
/// Set <see cref="UriSecretRef"/> in production. <see cref="Uri"/> is a dev/E2E
/// fallback only and triggers a loud warning at startup.
///
/// Properties intentionally use <c>{ get; set; }</c> — see note on <c>WorkerServiceBusOptions</c>.
/// </summary>
public sealed class WorkerMongoOptions
{
    public const string SectionName = "Mongo";

    /// <summary>
    /// Key Vault secret reference. Format:
    /// <c>https://&lt;vault-name&gt;.vault.azure.net/secrets/&lt;secret-name&gt;</c>
    /// or shorthand <c>kv://&lt;vault-name&gt;/&lt;secret-name&gt;</c>.
    /// </summary>
    public string UriSecretRef { get; set; } = "";

    /// <summary>Direct connection URI. Dev/E2E only. Emits a loud warning.</summary>
    public string Uri { get; set; } = "";

    /// <summary>Max ops per single bulk write to DocumentDB.</summary>
    public int MaxBulkBatchSize { get; set; } = 500;

    /// <summary>
    /// false → use <c>BulkWriteOptions { IsOrdered = false }</c>; lets MongoDB.Driver
    /// fan out per-op errors instead of stopping at the first failure.
    /// </summary>
    public bool BulkOrdered { get; set; }

    /// <summary>Timeout for a single bulk apply against DocumentDB.</summary>
    public int ApplyTimeoutMs { get; set; } = 30_000;

    /// <summary>
    /// Diagnostic switch: when true the applier skips the actual <c>BulkWriteAsync</c>
    /// to DocumentDB and synthesizes <c>Completed</c> outcomes. Used to isolate worker
    /// pipeline throughput (SB receive + batcher + dispatch) from secondary-cluster
    /// write latency. NEVER enable in production — silent data loss.
    /// </summary>
    public bool NoopApply { get; set; }

    /// <summary>
    /// Disposition for envelopes the applier flags as <c>target_missing</c>
    /// (guarded update returned <c>matched=0</c> and the per-_id probe found no doc).
    /// Maps to worker.yaml <c>idempotency.target_missing_policy</c>. Default <c>Dlq</c>.
    /// </summary>
    public TargetMissingPolicy TargetMissingPolicy { get; set; } = TargetMissingPolicy.Dlq;
}
