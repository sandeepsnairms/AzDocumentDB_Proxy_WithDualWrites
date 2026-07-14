namespace AzDocDBProxy_DualWrt.Mirror.Blob;

/// <summary>
/// Configuration for the blob-log mirror transport.
///
/// Auth: <see cref="AccountUri"/> + managed identity (UAMI via <c>AZURE_CLIENT_ID</c>, falling
/// back to <c>DefaultAzureCredential</c>) is the production path. <see cref="ConnectionString"/>
/// is an explicit dev/E2E fallback (Azurite). When both are set, <see cref="AccountUri"/> wins
/// and the connection string is ignored.
/// </summary>
public sealed class BlobMirrorOptions
{
    public const string SectionName = "BlobMirror";

    /// <summary>
    /// Master on/off switch for the proxy's mirror pipeline. When <c>false</c>, the proxy
    /// registers a no-op sink and writes NOTHING to the blob log — even when
    /// <see cref="AccountUri"/> / <see cref="ConnectionString"/> are set. Use this to run
    /// the proxy as a pure pass-through (e.g. the "no dual writes" migration phases) without
    /// accumulating undrained envelopes. Default <c>true</c> (mirror active when configured).
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Pre-build the real (but gated) mirror sink even while <see cref="Enabled"/> is
    /// <c>false</c>, so the mirror can be turned on <b>in place</b> at the migration Step 3
    /// flip without a proxy restart (the sink is a DI singleton chosen at startup — a plain
    /// disabled mirror gets a no-op sink that can't be upgraded without rebuilding the host).
    /// When <c>true</c> the proxy builds the real sink and wraps it in the runtime gate; no
    /// data envelopes are written until <see cref="Enabled"/> flips to <c>true</c> via the
    /// runtime ConfigMap. Set only during the staging deploy. Default <c>false</c>.
    /// </summary>
    public bool StageForSwitchover { get; set; }

    /// <summary>
    /// Storage account service URI, e.g. <c>https://myacct.blob.core.windows.net</c>.
    /// REQUIRED in production paths. Set both this AND <see cref="ContainerName"/>.
    /// </summary>
    public string? AccountUri { get; set; }

    /// <summary>
    /// Container the proxy writes to. The same container is read by either the proxy's own
    /// in-process drainer (co-located worker design) or by a separate worker pool.
    /// </summary>
    public string ContainerName { get; set; } = "dwp-mirror-log";

    /// <summary>
    /// Dev-only convenience. When set AND <see cref="AccountUri"/> is null, the client uses
    /// connection-string auth (intended for Azurite). Never set this in production.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// Stable replica identifier. Drives the folder layout <c>R{ReplicaId}/L{lane}/...</c>.
    /// Two replicas MUST NEVER share an id. Falls back to <c>HOSTNAME</c> when unset.
    /// </summary>
    public string? ReplicaId { get; set; }

    /// <summary>K in <c>lane = hash(_id) mod K</c>. Drives per-_id ordering granularity.</summary>
    public int LaneCount { get; set; } = 32;

    /// <summary>Max envelopes the writer packs into a single blob before flushing.</summary>
    public int BatchSize { get; set; } = 500;

    /// <summary>Idle time before the writer flushes a partial batch.</summary>
    public int FlushIntervalMs { get; set; } = 50;

    /// <summary>Folder-lease duration in seconds. Renewed every <c>Duration / 3</c>.</summary>
    public int LeaseDurationSeconds { get; set; } = 30;

    /// <summary>
    /// How often the drain service rescans the container for new replica folders to lease.
    /// Lower = faster takeover after a crash. Higher = less storage chatter.
    /// </summary>
    public int JanitorIntervalSeconds { get; set; } = 5;

    /// <summary>Reader poll cadence when there's nothing new in a lane.</summary>
    public int ReaderPollIntervalMs { get; set; } = 100;

    /// <summary>When true, the reader deletes processed blobs after advancing the checkpoint.</summary>
    public bool DeleteAfterApply { get; set; } = true;

    /// <summary>
    /// Maximum number of lane leases one drainer instance may hold at the same time. Each
    /// lane <c>R{Rid}/L{lane}</c> is a separate lease unit under the lane-scoped drain
    /// design, so total lease units = <c>ProxyReplicas × LaneCount</c>. Set to
    /// <c>ceil(P·L / W)</c> to spread work evenly across a fleet of W workers.
    /// <c>0</c> (default) = unlimited (greedy: one worker may take every lane it can lease).
    /// </summary>
    public int MaxLeasesPerDrainer { get; set; }

    /// <summary>
    /// Cadence at which the sink refreshes the per-replica <c>_heartbeat</c> blob so drainers can
    /// distinguish live proxy folders from orphaned ones left behind after pod / revision churn.
    /// Set to <c>0</c> to disable heartbeating (legacy behavior: every folder is considered live).
    /// </summary>
    public int HeartbeatIntervalSeconds { get; set; } = 15;

    /// <summary>
    /// Drainers ignore a replica folder when its <c>_heartbeat</c> is missing or older than this.
    /// Should be at least <c>3 &#215; HeartbeatIntervalSeconds</c> to tolerate one missed tick plus
    /// network jitter. <c>0</c> = disabled (legacy behavior).
    /// </summary>
    public int FolderStaleAfterSeconds { get; set; } = 60;

    /// <summary>
    /// Drainers delete a replica folder (all lanes, checkpoints, and the <c>_heartbeat</c> marker)
    /// when its heartbeat is older than this. Housekeeping only — a folder that hasn't heartbeated
    /// in this window has almost certainly lost its writer and any leftover blobs are unreachable
    /// data. <c>0</c> = disabled (legacy behavior: orphan folders accumulate forever).
    /// </summary>
    public int FolderTombstoneAfterSeconds { get; set; } = 600;

    /// <summary>
    /// A drainer that has held a folder lease for this long without any lane reader making progress
    /// voluntarily releases the lease so the folder can be reconsidered on the next janitor scan.
    /// Guards against a drainer camping on a folder whose writer briefly paused and letting the
    /// other worker replicas sit idle. <c>0</c> = disabled (hold forever until lease expires).
    /// </summary>
    public int IdleLeaseReleaseSeconds { get; set; } = 120;
}
