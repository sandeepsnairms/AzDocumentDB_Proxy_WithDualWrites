namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Snapshot of the proxy's view of the cluster's negotiated wire-protocol parameters,
/// used by the hello synthesizer (Fixes.md §2.2 + §2.3).
///
/// The proxy advertises the **intersection** of its supported range and what the backends
/// report. A health-probe service refreshes this on a timer; the synthesizer reads
/// the latest snapshot per request.
/// </summary>
public sealed record BackendCapabilities
{
    /// <summary>Highest wire version the proxy itself implements (Fixes.md §2.3).</summary>
    public const int ProxySupportedMaxWireVersion = 17;

    /// <summary>Lowest wire version the proxy itself implements (Fixes.md §2.3).</summary>
    public const int ProxySupportedMinWireVersion = 4;

    /// <summary>Effective <c>maxWireVersion</c> the proxy advertises (Fixes.md §2.3).</summary>
    public required int MaxWireVersion { get; init; }

    /// <summary>Effective <c>minWireVersion</c> the proxy advertises (Fixes.md §2.3).</summary>
    public required int MinWireVersion { get; init; }

    /// <summary>BSON document size cap advertised in hello (Mongo default 16 MiB).</summary>
    public int MaxBsonObjectSizeBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>OP_MSG envelope size cap advertised in hello (Mongo default 48 MiB).</summary>
    public int MaxMessageSizeBytes { get; init; } = 48_000_000;

    /// <summary>Bulk write batch size cap advertised in hello.</summary>
    public int MaxWriteBatchSize { get; init; } = 100_000;

    /// <summary>
    /// Cluster-cached SCRAM mechanisms (from the startup probe per Fixes.md §2.2).
    /// Echoed back when a hello request specifies <c>saslSupportedMechs</c>.
    /// </summary>
    public required IReadOnlyList<string> SaslSupportedMechs { get; init; }

    /// <summary>
    /// Logical-session timeout the cluster advertises. Default 30 min matches Mongo's
    /// canonical value.
    /// </summary>
    public int LogicalSessionTimeoutMinutes { get; init; } = 30;

    /// <summary>
    /// Proxy build identifier surfaced in <c>buildInfo</c> replies. Free-form; intended
    /// to make divergence visible in `dwp_*` dashboards.
    /// </summary>
    public string ProxyVersion { get; init; } = "0.1.0-dev";

    /// <summary>Sensible defaults for first-boot before the health probe runs.</summary>
    public static BackendCapabilities Default { get; } = new()
    {
        MaxWireVersion = 17,
        MinWireVersion = ProxySupportedMinWireVersion,
        SaslSupportedMechs = new[] { "SCRAM-SHA-256", "SCRAM-SHA-1" },
    };
}

/// <summary>
/// Read-only view onto the latest <see cref="BackendCapabilities"/> snapshot. The proxy
/// host registers a single implementation; the (future) health probe updates it.
/// </summary>
public interface IBackendCapabilitiesProvider
{
    BackendCapabilities Current { get; }
}
