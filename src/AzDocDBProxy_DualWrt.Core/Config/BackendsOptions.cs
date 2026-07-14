namespace AzDocDBProxy_DualWrt.Core.Config;

/// <summary>
/// Backend forwarding configuration. The proxy is a single-upstream pass-through:
/// every accepted client command is forwarded to <see cref="PrimaryWrite"/> with the
/// client's own SCRAM-authenticated bytes. There is no proxy-side authentication to
/// the backend (TLS, when enabled, is transport-only — SCRAM still runs end-to-end
/// between the client and the backend). Writes are additionally mirrored to Service
/// Bus for the worker to apply against the secondary backend.
/// </summary>
public sealed class BackendsOptions
{
    public const string SectionName = "Backends";

    /// <summary>
    /// Upstream MongoDB-compatible backend that every client command is forwarded to.
    /// The <see cref="BackendEndpoint.ForwardEndpoint"/> (and its TLS/SRV settings) is
    /// hot-reloadable via the runtime config file (a mounted ConfigMap), so the migration
    /// Step 3 primary flip can be triggered in place — no pod restart. Only <b>new</b>
    /// sessions observe a change; sessions already forwarding keep their upstream socket
    /// (a live SCRAM-authenticated wire session cannot be re-pointed mid-stream), so the
    /// fleet drains onto the new primary as clients reconnect.
    /// </summary>
    public BackendEndpoint PrimaryWrite { get; set; } = new();

    /// <summary>Health-probe cadence (Fixes.md §2.2). 10s matches the spec default.</summary>
    public int ProbeIntervalMs { get; set; } = 10_000;

    /// <summary>
    /// Value passed in the probe's <c>saslSupportedMechs</c> field. Conventionally a
    /// non-existent user (<c>admin.__dwp_probe__</c>) so the backend returns its
    /// cluster-default mechanisms.
    /// </summary>
    public string ProbeSaslSupportedMechs { get; set; } = "admin.__dwp_probe__";
}

public sealed class BackendEndpoint
{
    /// <summary>host:port. Used to dial per-client forwarding sockets.</summary>
    public string ForwardEndpoint { get; set; } = "";

    /// <summary>Health-probe-only URI; never used for client traffic.</summary>
    public string HealthProbeUri { get; set; } = "";

    public int ConnectTimeoutMs { get; set; } = 5000;
    public int SendTimeoutMs { get; set; } = 30000;
    public int ReceiveTimeoutMs { get; set; } = 30000;

    /// <summary>
    /// When true, treat <see cref="ForwardEndpoint"/> as a bare FQDN (no port) and
    /// resolve the actual dial target via a <c>_mongodb._tcp.&lt;host&gt;</c> SRV lookup at
    /// dial time. This matches <c>mongodb+srv://</c> driver semantics and is required
    /// for Azure DocumentDB (the user-facing FQDN has no A record — the SRV target
    /// host can also change on cluster restart/scale/failover). Defaults to false; when
    /// false, <see cref="ForwardEndpoint"/> is a literal <c>host:port</c>.
    /// </summary>
    public bool UseSrv { get; set; }

    /// <summary>
    /// When true, wrap the outbound TCP socket in an <c>SslStream</c> and authenticate
    /// as a client against the backend before forwarding any bytes. Required for any
    /// MongoDB-compatible service that mandates TLS on the wire (Azure DocumentDB
    /// at <c>*.mongocluster.cosmos.azure.com:10260</c> being the primary case).
    /// Default <c>false</c> for back-compat with plaintext mongod-style backends.
    /// </summary>
    public bool UseTls { get; set; }

    /// <summary>
    /// SNI / certificate-validation hostname used when <see cref="UseTls"/> is true.
    /// Defaults to the host portion of <see cref="ForwardEndpoint"/> when null/empty.
    /// Override only when the dial host (e.g. an IP or LB DNS name) differs from the
    /// name on the server's certificate.
    /// </summary>
    public string? TlsServerName { get; set; }
}
