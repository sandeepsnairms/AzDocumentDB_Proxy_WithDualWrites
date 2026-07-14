namespace AzDocDBProxy_DualWrt.Core.Config;

public enum UnknownCommandPolicy
{
    Reject,
    PassThrough,
}

/// <summary>
/// Router-level limits and policies. Per Fixes.md §1.2 and §3.6.
/// Bound to the <c>Router</c> section of configuration.
/// </summary>
public sealed class RouterOptions
{
    public const string SectionName = "Router";

    /// <summary>Maximum aggregation-pipeline payload accepted by the $out/$merge walker. Default 1 MiB.</summary>
    public int MaxPipelineBytes { get; set; } = 1 * 1024 * 1024;

    /// <summary>Maximum aggregation-pipeline depth. Default 50 stages.</summary>
    public int MaxPipelineDepth { get; set; } = 50;

    /// <summary>
    /// Legacy knob, retained for back-compat. The proxy always forwards unknown commands
    /// to the primary (never rejects); only DDL + CRUD are selected for mirroring.
    /// </summary>
    public UnknownCommandPolicy UnknownCommandPolicy { get; set; } = UnknownCommandPolicy.PassThrough;
}
