namespace AzDocDBProxy_DualWrt.Core.Config;

/// <summary>
/// What to do with DDL commands (create / drop / createIndexes / ...). The default is
/// <see cref="Mirror"/>: schema-level ops in <see cref="Wire.DdlCommands.MirrorableSet"/>
/// are forwarded to primary AND replayed against the secondary by the worker via
/// <c>runCommand</c>. Operators can fall back to the earlier <see cref="Reject"/> or
/// <see cref="PrimaryOnlyWarn"/> behaviors when stricter handling is required.
/// </summary>
public enum DdlPolicy
{
    /// <summary>
    /// Forward mirrorable DDL to primary and enqueue an envelope so the worker replays
    /// it against the secondary (default). Non-mirrorable DDL (cluster-only or
    /// irreversible commands such as <c>reshardCollection</c>) still follows the
    /// <see cref="Reject"/> path.
    /// </summary>
    Mirror,

    /// <summary>Reject every DDL command with a synthetic Unauthorized reply.</summary>
    Reject,

    /// <summary>
    /// Forward to primary only and log a warning per call. Only honored for commands listed in
    /// <see cref="DdlOptions.AllowCommands"/>; everything else still gets the Reject path.
    /// </summary>
    PrimaryOnlyWarn,
}

/// <summary>
/// DDL handling configuration per Fixes.md §1.5.
/// </summary>
public sealed class DdlOptions
{
    public const string SectionName = "Ddl";

    public DdlPolicy Policy { get; set; } = DdlPolicy.Mirror;

    /// <summary>
    /// Per-command opt-in allowlist consulted when <see cref="Policy"/> is
    /// <see cref="DdlPolicy.PrimaryOnlyWarn"/>. Case-insensitive match against the
    /// command name. Empty list means <em>no</em> DDL is forwarded.
    /// </summary>
    public IList<string> AllowCommands { get; set; } = new List<string>();
}
