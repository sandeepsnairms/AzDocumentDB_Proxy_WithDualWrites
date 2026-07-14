namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// The fixed set of commands the proxy treats as DDL per Fixes.md §1.5 — schema-level
/// operations that change a collection's or database's structure. Not configurable;
/// operators tune <c>DdlOptions.AllowCommands</c> instead.
/// </summary>
public static class DdlCommands
{
    /// <summary>Canonical DDL command names from Fixes.md §1.5.</summary>
    public static readonly IReadOnlySet<string> AffectedSet = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
    {
        "create",
        "drop",
        "createIndexes",
        "dropIndexes",
        "collMod",
        "renameCollection",
        "dropDatabase",
        "createSearchIndexes",
        "updateSearchIndex",
        "dropSearchIndex",
        "shardCollection",
        "reshardCollection",
        "refineCollectionShardKey",
        "setFeatureCompatibilityVersion",
        "convertToCapped",
    };

    /// <summary>
    /// DDL commands the worker is allowed to replay against the secondary via
    /// <c>runCommand</c>. Subset of <see cref="AffectedSet"/>; excludes cluster-only or
    /// irreversible commands (resharding, FCV, capped conversion, search-index ops that
    /// depend on backend feature support).
    /// </summary>
    public static readonly IReadOnlySet<string> MirrorableSet = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
    {
        "create",
        "drop",
        "createIndexes",
        "dropIndexes",
        "collMod",
        "renameCollection",
        "dropDatabase",
    };

    public static bool IsDdl(string commandName) => AffectedSet.Contains(commandName);

    public static bool IsMirrorable(string commandName) => MirrorableSet.Contains(commandName);
}
