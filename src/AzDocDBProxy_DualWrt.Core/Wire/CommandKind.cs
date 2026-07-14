namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Coarse-grained command category used by the router to choose backend +
/// mirror behaviour. Aggregate-specific sub-classification (with/without
/// $out/$merge) happens in a Phase 4 walker layered on top.
/// </summary>
public enum CommandKind
{
    Hello,           // hello / isMaster / ismaster — handshake. See Fixes.md §2.2.
    SaslStart,
    SaslContinue,
    Logout,
    Read,            // find, count, distinct, aggregate, listIndexes/Collections, dbStats, collStats, getMore, killCursors, ...
    Write,           // insert, update, delete
    FindAndModify,   // findAndModify — Phase 4 sub-classifies Type A..E (Fixes.md §2.5)
    Ddl,             // create/drop/createIndexes/... — Fixes.md §1.5 (default policy: reject)
    Transaction,     // commit/abort — forwarded to primary, NOT mirrored (Fixes.md §1.1)
    Admin,           // ping, buildInfo, serverStatus, ... — forward to primary; never mirror
    Unknown,         // not in our table — router policy decides (reject vs pass-through)
}

public readonly record struct CommandClassification(string Name, CommandKind Kind);
