using AzDocDBProxy_DualWrt.Core.Config;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Maps a Mongo command name to a <see cref="CommandKind"/> and applies the
/// classifier-level wire gates from Fixes.md §3.6 (moreToCome on writes,
/// exhaustAllowed on getMore, unknown-command policy).
/// </summary>
public static class CommandClassifier
{
    private static readonly Dictionary<string, CommandKind> Table =
        new(StringComparer.OrdinalIgnoreCase)
        {
            // Hello / handshake
            ["hello"] = CommandKind.Hello,
            ["isMaster"] = CommandKind.Hello,
            ["ismaster"] = CommandKind.Hello,

            // SASL
            ["saslStart"] = CommandKind.SaslStart,
            ["saslContinue"] = CommandKind.SaslContinue,
            ["logout"] = CommandKind.Logout,

            // Reads
            ["find"] = CommandKind.Read,
            ["aggregate"] = CommandKind.Read,
            ["count"] = CommandKind.Read,
            ["distinct"] = CommandKind.Read,
            ["listIndexes"] = CommandKind.Read,
            ["listCollections"] = CommandKind.Read,
            ["listDatabases"] = CommandKind.Read,
            ["dbStats"] = CommandKind.Read,
            ["collStats"] = CommandKind.Read,
            ["getMore"] = CommandKind.Read,
            ["killCursors"] = CommandKind.Read,
            ["explain"] = CommandKind.Read,

            // Writes
            ["insert"] = CommandKind.Write,
            ["update"] = CommandKind.Write,
            ["delete"] = CommandKind.Write,
            ["findAndModify"] = CommandKind.FindAndModify,
            ["findandmodify"] = CommandKind.FindAndModify,

            // DDL — Fixes.md §1.5
            ["create"] = CommandKind.Ddl,
            ["drop"] = CommandKind.Ddl,
            ["dropDatabase"] = CommandKind.Ddl,
            ["createIndexes"] = CommandKind.Ddl,
            ["dropIndexes"] = CommandKind.Ddl,
            ["renameCollection"] = CommandKind.Ddl,
            ["collMod"] = CommandKind.Ddl,

            // Transactions — Fixes.md §1.1
            ["commitTransaction"] = CommandKind.Transaction,
            ["abortTransaction"] = CommandKind.Transaction,

            // Admin (forward, never mirror)
            ["ping"] = CommandKind.Admin,
            ["buildInfo"] = CommandKind.Admin,
            ["buildinfo"] = CommandKind.Admin,
            ["getLog"] = CommandKind.Admin,
            ["serverStatus"] = CommandKind.Admin,
            ["hostInfo"] = CommandKind.Admin,
            ["whatsmyuri"] = CommandKind.Admin,
            ["connectionStatus"] = CommandKind.Admin,
            ["getCmdLineOpts"] = CommandKind.Admin,
            ["getParameter"] = CommandKind.Admin,
            ["endSessions"] = CommandKind.Admin,
            ["refreshSessions"] = CommandKind.Admin,
        };

    public static CommandClassification Classify(string name, RouterOptions router)
    {
        ArgumentNullException.ThrowIfNull(router);

        // Always forward to primary: unknown commands are classified as Unknown so the
        // proxy passes them through verbatim. Only DDL + CRUD are selected for mirroring
        // downstream; everything else is forwarded but not replicated.
        return Table.TryGetValue(name, out CommandKind kind)
            ? new CommandClassification(name, kind)
            : new CommandClassification(name, CommandKind.Unknown);
    }

    /// <summary>
    /// Classifier-level wire gates from Fixes.md §3.6: <c>moreToCome</c> is incompatible
    /// with any command we mirror (we need <c>operationTime</c> from the reply); and
    /// <c>exhaustAllowed</c> is incompatible with <c>getMore</c> (we reserve the cursor
    /// backend socket; see §2.1).
    /// </summary>
    public static void GateClassifierLevel(in CommandClassification classification, OpMsgFlags flags)
    {
        if ((flags & OpMsgFlags.MoreToCome) != 0 &&
            classification.Kind is CommandKind.Write or CommandKind.FindAndModify)
        {
            throw new FrameParseException(
                FrameRejectReason.UnsupportedFlagOnCommand,
                MongoErrorCode.FailedToParse,
                $"AzDocDBProxy_DualWrt: moreToCome not supported on '{classification.Name}' (mirror requires primary operationTime)");
        }

        if ((flags & OpMsgFlags.ExhaustAllowed) != 0 &&
            string.Equals(classification.Name, "getMore", StringComparison.OrdinalIgnoreCase))
        {
            throw new FrameParseException(
                FrameRejectReason.UnsupportedFlagOnCommand,
                MongoErrorCode.FailedToParse,
                "AzDocDBProxy_DualWrt: exhaustAllowed not supported on getMore (breaks per-cursor backend socket reservation)");
        }
    }
}
