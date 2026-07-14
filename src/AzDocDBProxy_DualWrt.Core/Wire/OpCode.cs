namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// MongoDB wire-protocol opcodes. Per Fixes.md §3.6 only <see cref="Msg"/> is accepted
/// at the framer level; the rest are present so we can produce precise reject reasons.
/// </summary>
public enum OpCode
{
    Reply = 1,           // legacy server→client
    Update = 2001,       // legacy
    Insert = 2002,       // legacy
    Query = 2004,        // legacy
    GetMore = 2005,      // legacy
    Delete = 2006,       // legacy
    KillCursors = 2007,  // legacy
    Compressed = 2012,   // OP_COMPRESSED — rejected unless WireOptions.AllowCompression
    Msg = 2013,          // OP_MSG — the only opcode we route
}
