using System.Diagnostics.CodeAnalysis;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// OP_MSG flag bits (a uint32 immediately after the message header).
/// Per Fixes.md §3.6 only bits {0, 1, 16} are accepted; everything else is rejected at the framer.
/// </summary>
[Flags]
[SuppressMessage("Naming", "CA1711:Identifiers should not have incorrect suffix",
    Justification = "Wire-protocol name; matches MongoDB driver convention for [Flags] enum.")]
public enum OpMsgFlags : uint
{
    None = 0,
    ChecksumPresent = 1u << 0,
    MoreToCome      = 1u << 1,
    ExhaustAllowed  = 1u << 16,

    AllowedMask = ChecksumPresent | MoreToCome | ExhaustAllowed,
}
