namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Why a frame or command was rejected. Surfaced on metrics and logged with each rejection.
/// </summary>
public enum FrameRejectReason
{
    None = 0,
    Truncated,
    OversizeMessage,
    LegacyOpCode,
    CompressedNotAllowed,
    InvalidOpCode,
    UnsupportedFlagBits,
    UnsupportedSectionKind,
    UnsupportedKind1Identifier,
    DuplicateBodySection,
    MissingBodySection,
    MalformedBson,
    UnknownCommand,
    UnsupportedFlagOnCommand,
}
