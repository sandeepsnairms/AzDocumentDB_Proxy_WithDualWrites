namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Thrown when an incoming frame or command violates a Fixes.md §3.6 (wire compatibility)
/// or §1.2 (router) gate. Carries the canonical Mongo error code so the session loop
/// can synthesize a faithful command error in the client's wire protocol.
/// </summary>
public sealed class FrameParseException : Exception
{
    public FrameParseException(FrameRejectReason reason, int mongoCode, string message)
        : base(message)
    {
        Reason = reason;
        MongoCode = mongoCode;
    }

    public FrameRejectReason Reason { get; }

    public int MongoCode { get; }
}
