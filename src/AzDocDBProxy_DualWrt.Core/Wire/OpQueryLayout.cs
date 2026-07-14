namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Parsed view of an OP_QUERY frame body (everything after the 16-byte header).
/// The proxy only accepts OP_QUERY for the legacy <c>hello</c>/<c>isMaster</c> initial
/// handshake (MongoDB Handshake spec): drivers MUST send their first frame as OP_QUERY
/// before switching to OP_MSG once <c>maxWireVersion &gt;= 6</c> is observed.
/// </summary>
public readonly record struct OpQueryLayout(
    int Flags,
    string FullCollectionName,
    int NumberToSkip,
    int NumberToReturn,
    int QueryDocOffset,
    int QueryDocLength);
