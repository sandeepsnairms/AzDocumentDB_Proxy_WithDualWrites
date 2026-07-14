namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Zero-copy slice into an OP_MSG payload buffer. Offsets are relative to the start
/// of the payload (the first byte after the 16-byte MessageHeader).
/// </summary>
public readonly record struct OpMsgDocumentSlice(int Offset, int Length);

/// <summary>
/// A single Kind-1 (document sequence) section of an OP_MSG payload, with per-document
/// offsets. The body of the section starts immediately after the kind tag and the 4-byte
/// section length. Documents are concatenated length-prefixed BSON; consumers slice the
/// original payload to access them without copying or deserializing.
/// </summary>
public readonly record struct OpMsgPayloadSection(
    string Identifier,
    int BodyOffset,
    int BodyLength,
    IReadOnlyList<OpMsgDocumentSlice> Documents);

/// <summary>
/// Full layout of an OP_MSG payload: flags, the Kind-0 body document slice, and zero or
/// more Kind-1 payload sections. No BSON is deserialized; consumers slice the original
/// payload buffer to access bodies. Used by the raw-command mirror path on the worker to
/// re-issue a captured command against the secondary via MongoClient.RunCommandAsync.
/// </summary>
public readonly record struct OpMsgSections(
    uint Flags,
    OpMsgDocumentSlice Body,
    IReadOnlyList<OpMsgPayloadSection> PayloadSections,
    bool ChecksumPresent);
