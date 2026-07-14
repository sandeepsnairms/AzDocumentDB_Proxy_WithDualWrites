namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Canonical MongoDB error codes used by the proxy when it synthesizes replies.
/// Numbers match the server's <c>ErrorCodes.yml</c>; codeNames are what mongosh and drivers expect.
/// </summary>
public static class MongoErrorCode
{
    public const int FailedToParse = 9;
    public const int Unauthorized = 13;
    public const int MaxTimeMSExpired = 50;
    public const int PipelineExceedsLimit = 168;

    public static string NameFor(int code) => code switch
    {
        FailedToParse => "FailedToParse",
        Unauthorized => "Unauthorized",
        MaxTimeMSExpired => "MaxTimeMSExpired",
        PipelineExceedsLimit => "PipelineExceedsLimit",
        _ => "InternalError",
    };
}
