using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Builds the OP_MSG <c>hello</c> request the proxy's health probe sends to a backend.
///
/// Per Fixes.md §2.2 the probe issues <c>{ hello: 1, $db: "admin", helloOk: true,
/// saslSupportedMechs: "&lt;probe value&gt;" }</c> so the backend echoes back its cached
/// SCRAM mechanisms alongside the wire-version range. The probe runs unauthenticated;
/// hello is allowed before SCRAM in the wire protocol.
/// </summary>
public static class HelloProbeRequestBuilder
{
    /// <summary>Conventional probe value (a non-existent user). Triggers the cluster-default mech list.</summary>
    public const string DefaultSaslSupportedMechs = "admin.__dwp_probe__";

    public static byte[] Build(int requestId, string? saslSupportedMechs)
    {
        BsonDocument doc = new()
        {
            { "hello", 1 },
            { "$db", "admin" },
            { "helloOk", true },
        };

        if (!string.IsNullOrEmpty(saslSupportedMechs))
        {
            doc.Add("saslSupportedMechs", saslSupportedMechs);
        }

        return OpMsgFrameBuilder.Build(requestId, responseTo: 0, doc);
    }
}
