using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Core.Wire;

/// <summary>
/// Builds the OP_QUERY legacy hello request the proxy's health probe sends to a backend.
///
/// The probe uses <c>isMaster</c> over OP_QUERY so MongoDB 3.2 and newer can answer it.
/// It issues <c>{ isMaster: 1, helloOk: true,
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
            { "isMaster", 1 },
            { "helloOk", true },
        };

        if (!string.IsNullOrEmpty(saslSupportedMechs))
        {
            doc.Add("saslSupportedMechs", saslSupportedMechs);
        }

        return LegacyCommandCodec.BuildQuery(requestId, "admin", doc);
    }
}
