using AzDocDBProxy_DualWrt.Core;
using AzDocDBProxy_DualWrt.Core.Mirror;
using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Stamps the §2.4 idempotency guard and rider onto the BSON pieces of an envelope before
/// they become MongoDB write models. Pure functions — no Mongo driver dependency — so the
/// shape contracts can be unit-tested without a connected client.
///
/// Contract (Fixes.md §2.4 + §3.1 Phase 8c):
///   - Every mirrored op carries a monotonic <c>__dwp_optime__</c> (BsonTimestamp) and a
///     <c>__dwp_optime_source__</c> string ("backend" | "proxy") on the persisted doc.
///   - Inserts carry both riders directly in the doc body.
///   - Updates/replaces/deletes wrap their filter with
///     <c>$and: [&lt;orig&gt;, &lt;optimeGuard&gt;, &lt;sourceGuard&gt;]</c> where the
///     optime guard accepts <c>{$lt: env.optime}</c> OR missing, and the source guard
///     accepts <c>{$eq: env.optimeSource}</c> OR missing. A mismatched stored source
///     therefore yields matched=0, which the applier disambiguates by probing _id and
///     DLQ-routes as <c>mixed_optime_source</c>.
///   - Updates/replaces also receive a <c>$set</c> rider stamping both fields (and
///     <c>__dwp_opid__</c> when present). Replacements get the fields stamped directly
///     onto the replacement doc.
///   - Deletes get the filter guard only — the rider would be lost with the deleted doc.
///
/// Diagnostic <c>__dwp_opid__</c> is stamped when the envelope carries one (proxy-supplied
/// ULID). It is NOT consulted for idempotency — that's the optime guard's job.
/// </summary>
internal static class IdempotencyWriteWrapper
{
    /// <summary>
    /// Mutates <paramref name="body"/> in place, adding the optime + opid + optime-source
    /// rider fields. The doc is the worker's local deserialization of
    /// <c>env.BsonPayload</c>, so in-place mutation is safe.
    /// </summary>
    public static void StampInsertBody(BsonDocument body, MirrorEnvelope env)
    {
        ArgumentNullException.ThrowIfNull(body);
        ArgumentNullException.ThrowIfNull(env);
        body[ReservedFields.OpTime] = env.OperationTime;
        body[ReservedFields.OpTimeSource] = env.OptimeSource;
        if (env.OpId is not null)
        {
            body[ReservedFields.OpId] = env.OpId;
        }
    }

    /// <summary>
    /// Stamps the rider fields onto a replacement document (no <c>$</c>-operator form).
    /// Same semantics as <see cref="StampInsertBody"/>.
    /// </summary>
    public static void StampReplacementBody(BsonDocument replacement, MirrorEnvelope env)
        => StampInsertBody(replacement, env);

    /// <summary>
    /// Returns a NEW filter document of the form
    /// <c>{ $and: [ &lt;originalFilter&gt;, { $or: [...] }, { $or: [...] } ] }</c>
    /// — i.e. the original predicate AND-ed with an optime guard AND a source-match
    /// guard. The source guard makes Phase 8c mixed_optime_source DLQ deterministic: a
    /// mismatched source produces matched=0, the applier then probes by _id and routes
    /// the envelope to DLQ rather than overwriting the existing source field.
    /// </summary>
    public static BsonDocument WrapFilter(BsonDocument originalFilter, MirrorEnvelope env)
    {
        ArgumentNullException.ThrowIfNull(originalFilter);
        ArgumentNullException.ThrowIfNull(env);

        BsonDocument optimeGuard = new("$or", new BsonArray
        {
            new BsonDocument(ReservedFields.OpTime, new BsonDocument("$lt", env.OperationTime)),
            new BsonDocument(ReservedFields.OpTime, new BsonDocument("$exists", false)),
        });

        BsonDocument sourceGuard = new("$or", new BsonArray
        {
            new BsonDocument(ReservedFields.OpTimeSource, env.OptimeSource),
            new BsonDocument(ReservedFields.OpTimeSource, new BsonDocument("$exists", false)),
        });

        return new BsonDocument("$and", new BsonArray { originalFilter, optimeGuard, sourceGuard });
    }

    /// <summary>
    /// Mutates an update document (operator form, e.g. <c>{$set: ..., $inc: ...}</c>) by
    /// appending <c>$set: {__dwp_optime__, __dwp_optime_source__, __dwp_opid__?}</c>. If
    /// the doc already has a <c>$set</c> stage, the rider fields are merged into it.
    /// </summary>
    public static void StampUpdateRider(BsonDocument updateDoc, MirrorEnvelope env)
    {
        ArgumentNullException.ThrowIfNull(updateDoc);
        ArgumentNullException.ThrowIfNull(env);

        BsonDocument setStage;
        if (updateDoc.TryGetValue("$set", out BsonValue existingSet) && existingSet.IsBsonDocument)
        {
            setStage = existingSet.AsBsonDocument;
        }
        else
        {
            setStage = new BsonDocument();
            updateDoc["$set"] = setStage;
        }

        setStage[ReservedFields.OpTime] = env.OperationTime;
        setStage[ReservedFields.OpTimeSource] = env.OptimeSource;
        if (env.OpId is not null)
        {
            setStage[ReservedFields.OpId] = env.OpId;
        }
    }
}
