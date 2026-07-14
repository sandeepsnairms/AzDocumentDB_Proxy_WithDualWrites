using System.Diagnostics;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Core.Wire;
using AzDocDBProxy_DualWrt.Worker.Config;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Phase 6 / 8a / 8b applier: groups envelopes by <c>(db, coll)</c>, translates each into
/// a MongoDB.Driver <see cref="WriteModel{T}"/> wrapped with the §2.4 idempotency contract
/// (optime guard + optime/opid rider), and issues one bulk write per <c>(db, coll)</c> pair
/// against DocumentDB. Returns a per-envelope <see cref="MirrorApplyOutcome"/> array so
/// the session processor can dispose each Service Bus message individually.
///
/// Idempotency (Fixes.md §2.4):
///   - Inserts: doc body stamped with the <c>__dwp__</c> container (<c>optime</c> +
///     optional <c>opid</c>).
///     DuplicateKey on a redelivered insert is resolved by probing the existing doc's
///     stored optime: if stored ≥ env.optime, the write is reported as
///     <see cref="MirrorApplyStatus.Completed"/> (idempotent replay).
///   - Updates / replaces: filter wrapped with the optime <c>$or</c> guard so a stale
///     redelivery silently no-ops; rider appended to the update payload.
///   - Deletes: filter wrapped only — the rider would be lost with the deleted doc.
///
/// target_missing (Phase 8b, this file): a non-upsert single-doc update whose guarded
/// bulk write returned <c>matched=0</c> is probed by <c>_id</c>. If the document is
/// absent the envelope is flagged <see cref="MirrorApplyStatus.TargetMissing"/> (or
/// <see cref="MirrorApplyStatus.TransientFailure"/> when
/// <see cref="WorkerMongoOptions.TargetMissingPolicy"/> = RetryWithBackoff). If the doc
/// exists with stored optime ≥ envelope optime, that is an idempotent replay
/// (<see cref="MirrorApplyStatus.Completed"/>). If the doc exists with a lower or absent
/// stored optime, the guard would have matched it — reaching that branch implies the
/// original filter (beyond <c>_id</c>) excluded the doc, which is a benign no-op for
/// mirror purposes and is also reported as <see cref="MirrorApplyStatus.Completed"/>.
///
/// Multi-doc updates and upsert updates do NOT contribute to target_missing detection
/// (matched=0 on those is benign by definition).
///
/// Deferred:
///   - <c>mixed_optime_source</c> DLQ routing (Phase 8c).
///   - findAndModify Type-D post-image apply (Fixes.md §2.5; proxy responsibility).
///   - Pipeline-form updates (array <c>u</c>).
/// </summary>
public sealed partial class MongoBulkMirrorApplier : IMirrorApplier
{
    private readonly IMongoClient _client;
    private readonly IIdempotencyProbe _probe;
    private readonly WorkerMongoOptions _options;
    private readonly ILogger<MongoBulkMirrorApplier> _logger;

    public MongoBulkMirrorApplier(
        IMongoClient client,
        IIdempotencyProbe probe,
        IOptions<WorkerMongoOptions> options,
        ILogger<MongoBulkMirrorApplier> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _probe = probe ?? throw new ArgumentNullException(nameof(probe));
        _options = options.Value;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async Task<IReadOnlyList<MirrorApplyOutcome>> ApplyAsync(
        IReadOnlyList<MirrorEnvelope> batch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(batch);
        if (batch.Count == 0)
        {
            return Array.Empty<MirrorApplyOutcome>();
        }

        if (_options.NoopApply)
        {
            MirrorApplyOutcome[] noop = new MirrorApplyOutcome[batch.Count];
            for (int i = 0; i < batch.Count; i++)
            {
                noop[i] = new MirrorApplyOutcome(batch[i], MirrorApplyStatus.Completed, "noop");
            }
            LogNoopApply(_logger, batch.Count);
            return noop;
        }

        MirrorApplyOutcome?[] outcomes = new MirrorApplyOutcome?[batch.Count];

        using CancellationTokenSource applyCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        applyCts.CancelAfter(TimeSpan.FromMilliseconds(_options.ApplyTimeoutMs));

        // DDL envelopes are dispatched one-by-one via runCommand; they never join the
        // CRUD bulk grouping. Process in arrival order so per-DB FIFO is preserved.
        Dictionary<(string Db, string Coll), List<ChunkEntry>> grouped = new();
        for (int i = 0; i < batch.Count; i++)
        {
            MirrorEnvelope env = batch[i];
            // PLAN.md Phase 3: when the collator decorator is disabled (or for control
            // envelopes that somehow slipped past it), commitTransaction / abortTransaction
            // are no-ops at the inner applier \u2014 there's no buffered work to merge or drop.
            // The transactional writes themselves are applied individually as they arrive.
            if (env.OpType is "commitTransaction" or "abortTransaction")
            {
                outcomes[i] = new MirrorApplyOutcome(env, MirrorApplyStatus.Completed, "txn-control noop");
                continue;
            }
            if (DdlCommands.IsMirrorable(env.OpType))
            {
                outcomes[i] = await ApplyDdlEnvelopeAsync(env, applyCts.Token).ConfigureAwait(false);
                continue;
            }

            (WriteModel<BsonDocument> model, BsonValue? id, EnvelopeShape shape) = BuildEntry(env);
            ChunkEntry entry = new(i, env, model, id, shape);
            (string Db, string Coll) key = (env.Db, env.Coll);
            if (!grouped.TryGetValue(key, out List<ChunkEntry>? list))
            {
                list = new List<ChunkEntry>(capacity: 8);
                grouped[key] = list;
            }
            list.Add(entry);
        }

        BulkWriteOptions bulkOpts = new()
        {
            IsOrdered = _options.BulkOrdered,
            BypassDocumentValidation = false,
        };

        foreach (((string db, string coll), List<ChunkEntry> entries) in grouped)
        {
            IMongoCollection<BsonDocument> collection = _client
                .GetDatabase(db)
                .GetCollection<BsonDocument>(coll);

            for (int offset = 0; offset < entries.Count; offset += _options.MaxBulkBatchSize)
            {
                int take = Math.Min(_options.MaxBulkBatchSize, entries.Count - offset);
                List<ChunkEntry> chunk = entries.GetRange(offset, take);
                List<WriteModel<BsonDocument>> models = new(chunk.Count);
                for (int i = 0; i < chunk.Count; i++)
                {
                    models.Add(chunk[i].Model);
                }

                BulkWriteResult<BsonDocument>? result = null;
                IReadOnlyList<BulkWriteError> errors = Array.Empty<BulkWriteError>();
                long elapsedMs;
                Stopwatch sw = Stopwatch.StartNew();
                try
                {
                    result = await collection
                        .BulkWriteAsync(models, bulkOpts, applyCts.Token)
                        .ConfigureAwait(false);
                }
                catch (MongoBulkWriteException<BsonDocument> ex)
                {
                    result = ex.Result;
                    errors = ex.WriteErrors;
                }
                finally
                {
                    sw.Stop();
                    elapsedMs = sw.ElapsedMilliseconds;
                }

                await AssignChunkOutcomesAsync(db, coll, chunk, result, errors, outcomes, applyCts.Token)
                    .ConfigureAwait(false);

                LogBulkApplied(_logger, db, coll, chunk.Count,
                    (int)(result?.InsertedCount ?? 0), (int)(result?.ModifiedCount ?? 0),
                    (int)(result?.MatchedCount ?? 0), (int)(result?.Upserts.Count ?? 0),
                    (int)(result?.DeletedCount ?? 0), errors.Count, elapsedMs);
            }
        }

        MirrorApplyOutcome[] final = new MirrorApplyOutcome[batch.Count];
        for (int i = 0; i < batch.Count; i++)
        {
            final[i] = outcomes[i] ?? new MirrorApplyOutcome(
                batch[i], MirrorApplyStatus.TransientFailure, "no outcome assigned");
        }
        return final;
    }

    /// <summary>
    /// Maps a chunk's per-op write errors (if any) plus the aggregate bulk result onto
    /// per-envelope outcomes. Probes the per-_id idempotency state for ambiguous cases
    /// (DuplicateKey-on-insert and matched=0/upserted=0 on a non-upsert single-doc update).
    /// </summary>
    private async Task AssignChunkOutcomesAsync(
        string db,
        string coll,
        List<ChunkEntry> chunk,
        BulkWriteResult<BsonDocument>? result,
        IReadOnlyList<BulkWriteError> errors,
        MirrorApplyOutcome?[] outcomes,
        CancellationToken cancellationToken)
    {
        Dictionary<int, BulkWriteError> errByIndex = new(errors.Count);
        for (int i = 0; i < errors.Count; i++)
        {
            errByIndex[errors[i].Index] = errors[i];
        }

        // Count non-upsert single-doc updates that DID reach the wire (no per-op error)
        // and what fraction the bulk result accounted for. We only probe when at least
        // one such update came back unmatched.
        int totalNonUpsertSingleDocUpdates = 0;
        int totalUpsertUpdates = 0;
        for (int i = 0; i < chunk.Count; i++)
        {
            if (errByIndex.ContainsKey(i))
            {
                continue;
            }
            switch (chunk[i].Shape)
            {
                case EnvelopeShape.NonUpsertSingleDocUpdate:
                    totalNonUpsertSingleDocUpdates++;
                    break;
                case EnvelopeShape.UpsertUpdate:
                    totalUpsertUpdates++;
                    break;
            }
        }

        long matchedCount = result?.MatchedCount ?? 0;
        long upsertedCount = result?.Upserts.Count ?? 0;
        long matchedUpserts = Math.Max(0L, totalUpsertUpdates - upsertedCount);
        long matchedNonUpsert = Math.Max(0L, matchedCount - matchedUpserts);
        bool anyUnmatchedNonUpsert =
            totalNonUpsertSingleDocUpdates - matchedNonUpsert > 0;

        for (int i = 0; i < chunk.Count; i++)
        {
            ChunkEntry e = chunk[i];

            if (errByIndex.TryGetValue(i, out BulkWriteError? err))
            {
                outcomes[e.InputIndex] = await ResolveWriteErrorAsync(db, coll, e, err, cancellationToken)
                    .ConfigureAwait(false);
                continue;
            }

            if (e.Shape == EnvelopeShape.NonUpsertSingleDocUpdate && anyUnmatchedNonUpsert)
            {
                outcomes[e.InputIndex] = await ResolveUnmatchedUpdateAsync(db, coll, e, cancellationToken)
                    .ConfigureAwait(false);
                continue;
            }

            outcomes[e.InputIndex] = new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.Completed);
        }
    }

    /// <summary>
    /// Maps a single <see cref="BulkWriteError"/> to an outcome. DuplicateKey on an insert
    /// is checked against the stored optime; a mismatched stored optime-source DLQs as
    /// <c>mixed_optime_source</c> per Fixes.md §2.4 / §3.1. Everything else is reported
    /// as a permanent failure (Service Bus DLQ).
    /// </summary>
    private async Task<MirrorApplyOutcome> ResolveWriteErrorAsync(
        string db, string coll, ChunkEntry e, BulkWriteError err, CancellationToken cancellationToken)
    {
        if (err.Code == 11000 && e.Shape == EnvelopeShape.Insert && e.IdForProbe is not null)
        {
            IdempotencyProbeResult probeRes = await _probe
                .ProbeAsync(db, coll, e.IdForProbe, cancellationToken)
                .ConfigureAwait(false);

            if (probeRes.Exists && IsMixedOptimeSource(e.Envelope.OptimeSource, probeRes.StoredOptimeSource))
            {
                LogMixedOptimeSourceDlq(_logger, db, coll, e.IdForProbe,
                    probeRes.StoredOptimeSource!, e.Envelope.OptimeSource);
                return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.MixedOptimeSource,
                    "mixed_optime_source");
            }

            if (probeRes.Exists
                && probeRes.StoredOpTime is not null
                && probeRes.StoredOpTime.CompareTo(e.Envelope.OperationTime) >= 0)
            {
                LogIdempotentInsertReplay(_logger, db, coll, e.IdForProbe,
                    probeRes.StoredOpTime.Timestamp, probeRes.StoredOpTime.Increment,
                    e.Envelope.OperationTime.Timestamp, e.Envelope.OperationTime.Increment);
                return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.Completed);
            }
        }

        LogPermanentWriteError(_logger, db, coll, err.Code, err.Message);
        return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.PermanentFailure,
            $"bulk write error {err.Code}: {err.Message}");
    }

    /// <summary>
    /// Disambiguates a non-upsert single-doc update whose guarded write reported
    /// matched=0. Probes the target by <c>_id</c> per Fixes.md §2.4 decision row 5.
    /// A mismatched stored optime-source DLQs as <c>mixed_optime_source</c> (§3.1).
    /// </summary>
    private async Task<MirrorApplyOutcome> ResolveUnmatchedUpdateAsync(
        string db, string coll, ChunkEntry e, CancellationToken cancellationToken)
    {
        if (e.IdForProbe is null)
        {
            // No probable _id (filter wasn't keyed on _id). Treat as a benign no-op
            // rather than spuriously flagging target_missing — the original predicate
            // simply didn't match anything in the secondary at this point in time.
            LogUnprobableUnmatched(_logger, db, coll, e.Envelope.OpType);
            return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.Completed);
        }

        IdempotencyProbeResult probeRes = await _probe
            .ProbeAsync(db, coll, e.IdForProbe, cancellationToken)
            .ConfigureAwait(false);

        if (probeRes.Exists)
        {
            if (IsMixedOptimeSource(e.Envelope.OptimeSource, probeRes.StoredOptimeSource))
            {
                LogMixedOptimeSourceDlq(_logger, db, coll, e.IdForProbe,
                    probeRes.StoredOptimeSource!, e.Envelope.OptimeSource);
                return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.MixedOptimeSource,
                    "mixed_optime_source");
            }

            if (probeRes.StoredOpTime is not null
                && probeRes.StoredOpTime.CompareTo(e.Envelope.OperationTime) >= 0)
            {
                LogIdempotentUpdateReplay(_logger, db, coll, e.IdForProbe,
                    probeRes.StoredOpTime.Timestamp, probeRes.StoredOpTime.Increment,
                    e.Envelope.OperationTime.Timestamp, e.Envelope.OperationTime.Increment);
                return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.Completed);
            }

            // Doc exists with a lower (or absent) stored optime but our guarded filter
            // still didn't match — the original predicate (beyond _id) excluded it.
            // Mirror semantics: that's a no-op, not target_missing.
            LogPredicateNoMatch(_logger, db, coll, e.IdForProbe);
            return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.Completed);
        }

        if (_options.TargetMissingPolicy == TargetMissingPolicy.RetryWithBackoff)
        {
            LogTargetMissingRetry(_logger, db, coll, e.IdForProbe);
            return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.TransientFailure, "target_missing");
        }

        LogTargetMissingDlq(_logger, db, coll, e.IdForProbe);
        return new MirrorApplyOutcome(e.Envelope, MirrorApplyStatus.TargetMissing, "target_missing");
    }

    /// <summary>
    /// Per Fixes.md §3.1: an envelope is considered <c>mixed_optime_source</c> for a given
    /// <c>_id</c> when the stored rider's source is present and differs from the envelope's.
    /// A null stored source (doc predates Phase 8c) is treated as compatible with any
    /// envelope source — the first post-Phase-8c write pins the source for future ops.
    /// </summary>
    private static bool IsMixedOptimeSource(string envelopeSource, string? storedSource)
        => storedSource is not null
           && !string.Equals(storedSource, envelopeSource, StringComparison.Ordinal);

    /// <summary>
    /// Replays a DDL envelope against the secondary by issuing a <c>runCommand</c> on
    /// <c>env.Db</c>. The session-loop captures the raw command body verbatim; here we
    /// strip session/cluster fields that would be invalid on the secondary connection,
    /// then dispatch and map per-command idempotency outcomes (e.g. NamespaceExists on
    /// repeated <c>create</c>, IndexOptionsConflict on repeated <c>createIndexes</c>,
    /// NamespaceNotFound on repeated <c>drop</c>) to
    /// <see cref="MirrorApplyStatus.Completed"/>.
    /// </summary>
    private async Task<MirrorApplyOutcome> ApplyDdlEnvelopeAsync(
        MirrorEnvelope env, CancellationToken cancellationToken)
    {
        BsonDocument body;
        try
        {
            body = Deserialize(env.BsonPayload.Span);
        }
#pragma warning disable CA1031 // Body parse failures are non-retryable input errors;
        catch (Exception ex)   // any BSON / IO exception type maps to PermanentFailure.
        {
            LogDdlBodyParseFailed(_logger, env.Db, env.OpType, ex.Message);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.PermanentFailure,
                $"ddl body parse failed: {ex.Message}");
        }
#pragma warning restore CA1031

        // Strip client-session / cluster fields that the driver attaches on the proxy
        // side; the worker's own connection establishes a fresh session and any
        // forwarded values would be rejected by the secondary.
        body.Remove("$db");
        body.Remove("lsid");
        body.Remove("txnNumber");
        body.Remove("$clusterTime");
        body.Remove("$readPreference");
        body.Remove("apiVersion");
        body.Remove("apiStrict");
        body.Remove("apiDeprecationErrors");
        body.Remove("writeConcern");

        IMongoDatabase database = _client.GetDatabase(env.Db);
        try
        {
            BsonDocument reply = await database
                .RunCommandAsync<BsonDocument>(
                    new BsonDocumentCommand<BsonDocument>(body),
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            // RunCommand throws on ok!=1 / command errors, so reaching here means success.
            // We discard `reply` (apart from logging at Debug below) — no return surface.
            _ = reply;
            LogDdlApplied(_logger, env.Db, env.OpType);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.Completed);
        }
        catch (MongoCommandException ex)
        {
            string errorMessage = ex.ErrorMessage ?? string.Empty;
            if (IsIdempotentDdlReplay(env.OpType, ex.Code))
            {
                LogDdlIdempotentReplay(_logger, env.Db, env.OpType, ex.Code, errorMessage);
                return new MirrorApplyOutcome(env, MirrorApplyStatus.Completed);
            }
            LogDdlPermanentFailure(_logger, env.Db, env.OpType, ex.Code, errorMessage);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.PermanentFailure,
                $"ddl {env.OpType} failed code={ex.Code}: {errorMessage}");
        }
        catch (Exception ex) when (ex is MongoConnectionException or TimeoutException or MongoExecutionTimeoutException)
        {
            LogDdlTransientFailure(_logger, env.Db, env.OpType, ex.GetType().Name, ex.Message);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.TransientFailure,
                $"ddl {env.OpType} transient: {ex.Message}");
        }
    }

    /// <summary>
    /// True when a DDL command's MongoCommandException code means the desired post-state
    /// already exists on the secondary, so a redelivered envelope can complete silently.
    /// </summary>
    private static bool IsIdempotentDdlReplay(string commandName, int code) =>
        commandName switch
        {
            // NamespaceExists
            "create" => code == 48,
            // IndexOptionsConflict, IndexKeySpecsConflict
            "createIndexes" => code is 85 or 86,
            // NamespaceNotFound
            "drop" or "dropIndexes" => code == 26,
            // dropDatabase is idempotent by design (DocumentDB returns ok=1 even on missing db)
            "dropDatabase" => true,
            _ => false,
        };

    private static (WriteModel<BsonDocument> Model, BsonValue? Id, EnvelopeShape Shape) BuildEntry(MirrorEnvelope env)
    {
        BsonDocument body = Deserialize(env.BsonPayload.Span);
        return env.OpType switch
        {
            "insert"  => BuildInsertEntry(body, env),
            "update"  => BuildUpdateEntry(body, env),
            "delete"  => BuildDeleteEntry(body, env),
            _ => throw new NotSupportedException(
                $"MongoBulkMirrorApplier: opType '{env.OpType}' not supported in Phase 6 MVP " +
                "(findAndModify post-image is deferred to Phase 8)."),
        };
    }

    private static (WriteModel<BsonDocument>, BsonValue?, EnvelopeShape) BuildInsertEntry(BsonDocument body, MirrorEnvelope env)
    {
        IdempotencyWriteWrapper.StampInsertBody(body, env);
        BsonValue? id = body.TryGetValue("_id", out BsonValue v) ? v : null;
        return (new InsertOneModel<BsonDocument>(body), id, EnvelopeShape.Insert);
    }

    private static (WriteModel<BsonDocument>, BsonValue?, EnvelopeShape) BuildUpdateEntry(BsonDocument body, MirrorEnvelope env)
    {
        if (!body.TryGetValue("q", out BsonValue qVal) || !qVal.IsBsonDocument)
        {
            throw new MirrorApplyException("update body is missing 'q' (filter) document");
        }
        if (!body.TryGetValue("u", out BsonValue uVal))
        {
            throw new MirrorApplyException("update body is missing 'u' (update) field");
        }

        BsonDocument originalFilter = qVal.AsBsonDocument;
        BsonValue? id = TryExtractTopLevelId(originalFilter);
        BsonDocument guardedFilter = IdempotencyWriteWrapper.WrapFilter(originalFilter, env);
        bool multi = body.TryGetValue("multi", out BsonValue mv) && mv.IsBoolean && mv.AsBoolean;
        bool upsert = body.TryGetValue("upsert", out BsonValue uv) && uv.IsBoolean && uv.AsBoolean;

        if (uVal.IsBsonDocument)
        {
            BsonDocument u = uVal.AsBsonDocument;
            bool hasOperator = u.ElementCount > 0 && u.GetElement(0).Name.StartsWith('$');

            WriteModel<BsonDocument> model;
            if (!hasOperator)
            {
                IdempotencyWriteWrapper.StampReplacementBody(u, env);
                model = new ReplaceOneModel<BsonDocument>(guardedFilter, u) { IsUpsert = upsert };
            }
            else
            {
                IdempotencyWriteWrapper.StampUpdateRider(u, env);
                BsonDocumentUpdateDefinition<BsonDocument> def = new(u);
                model = multi
                    ? new UpdateManyModel<BsonDocument>(guardedFilter, def) { IsUpsert = upsert }
                    : new UpdateOneModel<BsonDocument>(guardedFilter, def) { IsUpsert = upsert };
            }

            EnvelopeShape shape = multi
                ? EnvelopeShape.MultiDocUpdate
                : (upsert ? EnvelopeShape.UpsertUpdate : EnvelopeShape.NonUpsertSingleDocUpdate);
            return (model, id, shape);
        }

        throw new NotSupportedException(
            "Pipeline-form updates (array 'u') are deferred to Phase 8.");
    }

    private static (WriteModel<BsonDocument>, BsonValue?, EnvelopeShape) BuildDeleteEntry(BsonDocument body, MirrorEnvelope env)
    {
        if (!body.TryGetValue("q", out BsonValue qVal) || !qVal.IsBsonDocument)
        {
            throw new MirrorApplyException("delete body is missing 'q' (filter) document");
        }
        BsonDocument originalFilter = qVal.AsBsonDocument;
        BsonValue? id = TryExtractTopLevelId(originalFilter);
        BsonDocument guardedFilter = IdempotencyWriteWrapper.WrapFilter(originalFilter, env);
        int limit = body.TryGetValue("limit", out BsonValue lv) && lv.IsNumeric ? lv.ToInt32() : 0;
        WriteModel<BsonDocument> model = limit == 0
            ? new DeleteManyModel<BsonDocument>(guardedFilter)
            : new DeleteOneModel<BsonDocument>(guardedFilter);
        return (model, id, EnvelopeShape.Delete);
    }

    /// <summary>
    /// Returns the value of a top-level <c>_id</c> filter clause when it is a direct
    /// equality (<c>{ _id: &lt;v&gt; }</c> or <c>{ _id: { $eq: &lt;v&gt; } }</c>). Returns
    /// null for compound or non-equality predicates — those cannot be safely probed by id.
    /// </summary>
    private static BsonValue? TryExtractTopLevelId(BsonDocument filter)
    {
        if (!filter.TryGetValue("_id", out BsonValue v))
        {
            return null;
        }
        if (v.IsBsonDocument)
        {
            BsonDocument inner = v.AsBsonDocument;
            if (inner.ElementCount == 1 && inner.TryGetValue("$eq", out BsonValue eqVal))
            {
                return eqVal;
            }
            return null;
        }
        return v;
    }

    private static BsonDocument Deserialize(ReadOnlySpan<byte> span)
    {
        using MemoryStream ms = new(span.ToArray());
        using BsonBinaryReader reader = new(ms);
        return BsonSerializer.Deserialize<BsonDocument>(reader);
    }

    /// <summary>
    /// Internal helper retained for unit-test access. Returns only the
    /// <see cref="WriteModel{T}"/> portion of <see cref="BuildEntry"/>.
    /// </summary>
    internal static WriteModel<BsonDocument> BuildModelForTest(MirrorEnvelope env)
        => BuildEntry(env).Model;

    private enum EnvelopeShape
    {
        Insert,
        Delete,
        NonUpsertSingleDocUpdate,
        UpsertUpdate,
        MultiDocUpdate,
    }

    private sealed record ChunkEntry(
        int InputIndex,
        MirrorEnvelope Envelope,
        WriteModel<BsonDocument> Model,
        BsonValue? IdForProbe,
        EnvelopeShape Shape);

    [LoggerMessage(EventId = 6200, Level = LogLevel.Debug,
        Message = "Bulk applied to {Db}.{Coll}: ops={Ops} inserted={Inserted} modified={Modified} matched={Matched} upserted={Upserted} deleted={Deleted} errors={Errors} elapsedMs={ElapsedMs}")]
    private static partial void LogBulkApplied(ILogger logger, string db, string coll, int ops,
        int inserted, int modified, int matched, int upserted, int deleted, int errors, long elapsedMs);

    [LoggerMessage(EventId = 6201, Level = LogLevel.Information,
        Message = "Noop apply (NoopApply=true): batch={Batch}")]
    private static partial void LogNoopApply(ILogger logger, int batch);

    [LoggerMessage(EventId = 6202, Level = LogLevel.Information,
        Message = "Idempotent insert replay accepted on {Db}.{Coll} _id={Id} stored={StoredT}.{StoredI} envelope={EnvelopeT}.{EnvelopeI}")]
    private static partial void LogIdempotentInsertReplay(ILogger logger, string db, string coll, BsonValue id,
        int storedT, int storedI, int envelopeT, int envelopeI);

    [LoggerMessage(EventId = 6204, Level = LogLevel.Information,
        Message = "Idempotent update replay accepted on {Db}.{Coll} _id={Id} stored={StoredT}.{StoredI} envelope={EnvelopeT}.{EnvelopeI}")]
    private static partial void LogIdempotentUpdateReplay(ILogger logger, string db, string coll, BsonValue id,
        int storedT, int storedI, int envelopeT, int envelopeI);

    [LoggerMessage(EventId = 6205, Level = LogLevel.Warning,
        Message = "target_missing on {Db}.{Coll} _id={Id} -> dead-letter")]
    private static partial void LogTargetMissingDlq(ILogger logger, string db, string coll, BsonValue id);

    [LoggerMessage(EventId = 6206, Level = LogLevel.Warning,
        Message = "target_missing on {Db}.{Coll} _id={Id} -> abandon (RetryWithBackoff policy)")]
    private static partial void LogTargetMissingRetry(ILogger logger, string db, string coll, BsonValue id);

    [LoggerMessage(EventId = 6207, Level = LogLevel.Debug,
        Message = "Predicate-no-match on {Db}.{Coll} _id={Id} (doc exists with lower/absent optime; original filter excluded it) -> complete")]
    private static partial void LogPredicateNoMatch(ILogger logger, string db, string coll, BsonValue id);

    [LoggerMessage(EventId = 6208, Level = LogLevel.Debug,
        Message = "Unmatched non-upsert update on {Db}.{Coll} opType={OpType} has no top-level _id in filter -> complete as benign no-op")]
    private static partial void LogUnprobableUnmatched(ILogger logger, string db, string coll, string opType);

    [LoggerMessage(EventId = 6209, Level = LogLevel.Warning,
        Message = "Permanent write error on {Db}.{Coll}: code={Code} message={Message}")]
    private static partial void LogPermanentWriteError(ILogger logger, string db, string coll, int code, string message);

    [LoggerMessage(EventId = 6210, Level = LogLevel.Warning,
        Message = "mixed_optime_source on {Db}.{Coll} _id={Id} stored={StoredSource} envelope={EnvelopeSource} -> dead-letter")]
    private static partial void LogMixedOptimeSourceDlq(ILogger logger, string db, string coll, BsonValue id,
        string storedSource, string envelopeSource);

    [LoggerMessage(EventId = 6220, Level = LogLevel.Information,
        Message = "DDL applied via runCommand on {Db}: {Command} ok=1")]
    private static partial void LogDdlApplied(ILogger logger, string db, string command);

    [LoggerMessage(EventId = 6221, Level = LogLevel.Information,
        Message = "DDL idempotent replay accepted on {Db}: {Command} code={Code} message={Message}")]
    private static partial void LogDdlIdempotentReplay(ILogger logger, string db, string command, int code, string message);

    [LoggerMessage(EventId = 6222, Level = LogLevel.Warning,
        Message = "DDL permanent failure on {Db}: {Command} code={Code} message={Message} -> dead-letter")]
    private static partial void LogDdlPermanentFailure(ILogger logger, string db, string command, int code, string message);

    [LoggerMessage(EventId = 6223, Level = LogLevel.Warning,
        Message = "DDL transient failure on {Db}: {Command} kind={ExceptionType} message={Message} -> abandon")]
    private static partial void LogDdlTransientFailure(ILogger logger, string db, string command, string exceptionType, string message);

    [LoggerMessage(EventId = 6224, Level = LogLevel.Warning,
        Message = "DDL body parse failed on {Db}: {Command} message={Message}")]
    private static partial void LogDdlBodyParseFailed(ILogger logger, string db, string command, string message);
}

/// <summary>Raised when a mirror envelope body cannot be translated into a Mongo write model.</summary>
public sealed class MirrorApplyException : Exception
{
    public MirrorApplyException(string message) : base(message) { }
    public MirrorApplyException(string message, Exception innerException) : base(message, innerException) { }
}
