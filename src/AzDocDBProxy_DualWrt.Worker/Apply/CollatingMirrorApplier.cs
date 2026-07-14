using System.Collections.Concurrent;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Core.Wire;
using AzDocDBProxy_DualWrt.Worker.Config;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.Worker.Apply;

/// <summary>
/// Decorator over <see cref="IMirrorApplier"/> (PLAN.md Phase 1) that batches CRUD
/// envelopes per <c>(db, coll)</c> across SB sessions before handing them to the inner
/// applier. Goal: replace many small per-session bulks with fewer, larger bulks against
/// the secondary cluster to lift sustained throughput on M-tier DocumentDB.
///
/// <para><b>Dispatch rules.</b>
/// <list type="bullet">
///   <item>CRUD envelope → register into the per-<c>(db, coll)</c> <see cref="CollatorState"/>;
///         the call returns a TCS that resolves when the eventual flush completes.</item>
///   <item>DDL envelope (<see cref="DdlCommands.IsMirrorable"/>) → drain the affected
///         <c>(db, coll)</c> buffer first (barrier), then apply the DDL inline via the
///         inner applier. Required because index changes etc. must be observed by all
///         subsequent CRUD on the same collection.</item>
/// </list></para>
///
/// <para><b>Flush triggers.</b>
/// <list type="bullet">
///   <item>Time: <see cref="WorkerCollatorOptions.FlushIntervalMs"/> elapsed since the
///         buffer's oldest envelope.</item>
///   <item>Size: <see cref="WorkerCollatorOptions.FlushMaxDocs"/> envelopes queued for a
///         single <c>(db, coll)</c>.</item>
///   <item>Barrier: DDL targeting the same <c>(db, coll)</c>.</item>
///   <item>Shutdown: <see cref="IHostApplicationLifetime.ApplicationStopping"/> signals
///         a final drain of every buffer.</item>
/// </list></para>
///
/// <para><b>Outcome propagation.</b> The drained list is chunked into
/// <see cref="WorkerCollatorOptions.MaxBulkBatchSize"/>-sized sub-batches; each is sent to
/// <see cref="IMirrorApplier.ApplyAsync"/>. The returned outcomes are bound back to the
/// originating envelope's TCS, in order. If the inner call throws, every envelope in the
/// affected chunk receives <see cref="MirrorApplyStatus.TransientFailure"/> so SB redelivers.</para>
/// </summary>
public sealed partial class CollatingMirrorApplier : IMirrorApplier, IAsyncDisposable
{
    private readonly IMirrorApplier _inner;
    private readonly WorkerCollatorOptions _options;
    private readonly ILogger<CollatingMirrorApplier> _logger;
    private readonly ConcurrentDictionary<(string Db, string Coll), CollatorState> _states = new();
    // PLAN.md Phase 3: per-(lsid,txnNumber) buffer for transactional writes. Kept separate
    // from _states because the unit of commit-or-abort is the whole txn, not a single coll,
    // and the SB session id is also per-txn so envelopes arrive on one ordered lane.
    private readonly ConcurrentDictionary<(Guid Lsid, long TxnNumber), TxnCollatorState> _openTxns = new();
    private readonly SemaphoreSlim _parallelLimit;
    private readonly CancellationTokenSource _cts;
    private readonly Task _flushLoopTask;
    private int _disposed;

    public CollatingMirrorApplier(
        IMirrorApplier inner,
        IOptions<WorkerCollatorOptions> options,
        IHostApplicationLifetime lifetime,
        ILogger<CollatingMirrorApplier> logger)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(lifetime);
        ArgumentNullException.ThrowIfNull(logger);

        _inner = inner;
        _options = options.Value;
        _logger = logger;
        _parallelLimit = new SemaphoreSlim(Math.Max(1, _options.MaxParallelCollections));
        _cts = CancellationTokenSource.CreateLinkedTokenSource(lifetime.ApplicationStopping);
        _flushLoopTask = Task.Run(() => FlushLoopAsync(_cts.Token));
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<MirrorApplyOutcome>> ApplyAsync(
        IReadOnlyList<MirrorEnvelope> batch,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(batch);
        if (batch.Count == 0)
        {
            return Array.Empty<MirrorApplyOutcome>();
        }

        Task<MirrorApplyOutcome>[] tasks = new Task<MirrorApplyOutcome>[batch.Count];
        for (int i = 0; i < batch.Count; i++)
        {
            MirrorEnvelope env = batch[i];
            // PLAN.md Phase 3 dispatch:
            //   commitTransaction / abortTransaction => txn control path
            //   any envelope with Lsid+TxnNumber set => buffer under _openTxns
            //   DDL                                  => existing barrier path
            //   normal CRUD                          => existing per-(db,coll) collator
            if (IsTxnControl(env.OpType))
            {
                tasks[i] = ApplyTxnControlAsync(env, cancellationToken);
            }
            else if (env.Lsid.HasValue && env.TxnNumber.HasValue)
            {
                tasks[i] = RegisterTxnCrudAsync(env, cancellationToken);
            }
            else if (DdlCommands.IsMirrorable(env.OpType))
            {
                tasks[i] = ApplyDdlAsync(env, cancellationToken);
            }
            else
            {
                tasks[i] = RegisterCrudAsync(env, cancellationToken);
            }
        }

        MirrorApplyOutcome[] outcomes = await Task.WhenAll(tasks).ConfigureAwait(false);
        return outcomes;
    }

    private static bool IsTxnControl(string opType) =>
        string.Equals(opType, "commitTransaction", StringComparison.Ordinal)
        || string.Equals(opType, "abortTransaction", StringComparison.Ordinal);

    private Task<MirrorApplyOutcome> RegisterTxnCrudAsync(MirrorEnvelope env, CancellationToken ct)
    {
        // SAFETY: Lsid / TxnNumber are checked non-null at call site.
        (Guid Lsid, long TxnNumber) key = (env.Lsid!.Value, env.TxnNumber!.Value);
        TxnCollatorState state = _openTxns.GetOrAdd(key, _ => new TxnCollatorState());
        TaskCompletionSource<MirrorApplyOutcome> tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        state.Add(new PendingEnvelope(env, tcs));

        if (ct.CanBeCanceled)
        {
            ct.Register(static obj => ((TaskCompletionSource<MirrorApplyOutcome>)obj!).TrySetCanceled(), tcs);
        }
        return tcs.Task;
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design", "CA1031:Do not catch general exception types",
        Justification = "Txn-control replay must complete the control envelope's TCS; any " +
            "failure marking it transient triggers SB redelivery rather than wedging the " +
            "worker.")]
    private async Task<MirrorApplyOutcome> ApplyTxnControlAsync(MirrorEnvelope env, CancellationToken ct)
    {
        if (!env.Lsid.HasValue || !env.TxnNumber.HasValue)
        {
            // Sender filtered these earlier (SessionLoop drops txn-control without lsid).
            // Defensive: treat as a no-op success rather than wedging worker on a stray msg.
            LogTxnControlMissingCoords(_logger, env.OpType);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.Completed, "no-op (missing lsid/txnNumber)");
        }

        (Guid Lsid, long TxnNumber) key = (env.Lsid.Value, env.TxnNumber.Value);
        if (!_openTxns.TryRemove(key, out TxnCollatorState? state))
        {
            // Nothing buffered for this txn (either the txn wrote nothing mirrorable, or
            // the watchdog already evicted it). Either way, control envelope is a no-op.
            LogTxnControlNoBuffer(_logger, env.OpType, env.Lsid.Value, env.TxnNumber.Value);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.Completed, "no buffered writes");
        }

        List<PendingEnvelope> buffered = state.DrainAll();

        if (string.Equals(env.OpType, "abortTransaction", StringComparison.Ordinal))
        {
            // Drop everything the txn wrote — the primary aborted, the secondary must NOT
            // see those writes. Each TCS gets Completed (durable-no-op) so SB acks the
            // upstream messages without redelivery.
            for (int j = 0; j < buffered.Count; j++)
            {
                buffered[j].Tcs.TrySetResult(new MirrorApplyOutcome(
                    buffered[j].Envelope, MirrorApplyStatus.Completed, "abortTransaction"));
            }
            LogTxnAborted(_logger, env.Lsid.Value, env.TxnNumber.Value, buffered.Count);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.Completed, "abortTransaction");
        }

        // commitTransaction: send every buffered envelope to the inner applier in one
        // shot, grouped by (db,coll) so the existing bulk path is exercised. The control
        // envelope's reply is bound to the success of the whole commit; per-envelope
        // outcomes are propagated back to the original buffered TCS so SB acks the right
        // upstream messages.
        try
        {
            await FlushCommittedAsync(buffered, ct).ConfigureAwait(false);
            LogTxnCommitted(_logger, env.Lsid.Value, env.TxnNumber.Value, buffered.Count);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.Completed, "commitTransaction");
        }
        catch (Exception ex)
        {
            // FlushCommittedAsync swallows per-envelope failures into the buffered TCSes;
            // a throw here would only be from an unexpected pre-condition. Mark txn-control
            // transient so SB redelivers the commit msg.
            LogTxnCommitFailure(_logger, env.Lsid.Value, env.TxnNumber.Value, ex.GetType().Name, ex.Message);
            return new MirrorApplyOutcome(env, MirrorApplyStatus.TransientFailure, ex.GetType().Name);
        }
    }

    /// <summary>
    /// Applies all committed-txn envelopes to the inner applier, grouped by (db, coll)
    /// and chunked by <see cref="WorkerCollatorOptions.MaxBulkBatchSize"/>. Each per-doc
    /// outcome is set on the originating buffered TCS so the upstream SB message is acked.
    /// </summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design", "CA1031:Do not catch general exception types",
        Justification = "Per-chunk inner failure must mark every contained envelope " +
            "TransientFailure; rethrow would orphan TCSes.")]
    private async Task FlushCommittedAsync(List<PendingEnvelope> buffered, CancellationToken ct)
    {
        if (buffered.Count == 0)
        {
            return;
        }

        // Group by (db, coll) preserving arrival order inside each group.
        Dictionary<(string Db, string Coll), List<PendingEnvelope>> grouped = new();
        for (int i = 0; i < buffered.Count; i++)
        {
            PendingEnvelope p = buffered[i];
            // Strip txn coords so the inner applier doesn't re-enter the txn-control path.
            MirrorEnvelope rerouted = p.Envelope with { Lsid = null, TxnNumber = null };
            (string Db, string Coll) key = (rerouted.Db, rerouted.Coll);
            if (!grouped.TryGetValue(key, out List<PendingEnvelope>? list))
            {
                list = new List<PendingEnvelope>(capacity: 4);
                grouped[key] = list;
            }
            list.Add(p with { Envelope = rerouted });
        }

        int chunkSize = Math.Max(1, _options.MaxBulkBatchSize);
        foreach (KeyValuePair<(string Db, string Coll), List<PendingEnvelope>> kvp in grouped)
        {
            List<PendingEnvelope> group = kvp.Value;
            for (int offset = 0; offset < group.Count; offset += chunkSize)
            {
                int len = Math.Min(chunkSize, group.Count - offset);
                MirrorEnvelope[] chunk = new MirrorEnvelope[len];
                for (int j = 0; j < len; j++)
                {
                    chunk[j] = group[offset + j].Envelope;
                }

                IReadOnlyList<MirrorApplyOutcome> outcomes;
                try
                {
                    outcomes = await _inner.ApplyAsync(chunk, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    for (int j = 0; j < len; j++)
                    {
                        group[offset + j].Tcs.TrySetCanceled(ct);
                    }
                    continue;
                }
                catch (Exception ex)
                {
                    for (int j = 0; j < len; j++)
                    {
                        group[offset + j].Tcs.TrySetResult(new MirrorApplyOutcome(
                            chunk[j], MirrorApplyStatus.TransientFailure, ex.GetType().Name));
                    }
                    continue;
                }

                int assigned = Math.Min(outcomes.Count, len);
                for (int j = 0; j < assigned; j++)
                {
                    group[offset + j].Tcs.TrySetResult(outcomes[j]);
                }
                for (int j = assigned; j < len; j++)
                {
                    group[offset + j].Tcs.TrySetResult(new MirrorApplyOutcome(
                        chunk[j], MirrorApplyStatus.TransientFailure, "no outcome assigned"));
                }
            }
        }
    }

    private Task<MirrorApplyOutcome> RegisterCrudAsync(MirrorEnvelope env, CancellationToken ct)
    {
        CollatorState state = _states.GetOrAdd((env.Db, env.Coll), _ => new CollatorState());
        TaskCompletionSource<MirrorApplyOutcome> tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        state.Add(new PendingEnvelope(env, tcs));

        if (state.Count >= _options.FlushMaxDocs)
        {
            _ = Task.Run(() => FlushKeyAsync(env.Db, env.Coll, ct), ct);
        }

        if (ct.CanBeCanceled)
        {
            ct.Register(static obj => ((TaskCompletionSource<MirrorApplyOutcome>)obj!).TrySetCanceled(), tcs);
        }

        return tcs.Task;
    }

    private async Task<MirrorApplyOutcome> ApplyDdlAsync(MirrorEnvelope env, CancellationToken ct)
    {
        await FlushKeyAsync(env.Db, env.Coll, ct).ConfigureAwait(false);
        IReadOnlyList<MirrorApplyOutcome> outcomes = await _inner
            .ApplyAsync(new[] { env }, ct)
            .ConfigureAwait(false);
        if (outcomes.Count != 1)
        {
            return new MirrorApplyOutcome(env, MirrorApplyStatus.TransientFailure, "ddl outcome count mismatch");
        }
        return outcomes[0];
    }

    private async Task FlushLoopAsync(CancellationToken ct)
    {
        int poll = Math.Max(50, _options.FlushPollIntervalMs);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(poll, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            DateTime now = DateTime.UtcNow;
            foreach (KeyValuePair<(string Db, string Coll), CollatorState> kvp in _states)
            {
                List<PendingEnvelope>? drained = kvp.Value.DrainIfDue(now, _options.FlushIntervalMs, _options.FlushMaxDocs);
                if (drained is { Count: > 0 })
                {
                    _ = Task.Run(() => FlushDrainedAsync(kvp.Key.Db, kvp.Key.Coll, drained, ct), ct);
                }
            }

            // PLAN.md Phase 3: expire open transactions whose commit/abort never arrived.
            int txnTimeoutMs = Math.Max(1_000, _options.TxnTimeoutMs);
            foreach (KeyValuePair<(Guid Lsid, long TxnNumber), TxnCollatorState> kvp in _openTxns)
            {
                DateTime first = kvp.Value.FirstAddedUtc;
                if (first == DateTime.MinValue)
                {
                    continue;
                }
                if ((now - first).TotalMilliseconds < txnTimeoutMs)
                {
                    continue;
                }
                if (_openTxns.TryRemove(kvp.Key, out TxnCollatorState? evicted))
                {
                    List<PendingEnvelope> stuck = evicted.DrainAll();
                    if (stuck.Count > 0)
                    {
                        LogTxnExpired(_logger, kvp.Key.Lsid, kvp.Key.TxnNumber, stuck.Count, txnTimeoutMs);
                        for (int j = 0; j < stuck.Count; j++)
                        {
                            stuck[j].Tcs.TrySetResult(new MirrorApplyOutcome(
                                stuck[j].Envelope, MirrorApplyStatus.TransientFailure,
                                $"txn open > {txnTimeoutMs}ms with no commit/abort"));
                        }
                    }
                }
            }
        }

        await DrainAllOnStopAsync().ConfigureAwait(false);
    }

    private async Task FlushKeyAsync(string db, string coll, CancellationToken ct)
    {
        if (!_states.TryGetValue((db, coll), out CollatorState? state))
        {
            return;
        }
        List<PendingEnvelope> drained = state.DrainAll();
        if (drained.Count == 0)
        {
            return;
        }
        await FlushDrainedAsync(db, coll, drained, ct).ConfigureAwait(false);
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "Inner failure must mark every chunk envelope transient; rethrow would orphan TCSes.")]
    private async Task FlushDrainedAsync(string db, string coll, List<PendingEnvelope> drained, CancellationToken ct)
    {
        await _parallelLimit.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            int chunkSize = Math.Max(1, _options.MaxBulkBatchSize);
            int parN = Math.Max(1, _options.MaxBulkParallelismPerCollection);
            int total = drained.Count;

            // Shard whenever parN > 1. Previously we skipped sharding when total <= chunkSize
            // (one full bulk), but that collapsed effective concurrency to 1 for typical
            // 500-envelope flushes and left MaxBulkParallelismPerCollection unused. Sharding
            // a 500-env flush into parN parallel bulks is a net win as long as per-shard size
            // stays above ~50 envs (Mongo bulk RTT dominates below that).
            if (parN == 1)
            {
                if (_logger.IsEnabled(LogLevel.Information))
                {
#pragma warning disable CA1873 // guarded above
                    LogShardPlan(_logger, db, coll, total, 1, 1, total.ToString(System.Globalization.CultureInfo.InvariantCulture));
#pragma warning restore CA1873
                }
                await FlushShardSerialAsync(db, coll, drained, chunkSize, ct).ConfigureAwait(false);
            }
            else
            {
                // Shard the drained buffer by SessionId (== hash(_id) mod K) so all writes
                // for the same document land in one shard. Within a shard we preserve
                // insertion order, which preserves per-lane order — same-_id ops therefore
                // apply in the correct sequence even though shards run in parallel.
                List<PendingEnvelope>[] shards = new List<PendingEnvelope>[parN];
                for (int s = 0; s < parN; s++)
                {
                    shards[s] = new List<PendingEnvelope>(capacity: Math.Max(4, total / parN + 1));
                }
                for (int i = 0; i < total; i++)
                {
                    PendingEnvelope pe = drained[i];
                    int shardIndex = ShardIndexFor(pe.Envelope.SessionId, parN);
                    shards[shardIndex].Add(pe);
                }

                if (_logger.IsEnabled(LogLevel.Information))
                {
                    int nonEmpty = 0;
                    System.Text.StringBuilder sizes = new(capacity: parN * 5);
                    for (int s = 0; s < parN; s++)
                    {
                        if (s > 0) { sizes.Append(','); }
                        int c = shards[s].Count;
                        sizes.Append(c.ToString(System.Globalization.CultureInfo.InvariantCulture));
                        if (c > 0) { nonEmpty++; }
                    }
#pragma warning disable CA1873 // guarded above
                    LogShardPlan(_logger, db, coll, total, parN, nonEmpty, sizes.ToString());
#pragma warning restore CA1873
                }

                Task[] shardTasks = new Task[parN];
                for (int s = 0; s < parN; s++)
                {
                    List<PendingEnvelope> shard = shards[s];
                    shardTasks[s] = shard.Count == 0
                        ? Task.CompletedTask
                        : Task.Run(() => FlushShardSerialAsync(db, coll, shard, chunkSize, ct), ct);
                }
                await Task.WhenAll(shardTasks).ConfigureAwait(false);
            }
            LogFlushed(_logger, db, coll, total);
        }
        finally
        {
            _parallelLimit.Release();
        }
    }

    private static int ShardIndexFor(string sessionId, int shardCount)
    {
        if (string.IsNullOrEmpty(sessionId))
        {
            return 0;
        }
        // Ordinal-string hash is process-local but stable within a run, which is all
        // we need: same-process, same-sessionId → same shard for the lifetime of the
        // worker. FNV-1a would be portable across processes, but per-worker consistency
        // is sufficient because lane-scoped leases mean disjoint _id sets never appear
        // in two workers' collators.
        int h = 5381;
        for (int i = 0; i < sessionId.Length; i++)
        {
            h = ((h << 5) + h) ^ sessionId[i];
        }
        return (h & int.MaxValue) % shardCount;
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "Inner failure must mark every chunk envelope transient; rethrow would orphan TCSes.")]
    private async Task FlushShardSerialAsync(string db, string coll, List<PendingEnvelope> shard, int chunkSize, CancellationToken ct)
    {
        int total = shard.Count;
        for (int offset = 0; offset < total; offset += chunkSize)
        {
            int len = Math.Min(chunkSize, total - offset);
            MirrorEnvelope[] chunk = new MirrorEnvelope[len];
            for (int j = 0; j < len; j++)
            {
                chunk[j] = shard[offset + j].Envelope;
            }

            IReadOnlyList<MirrorApplyOutcome> outcomes;
            try
            {
                outcomes = await _inner.ApplyAsync(chunk, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                for (int j = 0; j < len; j++)
                {
                    shard[offset + j].Tcs.TrySetCanceled(ct);
                }
                continue;
            }
            catch (Exception ex)
            {
                LogChunkTransientFailure(_logger, db, coll, len, ex.GetType().Name, ex.Message);
                for (int j = 0; j < len; j++)
                {
                    shard[offset + j].Tcs.TrySetResult(new MirrorApplyOutcome(
                        chunk[j], MirrorApplyStatus.TransientFailure, ex.GetType().Name));
                }
                continue;
            }

            int assigned = Math.Min(outcomes.Count, len);
            for (int j = 0; j < assigned; j++)
            {
                shard[offset + j].Tcs.TrySetResult(outcomes[j]);
            }
            for (int j = assigned; j < len; j++)
            {
                shard[offset + j].Tcs.TrySetResult(new MirrorApplyOutcome(
                    chunk[j], MirrorApplyStatus.TransientFailure, "no outcome assigned"));
            }
        }
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "Shutdown drain is best-effort; TCSes already completed inside FlushDrainedAsync.")]
    private async Task DrainAllOnStopAsync()
    {
        List<Task> tasks = new();
        foreach (KeyValuePair<(string Db, string Coll), CollatorState> kvp in _states)
        {
            List<PendingEnvelope> drained = kvp.Value.DrainAll();
            if (drained.Count > 0)
            {
                tasks.Add(FlushDrainedAsync(kvp.Key.Db, kvp.Key.Coll, drained, CancellationToken.None));
            }
        }
        if (tasks.Count > 0)
        {
            LogShutdownDrain(_logger, tasks.Count);
            try
            {
                await Task.WhenAll(tasks).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                LogShutdownDrainFailure(_logger, ex.GetType().Name, ex.Message);
            }
        }
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "DisposeAsync must not throw; log and continue tearing down.")]
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        try
        {
            _cts.Cancel();
        }
        catch (ObjectDisposedException) { }
        try
        {
            await _flushLoopTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            LogShutdownDrainFailure(_logger, ex.GetType().Name, ex.Message);
        }
        _cts.Dispose();
        _parallelLimit.Dispose();
    }

    [LoggerMessage(EventId = 7000, Level = LogLevel.Debug,
        Message = "Collator flushed {Db}.{Coll}: {Count} envelopes")]
    private static partial void LogFlushed(ILogger logger, string db, string coll, int count);

    [LoggerMessage(EventId = 7010, Level = LogLevel.Information,
        Message = "Collator shard-plan {Db}.{Coll}: total={Total} parN={ParN} nonEmpty={NonEmpty} sizes=[{Sizes}]")]
    private static partial void LogShardPlan(ILogger logger, string db, string coll, int total, int parN, int nonEmpty, string sizes);

    [LoggerMessage(EventId = 7001, Level = LogLevel.Warning,
        Message = "Collator chunk transient failure {Db}.{Coll}: {Count} envelopes ({ExType}: {ExMessage})")]
    private static partial void LogChunkTransientFailure(ILogger logger, string db, string coll, int count, string exType, string exMessage);

    [LoggerMessage(EventId = 7002, Level = LogLevel.Information,
        Message = "Collator shutdown draining {Count} buffers")]
    private static partial void LogShutdownDrain(ILogger logger, int count);

    [LoggerMessage(EventId = 7004, Level = LogLevel.Information,
        Message = "Collator txn committed lsid={Lsid:N} txnNumber={TxnNumber}: {Count} buffered envelopes routed")]
    private static partial void LogTxnCommitted(ILogger logger, Guid lsid, long txnNumber, int count);

    [LoggerMessage(EventId = 7005, Level = LogLevel.Information,
        Message = "Collator txn aborted lsid={Lsid:N} txnNumber={TxnNumber}: dropped {Count} buffered envelopes (Completed)")]
    private static partial void LogTxnAborted(ILogger logger, Guid lsid, long txnNumber, int count);

    [LoggerMessage(EventId = 7006, Level = LogLevel.Warning,
        Message = "Collator txn expired lsid={Lsid:N} txnNumber={TxnNumber} after {TimeoutMs}ms: {Count} envelopes marked TransientFailure for SB redelivery")]
    private static partial void LogTxnExpired(ILogger logger, Guid lsid, long txnNumber, int count, int timeoutMs);

    [LoggerMessage(EventId = 7007, Level = LogLevel.Warning,
        Message = "Collator received txn control '{OpType}' without lsid/txnNumber; treating as no-op")]
    private static partial void LogTxnControlMissingCoords(ILogger logger, string opType);

    [LoggerMessage(EventId = 7008, Level = LogLevel.Debug,
        Message = "Collator txn control '{OpType}' lsid={Lsid:N} txnNumber={TxnNumber}: no buffered writes — no-op")]
    private static partial void LogTxnControlNoBuffer(ILogger logger, string opType, Guid lsid, long txnNumber);

    [LoggerMessage(EventId = 7009, Level = LogLevel.Error,
        Message = "Collator txn commit reroute failed lsid={Lsid:N} txnNumber={TxnNumber}: {ExType}: {ExMessage}")]
    private static partial void LogTxnCommitFailure(ILogger logger, Guid lsid, long txnNumber, string exType, string exMessage);

    [LoggerMessage(EventId = 7003, Level = LogLevel.Error,
        Message = "Collator shutdown drain error ({ExType}: {ExMessage})")]
    private static partial void LogShutdownDrainFailure(ILogger logger, string exType, string exMessage);
}
