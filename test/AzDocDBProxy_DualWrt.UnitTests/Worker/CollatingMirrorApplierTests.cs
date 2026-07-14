using System.Collections.Concurrent;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Worker.Apply;
using AzDocDBProxy_DualWrt.Worker.Config;
using FluentAssertions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Worker;

public sealed class CollatingMirrorApplierTests
{
    [Fact]
    public async Task CRUD_envelopes_are_batched_into_a_single_inner_call_per_db_coll_within_a_flush_window()
    {
        FakeInnerApplier inner = new();
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 50,
            FlushMaxDocs = 10_000,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 500,
            FlushPollIntervalMs = 10,
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        MirrorEnvelope[] batchA = new[] { Env("shop", "orders", "insert", 1), Env("shop", "orders", "insert", 2) };
        MirrorEnvelope[] batchB = new[] { Env("shop", "items", "insert", 1) };

        Task<IReadOnlyList<MirrorApplyOutcome>> tA = applier.ApplyAsync(batchA, CancellationToken.None);
        Task<IReadOnlyList<MirrorApplyOutcome>> tB = applier.ApplyAsync(batchB, CancellationToken.None);

        IReadOnlyList<MirrorApplyOutcome>[] outcomes = await Task.WhenAll(tA, tB);

        outcomes[0].Should().HaveCount(2);
        outcomes[1].Should().HaveCount(1);
        outcomes[0].Select(o => o.Status).Should().AllBeEquivalentTo(MirrorApplyStatus.Completed);
        outcomes[1].Select(o => o.Status).Should().AllBeEquivalentTo(MirrorApplyStatus.Completed);

        IReadOnlyList<IReadOnlyList<MirrorEnvelope>> calls = inner.CallsSnapshot;
        // Both shop.orders inserts must arrive in one call to the inner applier; shop.items
        // separately. Distinct (db, coll) buckets => distinct inner calls.
        calls.Should().HaveCount(2);
        calls.Single(c => c[0].Coll == "orders").Should().HaveCount(2);
        calls.Single(c => c[0].Coll == "items").Should().HaveCount(1);
    }

    [Fact]
    public async Task Size_trigger_flushes_eagerly_before_FlushIntervalMs_elapses()
    {
        FakeInnerApplier inner = new();
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 60_000,
            FlushMaxDocs = 3,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 500,
            FlushPollIntervalMs = 10,
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        MirrorEnvelope[] batch = new[]
        {
            Env("shop", "orders", "insert", 1),
            Env("shop", "orders", "insert", 2),
            Env("shop", "orders", "insert", 3),
        };

        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier
            .ApplyAsync(batch, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        outcomes.Should().HaveCount(3);
        inner.CallsSnapshot.Should().HaveCount(1);
        inner.CallsSnapshot[0].Should().HaveCount(3);
    }

    [Fact]
    public async Task DDL_envelope_drains_affected_db_coll_first_then_applies_inline()
    {
        FakeInnerApplier inner = new();
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 60_000,
            FlushMaxDocs = 10_000,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 500,
            FlushPollIntervalMs = 10,
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        // Two CRUD envelopes pile up (size & time triggers won't fire) ...
        Task<IReadOnlyList<MirrorApplyOutcome>> crudTask = applier.ApplyAsync(
            new[] { Env("shop", "orders", "insert", 1), Env("shop", "orders", "insert", 2) },
            CancellationToken.None);

        // ... then a DDL targeting the same (db,coll) arrives. It must drain the CRUD first.
        IReadOnlyList<MirrorApplyOutcome> ddlOutcome = await applier
            .ApplyAsync(new[] { Env("shop", "orders", "createIndexes", 99) }, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        IReadOnlyList<MirrorApplyOutcome> crudOutcomes = await crudTask.WaitAsync(TimeSpan.FromSeconds(5));

        crudOutcomes.Should().HaveCount(2);
        ddlOutcome.Should().HaveCount(1);

        IReadOnlyList<IReadOnlyList<MirrorEnvelope>> calls = inner.CallsSnapshot;
        calls.Should().HaveCount(2);
        calls[0].Select(e => e.OpType).Should().AllBeEquivalentTo("insert");
        calls[1].Single().OpType.Should().Be("createIndexes");
    }

    [Fact]
    public async Task Inner_failure_marks_every_envelope_in_chunk_as_TransientFailure()
    {
        FakeInnerApplier inner = new() { ThrowOnApply = new InvalidOperationException("boom") };
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 60_000,
            FlushMaxDocs = 2,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 500,
            FlushPollIntervalMs = 10,
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        MirrorEnvelope[] batch = new[]
        {
            Env("shop", "orders", "insert", 1),
            Env("shop", "orders", "insert", 2),
        };

        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier
            .ApplyAsync(batch, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        outcomes.Should().HaveCount(2);
        outcomes.Should().AllSatisfy(o =>
        {
            o.Status.Should().Be(MirrorApplyStatus.TransientFailure);
            o.Reason.Should().Be(nameof(InvalidOperationException));
        });
    }

    [Fact]
    public async Task Drained_buffer_larger_than_MaxBulkBatchSize_is_chunked()
    {
        FakeInnerApplier inner = new();
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 60_000,
            FlushMaxDocs = 25,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 10,
            FlushPollIntervalMs = 10,
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        MirrorEnvelope[] batch = new MirrorEnvelope[25];
        for (int i = 0; i < batch.Length; i++)
        {
            batch[i] = Env("shop", "orders", "insert", i);
        }

        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier
            .ApplyAsync(batch, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        outcomes.Should().HaveCount(25);
        outcomes.Should().AllSatisfy(o => o.Status.Should().Be(MirrorApplyStatus.Completed));
        inner.CallsSnapshot.Should().HaveCount(3); // 10 + 10 + 5
        inner.CallsSnapshot.Sum(c => c.Count).Should().Be(25);
    }

    [Fact]
    public async Task Empty_batch_returns_empty_outcomes_without_touching_inner()
    {
        FakeInnerApplier inner = new();
        await using CollatingMirrorApplier applier = NewApplier(inner, new WorkerCollatorOptions { Enabled = true });

        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier.ApplyAsync(
            Array.Empty<MirrorEnvelope>(), CancellationToken.None);

        outcomes.Should().BeEmpty();
        inner.CallsSnapshot.Should().BeEmpty();
    }

    // -----------------------------------------------------------------------
    // PLAN.md Phase 3: transactional buffering + commit/abort handling.
    // -----------------------------------------------------------------------

    [Fact]
    public async Task In_txn_writes_are_buffered_until_commit_arrives()
    {
        FakeInnerApplier inner = new();
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 60_000,
            FlushMaxDocs = 10_000,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 500,
            FlushPollIntervalMs = 10,
            TxnTimeoutMs = 60_000,
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        Guid lsid = Guid.NewGuid();
        long txnNumber = 42;
        MirrorEnvelope[] txnWrites = new[]
        {
            TxnEnv("shop", "orders", "insert", 1, lsid, txnNumber),
            TxnEnv("shop", "items", "insert", 2, lsid, txnNumber),
        };

        Task<IReadOnlyList<MirrorApplyOutcome>> writesTask = applier.ApplyAsync(txnWrites, CancellationToken.None);

        // The writes must NOT have been flushed yet (no commit).
        await Task.Delay(150);
        inner.CallsSnapshot.Should().BeEmpty("buffered writes should not reach the inner applier until commit");
        writesTask.IsCompleted.Should().BeFalse();

        // Now the commit control envelope arrives.
        IReadOnlyList<MirrorApplyOutcome> commitOutcome = await applier
            .ApplyAsync(new[] { TxnControlEnv("shop", "commitTransaction", lsid, txnNumber) }, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        commitOutcome.Should().HaveCount(1);
        commitOutcome[0].Status.Should().Be(MirrorApplyStatus.Completed);

        IReadOnlyList<MirrorApplyOutcome> writeOutcomes = await writesTask.WaitAsync(TimeSpan.FromSeconds(5));
        writeOutcomes.Should().HaveCount(2);
        writeOutcomes.Should().AllSatisfy(o => o.Status.Should().Be(MirrorApplyStatus.Completed));

        // Inner saw the rerouted writes (per (db,coll) grouping), each with Lsid+TxnNumber stripped.
        IReadOnlyList<MirrorEnvelope> applied = inner.CallsSnapshot.SelectMany(c => c).ToArray();
        applied.Should().HaveCount(2);
        applied.Should().AllSatisfy(e =>
        {
            e.Lsid.Should().BeNull();
            e.TxnNumber.Should().BeNull();
        });
    }

    [Fact]
    public async Task Abort_drops_buffered_writes_and_marks_them_Completed()
    {
        FakeInnerApplier inner = new();
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 60_000,
            FlushMaxDocs = 10_000,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 500,
            FlushPollIntervalMs = 10,
            TxnTimeoutMs = 60_000,
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        Guid lsid = Guid.NewGuid();
        long txnNumber = 7;
        MirrorEnvelope[] txnWrites = new[]
        {
            TxnEnv("shop", "orders", "insert", 1, lsid, txnNumber),
            TxnEnv("shop", "orders", "insert", 2, lsid, txnNumber),
            TxnEnv("shop", "orders", "insert", 3, lsid, txnNumber),
        };

        Task<IReadOnlyList<MirrorApplyOutcome>> writesTask = applier.ApplyAsync(txnWrites, CancellationToken.None);

        IReadOnlyList<MirrorApplyOutcome> abortOutcome = await applier
            .ApplyAsync(new[] { TxnControlEnv("shop", "abortTransaction", lsid, txnNumber) }, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        IReadOnlyList<MirrorApplyOutcome> writeOutcomes = await writesTask.WaitAsync(TimeSpan.FromSeconds(5));

        abortOutcome.Should().HaveCount(1);
        abortOutcome[0].Status.Should().Be(MirrorApplyStatus.Completed);
        abortOutcome[0].Reason.Should().Be("abortTransaction");

        writeOutcomes.Should().HaveCount(3);
        writeOutcomes.Should().AllSatisfy(o =>
        {
            o.Status.Should().Be(MirrorApplyStatus.Completed);
            o.Reason.Should().Be("abortTransaction");
        });

        // Critically: inner applier must have seen NOTHING for these aborted writes.
        inner.CallsSnapshot.Should().BeEmpty("aborted writes must not be applied to the secondary");
    }

    [Fact]
    public async Task Control_envelope_for_unknown_txn_completes_as_noop()
    {
        FakeInnerApplier inner = new();
        await using CollatingMirrorApplier applier = NewApplier(inner, new WorkerCollatorOptions
        {
            Enabled = true,
            FlushPollIntervalMs = 10,
            TxnTimeoutMs = 60_000,
        });

        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier
            .ApplyAsync(new[] { TxnControlEnv("shop", "commitTransaction", Guid.NewGuid(), 999) }, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        outcomes.Should().HaveCount(1);
        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
        outcomes[0].Reason.Should().Be("no buffered writes");
        inner.CallsSnapshot.Should().BeEmpty();
    }

    [Fact]
    public async Task Open_txn_past_TxnTimeoutMs_is_evicted_as_TransientFailure()
    {
        FakeInnerApplier inner = new();
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 60_000,
            FlushMaxDocs = 10_000,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 500,
            FlushPollIntervalMs = 10,
            TxnTimeoutMs = 1_000, // 1s for fast test
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        Guid lsid = Guid.NewGuid();
        long txnNumber = 99;
        MirrorEnvelope[] txnWrites = new[]
        {
            TxnEnv("shop", "orders", "insert", 1, lsid, txnNumber),
        };

        Task<IReadOnlyList<MirrorApplyOutcome>> writesTask = applier.ApplyAsync(txnWrites, CancellationToken.None);

        // No commit/abort. Wait past timeout — watchdog must evict and mark transient.
        IReadOnlyList<MirrorApplyOutcome> writeOutcomes = await writesTask.WaitAsync(TimeSpan.FromSeconds(5));

        writeOutcomes.Should().HaveCount(1);
        writeOutcomes[0].Status.Should().Be(MirrorApplyStatus.TransientFailure);
        writeOutcomes[0].Reason.Should().Contain("txn open");
        inner.CallsSnapshot.Should().BeEmpty();
    }

    [Fact]
    public async Task Non_txn_envelope_with_only_lsid_routes_through_normal_collator()
    {
        // Sanity: an envelope with Lsid but NO TxnNumber must NOT be buffered as a txn.
        // (The proxy only sets both when InTransaction is true.)
        FakeInnerApplier inner = new();
        WorkerCollatorOptions options = new()
        {
            Enabled = true,
            FlushIntervalMs = 60_000,
            FlushMaxDocs = 1,
            MaxParallelCollections = 4,
            MaxBulkBatchSize = 500,
            FlushPollIntervalMs = 10,
            TxnTimeoutMs = 60_000,
        };
        await using CollatingMirrorApplier applier = NewApplier(inner, options);

        // Envelope intentionally has no TxnNumber; the dispatcher checks both nullables.
        MirrorEnvelope env = Env("shop", "orders", "insert", 1);

        IReadOnlyList<MirrorApplyOutcome> outcomes = await applier
            .ApplyAsync(new[] { env }, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        outcomes.Should().HaveCount(1);
        outcomes[0].Status.Should().Be(MirrorApplyStatus.Completed);
        inner.CallsSnapshot.Should().HaveCount(1);
    }

    private static MirrorEnvelope TxnEnv(string db, string coll, string op, int id, Guid lsid, long txnNumber) =>
        new(
            Db: db,
            Coll: coll,
            OpType: op,
            BsonPayload: new byte[] { 0x05, 0, 0, 0, 0 },
            EnqueuedAtUnixMs: 1,
            SessionId: TransactionContextExtractor.SessionIdFor(lsid, txnNumber),
            OperationTime: new BsonTimestamp(1, 0),
            DocumentKey: new BsonDocument("_id", id),
            Lsid: lsid,
            TxnNumber: txnNumber);

    private static MirrorEnvelope TxnControlEnv(string db, string op, Guid lsid, long txnNumber) =>
        new(
            Db: db,
            Coll: "$cmd",
            OpType: op,
            BsonPayload: ReadOnlyMemory<byte>.Empty,
            EnqueuedAtUnixMs: 1,
            SessionId: TransactionContextExtractor.SessionIdFor(lsid, txnNumber),
            OperationTime: new BsonTimestamp(1, 0),
            Lsid: lsid,
            TxnNumber: txnNumber);

    private static CollatingMirrorApplier NewApplier(FakeInnerApplier inner, WorkerCollatorOptions options) =>
        new(inner, Options.Create(options), new FakeLifetime(), NullLogger<CollatingMirrorApplier>.Instance);

    private static MirrorEnvelope Env(string db, string coll, string op, int id) =>
        new(
            Db: db,
            Coll: coll,
            OpType: op,
            BsonPayload: new byte[] { 0x05, 0, 0, 0, 0 },
            EnqueuedAtUnixMs: 1,
            SessionId: "s0",
            OperationTime: new BsonTimestamp(1, 0),
            DocumentKey: new BsonDocument("_id", id));

    private sealed class FakeInnerApplier : IMirrorApplier
    {
        private readonly ConcurrentQueue<IReadOnlyList<MirrorEnvelope>> _calls = new();

        public Exception? ThrowOnApply { get; set; }

        public IReadOnlyList<IReadOnlyList<MirrorEnvelope>> CallsSnapshot => _calls.ToArray();

        public Task<IReadOnlyList<MirrorApplyOutcome>> ApplyAsync(
            IReadOnlyList<MirrorEnvelope> batch, CancellationToken cancellationToken)
        {
            if (ThrowOnApply is not null)
            {
                throw ThrowOnApply;
            }
            MirrorEnvelope[] snapshot = batch.ToArray();
            _calls.Enqueue(snapshot);
            MirrorApplyOutcome[] outcomes = new MirrorApplyOutcome[snapshot.Length];
            for (int i = 0; i < snapshot.Length; i++)
            {
                outcomes[i] = new MirrorApplyOutcome(snapshot[i], MirrorApplyStatus.Completed);
            }
            return Task.FromResult<IReadOnlyList<MirrorApplyOutcome>>(outcomes);
        }
    }

    private sealed class FakeLifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted { get; } = new CancellationToken(true);
        public CancellationToken ApplicationStopping { get; } = CancellationToken.None;
        public CancellationToken ApplicationStopped { get; } = CancellationToken.None;
        public void StopApplication() { }
    }
}
