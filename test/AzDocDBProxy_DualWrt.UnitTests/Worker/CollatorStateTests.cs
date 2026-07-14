using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Worker.Apply;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Worker;

public sealed class CollatorStateTests
{
    [Fact]
    public void DrainAll_returns_buffer_in_arrival_order_and_resets()
    {
        CollatorState state = new();
        TaskCompletionSource<MirrorApplyOutcome> tcs1 = new();
        TaskCompletionSource<MirrorApplyOutcome> tcs2 = new();
        TaskCompletionSource<MirrorApplyOutcome> tcs3 = new();
        state.Add(new PendingEnvelope(Env("insert", 1), tcs1));
        state.Add(new PendingEnvelope(Env("update", 2), tcs2));
        state.Add(new PendingEnvelope(Env("delete", 3), tcs3));
        state.Count.Should().Be(3);

        List<PendingEnvelope> drained = state.DrainAll();

        drained.Should().HaveCount(3);
        ReferenceEquals(drained[0].Tcs, tcs1).Should().BeTrue();
        ReferenceEquals(drained[1].Tcs, tcs2).Should().BeTrue();
        ReferenceEquals(drained[2].Tcs, tcs3).Should().BeTrue();
        state.Count.Should().Be(0);
        state.FirstAddedUtc.Should().Be(DateTime.MinValue);
    }

    [Fact]
    public void DrainAll_on_empty_buffer_returns_empty_list_and_does_not_throw()
    {
        CollatorState state = new();
        List<PendingEnvelope> drained = state.DrainAll();
        drained.Should().BeEmpty();
    }

    [Fact]
    public void DrainIfDue_returns_null_when_neither_size_nor_time_trigger_met()
    {
        CollatorState state = new();
        state.Add(new PendingEnvelope(Env("insert", 1), new TaskCompletionSource<MirrorApplyOutcome>()));

        List<PendingEnvelope>? drained = state.DrainIfDue(DateTime.UtcNow, flushIntervalMs: 60_000, flushMaxDocs: 50);
        drained.Should().BeNull();
        state.Count.Should().Be(1);
    }

    [Fact]
    public void DrainIfDue_size_trigger_drains_when_count_reaches_threshold()
    {
        CollatorState state = new();
        for (int i = 0; i < 5; i++)
        {
            state.Add(new PendingEnvelope(Env("insert", i), new TaskCompletionSource<MirrorApplyOutcome>()));
        }

        List<PendingEnvelope>? drained = state.DrainIfDue(DateTime.UtcNow, flushIntervalMs: int.MaxValue, flushMaxDocs: 5);

        drained.Should().NotBeNull();
        drained!.Should().HaveCount(5);
        state.Count.Should().Be(0);
    }

    [Fact]
    public void DrainIfDue_time_trigger_drains_when_oldest_exceeds_interval()
    {
        CollatorState state = new();
        state.Add(new PendingEnvelope(Env("insert", 1), new TaskCompletionSource<MirrorApplyOutcome>()));
        DateTime farFuture = state.FirstAddedUtc.AddMilliseconds(10_000);

        List<PendingEnvelope>? drained = state.DrainIfDue(farFuture, flushIntervalMs: 5_000, flushMaxDocs: int.MaxValue);

        drained.Should().NotBeNull();
        drained!.Should().HaveCount(1);
    }

    [Fact]
    public void DrainIfDue_returns_null_when_buffer_empty_even_if_time_trigger_would_fire()
    {
        CollatorState state = new();
        List<PendingEnvelope>? drained = state.DrainIfDue(DateTime.UtcNow.AddDays(1), flushIntervalMs: 1, flushMaxDocs: 1);
        drained.Should().BeNull();
    }

    [Fact]
    public void Add_after_drain_resets_FirstAddedUtc()
    {
        CollatorState state = new();
        state.Add(new PendingEnvelope(Env("insert", 1), new TaskCompletionSource<MirrorApplyOutcome>()));
        DateTime first = state.FirstAddedUtc;
        state.DrainAll();
        state.FirstAddedUtc.Should().Be(DateTime.MinValue);

        Thread.Sleep(2);
        state.Add(new PendingEnvelope(Env("insert", 2), new TaskCompletionSource<MirrorApplyOutcome>()));

        state.FirstAddedUtc.Should().BeAfter(first);
    }

    private static MirrorEnvelope Env(string op, int id) =>
        new(
            Db: "shop",
            Coll: "orders",
            OpType: op,
            BsonPayload: new byte[] { 0x05, 0, 0, 0, 0 },
            EnqueuedAtUnixMs: 1,
            SessionId: "s0",
            OperationTime: new BsonTimestamp(1, 0),
            DocumentKey: new BsonDocument("_id", id));
}
