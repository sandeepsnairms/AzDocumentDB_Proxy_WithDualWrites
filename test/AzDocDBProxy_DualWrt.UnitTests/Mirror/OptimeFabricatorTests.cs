using AzDocDBProxy_DualWrt.Mirror;
using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

/// <summary>
/// Covers Fixes.md §3.1 — the proxy's fallback monotonic optime generator.
/// The invariant under test: every call returns a BsonTimestamp strictly greater
/// than every prior return value, regardless of TimeProvider behavior.
/// </summary>
public class OptimeFabricatorTests
{
    private static FakeTimeProvider FakeAt(long unixSeconds)
        => new(DateTimeOffset.FromUnixTimeSeconds(unixSeconds));

    [Fact]
    public void Sequential_calls_within_same_second_increment_only_I()
    {
        FakeTimeProvider clock = FakeAt(1_700_000_000);
        OptimeFabricator fab = new(clock);

        BsonTimestamp t1 = fab.NextOptime();
        BsonTimestamp t2 = fab.NextOptime();
        BsonTimestamp t3 = fab.NextOptime();

        t1.Timestamp.Should().Be(1_700_000_000);
        t1.Increment.Should().Be(1);

        t2.Timestamp.Should().Be(1_700_000_000);
        t2.Increment.Should().Be(2);

        t3.Timestamp.Should().Be(1_700_000_000);
        t3.Increment.Should().Be(3);
    }

    [Fact]
    public void Crossing_second_boundary_advances_T_and_resets_I_to_1()
    {
        FakeTimeProvider clock = FakeAt(1_700_000_000);
        OptimeFabricator fab = new(clock);

        BsonTimestamp t1 = fab.NextOptime();
        t1.Timestamp.Should().Be(1_700_000_000);
        t1.Increment.Should().Be(1);

        clock.Advance(TimeSpan.FromSeconds(1));

        BsonTimestamp t2 = fab.NextOptime();
        t2.Timestamp.Should().Be(1_700_000_001);
        t2.Increment.Should().Be(1, "I resets on T advance per Fixes.md §3.1");
    }

    [Fact]
    public void Clock_regression_clamps_T_and_keeps_I_strictly_monotonic()
    {
        // FakeTimeProvider refuses backwards SetUtcNow, so use a hand-rolled provider
        // that simulates an NTP step-back.
        MutableTimeProvider clock = new(DateTimeOffset.FromUnixTimeSeconds(1_700_000_010));
        OptimeFabricator fab = new(clock);

        // Burn a few increments at T=10.
        BsonTimestamp before1 = fab.NextOptime();
        BsonTimestamp before2 = fab.NextOptime();
        before1.Timestamp.Should().Be(1_700_000_010);
        before2.Increment.Should().Be(2);

        // NTP steps the clock backwards 5 seconds.
        clock.Set(DateTimeOffset.FromUnixTimeSeconds(1_700_000_005));

        BsonTimestamp afterRegression = fab.NextOptime();

        // T must stay at the previous value (not regress); I must continue incrementing.
        afterRegression.Timestamp.Should().Be(1_700_000_010, "T must not regress");
        afterRegression.Increment.Should().Be(3, "I must keep advancing");

        // And the new value MUST still be strictly greater than the prior one.
        Compare(afterRegression, before2).Should().BeGreaterThan(0);
    }

    [Fact]
    public void Parallel_calls_produce_strictly_monotone_distinct_values()
    {
        FakeTimeProvider clock = FakeAt(1_700_000_000);
        OptimeFabricator fab = new(clock);
        const int total = 10_000;
        BsonTimestamp[] results = new BsonTimestamp[total];

        Parallel.For(0, total, i => results[i] = fab.NextOptime());

        // All values distinct.
        HashSet<long> packed = new();
        foreach (BsonTimestamp ts in results)
        {
            packed.Add(((long)ts.Timestamp << 32) | (uint)ts.Increment).Should().BeTrue(
                "every concurrent NextOptime call must return a unique value");
        }
        packed.Count.Should().Be(total);

        // Sorted view must be strictly increasing.
        BsonTimestamp[] sorted = results.OrderBy(t => (long)t.Timestamp << 32 | (uint)t.Increment).ToArray();
        for (int i = 1; i < sorted.Length; i++)
        {
            Compare(sorted[i], sorted[i - 1]).Should().BeGreaterThan(0);
        }
    }

    [Fact]
    public void Ctor_throws_on_null_time_provider()
    {
        FluentActions.Invoking(() => new OptimeFabricator(null!))
            .Should().Throw<ArgumentNullException>();
    }

    private static int Compare(BsonTimestamp a, BsonTimestamp b)
    {
        long ap = ((long)a.Timestamp << 32) | (uint)a.Increment;
        long bp = ((long)b.Timestamp << 32) | (uint)b.Increment;
        return ap.CompareTo(bp);
    }

    /// <summary>
    /// Minimal mutable <see cref="TimeProvider"/> that — unlike <see cref="FakeTimeProvider"/> —
    /// allows the wall clock to step BACKWARDS, so we can simulate an NTP regression.
    /// </summary>
    private sealed class MutableTimeProvider : TimeProvider
    {
        private DateTimeOffset _now;
        public MutableTimeProvider(DateTimeOffset start) { _now = start; }
        public void Set(DateTimeOffset value) => _now = value;
        public override DateTimeOffset GetUtcNow() => _now;
    }
}
