using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Mirror;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Mirror;

public class FileSpillJournalTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"dwp-spill-{Guid.NewGuid():N}.bin");

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        if (File.Exists(_path))
        {
            try { File.Delete(_path); } catch (IOException) { /* test cleanup best-effort */ }
        }
    }

    private FileSpillJournal Create(JournalMode mode = JournalMode.Async, long maxBytes = 1024 * 1024)
        => new(
            Options.Create(new JournalOptions { Mode = mode, SpillPath = _path, MaxBytes = maxBytes }),
            NullLogger<FileSpillJournal>.Instance);

    private static MirrorEnvelope MakeEnv(string sessionId = "s", byte[]? payload = null)
        => new(
            Db: "db",
            Coll: "c",
            OpType: "insert",
            BsonPayload: payload ?? new byte[] { 0x05, 0, 0, 0, 0 },
            EnqueuedAtUnixMs: 1700_000_000_000L,
            SessionId: sessionId,
            OperationTime: new BsonTimestamp(1700_000_000, 1));

    [Fact]
    public async Task TryWrite_then_ReadBatch_returns_envelopes_in_order()
    {
        await using FileSpillJournal j = Create();
        j.TryWrite(MakeEnv("s1")).Should().BeTrue();
        j.TryWrite(MakeEnv("s2")).Should().BeTrue();
        j.TryWrite(MakeEnv("s3")).Should().BeTrue();

        j.BytesPending.Should().BeGreaterThan(0);

        IReadOnlyList<SpillEntry> batch = await j.ReadBatchAsync(maxCount: 10, CancellationToken.None);
        batch.Should().HaveCount(3);
        batch.Select(e => e.Envelope.SessionId).Should().Equal("s1", "s2", "s3");
        batch[^1].EndOffset.Should().Be(j.BytesPending);
    }

    [Fact]
    public async Task ReadBatch_respects_maxCount()
    {
        await using FileSpillJournal j = Create();
        for (int i = 0; i < 5; i++)
        {
            j.TryWrite(MakeEnv($"s{i}")).Should().BeTrue();
        }

        IReadOnlyList<SpillEntry> batch = await j.ReadBatchAsync(maxCount: 2, CancellationToken.None);
        batch.Should().HaveCount(2);
        batch.Select(e => e.Envelope.SessionId).Should().Equal("s0", "s1");
    }

    [Fact]
    public async Task ReadBatch_does_not_advance_cursor_without_Ack()
    {
        await using FileSpillJournal j = Create();
        j.TryWrite(MakeEnv("s1")).Should().BeTrue();
        j.TryWrite(MakeEnv("s2")).Should().BeTrue();

        long bytesBefore = j.BytesPending;
        IReadOnlyList<SpillEntry> first = await j.ReadBatchAsync(maxCount: 10, CancellationToken.None);
        IReadOnlyList<SpillEntry> second = await j.ReadBatchAsync(maxCount: 10, CancellationToken.None);

        j.BytesPending.Should().Be(bytesBefore, "no Ack was called");
        first.Select(e => e.Envelope.SessionId).Should().Equal(second.Select(e => e.Envelope.SessionId));
    }

    [Fact]
    public async Task AckAsync_advances_cursor_past_acked_entries()
    {
        await using FileSpillJournal j = Create();
        j.TryWrite(MakeEnv("s1")).Should().BeTrue();
        j.TryWrite(MakeEnv("s2")).Should().BeTrue();
        j.TryWrite(MakeEnv("s3")).Should().BeTrue();

        IReadOnlyList<SpillEntry> batch = await j.ReadBatchAsync(maxCount: 2, CancellationToken.None);
        await j.AckAsync(batch, CancellationToken.None);

        IReadOnlyList<SpillEntry> remaining = await j.ReadBatchAsync(maxCount: 10, CancellationToken.None);
        remaining.Should().HaveCount(1);
        remaining[0].Envelope.SessionId.Should().Be("s3");
    }

    [Fact]
    public async Task Full_drain_truncates_file_to_zero()
    {
        await using FileSpillJournal j = Create();
        j.TryWrite(MakeEnv("s1")).Should().BeTrue();
        j.TryWrite(MakeEnv("s2")).Should().BeTrue();

        IReadOnlyList<SpillEntry> batch = await j.ReadBatchAsync(maxCount: 10, CancellationToken.None);
        await j.AckAsync(batch, CancellationToken.None);

        j.BytesPending.Should().Be(0);
        new FileInfo(_path).Length.Should().Be(0);

        // Journal should accept new writes after truncation.
        j.TryWrite(MakeEnv("s3")).Should().BeTrue();
        IReadOnlyList<SpillEntry> after = await j.ReadBatchAsync(maxCount: 10, CancellationToken.None);
        after.Should().HaveCount(1);
        after[0].Envelope.SessionId.Should().Be("s3");
    }

    [Fact]
    public async Task TryWrite_returns_false_when_max_bytes_would_be_exceeded()
    {
        MirrorEnvelope env = MakeEnv();
        int size = SpillFrame.ComputeSize(env);

        await using FileSpillJournal j = Create(maxBytes: size); // room for exactly one envelope
        j.TryWrite(env).Should().BeTrue();
        j.TryWrite(env).Should().BeFalse();
    }

    [Fact]
    public async Task Sync_mode_persists_payload_to_disk_on_each_write()
    {
        await using (FileSpillJournal j = Create(mode: JournalMode.Sync))
        {
            j.TryWrite(MakeEnv("sync-1")).Should().BeTrue();
            // File length must reflect the write immediately (fsync semantics).
            new FileInfo(_path).Length.Should().BeGreaterThan(0);
        }
    }

    [Fact]
    public async Task Concurrent_writers_do_not_corrupt_journal()
    {
        await using FileSpillJournal j = Create(maxBytes: 16 * 1024 * 1024);
        const int writersCount = 8;
        const int perWriter = 50;

        Task[] writers = new Task[writersCount];
        for (int w = 0; w < writersCount; w++)
        {
            int writerId = w;
            writers[w] = Task.Run(() =>
            {
                for (int i = 0; i < perWriter; i++)
                {
                    j.TryWrite(MakeEnv($"w{writerId}-i{i}")).Should().BeTrue();
                }
            });
        }
        await Task.WhenAll(writers);

        IReadOnlyList<SpillEntry> all = await j.ReadBatchAsync(maxCount: writersCount * perWriter, CancellationToken.None);
        all.Should().HaveCount(writersCount * perWriter);
        all.Select(e => e.Envelope.SessionId).Distinct().Should().HaveCount(writersCount * perWriter);
    }

    [Fact]
    public async Task Reopening_journal_recovers_unacked_envelopes()
    {
        // First instance: write 3, dispose without ack.
        await using (FileSpillJournal first = Create())
        {
            first.TryWrite(MakeEnv("r1")).Should().BeTrue();
            first.TryWrite(MakeEnv("r2")).Should().BeTrue();
            first.TryWrite(MakeEnv("r3")).Should().BeTrue();
        }

        new FileInfo(_path).Length.Should().BeGreaterThan(0);

        // Second instance: must recover and replay.
        await using FileSpillJournal second = Create();
        second.BytesPending.Should().BeGreaterThan(0);

        IReadOnlyList<SpillEntry> batch = await second.ReadBatchAsync(maxCount: 10, CancellationToken.None);
        batch.Should().HaveCount(3);
        batch.Select(e => e.Envelope.SessionId).Should().Equal("r1", "r2", "r3");

        await second.AckAsync(batch, CancellationToken.None);
        second.BytesPending.Should().Be(0);
    }

    [Fact]
    public async Task Reopening_journal_truncates_torn_tail()
    {
        // Write a clean envelope, dispose.
        await using (FileSpillJournal first = Create())
        {
            first.TryWrite(MakeEnv("good")).Should().BeTrue();
        }

        long cleanLength = new FileInfo(_path).Length;

        // Simulate a torn tail by appending bogus bytes.
        await using (FileStream torn = new(_path, FileMode.Append, FileAccess.Write))
        {
            byte[] junk = new byte[32];
            new Random(42).NextBytes(junk);
            await torn.WriteAsync(junk);
        }
        new FileInfo(_path).Length.Should().Be(cleanLength + 32);

        // Recovery must truncate back to last good frame.
        await using FileSpillJournal recovered = Create();
        new FileInfo(_path).Length.Should().Be(cleanLength);

        IReadOnlyList<SpillEntry> batch = await recovered.ReadBatchAsync(maxCount: 10, CancellationToken.None);
        batch.Should().HaveCount(1);
        batch[0].Envelope.SessionId.Should().Be("good");
    }
}
