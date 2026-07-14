using System.Diagnostics;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Mirror.Blob;
using AzDocDBProxy_DualWrt.Worker.Apply;
using AzDocDBProxy_DualWrt.Worker.Config;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace AzDocDBProxy_DualWrt.BlobLoad;

/// <summary>
/// Standalone load generator for the blob-log transport. Designed to run inside an Azure
/// container (ACI / Container Apps Job / AKS pod) co-located with the target Storage
/// account so the in-region throughput is observed directly without WAN noise.
///
/// Modes:
///   sink   — N envelopes → blob, exit. Run multiple instances (different --replica-id)
///            for multi-replica load.
///   drain  — list-and-lease replica folders, apply N envelopes, exit. Run multiple
///            instances to simulate multiple drainers (each picks up an unleased folder).
///   both   — single-process sink+drain; equivalent to the in-test latency measurement
///            but against a real account.
///
/// Auth: BlobLogClient.Create picks ManagedIdentityCredential when AZURE_CLIENT_ID is set,
/// DefaultAzureCredential otherwise, and falls back to a connection string only when
/// AccountUri is unset (with a warning).
/// </summary>
internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        try
        {
            Options opts = Options.Parse(args);
            using ILoggerFactory lf = LoggerFactory.Create(b => b
                .AddSimpleConsole(o =>
                {
                    o.SingleLine = true;
                    o.TimestampFormat = "HH:mm:ss.fff ";
                })
                .SetMinimumLevel(LogLevel.Information));
            ILogger log = lf.CreateLogger("blobload");

            // drop-target doesn't touch blob storage; skip BlobLogClient construction entirely.
            if (opts.Mode == Mode.DropTarget)
            {
                log.LogInformation("Mode={Mode}", opts.Mode);
                return await RunDropTargetAsync(opts, log);
            }

            BlobMirrorOptions mirror = new()
            {
                AccountUri = opts.AccountUri,
                ConnectionString = opts.ConnectionString,
                ContainerName = opts.ContainerName,
                ReplicaId = opts.ReplicaId,
                LaneCount = opts.Lanes,
                BatchSize = opts.BatchSize,
                FlushIntervalMs = opts.FlushIntervalMs,
                JanitorIntervalSeconds = opts.JanitorIntervalSeconds,
                LeaseDurationSeconds = opts.LeaseDurationSeconds,
                ReaderPollIntervalMs = opts.ReaderPollIntervalMs,
                DeleteAfterApply = opts.DeleteAfterApply,
                MaxLeasesPerDrainer = opts.MaxLeasesPerDrainer,
            };
            IOptions<BlobMirrorOptions> mirrorWrap = Microsoft.Extensions.Options.Options.Create(mirror);
            BlobLogClient client = BlobLogClient.Create(mirror, lf.CreateLogger<BlobLogClient>());

            log.LogInformation(
                "Mode={Mode} N={N} Lanes={Lanes} Batch={Batch} Container={Container} Replica={Replica}",
                opts.Mode, opts.N, opts.Lanes, opts.BatchSize, opts.ContainerName, opts.ReplicaId);

            return opts.Mode switch
            {
                Mode.Sink => await RunSinkAsync(opts, mirrorWrap, client, lf, log),
                Mode.Drain => await RunDrainAsync(opts, mirrorWrap, client, lf, log),
                Mode.Both => await RunBothAsync(opts, mirrorWrap, client, lf, log),
                _ => throw new InvalidOperationException($"Unknown mode {opts.Mode}"),
            };
        }
        catch (ArgumentException ex)
        {
            Console.Error.WriteLine($"argument error: {ex.Message}");
            Options.PrintUsage(Console.Error);
            return 2;
        }
    }

    private static async Task<int> RunSinkAsync(
        Options opts,
        IOptions<BlobMirrorOptions> mirrorWrap,
        BlobLogClient client,
        ILoggerFactory lf,
        ILogger log)
    {
        BlobMirrorSink sink = new(client, mirrorWrap, lf, lf.CreateLogger<BlobMirrorSink>());
        await sink.StartAsync(CancellationToken.None);

        Stopwatch wall = Stopwatch.StartNew();
        long progressTick = 0;
        for (int i = 0; i < opts.N; i++)
        {
            int globalId = i * opts.ReplicaCount + opts.ReplicaIndex;
            byte[] payload = BuildPayload(globalId, opts.PayloadSize);
            MirrorEnvelope env = NewEnvelope(globalId, payload, opts.TargetDb, opts.TargetColl);
            MirrorEnqueueOutcome outcome = await sink.EnqueueAsync(env, CancellationToken.None);
            if (outcome == MirrorEnqueueOutcome.Dropped)
            {
                log.LogError("sink dropped envelope at i={I} (channel back-pressure exhausted)", i);
                return 3;
            }
            if (wall.ElapsedMilliseconds - progressTick > 5000)
            {
                progressTick = wall.ElapsedMilliseconds;
                log.LogInformation(
                    "sink progress: {Done:N0}/{Total:N0} ({Rate:N0} env/s)",
                    i + 1, opts.N, (i + 1) * 1000.0 / wall.ElapsedMilliseconds);
            }
        }
        long enqueueMs = wall.ElapsedMilliseconds;
        await sink.StopAsync(CancellationToken.None); // flush
        long flushMs = wall.ElapsedMilliseconds;

        log.LogInformation(
            "RESULT sink n={N} enqueue_ms={Enqueue} flush_ms={Flush} rate_env_s={Rate:F0} replica_index={Idx} replica_count={Cnt}",
            opts.N, enqueueMs, flushMs, opts.N * 1000.0 / flushMs, opts.ReplicaIndex, opts.ReplicaCount);
        return 0;
    }

    private static async Task<int> RunDropTargetAsync(Options opts, ILogger log)
    {
        if (opts.ApplyMode != ApplyMode.Mongo)
        {
            log.LogError("--mode drop-target requires --apply-mode mongo");
            return 2;
        }
        string? connStr = Environment.GetEnvironmentVariable(opts.MongoConnEnv);
        if (string.IsNullOrWhiteSpace(connStr))
        {
            log.LogError("--mode drop-target requires env var '{Env}'", opts.MongoConnEnv);
            return 5;
        }
        MongoClientSettings settings = MongoClientSettings.FromConnectionString(connStr);
        IMongoClient mc = new MongoClient(settings);
        log.LogWarning("drop-target: dropping {Db}.{Coll}", opts.TargetDb, opts.TargetColl);
        await mc.GetDatabase(opts.TargetDb).DropCollectionAsync(opts.TargetColl);
        log.LogInformation("RESULT drop-target db={Db} coll={Coll} ok=true", opts.TargetDb, opts.TargetColl);
        return 0;
    }

    private static async Task<int> RunDrainAsync(
        Options opts,
        IOptions<BlobMirrorOptions> mirrorWrap,
        BlobLogClient client,
        ILoggerFactory lf,
        ILogger log)
    {
        // Optional: wire a real MongoBulkMirrorApplier so the drain actually writes to
        // DocumentDB instead of dropping envelopes. Default is the legacy no-op (transport-only
        // measurement). When --apply-mode mongo, the connection string is read from the env
        // var named by --mongo-conn-env (never on CLI for secrets).
        IMirrorApplier? mongoApplier = null;
        if (opts.ApplyMode == ApplyMode.Mongo)
        {
            string? connStr = Environment.GetEnvironmentVariable(opts.MongoConnEnv);
            if (string.IsNullOrWhiteSpace(connStr))
            {
                log.LogError(
                    "--apply-mode mongo requires env var '{Env}' to be set with the DocumentDB connection string",
                    opts.MongoConnEnv);
                return 5;
            }
            MongoClientSettings settings = MongoClientSettings.FromConnectionString(connStr);
            settings.MaxConnectionPoolSize = Math.Max(256, opts.Lanes * 32);
            settings.RetryWrites = false;
            IMongoClient mc = new MongoClient(settings);

            if (opts.EnsureEmptyTarget)
            {
                log.LogWarning(
                    "apply-mongo: dropping target {Db}.{Coll} before drain (--ensure-empty-target)",
                    opts.TargetDb, opts.TargetColl);
                await mc.GetDatabase(opts.TargetDb).DropCollectionAsync(opts.TargetColl);
            }

            WorkerMongoOptions wmo = new()
            {
                BulkOrdered = opts.BulkOrdered,
                ApplyTimeoutMs = opts.ApplyTimeoutMs,
                MaxBulkBatchSize = opts.MaxBulkBatchSize,
                NoopApply = false,
            };
            IIdempotencyProbe probe = new MongoIdempotencyProbe(mc);
            mongoApplier = new MongoBulkMirrorApplier(
                mc, probe, Microsoft.Extensions.Options.Options.Create(wmo),
                lf.CreateLogger<MongoBulkMirrorApplier>());
            log.LogInformation(
                "apply-mongo: applier wired (db={Db} coll={Coll} bulk-ordered={Ord} apply-timeout-ms={T} max-bulk-batch={B} pool={Pool})",
                opts.TargetDb, opts.TargetColl, opts.BulkOrdered, opts.ApplyTimeoutMs,
                opts.MaxBulkBatchSize, settings.MaxConnectionPoolSize);
        }

        int received = 0;
        int applied = 0;
        int transientTotal = 0;
        int dlqTotal = 0;
        Stopwatch firstDelivery = new();
        BlobBatchApplier applier = async (envelopes, ct) =>
        {
            int now = Interlocked.Add(ref received, envelopes.Count);
            if (!firstDelivery.IsRunning)
            {
                firstDelivery.Start();
            }
            if (mongoApplier is null)
            {
                return;
            }

            IReadOnlyList<MirrorApplyOutcome> outcomes =
                await mongoApplier.ApplyAsync(envelopes, ct).ConfigureAwait(false);

            int completed = 0;
            int transient = 0;
            int dlq = 0;
            for (int i = 0; i < outcomes.Count; i++)
            {
                switch (outcomes[i].Status)
                {
                    case MirrorApplyStatus.Completed: completed++; break;
                    case MirrorApplyStatus.TransientFailure: transient++; break;
                    default: dlq++; break;
                }
            }
            Interlocked.Add(ref applied, completed);
            if (transient > 0)
            {
                Interlocked.Add(ref transientTotal, transient);
                throw new InvalidOperationException(
                    $"applier returned {transient}/{outcomes.Count} TransientFailure; aborting batch so reader retries.");
            }
            if (dlq > 0)
            {
                Interlocked.Add(ref dlqTotal, dlq);
            }
        };

        BlobMirrorDrainService drain = new(
            client, mirrorWrap, applier, lf, lf.CreateLogger<BlobMirrorDrainService>());
        Stopwatch wall = Stopwatch.StartNew();
        await drain.StartAsync(CancellationToken.None);

        DateTime deadline = DateTime.UtcNow + TimeSpan.FromMinutes(opts.TimeoutMinutes);
        long progressTick = 0;
        while (DateTime.UtcNow < deadline && Volatile.Read(ref received) < opts.N)
        {
            await Task.Delay(250);
            if (wall.ElapsedMilliseconds - progressTick > 5000)
            {
                progressTick = wall.ElapsedMilliseconds;
                int r = Volatile.Read(ref received);
                int a = Volatile.Read(ref applied);
                log.LogInformation(
                    "drain progress: recv={Done:N0}/{Total:N0} applied={Applied:N0} ({Rate:N0} env/s recv, active={Active})",
                    r, opts.N, a, r * 1000.0 / wall.ElapsedMilliseconds, drain.ActiveDrainCount);
            }
        }
        long totalMs = wall.ElapsedMilliseconds;
        await drain.StopAsync(CancellationToken.None);
        await drain.DisposeAsync();

        if (received < opts.N)
        {
            log.LogError(
                "RESULT drain INCOMPLETE n={N} received={Received} applied={Applied} transient={Transient} dlq={Dlq} total_ms={Total} (timeout after {Timeout}m)",
                opts.N, received, applied, transientTotal, dlqTotal, totalMs, opts.TimeoutMinutes);
            return 4;
        }
        log.LogInformation(
            "RESULT drain n={N} applied={Applied} transient={Transient} dlq={Dlq} total_ms={Total} rate_env_s={Rate:F0} apply_mode={Mode}",
            opts.N, applied, transientTotal, dlqTotal, totalMs, opts.N * 1000.0 / totalMs, opts.ApplyMode);
        return 0;
    }

    private static async Task<int> RunBothAsync(
        Options opts,
        IOptions<BlobMirrorOptions> mirrorWrap,
        BlobLogClient client,
        ILoggerFactory lf,
        ILogger log)
    {
        int received = 0;
        BlobBatchApplier applier = (envelopes, ct) =>
        {
            Interlocked.Add(ref received, envelopes.Count);
            return Task.CompletedTask;
        };

        BlobMirrorDrainService drain = new(
            client, mirrorWrap, applier, lf, lf.CreateLogger<BlobMirrorDrainService>());
        BlobMirrorSink sink = new(client, mirrorWrap, lf, lf.CreateLogger<BlobMirrorSink>());
        Stopwatch wall = Stopwatch.StartNew();
        await sink.StartAsync(CancellationToken.None);
        await drain.StartAsync(CancellationToken.None);

        long progressTick = 0;
        for (int i = 0; i < opts.N; i++)
        {
            int globalId = i * opts.ReplicaCount + opts.ReplicaIndex;
            byte[] payload = BuildPayload(globalId, opts.PayloadSize);
            MirrorEnvelope env = NewEnvelope(globalId, payload, opts.TargetDb, opts.TargetColl);
            MirrorEnqueueOutcome outcome = await sink.EnqueueAsync(env, CancellationToken.None);
            if (outcome == MirrorEnqueueOutcome.Dropped)
            {
                log.LogError("sink dropped envelope at i={I}", i);
                return 3;
            }
            if (wall.ElapsedMilliseconds - progressTick > 5000)
            {
                progressTick = wall.ElapsedMilliseconds;
                int r = Volatile.Read(ref received);
                log.LogInformation(
                    "progress: enq={Enq:N0}/{Total:N0} drained={Drained:N0} ({EnqRate:N0} env/s enq)",
                    i + 1, opts.N, r, (i + 1) * 1000.0 / wall.ElapsedMilliseconds);
            }
        }
        long enqueueMs = wall.ElapsedMilliseconds;

        DateTime deadline = DateTime.UtcNow + TimeSpan.FromMinutes(opts.TimeoutMinutes);
        while (DateTime.UtcNow < deadline && Volatile.Read(ref received) < opts.N)
        {
            await Task.Delay(250);
            if (wall.ElapsedMilliseconds - progressTick > 5000)
            {
                progressTick = wall.ElapsedMilliseconds;
                int r = Volatile.Read(ref received);
                log.LogInformation(
                    "drain progress: {Done:N0}/{Total:N0} ({Rate:N0} env/s, active={Active})",
                    r, opts.N, r * 1000.0 / wall.ElapsedMilliseconds, drain.ActiveDrainCount);
            }
        }
        long totalMs = wall.ElapsedMilliseconds;

        await sink.StopAsync(CancellationToken.None);
        await drain.StopAsync(CancellationToken.None);
        await drain.DisposeAsync();

        if (received < opts.N)
        {
            log.LogError(
                "RESULT both INCOMPLETE n={N} received={Received} enqueue_ms={Enq} total_ms={Total}",
                opts.N, received, enqueueMs, totalMs);
            return 4;
        }
        log.LogInformation(
            "RESULT both n={N} enqueue_ms={Enq} total_ms={Total} drain_tail_ms={Tail} enq_rate_env_s={EnqRate:F0} e2e_rate_env_s={E2eRate:F0}",
            opts.N, enqueueMs, totalMs, totalMs - enqueueMs,
            opts.N * 1000.0 / enqueueMs, opts.N * 1000.0 / totalMs);
        return 0;
    }

    private static MirrorEnvelope NewEnvelope(int i, byte[] payload, string db, string coll) => new(
        Db: db,
        Coll: coll,
        OpType: "insert",
        BsonPayload: payload,
        EnqueuedAtUnixMs: 0L,
        SessionId: "s0",
        OperationTime: new BsonTimestamp(1, i + 1),
        DocumentKey: new BsonDocument { ["_id"] = i });

    // Build a doc whose _id matches the envelope's DocumentKey._id so the applier's
    // InsertOneModel hits a UNIQUE _id per envelope (otherwise every doc after #1
    // would collide on _id, defeating the perf measurement).
    private static byte[] BuildPayload(int i, int payloadSize)
    {
        BsonDocument doc = new()
        {
            ["_id"] = i,
            ["payload"] = new string('x', Math.Max(0, payloadSize)),
        };
        return doc.ToBson();
    }

    private enum Mode { Sink, Drain, Both, DropTarget }

    private enum ApplyMode { Noop, Mongo }

    private sealed class Options
    {
        public Mode Mode { get; set; } = Mode.Both;
        public int N { get; set; } = 1_000_000;
        public string? AccountUri { get; set; }
        public string? ConnectionString { get; set; }
        public string ContainerName { get; set; } = "blob-load";
        public string ReplicaId { get; set; } = "R0";
        public int Lanes { get; set; } = 8;
        public int BatchSize { get; set; } = 200;
        public int FlushIntervalMs { get; set; } = 25;
        public int JanitorIntervalSeconds { get; set; } = 1;
        public int LeaseDurationSeconds { get; set; } = 30;
        public int ReaderPollIntervalMs { get; set; } = 25;
        public bool DeleteAfterApply { get; set; } = true;
        public int MaxLeasesPerDrainer { get; set; }
        public int PayloadSize { get; set; } = 64;
        public int TimeoutMinutes { get; set; } = 30;

        // Multi-replica _id partitioning. globalId = i * ReplicaCount + ReplicaIndex so
        // overlapping sink replicas write disjoint _id ranges and don't collide on apply.
        public int ReplicaIndex { get; set; }
        public int ReplicaCount { get; set; } = 1;

        // --apply-mode mongo path (drain mode only). When ApplyMode == Noop the drain
        // behaves as before: count envelopes and discard — measures transport only.
        public ApplyMode ApplyMode { get; set; } = ApplyMode.Noop;
        public string MongoConnEnv { get; set; } = "MONGOLOAD_CONN_STRING";
        public string TargetDb { get; set; } = "lat";
        public string TargetColl { get; set; } = "items";
        public bool BulkOrdered { get; set; }
        public int ApplyTimeoutMs { get; set; } = 60_000;
        public int MaxBulkBatchSize { get; set; } = 1_000;
        public bool EnsureEmptyTarget { get; set; }

        public static Options Parse(string[] args)
        {
            Options o = new();
            for (int i = 0; i < args.Length; i++)
            {
                string a = args[i];
                string? Next() => i + 1 < args.Length ? args[++i] : throw new ArgumentException($"missing value after {a}");
                switch (a)
                {
                    case "--mode":
                        o.Mode = Next()!.ToLowerInvariant() switch
                        {
                            "sink" => Mode.Sink,
                            "drain" => Mode.Drain,
                            "both" => Mode.Both,
                            "drop-target" => Mode.DropTarget,
                            string s => throw new ArgumentException($"unknown mode '{s}'"),
                        };
                        break;
                    case "--n": o.N = int.Parse(Next()!); break;
                    case "--account-uri": o.AccountUri = Next(); break;
                    case "--connection-string": o.ConnectionString = Next(); break;
                    case "--container": o.ContainerName = Next()!; break;
                    case "--replica-id": o.ReplicaId = Next()!; break;
                    case "--lanes": o.Lanes = int.Parse(Next()!); break;
                    case "--batch-size": o.BatchSize = int.Parse(Next()!); break;
                    case "--flush-interval-ms": o.FlushIntervalMs = int.Parse(Next()!); break;
                    case "--janitor-interval-s": o.JanitorIntervalSeconds = int.Parse(Next()!); break;
                    case "--lease-duration-s": o.LeaseDurationSeconds = int.Parse(Next()!); break;
                    case "--reader-poll-ms": o.ReaderPollIntervalMs = int.Parse(Next()!); break;
                    case "--delete-after-apply": o.DeleteAfterApply = bool.Parse(Next()!); break;
                    case "--max-leases-per-drainer": o.MaxLeasesPerDrainer = int.Parse(Next()!); break;
                    case "--payload-size": o.PayloadSize = int.Parse(Next()!); break;
                    case "--timeout-min": o.TimeoutMinutes = int.Parse(Next()!); break;
                    case "--replica-index": o.ReplicaIndex = int.Parse(Next()!); break;
                    case "--replica-count": o.ReplicaCount = int.Parse(Next()!); break;
                    case "--apply-mode":
                        o.ApplyMode = Next()!.ToLowerInvariant() switch
                        {
                            "noop" => ApplyMode.Noop,
                            "mongo" => ApplyMode.Mongo,
                            string s => throw new ArgumentException($"unknown apply-mode '{s}' (use noop|mongo)"),
                        };
                        break;
                    case "--mongo-conn-env": o.MongoConnEnv = Next()!; break;
                    case "--target-db": o.TargetDb = Next()!; break;
                    case "--target-coll": o.TargetColl = Next()!; break;
                    case "--bulk-ordered": o.BulkOrdered = true; break;
                    case "--apply-timeout-ms": o.ApplyTimeoutMs = int.Parse(Next()!); break;
                    case "--max-bulk-batch": o.MaxBulkBatchSize = int.Parse(Next()!); break;
                    case "--ensure-empty-target": o.EnsureEmptyTarget = true; break;
                    case "-h" or "--help":
                        PrintUsage(Console.Out);
                        Environment.Exit(0);
                        break;
                    default:
                        throw new ArgumentException($"unknown flag '{a}'");
                }
            }
            if (string.IsNullOrWhiteSpace(o.AccountUri) && string.IsNullOrWhiteSpace(o.ConnectionString))
            {
                // Also support env vars so the ACA Job manifest can stay flag-free.
                o.AccountUri = Environment.GetEnvironmentVariable("BLOBLOAD_ACCOUNT_URI");
                o.ConnectionString = Environment.GetEnvironmentVariable("BLOBLOAD_CONNECTION_STRING");
            }
            string? envN = Environment.GetEnvironmentVariable("BLOBLOAD_N");
            if (int.TryParse(envN, out int n) && n > 0)
            {
                o.N = n;
            }
            string? envMode = Environment.GetEnvironmentVariable("BLOBLOAD_MODE");
            if (!string.IsNullOrWhiteSpace(envMode))
            {
                o.Mode = envMode.ToLowerInvariant() switch
                {
                    "sink" => Mode.Sink,
                    "drain" => Mode.Drain,
                    "both" => Mode.Both,
                    _ => o.Mode,
                };
            }
            string? envApply = Environment.GetEnvironmentVariable("BLOBLOAD_APPLY_MODE");
            if (!string.IsNullOrWhiteSpace(envApply))
            {
                o.ApplyMode = envApply.ToLowerInvariant() switch
                {
                    "noop" => ApplyMode.Noop,
                    "mongo" => ApplyMode.Mongo,
                    _ => o.ApplyMode,
                };
            }
            // drop-target doesn't touch storage, so don't require an account URI for it.
            if (o.Mode != Mode.DropTarget &&
                string.IsNullOrWhiteSpace(o.AccountUri) &&
                string.IsNullOrWhiteSpace(o.ConnectionString))
            {
                throw new ArgumentException("must set --account-uri (managed identity, production) or --connection-string (dev)");
            }
            if (o.ReplicaCount < 1) throw new ArgumentException("--replica-count must be >= 1");
            if (o.ReplicaIndex < 0 || o.ReplicaIndex >= o.ReplicaCount)
                throw new ArgumentException($"--replica-index must be in [0, --replica-count) but was {o.ReplicaIndex}/{o.ReplicaCount}");
            return o;
        }

        public static void PrintUsage(TextWriter w)
        {
            w.WriteLine("dwp-blob-load --mode sink|drain|both|drop-target --n <count> --account-uri https://<acct>.blob.core.windows.net");
            w.WriteLine("              [--container <name>] [--replica-id <id>] [--lanes 8] [--batch-size 200]");
            w.WriteLine("              [--flush-interval-ms 25] [--janitor-interval-s 1] [--reader-poll-ms 25]");
            w.WriteLine("              [--lease-duration-s 30] [--delete-after-apply true|false] [--max-leases-per-drainer 0]");
            w.WriteLine("              [--payload-size 64] [--replica-index 0] [--replica-count 1]");
            w.WriteLine("              [--timeout-min 30] [--connection-string <dev only>]");
            w.WriteLine();
            w.WriteLine("Drain-with-real-Mongo path (writes to DocumentDB; default is no-op transport measurement):");
            w.WriteLine("              [--apply-mode noop|mongo] [--mongo-conn-env MONGOLOAD_CONN_STRING]");
            w.WriteLine("              [--target-db lat] [--target-coll items]");
            w.WriteLine("              [--bulk-ordered] [--apply-timeout-ms 60000] [--max-bulk-batch 1000]");
            w.WriteLine("              [--ensure-empty-target]");
            w.WriteLine();
            w.WriteLine("Env overrides: BLOBLOAD_ACCOUNT_URI, BLOBLOAD_CONNECTION_STRING, BLOBLOAD_N, BLOBLOAD_MODE,");
            w.WriteLine("               BLOBLOAD_APPLY_MODE, <MongoConnEnv> (default MONGOLOAD_CONN_STRING).");
            w.WriteLine("Auth: AZURE_CLIENT_ID set -> ManagedIdentityCredential(clientId); else DefaultAzureCredential.");
        }
    }
}
