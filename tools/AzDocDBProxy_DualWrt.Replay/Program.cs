using System.Diagnostics;
using MongoDB.Bson;
using MongoDB.Driver;

// This is a measurement/probe tool, not production code. Relax a few style/quality rules.
#pragma warning disable IDE0011 // Add braces to single-line if
#pragma warning disable IDE0008 // Use explicit type instead of var
#pragma warning disable CA1031 // Catch general exception types — by design here

namespace AzDocDBProxy_DualWrt.Replay;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args.Length == 0)
        {
            PrintUsage();
            return 2;
        }

        switch (args[0].ToLowerInvariant())
        {
            case "probe":
                return await ProbeAsync(args.AsSpan(1).ToArray()).ConfigureAwait(false);
            case "drain":
                Console.Error.WriteLine("dwp-replay drain: not yet implemented (Phase 5).");
                return 2;
            case "-h":
            case "--help":
            case "help":
                PrintUsage();
                return 0;
            default:
                Console.Error.WriteLine($"dwp-replay: unknown subcommand '{args[0]}'");
                PrintUsage();
                return 2;
        }
    }

    private static void PrintUsage()
    {
        Console.Error.WriteLine("""
dwp-replay <subcommand>

Subcommands:
  probe   End-to-end dual-write throughput + convergence probe.
          Writes N docs through the proxy and verifies they land on the secondary.

          Required env vars:
            DWP_PROXY_URI       mongodb URI pointed at the proxy (plaintext, tls=false)
            DWP_SECONDARY_URI   mongodb+srv URI pointed at the secondary backend (tls=true)

          Flags (all optional):
            --docs N                 total documents to insert      (default 50000)
            --concurrency K          parallel insert workers        (default 16)
            --batch-size N           docs per InsertMany batch      (default 1000)
            --doc-size BYTES         filler payload size per doc    (default 256)
            --database NAME          test database                  (default dwptest)
            --collection NAME        test collection                (default probe)
            --converge-timeout SEC   max wait for secondary catch-up (default 300)
            --write-concern MODE     `default` (async) or `secondary` (Phase 4 sync-ack opt-in;
                                     proxy holds reply until mirror is durable)   (default default)

  drain   (not implemented)
""");
    }

    private sealed record ProbeOptions(
        int Docs,
        int Concurrency,
        int BatchSize,
        int DocSize,
        string Database,
        string Collection,
        int ConvergeTimeoutSec,
        string WriteConcernMode);

    private static ProbeOptions ParseProbe(string[] args)
    {
        int docs = 50_000;
        int conc = 16;
        int batch = 1000;
        int size = 256;
        string db = "dwptest";
        string col = "probe";
        int converge = 300;
        string wc = "default";

        for (int i = 0; i < args.Length; i++)
        {
            string a = args[i];
            string Next() => ++i < args.Length ? args[i] : throw new ArgumentException($"missing value for {a}");
            switch (a)
            {
                case "--docs": docs = int.Parse(Next()); break;
                case "--concurrency": conc = int.Parse(Next()); break;
                case "--batch-size": batch = int.Parse(Next()); break;
                case "--doc-size": size = int.Parse(Next()); break;
                case "--database": db = Next(); break;
                case "--collection": col = Next(); break;
                case "--converge-timeout": converge = int.Parse(Next()); break;
                case "--write-concern":
                    wc = Next().ToLowerInvariant();
                    if (wc is not "default" and not "secondary")
                        throw new ArgumentException("--write-concern must be `default` or `secondary`");
                    break;
                default: throw new ArgumentException($"unknown flag: {a}");
            }
        }
        return new ProbeOptions(docs, conc, batch, size, db, col, converge, wc);
    }

    private static async Task<int> ProbeAsync(string[] args)
    {
        ProbeOptions opt;
        try { opt = ParseProbe(args); }
        catch (Exception ex) { Console.Error.WriteLine($"dwp-replay probe: {ex.Message}"); PrintUsage(); return 2; }

        string? proxyUri = Environment.GetEnvironmentVariable("DWP_PROXY_URI");
        string? secondaryUri = Environment.GetEnvironmentVariable("DWP_SECONDARY_URI");
        if (string.IsNullOrWhiteSpace(proxyUri) || string.IsNullOrWhiteSpace(secondaryUri))
        {
            Console.Error.WriteLine("dwp-replay probe: DWP_PROXY_URI and DWP_SECONDARY_URI must be set.");
            return 2;
        }

        Log($"probe: docs={opt.Docs} concurrency={opt.Concurrency} batch={opt.BatchSize} docSize={opt.DocSize}B db={opt.Database} col={opt.Collection} writeConcern={opt.WriteConcernMode}");

        MongoClient proxyClient = NewClient(proxyUri!, appName: "dwp-probe-primary");
        MongoClient secondaryClient = NewClient(secondaryUri!, appName: "dwp-probe-secondary");

        IMongoDatabase proxyDb = proxyClient.GetDatabase(opt.Database);
        IMongoDatabase secondaryDb = secondaryClient.GetDatabase(opt.Database);
        IMongoCollection<BsonDocument> proxyCol = proxyDb.GetCollection<BsonDocument>(opt.Collection);
        IMongoCollection<BsonDocument> secondaryCol = secondaryDb.GetCollection<BsonDocument>(opt.Collection);

        // PLAN.md Phase 4: opt-in sync-ack via writeConcern.w:"secondary". The proxy
        // intercepts this, rewrites to w:1 before forwarding to the primary, then holds
        // the reply until the mirror is SB-acked or spill-committed.
        if (opt.WriteConcernMode == "secondary")
        {
            WriteConcern syncAck = new(new WriteConcern.WMode("secondary"));
            proxyCol = proxyCol.WithWriteConcern(syncAck);
            Log("  -> sync-ack opt-in active (writeConcern.w=\"secondary\")");
        }

        // Drop primary via direct backend connection (NOT via proxy) so the drop does
        // NOT enter the mirror pipeline. If the proxy mirrored the drop, the worker
        // would replay it mid-load and wipe early-arriving inserts. Drop the secondary
        // directly as well. The probe assumes DWP_PRIMARY_URI points at the backend
        // primary cluster directly; if unset, fall back to the proxy (legacy behavior
        // — known race, see Fixes.md drop-mirror caveat).
        Log("dropping test collection on both clusters (bypassing proxy)...");
        string? primaryDirectUri = Environment.GetEnvironmentVariable("DWP_PRIMARY_URI");
        IMongoDatabase primaryDropDb;
        if (!string.IsNullOrWhiteSpace(primaryDirectUri))
        {
            primaryDropDb = NewClient(primaryDirectUri, appName: "dwp-probe-primary-drop").GetDatabase(opt.Database);
        }
        else
        {
            Log("  WARN: DWP_PRIMARY_URI not set; dropping primary VIA proxy (mirror DDL race possible)");
            primaryDropDb = proxyDb;
        }
        try { await primaryDropDb.DropCollectionAsync(opt.Collection).ConfigureAwait(false); } catch (Exception ex) { Log($"  primary drop: {ex.Message}"); }
        try { await secondaryDb.DropCollectionAsync(opt.Collection).ConfigureAwait(false); } catch (Exception ex) { Log($"  secondary drop: {ex.Message}"); }

        // Small settle so cluster metadata stabilizes before load begins.
        await Task.Delay(2000).ConfigureAwait(false);

        string filler = new('x', opt.DocSize);

        // Materialize ObjectIds up front so we can sample for lag measurement post-load.
        ObjectId[] ids = new ObjectId[opt.Docs];
        for (int i = 0; i < opt.Docs; i++) ids[i] = ObjectId.GenerateNewId();

        Log("starting primary insert load...");
        Stopwatch loadSw = Stopwatch.StartNew();

        long inserted = 0;
        long writeFailures = 0;
        SemaphoreSlim slots = new(opt.Concurrency, opt.Concurrency);
        List<Task> workers = new();
        int cursor = 0;
        int idLock = 0;
        System.Collections.Concurrent.ConcurrentBag<long> batchRttMs = new();

        for (int w = 0; w < opt.Concurrency; w++)
        {
            workers.Add(Task.Run(async () =>
            {
                BsonDocument[] buffer = new BsonDocument[opt.BatchSize];
                while (true)
                {
                    await slots.WaitAsync().ConfigureAwait(false);
                    try
                    {
                        int start, count;
                        // Atomic slice of the id range.
                        while (Interlocked.Exchange(ref idLock, 1) == 1) await Task.Yield();
                        start = cursor;
                        count = Math.Min(opt.BatchSize, opt.Docs - cursor);
                        cursor += count;
                        Volatile.Write(ref idLock, 0);
                        if (count <= 0) return;

                        for (int j = 0; j < count; j++)
                        {
                            buffer[j] = new BsonDocument
                            {
                                { "_id", ids[start + j] },
                                { "seq", start + j },
                                { "ts", new BsonDateTime(DateTime.UtcNow) },
                                { "payload", filler },
                            };
                        }

                        var slice = count == opt.BatchSize ? buffer : buffer.Take(count).ToArray();
                        try
                        {
                            Stopwatch batchSw = Stopwatch.StartNew();
                            await proxyCol.InsertManyAsync(slice, new InsertManyOptions { IsOrdered = false }).ConfigureAwait(false);
                            batchSw.Stop();
                            batchRttMs.Add(batchSw.ElapsedMilliseconds);
                            Interlocked.Add(ref inserted, count);
                        }
                        catch (Exception ex)
                        {
                            Interlocked.Increment(ref writeFailures);
                            Log($"  write batch [{start}..{start + count - 1}] failed: {ex.GetType().Name}: {ex.Message}");
                        }
                    }
                    finally
                    {
                        slots.Release();
                    }
                }
            }));
        }

        Task progress = Task.Run(async () =>
        {
            while (!workers.All(t => t.IsCompleted))
            {
                long n = Interlocked.Read(ref inserted);
                double rate = loadSw.Elapsed.TotalSeconds > 0 ? n / loadSw.Elapsed.TotalSeconds : 0;
                Log($"  primary progress: {n}/{opt.Docs} ({rate:N0} docs/s)");
                await Task.Delay(2000).ConfigureAwait(false);
            }
        });

        await Task.WhenAll(workers).ConfigureAwait(false);
        loadSw.Stop();
        await progress.ConfigureAwait(false);

        double primaryThroughput = inserted / loadSw.Elapsed.TotalSeconds;
        Log($"primary load complete: inserted={inserted} failed={writeFailures} elapsed={loadSw.Elapsed.TotalSeconds:N1}s throughput={primaryThroughput:N0} docs/s");

        // Wait for the secondary to converge.
        Log("polling secondary for convergence...");
        Stopwatch convergeSw = Stopwatch.StartNew();
        long lastSecCount = -1;
        long secCount;
        TimeSpan convergeTimeout = TimeSpan.FromSeconds(opt.ConvergeTimeoutSec);
        TimeSpan convergedAt = TimeSpan.Zero;
        FilterDefinition<BsonDocument> all = Builders<BsonDocument>.Filter.Empty;
        while (true)
        {
            // Use CountDocuments (authoritative) instead of EstimatedDocumentCount (collection-stats, stale).
            secCount = await secondaryCol.CountDocumentsAsync(all).ConfigureAwait(false);
            if (secCount != lastSecCount)
            {
                // Rate = total docs on secondary divided by time since LOAD START, so the number
                // is comparable with the primary throughput.
                double sinceLoadStart = (loadSw.Elapsed + convergeSw.Elapsed).TotalSeconds;
                double secRate = sinceLoadStart > 0 ? secCount / sinceLoadStart : 0;
                Log($"  secondary count={secCount}/{inserted}  poll-elapsed={convergeSw.Elapsed.TotalSeconds:N1}s  end-to-end-rate={secRate:N0} docs/s");
                lastSecCount = secCount;
            }
            if (secCount >= inserted)
            {
                convergedAt = convergeSw.Elapsed;
                break;
            }
            if (convergeSw.Elapsed > convergeTimeout)
            {
                Log($"  CONVERGE TIMEOUT after {convergeSw.Elapsed.TotalSeconds:N0}s (secondary={secCount}/{inserted})");
                break;
            }
            await Task.Delay(1000).ConfigureAwait(false);
        }

        // Sample lag using a deterministic subset.
        int sampleSize = Math.Min(500, opt.Docs);
        Log($"measuring per-doc lag on {sampleSize} sampled ids...");
        Random rng = new(42);
        HashSet<int> sampleIdx = new();
        while (sampleIdx.Count < sampleSize) sampleIdx.Add(rng.Next(opt.Docs));

        List<long> lagMs = new(sampleSize);
        foreach (int idx in sampleIdx)
        {
            ObjectId id = ids[idx];
            Stopwatch sw = Stopwatch.StartNew();
            BsonDocument? proxyDoc = await proxyCol.Find(Builders<BsonDocument>.Filter.Eq("_id", id)).FirstOrDefaultAsync().ConfigureAwait(false);
            if (proxyDoc is null) { Log($"  WARN: doc {id} missing on PRIMARY"); continue; }
            DateTime primaryTs = proxyDoc["ts"].ToUniversalTime();

            BsonDocument? secDoc = null;
            while (secDoc is null && sw.Elapsed < TimeSpan.FromSeconds(30))
            {
                secDoc = await secondaryCol.Find(Builders<BsonDocument>.Filter.Eq("_id", id)).FirstOrDefaultAsync().ConfigureAwait(false);
                if (secDoc is null) await Task.Delay(50).ConfigureAwait(false);
            }
            if (secDoc is null) { Log($"  WARN: doc {id} never appeared on secondary"); continue; }

            // Per-doc lag is approximated by "wall-clock time between primary commit and secondary appearance".
            // Since we read AFTER both writes have happened, we infer lag from convergedAt instead — but for
            // docs that arrived later than primaryTs, we can still report difference from primaryTs to now.
            // The most useful number is convergedAt (above); we add coarse per-doc deltas for distribution.
            lagMs.Add((long)(DateTime.UtcNow - primaryTs).TotalMilliseconds);
        }

        lagMs.Sort();
        long P(int pct) => lagMs.Count == 0 ? 0 : lagMs[Math.Min(lagMs.Count - 1, lagMs.Count * pct / 100)];

        Log("====== RESULT ======");
        Log($"writeConcern mode   : {opt.WriteConcernMode}");
        Log($"docs requested      : {opt.Docs}");
        Log($"docs inserted (prim): {inserted}");
        Log($"write failures      : {writeFailures}");
        Log($"primary throughput  : {primaryThroughput:N0} docs/s");
        Log($"secondary final cnt : {secCount}");
        Log($"converged           : {(secCount >= inserted ? "YES" : "NO")}");
        double totalSec = (loadSw.Elapsed + convergedAt).TotalSeconds;
        Log($"end-to-end time     : {totalSec:N1}s (primary-load {loadSw.Elapsed.TotalSeconds:N1}s + post-load converge {convergedAt.TotalSeconds:N1}s)");
        if (secCount > 0 && totalSec > 0)
            Log($"end-to-end mirror tp: {(secCount / totalSec):N0} docs/s");

        // Per-batch RTT distribution — the headline metric when sync-ack is on, since
        // with sync-ack the client sees mirror-durability latency, not just primary RTT.
        List<long> batchRtts = batchRttMs.ToList();
        batchRtts.Sort();
        long BR(int pct) => batchRtts.Count == 0 ? 0 : batchRtts[Math.Min(batchRtts.Count - 1, batchRtts.Count * pct / 100)];
        Log($"per-batch InsertMany RTT (n={batchRtts.Count}, batch={opt.BatchSize})");
        Log($"  p50 = {BR(50)} ms");
        Log($"  p90 = {BR(90)} ms");
        Log($"  p95 = {BR(95)} ms");
        Log($"  p99 = {BR(99)} ms");
        Log($"  max = {(batchRtts.Count > 0 ? batchRtts[^1] : 0)} ms");
        Log($"sample lag (proxy-ts → now)  count={lagMs.Count}");
        Log($"  p50 = {P(50)} ms");
        Log($"  p90 = {P(90)} ms");
        Log($"  p95 = {P(95)} ms");
        Log($"  p99 = {P(99)} ms");
        Log($"  max = {(lagMs.Count > 0 ? lagMs[^1] : 0)} ms");
        Log("====================");

        return (writeFailures == 0 && secCount >= inserted) ? 0 : 1;
    }

    private static MongoClient NewClient(string uri, string appName)
    {
        MongoClientSettings settings = MongoClientSettings.FromConnectionString(uri);
        settings.ApplicationName = appName;
        settings.MaxConnectionPoolSize = 200;
        settings.WaitQueueTimeout = TimeSpan.FromSeconds(60);
        settings.ServerSelectionTimeout = TimeSpan.FromSeconds(30);
        settings.SocketTimeout = TimeSpan.FromSeconds(120);
        // For a plain `mongodb://host:port/` URI (i.e., the proxy) use DirectConnection so
        // the driver does not try to discover a replica set topology.
        if (!uri.StartsWith("mongodb+srv://", StringComparison.OrdinalIgnoreCase))
            settings.DirectConnection = true;
        return new MongoClient(settings);
    }

    private static void Log(string msg) => Console.WriteLine($"[{DateTime.UtcNow:HH:mm:ss.fff}] {msg}");
}
