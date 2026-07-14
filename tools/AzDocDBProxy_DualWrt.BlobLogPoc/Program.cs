using AzDocDBProxy_DualWrt.Mirror.Blob;
using Microsoft.Extensions.Logging;

namespace AzDocDBProxy_DualWrt.BlobLogPoc;

internal static class Program
{
    // Azurite default well-known dev account. Insecure on purpose — local emulator only.
    private const string AzuriteConnectionString =
        "DefaultEndpointsProtocol=http;" +
        "AccountName=devstoreaccount1;" +
        "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;" +
        "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;";

    private const string DefaultContainer = "dwp-blob-poc";

    public static async Task<int> Main(string[] args)
    {
        using ILoggerFactory lf = LoggerFactory.Create(b =>
        {
            b.AddSimpleConsole(opt =>
            {
                opt.SingleLine = true;
                opt.TimestampFormat = "HH:mm:ss.fff ";
            });
            b.SetMinimumLevel(LogLevel.Information);
        });
        ILogger log = lf.CreateLogger("dwp-blob-poc");

        string scenario = args.Length > 0 ? args[0].ToLowerInvariant() : "all";
        string connStr = Environment.GetEnvironmentVariable("BLOB_CONN") ?? AzuriteConnectionString;
        string containerName = Environment.GetEnvironmentVariable("BLOB_CONTAINER") ?? DefaultContainer;

        log.LogInformation("Container: {Container}  Endpoint: {Endpoint}",
            containerName, MaskEndpoint(connStr));

        BlobMirrorOptions options = new()
        {
            ConnectionString = connStr,
            ContainerName = containerName,
        };

        BlobLogClient logClient;
        try
        {
            logClient = BlobLogClient.Create(options, lf.CreateLogger<BlobLogClient>());
            await logClient.EnsureContainerAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            log.LogError(ex,
                "Could not connect to blob storage. If using the Azurite emulator, start it first " +
                "(e.g. `docker run -p 10000:10000 mcr.microsoft.com/azure-storage/azurite azurite-blob --blobHost 0.0.0.0`).");
            return 2;
        }

        Scenarios scenarios = new(logClient, lf);
        using CancellationTokenSource cts = new();
        Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
        CancellationToken ct = cts.Token;

        bool ok = scenario switch
        {
            "all" => await scenarios.RunAllAsync(ct),
            "ordering" or "ordering-within-lane" => await scenarios.OrderingWithinLaneAsync(ct),
            "multi-lane" or "multi-lane-fanout" => await scenarios.MultiLaneFanoutAsync(ct),
            "crash" or "crash-and-takeover" => await scenarios.CrashAndTakeoverAsync(ct),
            "optime" or "optime-convergence" => await scenarios.OptimeConvergenceAsync(ct),
            "high-volume" or "throughput" => await scenarios.HighVolumeAsync(ct),
            "lifecycle" => await scenarios.LifecycleAsync(ct),
            "clean" => await Clean(logClient, ct, log),
            _ => Usage(log),
        };

        return ok ? 0 : 1;
    }

    private static async Task<bool> Clean(BlobLogClient log, CancellationToken ct, ILogger logger)
    {
        await log.WipeAsync(ct);
        logger.LogInformation("Container wiped.");
        return true;
    }

    private static bool Usage(ILogger log)
    {
        log.LogInformation(
            "Usage: dwp-blob-poc [scenario]\n" +
            "  scenarios:\n" +
            "    all                    (default) run every scenario\n" +
            "    ordering               1. monotonic single-lane apply order\n" +
            "    multi-lane             2. K-lane fan-out, no drops\n" +
            "    crash                  3. crash + folder takeover via blob lease\n" +
            "    optime                 4. optime guard convergence on out-of-order drain\n" +
            "    high-volume            5. sustained throughput probe\n" +
            "    lifecycle              6. blobs deleted after successful apply\n" +
            "    clean                  wipe the container and exit\n" +
            "  env:\n" +
            "    BLOB_CONN              blob storage connection string (default: Azurite local)\n" +
            "    BLOB_CONTAINER         container name (default: dwp-blob-poc)\n");
        return false;
    }

    private static string MaskEndpoint(string connStr)
    {
        int idx = connStr.IndexOf("BlobEndpoint=", StringComparison.OrdinalIgnoreCase);
        if (idx < 0) return "(no BlobEndpoint)";
        int end = connStr.IndexOf(';', idx);
        return connStr[(idx + "BlobEndpoint=".Length)..(end < 0 ? connStr.Length : end)];
    }
}
