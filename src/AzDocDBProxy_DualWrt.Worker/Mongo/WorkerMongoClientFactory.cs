using Azure.Identity;
using Azure.Security.KeyVault.Secrets;
using AzDocDBProxy_DualWrt.Worker.Config;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Driver;

namespace AzDocDBProxy_DualWrt.Worker.Mongo;

/// <summary>
/// Builds the worker's Azure DocumentDB <see cref="IMongoClient"/>.
///
/// Per <see href="../../../../docs/Fixes.md">Fixes.md §6</see> (line 942), DocumentDB
/// Azure DocumentDB does not yet support Managed Identity for the wire protocol. The
/// production pattern is:
///   1. Worker pod's Managed Identity has <c>Key Vault Secrets User</c> on a single
///      secret URI (<c>https://&lt;vault&gt;/secrets/&lt;name&gt;</c>).
///   2. Worker resolves the connection string from Key Vault at startup via
///      <see cref="DefaultAzureCredential"/>.
///   3. <see cref="MongoClient"/> is constructed from the resolved string.
///
/// Dev/E2E may bypass Key Vault and set <see cref="WorkerMongoOptions.Uri"/> directly,
/// which emits a loud warning.
/// </summary>
public sealed partial class WorkerMongoClientFactory
{
    private readonly WorkerMongoOptions _options;
    private readonly ILogger<WorkerMongoClientFactory> _logger;

    public WorkerMongoClientFactory(
        IOptions<WorkerMongoOptions> options,
        ILogger<WorkerMongoClientFactory> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async Task<IMongoClient> CreateAsync(CancellationToken cancellationToken)
    {
        string connectionString = await ResolveConnectionStringAsync(cancellationToken).ConfigureAwait(false);

        MongoClientSettings settings = MongoClientSettings.FromConnectionString(connectionString);
        // Phase 6 MVP: defaults are fine. Phase 8 will tune retryReads/retryWrites,
        // serverSelectionTimeout, and pool sizes against measured DocumentDB latency.
        return new MongoClient(settings);
    }

    private async Task<string> ResolveConnectionStringAsync(CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(_options.UriSecretRef))
        {
            (Uri vaultUri, string secretName) = ParseSecretRef(_options.UriSecretRef);
            LogResolvingFromKeyVault(_logger, vaultUri, secretName);

            SecretClient client = new(vaultUri, new DefaultAzureCredential());
            Azure.Response<KeyVaultSecret> secret = await client
                .GetSecretAsync(secretName, version: null, cancellationToken)
                .ConfigureAwait(false);

            if (string.IsNullOrWhiteSpace(secret.Value?.Value))
            {
                throw new InvalidOperationException(
                    $"Key Vault secret '{secretName}' at '{vaultUri}' is empty.");
            }
            return secret.Value.Value;
        }

        if (!string.IsNullOrWhiteSpace(_options.Uri))
        {
            LogDirectUriFallback(_logger);
            return _options.Uri;
        }

        throw new InvalidOperationException(
            "DocumentDB is not configured. Set Mongo:UriSecretRef (production) or Mongo:Uri (dev/E2E only).");
    }

    /// <summary>
    /// Accepts either a full Key Vault secret URI
    /// (<c>https://vault.vault.azure.net/secrets/name</c>) or the shorthand
    /// <c>kv://vault-name/secret-name</c>.
    /// </summary>
    internal static (Uri VaultUri, string SecretName) ParseSecretRef(string reference)
    {
        if (reference.StartsWith("kv://", StringComparison.OrdinalIgnoreCase))
        {
            string path = reference["kv://".Length..];
            int slash = path.IndexOf('/', StringComparison.Ordinal);
            if (slash <= 0 || slash == path.Length - 1)
            {
                throw new FormatException(
                    $"Invalid kv:// reference '{reference}'. Expected kv://<vault-name>/<secret-name>.");
            }
            string vault = path[..slash];
            string name = path[(slash + 1)..];
            return (new Uri($"https://{vault}.vault.azure.net/"), name);
        }

        Uri parsed = new(reference, UriKind.Absolute);
        // Path like "/secrets/<name>" (optionally /<version>).
        string[] segments = parsed.AbsolutePath.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (segments.Length < 2 || !string.Equals(segments[0], "secrets", StringComparison.OrdinalIgnoreCase))
        {
            throw new FormatException(
                $"Invalid Key Vault secret URI '{reference}'. Expected path /secrets/<name>.");
        }
        return (new Uri(parsed.GetLeftPart(UriPartial.Authority) + "/"), segments[1]);
    }

    [LoggerMessage(EventId = 6100, Level = LogLevel.Information,
        Message = "Resolving DocumentDB connection string from Key Vault {VaultUri} secret {SecretName}")]
    private static partial void LogResolvingFromKeyVault(ILogger logger, Uri vaultUri, string secretName);

    [LoggerMessage(EventId = 6101, Level = LogLevel.Warning,
        Message = "Worker DocumentDB client using INLINE connection URI — dev/E2E only. Production must use Mongo:UriSecretRef to resolve via Key Vault + Managed Identity.")]
    private static partial void LogDirectUriFallback(ILogger logger);
}
