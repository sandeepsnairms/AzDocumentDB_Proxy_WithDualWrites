using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Mirror.Blob;
using AzDocDBProxy_DualWrt.Worker.Apply;
using Microsoft.Extensions.Logging;

namespace AzDocDBProxy_DualWrt.Worker.Blob;

/// <summary>
/// Adapts <see cref="IMirrorApplier"/> (per-envelope outcomes) to the
/// <see cref="BlobBatchApplier"/> delegate consumed by <see cref="BlobLaneReader"/>
/// (throws-or-succeeds).
///
/// Outcome handling:
/// <list type="bullet">
///   <item><see cref="MirrorApplyStatus.Completed"/> — continue (success).</item>
///   <item><see cref="MirrorApplyStatus.TargetMissing"/> /
///         <see cref="MirrorApplyStatus.MixedOptimeSource"/> /
///         <see cref="MirrorApplyStatus.PermanentFailure"/> — log and continue. The blob
///         transport has no per-envelope DLQ surface yet (TODO: BlobDeadLetterStore-like
///         sibling). Treated as terminal so the checkpoint advances.</item>
///   <item><see cref="MirrorApplyStatus.TransientFailure"/> — throw to abort the batch
///         and skip checkpoint advance, so the reader retries the same blob on the next
///         drain iteration.</item>
/// </list>
/// </summary>
internal sealed partial class BlobBatchApplierBridge
{
    private readonly IMirrorApplier _applier;
    private readonly ILogger<BlobBatchApplierBridge> _logger;

    public BlobBatchApplierBridge(IMirrorApplier applier, ILogger<BlobBatchApplierBridge> logger)
    {
        ArgumentNullException.ThrowIfNull(applier);
        ArgumentNullException.ThrowIfNull(logger);
        _applier = applier;
        _logger = logger;
    }

    public async Task ApplyAsync(IReadOnlyList<MirrorEnvelope> envelopes, CancellationToken ct)
    {
        if (envelopes.Count == 0)
        {
            return;
        }
        IReadOnlyList<MirrorApplyOutcome> outcomes =
            await _applier.ApplyAsync(envelopes, ct).ConfigureAwait(false);

        int transient = 0;
        int dlq = 0;
        for (int i = 0; i < outcomes.Count; i++)
        {
            MirrorApplyOutcome o = outcomes[i];
            switch (o.Status)
            {
                case MirrorApplyStatus.Completed:
                    break;
                case MirrorApplyStatus.TransientFailure:
                    transient++;
                    LogTransient(_logger, o.Reason ?? "(no reason)");
                    break;
                case MirrorApplyStatus.TargetMissing:
                case MirrorApplyStatus.MixedOptimeSource:
                case MirrorApplyStatus.PermanentFailure:
                    dlq++;
                    LogDlqClass(_logger, o.Status.ToString(), o.Reason ?? "(no reason)");
                    break;
                default:
                    LogUnknown(_logger, (int)o.Status);
                    break;
            }
        }

        if (transient > 0)
        {
            throw new InvalidOperationException(
                $"BlobBatchApplierBridge: {transient}/{outcomes.Count} envelopes returned TransientFailure; aborting batch so reader retries.");
        }
        if (dlq > 0)
        {
            LogBatchSummary(_logger, outcomes.Count, dlq);
        }
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Warning,
        Message = "Mirror envelope returned TransientFailure: {Reason}")]
    private static partial void LogTransient(ILogger logger, string reason);

    [LoggerMessage(EventId = 2, Level = LogLevel.Warning,
        Message = "Mirror envelope finalised as {Status}: {Reason} (TODO: DLQ to blob)")]
    private static partial void LogDlqClass(ILogger logger, string status, string reason);

    [LoggerMessage(EventId = 3, Level = LogLevel.Warning,
        Message = "Mirror envelope returned unknown apply status code {Code}")]
    private static partial void LogUnknown(ILogger logger, int code);

    [LoggerMessage(EventId = 4, Level = LogLevel.Information,
        Message = "Batch applied: total={Total} dlq-class={DlqClass}")]
    private static partial void LogBatchSummary(ILogger logger, int total, int dlqClass);
}
