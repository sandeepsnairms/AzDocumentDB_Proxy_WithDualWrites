using System.Buffers;
using System.IO.Pipelines;
using System.Net.Sockets;
using AzDocDBProxy_DualWrt.Backend;
using AzDocDBProxy_DualWrt.Core.Backend;
using AzDocDBProxy_DualWrt.Core.Config;
using AzDocDBProxy_DualWrt.Core.Mirror;
using AzDocDBProxy_DualWrt.Core.Wire;
using AzDocDBProxy_DualWrt.Mirror;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.Session;

/// <summary>
/// Per-connection read/classify/forward/relay loop. Behavior:
///   1. On accept, dial the single upstream backend (primary) — one socket per client session.
///   2. Read each client frame; apply §3.6 framer + classifier gates.
///   3. Forward the frame verbatim to the upstream backend (pass-through).
///   4. Read the backend's reply, parse its envelope (<see cref="ReplyInspector"/>) only
///      for mirrorable commands; everything else is a pure pass-through.
///   5. Relay the backend reply bytes to the client IMMEDIATELY (never blocked on the
///      mirror pipeline — clients see only the primary RTT).
///   6. For mirrorable writes (insert/update/delete) and mirrorable DDL with ok==1, chain
///      a background <see cref="MirrorEnvelope"/> enqueue onto a per-connection task tail
///      so per-session FIFO is preserved without holding up the next client frame.
///
/// The proxy is a single-upstream pass-through; the dual-write semantics live
/// exclusively in the mirror pipeline (writes → Service Bus → worker → secondary).
/// Mirror back-pressure NEVER surfaces to the client; saturated enqueues drain through
/// the spill journal or log+drop based on <c>MirrorOptions.OverflowPolicy</c>.
/// </summary>
public sealed partial class SessionLoop
{
    private readonly WireOptions _wire;
    private readonly RouterOptions _router;
    private readonly DdlOptions _ddl;
    private readonly IOptionsMonitor<BackendsOptions> _backendsMonitor;
    private readonly MirrorOptions _mirror;
    private readonly IMirrorSink _mirrorSink;
    private readonly IBackendEndpointResolver _resolver;
    private readonly IOptimeFabricator _optimeFabricator;
    private readonly IHostApplicationLifetime _appLifetime;
    private readonly ILogger<SessionLoop> _logger;

    public SessionLoop(
        IOptions<WireOptions> wireOptions,
        IOptions<RouterOptions> routerOptions,
        IOptions<DdlOptions> ddlOptions,
        IOptionsMonitor<BackendsOptions> backendsOptions,
        IOptions<MirrorOptions> mirrorOptions,
        IMirrorSink mirrorSink,
        IBackendEndpointResolver resolver,
        IOptimeFabricator optimeFabricator,
        IHostApplicationLifetime appLifetime,
        ILogger<SessionLoop> logger)
    {
        ArgumentNullException.ThrowIfNull(wireOptions);
        ArgumentNullException.ThrowIfNull(routerOptions);
        ArgumentNullException.ThrowIfNull(ddlOptions);
        ArgumentNullException.ThrowIfNull(backendsOptions);
        ArgumentNullException.ThrowIfNull(mirrorOptions);
        _wire = wireOptions.Value;
        _router = routerOptions.Value;
        _ddl = ddlOptions.Value;
        _backendsMonitor = backendsOptions;
        _mirror = mirrorOptions.Value;
        _mirrorSink = mirrorSink ?? throw new ArgumentNullException(nameof(mirrorSink));
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
        _optimeFabricator = optimeFabricator ?? throw new ArgumentNullException(nameof(optimeFabricator));
        _appLifetime = appLifetime ?? throw new ArgumentNullException(nameof(appLifetime));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async Task RunAsync(Socket socket, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(socket);
        System.Net.EndPoint? remote = socket.RemoteEndPoint;
        await using NetworkStream clientStream = new(socket, ownsSocket: true);
        PipeReader clientReader = PipeReader.Create(clientStream, new StreamPipeReaderOptions(leaveOpen: true));

        PrimaryConnection? primary = null;
        bool dialed = false;

        // Read the dial target ONCE per session from the live config. The runtime ConfigMap
        // can hot-edit Backends:PrimaryWrite:ForwardEndpoint (the migration Step 3 flip), so
        // NEW sessions land on the new primary while sessions already forwarding keep their
        // existing upstream socket — a SCRAM-authenticated wire session can't be re-pointed
        // mid-stream, so the fleet drains onto the new primary as clients reconnect.
        BackendEndpoint active = _backendsMonitor.CurrentValue.PrimaryWrite;
        try
        {
            ResolvedBackendEndpoint resolved = await _resolver
                .ResolveAsync(active, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                primary = await PrimaryConnection.DialAsync(
                    resolved.DialHost,
                    resolved.DialPort,
                    active.UseTls,
                    resolved.SniHost,
                    TimeSpan.FromMilliseconds(active.ConnectTimeoutMs),
                    cancellationToken).ConfigureAwait(false);
                dialed = true;
            }
            catch (SocketException)
            {
                // Resolved SRV target may be stale (Azure DocumentDB failover/scale). Drop the
                // cached resolution so the next client session re-resolves DNS.
                _resolver.Invalidate(active);
                throw;
            }

            await ProcessFramesAsync(clientReader, clientStream, primary, remote, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Shutdown.
        }
        catch (SocketException ex) when (!dialed)
        {
            LogPrimaryDialFailed(_logger, remote, ex);
            await TryWriteSyntheticErrorAsync(
                clientStream,
                code: 6,
                "HostUnreachable",
                $"AzDocDBProxy_DualWrt: cannot reach upstream backend '{active.ForwardEndpoint}'",
                cancellationToken).ConfigureAwait(false);
        }
        catch (SocketException ex)
        {
            // Post-dial: peer (client or backend) reset the connection mid-session — common
            // when a client process exits (WSAECONNRESET / 10054). Not a proxy fault.
            LogSessionIo(_logger, remote, ex);
        }
        catch (IOException ex)
        {
            LogSessionIo(_logger, remote, ex);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogSessionUnexpected(_logger, remote, ex);
        }
        finally
        {
            await clientReader.CompleteAsync().ConfigureAwait(false);
            if (primary is not null)
            {
                await primary.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task ProcessFramesAsync(
        PipeReader reader,
        Stream output,
        PrimaryConnection primary,
        System.Net.EndPoint? remote,
        CancellationToken cancellationToken)
    {
        // Per-connection chain of background mirror enqueues. Preserves wire order
        // within this session without blocking the client read/forward loop.
        MirrorTail tail = new();
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                ReadResult result = await reader.ReadAtLeastAsync(MessageHeader.Size, cancellationToken).ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;

                if (buffer.Length < MessageHeader.Size)
                {
                    if (result.IsCompleted)
                    {
                        return;
                    }

                    reader.AdvanceTo(buffer.Start, buffer.End);
                    continue;
                }

                MessageHeader header;
                try
                {
                    header = ParseHeader(buffer);
                    FrameValidator.ValidateHeader(header, _wire.MaxMessageBytes, _wire.AllowCompression);
                }
                catch (FrameParseException ex)
                {
                    await WriteErrorAsync(output, requestId: 0, responseTo: 0, ex, cancellationToken).ConfigureAwait(false);
                    LogFrameRejected(_logger, remote, ex.Reason, ex.Message);
                    return;
                }

                if (buffer.Length < header.MessageLength)
                {
                    if (result.IsCompleted)
                    {
                        return;
                    }

                    reader.AdvanceTo(buffer.Start, buffer.End);
                    continue;
                }

                ReadOnlySequence<byte> frameSeq = buffer.Slice(0, header.MessageLength);
                byte[] scratch = ArrayPool<byte>.Shared.Rent(header.MessageLength);
                try
                {
                    frameSeq.CopyTo(scratch);
                    await HandleFrameAsync(
                        output,
                        primary,
                        header,
                        scratch.AsMemory(0, header.MessageLength),
                        remote,
                        tail,
                        cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(scratch);
                }

                reader.AdvanceTo(frameSeq.End);

                if (result.IsCompleted && buffer.Length == header.MessageLength)
                {
                    return;
                }
            }
        }
        finally
        {
            // Give pending mirror enqueues a brief window to land before the connection
            // tears down. Anything still in flight continues on the thread pool tied to
            // the host's ApplicationStopping token.
            await DrainMirrorTailAsync(tail).ConfigureAwait(false);
        }
    }

    private static async Task DrainMirrorTailAsync(MirrorTail tail)
    {
        try
        {
            await tail.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // Pending work continues in the background tied to the host stopping token.
        }
#pragma warning disable CA1031 // Drain is best-effort on connection teardown; any
        catch                  // mirror failure is already logged by the chained task.
        {
            // no-op
        }
#pragma warning restore CA1031
    }

    private async Task HandleFrameAsync(
        Stream output,
        PrimaryConnection primary,
        MessageHeader header,
        ReadOnlyMemory<byte> frame,
        System.Net.EndPoint? remote,
        MirrorTail tail,
        CancellationToken cancellationToken)
    {
        if (header.OpCode == OpCode.Query)
        {
            await HandleOpQueryHandshakeAsync(output, primary, header, frame, remote, cancellationToken).ConfigureAwait(false);
            return;
        }

        CommandClassification classification;
        string dbName;
        RouteDecision route;
        int bodyOffsetInPayload = 0;
        int bodyLengthInPayload = 0;
        bool clientRequestedSyncAck = false;
        try
        {
            ReadOnlySpan<byte> payload = frame.Span[MessageHeader.Size..];
            OpMsgLayout layout = OpMsgParser.Parse(payload);
            ReadOnlySpan<byte> bodyDoc = payload.Slice(layout.BodyDocumentOffset, layout.BodyDocumentLength);
            string commandName = BsonPeek.FirstKey(bodyDoc);

            classification = CommandClassifier.Classify(commandName, _router);
            CommandClassifier.GateClassifierLevel(classification, (OpMsgFlags)layout.Flags);

            dbName = ExtractDbName(bodyDoc);
            bodyOffsetInPayload = layout.BodyDocumentOffset;
            bodyLengthInPayload = layout.BodyDocumentLength;

            // PLAN.md Phase 4: opt-in synchronous mirror durability. Only inspect for
            // mirrorable writes — other command kinds don't take w:"secondary" meaningfully.
            if (_wire.SecondaryWriteConcernEnabled && IsMirrorableWrite(classification))
            {
                string? wValue = BsonPeek.FindNestedStringField(bodyDoc, "writeConcern", "w");
                clientRequestedSyncAck = string.Equals(wValue, "secondary", StringComparison.Ordinal);
            }

            // Pass-through hello: forward the client's hello to the backend and edit the
            // reply for wire-version clamp + streaming-SDAM strip + compression strip.
            // Everything else (msg, saslSupportedMechs, operationTime, $clusterTime,
            // internal.*, ...) passes through so drivers see backend fidelity.
            if (classification.Kind == CommandKind.Hello)
            {
                await ForwardHelloAndEditOpMsgAsync(
                    output, primary, frame, header.RequestId, remote, cancellationToken).ConfigureAwait(false);
                return;
            }

            // Routing decision: forward-or-reject only (Fixes.md §1.2 + §1.5 + §3.6).
            route = RouteDecider.Decide(classification, bodyDoc, _router, _ddl);
        }
        catch (FrameParseException ex)
        {
            await WriteErrorAsync(output, requestId: 0, header.RequestId, ex, cancellationToken).ConfigureAwait(false);
            LogCommandRejected(_logger, remote, ex.Reason, ex.Message);
            return;
        }

        if (route.IsReject)
        {
            await WriteRouteRejectAsync(output, header.RequestId, route, cancellationToken).ConfigureAwait(false);
            LogRouteRejected(_logger, remote, classification.Name, route.RejectReason, route.RejectMessage ?? string.Empty);
            return;
        }

        if (classification.Kind == CommandKind.Ddl && _ddl.Policy == DdlPolicy.PrimaryOnlyWarn)
        {
            // Allowlisted DDL under PrimaryOnlyWarn: forward to upstream but log a Warning
            // per call so the operator audit trail reflects the divergence opt-in.
            LogDdlPrimaryOnly(_logger, classification.Name, remote);
        }

        // PLAN.md Phase 4: when the client asked for w:"secondary", rewrite the body to
        // w:1 before forwarding — neither DocumentDB nor Mongo primaries understand the
        // "secondary" sentinel (it would surface as FailedToParse). The rewritten frame
        // is the canonical wire form the primary saw, so we feed it to the payload
        // extractor below as well.
        ReadOnlyMemory<byte> forwardFrame = frame;
        if (clientRequestedSyncAck)
        {
            try
            {
                byte[] rewritten = OpMsgBodyRewriter.Rewrite(frame.Span, static body =>
                {
                    if (body.TryGetValue("writeConcern", out BsonValue wcVal) && wcVal.IsBsonDocument)
                    {
                        wcVal.AsBsonDocument.Set("w", new BsonInt32(1));
                    }
                });
                forwardFrame = rewritten;
                // Re-parse the rewritten body offsets so downstream extractors hit the
                // correct slice in the new frame.
                OpMsgLayout newLayout = OpMsgParser.Parse(forwardFrame.Span[MessageHeader.Size..]);
                bodyOffsetInPayload = newLayout.BodyDocumentOffset;
                bodyLengthInPayload = newLayout.BodyDocumentLength;
            }
            catch (FrameParseException ex)
            {
                // Rewriting failed — degrade by forwarding the original frame; primary will
                // reject w:"secondary" itself and the client will see that error.
                LogSyncAckRewriteFailed(_logger, remote, classification.Name, ex.Message);
                clientRequestedSyncAck = false;
            }
        }

        // Forward to upstream (rewritten if sync-ack opt-in, original otherwise).
        await primary.SendAsync(forwardFrame, cancellationToken).ConfigureAwait(false);

        // Read the reply.
        (byte[] replyBuf, int replyLen) = await primary.ReadFrameAsync(_wire.MaxMessageBytes, cancellationToken).ConfigureAwait(false);
        try
        {
            // Cheap eligibility flags computed before any BSON parse work; used to
            // decide whether to snapshot bytes for deferred inspection.
            bool isMirrorableWriteCmd = IsMirrorableWrite(classification);
            bool isMirrorableDdlCmd =
                classification.Kind == CommandKind.Ddl
                && _ddl.Policy == DdlPolicy.Mirror
                && DdlCommands.IsMirrorable(classification.Name);
            // PLAN.md Phase 3: commit/abort flow as mirror control envelopes so the worker
            // collator can merge or drop the in-flight per-(lsid,txnNumber) buffer.
            bool isMirrorableTxnCtrl =
                classification.Kind == CommandKind.Transaction
                && (string.Equals(classification.Name, "commitTransaction", StringComparison.Ordinal)
                    || string.Equals(classification.Name, "abortTransaction", StringComparison.Ordinal));
            bool anyMirror = isMirrorableWriteCmd || isMirrorableDdlCmd || isMirrorableTxnCtrl;

            // PLAN.md Phase 4: opt-in sync ack — must inspect + build inline so we can
            // hold the client reply until mirror durability is confirmed. This path is
            // explicitly opted into by the client via w:"secondary" and is the only one
            // that still pays the BSON-parse cost on the synchronous reply path.
            if (clientRequestedSyncAck && isMirrorableWriteCmd)
            {
                ReplyVerdict syncVerdict = ReplyInspector.Inspect(replyBuf.AsSpan(0, replyLen));
                if (syncVerdict.Ok)
                {
                    BsonTimestamp syncOptime = syncVerdict.OperationTime ?? _optimeFabricator.NextOptime();
                    string syncOptimeSource = syncVerdict.OperationTime is not null
                        ? OptimeSources.Backend
                        : OptimeSources.Proxy;
                    long syncEnqueuedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

                    TransactionContext syncTxn = TransactionContextExtractor.Extract(
                        forwardFrame.Span[MessageHeader.Size..]);
                    WriteMirrorWork? syncWork = TryBuildWriteWork(
                        classification.Name, forwardFrame.Span, dbName, syncOptime, syncOptimeSource,
                        syncEnqueuedAt, remote, syncVerdict.FailedIndices, syncTxn);
                    if (syncWork is not null)
                    {
                        await HandleSyncAckMirrorAsync(
                            output,
                            header,
                            replyBuf.AsMemory(0, replyLen),
                            syncWork,
                            tail,
                            classification,
                            remote,
                            cancellationToken).ConfigureAwait(false);
                        return;
                    }
                }
                else
                {
                    LogMirrorAborted(_logger, remote, classification.Name, syncVerdict.ErrMsg ?? "ok!=1");
                }

                // Sync-ack requested but primary failed or extraction yielded no docs.
                // Forward the reply and skip the deferred path — we already inspected.
                await output.WriteAsync(replyBuf.AsMemory(0, replyLen), cancellationToken).ConfigureAwait(false);
                LogForwarded(_logger, classification.Name, classification.Kind, remote);
                return;
            }

            // Forward reply to client IMMEDIATELY. Clients see only the primary RTT;
            // ReplyInspector / WritePayloadExtractor run on the per-connection mirror
            // tail (below) so BSON deserialization never blocks the next client frame.
            await output.WriteAsync(replyBuf.AsMemory(0, replyLen), cancellationToken).ConfigureAwait(false);
            LogForwarded(_logger, classification.Name, classification.Kind, remote);

            if (!anyMirror)
            {
                return;
            }

            // Snapshot the byte ranges the deferred mirror work needs before the pooled
            // buffers (replyBuf in this method's finally, scratch in ProcessFramesAsync)
            // are returned. Reply is typically small (write ack < 1 KB); forward frame
            // is sized by request body. Copy cost is far below the BsonDocument parse
            // we're moving off the synchronous reply path.
            byte[] replySnapshot = new byte[replyLen];
            Buffer.BlockCopy(replyBuf, 0, replySnapshot, 0, replyLen);
            byte[] forwardSnapshot = forwardFrame.ToArray();

            Task prev = tail.Task;
            tail.Task = ProcessMirrorDeferredAsync(
                prev,
                replySnapshot,
                forwardSnapshot,
                classification.Name,
                dbName,
                bodyOffsetInPayload,
                bodyLengthInPayload,
                remote,
                isMirrorableWriteCmd,
                isMirrorableDdlCmd,
                isMirrorableTxnCtrl);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(replyBuf);
        }
    }

    /// <summary>
    /// Per-connection mirror tail link. Runs <see cref="ReplyInspector"/> (BSON parse
    /// of the primary's reply) and the write/DDL payload extractor off the synchronous
    /// request/reply path, then awaits the previous link and enqueues the resulting
    /// envelope(s). Buffer arguments are heap-owned snapshots, safe to hold across
    /// pool buffer returns in the caller.
    /// </summary>
    private async Task ProcessMirrorDeferredAsync(
        Task prev,
        byte[] replyBytes,
        byte[] forwardBytes,
        string commandName,
        string dbName,
        int bodyOffsetInPayload,
        int bodyLengthInPayload,
        System.Net.EndPoint? remote,
        bool isMirrorableWriteCmd,
        bool isMirrorableDdlCmd,
        bool isMirrorableTxnCtrl)
    {
        MirrorWorkItem? work = null;
        try
        {
            // Inspect + extract can race ahead of `prev`'s enqueue; only the final
            // mirror enqueue serializes through the per-connection FIFO chain (below).
            ReplyVerdict verdict = ReplyInspector.Inspect(replyBytes);
            if (!verdict.Ok)
            {
                LogMirrorAborted(_logger, remote, commandName, verdict.ErrMsg ?? "ok!=1");
            }
            else
            {
                BsonTimestamp optime = verdict.OperationTime ?? _optimeFabricator.NextOptime();
                string optimeSource = verdict.OperationTime is not null
                    ? OptimeSources.Backend
                    : OptimeSources.Proxy;
                long enqueuedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

                if (isMirrorableWriteCmd)
                {
                    TransactionContext txn = TransactionContextExtractor.Extract(
                        forwardBytes.AsSpan(MessageHeader.Size));
                    work = TryBuildWriteWork(
                        commandName, forwardBytes, dbName, optime, optimeSource,
                        enqueuedAt, remote, verdict.FailedIndices, txn);
                }
                else if (isMirrorableTxnCtrl)
                {
                    TransactionContext txn = TransactionContextExtractor.Extract(
                        forwardBytes.AsSpan(MessageHeader.Size));
                    if (txn.Lsid.HasValue && txn.TxnNumber.HasValue)
                    {
                        work = new TxnControlMirrorWork(
                            Command: commandName,
                            Db: dbName,
                            Optime: optime,
                            OptimeSource: optimeSource,
                            EnqueuedAtMs: enqueuedAt,
                            Remote: remote,
                            Lsid: txn.Lsid.Value,
                            TxnNumber: txn.TxnNumber.Value);
                    }
                    else
                    {
                        LogMirrorAborted(_logger, remote, commandName,
                            "missing lsid/txnNumber on txn control command");
                    }
                }
                else if (isMirrorableDdlCmd)
                {
                    work = BuildDdlWork(
                        commandName, forwardBytes, bodyOffsetInPayload, bodyLengthInPayload,
                        dbName, optime, optimeSource, enqueuedAt, remote);
                }
            }
        }
#pragma warning disable CA1031 // Background inspect/extract failures must NEVER bubble:
        catch (Exception ex)    // the client already received its reply; any failure here
        {                       // is best-effort and surfaced only through logging.
            LogMirrorBackgroundFailure(_logger, remote, commandName, ex);
        }
#pragma warning restore CA1031

        if (work is null)
        {
            // Nothing to enqueue, but still chain past prev so DrainMirrorTailAsync
            // observes us in arrival order.
            try
            {
                await prev.ConfigureAwait(false);
            }
#pragma warning disable CA1031
            catch
            {
                // prev's failure is already logged by its own catch.
            }
#pragma warning restore CA1031
            return;
        }

        await EnqueueMirrorAsync(prev, work).ConfigureAwait(false);
    }

    /// <summary>
    /// Handles legacy OP_QUERY frames the proxy still tolerates. Two shapes are accepted:
    ///   1. Initial-handshake <c>hello</c>/<c>isMaster</c>/<c>ismaster</c> (MongoDB Handshake
    ///      spec). The proxy synthesizes an OP_REPLY locally — the backend is never touched.
    ///   2. SASL conversation commands (<c>saslStart</c>, <c>saslContinue</c>,
    ///      <c>authenticate</c>). The .NET driver's <c>CommandUsingQueryMessageWireProtocol</c>
    ///      sends these over OP_QUERY even after wire-version negotiation. The proxy forwards
    ///      the frame verbatim to the backend and relays the OP_REPLY response back to the
    ///      client. SASL is connection-scoped and is never mirrored.
    /// Anything else is rejected and the client is informed via an OP_REPLY error so it can
    /// give up cleanly.
    /// </summary>
    private async Task HandleOpQueryHandshakeAsync(
        Stream output,
        PrimaryConnection primary,
        MessageHeader header,
        ReadOnlyMemory<byte> frame,
        System.Net.EndPoint? remote,
        CancellationToken cancellationToken)
    {
        string commandName;
        string? saslSupportedMechs;
        bool isHelloFamily;
        bool isSaslFamily;
        try
        {
            ReadOnlySpan<byte> payload = frame.Span[MessageHeader.Size..];
            OpQueryLayout layout = OpQueryParser.Parse(payload);

            if (!layout.FullCollectionName.EndsWith(".$cmd", StringComparison.Ordinal))
            {
                throw new FrameParseException(
                    FrameRejectReason.LegacyOpCode,
                    MongoErrorCode.FailedToParse,
                    $"AzDocDBProxy_DualWrt: OP_QUERY only accepted for handshake on *.$cmd (got '{layout.FullCollectionName}')");
            }

            ReadOnlySpan<byte> body = payload.Slice(layout.QueryDocOffset, layout.QueryDocLength);
            commandName = BsonPeek.FirstKey(body);

            isHelloFamily =
                string.Equals(commandName, "hello", StringComparison.OrdinalIgnoreCase)
                || HandshakeCommands.IsLegacyHello(commandName);
            isSaslFamily =
                string.Equals(commandName, "saslStart", StringComparison.OrdinalIgnoreCase)
                || string.Equals(commandName, "saslContinue", StringComparison.OrdinalIgnoreCase)
                || string.Equals(commandName, "authenticate", StringComparison.OrdinalIgnoreCase);

            if (!isHelloFamily && !isSaslFamily)
            {
                throw new FrameParseException(
                    FrameRejectReason.LegacyOpCode,
                    MongoErrorCode.FailedToParse,
                    $"AzDocDBProxy_DualWrt: OP_QUERY only accepted for hello/isMaster initial handshake or SASL (got command='{commandName}')");
            }

            saslSupportedMechs = isHelloFamily ? BsonPeek.FindStringField(body, "saslSupportedMechs") : null;
        }
        catch (FrameParseException ex)
        {
            byte[] errReply = OpReplyFrameBuilder.BuildError(
                requestId: 0,
                responseTo: header.RequestId,
                code: ex.MongoCode,
                codeName: MongoErrorCode.NameFor(ex.MongoCode),
                errmsg: ex.Message);
            try
            {
                await output.WriteAsync(errReply, cancellationToken).ConfigureAwait(false);
            }
            catch (IOException)
            {
                // Client already gone — best-effort reply.
            }
            LogFrameRejected(_logger, remote, ex.Reason, ex.Message);
            return;
        }

        if (isSaslFamily)
        {
            // Forward verbatim; the SCRAM dialog is opaque to the proxy.
            await primary.SendAsync(frame, cancellationToken).ConfigureAwait(false);
            (byte[] replyBuf, int replyLen) = await primary.ReadFrameAsync(_wire.MaxMessageBytes, cancellationToken).ConfigureAwait(false);
            try
            {
                await output.WriteAsync(replyBuf.AsMemory(0, replyLen), cancellationToken).ConfigureAwait(false);
                LogForwarded(_logger, commandName, CommandKind.SaslStart, remote);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(replyBuf);
            }
            return;
        }

        // Pass-through: forward the OP_QUERY hello verbatim to the backend and edit the
        // OP_REPLY it returns. See HelloReplyEditor for the exact edit set.
        _ = saslSupportedMechs; // preserved from parse for potential future logging; unused in passthrough.
        await primary.SendAsync(frame, cancellationToken).ConfigureAwait(false);
        (byte[] helloReplyBuf, int helloReplyLen) = await primary.ReadFrameAsync(_wire.MaxMessageBytes, cancellationToken).ConfigureAwait(false);
        try
        {
            byte[] edited = HelloReplyEditor.EditOpReply(helloReplyBuf.AsSpan(0, helloReplyLen), header.RequestId);
            await output.WriteAsync(edited, cancellationToken).ConfigureAwait(false);
            LogForwardedHello(_logger, commandName, remote);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(helloReplyBuf);
        }
    }

    /// <summary>
    /// Pass-through OP_MSG hello: forward the client's frame to the backend, then edit
    /// the reply body via <see cref="HelloReplyEditor.EditOpMsg"/> before relaying to
    /// the client. Runs on the hot path (per-connection handshake) and every subsequent
    /// awaited hello driver refresh, so the extra RTT is intentional — the alternative
    /// (synthesizing locally) drops backend-provided fields like <c>msg</c>,
    /// <c>saslSupportedMechs</c>, <c>operationTime</c>, and vendor metadata that drivers
    /// and application-level code rely on.
    /// </summary>
    private async Task ForwardHelloAndEditOpMsgAsync(
        Stream output,
        PrimaryConnection primary,
        ReadOnlyMemory<byte> frame,
        int clientRequestId,
        System.Net.EndPoint? remote,
        CancellationToken cancellationToken)
    {
        await primary.SendAsync(frame, cancellationToken).ConfigureAwait(false);
        (byte[] replyBuf, int replyLen) = await primary.ReadFrameAsync(_wire.MaxMessageBytes, cancellationToken).ConfigureAwait(false);
        try
        {
            byte[] edited = HelloReplyEditor.EditOpMsg(replyBuf.AsSpan(0, replyLen), clientRequestId);
            await output.WriteAsync(edited, cancellationToken).ConfigureAwait(false);
            LogForwardedHello(_logger, "hello", remote);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(replyBuf);
        }
    }

    private static bool IsMirrorableWrite(CommandClassification classification)
        => classification.Kind == CommandKind.Write
           && classification.Name is "insert" or "update" or "delete";

    /// <summary>
    /// Per-connection tail that serializes background mirror enqueues so per-session
    /// FIFO order is preserved on the wire-to-Service-Bus boundary, while the read /
    /// forward / reply loop continues without blocking.
    /// </summary>
    private sealed class MirrorTail
    {
        public Task Task = Task.CompletedTask;
    }

    /// <summary>
    /// Pre-extracted mirror payload, captured synchronously while the frame buffer is
    /// still owned by the session, then enqueued asynchronously on the chained tail.
    /// </summary>
    private abstract record MirrorWorkItem(
        string Command,
        string Db,
        BsonTimestamp Optime,
        string OptimeSource,
        long EnqueuedAtMs,
        System.Net.EndPoint? Remote);

    private sealed record WriteMirrorWork(
        string Command,
        string Db,
        BsonTimestamp Optime,
        string OptimeSource,
        long EnqueuedAtMs,
        System.Net.EndPoint? Remote,
        IReadOnlyList<WriteOpDoc> Docs,
        IReadOnlySet<int>? FailedIndices,
        TransactionContext Txn)
        : MirrorWorkItem(Command, Db, Optime, OptimeSource, EnqueuedAtMs, Remote);

    /// <summary>
    /// PLAN.md Phase 3: synthetic mirror op produced for <c>commitTransaction</c> /
    /// <c>abortTransaction</c>. The worker collator reacts on <see cref="Lsid"/> +
    /// <see cref="TxnNumber"/> to merge (commit) or drop (abort) the buffered per-txn
    /// writes that arrived earlier on the same SB session.
    /// </summary>
    private sealed record TxnControlMirrorWork(
        string Command,
        string Db,
        BsonTimestamp Optime,
        string OptimeSource,
        long EnqueuedAtMs,
        System.Net.EndPoint? Remote,
        Guid Lsid,
        long TxnNumber)
        : MirrorWorkItem(Command, Db, Optime, OptimeSource, EnqueuedAtMs, Remote);

    private sealed record DdlMirrorWork(
        string Command,
        string Db,
        BsonTimestamp Optime,
        string OptimeSource,
        long EnqueuedAtMs,
        System.Net.EndPoint? Remote,
        string Coll,
        byte[] BodyBytes)
        : MirrorWorkItem(Command, Db, Optime, OptimeSource, EnqueuedAtMs, Remote);

    private WriteMirrorWork? TryBuildWriteWork(
        string commandName,
        ReadOnlySpan<byte> frame,
        string dbName,
        BsonTimestamp optime,
        string optimeSource,
        long enqueuedAt,
        System.Net.EndPoint? remote,
        IReadOnlySet<int>? failedIndices,
        TransactionContext txn)
    {
        IReadOnlyList<WriteOpDoc> docs;
        try
        {
            docs = WritePayloadExtractor.Extract(commandName, frame[MessageHeader.Size..]);
        }
        catch (FrameParseException ex)
        {
            // Backend already accepted the write; we just can't mirror it. Log + skip.
            LogMirrorAborted(_logger, remote, commandName, ex.Message);
            return null;
        }

        return new WriteMirrorWork(commandName, dbName, optime, optimeSource, enqueuedAt, remote, docs, failedIndices, txn);
    }

    private static DdlMirrorWork BuildDdlWork(
        string commandName,
        ReadOnlySpan<byte> frame,
        int bodyOffsetInPayload,
        int bodyLengthInPayload,
        string dbName,
        BsonTimestamp optime,
        string optimeSource,
        long enqueuedAt,
        System.Net.EndPoint? remote)
    {
        // Copy the body BSON out of the pooled frame buffer; the buffer is returned
        // before the background task awakens.
        ReadOnlySpan<byte> bodySpan =
            frame.Slice(MessageHeader.Size + bodyOffsetInPayload, bodyLengthInPayload);
        byte[] body = bodySpan.ToArray();
        // Best-effort collection name — DDL commands typically carry it as the value of
        // the command key (e.g. {"create": "myColl", "$db": "mydb"}); when absent
        // (e.g. dropDatabase) we fall back to "$cmd" so the envelope still has a valid
        // ns string for diagnostics.
        string coll = BsonPeek.FindStringField(bodySpan, commandName) ?? "$cmd";
        return new DdlMirrorWork(commandName, dbName, optime, optimeSource, enqueuedAt, remote, coll, body);
    }

    /// <summary>
    /// PLAN.md Phase 4 — opt-in synchronous mirror durability path. Builds per-doc envelopes
    /// with attached <see cref="MirrorDurabilityTracker"/>s, drains any prior async-mirror
    /// tail to preserve per-connection FIFO, enqueues each envelope, then awaits all
    /// trackers. If every envelope reaches Service Bus or the spill journal, the primary's
    /// reply is forwarded verbatim. Otherwise a synthesized
    /// <c>{ok:0, errmsg:"mirror durability unavailable", code:134}</c> is sent.
    /// </summary>
    private async Task HandleSyncAckMirrorAsync(
        Stream output,
        MessageHeader header,
        ReadOnlyMemory<byte> primaryReply,
        WriteMirrorWork writeWork,
        MirrorTail tail,
        CommandClassification classification,
        System.Net.EndPoint? remote,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
            command: writeWork.Command,
            db: writeWork.Db,
            docs: writeWork.Docs,
            failedIndices: writeWork.FailedIndices,
            optime: writeWork.Optime,
            optimeSource: writeWork.OptimeSource,
            enqueuedAtUnixMs: writeWork.EnqueuedAtMs,
            sessionBucketCount: _mirror.SessionBucketCount,
            txn: writeWork.Txn);

        if (envs.Count == 0)
        {
            // Every doc was filtered (writeErrors[] excluded them all). Nothing to mirror;
            // forward the primary reply as-is.
            await output.WriteAsync(primaryReply, cancellationToken).ConfigureAwait(false);
            LogForwarded(_logger, classification.Name, classification.Kind, remote);
            return;
        }

        MirrorEnvelope[] taggedEnvs = new MirrorEnvelope[envs.Count];
        Task<MirrorDurabilityStatus>[] trackerTasks = new Task<MirrorDurabilityStatus>[envs.Count];
        for (int i = 0; i < envs.Count; i++)
        {
            MirrorDurabilityTracker tracker = new();
            taggedEnvs[i] = envs[i] with { DurabilityTracker = tracker };
            trackerTasks[i] = tracker.Task;
        }

        // Per-connection FIFO with prior async-mirror writes: drain the tail before
        // enqueueing this sync-ack batch. Prior failures were already logged.
        Task prevTail = tail.Task;
        await DrainPrevTailAsync(prevTail).ConfigureAwait(false);

        for (int i = 0; i < taggedEnvs.Length; i++)
        {
            await _mirrorSink.EnqueueAsync(taggedEnvs[i], cancellationToken).ConfigureAwait(false);
        }

        // Sync ack already drained this write; reset the tail so the next message starts fresh.
        tail.Task = Task.CompletedTask;

        bool unavailable;
        try
        {
            MirrorDurabilityStatus[] results = await Task
                .WhenAll(trackerTasks)
                .WaitAsync(TimeSpan.FromMilliseconds(_wire.SecondaryWriteConcernTimeoutMs), cancellationToken)
                .ConfigureAwait(false);
            unavailable = false;
            for (int i = 0; i < results.Length; i++)
            {
                if (results[i] == MirrorDurabilityStatus.Unavailable)
                {
                    unavailable = true;
                    break;
                }
            }
        }
        catch (TimeoutException)
        {
            unavailable = true;
            LogSyncAckTimeout(_logger, remote, classification.Name, _wire.SecondaryWriteConcernTimeoutMs);
        }

        if (unavailable)
        {
            byte[] errReply = ReplyWriter.BuildError(
                requestId: 0,
                responseTo: header.RequestId,
                code: 134,
                codeName: "WriteConcernFailed",
                errmsg: "AzDocDBProxy_DualWrt: mirror durability unavailable");
            await output.WriteAsync(errReply, cancellationToken).ConfigureAwait(false);
            LogSyncAckUnavailable(_logger, remote, classification.Name, envs.Count);
        }
        else
        {
            await output.WriteAsync(primaryReply, cancellationToken).ConfigureAwait(false);
            LogForwarded(_logger, classification.Name, classification.Kind, remote);
        }
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design", "CA1031:Do not catch general exception types",
        Justification = "Prior async-mirror tail failures are already logged by EnqueueMirrorAsync; " +
            "the sync-ack path must continue regardless to preserve per-connection FIFO.")]
    private static async Task DrainPrevTailAsync(Task prevTail)
    {
        try
        {
            await prevTail.ConfigureAwait(false);
        }
        catch
        {
            // no-op
        }
    }

    private async Task EnqueueMirrorAsync(Task prev, MirrorWorkItem work)
    {
        try
        {
            await prev.ConfigureAwait(false);
        }
#pragma warning disable CA1031 // Previous enqueue failure was already logged by its
        catch                  // own catch below; this chain link must continue.
        {
            // no-op
        }
#pragma warning restore CA1031

        CancellationToken ct = _appLifetime.ApplicationStopping;
        try
        {
            switch (work)
            {
                case WriteMirrorWork w:
                    // PLAN.md Phase 2: per-doc envelopes are built by MirrorEnvelopeBuilder,
                    // which drops indices in FailedIndices (writeErrors[].index from primary reply).
                    // PLAN.md Phase 3: when w.Txn.InTransaction, envelopes route to the per-txn
                    // SB session id and carry lsid+txnNumber so the worker collator can buffer
                    // them until the matching commit/abort arrives.
                    IReadOnlyList<MirrorEnvelope> envs = MirrorEnvelopeBuilder.BuildWriteEnvelopes(
                        command: w.Command,
                        db: w.Db,
                        docs: w.Docs,
                        failedIndices: w.FailedIndices,
                        optime: w.Optime,
                        optimeSource: w.OptimeSource,
                        enqueuedAtUnixMs: w.EnqueuedAtMs,
                        sessionBucketCount: _mirror.SessionBucketCount,
                        txn: w.Txn);
                    if (w.Command == "insert")
                    {
                        // Diagnostic log is unchanged (still per-doc, still skips rejected ops).
                        for (int i = 0; i < w.Docs.Count; i++)
                        {
                            if (w.FailedIndices is not null && w.FailedIndices.Contains(i))
                            {
                                continue;
                            }
                            if (w.Docs[i].Id is null)
                            {
                                LogMirrorInsertMissingId(_logger, w.Remote, w.Db, w.Docs[i].Coll);
                            }
                        }
                    }
                    foreach (MirrorEnvelope env in envs)
                    {
                        await _mirrorSink.EnqueueAsync(env, ct).ConfigureAwait(false);
                    }
                    break;
                case TxnControlMirrorWork tc:
                    MirrorEnvelope tcEnv = MirrorEnvelopeBuilder.BuildTxnControlEnvelope(
                        command: tc.Command,
                        db: tc.Db,
                        lsid: tc.Lsid,
                        txnNumber: tc.TxnNumber,
                        optime: tc.Optime,
                        optimeSource: tc.OptimeSource,
                        enqueuedAtUnixMs: tc.EnqueuedAtMs);
                    await _mirrorSink.EnqueueAsync(tcEnv, ct).ConfigureAwait(false);
                    break;
                case DdlMirrorWork d:
                    MirrorEnvelope ddlEnv = new(
                        Db: d.Db,
                        Coll: d.Coll,
                        OpType: d.Command,
                        BsonPayload: d.BodyBytes,
                        EnqueuedAtUnixMs: d.EnqueuedAtMs,
                        // Single SB session per DB so DDL replays in arrival order at the
                        // worker, without false-sharing per-doc write sessions.
                        SessionId: "ddl-" + d.Db,
                        OperationTime: d.Optime,
                        OpId: null,
                        OptimeSource: d.OptimeSource);
                    await _mirrorSink.EnqueueAsync(ddlEnv, ct).ConfigureAwait(false);
                    break;
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Host is stopping; drop the work — caller already saw client ack.
        }
#pragma warning disable CA1031 // Background mirror enqueue must NEVER bubble: the
        catch (Exception ex)   // client has already received its reply; any failure here
        {                      // is best-effort and is surfaced through the log.
            LogMirrorBackgroundFailure(_logger, work.Remote, work.Command, ex);
        }
#pragma warning restore CA1031
    }

    /// <summary>
    /// Zero-allocation extraction of <c>$db</c> from the body document via the
    /// <see cref="BsonPeek"/> streaming walker. Falls back to <c>"admin"</c> for
    /// commands that omit it (handshake / admin commands).
    /// </summary>
    private static string ExtractDbName(ReadOnlySpan<byte> bodyDoc)
        => BsonPeek.FindStringField(bodyDoc, "$db") ?? "admin";

    private static MessageHeader ParseHeader(ReadOnlySequence<byte> buffer)
    {
        if (buffer.First.Length >= MessageHeader.Size)
        {
            return MessageHeader.Parse(buffer.First.Span[..MessageHeader.Size]);
        }

        Span<byte> scratch = stackalloc byte[MessageHeader.Size];
        buffer.Slice(0, MessageHeader.Size).CopyTo(scratch);
        return MessageHeader.Parse(scratch);
    }

    private static async Task WriteErrorAsync(
        Stream output,
        int requestId,
        int responseTo,
        FrameParseException ex,
        CancellationToken cancellationToken)
    {
        try
        {
            byte[] reply = ReplyWriter.BuildError(
                requestId,
                responseTo,
                ex.MongoCode,
                MongoErrorCode.NameFor(ex.MongoCode),
                ex.Message);
            await output.WriteAsync(reply, cancellationToken).ConfigureAwait(false);
        }
        catch (IOException)
        {
            // Client already gone — best-effort reply.
        }
    }

    private static async Task TryWriteSyntheticErrorAsync(
        Stream output,
        int code,
        string codeName,
        string errmsg,
        CancellationToken cancellationToken)
    {
        try
        {
            byte[] reply = ReplyWriter.BuildError(0, 0, code, codeName, errmsg);
            await output.WriteAsync(reply, cancellationToken).ConfigureAwait(false);
        }
        catch (IOException)
        {
            // Best-effort.
        }
    }

    /// <summary>
    /// Writes a synthetic reply for a router-level rejection (DDL gate or aggregate
    /// $out/$merge walker — Fixes.md §1.2 and §1.5).
    /// </summary>
    private static async Task WriteRouteRejectAsync(
        Stream output,
        int responseTo,
        RouteDecision decision,
        CancellationToken cancellationToken)
    {
        int code = decision.RejectReason.ToMongoCode();
        byte[] reply = ReplyWriter.BuildError(
            requestId: 0,
            responseTo,
            code,
            decision.RejectReason.ToCodeName(),
            decision.RejectMessage ?? string.Empty);
        await output.WriteAsync(reply, cancellationToken).ConfigureAwait(false);
    }

    [LoggerMessage(EventId = 2000, Level = LogLevel.Debug, Message = "Session terminated by IO from {Remote}")]
    private static partial void LogSessionIo(ILogger logger, System.Net.EndPoint? remote, Exception exception);

    [LoggerMessage(EventId = 2001, Level = LogLevel.Warning, Message = "Unexpected session error from {Remote}")]
    private static partial void LogSessionUnexpected(ILogger logger, System.Net.EndPoint? remote, Exception exception);

    [LoggerMessage(EventId = 2002, Level = LogLevel.Information, Message = "Rejected frame from {Remote}: {Reason} \u2014 {Message}")]
    private static partial void LogFrameRejected(ILogger logger, System.Net.EndPoint? remote, FrameRejectReason reason, string message);

    [LoggerMessage(EventId = 2003, Level = LogLevel.Information, Message = "Rejected command from {Remote}: {Reason} \u2014 {Message}")]
    private static partial void LogCommandRejected(ILogger logger, System.Net.EndPoint? remote, FrameRejectReason reason, string message);

    [LoggerMessage(EventId = 2004, Level = LogLevel.Debug, Message = "Forwarded {Command} ({Kind}) from {Remote}")]
    private static partial void LogForwarded(ILogger logger, string command, CommandKind kind, System.Net.EndPoint? remote);

    [LoggerMessage(EventId = 2005, Level = LogLevel.Warning,
        Message = "Mirror background enqueue failed for {Command} from {Remote}")]
    private static partial void LogMirrorBackgroundFailure(ILogger logger, System.Net.EndPoint? remote, string command, Exception exception);

    [LoggerMessage(EventId = 2006, Level = LogLevel.Debug, Message = "Mirror aborted for {Command} from {Remote}: {Reason}")]
    private static partial void LogMirrorAborted(ILogger logger, System.Net.EndPoint? remote, string command, string reason);

    [LoggerMessage(EventId = 2007, Level = LogLevel.Warning, Message = "Failed to dial upstream backend for session from {Remote}")]
    private static partial void LogPrimaryDialFailed(ILogger logger, System.Net.EndPoint? remote, Exception exception);

    [LoggerMessage(EventId = 2008, Level = LogLevel.Debug, Message = "Forwarded hello {Command} from {Remote} (backend reply edited)")]
    private static partial void LogForwardedHello(ILogger logger, string command, System.Net.EndPoint? remote);

    [LoggerMessage(EventId = 2009, Level = LogLevel.Information,
        Message = "Router rejected {Command} from {Remote}: {Reason} \u2014 {Message}")]
    private static partial void LogRouteRejected(ILogger logger, System.Net.EndPoint? remote, string command, RouteRejectReason reason, string message);

    [LoggerMessage(EventId = 2010, Level = LogLevel.Warning,
        Message = "DDL forwarded to upstream only (allowlisted): {Command} from {Remote}")]
    private static partial void LogDdlPrimaryOnly(ILogger logger, string command, System.Net.EndPoint? remote);

    [LoggerMessage(EventId = 2011, Level = LogLevel.Warning,
        Message = "Mirror insert from {Remote} on {Db}.{Coll} has no top-level _id — primary will assign one but secondary will diverge (docs/gaps.md KL-1)")]
    private static partial void LogMirrorInsertMissingId(ILogger logger, System.Net.EndPoint? remote, string db, string coll);

    [LoggerMessage(EventId = 2012, Level = LogLevel.Warning,
        Message = "Phase 4 sync-ack body rewrite failed for {Command} from {Remote}: {Reason} — falling back to forward original")]
    private static partial void LogSyncAckRewriteFailed(ILogger logger, System.Net.EndPoint? remote, string command, string reason);

    [LoggerMessage(EventId = 2013, Level = LogLevel.Warning,
        Message = "Phase 4 sync-ack mirror durability unavailable for {Command} from {Remote} ({Envelopes} envelopes) — surfaced WriteConcernFailed to client")]
    private static partial void LogSyncAckUnavailable(ILogger logger, System.Net.EndPoint? remote, string command, int envelopes);

    [LoggerMessage(EventId = 2014, Level = LogLevel.Warning,
        Message = "Phase 4 sync-ack mirror durability timeout for {Command} from {Remote} after {TimeoutMs} ms — surfaced WriteConcernFailed to client")]
    private static partial void LogSyncAckTimeout(ILogger logger, System.Net.EndPoint? remote, string command, int timeoutMs);
}
