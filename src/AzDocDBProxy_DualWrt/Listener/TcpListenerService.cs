using System.Net;
using System.Net.Sockets;
using AzDocDBProxy_DualWrt.Session;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.Listener;

/// <summary>
/// Accepts inbound MongoDB-protocol TCP connections and dispatches each one to a
/// <see cref="SessionLoop"/>. Phase 1 scope: accept, frame, classify, reply with
/// a synthetic error. Backend forwarding lands in Phase 2.
/// </summary>
public sealed partial class TcpListenerService : BackgroundService
{
    private readonly ListenerOptions _options;
    private readonly SessionLoop _sessionLoop;
    private readonly ILogger<TcpListenerService> _logger;

    public TcpListenerService(
        IOptions<ListenerOptions> options,
        SessionLoop sessionLoop,
        ILogger<TcpListenerService> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
        _sessionLoop = sessionLoop ?? throw new ArgumentNullException(nameof(sessionLoop));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        IPAddress address = IPAddress.Parse(_options.BindAddress);
        TcpListener listener = new(address, _options.Port);
        listener.Start(_options.AcceptBacklog);
        LogListening(_logger, _options.BindAddress, _options.Port, _options.AcceptBacklog);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                Socket socket;
                try
                {
                    socket = await listener.AcceptSocketAsync(stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (SocketException ex)
                {
                    LogAcceptFailed(_logger, ex);
                    continue;
                }

                socket.NoDelay = true;
                _ = Task.Run(() => _sessionLoop.RunAsync(socket, stoppingToken), CancellationToken.None);
            }
        }
        finally
        {
            listener.Stop();
            LogListenerStopped(_logger);
        }
    }

    [LoggerMessage(EventId = 1000, Level = LogLevel.Information,
        Message = "AzDocDBProxy_DualWrt listening on {Address}:{Port} (backlog={Backlog})")]
    private static partial void LogListening(ILogger logger, string address, int port, int backlog);

    [LoggerMessage(EventId = 1001, Level = LogLevel.Warning, Message = "Accept failed")]
    private static partial void LogAcceptFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Information, Message = "AzDocDBProxy_DualWrt listener stopped")]
    private static partial void LogListenerStopped(ILogger logger);
}
