using System.Buffers;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using AzDocDBProxy_DualWrt.Backend;
using AzDocDBProxy_DualWrt.UnitTests.Wire;
using FluentAssertions;
using MongoDB.Bson;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Backend;

/// <summary>
/// TLS round-trip against a self-signed-cert fake primary. Validates that
/// <see cref="PrimaryConnection.DialAsync(string, int, bool, string?, System.Net.Security.RemoteCertificateValidationCallback?, System.TimeSpan, System.Threading.CancellationToken)"/>
/// wraps the socket in SslStream, completes the handshake, and that subsequent
/// reads/writes go through the encrypted stream transparently.
/// </summary>
public class PrimaryConnectionTlsTests
{
    [Fact]
    public async Task Round_trips_a_frame_over_TLS()
    {
        using X509Certificate2 cert = CreateSelfSignedServerCert("localhost");

        byte[] expectedReply = OpMsgBuilder.Frame(
            new BsonDocument { { "n", 1 }, { "ok", 1.0 } },
            requestId: 200,
            responseTo: 1);

        using TlsFakePrimary primary = new(cert, expectedReply);
        primary.Start();

        byte[] request = OpMsgBuilder.Frame(
            new BsonDocument { { "insert", "c" }, { "$db", "test" } },
            requestId: 1);

        // Test-only validator: accept the self-signed cert. Production paths use
        // the default validator (system trust store). CA5359 is intentionally
        // suppressed at the call site below — the very point of this test is to
        // exercise the TLS handshake path without standing up a real CA.
        bool AcceptSelfSigned(object _, X509Certificate? __, X509Chain? ___, SslPolicyErrors ____) => true;

#pragma warning disable CA5359
        await using PrimaryConnection conn = await PrimaryConnection.DialAsync(
            host: "127.0.0.1",
            port: primary.Port,
            useTls: true,
            serverName: "localhost",
            certValidator: AcceptSelfSigned,
            connectTimeout: TimeSpan.FromSeconds(5),
            cancellationToken: CancellationToken.None);
#pragma warning restore CA5359

        await conn.SendAsync(request, CancellationToken.None);
        (byte[] buf, int len) = await conn.ReadFrameAsync(maxMessageBytes: 16 * 1024 * 1024, CancellationToken.None);

        try
        {
            buf.AsSpan(0, len).ToArray().Should().BeEquivalentTo(expectedReply);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }

        byte[] received = await primary.GetReceivedAsync();
        received.Should().BeEquivalentTo(request);
    }

    [Fact]
    public async Task Default_validator_rejects_self_signed_cert()
    {
        using X509Certificate2 cert = CreateSelfSignedServerCert("localhost");

        byte[] reply = OpMsgBuilder.Frame(new BsonDocument { { "ok", 1.0 } }, requestId: 1, responseTo: 1);
        using TlsFakePrimary primary = new(cert, reply);
        primary.Start();

        // No certValidator override — goes through the public overload which uses
        // the platform's default trust store. A self-signed cert MUST be rejected.
        Func<Task> act = async () => await PrimaryConnection.DialAsync(
            host: "127.0.0.1",
            port: primary.Port,
            useTls: true,
            serverName: "localhost",
            connectTimeout: TimeSpan.FromSeconds(5),
            cancellationToken: CancellationToken.None);

        Exception? ex = await Record.ExceptionAsync(act);
        ex.Should().NotBeNull();
        // SslStream surfaces handshake failures as AuthenticationException (most common)
        // or wraps the underlying transport break as an IOException.
        (ex is System.Security.Authentication.AuthenticationException || ex is IOException)
            .Should().BeTrue($"got {ex!.GetType().Name}: {ex.Message}");
    }

    private static X509Certificate2 CreateSelfSignedServerCert(string subject)
    {
        using RSA rsa = RSA.Create(2048);
        CertificateRequest req = new(
            $"CN={subject}",
            rsa,
            HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1);

        SubjectAlternativeNameBuilder sanBuilder = new();
        sanBuilder.AddDnsName(subject);
        sanBuilder.AddIpAddress(IPAddress.Loopback);
        req.CertificateExtensions.Add(sanBuilder.Build());

        req.CertificateExtensions.Add(
            new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, critical: true));
        req.CertificateExtensions.Add(
            new X509EnhancedKeyUsageExtension(new OidCollection { new Oid("1.3.6.1.5.5.7.3.1") /* serverAuth */ }, critical: false));

        DateTimeOffset notBefore = DateTimeOffset.UtcNow.AddMinutes(-5);
        DateTimeOffset notAfter = notBefore.AddHours(1);
        X509Certificate2 certWithoutKey = req.CreateSelfSigned(notBefore, notAfter);

        // SslStream on Windows requires the private key to be exportable from a PFX-loaded cert.
        byte[] pfx = certWithoutKey.Export(X509ContentType.Pfx);
        return X509CertificateLoader.LoadPkcs12(pfx, password: null, X509KeyStorageFlags.Exportable);
    }
}

/// <summary>
/// Single-connection TCP listener that performs a TLS server handshake with the
/// supplied cert, captures the first frame received, and responds with a canned reply.
/// </summary>
internal sealed class TlsFakePrimary : IDisposable
{
    private readonly X509Certificate2 _cert;
    private readonly byte[] _reply;
    private readonly TcpListener _listener;
    private readonly TaskCompletionSource<byte[]> _received = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TlsFakePrimary(X509Certificate2 cert, byte[] reply)
    {
        _cert = cert;
        _reply = reply;
        _listener = new TcpListener(IPAddress.Loopback, port: 0);
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public void Start()
    {
        _listener.Start();
        _ = Task.Run(AcceptLoopAsync);
    }

    public Task<byte[]> GetReceivedAsync() => _received.Task;

    private async Task AcceptLoopAsync()
    {
        try
        {
            using TcpClient client = await _listener.AcceptTcpClientAsync();
            using NetworkStream ns = client.GetStream();
            using SslStream tls = new(ns, leaveInnerStreamOpen: false);

            SslServerAuthenticationOptions opts = new()
            {
                ServerCertificate = _cert,
                ClientCertificateRequired = false,
                EnabledSslProtocols = System.Security.Authentication.SslProtocols.None,
            };
            await tls.AuthenticateAsServerAsync(opts, CancellationToken.None);

            // Read at least a Mongo message-length prefix (4 bytes int32 little-endian)
            // then the remaining bytes.
            byte[] header = new byte[16];
            int got = 0;
            while (got < 16)
            {
                int n = await tls.ReadAsync(header.AsMemory(got, 16 - got));
                if (n <= 0)
                {
                    _received.TrySetException(new IOException("client closed before sending header"));
                    return;
                }
                got += n;
            }

            int totalLen = BitConverter.ToInt32(header, 0);
            byte[] full = new byte[totalLen];
            Array.Copy(header, full, 16);
            int remaining = totalLen - 16;
            int offset = 16;
            while (remaining > 0)
            {
                int n = await tls.ReadAsync(full.AsMemory(offset, remaining));
                if (n <= 0) { break; }
                offset += n;
                remaining -= n;
            }
            _received.TrySetResult(full);

            await tls.WriteAsync(_reply);
            await tls.FlushAsync();
        }
#pragma warning disable CA1031 // Test fake propagates ALL failures through the TCS for the test body to see.
        catch (Exception ex)
#pragma warning restore CA1031
        {
            _received.TrySetException(ex);
        }
    }

    public void Dispose()
    {
#pragma warning disable CA1031 // Best-effort cleanup; nothing meaningful to do if Stop() throws on a disposed listener.
        try { _listener.Stop(); } catch { /* best-effort */ }
#pragma warning restore CA1031
    }
}
