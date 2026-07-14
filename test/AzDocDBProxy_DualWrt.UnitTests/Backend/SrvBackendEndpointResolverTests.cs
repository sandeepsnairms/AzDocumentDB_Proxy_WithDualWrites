using AzDocDBProxy_DualWrt.Backend;
using AzDocDBProxy_DualWrt.Core.Backend;
using AzDocDBProxy_DualWrt.Core.Config;
using DnsClient;
using DnsClient.Protocol;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Backend;

public class SrvBackendEndpointResolverTests
{
    [Fact]
    public async Task UseSrv_false_parses_host_port_and_keeps_TlsServerName()
    {
        ILookupClient dns = Substitute.For<ILookupClient>();
        SrvBackendEndpointResolver sut = new(dns, TimeProvider.System, NullLogger<SrvBackendEndpointResolver>.Instance);

        BackendEndpoint ep = new()
        {
            ForwardEndpoint = "primary.example.com:27018",
            UseSrv = false,
            TlsServerName = "cert.example.com",
        };

        ResolvedBackendEndpoint r = await sut.ResolveAsync(ep, CancellationToken.None);

        r.DialHost.Should().Be("primary.example.com");
        r.DialPort.Should().Be(27018);
        r.SniHost.Should().Be("cert.example.com");
        await dns.DidNotReceiveWithAnyArgs().QueryAsync(default!, default, default, default);
    }

    [Fact]
    public async Task UseSrv_false_returns_null_SniHost_when_TlsServerName_blank()
    {
        ILookupClient dns = Substitute.For<ILookupClient>();
        SrvBackendEndpointResolver sut = new(dns, TimeProvider.System, NullLogger<SrvBackendEndpointResolver>.Instance);

        BackendEndpoint ep = new()
        {
            ForwardEndpoint = "primary.example.com:27018",
            UseSrv = false,
            TlsServerName = "   ",
        };

        ResolvedBackendEndpoint r = await sut.ResolveAsync(ep, CancellationToken.None);

        r.SniHost.Should().BeNull("PrimaryConnection treats null SniHost as 'use DialHost'");
    }

    [Fact]
    public async Task UseSrv_true_queries_SRV_and_returns_target_with_FQDN_as_SNI()
    {
        ILookupClient dns = Substitute.For<ILookupClient>();
        StubDnsResponse(dns,
            srvName: "_mongodb._tcp.cluster.example.com",
            target: "fc-abc-000.example.com.",
            port: 10260,
            ttl: 30);

        SrvBackendEndpointResolver sut = new(dns, TimeProvider.System, NullLogger<SrvBackendEndpointResolver>.Instance);

        BackendEndpoint ep = new()
        {
            ForwardEndpoint = "cluster.example.com",
            UseSrv = true,
            TlsServerName = null,
        };

        ResolvedBackendEndpoint r = await sut.ResolveAsync(ep, CancellationToken.None);

        r.DialHost.Should().Be("fc-abc-000.example.com", "trailing dot must be stripped");
        r.DialPort.Should().Be(10260);
        r.SniHost.Should().Be("cluster.example.com",
            "when no override is set, SNI defaults to the user-facing FQDN so the wildcard cert validates");
    }

    [Fact]
    public async Task UseSrv_true_caches_within_TTL_and_re_resolves_after_invalidate()
    {
        ILookupClient dns = Substitute.For<ILookupClient>();
        StubDnsResponse(dns,
            srvName: "_mongodb._tcp.cluster.example.com",
            target: "fc-abc-000.example.com.",
            port: 10260,
            ttl: 30);

        FakeTimeProvider clock = new();
        SrvBackendEndpointResolver sut = new(dns, clock, NullLogger<SrvBackendEndpointResolver>.Instance);

        BackendEndpoint ep = new() { ForwardEndpoint = "cluster.example.com", UseSrv = true };

        // 1st call: hits DNS
        _ = await sut.ResolveAsync(ep, CancellationToken.None);
        // 2nd call within TTL: served from cache
        _ = await sut.ResolveAsync(ep, CancellationToken.None);
        await dns.Received(1).QueryAsync("_mongodb._tcp.cluster.example.com", QueryType.SRV, QueryClass.IN, Arg.Any<CancellationToken>());

        // Invalidate -> 3rd call re-queries
        sut.Invalidate(ep);
        _ = await sut.ResolveAsync(ep, CancellationToken.None);
        await dns.Received(2).QueryAsync("_mongodb._tcp.cluster.example.com", QueryType.SRV, QueryClass.IN, Arg.Any<CancellationToken>());

        // Advance past TTL -> 4th call re-queries
        clock.Advance(TimeSpan.FromSeconds(31));
        _ = await sut.ResolveAsync(ep, CancellationToken.None);
        await dns.Received(3).QueryAsync("_mongodb._tcp.cluster.example.com", QueryType.SRV, QueryClass.IN, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task UseSrv_true_rejects_ForwardEndpoint_with_port()
    {
        ILookupClient dns = Substitute.For<ILookupClient>();
        SrvBackendEndpointResolver sut = new(dns, TimeProvider.System, NullLogger<SrvBackendEndpointResolver>.Instance);

        BackendEndpoint ep = new() { ForwardEndpoint = "cluster.example.com:10260", UseSrv = true };

        Func<Task> act = async () => await sut.ResolveAsync(ep, CancellationToken.None);
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*must NOT include a port*");
    }

    [Fact]
    public async Task UseSrv_true_throws_when_no_SRV_records_returned()
    {
        ILookupClient dns = Substitute.For<ILookupClient>();
        IDnsQueryResponse empty = Substitute.For<IDnsQueryResponse>();
        empty.HasError.Returns(false);
        empty.Answers.Returns(new List<DnsResourceRecord>());
        dns.QueryAsync(Arg.Any<string>(), QueryType.SRV, QueryClass.IN, Arg.Any<CancellationToken>())
            .Returns(empty);

        SrvBackendEndpointResolver sut = new(dns, TimeProvider.System, NullLogger<SrvBackendEndpointResolver>.Instance);

        BackendEndpoint ep = new() { ForwardEndpoint = "cluster.example.com", UseSrv = true };

        Func<Task> act = async () => await sut.ResolveAsync(ep, CancellationToken.None);
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*returned no records*");
    }

    [Fact]
    public async Task UseSrv_true_picks_lowest_priority_then_highest_weight()
    {
        ILookupClient dns = Substitute.For<ILookupClient>();
        IDnsQueryResponse resp = Substitute.For<IDnsQueryResponse>();
        resp.HasError.Returns(false);
        // Two records: lower priority (1) wins over higher priority (10)
        resp.Answers.Returns(new List<DnsResourceRecord>
        {
            MakeSrv("_mongodb._tcp.x.example.com", priority: 10, weight: 100, port: 9001, target: "low-pri.example.com.", ttl: 60),
            MakeSrv("_mongodb._tcp.x.example.com", priority: 1, weight: 50, port: 9002, target: "high-pri.example.com.", ttl: 60),
            MakeSrv("_mongodb._tcp.x.example.com", priority: 1, weight: 100, port: 9003, target: "best.example.com.", ttl: 60),
        });
        dns.QueryAsync(Arg.Any<string>(), QueryType.SRV, QueryClass.IN, Arg.Any<CancellationToken>()).Returns(resp);

        SrvBackendEndpointResolver sut = new(dns, TimeProvider.System, NullLogger<SrvBackendEndpointResolver>.Instance);
        BackendEndpoint ep = new() { ForwardEndpoint = "x.example.com", UseSrv = true };

        ResolvedBackendEndpoint r = await sut.ResolveAsync(ep, CancellationToken.None);

        r.DialHost.Should().Be("best.example.com");
        r.DialPort.Should().Be(9003);
    }

    private static void StubDnsResponse(ILookupClient dns, string srvName, string target, int port, int ttl)
    {
        IDnsQueryResponse resp = Substitute.For<IDnsQueryResponse>();
        resp.HasError.Returns(false);
        resp.Answers.Returns(new List<DnsResourceRecord> { MakeSrv(srvName, priority: 0, weight: 0, port: port, target: target, ttl: ttl) });
        dns.QueryAsync(srvName, QueryType.SRV, QueryClass.IN, Arg.Any<CancellationToken>()).Returns(resp);
    }

    private static SrvRecord MakeSrv(string name, int priority, int weight, int port, string target, int ttl)
    {
        ResourceRecordInfo info = new(DnsString.Parse(name), ResourceRecordType.SRV, QueryClass.IN, ttl, rawDataLength: 0);
        return new SrvRecord(info, (ushort)priority, (ushort)weight, (ushort)port, DnsString.Parse(target));
    }
}
