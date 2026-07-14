using AzDocDBProxy_DualWrt.IntegrationTests.Infrastructure;
using Xunit;

namespace AzDocDBProxy_DualWrt.IntegrationTests;

/// <summary>
/// Shared <see cref="ProxyFixture"/> across the Phase 5 WP-* and Phase 1/2 smoke suites
/// so they cost only one Mongo container + one proxy host across the integration run.
/// DDL-policy tests intentionally do <em>not</em> share this fixture; they construct
/// their own to avoid leaking <c>Ddl:Policy</c> overrides into the WP-* runs.
/// </summary>
[CollectionDefinition("ProxyCollection")]
public sealed class ProxyCollection : ICollectionFixture<ProxyFixture>
{
}
