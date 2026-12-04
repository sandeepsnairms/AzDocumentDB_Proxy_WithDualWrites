using Xunit;

namespace AzDocDBProxy_DualWrt.IntegrationTests.Infrastructure;

[AttributeUsage(AttributeTargets.Method)]
internal sealed class TlsTheoryAttribute : TheoryAttribute
{
    public TlsTheoryAttribute(bool requiresLegacyCipherProfile = false)
    {
        if (Environment.GetEnvironmentVariable("DWP_TEST_TLS_ENABLED") != "true")
        {
            Skip = "Requires DWP_TEST_TLS_ENABLED=true, TLS endpoint variables and trusted test CA.";
        }
        else if (requiresLegacyCipherProfile &&
                 Environment.GetEnvironmentVariable("DWP_TEST_TLS_LEGACY_CIPHERS_ENABLED") != "true")
        {
            Skip = "Requires explicit DWP_TEST_TLS_LEGACY_CIPHERS_ENABLED=true and a compatible host cipher policy.";
        }
    }
}
