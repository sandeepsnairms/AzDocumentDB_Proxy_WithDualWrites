using AzDocDBProxy_DualWrt.Worker.Mongo;
using FluentAssertions;
using Xunit;

namespace AzDocDBProxy_DualWrt.UnitTests.Worker;

public sealed class WorkerMongoClientFactoryTests
{
    [Fact]
    public void ParseSecretRef_accepts_full_keyvault_uri()
    {
        (Uri vaultUri, string secretName) = WorkerMongoClientFactory.ParseSecretRef(
            "https://dwp-kv.vault.azure.net/secrets/documentdb-conn-str");

        vaultUri.Should().Be(new Uri("https://dwp-kv.vault.azure.net/"));
        secretName.Should().Be("documentdb-conn-str");
    }

    [Fact]
    public void ParseSecretRef_accepts_kv_shorthand()
    {
        (Uri vaultUri, string secretName) = WorkerMongoClientFactory.ParseSecretRef(
            "kv://dwp-kv/documentdb-conn-str");

        vaultUri.Should().Be(new Uri("https://dwp-kv.vault.azure.net/"));
        secretName.Should().Be("documentdb-conn-str");
    }

    [Theory]
    [InlineData("kv://only-vault-name")]
    [InlineData("kv://vault/")]
    public void ParseSecretRef_rejects_malformed_shorthand(string reference)
    {
        FluentActions.Invoking(() => WorkerMongoClientFactory.ParseSecretRef(reference))
            .Should().Throw<FormatException>();
    }

    [Fact]
    public void ParseSecretRef_rejects_non_secrets_uri()
    {
        FluentActions.Invoking(() => WorkerMongoClientFactory.ParseSecretRef(
                "https://dwp-kv.vault.azure.net/certificates/something"))
            .Should().Throw<FormatException>()
            .WithMessage("*secrets*");
    }
}
