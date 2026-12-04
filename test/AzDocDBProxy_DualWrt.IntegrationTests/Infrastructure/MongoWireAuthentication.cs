using System.Security.Cryptography;
using System.Text;
using FluentAssertions;
using MongoDB.Bson;

namespace AzDocDBProxy_DualWrt.IntegrationTests.Infrastructure;

// Old primary versions cannot be reached with the worker's current MongoDB driver.
#pragma warning disable CA5350, CA5351 // Historical MongoDB authentication protocols require SHA-1 and MD5.
internal static class MongoWireAuthentication
{
    public static async Task<bool> AuthenticateAsync(
        Func<BsonDocument, Task<BsonDocument>> send,
        string mechanism, string username, string password)
    {
        if (mechanism == "MONGODB-CR")
        {
            BsonDocument nonceReply = await send(new BsonDocument("getnonce", 1));
            nonceReply["ok"].ToDouble().Should().Be(1);
            string nonce = nonceReply["nonce"].AsString;
            string key = Md5(nonce + username + Md5(username + ":mongo:" + password));
            return Succeeded(await send(new BsonDocument
            {
                ["authenticate"] = 1,
                ["user"] = username,
                ["nonce"] = nonce,
                ["key"] = key,
            }));
        }
        if (mechanism is not ("SCRAM-SHA-1" or "SCRAM-SHA-256"))
        {
            throw new ArgumentException("Unsupported test authentication mechanism.", nameof(mechanism));
        }

        bool sha256 = mechanism == "SCRAM-SHA-256";
        string clientNonce = Convert.ToBase64String(RandomNumberGenerator.GetBytes(24));
        string escapedUser = username.Replace("=", "=3D", StringComparison.Ordinal)
            .Replace(",", "=2C", StringComparison.Ordinal);
        string firstBare = $"n={escapedUser},r={clientNonce}";
        BsonDocument start = await send(new BsonDocument
        {
            ["saslStart"] = 1,
            ["mechanism"] = mechanism,
            ["payload"] = new BsonBinaryData(Encoding.UTF8.GetBytes("n,," + firstBare)),
            ["autoAuthorize"] = 1,
        });
        if (!Succeeded(start))
        {
            return false;
        }
        string serverFirst = Encoding.UTF8.GetString(start["payload"].AsBsonBinaryData.Bytes);
        Dictionary<string, string> fields = ParseFields(serverFirst);
        fields["r"].Should().StartWith(clientNonce).And.NotBe(clientNonce);
        int iterations = int.Parse(fields["i"], System.Globalization.CultureInfo.InvariantCulture);
        iterations.Should().BeInRange(1, 1_000_000);
        byte[] saltedPassword = Rfc2898DeriveBytes.Pbkdf2(
            Encoding.UTF8.GetBytes(sha256 ? password : Md5(username + ":mongo:" + password)),
            Convert.FromBase64String(fields["s"]), iterations,
            sha256 ? HashAlgorithmName.SHA256 : HashAlgorithmName.SHA1, sha256 ? 32 : 20);
        byte[] clientKey = Hmac(saltedPassword, Encoding.UTF8.GetBytes("Client Key"), sha256);
        byte[] storedKey = sha256 ? SHA256.HashData(clientKey) : SHA1.HashData(clientKey);
        string finalWithoutProof = "c=biws,r=" + fields["r"];
        byte[] authMessage = Encoding.UTF8.GetBytes(firstBare + "," + serverFirst + "," + finalWithoutProof);
        byte[] clientSignature = Hmac(storedKey, authMessage, sha256);
        byte[] proof = new byte[clientKey.Length];
        for (int i = 0; i < proof.Length; i++)
        {
            proof[i] = (byte)(clientKey[i] ^ clientSignature[i]);
        }
        BsonDocument final = await send(new BsonDocument
        {
            ["saslContinue"] = 1,
            ["conversationId"] = start["conversationId"],
            ["payload"] = new BsonBinaryData(Encoding.UTF8.GetBytes(
                finalWithoutProof + ",p=" + Convert.ToBase64String(proof))),
        });
        if (!Succeeded(final))
        {
            return false;
        }
        byte[] serverKey = Hmac(saltedPassword, Encoding.UTF8.GetBytes("Server Key"), sha256);
        byte[] expectedSignature = Hmac(serverKey, authMessage, sha256);
        string serverFinal = Encoding.UTF8.GetString(final["payload"].AsBsonBinaryData.Bytes);
        byte[] signature = Convert.FromBase64String(ParseFields(serverFinal)["v"]);
        CryptographicOperations.FixedTimeEquals(signature, expectedSignature).Should().BeTrue();
        if (!final["done"].AsBoolean)
        {
            final = await send(new BsonDocument
            {
                ["saslContinue"] = 1,
                ["conversationId"] = start["conversationId"],
                ["payload"] = new BsonBinaryData([]),
            });
            Succeeded(final).Should().BeTrue();
        }
        final["done"].AsBoolean.Should().BeTrue();
        return true;
    }

    private static bool Succeeded(BsonDocument reply)
    {
        if (reply["ok"].ToDouble() == 1)
        {
            return true;
        }
        reply["code"].ToInt32().Should().Be(18, "authentication failures must be explicit, not protocol errors");
        return false;
    }

    private static Dictionary<string, string> ParseFields(string message)
        => message.Split(',').ToDictionary(
            part => part[..part.IndexOf('=')],
            part => part[(part.IndexOf('=') + 1)..], StringComparer.Ordinal);

    private static string Md5(string text)
        => Convert.ToHexStringLower(MD5.HashData(Encoding.UTF8.GetBytes(text)));

    private static byte[] Hmac(byte[] key, byte[] bytes, bool sha256)
        => sha256 ? HMACSHA256.HashData(key, bytes) : HMACSHA1.HashData(key, bytes);
}
#pragma warning restore CA5350, CA5351
