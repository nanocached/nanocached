using System.Text.Json;
using System.Text.Json.Serialization;
using Xunit;

namespace Nanocached.Tests;

public partial class OptionsJsonTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void WritingOptionsAsJsonLeavesOutTheSecretAndNothingElse(bool sourceGenerated)
    {
        var options = new NanocachedClient.Options { AuthSecret = "s3cret", Ca = "ca.pem" };

        string json = sourceGenerated
            ? JsonSerializer.Serialize(options, OptionsContext.Default.ClientOptions)
            : JsonSerializer.Serialize(options);

        Assert.DoesNotContain("s3cret", json, StringComparison.Ordinal);
        using JsonDocument document = JsonDocument.Parse(json);
        IEnumerable<string> written = document.RootElement.EnumerateObject().Select(property => property.Name);
        IEnumerable<string> declared = typeof(NanocachedClient.Options).GetProperties().Select(property => property.Name);
        Assert.Equal(declared.Except(["AuthSecret"]).Order(), written.Order());
        Assert.Equal("ca.pem", document.RootElement.GetProperty("Ca").GetString());
    }

    [Fact]
    public void ReadingOptionsFromJsonTakesTheSecret()
    {
        NanocachedClient.Options? options =
            JsonSerializer.Deserialize<NanocachedClient.Options>("""{"AuthSecret":"s3cret"}""");

        Assert.Equal("s3cret", options?.AuthSecret);
    }

    [JsonSerializable(typeof(NanocachedClient.Options), TypeInfoPropertyName = "ClientOptions")]
    private sealed partial class OptionsContext : JsonSerializerContext;
}
