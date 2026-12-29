using System.Text.Json;
using Xunit;

namespace Nanocached.Caching.Tests;

public sealed class NanocachedCacheOptionsJsonTests
{
    [Fact]
    public void Writing_options_as_json_leaves_out_the_secret_and_nothing_else()
    {
        var options = new NanocachedCacheOptions { Secret = "s3cret", Ca = "ca.pem" };

        string json = JsonSerializer.Serialize(options);

        Assert.DoesNotContain("s3cret", json, StringComparison.Ordinal);
        using JsonDocument document = JsonDocument.Parse(json);
        IEnumerable<string> written = document.RootElement.EnumerateObject().Select(property => property.Name);
        IEnumerable<string> declared = typeof(NanocachedCacheOptions).GetProperties().Select(property => property.Name);
        Assert.Equal(declared.Except(["Secret"]).Order(), written.Order());
        Assert.Equal("ca.pem", document.RootElement.GetProperty("Ca").GetString());
    }

    [Fact]
    public void Reading_options_from_json_takes_the_secret()
    {
        NanocachedCacheOptions? options =
            JsonSerializer.Deserialize<NanocachedCacheOptions>("""{"Secret":"s3cret"}""");

        Assert.Equal("s3cret", options?.Secret);
    }
}
