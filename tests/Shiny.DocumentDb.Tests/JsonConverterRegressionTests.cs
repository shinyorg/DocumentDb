using System.Text.Json;
using Shiny.DocumentDb.Internal;
using Xunit;

namespace Shiny.DocumentDb.Tests;

public class JsonConverterRegressionTests
{
    static readonly JsonSerializerOptions CamelCase = new(JsonSerializerDefaults.Web);

    [Fact]
    public void GeoPoint_Read_SkipsNestedUnknownMembers()
    {
        // Regression: a nested object (e.g. a legacy "crs" member) made the reader return early on the nested
        // EndObject, leaving the reader mid-object and the coordinates unread.
        const string json = """
            {"type":"Point","crs":{"type":"name","properties":{"name":"EPSG:4326"}},"bbox":[1,2,3,4],"coordinates":[-73.9855,40.758,10.5]}
            """;
        var reader = new Utf8JsonReader(System.Text.Encoding.UTF8.GetBytes(json));
        reader.Read();
        var point = new GeoPointJsonConverter().Read(ref reader, typeof(GeoPoint), CamelCase);

        Assert.Equal(40.758, point.Latitude);
        Assert.Equal(-73.9855, point.Longitude);
        Assert.Equal(JsonTokenType.EndObject, reader.TokenType);
        Assert.False(reader.Read()); // consumed exactly the object
    }

    [Fact]
    public void BlobCollection_Write_UsesStoreNamingPolicy()
    {
        // Regression: collection elements were written through a policy-less context (Key/Length) while a single
        // DocumentBlob honoured the store policy (key/length), so queries over collection items missed.
        var converter = new DocumentBlobCollectionJsonConverter();
        var collection = new DocumentBlobCollection();
        collection.Add(Blob("k1", 42));

        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
            converter.Write(writer, collection, CamelCase);
        var json = System.Text.Encoding.UTF8.GetString(stream.ToArray());

        Assert.Contains("\"key\":\"k1\"", json);
        Assert.Contains("\"length\":42", json);
        Assert.DoesNotContain("\"Length\"", json);
    }

    [Fact]
    public void BlobCollection_Read_AcceptsLegacyPascalCaseElements()
    {
        const string json = """[{"Key":"k1","Length":42},{"key":"k2","length":7}]""";
        var reader = new Utf8JsonReader(System.Text.Encoding.UTF8.GetBytes(json));
        reader.Read();
        var collection = new DocumentBlobCollectionJsonConverter().Read(ref reader, typeof(DocumentBlobCollection), CamelCase)!;

        Assert.Equal(new[] { "k1", "k2" }, collection.Select(b => b.Key));
        Assert.Equal(new long[] { 42, 7 }, collection.Select(b => b.Length));
    }

    static DocumentBlob Blob(string key, long length)
    {
        var json = $$"""{"key":"{{key}}","length":{{length}}}""";
        var reader = new Utf8JsonReader(System.Text.Encoding.UTF8.GetBytes(json));
        reader.Read();
        return new DocumentBlobJsonConverter().Read(ref reader, typeof(DocumentBlob), CamelCase)!;
    }
}
