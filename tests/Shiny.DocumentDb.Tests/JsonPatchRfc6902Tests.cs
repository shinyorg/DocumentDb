using System.Text.Json;
using System.Text.Json.Serialization;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// Regression: JsonPatchDocument.ApplyTo didn't follow RFC 6902 for arrays and missing targets — array
/// <c>add</c> overwrote, <c>-</c> was ignored, <c>replace</c> created members and <c>remove</c> of a missing
/// member was a silent no-op.
/// </summary>
public class JsonPatchRfc6902Tests
{
    public sealed class Doc
    {
        public string Name { get; set; } = "";
        public string? Nick { get; set; }
        public List<string> Tags { get; set; } = [];
        public List<string> Other { get; set; } = [];
    }

    static JsonElement Json(string raw) => JsonDocument.Parse(raw).RootElement.Clone();

    static Doc Apply(Doc doc, params JsonPatchOperation[] ops)
        => new JsonPatchDocument<Doc>(ops).ApplyTo(doc, JsonPatchRfc6902JsonContext.Default.Doc);

    static Doc Sample() => new() { Name = "a", Tags = ["x", "y"], Other = ["o"] };

    [Fact]
    public void Add_ArrayIndex_Inserts()
    {
        var result = Apply(Sample(), JsonPatchOperation.Add("/tags/0", Json("\"new\"")));
        Assert.Equal(new[] { "new", "x", "y" }, result.Tags);
    }

    [Fact]
    public void Add_Dash_Appends()
    {
        var result = Apply(Sample(), JsonPatchOperation.Add("/tags/-", Json("\"z\"")));
        Assert.Equal(new[] { "x", "y", "z" }, result.Tags);
    }

    [Fact]
    public void Add_IndexEqualToCount_Appends()
    {
        var result = Apply(Sample(), JsonPatchOperation.Add("/tags/2", Json("\"z\"")));
        Assert.Equal(new[] { "x", "y", "z" }, result.Tags);
    }

    [Fact]
    public void Add_IndexPastEnd_Throws()
        => Assert.Throws<InvalidOperationException>(() => Apply(Sample(), JsonPatchOperation.Add("/tags/5", Json("\"z\""))));

    [Fact]
    public void Add_LeadingZeroIndex_Throws()
        => Assert.Throws<InvalidOperationException>(() => Apply(Sample(), JsonPatchOperation.Add("/tags/01", Json("\"z\""))));

    [Fact]
    public void Add_ObjectMember_CreatesOrSets()
    {
        var result = Apply(Sample(), JsonPatchOperation.Add("/nick", Json("\"n\"")), JsonPatchOperation.Add("/name", Json("\"b\"")));
        Assert.Equal("n", result.Nick);
        Assert.Equal("b", result.Name);
    }

    [Fact]
    public void Add_MissingParent_Throws()
        => Assert.Throws<InvalidOperationException>(() => Apply(Sample(), JsonPatchOperation.Add("/missing/child", Json("1"))));

    [Fact]
    public void Replace_ArrayElement_Replaces()
    {
        var result = Apply(Sample(), JsonPatchOperation.Replace("/tags/1", Json("\"Y\"")));
        Assert.Equal(new[] { "x", "Y" }, result.Tags);
    }

    [Fact]
    public void Replace_MissingMember_Throws()
    {
        // "nick" is null on the CLR side; WhenWritingNull isn't set so it serializes as null — use a truly absent member.
        Assert.Throws<InvalidOperationException>(() => Apply(Sample(), JsonPatchOperation.Replace("/doesNotExist", Json("1"))));
    }

    [Fact]
    public void Replace_ArrayIndexOutOfRange_Throws()
        => Assert.Throws<InvalidOperationException>(() => Apply(Sample(), JsonPatchOperation.Replace("/tags/2", Json("\"z\""))));

    [Fact]
    public void Remove_MissingMember_Throws()
        => Assert.Throws<InvalidOperationException>(() => Apply(Sample(), JsonPatchOperation.Remove("/doesNotExist")));

    [Fact]
    public void Remove_ArrayElement_Shifts()
    {
        var result = Apply(Sample(), JsonPatchOperation.Remove("/tags/0"));
        Assert.Equal(new[] { "y" }, result.Tags);
    }

    [Fact]
    public void Move_IntoArray_Inserts()
    {
        var result = Apply(Sample(), JsonPatchOperation.Move("/other/0", "/tags/1"));
        Assert.Equal(new[] { "x", "o", "y" }, result.Tags);
        Assert.Empty(result.Other);
    }

    [Fact]
    public void Move_WithinSameArray_FollowsRemoveThenAdd()
    {
        var result = Apply(Sample(), JsonPatchOperation.Move("/tags/0", "/tags/1"));
        Assert.Equal(new[] { "y", "x" }, result.Tags);
    }

    [Fact]
    public void Move_MissingSource_Throws()
        => Assert.Throws<InvalidOperationException>(() => Apply(Sample(), JsonPatchOperation.Move("/doesNotExist", "/nick")));

    [Fact]
    public void Copy_IntoArray_Inserts()
    {
        var result = Apply(Sample(), JsonPatchOperation.Copy("/name", "/tags/0"));
        Assert.Equal(new[] { "a", "x", "y" }, result.Tags);
        Assert.Equal("a", result.Name);
    }

    [Fact]
    public void Test_MissingMember_Throws()
        => Assert.Throws<InvalidOperationException>(() => Apply(Sample(), JsonPatchOperation.Test("/doesNotExist", Json("null"))));

    [Fact]
    public void Test_NullMember_Passes()
    {
        var result = Apply(Sample(), JsonPatchOperation.Test("/nick", Json("null")));
        Assert.Null(result.Nick);
    }
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(JsonPatchRfc6902Tests.Doc))]
partial class JsonPatchRfc6902JsonContext : JsonSerializerContext;
