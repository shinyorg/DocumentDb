using System.Globalization;
using System.Text.Json.Serialization;
using System.Text.Json.Nodes;
using Shiny.DocumentDb.Internal;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// Regression: numeric Ids were formatted/parsed with the current culture — sv-SE writes a negative number
/// with U+2212 (−) rather than '-', so storage ids differed by thread culture and round-trips threw.
/// </summary>
public class InvariantCultureIdTests
{
    public sealed class IntDoc { public int Id { get; set; } }
    public sealed class LongDoc { public long Id { get; set; } }

    static void InSwedish(Action action)
    {
        var previous = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = new CultureInfo("sv-SE");
            action();
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    [Fact]
    public void IdAccessor_UsesInvariantCulture() => InSwedish(() =>
    {
        var ints = IdAccessor<IntDoc>.Create(null);
        Assert.Equal("-5", ints.GetIdAsString(new IntDoc { Id = -5 }));
        Assert.Equal("-5", ints.ResolveId(-5));
        var doc = new IntDoc();
        ints.SetId(doc, "-5");
        Assert.Equal(-5, doc.Id);

        var longs = IdAccessor<LongDoc>.Create(null);
        Assert.Equal("-9000000000", longs.GetIdAsString(new LongDoc { Id = -9_000_000_000 }));
        Assert.Equal("-9000000000", longs.ResolveId(-9_000_000_000L));
        var longDoc = new LongDoc();
        longs.SetId(longDoc, "-9000000000");
        Assert.Equal(-9_000_000_000, longDoc.Id);
    });

    [Fact]
    public void JsonLaneIdAccessor_UsesInvariantCulture() => InSwedish(() =>
    {
        var accessor = JsonLaneIdAccessor.Create(typeof(IntDoc), "Id", InvariantCultureIdJsonContext.Default.Options);

        var node = new JsonObject { [accessor.MemberName] = -5 };
        Assert.Equal("-5", accessor.ReadStorageId(node));
        Assert.Equal("-5", accessor.ResolveId(-5));

        var written = new JsonObject();
        accessor.WriteId(written, "-7");
        Assert.Equal(-7, written[accessor.MemberName]!.GetValue<int>());
    });
}

[JsonSerializable(typeof(InvariantCultureIdTests.IntDoc))]
partial class InvariantCultureIdJsonContext : JsonSerializerContext;
