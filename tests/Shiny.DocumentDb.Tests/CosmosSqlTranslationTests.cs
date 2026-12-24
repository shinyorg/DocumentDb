using System.Text.Json.Serialization;
using Shiny.DocumentDb.CosmosDb;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

public class ReservedWordDoc
{
    public string Id { get; set; } = "";
    public int Value { get; set; }
    public string Order { get; set; } = "";
    public int Top { get; set; }

    [JsonPropertyName("first-name")]
    public string FirstName { get; set; } = "";

    public ReservedWordNested Group { get; set; } = new();
    public List<ReservedWordNested> Items { get; set; } = [];
    public int? Score { get; set; }
}

public class ReservedWordNested
{
    public string Distinct { get; set; } = "";
    public int Limit { get; set; }
}

/// <summary>
/// Cosmos SQL text the provider emits, checked without a server: bracket-notation paths (reserved words, hyphens),
/// [JsonPropertyName] in ORDER BY / aggregates, multi-key ordering left client-side and char arguments.
/// </summary>
public class CosmosSqlTranslationTests : IDisposable
{
    const string EmulatorKey = "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==";

    // The client connects lazily, so translation needs no running account.
    readonly CosmosDbDocumentStore store = new(new CosmosDbDocumentStoreOptions
    {
        ConnectionString = $"AccountEndpoint=https://127.0.0.1:1/;AccountKey={EmulatorKey}",
        DatabaseName = "test",
        ContainerName = "c"
    });

    public void Dispose() => this.store.Dispose();

    (string Sql, Dictionary<string, object?> Parameters) Where<T>(System.Linq.Expressions.Expression<Func<T, bool>> predicate) where T : class
        => CosmosExpressionVisitor.Translate(predicate, this.store.JsonSerializerOptions, null, null);

    [Fact]
    public void Paths_UseBracketNotation_ForReservedWordsAndHyphens()
    {
        var (sql, _) = Where<ReservedWordDoc>(d => d.Value == 1 && d.Order == "x" && d.Top > 2 && d.FirstName == "a" && d.Group.Distinct == "y" && d.Group.Limit < 3);

        Assert.Contains("c.data[\"value\"]", sql);
        Assert.Contains("c.data[\"order\"]", sql);
        Assert.Contains("c.data[\"top\"]", sql);
        Assert.Contains("c.data[\"first-name\"]", sql);
        Assert.Contains("c.data[\"group\"][\"distinct\"]", sql);
        Assert.Contains("c.data[\"group\"][\"limit\"]", sql);
        Assert.DoesNotContain("c.data.", sql);
    }

    [Fact]
    public void ElementPaths_UseBracketNotation()
    {
        var (sql, _) = Where<ReservedWordDoc>(d => d.Items.Any(i => i.Limit == 4));
        Assert.Contains("IN c.data[\"items\"]", sql);
        Assert.Matches("elem\\d+\\[\"limit\"\\]", sql);
    }

    [Fact]
    public void OrderBy_UsesJsonPropertyNameAndBrackets()
    {
        var sql = this.store.Query<ReservedWordDoc>().OrderBy(d => d.FirstName).ToQueryString().Sql;
        Assert.Contains("ORDER BY c.data[\"first-name\"] ASC", sql);
    }

    [Fact]
    public void MultiKeyOrderBy_IsNotSentToCosmos_NorIsPaging()
    {
        var sql = this.store.Query<ReservedWordDoc>().OrderBy(d => d.Order).OrderByDescending(d => d.Top).Paginate(5, 10).ToQueryString().Sql;
        Assert.DoesNotContain("ORDER BY", sql);
        Assert.DoesNotContain("OFFSET", sql);

        var single = this.store.Query<ReservedWordDoc>().OrderBy(d => d.Order).Paginate(5, 10).ToQueryString().Sql;
        Assert.Contains("ORDER BY c.data[\"order\"] ASC", single);
        Assert.Contains("OFFSET 5 LIMIT 10", single);
    }

    [Fact]
    public void CharArgument_BindsAsString()
    {
        var (sql, parameters) = Where<ReservedWordDoc>(d => d.Order.Contains('%'));
        Assert.Contains("CONTAINS(", sql);
        Assert.Equal("%", Assert.Single(parameters).Value);
    }
}
