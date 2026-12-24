using System.Text.Json.Serialization;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

public class EdgeDoc
{
    public string Id { get; set; } = "";
    public string? Name { get; set; }
    public Address? Home { get; set; }
    public List<string>? Tags { get; set; }
    public bool? Flag { get; set; }
}

/// <summary>Shares a table with <see cref="GatedText"/>, whose same-named <c>Code</c> is a string.</summary>
public class GatedNumber
{
    public string Id { get; set; } = "";
    public int Code { get; set; }
    [JsonIgnore] public int Doubled { get; set; }
}

public class GatedText
{
    public string Id { get; set; } = "";
    public string Code { get; set; } = "";
}

/// <summary>
/// Dialect edge cases every relational provider must answer the same way: JSON null versus a missing value versus
/// the string "null", null objects and collections, nullable booleans, long strings, and computed columns on a table
/// shared by types whose same-named properties differ in kind.
/// </summary>
public abstract class ProviderDialectEdgeCaseTestsBase(IDocumentStoreFixture fixture)
{
    /// <summary>Oracle reads a string past 4000 characters as NULL (documented on the provider).</summary>
    protected virtual bool SupportsLongStringQueries => true;

    /// <summary>MariaDB has no JSON_TABLE, so a predicate over collection elements is rejected.</summary>
    protected virtual bool SupportsElementPredicates => true;

    IDocumentStore NewStore(Action<IDocumentStoreOptions>? configure = null)
        => configure == null
            ? fixture.CreateStore($"e{Guid.NewGuid():N}")
            : fixture.CreateStore($"e{Guid.NewGuid():N}", configure);

    static string[] Ids(IEnumerable<EdgeDoc> docs) => docs.Select(d => d.Id).Order().ToArray();

    [Fact]
    public async Task NullCheck_NestedObject_DistinguishesObjectFromNull()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new EdgeDoc { Id = "with", Home = new Address { City = "Toronto" } });
        await store.Insert(new EdgeDoc { Id = "without", Home = null });

        Assert.Equal(["with"], Ids(await store.Query<EdgeDoc>().Where(d => d.Home != null).ToList()));
        Assert.Equal(["without"], Ids(await store.Query<EdgeDoc>().Where(d => d.Home == null).ToList()));
    }

    [Fact]
    public async Task NullCollection_CountsAsEmpty()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new EdgeDoc { Id = "full", Tags = ["a", "b"] });
        await store.Insert(new EdgeDoc { Id = "empty", Tags = [] });
        await store.Insert(new EdgeDoc { Id = "null", Tags = null });

        Assert.Equal(["full"], Ids(await store.Query<EdgeDoc>().Where(d => d.Tags!.Any()).ToList()));
        Assert.Equal(["empty", "null"], Ids(await store.Query<EdgeDoc>().Where(d => d.Tags!.Count == 0).ToList()));
        Assert.Equal(["full"], Ids(await store.Query<EdgeDoc>().Where(d => d.Tags!.Count == 2).ToList()));

        if (this.SupportsElementPredicates)
            Assert.Equal(["full"], Ids(await store.Query<EdgeDoc>().Where(d => d.Tags!.Any(t => t == "a")).ToList()));
    }

    [Fact]
    public async Task StringNull_IsNotJsonNull()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new EdgeDoc { Id = "text", Name = "null" });
        await store.Insert(new EdgeDoc { Id = "json", Name = null });

        Assert.Equal(["text"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name == "null").ToList()));
        Assert.Equal(["json"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name == null).ToList()));
        Assert.Equal(["text"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name != null).ToList()));
    }

    [Fact]
    public async Task NullableBool_NullIsNeitherTrueNorFalse()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new EdgeDoc { Id = "t", Flag = true });
        await store.Insert(new EdgeDoc { Id = "f", Flag = false });
        await store.Insert(new EdgeDoc { Id = "n", Flag = null });

        Assert.Equal(["f"], Ids(await store.Query<EdgeDoc>().Where(d => d.Flag == false).ToList()));
        Assert.Equal(["t"], Ids(await store.Query<EdgeDoc>().Where(d => d.Flag == true).ToList()));
        Assert.Equal(["n"], Ids(await store.Query<EdgeDoc>().Where(d => d.Flag == null).ToList()));
    }

    [Fact]
    public async Task LongString_ComparesAndMatches()
    {
        if (!this.SupportsLongStringQueries)
            return;

        var store = this.NewStore();
        using var _ = (IDisposable)store;
        var longName = new string('x', 5000) + "end";
        await store.Insert(new EdgeDoc { Id = "long", Name = longName });
        await store.Insert(new EdgeDoc { Id = "short", Name = "xend" });

        Assert.Equal(["long"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name == longName).ToList()));
        Assert.Equal(["long"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name!.StartsWith("xxxx")).ToList()));
        Assert.Equal(["long", "short"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name!.EndsWith("end")).ToList()));
        Assert.Equal(["long", "short"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name != null).ToList()));
    }

    [Fact]
    public async Task EmptyString_Equality()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new EdgeDoc { Id = "empty", Name = "" });
        await store.Insert(new EdgeDoc { Id = "named", Name = "a" });

        Assert.Equal(["empty"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name == "").ToList()));
        Assert.Equal(["named"], Ids(await store.Query<EdgeDoc>().Where(d => d.Name != "").ToList()));
    }

    [Fact]
    public async Task ComputedColumn_OnSharedTable_IgnoresOtherTypes()
    {
        var store = this.NewStore(o => o.ConfigureDocument<GatedNumber>(cfg =>
            cfg.MapComputedProperty<int>(g => g.Doubled, g => g.Code * 2, indexed: true)));
        using var _ = (IDisposable)store;

        await store.Insert(new GatedNumber { Id = "n1", Code = 5 });
        // Same table, same property name, not a number: must not trip the other type's computed column.
        await store.Insert(new GatedText { Id = "t1", Code = "abc" });
        await store.Insert(new GatedNumber { Id = "n2", Code = 7 });

        var hits = await store.Query<GatedNumber>().Where(g => g.Doubled == 10).ToList();
        Assert.Equal(["n1"], hits.Select(h => h.Id).ToArray());
        Assert.Equal("abc", (await store.Get<GatedText>("t1"))!.Code);
    }
}

/// <summary>
/// The default tenant and history index DDL, read back through each provider's own index catalog
/// (<see cref="IDatabaseProvider.BuildListAllIndexesSql"/>), so a name the engine rejected or truncated into a
/// collision shows up as a missing index.
/// </summary>
public abstract class ProviderIndexNamingTestsBase<TFixture>(TFixture fixture)
    where TFixture : IDatabaseFixture, ITenantDocumentStoreFixture, ITemporalDocumentStoreFixture
{
    protected TFixture Fixture { get; } = fixture;

    async Task<List<string>> IndexNames(string tableName)
    {
        var provider = this.Fixture.CreateProvider();
        await using var conn = provider.CreateConnection();
        await conn.OpenAsync();
        await provider.InitializeConnectionAsync(conn, CancellationToken.None);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = provider.BuildListAllIndexesSql(tableName)!;
        var names = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            names.Add(reader.GetString(0));
        return names;
    }

    [Fact]
    public async Task TenantIndex_IsCreated()
    {
        var table = $"tn{Guid.NewGuid():N}";
        var store = this.Fixture.CreateStoreWithTenant(table, () => "acme");
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "u1", Name = "A" });

        var names = await this.IndexNames(table);
        Assert.Contains(names, n => n.EndsWith("_tenantid", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task HistoryIndexes_OnLongTableName_StayDistinct()
    {
        // 50 characters: the history table name fits every engine's identifier limit, but both default history
        // index names run past PostgreSQL's 63 and MySQL's 64, where they used to truncate into one name (or fail).
        var table = $"h{Guid.NewGuid():N}" + new string('x', 17);
        var store = this.Fixture.CreateTemporalStore(table);
        using var _ = (IDisposable)store;
        await store.Insert(new VersionedUser { Id = "v1", Name = "A", Age = 1 });

        var names = await this.IndexNames(table + "_history");
        Assert.Equal(2, names.Count(n => n.StartsWith("idx_", StringComparison.OrdinalIgnoreCase)));
    }
}

public class ProviderDialectUnitTests
{
    [Theory]
    [InlineData("SELECT * FROM t WHERE a = @p0 AND b = '@acme.com'", "SELECT * FROM t WHERE a = :p0 AND b = '@acme.com'")]
    [InlineData("SELECT 'it''s @x' FROM t WHERE c = @c", "SELECT 'it''s @x' FROM t WHERE c = :c")]
    [InlineData("SELECT \"@col\" FROM t WHERE c = @c", "SELECT \"@col\" FROM t WHERE c = :c")]
    [InlineData("JSON_EXISTS(Data, '$.a?(@.b == 1)') AND Id = @id", "JSON_EXISTS(Data, '$.a?(@.b == 1)') AND Id = :id")]
    [InlineData("EXECUTE IMMEDIATE q'[SELECT '@a' FROM DUAL]' ; x = @y", "EXECUTE IMMEDIATE q'[SELECT '@a' FROM DUAL]' ; x = :y")]
    [InlineData("-- mail me @home\nSELECT @a", "-- mail me @home\nSELECT :a")]
    [InlineData("INSERT INTO t VALUES (@id_0, @typeName, @data_0)", "INSERT INTO t VALUES (:id_0, :typeName, :data_0)")]
    public void Oracle_RewritesPlaceholdersOutsideLiterals(string sql, string expected)
        => Assert.Equal(expected, Shiny.DocumentDb.Oracle.Internal.OracleDialectCommand.RewritePlaceholders(sql));

    [Fact]
    public void Oracle_Rewrite_StripsSemicolonAndKeepsLiteral()
        => Assert.Equal("SELECT Id FROM t WHERE e = :p0 OR e LIKE '%@acme.com'",
            Shiny.DocumentDb.Oracle.Internal.OracleDialectCommand.Rewrite("SELECT Id FROM t WHERE e = @p0 OR e LIKE '%@acme.com';"));

    [Theory]
    [InlineData("SELECT * FROM t WHERE a = @p0 AND b = '@acme.com'", "SELECT * FROM t WHERE a = $p0 AND b = '@acme.com'")]
    [InlineData("SELECT 'it''s @x' FROM t WHERE c = @c", "SELECT 'it''s @x' FROM t WHERE c = $c")]
    [InlineData("SELECT \"@col\" FROM t WHERE c = @c", "SELECT \"@col\" FROM t WHERE c = $c")]
    [InlineData("/* @x */ SELECT @a", "/* @x */ SELECT $a")]
    [InlineData("INSERT INTO t VALUES (@id_0, @typeName, CAST(@data_0 AS JSON))", "INSERT INTO t VALUES ($id_0, $typeName, CAST($data_0 AS JSON))")]
    public void DuckDb_RewritesPlaceholdersOutsideLiterals(string sql, string expected)
        => Assert.Equal(expected, Shiny.DocumentDb.DuckDb.Internal.DuckDbAtCommand.RewritePlaceholders(sql));

    [Fact]
    public void IndexName_SanitizesAndKeepsShortNames()
    {
        Assert.Equal("IX_my_table_x_y_TenantId", IDatabaseProvider.IndexName("IX_", "my-table.x y", "_TenantId"));
        Assert.Equal("idx_Users_history_time", IDatabaseProvider.IndexName("idx_", "Users", "_history_time"));
    }

    [Fact]
    public void IndexName_LongNamesAreCappedAndDistinct()
    {
        var table = new string('t', 60);
        var time = IDatabaseProvider.IndexName("idx_", table, "_history_time");
        var actor = IDatabaseProvider.IndexName("idx_", table, "_history_actor");

        Assert.Equal(63, time.Length);
        Assert.Equal(63, actor.Length);
        Assert.NotEqual(time, actor);
        Assert.Equal(time, IDatabaseProvider.IndexName("idx_", table, "_history_time"));
    }

    [Fact]
    public void SqlServer_MergesHoldRangeLocks()
    {
        IDatabaseProvider p = new Shiny.DocumentDb.SqlServer.SqlServerDatabaseProvider("Server=.");
        var mapping = new Shiny.DocumentDb.Internal.VectorMapping
        {
            DocumentType = typeof(VectorDoc),
            PropertyName = "Embedding",
            Dimensions = 4,
            Metric = VectorDistance.Cosine,
            IndexOptions = new VectorIndexOptions(),
            GetVector = _ => ReadOnlyMemory<float>.Empty,
            SetVector = (_, _) => { }
        };

        Assert.Contains("WITH (HOLDLOCK)", p.BuildBatchReplaceSql("t", 2));
        Assert.Contains("WITH (HOLDLOCK)", p.BuildBatchSkipExistingSql("t", 2));
        Assert.Contains("WITH (HOLDLOCK)", p.BuildBlobUpsertSql("t"));
        Assert.Contains("WITH (HOLDLOCK)", p.BuildSpatialUpsertSql("t"));
        Assert.Contains("WITH (HOLDLOCK)", p.BuildVectorUpsertSql("t", "Doc", mapping));
    }

    [Fact]
    public void SqlServer_FullTextSearch_LimitsAfterFiltering()
    {
        IDatabaseProvider p = new Shiny.DocumentDb.SqlServer.SqlServerDatabaseProvider("Server=.");
        var mapping = new Shiny.DocumentDb.Internal.FullTextMapping
        {
            DocumentType = typeof(FtArticle),
            PropertyNames = ["Title"],
            JsonPaths = ["title"],
            Language = FullTextLanguage.English,
            GetTexts = _ => []
        };
        var (sql, _) = p.BuildFullTextSearchSql("t", "Article", mapping, "apple", 7, "d.Id <> 'x'");

        Assert.Contains("SELECT TOP (7)", sql);
        Assert.Contains("FREETEXTTABLE([t], [ftcc_Article], @ftsQuery)", sql);
    }

    [Fact]
    public void PostgreSql_Distance_WalksNestedPath()
    {
        IDatabaseProvider p = new Shiny.DocumentDb.PostgreSql.PostgreSqlDatabaseProvider("Host=.");
        var sql = p.BuildSpatialDistanceSql(null, "place.point", "@g", "@w")!;

        Assert.Contains("Data #> '{place,point}'", sql);
    }

    [Fact]
    public void MySql_TenantColumnIsIndexable()
    {
        IDatabaseProvider p = new Shiny.DocumentDb.MySql.MySqlDatabaseProvider("Server=.");
        Assert.Contains("VARCHAR(255)", p.BuildAddTenantColumnSql("t"));
        Assert.DoesNotContain("IF NOT EXISTS", p.BuildCreateTenantIndexSql("t"));
    }
}
