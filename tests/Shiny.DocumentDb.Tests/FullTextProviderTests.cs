using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// Shared full-text search behaviour, run against every relational provider via its fixture's
/// <c>CreateFullTextStore</c>. The title/body corpus is identical to the SQLite and LiteDB suites so
/// ranking and field coverage are validated the same way across backends.
/// </summary>
public abstract class FullTextProviderTestsBase
{
    protected abstract IDocumentStore CreateStore(string tableName);

    /// <summary>
    /// Overridden by providers whose backing engine ships full-text as an optional, sometimes-absent
    /// feature (Oracle Text, SQL Server Full-Text Search). Calls <see cref="Assert.Skip"/> when the
    /// feature is not installed in the current environment so CI stays green on slim container images.
    /// </summary>
    protected virtual Task EnsureAvailableAsync() => Task.CompletedTask;

    /// <summary>Whether this provider supports the composable DocumentFunctions.LuceneMatch predicate inside a
    /// LINQ Where. Providers whose full-text index cannot be queried inline (DuckDB's snapshot index) or which
    /// aren't wired yet override this to false.</summary>
    protected virtual bool SupportsComposableLucene => true;

    /// <summary>Whether DocumentFunctions.LuceneScore can be used standalone in OrderBy (Oracle's SCORE(n)
    /// requires a co-located CONTAINS label, so it cannot).</summary>
    protected virtual bool SupportsLuceneScore => true;

    async Task<IDocumentStore> SeedAsync(IDocumentStore store)
    {
        foreach (var d in FullTextTestSeed.Docs)
            await store.Insert(d);
        return store;
    }

    [Fact]
    public async Task SupportsFullText_IsTrue()
    {
        await this.EnsureAvailableAsync();
        Assert.True(this.CreateStore($"fts_supports_{Guid.NewGuid():N}").SupportsFullText);
    }

    [Fact]
    public async Task FullTextSearch_FindsMatches()
    {
        await this.EnsureAvailableAsync();
        var store = await SeedAsync(this.CreateStore($"fts_find_{Guid.NewGuid():N}"));
        var results = await store.FullTextSearch<FtArticle>("orleans");

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.Contains("orleans", (r.Document.Title + " " + r.Document.Body).ToLowerInvariant()));
    }

    [Fact]
    public async Task FullTextSearch_RanksByRelevance_DescendingScore()
    {
        await this.EnsureAvailableAsync();
        var store = await SeedAsync(this.CreateStore($"fts_rank_{Guid.NewGuid():N}"));
        var results = await store.FullTextSearch<FtArticle>("orleans");

        Assert.Equal(2, results.Count);
        Assert.True(results[0].Score >= results[1].Score);
    }

    [Fact]
    public async Task FullTextSearch_SearchesBodyField()
    {
        await this.EnsureAvailableAsync();
        var store = await SeedAsync(this.CreateStore($"fts_body_{Guid.NewGuid():N}"));
        var results = await store.FullTextSearch<FtArticle>("garlic");

        Assert.Single(results);
        Assert.Equal("2", results[0].Document.Id);
    }

    [Fact]
    public async Task FullTextSearch_NoMatches_ReturnsEmpty()
    {
        await this.EnsureAvailableAsync();
        var store = await SeedAsync(this.CreateStore($"fts_none_{Guid.NewGuid():N}"));
        Assert.Empty(await store.FullTextSearch<FtArticle>("kubernetes"));
    }

    [Fact]
    public async Task FullTextSearch_WithPreFilter()
    {
        await this.EnsureAvailableAsync();
        var store = await SeedAsync(this.CreateStore($"fts_filter_{Guid.NewGuid():N}"));
        var results = await store.FullTextSearch<FtArticle>("orleans", filter: a => a.Category == "tech");

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.Equal("tech", r.Document.Category));
    }

    // maxResults caps the filtered matches, not the raw ones: higher-ranked documents the filter rejects must not use
    // up the limit (SQL Server's FREETEXTTABLE top_n_by_rank used to cut before the filter ran).
    [Fact]
    public async Task FullTextSearch_MaxResults_AppliesAfterPreFilter()
    {
        await this.EnsureAvailableAsync();
        var store = await SeedAsync(this.CreateStore($"fts_filtermax_{Guid.NewGuid():N}"));
        for (var i = 0; i < 5; i++)
            await store.Insert(new FtArticle { Id = $"noise{i}", Title = "Orleans orleans orleans", Body = "Orleans orleans orleans orleans", Category = "noise" });

        var results = await store.FullTextSearch<FtArticle>("orleans", maxResults: 2, filter: a => a.Category == "tech");

        Assert.Equal(["1", "3"], results.Select(r => r.Document.Id).Order().ToArray());
    }

    [Fact]
    public async Task FullTextSearch_MaxResults_LimitsCount()
    {
        await this.EnsureAvailableAsync();
        var store = await SeedAsync(this.CreateStore($"fts_max_{Guid.NewGuid():N}"));
        Assert.Single(await store.FullTextSearch<FtArticle>("orleans", maxResults: 1));
    }

    [Fact]
    public async Task FullTextSearch_ViaFluentQuery()
    {
        await this.EnsureAvailableAsync();
        var store = await SeedAsync(this.CreateStore($"fts_fluent_{Guid.NewGuid():N}"));
        var results = await store.Query<FtArticle>().Where(a => a.Category == "tech").FullTextMatch("orleans");

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.Equal("tech", r.Document.Category));
    }

    // ── Composable Lucene queries (DocumentFunctions.LuceneMatch / LuceneScore) ───────────────────────

    [Fact]
    public async Task LuceneMatch_Term_ComposesWithPredicate()
    {
        await this.EnsureAvailableAsync();
        if (!this.SupportsComposableLucene)
            Assert.Skip("Composable LuceneMatch is not supported by this provider.");

        var store = await SeedAsync(this.CreateStore($"lm_term_{Guid.NewGuid():N}"));
        var hits = await store.Query<FtArticle>()
            .Where(a => a.Category == "tech" && DocumentFunctions.LuceneMatch(a.Body, "orleans"))
            .ToList();
        Assert.Equal(new[] { "1", "3" }, hits.Select(h => h.Id).OrderBy(x => x));
    }

    [Fact]
    public async Task LuceneMatch_BooleanOperators()
    {
        await this.EnsureAvailableAsync();
        if (!this.SupportsComposableLucene)
            Assert.Skip("Composable LuceneMatch is not supported by this provider.");

        var store = await SeedAsync(this.CreateStore($"lm_bool_{Guid.NewGuid():N}"));

        var and = await store.Query<FtArticle>()
            .Where(a => DocumentFunctions.LuceneMatch(a.Body, "orleans AND grain"))
            .ToList();
        Assert.Equal(new[] { "1" }, and.Select(h => h.Id));

        var not = await store.Query<FtArticle>()
            .Where(a => DocumentFunctions.LuceneMatch(a.Body, "orleans NOT grain"))
            .ToList();
        Assert.Equal(new[] { "3" }, not.Select(h => h.Id));
    }

    [Fact]
    public async Task LuceneMatch_OrTermsWithNot_ExcludesWholeGroup()
    {
        // Regression (#6): `grain distributed NOT orleans` must lower to `(grain OR distributed) AND NOT
        // orleans`. Doc 1 has grain+orleans and doc 3 has distributed+orleans, so both are excluded → empty.
        // The old ungrouped lowering `grain OR (distributed AND NOT orleans)` wrongly returned doc 1.
        await this.EnsureAvailableAsync();
        if (!this.SupportsComposableLucene)
            Assert.Skip("Composable LuceneMatch is not supported by this provider.");

        var store = await SeedAsync(this.CreateStore($"lm_ornot_{Guid.NewGuid():N}"));
        var hits = await store.Query<FtArticle>()
            .Where(a => DocumentFunctions.LuceneMatch(a.Body, "grain distributed NOT orleans"))
            .ToList();
        Assert.Empty(hits);
    }

    [Fact]
    public async Task LuceneScore_OrderByRelevance()
    {
        await this.EnsureAvailableAsync();
        if (!this.SupportsComposableLucene || !this.SupportsLuceneScore)
            Assert.Skip("Composable LuceneScore is not supported by this provider.");

        var store = await SeedAsync(this.CreateStore($"ls_order_{Guid.NewGuid():N}"));
        var ranked = await store.Query<FtArticle>()
            .Where(a => DocumentFunctions.LuceneMatch(a.Body, "orleans"))
            .OrderByDescending(a => DocumentFunctions.LuceneScore(a.Body, "orleans grain"))
            .ToList();
        Assert.Equal(new[] { "1", "3" }, ranked.Select(h => h.Id));
    }

    [Fact]
    public async Task LuceneMatch_UnsupportedOperator_Throws()
    {
        await this.EnsureAvailableAsync();
        if (!this.SupportsComposableLucene)
            Assert.Skip("Composable LuceneMatch is not supported by this provider.");

        var store = await SeedAsync(this.CreateStore($"lm_unsup_{Guid.NewGuid():N}"));
        // Field scoping is unsupported on every provider — the capability gate must reject it.
        await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<FtArticle>()
            .Where(a => DocumentFunctions.LuceneMatch(a.Body, "title:orleans"))
            .ToList());
    }
}

[Collection("DuckDB")]
public class DuckDbFullTextTests(DuckDbDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);

    // DuckDB's fts index is a rebuild-on-query snapshot maintained only by the FullTextSearch path, so it
    // cannot back a composable inline predicate — LuceneMatch/LuceneScore intentionally throw here.
    protected override bool SupportsComposableLucene => false;
}

[Collection("PostgreSQL")]
public class PostgreSqlFullTextTests(PostgreSqlDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);
}

[Collection("MySQL")]
public class MySqlFullTextTests(MySqlDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);
}

[Collection("MariaDB")]
public class MariaDbFullTextTests(MariaDbDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);
}

[Collection("CockroachDB")]
public class CockroachDbFullTextTests(CockroachDbDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);
}

[Collection("MongoDB")]
public class MongoDbFullTextTests(MongoDbDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);

    // MongoDB $text (single top-level, OR-only clause) can't back a composable predicate — use FullTextSearch.
    protected override bool SupportsComposableLucene => false;
}

[Collection("CosmosDB")]
public class CosmosDbFullTextTests(CosmosDbDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);

    // CosmosDB composable full-text isn't wired in v1 (ranked FullTextSearch only).
    protected override bool SupportsComposableLucene => false;

    // Cosmos full-text search is a newer service feature that the local emulator may not implement.
    protected override async Task EnsureAvailableAsync()
    {
        try
        {
            var store = this.CreateStore($"fts_probe_{Guid.NewGuid():N}");
            await store.Insert(new FtArticle { Id = "p", Title = "probe", Body = "probe", Category = "p" });
            await store.FullTextSearch<FtArticle>("probe");
        }
        catch (Exception ex) when (ex.ToString().Contains("full", StringComparison.OrdinalIgnoreCase)
                                   || ex.ToString().Contains("FullText", StringComparison.OrdinalIgnoreCase))
        {
            Assert.Skip("Cosmos DB full-text search is not supported by this emulator/environment.");
        }
    }
}

[Collection("Oracle")]
public class OracleFullTextTests(OracleDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);

    // Oracle's SCORE(n) needs a co-located CONTAINS label, so standalone LuceneScore isn't supported.
    protected override bool SupportsLuceneScore => false;

    // Oracle Text (CTXSYS.CONTEXT) is an optional component absent from slim container images.
    protected override async Task EnsureAvailableAsync()
    {
        await using var conn = fx.CreateProvider().CreateConnection();
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM all_indextypes WHERE indextype_name = 'CONTEXT' AND owner = 'CTXSYS'";
        var count = Convert.ToInt32(await cmd.ExecuteScalarAsync());
        if (count == 0)
            Assert.Skip("Oracle Text (CTXSYS.CONTEXT) is not installed in this environment.");
    }
}

[Collection("MSSQL")]
public class SqlServerFullTextTests(MsSqlDatabaseFixture fx) : FullTextProviderTestsBase
{
    protected override IDocumentStore CreateStore(string tableName) => fx.CreateFullTextStore(tableName);

    // SQL Server Full-Text Search is an optional feature absent from the default container image.
    protected override async Task EnsureAvailableAsync()
    {
        await using var conn = fx.CreateProvider().CreateConnection();
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT CAST(ISNULL(SERVERPROPERTY('IsFullTextInstalled'), 0) AS INT)";
        var installed = Convert.ToInt32(await cmd.ExecuteScalarAsync());
        if (installed == 0)
            Assert.Skip("SQL Server Full-Text Search is not installed in this environment.");
    }
}
