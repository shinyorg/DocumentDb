using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using Shiny.DocumentDb;
using Shiny.DocumentDb.Sqlite;

namespace Shiny.DocumentDb.Benchmarks;

// The same predicates written every way the query surface accepts them. Each benchmark varies its argument per call,
// so nothing gets credit for a value that happens to repeat.
static class FilterVariants
{
    public static readonly CompiledFilter<BenchmarkUser, string> ById =
        CompiledFilter.Create((BenchmarkUser u, string id) => u.Id == id);

    public static readonly CompiledFilter<BenchmarkUser, string> ByIdString =
        CompiledFilter.Create<BenchmarkUser, string>("id == {0}");

    public static readonly CompiledFilter<BenchmarkUser, int, int, string> Complex =
        CompiledFilter.Create((BenchmarkUser u, int min, int max, string prefix) =>
            u.Age >= min && u.Age <= max && u.Name.StartsWith(prefix) && u.Email != null);

    public static readonly CompiledFilter<BenchmarkUser, int, int, string> ComplexString =
        CompiledFilter.Create<BenchmarkUser, int, int, string>("age >= {0} and age <= {1} and startswith(name, {2}) and email is not null");
}

/// <summary>
/// Translation only: builds the SQL for a query without running it (<c>ToQueryString</c>), which isolates the cost
/// a compiled filter removes — parsing, expression recognition, path resolution, closure extraction.
/// </summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
[CategoriesColumn]
public class QueryTranslationBenchmarks
{
    SqliteDocumentStore store = null!;
    string storePath = null!;
    int i;

    [GlobalSetup]
    public void GlobalSetup()
    {
        storePath = Path.Combine(Path.GetTempPath(), $"bench_translate_{Guid.NewGuid():N}.db");
        store = new SqliteDocumentStore(new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider($"Data Source={storePath}")
        });
    }

    [GlobalCleanup]
    public void GlobalCleanup()
    {
        store.Dispose();
        File.Delete(storePath);
    }

    IDocumentQuery<BenchmarkUser> Users => store.Query(BenchmarkJsonContext.Default.BenchmarkUser);

    string NextId() => $"id_{++i % 1000}";

    // ── Single equality on the id ───────────────────────────────────────

    [Benchmark(Baseline = true, Description = "Id: LINQ closure")]
    [BenchmarkCategory("Id")]
    public DocumentQueryString Id_Linq()
    {
        var id = NextId();
        return Users.Where(u => u.Id == id).ToQueryString();
    }

    [Benchmark(Description = "Id: compiled LINQ")]
    [BenchmarkCategory("Id")]
    public DocumentQueryString Id_CompiledLinq() => Users.Where(FilterVariants.ById, NextId()).ToQueryString();

    [Benchmark(Description = "Id: interpolated string (cached)")]
    [BenchmarkCategory("Id")]
    public DocumentQueryString Id_Interpolated()
    {
        var id = NextId();
        return Users.Where($"id == {id}").ToQueryString();
    }

    [Benchmark(Description = "Id: compiled string")]
    [BenchmarkCategory("Id")]
    public DocumentQueryString Id_CompiledString() => Users.Where(FilterVariants.ByIdString, NextId()).ToQueryString();

    // ── Four-clause predicate ───────────────────────────────────────────

    [Benchmark(Baseline = true, Description = "Complex: LINQ closure")]
    [BenchmarkCategory("Complex")]
    public DocumentQueryString Complex_Linq()
    {
        var (min, max, prefix) = (20 + ++i % 10, 60, "Alice_1");
        return Users.Where(u => u.Age >= min && u.Age <= max && u.Name.StartsWith(prefix) && u.Email != null).ToQueryString();
    }

    [Benchmark(Description = "Complex: compiled LINQ")]
    [BenchmarkCategory("Complex")]
    public DocumentQueryString Complex_CompiledLinq()
        => Users.Where(FilterVariants.Complex, 20 + ++i % 10, 60, "Alice_1").ToQueryString();

    [Benchmark(Description = "Complex: raw string")]
    [BenchmarkCategory("Complex")]
    public DocumentQueryString Complex_RawString()
        => Users.Where("age >= 25 and age <= 60 and startswith(name, 'Alice_1') and email is not null").ToQueryString();

    // Values concatenated into the text make every filter distinct, so each call is a parse-cache miss — what every
    // string filter cost before the cache.
    [Benchmark(Description = "Complex: string, new text each call (uncached)")]
    [BenchmarkCategory("Complex")]
    public DocumentQueryString Complex_UncachedString()
    {
        var filter = "age >= " + (++i % 100_000) + " and age <= 60 and startswith(name, 'Alice_1') and email is not null";
        return Users.Where(filter).ToQueryString();
    }

    [Benchmark(Description = "Complex: interpolated string (cached)")]
    [BenchmarkCategory("Complex")]
    public DocumentQueryString Complex_Interpolated()
    {
        var (min, max, prefix) = (20 + ++i % 10, 60, "Alice_1");
        return Users.Where($"age >= {min} and age <= {max} and startswith(name, {prefix}) and email is not null").ToQueryString();
    }

    [Benchmark(Description = "Complex: compiled string")]
    [BenchmarkCategory("Complex")]
    public DocumentQueryString Complex_CompiledString()
        => Users.Where(FilterVariants.ComplexString, 20 + ++i % 10, 60, "Alice_1").ToQueryString();
}

/// <summary>
/// End to end on SQLite: the same lookups executed. A primary-key lookup is where translation is the largest share of
/// the call; the paged filter shows how much of it survives once the database does real work.
/// </summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
[CategoriesColumn]
public class CompiledFilterBenchmarks
{
    SqliteDocumentStore store = null!;
    string storePath = null!;
    string[] ids = null!;
    int i;

    [GlobalSetup]
    public async Task GlobalSetup()
    {
        storePath = Path.Combine(Path.GetTempPath(), $"bench_compiled_{Guid.NewGuid():N}.db");
        store = new SqliteDocumentStore(new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider($"Data Source={storePath}")
        });

        var users = Enumerable.Range(0, 1000)
            .Select(n => new BenchmarkUser { Name = $"Alice_{n}", Age = 20 + n % 50, Email = n % 3 == 0 ? null : $"alice{n}@test.com" })
            .ToList();
        await store.BatchInsert(users, BenchmarkJsonContext.Default.BenchmarkUser);
        ids = users.Select(u => u.Id).ToArray();
    }

    [GlobalCleanup]
    public void GlobalCleanup()
    {
        store.Dispose();
        File.Delete(storePath);
    }

    IDocumentQuery<BenchmarkUser> Users => store.Query(BenchmarkJsonContext.Default.BenchmarkUser);

    string NextId() => ids[++i % ids.Length];

    [Benchmark(Baseline = true, Description = "Id lookup: LINQ closure")]
    [BenchmarkCategory("Id")]
    public Task<IReadOnlyList<BenchmarkUser>> Id_Linq()
    {
        var id = NextId();
        return Users.Where(u => u.Id == id).ToList();
    }

    [Benchmark(Description = "Id lookup: compiled LINQ")]
    [BenchmarkCategory("Id")]
    public Task<IReadOnlyList<BenchmarkUser>> Id_CompiledLinq() => Users.Where(FilterVariants.ById, NextId()).ToList();

    [Benchmark(Description = "Id lookup: interpolated string (cached)")]
    [BenchmarkCategory("Id")]
    public Task<IReadOnlyList<BenchmarkUser>> Id_Interpolated()
    {
        var id = NextId();
        return Users.Where($"id == {id}").ToList();
    }

    [Benchmark(Description = "Id lookup: compiled string")]
    [BenchmarkCategory("Id")]
    public Task<IReadOnlyList<BenchmarkUser>> Id_CompiledString() => Users.Where(FilterVariants.ByIdString, NextId()).ToList();

    [Benchmark(Baseline = true, Description = "Paged filter: LINQ closure")]
    [BenchmarkCategory("Complex")]
    public Task<IReadOnlyList<BenchmarkUser>> Complex_Linq()
    {
        var (min, max, prefix) = (20 + ++i % 10, 60, "Alice_1");
        return Users.Where(u => u.Age >= min && u.Age <= max && u.Name.StartsWith(prefix) && u.Email != null).Paginate(0, 10).ToList();
    }

    [Benchmark(Description = "Paged filter: compiled LINQ")]
    [BenchmarkCategory("Complex")]
    public Task<IReadOnlyList<BenchmarkUser>> Complex_CompiledLinq()
        => Users.Where(FilterVariants.Complex, 20 + ++i % 10, 60, "Alice_1").Paginate(0, 10).ToList();

    [Benchmark(Description = "Paged filter: interpolated string (cached)")]
    [BenchmarkCategory("Complex")]
    public Task<IReadOnlyList<BenchmarkUser>> Complex_Interpolated()
    {
        var (min, max, prefix) = (20 + ++i % 10, 60, "Alice_1");
        return Users.Where($"age >= {min} and age <= {max} and startswith(name, {prefix}) and email is not null").Paginate(0, 10).ToList();
    }
}
