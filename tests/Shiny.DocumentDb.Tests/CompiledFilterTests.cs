using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Data.Sqlite;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Sqlite;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// A compiled filter (and the cached string grammar) must translate to exactly the SQL and parameters the same
/// predicate produces as a one-off: the template's lowered IR is bound per call, and every lowering decision that
/// depends on a value — null collapse, string-stored enums, IN expansion, the id-column rewrite, LIKE escaping —
/// has to come out the same as if the value had been captured.
/// </summary>
public class CompiledFilterTests : IDisposable
{
    public enum Level { Low, Normal, High }

    [Flags]
    public enum Perms { None = 0, Read = 1, Write = 2, Admin = 4 }

    public sealed class Doc
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public int Age { get; set; }
        public string? Email { get; set; }
        public Level Level { get; set; }
        public Perms Perms { get; set; }
        public List<string> Tags { get; set; } = [];
        public List<Line> Lines { get; set; } = [];
    }

    public sealed class Line
    {
        public string Sku { get; set; } = "";
        public int Qty { get; set; }
    }

    public sealed record Range(int Min, int Max);

    readonly SqliteConnection holdOpen;
    readonly DocumentStoreOptions options;
    readonly DocumentStore store;

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Test fixture: reflection-configured store.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Test fixture: reflection-configured store.")]
    public CompiledFilterTests()
    {
        var connectionString = $"Data Source=compiled_{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        this.holdOpen = new SqliteConnection(connectionString);
        this.holdOpen.Open();

        this.options = new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider(connectionString),
            TableName = $"t{Guid.NewGuid():N}",
            JsonSerializerOptions = new JsonSerializerOptions
            {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
                // Level is stored by name, exercising the string-stored-enum binding; Perms stays numeric for HasFlag.
                Converters = { new JsonStringEnumConverter<Level>() }
            }
        };
        this.store = new DocumentStore(this.options);
    }

    public void Dispose()
    {
        this.store.Dispose();
        this.holdOpen.Dispose();
    }

    IDocumentQuery<Doc> Q => this.store.Query<Doc>();

    static void Same(IDocumentQuery<Doc> compiled, IDocumentQuery<Doc> oneOff)
    {
        var a = compiled.ToQueryString();
        var b = oneOff.ToQueryString();
        Assert.Equal(b.Sql, a.Sql);
        Assert.Equal(b.Parameters.OrderBy(p => p.Key), a.Parameters.OrderBy(p => p.Key));
    }

    static readonly CompiledFilter<Doc, int> AgeAtLeast = CompiledFilter.Create((Doc d, int a) => d.Age >= a);
    static readonly CompiledFilter<Doc, string?> NameIs = CompiledFilter.Create((Doc d, string? n) => d.Name == n);
    static readonly CompiledFilter<Doc, string?> NameIsNot = CompiledFilter.Create((Doc d, string? n) => d.Name != n);
    static readonly CompiledFilter<Doc, string?> NullFirst = CompiledFilter.Create((Doc d, string? e) => e == d.Email);
    static readonly CompiledFilter<Doc, string> NameContains = CompiledFilter.Create((Doc d, string s) => d.Name.Contains(s));
    static readonly CompiledFilter<Doc, string> NameStartsWith = CompiledFilter.Create((Doc d, string s) => d.Name.StartsWith(s));
    static readonly CompiledFilter<Doc, List<string>> IdIn = CompiledFilter.Create((Doc d, List<string> ids) => ids.Contains(d.Id));
    static readonly CompiledFilter<Doc, int[]> AgeIn = CompiledFilter.Create((Doc d, int[] ages) => ages.Contains(d.Age));
    static readonly CompiledFilter<Doc, string> IdIs = CompiledFilter.Create((Doc d, string id) => d.Id == id);
    static readonly CompiledFilter<Doc, Level> LevelIs = CompiledFilter.Create((Doc d, Level l) => d.Level == l);
    static readonly CompiledFilter<Doc, Level?> LevelIsNullable = CompiledFilter.Create((Doc d, Level? l) => d.Level == l);
    static readonly CompiledFilter<Doc, Perms> HasPerms = CompiledFilter.Create((Doc d, Perms p) => d.Perms.HasFlag(p));
    static readonly CompiledFilter<Doc, string> HasTag = CompiledFilter.Create((Doc d, string t) => d.Tags.Any(x => x == t));
    static readonly CompiledFilter<Doc, int> BigLine = CompiledFilter.Create((Doc d, int q) => d.Lines.Any(l => l.Qty > q));
    static readonly CompiledFilter<Doc, int> TailIs = CompiledFilter.Create((Doc d, int start) => d.Name.Substring(start) == "ce");
    static readonly CompiledFilter<Doc, string> LowerIs = CompiledFilter.Create((Doc d, string n) => d.Name.ToLower() == n.ToLower());
    static readonly CompiledFilter<Doc, Range> InRange = CompiledFilter.Create((Doc d, Range r) => d.Age >= r.Min && d.Age <= r.Max);
    static readonly CompiledFilter<Doc, bool> Toggle = CompiledFilter.Create((Doc d, bool all) => all || d.Age > 40);
    static readonly CompiledFilter<Doc, string, int, Level> Three = CompiledFilter.Create((Doc d, string n, int a, Level l) => (d.Name == n || d.Age > a) && d.Level != l);
    static readonly CompiledFilter<Doc, int> Folded = CompiledFilter.Create((Doc d, int a) => d.Age > a + 1);
    static readonly CompiledFilter<Doc> Constant = CompiledFilter.Create((Doc d) => d.Age > 18 && d.Email != null);

    [Fact]
    public void Compiled_linq_matches_the_one_off_predicate()
    {
        foreach (var a in new[] { 0, 30 })
            Same(Q.Where(AgeAtLeast, a), Q.Where(d => d.Age >= a));

        foreach (var n in new[] { "Alice", null })
        {
            Same(Q.Where(NameIs, n), Q.Where(d => d.Name == n));
            Same(Q.Where(NameIsNot, n), Q.Where(d => d.Name != n));
            Same(Q.Where(NullFirst, n), Q.Where(d => n == d.Email));
        }

        foreach (var s in new[] { "li", "10%", "a_b" })
        {
            Same(Q.Where(NameContains, s), Q.Where(d => d.Name.Contains(s)));
            Same(Q.Where(NameStartsWith, s), Q.Where(d => d.Name.StartsWith(s)));
        }

        foreach (var ids in new List<string>[] { ["a", "b"], ["a"], [] })
            Same(Q.Where(IdIn, ids), Q.Where(d => ids.Contains(d.Id)));
        int[] ages = [20, 30];
        Same(Q.Where(AgeIn, ages), Q.Where(d => ages.Contains(d.Age)));

        var id = "a";
        Same(Q.Where(IdIs, id), Q.Where(d => d.Id == id));

        foreach (var l in new[] { Level.High, Level.Low })
            Same(Q.Where(LevelIs, l), Q.Where(d => d.Level == l));
        foreach (var l in new Level?[] { Level.Normal, null })
            Same(Q.Where(LevelIsNullable, l), Q.Where(d => d.Level == l));

        var p = Perms.Read | Perms.Write;
        Same(Q.Where(HasPerms, p), Q.Where(d => d.Perms.HasFlag(p)));

        var t = "vip";
        Same(Q.Where(HasTag, t), Q.Where(d => d.Tags.Any(x => x == t)));
        var q = 3;
        Same(Q.Where(BigLine, q), Q.Where(d => d.Lines.Any(l => l.Qty > q)));

        var start = 3;
        Same(Q.Where(TailIs, start), Q.Where(d => d.Name.Substring(start) == "ce"));
        var lower = "ALICE";
        Same(Q.Where(LowerIs, lower), Q.Where(d => d.Name.ToLower() == lower.ToLower()));

        var r = new Range(20, 40);
        Same(Q.Where(InRange, r), Q.Where(d => d.Age >= r.Min && d.Age <= r.Max));

        foreach (var all in new[] { true, false })
            Same(Q.Where(Toggle, all), Q.Where(d => all || d.Age > 40));

        var (n3, a3, l3) = ("Bob", 50, Level.Low);
        Same(Q.Where(Three, n3, a3, l3), Q.Where(d => (d.Name == n3 || d.Age > a3) && d.Level != l3));

        Same(Q.Where(Constant), Q.Where(d => d.Age > 18 && d.Email != null));
    }

    [Fact]
    public void Compiled_filter_combines_with_other_clauses_in_order()
    {
        var a = 30;
        Same(
            Q.Where(d => d.Name != "x").Where(AgeAtLeast, a).Where(d => d.Email != null).OrderBy(d => d.Name),
            Q.Where(d => d.Name != "x").Where(d => d.Age >= a).Where(d => d.Email != null).OrderBy(d => d.Name));
    }

    [Fact]
    public void Lowerable_templates_cache_their_ir_and_value_dependent_ones_fall_back()
    {
        var a = 7;
        // Arithmetic between an argument and a literal folds to a constant when lowered one-off, so the template
        // can't keep it as a parameter — it binds by substitution, and still produces the same SQL.
        Same(Q.Where(Folded, a), Q.Where(d => d.Age > a + 1));

        _ = Q.Where(AgeAtLeast, 1).ToQueryString();
        Assert.NotNull(LoweredFor(AgeAtLeast.Core));
        _ = Q.Where(Folded, 1).ToQueryString();
        Assert.Null(LoweredFor(Folded.Core));
    }

    Internal.Query.PredicateNode? LoweredFor(CompiledFilterCore<Doc> core)
    {
        var template = ((LinqCompiledFilter<Doc>)core).Template;
        var options = this.store.JsonSerializerOptions;
        var info = options.GetTypeInfo(typeof(Doc));
        var internals = this.options;
        var context = new Internal.Query.TemplateLoweringContext(
            options, info, internals.FunctionRegistry, internals.ResolveComputedLookup(typeof(Doc)), internals.Mappings.SpatialJsonPathsFor(typeof(Doc)));
        return template.Lowered(context);
    }

    static readonly string Li = new(['l', 'i']);

    [Fact]
    public void Cached_string_filters_match_a_fresh_parse_on_every_call()
    {
        var info = (JsonTypeInfo<Doc>)this.store.JsonSerializerOptions.GetTypeInfo(typeof(Doc));

        // The same interpolated filter, hit repeatedly with different values (and shapes): each call must equal a
        // parse that has never seen the filter before.
        foreach (var (age, name, level) in new[] { (30, "Alice", Level.High), (40, "Bob", Level.Low), (50, "Carol", Level.Normal) })
        {
            Same(
                Q.Where($"age >= {age} and name != {name} and level == {level}"),
                Q.Where(FilterExpressionParser.Parse($"age >= \0" + "0\0 and name != \0" + "1\0 and level == \0" + "2\0", [age, name, level], info)));
        }

        foreach (var email in new[] { "a@x.com", null, "b@x.com" })
        {
            Same(
                Q.Where($"email == {email} or contains(name, {Li})"),
                Q.Where(FilterExpressionParser.Parse("email == \0" + "0\0 or contains(name, \0" + "1\0)", [email, "li"], info)));
        }

        // A value that feeds an IN list can't become a slot — still correct, re-parsed per call.
        foreach (var n in new[] { "Alice", "Bob" })
        {
            Same(
                Q.Where($"name in ({n}, 'Zed')"),
                Q.Where(FilterExpressionParser.Parse("name in (\0" + "0\0, 'Zed')", [n], info)));
        }

        // A repeated value and an empty string can't be told apart by identity — also re-parsed, also correct.
        var same = "Alice";
        Same(Q.Where($"name == {same} or email == {same}"), Q.Where(d => d.Name == same || d.Email == same));
        var empty = "";
        Same(Q.Where($"name == {empty}"), Q.Where(d => d.Name == ""));

        Same(Q.Where("age > 21 and level == 'High'"), Q.Where(FilterExpressionParser.Parse("age > 21 and level == 'High'", info)));
        Same(Q.Where("age > 21 and level == 'High'"), Q.Where(FilterExpressionParser.Parse("age > 21 and level == 'High'", info)));
    }

    [Fact]
    public void String_compiled_filter_matches_the_interpolated_form()
    {
        var filter = CompiledFilter.Create<Doc, int, string>("age >= {0} and (name == {1} or email == {1}) and name != '{0}'");
        foreach (var (a, n) in new[] { (30, "Alice"), (40, "Bob") })
            Same(Q.Where(filter, a, n), Q.Where($"age >= {a} and (name == {n} or email == {n}) and name != '{{0}}'"));
    }

    [Fact]
    public void String_compiled_filter_rejects_an_out_of_range_placeholder()
    {
#pragma warning disable DDB013 // the out-of-range placeholder is the point of the test
        var ex = Assert.Throws<ArgumentException>(() => CompiledFilter.Create<Doc, int>("age >= {1}"));
#pragma warning restore DDB013
        Assert.Contains("{1}", ex.Message);
    }

    [Fact]
    public void Bad_values_fail_the_same_way_on_a_cache_hit()
    {
        var info = (JsonTypeInfo<Doc>)this.store.JsonSerializerOptions.GetTypeInfo(typeof(Doc));
        // Holes must not be constants, or the compiler folds the interpolated string into a plain one.
        var good = "High";
        var bad = "Nope";
        _ = Q.Where($"level == {good}").ToQueryString();

        var fresh = Assert.ThrowsAny<ArgumentException>(() => FilterExpressionParser.Parse("level == \0" + "0\0", [bad], info));
        var cached = Assert.ThrowsAny<ArgumentException>(() => Q.Where($"level == {bad}"));
        Assert.Equal(fresh.Message, cached.Message);
    }

    [Fact]
    public async Task Compiled_filters_return_the_right_documents()
    {
        await this.store.Insert(new Doc { Id = "a", Name = "Alice", Age = 30, Level = Level.High, Perms = Perms.Read | Perms.Write, Tags = ["vip"] });
        await this.store.Insert(new Doc { Id = "b", Name = "Bob", Age = 45, Email = "b@x.com", Level = Level.Low, Perms = Perms.Read });
        await this.store.Insert(new Doc { Id = "c", Name = "Carol", Age = 20, Level = Level.High, Lines = [new Line { Sku = "s", Qty = 5 }] });

        static string[] Ids(IEnumerable<Doc> docs) => docs.Select(d => d.Id).Order().ToArray();

        Assert.Equal(["a", "b"], Ids(await Q.Where(AgeAtLeast, 30).ToList()));
        Assert.Equal(["a", "c"], Ids(await Q.Where(LevelIs, Level.High).ToList()));
        Assert.Equal(["a", "c"], Ids(await Q.Where(NullFirst, null).ToList()));
        Assert.Equal(["a"], Ids(await Q.Where(HasPerms, Perms.Write).ToList()));
        Assert.Equal(["a"], Ids(await Q.Where(HasTag, "vip").ToList()));
        Assert.Equal(["c"], Ids(await Q.Where(BigLine, 3).ToList()));
        Assert.Equal(["b", "c"], Ids(await Q.Where(IdIn, ["b", "c"]).ToList()));
        Assert.Equal(["b"], Ids(await Q.Where(Folded, 40).ToList()));
        Assert.Equal(["a", "b", "c"], Ids(await Q.Where(Toggle, true).ToList()));
        Assert.Equal(["b"], Ids(await Q.Where(Toggle, false).ToList()));

        // Paths that need the expression itself (projection) get the bound predicate.
        var projected = await Q.Where(AgeAtLeast, 40).Project("name").ToList();
        Assert.Equal("Bob", Assert.Single(projected)["name"]!.GetValue<string>());
    }
}
