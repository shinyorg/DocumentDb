using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Data.Sqlite;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.Query;
using Shiny.DocumentDb.Sqlite;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// Regressions for the relational query translator: culture-independent date binding, cursor paging by a
/// string-stored enum, ordering comparisons against null, projection sub-query constants, case-insensitive LIKE,
/// Sql.Min/Max typing, the compiled-filter caches and the group grammar's quoted literals.
/// </summary>
public class QueryTranslationFixTests : IDisposable
{
    public enum Tier { Bronze, Silver, Gold }

    public sealed class Member
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public int Age { get; set; }
        public int? Score { get; set; }
        public Tier Tier { get; set; }
        public DateTime Joined { get; set; }
        public DateTimeOffset Seen { get; set; }
        public List<Badge> Badges { get; set; } = [];
    }

    public sealed class Badge
    {
        public string Title { get; set; } = "";
        public Tier Tier { get; set; }
    }

    public sealed class BadgeCount
    {
        public string Name { get; set; } = "";
        public int Count { get; set; }
        public bool Any { get; set; }
    }

    public sealed class Extremes
    {
        public string? MinName { get; set; }
        public DateTime? MaxJoined { get; set; }
        public int? MaxScore { get; set; }
        public int MaxAge { get; set; }
    }

    readonly SqliteConnection holdOpen;
    readonly DocumentStore store;

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Test fixture: reflection-configured store.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Test fixture: reflection-configured store.")]
    public QueryTranslationFixTests()
    {
        var connectionString = $"Data Source=qtf_{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        this.holdOpen = new SqliteConnection(connectionString);
        this.holdOpen.Open();
        this.store = new DocumentStore(new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider(connectionString),
            TableName = $"t{Guid.NewGuid():N}",
            JsonSerializerOptions = new JsonSerializerOptions
            {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
                Converters = { new JsonStringEnumConverter() }
            }
        });
    }

    public void Dispose()
    {
        this.store.Dispose();
        this.holdOpen.Dispose();
    }

    IDocumentQuery<Member> Q => this.store.Query<Member>();

    JsonTypeInfo<TInfo> Info<TInfo>() => (JsonTypeInfo<TInfo>)this.store.JsonSerializerOptions.GetTypeInfo(typeof(TInfo));

    static string[] Ids(IEnumerable<Member> members) => members.Select(m => m.Id).Order().ToArray();

    async Task SeedAsync()
    {
        await this.store.Insert(new Member
        {
            Id = "m1", Name = "Alice", Age = 30, Score = 10, Tier = Tier.Gold,
            Joined = new DateTime(2024, 1, 15, 10, 30, 0, DateTimeKind.Utc),
            Seen = new DateTimeOffset(2024, 1, 15, 10, 30, 0, TimeSpan.Zero),
            Badges = [new Badge { Title = "a", Tier = Tier.Gold }, new Badge { Title = "b", Tier = Tier.Bronze }]
        });
        await this.store.Insert(new Member
        {
            Id = "m2", Name = "Bob", Age = 40, Score = null, Tier = Tier.Silver,
            Joined = new DateTime(2025, 6, 1, 8, 0, 0, DateTimeKind.Utc),
            Seen = new DateTimeOffset(2025, 6, 1, 8, 0, 0, TimeSpan.Zero),
            Badges = [new Badge { Title = "c", Tier = Tier.Silver }]
        });
        await this.store.Insert(new Member
        {
            Id = "m3", Name = "Carol", Age = 50, Score = 30, Tier = Tier.Bronze,
            Joined = new DateTime(2026, 3, 20, 18, 45, 0, DateTimeKind.Utc),
            Seen = new DateTimeOffset(2026, 3, 20, 18, 45, 0, TimeSpan.Zero),
            Badges = []
        });
    }

    static async Task UnderCulture(string name, Func<Task> body)
    {
        var original = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(name);
        try
        {
            await body();
        }
        finally
        {
            CultureInfo.CurrentCulture = original;
        }
    }

    // ── 1. Dates bind as invariant ISO-8601 whatever the culture ─────

    [Theory]
    [InlineData("th-TH")]
    [InlineData("fi-FI")]
    public async Task DateComparisons_AreCultureIndependent(string culture)
    {
        await this.SeedAsync();
        var since = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var sinceOffset = new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var withFraction = new DateTime(2025, 1, 1, 12, 34, 56, 789, DateTimeKind.Utc);

        await UnderCulture(culture, async () =>
        {
            Assert.Equal(["m2", "m3"], Ids(await Q.Where(m => m.Joined >= since).ToList()));
            Assert.Equal(["m2", "m3"], Ids(await Q.Where(m => m.Seen >= sinceOffset).ToList()));

            var bound = Q.Where(m => m.Joined >= withFraction).ToQueryString().Parameters.Values.OfType<string>().Single(v => v.StartsWith("2025"));
            Assert.Equal("2025-01-01T12:34:56.789Z", bound);
            var boundOffset = Q.Where(m => m.Seen >= sinceOffset).ToQueryString().Parameters.Values.OfType<string>().Single(v => v.StartsWith("2025"));
            Assert.Equal("2025-01-01T00:00:00+00:00", boundOffset);

            // Cursor seeks bind the trailing row's date the same way.
            var seen = new List<string>();
            string? cursor = null;
            var guard = 0;
            do
            {
                var page = await Q.OrderBy(m => m.Joined).ToCursorPage(cursor, 1);
                seen.AddRange(page.Items.Select(m => m.Id));
                cursor = page.NextCursor;
                Assert.True(++guard < 10, "cursor walk did not terminate");
            }
            while (cursor != null);
            Assert.Equal(["m1", "m2", "m3"], seen);
        });
    }

    // ── 2. Cursor paging by a string-stored enum ─────────────────────

    [Fact]
    public async Task CursorPaging_ByStringStoredEnum_VisitsEveryRowOnce()
    {
        var tiers = new[] { Tier.Gold, Tier.Bronze, Tier.Silver };
        for (var i = 0; i < 10; i++)
            await this.store.Insert(new Member { Id = $"m{i:D2}", Name = $"n{i}", Tier = tiers[i % 3] });

        foreach (var descending in new[] { false, true })
        {
            var seen = new List<string>();
            string? cursor = null;
            var guard = 0;
            do
            {
                var query = descending ? Q.OrderByDescending(m => m.Tier) : Q.OrderBy(m => m.Tier);
                var page = await query.ToCursorPage(cursor, 3);
                seen.AddRange(page.Items.Select(m => m.Id));
                cursor = page.NextCursor;
                Assert.True(++guard < 10, "cursor walk did not terminate");
            }
            while (cursor != null);

            Assert.Equal(10, seen.Count);
            Assert.Equal(10, seen.Distinct().Count());
        }
    }

    // ── 3. Ordering comparisons against null are false ───────────────

    static readonly CompiledFilter<Member, int?> AgeAbove = CompiledFilter.Create((Member m, int? min) => m.Age > min);
    static readonly CompiledFilter<Member, int?> AgeAtMost = CompiledFilter.Create((Member m, int? max) => m.Age <= max);

    [Fact]
    public async Task OrderingComparison_AgainstNull_MatchesNothing()
    {
        await this.SeedAsync();
        int? none = null;

        Assert.Empty(await Q.Where(m => m.Age > none).ToList());
        Assert.Empty(await Q.Where(m => m.Age <= none).ToList());
        Assert.Empty(await Q.Where(m => m.Score >= none).ToList());
        Assert.Equal(["m1", "m2", "m3"], Ids(await Q.Where(m => !(m.Age > none)).ToList()));
        // Equality against null is still a null test.
        Assert.Equal(["m2"], Ids(await Q.Where(m => m.Score == none).ToList()));

        Assert.Empty(await Q.Where(AgeAbove, null).ToList());
        Assert.Empty(await Q.Where(AgeAtMost, null).ToList());
        Assert.Equal(["m2", "m3"], Ids(await Q.Where(AgeAbove, 35).ToList()));
        Assert.Equal(["m1"], Ids(await Q.Where(AgeAtMost, 35).ToList()));
    }

    // ── 4. Projection sub-queries bind string-stored enums by name ───

    [Fact]
    public async Task Projection_SubQuery_BindsStringStoredEnumByName()
    {
        await this.SeedAsync();
        var gold = Tier.Gold;

        var rows = await Q
            .OrderBy(m => m.Name)
            .Select(m => new BadgeCount
            {
                Name = m.Name,
                Count = m.Badges.Count(b => b.Tier == Tier.Gold || b.Tier == Tier.Silver),
                Any = m.Badges.Any(b => b.Tier == gold)
            }, Info<BadgeCount>())
            .ToList();

        Assert.Equal([1, 1, 0], rows.Select(r => r.Count));
        Assert.Equal([true, false, false], rows.Select(r => r.Any));
    }

    // ── 5. A char argument is LIKE-escaped ───────────────────────────

    [Fact]
    public async Task CharContains_IsLikeEscaped()
    {
        await this.SeedAsync();
        await this.store.Insert(new Member { Id = "pct", Name = "100%" });

        Assert.Equal(["pct"], Ids(await Q.Where(m => m.Name.Contains('%')).ToList()));
        Assert.Empty(await Q.Where(m => m.Name.StartsWith('_')).ToList());
    }

    // ── 10. StringComparison is honored, not dropped ─────────────────

    static readonly CompiledFilter<Member, string> NameHasIgnoreCase = CompiledFilter.Create((Member m, string s) => m.Name.Contains(s, StringComparison.OrdinalIgnoreCase));

    [Fact]
    public async Task StringComparison_IgnoreCase_LowersBothSides()
    {
        await this.SeedAsync();

        var sql = Q.Where(m => m.Name.Contains("ALI", StringComparison.OrdinalIgnoreCase)).ToQueryString();
        Assert.Contains("lower(", sql.Sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("ali", sql.Parameters.Values.OfType<string>());

        Assert.Equal(["m1"], Ids(await Q.Where(m => m.Name.Contains("ALI", StringComparison.OrdinalIgnoreCase)).ToList()));
        Assert.Equal(["m3"], Ids(await Q.Where(m => m.Name.StartsWith("CA", StringComparison.InvariantCultureIgnoreCase)).ToList()));
        Assert.Equal(["m2"], Ids(await Q.Where(m => m.Name.EndsWith("OB", true, CultureInfo.InvariantCulture)).ToList()));
        Assert.Equal(["m1"], Ids(await Q.Where(NameHasIgnoreCase, "LIC").ToList()));

        // Case-sensitive comparisons keep the plain LIKE.
        var ordinal = Q.Where(m => m.Name.Contains("Ali", StringComparison.Ordinal)).ToQueryString();
        Assert.DoesNotContain("lower(", ordinal.Sql, StringComparison.OrdinalIgnoreCase);

        // A comparison that isn't a constant can't be translated — rejected instead of silently dropped.
        await Assert.ThrowsAsync<NotSupportedException>(() => Q.Where(m => m.Name.Contains("a", (StringComparison)m.Age)).ToList());
    }

    // ── 7. Sql.Min / Sql.Max keep their type and their NULL ──────────

    [Fact]
    public async Task SqlMinMax_AreTyped_AndNullOverNoRows()
    {
        await this.SeedAsync();

        var rows = await Q
            .Select(m => new Extremes
            {
                MinName = Sql.Min(m.Name),
                MaxJoined = Sql.Max(m.Joined),
                MaxScore = Sql.Max(m.Score),
                MaxAge = Sql.Max(m.Age)
            }, Info<Extremes>())
            .ToList();
        var r = Assert.Single(rows);
        Assert.Equal("Alice", r.MinName);
        Assert.Equal(new DateTime(2026, 3, 20, 18, 45, 0, DateTimeKind.Utc), r.MaxJoined!.Value.ToUniversalTime());
        Assert.Equal(30, r.MaxScore);
        Assert.Equal(50, r.MaxAge);

        var empty = Assert.Single(await Q
            .Where(m => m.Age > 1000)
            .Select(m => new Extremes
            {
                MinName = Sql.Min(m.Name),
                MaxJoined = Sql.Max(m.Joined),
                MaxScore = Sql.Max(m.Score),
                MaxAge = Sql.Max(m.Age)
            }, Info<Extremes>())
            .ToList());
        Assert.Null(empty.MinName);
        Assert.Null(empty.MaxJoined);
        Assert.Null(empty.MaxScore);
        Assert.Equal(0, empty.MaxAge); // a non-nullable result has no way to carry NULL
    }

    // ── 8. The lowered-IR cache doesn't pin stores ───────────────────

    static readonly CompiledFilter<Member, int> AgeAtLeast = CompiledFilter.Create((Member m, int a) => m.Age >= a);

    [Fact]
    public void LoweredIrCache_IsBoundedPerOptions_AndReleasesDeadStores()
    {
        var template = ((LinqCompiledFilter<Member>)AgeAtLeast.Core).Template;
        var options = this.store.JsonSerializerOptions;
        var info = options.GetTypeInfo(typeof(Member));

        // Many distinct store contexts sharing one options instance stay bounded.
        for (var i = 0; i < 100; i++)
            Assert.NotNull(template.Lowered(new TemplateLoweringContext(options, info, null, null, new HashSet<string>())));
        Assert.InRange(template.LoweredContextCount(options), 1, 32);

        // A store's options (and so its entry) can be collected even though the static filter lives on.
        var weak = LowerAgainstThrowawayOptions(template);
        for (var i = 0; i < 5 && weak.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }
        Assert.False(weak.IsAlive);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Test fixture: reflection resolver.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Test fixture: reflection resolver.")]
    static WeakReference LowerAgainstThrowawayOptions(FilterTemplate<Member> template)
    {
        var options = new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() };
        Assert.NotNull(template.Lowered(new TemplateLoweringContext(options, options.GetTypeInfo(typeof(Member)), null, null, null)));
        return new WeakReference(options);
    }

    // ── 9. The string parse cache isn't poisoned by argument values ──

    [Fact]
    public async Task StringFilterCache_EmptyStringArgument_DoesNotPoisonTheShape()
    {
        await this.SeedAsync();
        // A filter text unique to this test so the shared static cache can't already hold it.
        var marker = Guid.NewGuid().ToString("N");
        var filter = CompiledFilter.Create<Member, string>($"name == {{0}} or name == '{marker}'");

        Assert.Empty(await Q.Where(filter, "").ToList());
        Assert.Equal(["m1"], Ids(await Q.Where(filter, "Alice").ToList()));

        var format = ((StringCompiledFilter<Member>)filter.Core).Format;
        Assert.True(FilterTemplateCache.IsTemplated(format, ["Alice"], DocumentQueryExtensions.ResolveTypeInfo(Q, null), DocumentQueryExtensions.ResolveComputed(Q)));
    }

    static readonly CompiledFilter<Member, int> AgeExactly = CompiledFilter.Create<Member, int>("age >= {0} and age <= {0}");

    [Fact]
    public async Task StringCompiledFilter_SamePlaceholderTwice_IsCorrectAndCached()
    {
        await this.SeedAsync();

        Assert.Equal(["m2"], Ids(await Q.Where(AgeExactly, 40).ToList()));
        Assert.Equal(["m3"], Ids(await Q.Where(AgeExactly, 50).ToList()));
        Assert.Empty(await Q.Where(AgeExactly, 45).ToList());

        var format = ((StringCompiledFilter<Member>)AgeExactly.Core).Format;
        Assert.True(FilterTemplateCache.IsTemplated(format, [40, 40], DocumentQueryExtensions.ResolveTypeInfo(Q, null), DocumentQueryExtensions.ResolveComputed(Q)));
    }

    // ── 11. The group grammar's '' escape ────────────────────────────

    [Fact]
    public async Task GroupGrammar_DoubledQuote_IsAnEscapedQuote()
    {
        await this.store.Insert(new Member { Id = "o1", Name = "O'Brien", Age = 1 });
        await this.store.Insert(new Member { Id = "o2", Name = "O'Brien", Age = 2 });
        await this.store.Insert(new Member { Id = "o3", Name = "Smith", Age = 3 });

        var rows = await Q
            .GroupBy("name")
            .Having("name == 'O''Brien'")
            .Project("name, count() as count")
            .ToList();

        var row = Assert.Single(rows);
        Assert.Equal("O'Brien", (string)row["name"]!);
        Assert.Equal(2, (int)row["count"]!);
    }
}
