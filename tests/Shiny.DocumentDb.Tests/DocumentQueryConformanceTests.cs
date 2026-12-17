using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// The <see cref="IDocumentQuery{T}"/> contract, asserted identically on every provider. This is the net under
/// the shared-query-surface refactor: whatever a provider pushes down and whatever it evaluates client-side, the
/// observable behavior here must not move.
/// </summary>
public abstract class DocumentQueryConformanceTestsBase(IDocumentStoreFixture fixture)
{
    protected readonly IDocumentStoreFixture Fixture = fixture;

    async Task<IDocumentStore> Seeded()
    {
        var store = this.Fixture.CreateStore($"t{Guid.NewGuid():N}");
        await store.Insert(new User { Id = "u1", Name = "Alice", Age = 30, Email = "a@x.com" });
        await store.Insert(new User { Id = "u2", Name = "Bob", Age = 40, Email = "b@x.com" });
        await store.Insert(new User { Id = "u3", Name = "Carol", Age = 50, Email = null });
        await store.Insert(new User { Id = "u4", Name = "Dave", Age = 20, Email = "d@x.com" });
        return store;
    }

    // ── Compiled filters & the string parse cache ───────────────────────
    // A compiled filter lowers once and rebinds per call on relational stores, and substitutes its values on every
    // other provider — either way each application must see its own values, never a previous call's.

    static readonly CompiledFilter<User, int> AgeAtLeast = CompiledFilter.Create((User u, int min) => u.Age >= min);
    static readonly CompiledFilter<User, int, int> AgeBetween = CompiledFilter.Create((User u, int min, int max) => u.Age >= min && u.Age <= max);
    static readonly CompiledFilter<User, string?> EmailIs = CompiledFilter.Create((User u, string? email) => u.Email == email);
    static readonly CompiledFilter<User, string?> EmailIsNot = CompiledFilter.Create((User u, string? email) => u.Email != email);
    static readonly CompiledFilter<User, List<string>> NameIn = CompiledFilter.Create((User u, List<string> names) => names.Contains(u.Name));
    static readonly CompiledFilter<User, AgeRange> AgeInRange = CompiledFilter.Create((User u, AgeRange r) => u.Age >= r.Min && u.Age <= r.Max);
    static readonly CompiledFilter<User, int, string> StringAgeAndName = CompiledFilter.Create<User, int, string>("age >= {0} and name != {1}");

    public sealed record AgeRange(int Min, int Max);

    static string[] Ids(IEnumerable<User> users) => users.Select(u => u.Id).Order().ToArray();

    [Fact]
    public async Task CompiledFilter_RebindsEachCall()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal(["u2", "u3"], Ids(await store.Query<User>().Where(AgeAtLeast, 40).ToList()));
        Assert.Equal(["u1", "u2", "u3"], Ids(await store.Query<User>().Where(AgeAtLeast, 30).ToList()));
        Assert.Equal(["u1", "u2"], Ids(await store.Query<User>().Where(AgeBetween, 25, 45).ToList()));
        Assert.Equal(["u2"], Ids(await store.Query<User>().Where(AgeInRange, new AgeRange(35, 45)).ToList()));
    }

    [Fact]
    public async Task CompiledFilter_NullArgumentCollapsesToNullTest()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal(["u3"], Ids(await store.Query<User>().Where(EmailIs, null).ToList()));
        Assert.Equal(["u1"], Ids(await store.Query<User>().Where(EmailIs, "a@x.com").ToList()));
        Assert.Equal(["u1", "u2", "u4"], Ids(await store.Query<User>().Where(EmailIsNot, null).ToList()));
        Assert.Equal(["u2", "u3", "u4"], Ids(await store.Query<User>().Where(EmailIsNot, "a@x.com").ToList()));
    }

    [Fact]
    public async Task CompiledFilter_CollectionArgumentIsAnInSet()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal(["u1", "u4"], Ids(await store.Query<User>().Where(NameIn, ["Alice", "Dave"]).ToList()));
        Assert.Equal(["u2"], Ids(await store.Query<User>().Where(NameIn, ["Bob"]).ToList()));
        Assert.Empty(await store.Query<User>().Where(NameIn, []).ToList());
    }

    [Fact]
    public async Task CompiledFilter_ComposesWithBuilderAndTerminals()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var page = await store.Query<User>()
            .Where(AgeAtLeast, 30)
            .Where(x => x.Name != "Bob")
            .OrderByDescending(x => x.Age)
            .Paginate(0, 1)
            .ToList();
        Assert.Equal("u3", Assert.Single(page).Id);
        Assert.Equal(3, await store.Query<User>().Where(AgeAtLeast, 30).Count());
        Assert.True(await store.Query<User>().Where(AgeAtLeast, 50).Any());
        Assert.False(await store.Query<User>().Where(AgeAtLeast, 51).Any());
    }

    [Fact]
    public async Task CompiledFilter_StringForm_RebindsEachCall()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal(["u2", "u3"], Ids(await store.Query<User>().Where(StringAgeAndName, 30, "Alice").ToList()));
        Assert.Equal(["u1", "u3", "u4"], Ids(await store.Query<User>().Where(StringAgeAndName, 20, "Bob").ToList()));
    }

    [Fact]
    public async Task InterpolatedWhere_ReusedFilterSeesNewValues()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        foreach (var (min, expected) in new[] { (40, new[] { "u2", "u3" }), (20, new[] { "u1", "u2", "u3", "u4" }), (50, new[] { "u3" }) })
            Assert.Equal(expected, Ids(await store.Query<User>().Where($"age >= {min}").ToList()));

        string? email = null;
        Assert.Equal(["u3"], Ids(await store.Query<User>().Where($"email == {email}").ToList()));
        email = "b@x.com";
        Assert.Equal(["u2"], Ids(await store.Query<User>().Where($"email == {email}").ToList()));
    }

    // ── Builder semantics ───────────────────────────────────────────────

    [Fact]
    public async Task Builder_IsImmutable_SourceQueryUnaffectedByDerivedCalls()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var all = store.Query<User>();
        var filtered = all.Where(x => x.Age >= 40);
        var paged = all.Paginate(0, 1);
        var ordered = all.OrderByDescending(x => x.Age);

        // Every builder call returns a new query; the source must still see everything, unordered and unpaged.
        Assert.Equal(4, await all.Count());
        Assert.Equal(2, await filtered.Count());
        Assert.Single(await paged.ToList());
        Assert.Equal(4, (await ordered.ToList()).Count);
    }

    // C# 14 binds array.Contains(x) to MemoryExtensions.Contains over an implicit span conversion — the translator
    // and the in-memory interpreter must both see through it to the array.
    [Fact]
    public async Task Where_ArrayContains_MatchesLikeAList()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        string[] names = ["Alice", "Carol"];
        int[] ages = [20, 40];

        var byName = await store.Query<User>().Where(x => names.Contains(x.Name)).ToList();
        Assert.Equal(["u1", "u3"], byName.Select(u => u.Id).Order().ToArray());

        var byAge = await store.Query<User>().Where(x => ages.Contains(x.Age)).ToList();
        Assert.Equal(["u2", "u4"], byAge.Select(u => u.Id).Order().ToArray());

        var notByAge = await store.Query<User>().Where(x => !ages.Contains(x.Age)).ToList();
        Assert.Equal(["u1", "u3"], notByAge.Select(u => u.Id).Order().ToArray());
    }

    // A member of a value (string.Length) is a computation, not a stored field — a provider that pushes simple
    // comparisons down must not turn it into a "name.Length" path that matches nothing.
    [Fact]
    public async Task Where_OnAValuesMember_IsNotAFieldPath()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var fiveLetters = await store.Query<User>().Where(x => x.Name.Length == 5).ToList();

        Assert.Equal(["u1", "u3"], fiveLetters.Select(u => u.Id).Order().ToArray());
    }

    [Fact]
    public void ToQueryString_AsTheFirstOperation_DoesNotThrowForOptionsState()
    {
        var store = this.Fixture.CreateStore($"t{Guid.NewGuid():N}");
        using var _ = (IDisposable)store;

        try
        {
            Assert.False(string.IsNullOrWhiteSpace(store.Query<User>().Where(x => x.Age > 30).ToQueryString().Sql));
        }
        catch (NotSupportedException ex) when (!ex.Message.Contains("TypeInfoResolver", StringComparison.Ordinal))
        {
            // Providers with no query text (LiteDB, IndexedDB) throw by design — only a resolver failure is a bug.
        }
    }

    static async Task<List<string>> AllPages(IDocumentQuery<User> query, int take)
    {
        var ids = new List<string>();
        string? cursor = null;
        do
        {
            var page = await query.ToCursorPage(cursor, take);
            ids.AddRange(page.Items.Select(u => u.Id));
            cursor = page.NextCursor;
        }
        while (cursor != null);
        return ids;
    }

    [Fact]
    public async Task CursorPages_HonourRangePredicates()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        // Ages 30, 40, 50 match; paging two at a time must never surface Dave (20) or lose anyone.
        var ids = await AllPages(store.Query<User>().Where(x => x.Age >= 30).OrderBy(x => x.Age), 2);

        Assert.Equal(["u1", "u2", "u3"], ids);
    }

    [Fact]
    public async Task CursorPages_HonourGlobalQueryFilters()
    {
        var store = this.Fixture.CreateStoreWithFilter<User>($"t{Guid.NewGuid():N}", x => x.Age < 45);
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "u1", Name = "Alice", Age = 30 });
        await store.Insert(new User { Id = "u2", Name = "Bob", Age = 40 });
        await store.Insert(new User { Id = "u3", Name = "Carol", Age = 50 });
        await store.Insert(new User { Id = "u4", Name = "Dave", Age = 20 });

        var ids = await AllPages(store.Query<User>().OrderBy(x => x.Age), 2);

        Assert.Equal(["u4", "u1", "u2"], ids);
    }

    [Fact]
    public async Task Where_Composes_WithAnd()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var results = await store.Query<User>().Where(x => x.Age >= 30).Where(x => x.Age < 50).ToList();

        Assert.Equal(2, results.Count);
        Assert.All(results, u => Assert.InRange(u.Age, 30, 49));
    }

    [Fact]
    public async Task OrderBy_Then_Paginate_AppliesInThatOrder()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var page = await store.Query<User>().OrderBy(x => x.Age).Paginate(1, 2).ToList();

        // Ages ascending are 20, 30, 40, 50 — skip 1, take 2.
        Assert.Equal(new[] { 30, 40 }, page.Select(u => u.Age).ToArray());
    }

    [Fact]
    public async Task OrderByDescending_Sorts()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var all = await store.Query<User>().OrderByDescending(x => x.Age).ToList();

        Assert.Equal(new[] { 50, 40, 30, 20 }, all.Select(u => u.Age).ToArray());
    }

    [Fact]
    public async Task Where_And_OrderBy_And_Paginate_Compose()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var results = await store.Query<User>()
            .Where(x => x.Age >= 30)
            .OrderByDescending(x => x.Age)
            .Paginate(0, 2)
            .ToList();

        Assert.Equal(new[] { 50, 40 }, results.Select(u => u.Age).ToArray());
    }

    // ── Terminals ───────────────────────────────────────────────────────

    [Fact]
    public async Task Count_And_Any_RespectPredicates()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal(4, await store.Query<User>().Count());
        Assert.Equal(2, await store.Query<User>().Where(x => x.Age >= 40).Count());
        Assert.True(await store.Query<User>().Where(x => x.Age >= 40).Any());
        Assert.False(await store.Query<User>().Where(x => x.Age > 500).Any());
    }

    [Fact]
    public async Task ToAsyncEnumerable_StreamsTheSameRows()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var streamed = new List<User>();
        await foreach (var u in store.Query<User>().Where(x => x.Age >= 30).ToAsyncEnumerable())
            streamed.Add(u);

        Assert.Equal(3, streamed.Count);
    }

    [Fact]
    public async Task Aggregates_MatchTheFilteredSet()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var q = store.Query<User>().Where(x => x.Age >= 30);

        Assert.Equal(50, await q.Max(x => x.Age));
        Assert.Equal(30, await q.Min(x => x.Age));
        Assert.Equal(120, await q.Sum(x => x.Age));
        Assert.Equal(40d, await q.Average(x => x.Age), 3);
    }

    [Fact]
    public async Task Select_Projects()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        // The relational providers translate the projection into SQL and so need the result JsonTypeInfo to
        // materialize the rows; the client-side providers just run the compiled selector and ignore it.
        var names = await store.Query<User>()
            .Where(x => x.Age >= 40)
            .OrderBy(x => x.Age)
            .Select(x => new UserSummary { Name = x.Name, Email = x.Email }, TestJsonContext.Default.UserSummary)
            .ToList();

        Assert.Equal(new[] { "Bob", "Carol" }, names.Select(n => n.Name).ToArray());
    }

    [Fact]
    public async Task Select_RejectsFurtherComposition()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var projected = store.Query<User>().Select(x => new UserSummary { Name = x.Name }, TestJsonContext.Default.UserSummary);

        Assert.Throws<NotSupportedException>(() => projected.Where(x => x.Name == "Alice"));
        Assert.Throws<NotSupportedException>(() => projected.OrderBy(x => x.Name));
        Assert.Throws<NotSupportedException>(() => projected.Paginate(0, 1));
        Assert.Throws<NotSupportedException>(() => projected.IgnoreQueryFilters());
    }

    // ── Single-row terminals ────────────────────────────────────────────

    [Fact]
    public async Task FirstOrDefault_HonorsOrderingAndReturnsNullWhenNothingMatches()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var youngest = await store.Query<User>().OrderBy(x => x.Age).FirstOrDefault();
        Assert.Equal("Dave", youngest!.Name);

        var oldest = await store.Query<User>().OrderByDescending(x => x.Age).FirstOrDefault();
        Assert.Equal("Carol", oldest!.Name);

        Assert.Null(await store.Query<User>().Where(x => x.Age > 100).FirstOrDefault());
    }

    [Fact]
    public async Task First_ThrowsWhenNothingMatches()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal("Dave", (await store.Query<User>().OrderBy(x => x.Age).First()).Name);
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.Query<User>().Where(x => x.Age > 100).First());
    }

    [Fact]
    public async Task First_TakesTheFirstRowOfThePaginateWindow()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        // Ordered by age: Dave(20), Alice(30), Bob(40), Carol(50) — the window starts at Alice.
        var first = await store.Query<User>().OrderBy(x => x.Age).Paginate(1, 2).First();

        Assert.Equal("Alice", first.Name);
    }

    [Fact]
    public async Task Single_ThrowsWhenMoreThanOneMatches()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal("Alice", (await store.Query<User>().Where(x => x.Age == 30).Single()).Name);
        Assert.Null(await store.Query<User>().Where(x => x.Age > 100).SingleOrDefault());
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.Query<User>().Where(x => x.Age >= 40).Single());
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.Query<User>().Where(x => x.Age >= 40).SingleOrDefault());
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.Query<User>().Where(x => x.Age > 100).Single());
    }

    [Fact]
    public async Task SingleRowTerminals_AcceptAPredicate()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal("Bob", (await store.Query<User>().First(x => x.Age == 40)).Name);
        Assert.Equal("Bob", (await store.Query<User>().FirstOrDefault(x => x.Age == 40))!.Name);
        Assert.Equal("Bob", (await store.Query<User>().Single(x => x.Age == 40)).Name);
        Assert.Equal("Bob", (await store.Query<User>().SingleOrDefault(x => x.Age == 40))!.Name);
        Assert.Null(await store.Query<User>().FirstOrDefault(x => x.Age > 100));
    }

    // ── Set-based writes ────────────────────────────────────────────────

    [Fact]
    public async Task ExecuteUpdate_Builder_SetsEveryPropertyOnTheMatchedSet()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var affected = await store.Query<User>()
            .Where(x => x.Age >= 40)
            .ExecuteUpdate(b => b
                .Set(x => x.Name, "Renamed")
                .Set(x => x.Age, 41)
                .Set(x => x.Email, null));

        Assert.Equal(2, affected);

        var updated = await store.Query<User>().Where(x => x.Name == "Renamed").ToList();
        Assert.Equal(2, updated.Count);
        Assert.All(updated, u =>
        {
            Assert.Equal(41, u.Age);
            Assert.Null(u.Email);
        });

        // The unmatched documents are untouched.
        Assert.Equal(30, (await store.Query<User>().Single(x => x.Id == "u1")).Age);
    }

    [Fact]
    public async Task ExecuteUpdate_Builder_RejectsEmptyAndDuplicateAssignments()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        await Assert.ThrowsAsync<ArgumentException>(() => store.Query<User>().ExecuteUpdate(_ => { }));
        await Assert.ThrowsAsync<ArgumentException>(() => store.Query<User>()
            .ExecuteUpdate(b => b.Set(x => x.Name, "a").Set(x => x.Name, "b")));
    }

    [Fact]
    public async Task ExecuteUpdate_AffectsOnlyTheMatchedSet()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var affected = await store.Query<User>().Where(x => x.Age >= 40).ExecuteUpdate(x => x.Name, "Renamed");

        Assert.Equal(2, affected);
        var renamed = await store.Query<User>().Where(x => x.Name == "Renamed").Count();
        Assert.Equal(2, renamed);
    }

    // An updated value must land in the document exactly as an insert of the same value would have written it,
    // under the store's own enum handling — numeric by default, the member name with a JsonStringEnumConverter.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ExecuteUpdate_And_SetProperty_WriteEnumsAndCharsLikeAnInsert(bool stringEnums)
    {
        var store = stringEnums
            ? this.Fixture.CreateStore($"t{Guid.NewGuid():N}", o => o.EnsureSerializerOptions().Converters.Add(new JsonStringEnumConverter()))
            : this.Fixture.CreateStore($"t{Guid.NewGuid():N}");
        using var _ = (IDisposable)store;

        await store.Insert(new UpdateScalars { Id = "inserted", Level = Priority.High, Grade = 'q' });
        await store.Insert(new UpdateScalars { Id = "bulk", Level = Priority.Low, Grade = 'x' });
        await store.Insert(new UpdateScalars { Id = "single", Level = Priority.Low, Grade = 'x' });

        var affected = await store.Query<UpdateScalars>()
            .Where(x => x.Id == "bulk")
            .ExecuteUpdate(b => b.Set(x => x.Level, Priority.High).Set(x => x.Grade, 'q'));
        Assert.Equal(1, affected);
        Assert.True(await store.SetProperty<UpdateScalars>("single", x => x.Level, Priority.High));
        Assert.True(await store.SetProperty<UpdateScalars>("single", x => x.Grade, 'q'));

        var docs = (await store.Query<UpdateScalars>().ToJsonList()).ToDictionary(d => (string)d["id"]!);
        foreach (var id in new[] { "bulk", "single" })
        {
            Assert.True(JsonNode.DeepEquals(docs["inserted"]["level"], docs[id]["level"]), $"{id}: level {docs[id]["level"]?.ToJsonString()}");
            Assert.True(JsonNode.DeepEquals(docs["inserted"]["grade"], docs[id]["grade"]), $"{id}: grade {docs[id]["grade"]?.ToJsonString()}");

            var typed = await store.Get<UpdateScalars>(id);
            Assert.Equal(Priority.High, typed!.Level);
            Assert.Equal('q', typed.Grade);
        }
    }

    [Fact]
    public async Task ExecuteDelete_DeletesOnlyTheMatchedSet()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var affected = await store.Query<User>().Where(x => x.Age >= 40).ExecuteDelete();

        Assert.Equal(2, affected);
        Assert.Equal(2, await store.Query<User>().Count());
    }

    // ── Query filters interact correctly with everything above ──────────

    [Fact]
    public async Task Filters_ApplyToTerminalsAndSetBasedWrites()
    {
        using var owner = (IDisposable)this.Fixture.CreateStore(
            $"t{Guid.NewGuid():N}", o => o.ConfigureDocument<User>(cfg => cfg.AddQueryFilter("adults", u => u.Age >= 18)));
        var store = (IDocumentStore)owner;

        await store.Insert(new User { Id = "kid", Name = "K", Age = 10 });
        await store.Insert(new User { Id = "a1", Name = "A", Age = 30 });
        await store.Insert(new User { Id = "a2", Name = "B", Age = 40 });

        Assert.Equal(2, await store.Query<User>().Count());
        Assert.Equal(3, await store.Query<User>().IgnoreQueryFilters().Count());
        Assert.Equal(3, await store.Query<User>().IgnoreQueryFilters("adults").Count());
        Assert.Equal(30, await store.Query<User>().Min(x => x.Age));

        // The single-row terminals see the filtered set too — the 10-year-old is not the first by age.
        Assert.Equal(30, (await store.Query<User>().OrderBy(x => x.Age).First()).Age);
        Assert.Equal(10, (await store.Query<User>().IgnoreQueryFilters().OrderBy(x => x.Age).First()).Age);
        Assert.Null(await store.Query<User>().FirstOrDefault(x => x.Age == 10));

        // A filtered set-based delete must not reach the filtered-out document.
        Assert.Equal(2, await store.Query<User>().ExecuteDelete());
        Assert.Equal(1, await store.Query<User>().IgnoreQueryFilters().Count());
    }

    // ── Raw JSON terminals ──────────────────────────────────────────────
    // The whole point of the JSON lane is that it is the same query — so every assertion here is "identical to
    // the typed twin", not "returns something JSON-shaped".

    // Providers disagree on naming policy, and the lane deliberately hands back whatever the store persisted;
    // reading it back case-insensitively compares the documents rather than one fixture's casing.
    static readonly JsonSerializerOptions ReadBack = new() { PropertyNameCaseInsensitive = true };

    static User AsUser(JsonObject json) => json.Deserialize<User>(ReadBack)!;
    static User AsUser(string raw) => JsonSerializer.Deserialize<User>(raw, ReadBack)!;

    static void AssertSame(IReadOnlyList<User> expected, IReadOnlyList<User> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.Equal(expected[i].Id, actual[i].Id);
            Assert.Equal(expected[i].Name, actual[i].Name);
            Assert.Equal(expected[i].Age, actual[i].Age);
            Assert.Equal(expected[i].Email, actual[i].Email);
        }
    }

    [Fact]
    public async Task ToJsonList_MatchesTypedToList_IncludingWhereOrderByAndPaginate()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        IDocumentQuery<User> Build() => store.Query<User>().Where(x => x.Age >= 30).OrderByDescending(x => x.Age);

        AssertSame(await Build().ToList(), (await Build().ToJsonList()).Select(AsUser).ToList());

        // The paging window is the query's, not the lane's.
        AssertSame(
            await Build().Paginate(1, 2).ToList(),
            (await Build().Paginate(1, 2).ToJsonList()).Select(AsUser).ToList());
    }

    [Fact]
    public async Task ToJsonAsyncEnumerable_StreamsTheSameSetInTheSameOrder()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var streamed = new List<User>();
        await foreach (var json in store.Query<User>().OrderBy(x => x.Age).ToJsonAsyncEnumerable())
            streamed.Add(AsUser(json));

        AssertSame(await store.Query<User>().OrderBy(x => x.Age).ToList(), streamed);
    }

    [Fact]
    public async Task FirstJson_MatchesTypedFirst_AndThrowsOnEmpty()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var typed = await store.Query<User>().OrderBy(x => x.Age).First();
        Assert.Equal(typed.Id, AsUser(await store.Query<User>().OrderBy(x => x.Age).FirstJson()).Id);

        Assert.Null(await store.Query<User>().Where(x => x.Age == 999).FirstOrDefaultJson());
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => store.Query<User>().Where(x => x.Age == 999).FirstJson());
    }

    [Fact]
    public async Task SingleJson_MatchesTypedSingle_AndThrowsOnMoreThanOne()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        Assert.Equal("u1", AsUser(await store.Query<User>().Where(x => x.Age == 30).SingleJson()).Id);
        Assert.Null(await store.Query<User>().Where(x => x.Age == 999).SingleOrDefaultJson());
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => store.Query<User>().Where(x => x.Age >= 30).SingleOrDefaultJson());
    }

    [Fact]
    public async Task FirstOrDefaultRawJson_ReturnsTheStoredBody()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var raw = await store.Query<User>().Where(x => x.Id == "u2").FirstOrDefaultRawJson();

        Assert.NotNull(raw);
        var parsed = AsUser(raw!);
        Assert.Equal("Bob", parsed.Name);
        Assert.Equal(40, parsed.Age);

        Assert.Null(await store.Query<User>().Where(x => x.Age == 999).FirstOrDefaultRawJson());
    }

    [Fact]
    public async Task WriteJsonArrayTo_WritesTheMatchedSetAsOneArray()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        using var stream = new MemoryStream();
        var count = await store.Query<User>().Where(x => x.Age >= 30).OrderBy(x => x.Age).WriteJsonArrayTo(stream);

        Assert.Equal(3, count);
        var array = JsonNode.Parse(stream.ToArray())!.AsArray();
        Assert.Equal(3, array.Count);
        Assert.Equal([30, 40, 50], array.Select(n => AsUser(n!.AsObject()).Age).ToArray());
    }

    [Fact]
    public async Task WriteJsonArrayTo_WritesAnEmptyArrayWhenNothingMatches()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        using var stream = new MemoryStream();
        var count = await store.Query<User>().Where(x => x.Age == 999).WriteJsonArrayTo(stream);

        Assert.Equal(0, count);
        Assert.Equal("[]", System.Text.Encoding.UTF8.GetString(stream.ToArray()));
    }

    [Fact]
    public async Task RawJsonRows_HonorsMaxRowsWithoutLosingTheQuerysOwnWindow()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        var query = store.Query<User>().OrderBy(x => x.Age);

        var capped = new List<string>();
        await foreach (var raw in query.RawJsonRows(2))
            capped.Add(raw);
        Assert.Equal([20, 30], capped.Select(r => AsUser(r).Age).ToArray());

        // A narrower Paginate window wins over the cap, and the skip is preserved.
        var windowed = new List<string>();
        await foreach (var raw in query.Paginate(1, 1).RawJsonRows(5))
            windowed.Add(raw);
        Assert.Equal([30], windowed.Select(r => AsUser(r).Age).ToArray());
    }

    [Fact]
    public async Task SupportsRawJson_IsTrueForAStoredDocument_AndFalseOnceProjected()
    {
        var store = await this.Seeded();
        using var _ = (IDisposable)store;

        // The probe exists so a caller for whom the JSON lane is an optimization (OData, the AI tools) can
        // pick a lane instead of catching a throw — a projection no longer returns stored documents.
        Assert.True(store.Query<User>().SupportsRawJson);
        Assert.False(store.Query<User>()
            .Select(x => new UserSummary { Name = x.Name }, TestJsonContext.Default.UserSummary)
            .SupportsRawJson);
    }

    [Fact]
    public async Task JsonTerminals_SeeGlobalQueryFilters()
    {
        using var owner = (IDisposable)this.Fixture.CreateStore(
            $"t{Guid.NewGuid():N}", o => o.ConfigureDocument<User>(cfg => cfg.AddQueryFilter("adults", u => u.Age >= 18)));
        var store = (IDocumentStore)owner;

        await store.Insert(new User { Id = "kid", Name = "K", Age = 10 });
        await store.Insert(new User { Id = "a1", Name = "A", Age = 30 });

        Assert.Single(await store.Query<User>().ToJsonList());
        Assert.Equal(2, (await store.Query<User>().IgnoreQueryFilters().ToJsonList()).Count);
        Assert.Equal("a1", AsUser(await store.Query<User>().OrderBy(x => x.Age).FirstJson()).Id);
    }
}
