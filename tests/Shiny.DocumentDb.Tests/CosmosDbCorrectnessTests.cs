using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// Cosmos DB behaviour against the emulator: reserved-word / hyphenated paths, multi-key ordering, aggregates and
/// ordering on [JsonPropertyName] properties, global filters on Count and GetDiff, batch inserts over the size cap,
/// and conditional upserts.
/// </summary>
[Collection("CosmosDB")]
public class CosmosDbCorrectnessTests(CosmosDbDatabaseFixture db)
{
    static string NewContainer() => $"t{Guid.NewGuid():N}";

    [Fact]
    public async Task ReservedWordAndHyphenatedPaths_QueryAndOrder()
    {
        using var store = (IDisposable)db.CreateStore(NewContainer());
        var s = (IDocumentStore)store;
        await s.Insert(new ReservedWordDoc { Id = "a", Value = 1, Order = "o1", Top = 3, FirstName = "Zed", Group = new() { Distinct = "x" } });
        await s.Insert(new ReservedWordDoc { Id = "b", Value = 2, Order = "o2", Top = 1, FirstName = "Amy", Group = new() { Distinct = "y" } });

        Assert.Equal("b", (await s.Query<ReservedWordDoc>().Where(d => d.Value == 2 && d.Group.Distinct == "y").ToList()).Single().Id);
        Assert.Equal(["b", "a"], (await s.Query<ReservedWordDoc>().OrderBy(d => d.FirstName).ToList()).Select(d => d.Id));
        Assert.Equal(3, await s.Query<ReservedWordDoc>().Max(d => d.Top));
    }

    [Fact]
    public async Task MultiKeyOrderBy_WithPaging_Works()
    {
        using var store = (IDisposable)db.CreateStore(NewContainer());
        var s = (IDocumentStore)store;
        await s.Insert(new User { Id = "1", Name = "B", Age = 30 });
        await s.Insert(new User { Id = "2", Name = "A", Age = 30 });
        await s.Insert(new User { Id = "3", Name = "C", Age = 20 });
        await s.Insert(new User { Id = "4", Name = "D", Age = 40 });

        var page = await s.Query<User>().OrderBy(u => u.Age).OrderBy(u => u.Name).Paginate(1, 2).ToList();
        Assert.Equal(["2", "1"], page.Select(u => u.Id));
    }

    [Fact]
    public async Task Count_And_GetDiff_HonourGlobalFilters()
    {
        using var store = (IDisposable)((IDocumentStoreFixture)db).CreateStoreWithFilter<User>(NewContainer(), u => u.Age >= 18);
        var s = (IDocumentStore)store;
        await s.Insert(new User { Id = "adult", Name = "A", Age = 30 });
        await s.Insert(new User { Id = "kid", Name = "K", Age = 10 });

        Assert.Equal(1, await s.Count<User>());
        Assert.Null(await s.GetDiff("kid", new User { Id = "kid", Name = "changed", Age = 10 }));
        Assert.NotNull(await s.GetDiff("adult", new User { Id = "adult", Name = "changed", Age = 30 }));
    }

    [Fact]
    public async Task BatchInsert_OverTheBatchSizeCap_Succeeds()
    {
        using var store = (IDisposable)db.CreateStore(NewContainer());
        var s = (IDocumentStore)store;
        var big = new string('x', 300_000);
        var docs = Enumerable.Range(0, 12).Select(i => new User { Id = $"u{i}", Name = big }).ToList();

        Assert.Equal(12, await s.BatchInsert(docs));
        Assert.Equal(12, await s.Count<User>());
    }

    [Fact]
    public async Task ConcurrentUpserts_OfDifferentFields_AreBothKept()
    {
        using var store = (IDisposable)db.CreateStore(NewContainer());
        var s = (IDocumentStore)store;
        for (var round = 0; round < 8; round++)
        {
            var id = $"m{round}";
            await Task.WhenAll(
                Task.Run(() => s.Upsert(new MergeDoc { Id = id, Name = "named" })),
                Task.Run(() => s.Upsert(new MergeDoc { Id = id, Address = new MergeNested { City = "Toronto" } })));

            var doc = await s.Get<MergeDoc>(id);
            Assert.Equal("named", doc!.Name);
            Assert.Equal("Toronto", doc.Address!.City);
        }
    }
}
