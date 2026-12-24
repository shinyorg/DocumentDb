using System.Text;
using System.Text.Json.Serialization;
using Shiny.DocumentDb.MongoDb;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

public class RenamedDoc
{
    public string Id { get; set; } = "";

    [JsonPropertyName("display_name")]
    public string Name { get; set; } = "";

    [JsonPropertyName("rank_no")]
    public int Rank { get; set; }

    public int? Score { get; set; }
}

public class FtNote
{
    public string Id { get; set; } = "";
    public string Text { get; set; } = "";
}

/// <summary>
/// MongoDB query and write correctness: decimal constants against stored numbers, [JsonPropertyName] ordering,
/// batch upsert of a repeated id, blob sidecars through the batch paths, conditional upserts, a shared text index,
/// concurrent int auto-ids, null ordering comparisons and case-insensitive string matching.
/// </summary>
[Collection("MongoDB")]
public class MongoDbCorrectnessTests(MongoDbDatabaseFixture db)
{
    static string NewCollection() => $"t{Guid.NewGuid():N}";

    [Fact]
    public async Task DecimalConstant_MatchesStoredFraction()
    {
        using var store = (MongoDbDocumentStore)db.CreateStore(NewCollection());
        await store.Insert(new Product { Id = "p1", Title = "A", Price = 0.1m });
        await store.Insert(new Product { Id = "p2", Title = "B", Price = 19.99m });

        Assert.Single(await store.Query<Product>().Where(p => p.Price == 0.1m).ToList());
        var price = 19.99m;
        Assert.Equal("p2", (await store.Query<Product>().Where(p => p.Price == price).ToList()).Single().Id);
        Assert.Equal(2, (await store.Query<Product>().Where(p => p.Price >= 0.1m).ToList()).Count);
    }

    [Fact]
    public async Task OrderBy_HonoursJsonPropertyName()
    {
        using var store = (MongoDbDocumentStore)db.CreateStore(NewCollection());
        await store.Insert(new RenamedDoc { Id = "a", Name = "Charlie", Rank = 2 });
        await store.Insert(new RenamedDoc { Id = "b", Name = "Alpha", Rank = 3 });
        await store.Insert(new RenamedDoc { Id = "c", Name = "Bravo", Rank = 1 });

        var byName = await store.Query<RenamedDoc>().OrderBy(d => d.Name).ToList();
        Assert.Equal(["b", "c", "a"], byName.Select(d => d.Id));

        var byRank = await store.Query<RenamedDoc>().OrderByDescending(d => d.Rank).ToList();
        Assert.Equal(["b", "a", "c"], byRank.Select(d => d.Id));
    }

    [Fact]
    public async Task BatchUpsert_RepeatedId_MergesInOrder()
    {
        using var store = (MongoDbDocumentStore)db.CreateStore(NewCollection());
        await store.Insert(new MergeDoc { Id = "existing", Name = "old" });

        var written = await store.BatchUpsert(new[]
        {
            new MergeDoc { Id = "fresh", Name = "first" },
            new MergeDoc { Id = "fresh", Address = new MergeNested { City = "Toronto" } },
            new MergeDoc { Id = "existing", Name = "new" },
            new MergeDoc { Id = "existing", Address = new MergeNested { City = "Ottawa" } }
        });

        Assert.Equal(4, written);
        var fresh = await store.Get<MergeDoc>("fresh");
        Assert.Equal("first", fresh!.Name);
        Assert.Equal("Toronto", fresh.Address!.City);
        var existing = await store.Get<MergeDoc>("existing");
        Assert.Equal("new", existing!.Name);
        Assert.Equal("Ottawa", existing.Address!.City);
    }

    [Fact]
    public async Task BatchPaths_KeepBlobSidecarsInSync()
    {
        using var store = db.CreateConfiguredStore(NewCollection(), o => o.ConfigureDocument<BlobDoc>(c => c.MapBlob(x => x.Pdf)));
        var blobs = (IBlobDocumentStore)store;

        await store.BatchInsert(new[] { new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Encoding.UTF8.GetBytes("one")) } });
        Assert.Equal("one", Encoding.UTF8.GetString((await blobs.GetBlob<BlobDoc>("b1", "Pdf"))!));

        await store.BatchUpsert(new[] { new BlobDoc { Id = "b2", Pdf = DocumentBlob.FromBytes(Encoding.UTF8.GetBytes("two")) } });
        Assert.Equal("two", Encoding.UTF8.GetString((await blobs.GetBlob<BlobDoc>("b2", "Pdf"))!));

        await store.BatchUpdate(new[] { new BlobDoc { Id = "b2", Pdf = DocumentBlob.FromBytes(Encoding.UTF8.GetBytes("two-v2")) } });
        Assert.Equal("two-v2", Encoding.UTF8.GetString((await blobs.GetBlob<BlobDoc>("b2", "Pdf"))!));

        await store.BatchRemove<BlobDoc>(new object[] { "b1", "b2" });
        Assert.Null(await blobs.GetBlob<BlobDoc>("b1", "Pdf"));
        Assert.Null(await blobs.GetBlob<BlobDoc>("b2", "Pdf"));
    }

    [Fact]
    public async Task ConcurrentUpserts_OfDifferentFields_AreBothKept()
    {
        using var store = (MongoDbDocumentStore)db.CreateStore(NewCollection());
        for (var round = 0; round < 15; round++)
        {
            var id = $"m{round}";
            await Task.WhenAll(
                Task.Run(() => store.Upsert(new MergeDoc { Id = id, Name = "named" })),
                Task.Run(() => store.Upsert(new MergeDoc { Id = id, Address = new MergeNested { City = "Toronto" } })));

            var doc = await store.Get<MergeDoc>(id);
            Assert.Equal("named", doc!.Name);
            Assert.Equal("Toronto", doc.Address!.City);
        }
    }

    [Fact]
    public async Task FullText_TwoTypesSharingACollection_BothSearchable()
    {
        var collection = NewCollection();
        using var store = db.CreateConfiguredStore(collection, o =>
        {
            o.ConfigureDocument<FtArticle>(c => c.MapFullTextProperty([a => a.Title, a => a.Body]));
            o.ConfigureDocument<FtNote>(c => c.MapFullTextProperty([n => n.Text]));
        });
        await store.Insert(new FtArticle { Id = "a1", Title = "Quantum widgets", Body = "about widgets" });
        await store.Insert(new FtNote { Id = "n1", Text = "remember the quantum milk" });

        var articles = await store.FullTextSearch<FtArticle>("quantum");
        var notes = await store.FullTextSearch<FtNote>("quantum");
        Assert.Equal("a1", Assert.Single(articles).Document.Id);
        Assert.Equal("n1", Assert.Single(notes).Document.Id);

        // A second store over the same collection that maps only one type must not drop the other's fields.
        using var narrow = db.CreateConfiguredStore(collection, o => o.ConfigureDocument<FtNote>(c => c.MapFullTextProperty([n => n.Text])));
        Assert.Single(await narrow.FullTextSearch<FtNote>("milk"));
        Assert.Single(await store.FullTextSearch<FtArticle>("widgets"));
    }

    [Fact]
    public async Task ConcurrentIntAutoIdInserts_AllSucceedWithDistinctIds()
    {
        using var store = (MongoDbDocumentStore)db.CreateStore(NewCollection());
        var docs = Enumerable.Range(0, 20).Select(i => new IntIdModel { Name = $"N{i}" }).ToList();

        await Task.WhenAll(docs.Select(d => Task.Run(() => store.Insert(d))));

        Assert.Equal(20, docs.Select(d => d.Id).Distinct().Count());
        Assert.Equal(20, await store.Count<IntIdModel>());
    }

    [Fact]
    public async Task OrderingComparisonAgainstNull_MatchesNothing()
    {
        using var store = (MongoDbDocumentStore)db.CreateStore(NewCollection());
        await store.Insert(new RenamedDoc { Id = "a", Score = 5 });
        await store.Insert(new RenamedDoc { Id = "b", Score = null });
        int? none = null;

        Assert.Empty(await store.Query<RenamedDoc>().Where(d => d.Score > none).ToList());
        Assert.Empty(await store.Query<RenamedDoc>().Where(d => d.Score >= none).ToList());
        Assert.Empty(await store.Query<RenamedDoc>().Where(d => d.Score < none).ToList());
        Assert.Empty(await store.Query<RenamedDoc>().Where(d => d.Score <= none).ToList());
        Assert.Single(await store.Query<RenamedDoc>().Where(d => d.Score == none).ToList());
    }

    [Fact]
    public async Task StringMatch_IgnoreCase_IsCaseInsensitive()
    {
        using var store = (MongoDbDocumentStore)db.CreateStore(NewCollection());
        await store.Insert(new User { Id = "u1", Name = "Alice.Smith" });
        await store.Insert(new User { Id = "u2", Name = "bob" });

        Assert.Single(await store.Query<User>().Where(u => u.Name.Contains("ALICE", StringComparison.OrdinalIgnoreCase)).ToList());
        Assert.Single(await store.Query<User>().Where(u => u.Name.StartsWith("alice.", StringComparison.CurrentCultureIgnoreCase)).ToList());
        Assert.Single(await store.Query<User>().Where(u => u.Name.EndsWith("SMITH", true, System.Globalization.CultureInfo.InvariantCulture)).ToList());
        Assert.Empty(await store.Query<User>().Where(u => u.Name.Contains("ALICE", StringComparison.Ordinal)).ToList());
        Assert.Empty(await store.Query<User>().Where(u => u.Name.Contains("ALICE")).ToList());
        // The value is matched literally — regex metacharacters are escaped.
        Assert.Empty(await store.Query<User>().Where(u => u.Name.Contains("e.S".Replace(".", "?"), StringComparison.OrdinalIgnoreCase)).ToList());
        Assert.Single(await store.Query<User>().Where(u => u.Name.Contains("E.s", StringComparison.OrdinalIgnoreCase)).ToList());
    }
}
