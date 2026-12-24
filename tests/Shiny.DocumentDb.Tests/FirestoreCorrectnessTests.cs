using System.Text.Json;
using System.Text.Json.Serialization;
using Shiny.DocumentDb.Firestore;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests.Firestore;

/// <summary>A document whose properties are all optional, so an upsert patch carries only the field it sets.</summary>
public class FirestorePatchDoc
{
    public string Id { get; set; } = "";
    public string? A { get; set; }
    public string? B { get; set; }
    public string? C { get; set; }
}

[Collection("Firestore")]
public class FirestoreCorrectnessTests(FirestoreDatabaseFixture db)
{
    static string NewPrefix() => $"t{Guid.NewGuid():N}";

    FirestoreDocumentStore Store(bool stringEnums = false) => db.CreateConfiguredStore(NewPrefix(), o =>
    {
        if (stringEnums)
        {
            var json = new JsonSerializerOptions(DocumentStoreDefaults.JsonSerializerOptions);
            json.Converters.Add(new JsonStringEnumConverter());
            o.JsonSerializerOptions = json;
        }
    });

    static async Task Seed(IDocumentStore store)
    {
        await store.Insert(new PushdownDoc { Id = "a", Level = Priority.High, Label = null });
        await store.Insert(new PushdownDoc { Id = "b", Level = Priority.Low, Label = null });
        await store.Insert(new PushdownDoc { Id = "c", Level = Priority.Normal, Label = "x" });
        await store.Insert(new PushdownDoc { Id = "d", Level = Priority.Low, Label = "y" });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EnumPushdown_MatchesNumericAndStringStorage(bool stringEnums)
    {
        using var store = this.Store(stringEnums);
        await Seed(store);

        var equal = await store.Query<PushdownDoc>().Where(x => x.Level == Priority.High).ToList();
        Assert.Equal(["a"], equal.Select(x => x.Id));

        // A name-stored enum orders alphabetically ("High" < "Low" < "Normal"), so a range must not compare names.
        var range = await store.Query<PushdownDoc>().Where(x => x.Level > Priority.Low).ToList();
        Assert.Equal(["a", "c"], range.Select(x => x.Id).OrderBy(x => x));
    }

    [Fact]
    public async Task CursorPaging_OverNullOrderingValues_SkipsNothing()
    {
        using var store = this.Store();
        await Seed(store);

        var seen = new List<string>();
        string? cursor = null;
        var pages = 0;
        do
        {
            var page = await store.Query<PushdownDoc>().OrderBy(x => x.Label!).ToCursorPage(cursor, 1);
            seen.AddRange(page.Items.Select(x => x.Id));
            cursor = page.NextCursor;
            pages++;
        }
        while (cursor != null && pages < 10);

        Assert.Equal(["a", "b", "c", "d"], seen);
    }

    [Fact]
    public async Task ClearAll_WithACollectionPrefix_LeavesOtherStoresAlone()
    {
        using var mine = this.Store();
        using var theirs = this.Store();
        await mine.Insert(new User { Id = "u1", Name = "mine" });
        await theirs.Insert(new User { Id = "u1", Name = "theirs" });

        await mine.ClearAll();

        Assert.Null(await mine.Get<User>("u1"));
        Assert.Equal("theirs", (await theirs.Get<User>("u1"))!.Name);
    }

    [Fact]
    public async Task ConcurrentUpserts_OfANewDocument_MergeEveryPatch()
    {
        using var store = this.Store();
        for (var round = 0; round < 5; round++)
        {
            var id = $"p{round}";
            await Task.WhenAll(
                store.Upsert(new FirestorePatchDoc { Id = id, A = "a" }),
                store.Upsert(new FirestorePatchDoc { Id = id, B = "b" }),
                store.Upsert(new FirestorePatchDoc { Id = id, C = "c" }));

            var doc = await store.Get<FirestorePatchDoc>(id);
            Assert.Equal(("a", "b", "c"), (doc!.A, doc.B, doc.C));
        }
    }

    [Fact]
    public async Task Clear_And_ExecuteDelete_RemoveBlobs()
    {
        using var store = db.CreateConfiguredStore(NewPrefix(), o =>
            o.ConfigureDocument<BlobDoc>(cfg => cfg.MapBlob(x => x.Pdf)));
        await store.Insert(new BlobDoc { Id = "b1", Name = "a", Pdf = DocumentBlob.FromBytes(new byte[] { 1, 2, 3 }) });
        await store.Insert(new BlobDoc { Id = "b2", Name = "b", Pdf = DocumentBlob.FromBytes(new byte[] { 4, 5, 6 }) });

        await store.Query<BlobDoc>().Where(x => x.Name == "a").ExecuteDelete();
        Assert.Null(await store.GetBlob<BlobDoc>("b1", "Pdf"));
        Assert.NotNull(await store.GetBlob<BlobDoc>("b2", "Pdf"));

        await store.Clear<BlobDoc>();
        Assert.Null(await store.GetBlob<BlobDoc>("b2", "Pdf"));
    }
}
