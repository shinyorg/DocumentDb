using System.Text.Json;
using System.Text.Json.Serialization;
using Shiny.DocumentDb.AzureTable;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests.AzureTable;

[Collection("AzureTable")]
public class AzureTableCorrectnessTests(AzureTableDatabaseFixture db)
{
    static readonly DateTime When = new(2026, 12, 23, 10, 0, 0, DateTimeKind.Utc);

    static string NewTable() => $"t{Guid.NewGuid():N}";

    AzureTableDocumentStore PushdownStore(bool stringEnums = false) => db.CreateConfiguredStore(NewTable(), o =>
    {
        if (stringEnums)
        {
            var json = new JsonSerializerOptions(DocumentStoreDefaults.JsonSerializerOptions);
            json.Converters.Add(new JsonStringEnumConverter());
            o.JsonSerializerOptions = json;
        }
        o.ConfigureDocument<PushdownDoc>(cfg =>
        {
            cfg.MapIndexedProperty(x => x.When);
            cfg.MapIndexedProperty(x => x.At);
            cfg.MapIndexedProperty(x => x.Level);
            cfg.MapIndexedProperty(x => x.Label!);
            cfg.MapIndexedProperty(x => x.Count);
            cfg.MapIndexedProperty(x => x.Score);
        });
    });

    static async Task Seed(IDocumentStore store)
    {
        await store.Insert(new PushdownDoc { Id = "a", When = When, At = new DateTimeOffset(When), Level = Priority.High, Label = "x", Count = 30, Score = 2 });
        await store.Insert(new PushdownDoc { Id = "b", When = When.AddDays(1), At = new DateTimeOffset(When.AddDays(1)), Level = Priority.Low, Label = null, Count = 40, Score = 2.5 });
    }

    static async Task<string[]> Ids(IDocumentQuery<PushdownDoc> query) => (await query.ToList()).Select(x => x.Id).OrderBy(x => x).ToArray();

    [Fact]
    public async Task DatePushdown_ComparesAsTheStoredIsoString()
    {
        using var store = this.PushdownStore();
        await Seed(store);

        Assert.Equal(["a"], await Ids(store.Query<PushdownDoc>().Where(x => x.When == When)));
        Assert.Equal(["a"], await Ids(store.Query<PushdownDoc>().Where(x => x.At == new DateTimeOffset(When))));
        Assert.Equal(["b"], await Ids(store.Query<PushdownDoc>().Where(x => x.When > When)));
    }

    [Fact]
    public async Task IntegerPushdown_UsesAnInt64Literal()
    {
        using var store = this.PushdownStore();
        await Seed(store);

        Assert.Equal(["a"], await Ids(store.Query<PushdownDoc>().Where(x => x.Count == 30)));
        Assert.Equal(["b"], await Ids(store.Query<PushdownDoc>().Where(x => x.Count > 30)));
        Assert.Contains("30L", store.Query<PushdownDoc>().Where(x => x.Count == 30).ToQueryString().Sql);
    }

    [Fact]
    public async Task FloatingPushdown_ReachesIntegralAndFractionalValues()
    {
        using var store = this.PushdownStore();
        await Seed(store);

        // Score 2 is stored as Int64, 2.5 as Double — the result must include both, so nothing is pushed down.
        Assert.Equal(["a", "b"], await Ids(store.Query<PushdownDoc>().Where(x => x.Score >= 1.5)));
        Assert.DoesNotContain("idx_score", store.Query<PushdownDoc>().Where(x => x.Score >= 1.5).ToQueryString().Sql);
        Assert.Equal(["a"], await Ids(store.Query<PushdownDoc>().Where(x => x.Score == 2)));
        Assert.Equal(["b"], await Ids(store.Query<PushdownDoc>().Where(x => x.Score > 2)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EnumPushdown_MatchesNumericAndStringStorage(bool stringEnums)
    {
        using var store = this.PushdownStore(stringEnums);
        await Seed(store);

        Assert.Equal(["a"], await Ids(store.Query<PushdownDoc>().Where(x => x.Level == Priority.High)));
        // A name-stored enum orders alphabetically ("High" < "Low"), so a range must not compare the stored names.
        Assert.Equal(["a"], (await store.Query<PushdownDoc>().Where(x => x.Level > Priority.Low).ToList()).Select(x => x.Id));
    }

    [Fact]
    public async Task NotEqualPushdown_KeepsDocumentsWithANullValue()
    {
        using var store = this.PushdownStore();
        await Seed(store);

        Assert.Equal(["b"], await Ids(store.Query<PushdownDoc>().Where(x => x.Label != "x")));
        Assert.DoesNotContain(" ne ", store.Query<PushdownDoc>().Where(x => x.Label != "x").ToQueryString().Sql);
    }

    [Fact]
    public async Task ODataFilter_BindsIntegers_AndKeepsParameterNamesAndLiteralsApart()
    {
        using var store = this.PushdownStore();
        await Seed(store);
        await store.Insert(new PushdownDoc { Id = "c", When = When, Label = "Count", Count = 50 });

        var byInt = await ((IDocumentStore)store).Query<PushdownDoc>("Count gt @c", parameters: new { c = 35 });
        Assert.Equal(["b", "c"], byInt.Select(x => x.Id).OrderBy(x => x));

        // @c must not eat the front of @count, and the bound value 'Count' must not be rewritten to a column name.
        var mixed = await ((IDocumentStore)store).Query<PushdownDoc>(
            "Label eq @count and Count gt @c",
            parameters: new Dictionary<string, object?> { ["c"] = 1, ["count"] = "Count" });
        Assert.Equal(["c"], mixed.Select(x => x.Id));
    }

    [Theory]
    [InlineData("a/b")]
    [InlineData(@"a\b")]
    [InlineData("a#b")]
    [InlineData("a?b")]
    [InlineData("tab\there")]
    [InlineData("~e:looks-encoded")]
    public async Task Ids_WithCharactersForbiddenInARowKey_RoundTrip(string id)
    {
        using var store = db.CreateConfiguredStore(NewTable(), _ => { });
        await store.Insert(new User { Id = id, Name = "n", Age = 1 });

        Assert.Equal(id, (await store.Get<User>(id))!.Id);
        Assert.True(await store.SetProperty<User>(id, u => u.Age, 2));
        Assert.Equal(2, (await store.Get<User>(id))!.Age);
        Assert.Equal(1, await store.Query<User>().Where(u => u.Age == 2).ExecuteUpdate(u => u.Name, "m"));
        Assert.Equal("m", (await store.Get<User>(id))!.Name);
        Assert.True(await store.Remove<User>(id));
        Assert.Null(await store.Get<User>(id));
    }

    [Fact]
    public void RowKeyEncoding_LeavesOrdinaryIdsUnchanged_AndIsReversible()
    {
        Assert.Equal("plain-id_123%", AzureTableKey.Encode("plain-id_123%"));
        foreach (var id in new[] { "a/b%2F", "~e:x", "\u0001", "x?y#z\\w" })
        {
            var key = AzureTableKey.Encode(id);
            Assert.DoesNotContain(key, c => c is '/' or '\\' or '#' or '?' || char.IsControl(c));
            Assert.Equal(id, AzureTableKey.Decode(key));
        }
    }

    [Fact]
    public async Task BatchInsert_OverTheTransactionPayloadLimit_IsChunked()
    {
        using var store = db.CreateConfiguredStore(NewTable(), _ => { });
        // A body of backslashes doubles once as JSON in Data and again on the wire: 100 documents of ~60 KB each is
        // ~6 MB, over the 4 MB entity-group transaction payload, while each body stays under the 64 KB property cap.
        var big = new string('\\', 15_000);
        var docs = Enumerable.Range(0, 100).Select(i => new User { Id = $"u{i:000}", Name = big, Age = i }).ToList();

        Assert.Equal(100, await store.BatchInsert(docs));
        Assert.Equal(100, await store.Count<User>());
    }

    [Fact]
    public async Task Clear_And_ExecuteDelete_RemoveBlobs()
    {
        using var store = db.CreateConfiguredStore(NewTable(), o =>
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
