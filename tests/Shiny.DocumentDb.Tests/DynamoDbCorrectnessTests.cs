using System.Text.Json;
using System.Text.Json.Serialization;
using Shiny.DocumentDb.DynamoDb;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests.DynamoDb;

[Collection("DynamoDB")]
public class DynamoDbCorrectnessTests(DynamoDbDatabaseFixture db)
{
    static readonly DateTime When = new(2026, 12, 23, 10, 0, 0, DateTimeKind.Utc);

    DynamoDbDocumentStore PushdownStore(bool stringEnums = false) => db.CreateConfiguredStore($"t{Guid.NewGuid():N}", o =>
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
            cfg.MapIndexedProperty(x => x.Day);
            cfg.MapIndexedProperty(x => x.Level);
            cfg.MapIndexedProperty(x => x.Label!);
        });
    });

    async Task Seed(IDocumentStore store)
    {
        await store.Insert(new PushdownDoc { Id = "a", When = When, At = new DateTimeOffset(When), Day = DateOnly.FromDateTime(When), Level = Priority.High, Label = "x" });
        await store.Insert(new PushdownDoc { Id = "b", When = When.AddDays(1), At = new DateTimeOffset(When.AddDays(1)), Day = DateOnly.FromDateTime(When.AddDays(1)), Level = Priority.Low, Label = null });
    }

    [Fact]
    public async Task DatePushdown_MatchesTheStoredIsoText()
    {
        using var store = this.PushdownStore();
        await this.Seed(store);

        Assert.Equal(["a"], (await store.Query<PushdownDoc>().Where(x => x.When == When).ToList()).Select(x => x.Id));
        Assert.Equal(["a"], (await store.Query<PushdownDoc>().Where(x => x.At == new DateTimeOffset(When)).ToList()).Select(x => x.Id));
        Assert.Equal(["a"], (await store.Query<PushdownDoc>().Where(x => x.Day == DateOnly.FromDateTime(When)).ToList()).Select(x => x.Id));
        Assert.Equal(["b"], (await store.Query<PushdownDoc>().Where(x => x.When > When).ToList()).Select(x => x.Id));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EnumPushdown_MatchesNumericAndStringStorage(bool stringEnums)
    {
        using var store = this.PushdownStore(stringEnums);
        await this.Seed(store);

        var hits = await store.Query<PushdownDoc>().Where(x => x.Level == Priority.High).ToList();
        Assert.Equal(["a"], hits.Select(x => x.Id));
        // A name-stored enum orders alphabetically ("High" < "Low"), so a range must not compare the stored names.
        Assert.Equal(["a"], (await store.Query<PushdownDoc>().Where(x => x.Level > Priority.Low).ToList()).Select(x => x.Id));
    }

    [Fact]
    public async Task NotEqualPushdown_KeepsDocumentsWithANullValue()
    {
        using var store = this.PushdownStore();
        await this.Seed(store);

        var hits = await store.Query<PushdownDoc>().Where(x => x.Label != "x").ToList();
        Assert.Equal(["b"], hits.Select(x => x.Id));
        Assert.DoesNotContain("<>", store.Query<PushdownDoc>().Where(x => x.Label != "x").ToQueryString().Sql);
    }

    [Fact]
    public async Task PartiQl_BindsDates_AsQuotedIsoText()
    {
        using var store = this.PushdownStore();
        await this.Seed(store);

        var hits = await ((IDocumentStore)store).Query<PushdownDoc>("When = @when", parameters: new { when = When });
        Assert.Equal(["a"], hits.Select(x => x.Id));
    }

    [Fact]
    public async Task PartiQl_ParameterPrefix_DoesNotCorruptLongerNames_OrLiterals()
    {
        using var store = this.PushdownStore();
        await this.Seed(store);

        // @l must not eat the front of @label, and a bound value that spells a property name stays a value.
        var hits = await ((IDocumentStore)store).Query<PushdownDoc>(
            "Label = @label AND Level <> @l",
            parameters: new Dictionary<string, object?> { ["l"] = 99, ["label"] = "x" });
        Assert.Equal(["a"], hits.Select(x => x.Id));

        await store.Insert(new PushdownDoc { Id = "c", When = When, Label = "Level" });
        var literal = await ((IDocumentStore)store).Query<PushdownDoc>("Label = @label", parameters: new { label = "Level" });
        Assert.Equal(["c"], literal.Select(x => x.Id));
    }

    [Fact]
    public async Task BatchInsert_LargerThanOneTransaction_AllLand()
    {
        using var store = db.CreateConfiguredStore($"t{Guid.NewGuid():N}", _ => { });
        var docs = Enumerable.Range(0, 130).Select(i => new User { Id = $"u{i:000}", Name = "n", Age = i }).ToList();

        Assert.Equal(130, await store.BatchInsert(docs));
        Assert.Equal(130, await store.Count<User>());
    }

    [Fact]
    public async Task Blobs_OverOneQueryPage_AllLoadAndAllDelete()
    {
        using var store = db.CreateConfiguredStore($"t{Guid.NewGuid():N}", o =>
            o.ConfigureDocument<DynamoBlobDoc>(cfg => cfg.MapBlobCollection(x => x.Files)));
        var doc = new DynamoBlobDoc { Id = "big" };
        // Five ~300 KB blobs: well over the 1 MB a single Query page returns.
        for (var i = 0; i < 5; i++)
            doc.Files.Add(Enumerable.Repeat((byte)i, 300 * 1024).ToArray(), fileName: $"f{i}.bin");
        await store.Insert(doc);

        var fetched = (await store.Get<DynamoBlobDoc>("big"))!;
        await store.BatchLoadBlobs(new[] { fetched });
        Assert.All(fetched.Files, f => Assert.True(f.IsLoaded));
        Assert.Equal(5, fetched.Files.Count(f => f.Bytes.Length == 300 * 1024));

        Assert.True(await store.Remove<DynamoBlobDoc>("big"));
        Assert.Equal(0, await store.SweepOrphanedBlobs<DynamoBlobDoc>());
        Assert.Null(await store.GetBlob<DynamoBlobDoc>("big", fetched.Files[4].Key!));
    }

    [Fact]
    public async Task ExecuteDelete_RemovesBlobs()
    {
        using var store = db.CreateConfiguredStore($"t{Guid.NewGuid():N}", o =>
            o.ConfigureDocument<DynamoBlobDoc>(cfg => cfg.MapBlobCollection(x => x.Files)));
        var doc = new DynamoBlobDoc { Id = "d1", Name = "gone" };
        doc.Files.Add(new byte[] { 1, 2, 3 }, fileName: "a.bin");
        await store.Insert(doc);
        var key = doc.Files[0].Key!;

        await store.Query<DynamoBlobDoc>().Where(x => x.Name == "gone").ExecuteDelete();

        Assert.Null(await store.GetBlob<DynamoBlobDoc>("d1", key));
    }
}

public class DynamoBlobDoc
{
    public string Id { get; set; } = "";
    public string Name { get; set; } = "";
    public DocumentBlobCollection Files { get; set; } = new();
}
