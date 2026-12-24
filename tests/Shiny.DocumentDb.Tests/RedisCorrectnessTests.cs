using Shiny.DocumentDb.Redis;
using Shiny.DocumentDb.Tests.Fixtures;
using StackExchange.Redis;
using Xunit;

namespace Shiny.DocumentDb.Tests.Redis;

public class RedisSearchNote
{
    public string Id { get; set; } = "";
    public string Body { get; set; } = "";
    public string Label { get; set; } = "";
    public int Rank { get; set; }
}

[Collection("Redis")]
public class RedisCorrectnessTests(RedisDatabaseFixture db)
{
    [Fact]
    public async Task TagPushdown_MatchesValuesContainingCommas_AndCase()
    {
        using var store = db.CreateConfiguredStore($"t{Guid.NewGuid():N}", o => o.MapIndexedProperty<User>(u => u.Name));
        await store.Insert(new User { Id = "1", Name = "Smith, John" });
        await store.Insert(new User { Id = "2", Name = "smith, john" });
        await store.Insert(new User { Id = "3", Name = "Smith" });

        var hits = await store.Query<User>().Where(u => u.Name == "Smith, John").ToList();

        Assert.Equal(["1"], hits.Select(u => u.Id));
        // The equality pushes down to the TAG index — a ','-split or case-folded tag would have lost or widened it.
        Assert.Contains("@name:{", store.Query<User>().Where(u => u.Name == "Smith, John").ToQueryString().Sql);
    }

    [Fact]
    public async Task TagPushdown_OfAnEmptyString_FallsBackToClientSide()
    {
        using var store = db.CreateConfiguredStore($"t{Guid.NewGuid():N}", o => o.MapIndexedProperty<User>(u => u.Name));
        await store.Insert(new User { Id = "1", Name = "" });
        await store.Insert(new User { Id = "2", Name = "x" });

        var query = store.Query<User>().Where(u => u.Name == "");
        Assert.DoesNotContain("{}", query.ToQueryString().Sql);
        Assert.Equal(["1"], (await query.ToList()).Select(u => u.Id));
    }

    [Fact]
    public async Task ExistingIndex_WithAnOldTagDefinition_IsRebuilt()
    {
        var ns = $"t{Guid.NewGuid():N}";
        var mux = await ConnectionMultiplexer.ConnectAsync(db.ConnectionString);
        var raw = mux.GetDatabase();
        // The pre-fix definition: a case-folded, ','-separated TAG over the same JSON path.
        await raw.ExecuteAsync("FT.CREATE", $"{ns}:idx:User", "ON", "JSON", "PREFIX", "1", $"{ns}:doc:User:",
            "SCHEMA", "$.data.name", "AS", "name", "TAG", "SORTABLE");

        using var store = db.CreateConfiguredStore(ns, o => o.MapIndexedProperty<User>(u => u.Name));
        await store.Insert(new User { Id = "1", Name = "Smith, John" });

        var hits = await store.Query<User>().Where(u => u.Name == "Smith, John").ToList();
        Assert.Equal(["1"], hits.Select(u => u.Id));

        var info = (RedisResult[])(await raw.ExecuteAsync("FT.INFO", $"{ns}:idx:User"))!;
        var attrs = string.Join(" ", info.Select(r => r.ToString()));
        Assert.True(attrs.Length > 0);
        mux.Dispose();
    }

    [Fact]
    public async Task FullTextSearch_WithASelectiveFilter_KeepsPagingUntilFilled()
    {
        using var store = db.CreateConfiguredStore($"t{Guid.NewGuid():N}",
            o => o.ConfigureDocument<RedisSearchNote>(cfg => cfg.MapFullTextProperty(x => x.Body)));
        for (var i = 0; i < 40; i++)
            await store.Insert(new RedisSearchNote { Id = $"n{i:00}", Body = "apple pie recipe", Rank = i });

        // Only two of forty hits pass the filter; the first over-fetched page (4 x 2) can miss both.
        var results = await store.FullTextSearch<RedisSearchNote>("apple", 2, x => x.Rank >= 38);

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.True(r.Document.Rank >= 38));
    }

    [Fact]
    public async Task Clear_And_ExecuteDelete_RemoveBlobs()
    {
        var ns = $"t{Guid.NewGuid():N}";
        using var store = db.CreateConfiguredStore(ns, o => o.ConfigureDocument<RedisBlobDoc>(cfg => cfg.MapBlob(x => x.Photo)));
        await store.Insert(new RedisBlobDoc { Id = "b1", Name = "a", Photo = DocumentBlob.FromBytes(new byte[] { 1, 2, 3 }) });
        await store.Insert(new RedisBlobDoc { Id = "b2", Name = "b", Photo = DocumentBlob.FromBytes(new byte[] { 4, 5, 6 }) });

        await store.Query<RedisBlobDoc>().Where(x => x.Name == "a").ExecuteDelete();
        await store.Clear<RedisBlobDoc>();

        var keys = await store.ScanPatternAsync($"{ns}:blob*", CancellationToken.None);
        Assert.Empty(keys);
    }

    [Fact]
    public void EscapeGlob_EscapesRedisPatternMetacharacters()
        => Assert.Equal(@"a\*b\?c\[d\]e\\f", RedisDocumentStore.EscapeGlob(@"a*b?c[d]e\f"));
}

public class RedisBlobDoc
{
    public string Id { get; set; } = "";
    public string Name { get; set; } = "";
    public DocumentBlob? Photo { get; set; }
}
