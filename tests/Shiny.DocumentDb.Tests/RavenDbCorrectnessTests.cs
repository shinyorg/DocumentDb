using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests.RavenDb;

[Collection("RavenDB")]
public class RavenDbCorrectnessTests(RavenDbDatabaseFixture db)
{
    IDocumentStore NewStore() => db.CreateStore($"t{Guid.NewGuid():N}");

    [Theory]
    [InlineData("ends-with/")]
    [InlineData("ends-with|")]
    [InlineData("ends-with/~")]
    [InlineData("ends-with~")]
    public async Task Ids_EndingInAnIdGenerationCharacter_RoundTrip(string id)
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;

        await store.Insert(new User { Id = id, Name = "n", Age = 1 });

        Assert.Equal(id, (await store.Get<User>(id))!.Id);
        Assert.Equal([id], (await store.Query<User>().ToList()).Select(u => u.Id));
        Assert.True(await store.SetProperty<User>(id, u => u.Age, 2));
        Assert.Equal(2, (await store.Get<User>(id))!.Age);
        Assert.True(await store.Remove<User>(id));
        Assert.Null(await store.Get<User>(id));
    }

    [Fact]
    public async Task EscapedIds_StayDistinctFromTheirNeighbours()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;

        await store.Insert(new User { Id = "a/", Name = "slash" });
        await store.Insert(new User { Id = "a/~", Name = "slash-tilde" });
        await store.Insert(new User { Id = "a/~~", Name = "slash-tilde-tilde" });

        Assert.Equal("slash", (await store.Get<User>("a/"))!.Name);
        Assert.Equal("slash-tilde", (await store.Get<User>("a/~"))!.Name);
        Assert.Equal("slash-tilde-tilde", (await store.Get<User>("a/~~"))!.Name);
        Assert.Equal(3, await store.Count<User>());
    }

    [Fact]
    public async Task ConcurrentSetProperty_AndExecuteUpdate_LoseNoUpdate()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "c1", Name = "n0", Age = 0 });

        const int rounds = 10;
        var names = Task.Run(async () =>
        {
            for (var i = 1; i <= rounds; i++)
                await store.SetProperty<User>("c1", u => u.Name, $"n{i}");
        });
        var ages = Task.Run(async () =>
        {
            for (var i = 1; i <= rounds; i++)
                await store.Query<User>().Where(u => u.Id == "c1").ExecuteUpdate(u => u.Age, i);
        });
        await Task.WhenAll(names, ages);

        var stored = await store.Get<User>("c1");
        Assert.Equal(($"n{rounds}", rounds), (stored!.Name, stored.Age));
    }
}
