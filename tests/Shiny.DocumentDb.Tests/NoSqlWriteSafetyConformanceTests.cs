using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// Write-safety guarantees the cloud/NoSQL providers (Redis, DynamoDB, Azure Table, Firestore, RavenDB) implement
/// natively rather than through the relational core: batch inserts never overwrite, read-modify-write paths never
/// lose a concurrent update, batch removes honour filters/interceptors, and property writes notify observers.
/// </summary>
public abstract class NoSqlWriteSafetyConformanceTestsBase(IDocumentStoreFixture fixture)
{
    protected readonly IDocumentStoreFixture Fixture = fixture;

    /// <summary>
    /// Waits until a just-subscribed change feed will see the next write. Most providers publish in-process, so this is
    /// immediate; a provider fed by a server-side listener overrides it to let the listener's first snapshot land.
    /// </summary>
    protected virtual Task ListenerSettledAsync() => Task.CompletedTask;

    IDocumentStore NewStore() => this.Fixture.CreateStore($"t{Guid.NewGuid():N}");

    [Fact]
    public async Task BatchInsert_OfAStoredId_Throws_AndLeavesTheStoredDocument()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "u1", Name = "original", Age = 1 });

        await Assert.ThrowsAnyAsync<Exception>(() => store.BatchInsert(new[]
        {
            new User { Id = "u2", Name = "new", Age = 2 },
            new User { Id = "u1", Name = "overwrite", Age = 99 }
        }));

        var stored = await store.Get<User>("u1");
        Assert.NotNull(stored);
        Assert.Equal("original", stored!.Name);
        Assert.Equal(1, stored.Age);
    }

    [Fact]
    public async Task BatchInsert_RepeatingAnIdInsideTheBatch_Throws()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;

        await Assert.ThrowsAnyAsync<Exception>(() => store.BatchInsert(new[]
        {
            new User { Id = "d1", Name = "first", Age = 1 },
            new User { Id = "d1", Name = "second", Age = 2 }
        }));

        var stored = await store.Get<User>("d1");
        Assert.True(stored == null || stored.Name == "first");
    }

    [Fact]
    public async Task ConcurrentSetProperty_OnDifferentProperties_LosesNoUpdate()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "c1", Name = "n0", Age = 0, Email = "e0" });

        // Three writers, each walking its own property forward. An unguarded read-modify-write lets one writer
        // put back another's stale value, so a property ends behind its last write.
        const int rounds = 10;
        await Task.WhenAll(
            Task.Run(async () =>
            {
                for (var i = 1; i <= rounds; i++)
                    await store.SetProperty<User>("c1", u => u.Name, $"n{i}");
            }),
            Task.Run(async () =>
            {
                for (var i = 1; i <= rounds; i++)
                    await store.SetProperty<User>("c1", u => u.Age, i);
            }),
            Task.Run(async () =>
            {
                for (var i = 1; i <= rounds; i++)
                    await store.SetProperty<User>("c1", u => u.Email!, $"e{i}");
            }));

        var stored = (await store.Get<User>("c1"))!;
        Assert.Equal($"n{rounds}", stored.Name);
        Assert.Equal(rounds, stored.Age);
        Assert.Equal($"e{rounds}", stored.Email);
    }

    [Fact]
    public async Task BatchRemove_UnderSoftDelete_SoftDeletes()
    {
        var store = this.Fixture.CreateStore($"t{Guid.NewGuid():N}",
            o => o.ConfigureDocument<SoftDeleteConformanceTestsBase.SoftDoc>(cfg => cfg.AddSoftDelete(x => x.IsDeleted)));
        using var _ = (IDisposable)store;
        await store.Insert(new SoftDeleteConformanceTestsBase.SoftDoc { Id = "s1", Name = "A" });
        await store.Insert(new SoftDeleteConformanceTestsBase.SoftDoc { Id = "s2", Name = "B" });
        await store.Insert(new SoftDeleteConformanceTestsBase.SoftDoc { Id = "s3", Name = "C" });

        var removed = await store.BatchRemove<SoftDeleteConformanceTestsBase.SoftDoc>(new object[] { "s1", "s2" });

        Assert.Equal(2, removed);
        Assert.Equal(1, await store.Query<SoftDeleteConformanceTestsBase.SoftDoc>().Count());
        var all = await store.Query<SoftDeleteConformanceTestsBase.SoftDoc>().IncludeDeleted().ToList();
        Assert.Equal(3, all.Count);
        Assert.True(all.Single(x => x.Id == "s1").IsDeleted);
    }

    [Fact]
    public async Task BatchRemove_HonoursAGlobalQueryFilter()
    {
        var name = $"t{Guid.NewGuid():N}";
        var store = this.Fixture.CreateStoreWithFilter<User>(name, u => u.Age < 100);
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "v1", Name = "visible", Age = 1 });
        await store.Insert(new User { Id = "h1", Name = "hidden", Age = 500 });

        var removed = await store.BatchRemove<User>(new object[] { "v1", "h1" });

        Assert.Equal(1, removed);
        Assert.Null(await store.Get<User>("v1"));
        // The filtered-out document is untouched: read it through an unfiltered store over the same data.
        var unfiltered = this.Fixture.CreateStore(name);
        using var __ = (IDisposable)unfiltered;
        Assert.NotNull(await unfiltered.Get<User>("h1"));
    }

    [Fact]
    public async Task BatchRemove_PublishesRemoved()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "r1", Name = "a" });
        await store.Insert(new User { Id = "r2", Name = "b" });

        using var c = new ChangeCollector<User>(store.NotifyOnChange<User>());
        await c.Ready;
        await this.ListenerSettledAsync();
        await store.BatchRemove<User>(new object[] { "r1", "r2" });
        await c.WaitForCountAsync(2);

        Assert.All(c.Snapshot, x => Assert.Equal(DocumentChangeType.Removed, x.ChangeType));
        Assert.Equal(["r1", "r2"], c.Snapshot.Select(x => x.Id).OrderBy(x => x));
    }

    [Fact]
    public async Task SetProperty_PublishesUpdated()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "p1", Name = "a", Age = 1 });

        using var c = new ChangeCollector<User>(store.NotifyOnChange<User>());
        await c.Ready;
        await this.ListenerSettledAsync();
        Assert.True(await store.SetProperty<User>("p1", u => u.Age, 42));
        await c.WaitForCountAsync(1);

        var change = Assert.Single(c.Snapshot);
        Assert.Equal(DocumentChangeType.Updated, change.ChangeType);
        Assert.Equal("p1", change.Id);
    }

    [Fact]
    public async Task RemoveProperty_PublishesUpdated()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "p2", Name = "a", Email = "x@y" });

        using var c = new ChangeCollector<User>(store.NotifyOnChange<User>());
        await c.Ready;
        await this.ListenerSettledAsync();
        Assert.True(await store.RemoveProperty<User>("p2", u => u.Email!));
        await c.WaitForCountAsync(1);

        var change = Assert.Single(c.Snapshot);
        Assert.Equal(DocumentChangeType.Updated, change.ChangeType);
        Assert.Equal("p2", change.Id);
        Assert.Null((await store.Get<User>("p2"))!.Email);
    }

    [Fact]
    public async Task NotEqual_KeepsDocumentsWhosePropertyIsNull()
    {
        var store = this.NewStore();
        using var _ = (IDisposable)store;
        await store.Insert(new User { Id = "e1", Name = "a", Email = "a@x" });
        await store.Insert(new User { Id = "e2", Name = "b", Email = null });
        await store.Insert(new User { Id = "e3", Name = "c", Email = "c@x" });

        var hits = await store.Query<User>().Where(u => u.Email != "a@x").ToList();

        Assert.Equal(["e2", "e3"], hits.Select(u => u.Id).OrderBy(x => x));
    }
}

[Collection("Redis")]
public class RedisNoSqlWriteSafetyTests(RedisDatabaseFixture db) : NoSqlWriteSafetyConformanceTestsBase(db);

[Collection("DynamoDB")]
public class DynamoDbNoSqlWriteSafetyTests(DynamoDbDatabaseFixture db) : NoSqlWriteSafetyConformanceTestsBase(db);

[Collection("AzureTable")]
public class AzureTableNoSqlWriteSafetyTests(AzureTableDatabaseFixture db) : NoSqlWriteSafetyConformanceTestsBase(db);

[Collection("Firestore")]
public class FirestoreNoSqlWriteSafetyTests(FirestoreDatabaseFixture db) : NoSqlWriteSafetyConformanceTestsBase(db)
{
    // Firestore changes arrive through a snapshot listener whose first (initial-state) snapshot is skipped; a write that
    // lands before that snapshot is folded into it and never raised as a change.
    protected override Task ListenerSettledAsync() => Task.Delay(TimeSpan.FromSeconds(3));
}

[Collection("RavenDB")]
public class RavenDbNoSqlWriteSafetyTests(RavenDbDatabaseFixture db) : NoSqlWriteSafetyConformanceTestsBase(db);
