using Shiny.DocumentDb.LiteDb;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// LiteDB thread-affinity and atomicity: a unit of work whose awaits resume on other threads still commits or rolls
/// back as one LiteDB transaction; batch inserts run AfterWrite outside the transaction; concurrent upserts, updates
/// and int auto-id inserts never lose a write or collide.
/// </summary>
public class LiteDbConcurrencyTests : IDisposable
{
    readonly string path = Path.GetTempFileName();

    LiteDbDocumentStore CreateStore(Action<LiteDbDocumentStoreOptions>? configure = null)
    {
        var opts = new LiteDbDocumentStoreOptions { ConnectionString = $"Filename={this.path};Connection=direct" };
        configure?.Invoke(opts);
        return new LiteDbDocumentStore(opts);
    }

    public void Dispose()
    {
        try { File.Delete(this.path); } catch { /* best effort */ }
    }

    // Forces every write's continuation onto another thread-pool thread, the way a real async interceptor does.
    sealed class ThreadHoppingInterceptor : IDocumentInterceptor
    {
        public int AfterWrites;

        public async Task BeforeWrite(DocumentWriteContext ctx, CancellationToken ct)
            => await Task.Delay(5, ct).ConfigureAwait(false);

        public async Task AfterWrite(DocumentWriteContext ctx, CancellationToken ct)
        {
            await Task.Delay(5, ct).ConfigureAwait(false);
            Interlocked.Increment(ref this.AfterWrites);
        }
    }

    [Fact]
    public async Task UnitOfWork_WithThreadHoppingInterceptor_RollsBackEveryWrite()
    {
        using var store = this.CreateStore(o => o.AddInterceptor(new ThreadHoppingInterceptor()));

        var session = store.OpenSession()
            .Add(new User { Id = "u1", Name = "A" })
            .Add(new User { Id = "u2", Name = "B" })
            .Add(new User { Id = "u3", Name = "C" })
            .Update(new User { Id = "missing", Name = "boom" });

        await Assert.ThrowsAnyAsync<Exception>(() => session.SaveChanges());

        Assert.Equal(0, await store.Count<User>());
        Assert.Null(await store.Get<User>("u1"));
    }

    [Fact]
    public async Task UnitOfWork_WithThreadHoppingInterceptor_CommitsEveryWrite()
    {
        using var store = this.CreateStore(o => o.AddInterceptor(new ThreadHoppingInterceptor()));

        await store.OpenSession()
            .Add(new User { Id = "u1", Name = "A" })
            .Add(new User { Id = "u2", Name = "B" })
            .Update(new User { Id = "u1", Name = "A2" })
            .Remove<User>("u2")
            .SaveChanges();

        Assert.Equal(1, await store.Count<User>());
        Assert.Equal("A2", (await store.Get<User>("u1"))!.Name);
    }

    [Fact]
    public async Task UnitOfWork_QueriesSeeTheUnitsOwnWrites()
    {
        using var store = this.CreateStore(o => o.AddInterceptor(new ThreadHoppingInterceptor()));
        var seen = -1;

        await ((IUnitOfWorkEngine)store).RunUnitAsync(async (tx, ct) =>
        {
            await tx.Insert(new User { Id = "u1", Name = "A", Age = 10 }, cancellationToken: ct);
            await Task.Delay(5, ct).ConfigureAwait(false);
            seen = (await tx.Query<User>().Where(u => u.Age == 10).ToList(ct)).Count;
        }, default);

        Assert.Equal(1, seen);
        Assert.Equal(1, await store.Count<User>());
    }

    [Fact]
    public async Task UnitOfWork_ThreadHopsInTheWork_ThenThrows_RollsBack()
    {
        using var store = this.CreateStore();

        await Assert.ThrowsAsync<InvalidOperationException>(() => ((IUnitOfWorkEngine)store).RunUnitAsync(async (tx, ct) =>
        {
            await tx.Insert(new User { Id = "u1", Name = "A" }, cancellationToken: ct);
            await Task.Delay(5, ct).ConfigureAwait(false);
            await tx.Insert(new User { Id = "u2", Name = "B" }, cancellationToken: ct);
            await Task.Delay(5, ct).ConfigureAwait(false);
            await tx.SetProperty<User>("u1", u => u.Name, "changed", cancellationToken: ct);
            throw new InvalidOperationException("boom");
        }, default));

        Assert.Equal(0, await store.Count<User>());
    }

    [Fact]
    public async Task BatchInsert_WithThreadHoppingInterceptor_CommitsAndRunsAfterWrite()
    {
        var interceptor = new ThreadHoppingInterceptor();
        using var store = this.CreateStore(o => o.AddInterceptor(interceptor));

        var inserted = await store.BatchInsert(Enumerable.Range(0, 5).Select(i => new User { Id = $"u{i}", Name = $"N{i}" }));

        Assert.Equal(5, inserted);
        Assert.Equal(5, interceptor.AfterWrites);
        Assert.Equal(5, await store.Count<User>());
    }

    [Fact]
    public async Task BatchInsert_DuplicateInBatch_WritesNothing()
    {
        using var store = this.CreateStore();

        await Assert.ThrowsAsync<InvalidOperationException>(() => store.BatchInsert(new[]
        {
            new User { Id = "u1", Name = "A" },
            new User { Id = "u1", Name = "B" }
        }));

        Assert.Equal(0, await store.Count<User>());
    }

    [Fact]
    public async Task ConcurrentUpserts_OfDifferentFields_AreBothKept()
    {
        using var store = this.CreateStore();

        for (var round = 0; round < 25; round++)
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
    public async Task ConcurrentVersionedUpdates_OnlyOneWins()
    {
        using var store = this.CreateStore(o => o.ConfigureDocument<VersionedUser>(c => c.MapVersionProperty(u => u.Version)));
        await store.Insert(new VersionedUser { Id = "v1", Name = "A" });

        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(i => Task.Run(async () =>
        {
            try
            {
                await store.Update(new VersionedUser { Id = "v1", Name = $"N{i}", Version = 1 });
                return true;
            }
            catch (ConcurrencyException)
            {
                return false;
            }
        })));

        Assert.Equal(1, results.Count(r => r));
        Assert.Equal(2, (await store.Get<VersionedUser>("v1"))!.Version);
    }

    [Fact]
    public async Task ConcurrentIntAutoIdInserts_AllSucceedWithDistinctIds()
    {
        using var store = this.CreateStore();

        var docs = Enumerable.Range(0, 20).Select(i => new IntIdModel { Name = $"N{i}" }).ToList();
        await Task.WhenAll(docs.Select(d => Task.Run(() => store.Insert(d))));

        Assert.Equal(20, docs.Select(d => d.Id).Distinct().Count());
        Assert.Equal(20, await store.Count<IntIdModel>());
    }
}
