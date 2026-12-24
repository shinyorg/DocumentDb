using System.Text;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;
using SoftDoc = Shiny.DocumentDb.Tests.SoftDeleteConformanceTestsBase.SoftDoc;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// Regression coverage for the relational write pipeline's safety guarantees — version checks and tenant isolation on
/// upsert, global query filters on the string query APIs, the transactional store's parity with the root store, and
/// transaction lifecycle edge cases. Runs against every relational provider.
/// </summary>
public abstract class WriteSafetyConformanceTestsBase(IDatabaseFixture fixture)
{
    // Read on every operation, so one store (one in-memory database for SQLite/DuckDB) serves several tenants.
    string tenant = "tenant-a";

    protected DocumentStore CreateStore(Action<DocumentStoreOptions>? configure = null, bool multiTenant = false)
    {
        var options = new DocumentStoreOptions
        {
            DatabaseProvider = fixture.CreateProvider(),
            TableName = $"t{Guid.NewGuid():N}"
        };
        if (multiTenant)
            options.TenantIdAccessor = () => this.tenant;
        configure?.Invoke(options);
        return new DocumentStore(options);
    }

    static void Versioned(DocumentStoreOptions o) => o.ConfigureDocument<VersionedUser>(cfg => cfg.MapVersionProperty(x => x.Version));

    // ── Upsert: version check ───────────────────────────────────────────

    [Fact]
    public async Task Upsert_WithStaleVersion_ThrowsConcurrency_AndLeavesTheRowAlone()
    {
        using var store = this.CreateStore(Versioned);
        var doc = new VersionedUser { Id = "v1", Name = "Original", Age = 1 };
        await store.Insert(doc);
        await store.Update(new VersionedUser { Id = "v1", Name = "Second", Age = 2, Version = 1 });

        var stale = new VersionedUser { Id = "v1", Name = "Stale", Age = 3, Version = 1 };
        await Assert.ThrowsAsync<ConcurrencyException>(() => store.Upsert(stale));

        var stored = await store.Get<VersionedUser>("v1");
        Assert.NotNull(stored);
        Assert.Equal("Second", stored.Name);
        Assert.Equal(2, stored.Version);
    }

    [Fact]
    public async Task Upsert_WithCurrentVersion_MergesAndBumps()
    {
        using var store = this.CreateStore(Versioned);
        await store.Insert(new VersionedUser { Id = "v1", Name = "Original", Age = 1 });

        await store.Upsert(new VersionedUser { Id = "v1", Name = "Merged", Age = 5, Version = 1 });

        var stored = await store.Get<VersionedUser>("v1");
        Assert.Equal("Merged", stored!.Name);
        Assert.Equal(2, stored.Version);
    }

    // ── Upsert: tenant isolation ────────────────────────────────────────

    [Fact]
    public async Task Upsert_ByAnotherTenant_CannotMergeIntoTheirDocument()
    {
        using var store = this.CreateStore(multiTenant: true);
        await store.Insert(new User { Id = "shared", Name = "Alice", Age = 30 });

        this.tenant = "tenant-b";
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.Upsert(new User { Id = "shared", Name = "Mallory", Age = 99 }));
        Assert.Null(await store.Get<User>("shared"));

        this.tenant = "tenant-a";
        var stored = await store.Get<User>("shared");
        Assert.Equal("Alice", stored!.Name);
        Assert.Equal(30, stored.Age);
    }

    [Fact]
    public async Task Upsert_BySameTenant_InsertsThenMerges()
    {
        using var store = this.CreateStore(multiTenant: true);
        await store.Upsert(new User { Id = "u1", Name = "Alice", Age = 30 });
        await store.Upsert(new User { Id = "u1", Name = "Alicia", Age = 31 });

        var stored = await store.Get<User>("u1");
        Assert.Equal("Alicia", stored!.Name);
        this.tenant = "tenant-b";
        Assert.Null(await store.Get<User>("u1"));
    }

    /// <summary>CockroachDB reports write contention as a retryable 40001 the application is expected to retry; the
    /// store doesn't, so the race test doesn't apply there.</summary>
    protected virtual bool RetryableContentionErrors => false;

    [Fact]
    public async Task ConcurrentFirstUpserts_OfOneId_AllSucceed()
    {
        if (this.RetryableContentionErrors)
        {
            Assert.Skip("Contention surfaces as a client-retryable serialization error on this engine.");
            return;
        }

        using var store = this.CreateStore();
        await Task.WhenAll(Enumerable.Range(0, 8).Select(i =>
            store.Upsert(new User { Id = "race", Name = $"n{i}", Age = i })));

        Assert.NotNull(await store.Get<User>("race"));
        Assert.Equal(1, await store.Count<User>());
    }

    // ── String query APIs honour global query filters ───────────────────

    [Fact]
    public async Task StringQuery_AppliesGlobalQueryFilters_OnStoreAndInTransaction()
    {
        using var store = this.CreateStore(o => o.ConfigureDocument<SoftDoc>(cfg => cfg.AddSoftDelete(x => x.IsDeleted)));
        await store.Insert(new SoftDoc { Id = "s1", Name = "Alive" });
        await store.Insert(new SoftDoc { Id = "s2", Name = "Gone" });
        Assert.True(await store.Remove<SoftDoc>("s2"));

        Assert.Equal(["s1"], (await store.Query<SoftDoc>("1 = 1")).Select(x => x.Id));
        var streamed = new List<string>();
        await foreach (var doc in store.QueryStream<SoftDoc>("1 = 1"))
            streamed.Add(doc.Id);
        Assert.Equal(["s1"], streamed);

        await ((IUnitOfWorkEngine)store).RunUnitAsync(async (tx, ct) =>
        {
            Assert.Equal(["s1"], (await tx.Query<SoftDoc>("1 = 1", cancellationToken: ct)).Select(x => x.Id));
            var inTx = new List<string>();
            await foreach (var doc in tx.QueryStream<SoftDoc>("1 = 1", cancellationToken: ct))
                inTx.Add(doc.Id);
            Assert.Equal(["s1"], inTx);
        }, default);
    }

    // ── Transactional store parity ──────────────────────────────────────

    [Fact]
    public async Task Session_AddRange_OnTenantStore_IsReadableByTheTenant()
    {
        using var store = this.CreateStore(multiTenant: true);
        await using (var session = store.OpenSession())
        {
            session.AddRange([new User { Id = "a", Name = "A" }, new User { Id = "b", Name = "B" }]);
            await session.SaveChanges();
        }

        Assert.NotNull(await store.Get<User>("a"));
        Assert.NotNull(await store.Get<User>("b"));
        this.tenant = "tenant-b";
        Assert.Null(await store.Get<User>("a"));
    }

    [Fact]
    public async Task Clear_InsideATransaction_RunsBulkInterceptors()
    {
        using var store = this.CreateStore(o => o.ConfigureDocument<SoftDoc>(cfg => cfg.AddSoftDelete(x => x.IsDeleted)));
        await store.Insert(new SoftDoc { Id = "s1", Name = "One" });
        await store.Insert(new SoftDoc { Id = "s2", Name = "Two" });

        await ((IUnitOfWorkEngine)store).RunUnitAsync(async (tx, ct) =>
            Assert.Equal(2, await tx.Clear<SoftDoc>(ct)), default);

        // Soft delete turned the Clear into a flag update: the rows are hidden, not gone.
        Assert.Equal(0, await store.Query<SoftDoc>().Count());
        var all = await store.Query<SoftDoc>().IncludeDeleted().ToList();
        Assert.Equal(2, all.Count);
        Assert.All(all, x => Assert.True(x.IsDeleted));
    }

    [Fact]
    public async Task Unit_FirstWriteToAMappedTable_OnTenantStore_IsTenantScoped()
    {
        var table = $"m{Guid.NewGuid():N}";
        using var store = this.CreateStore(o => o.ConfigureDocument<Product>(cfg => cfg.Table = table), multiTenant: true);

        // The very first touch of the mapped table happens inside a unit, so its DDL must already include TenantId.
        await ((IUnitOfWorkEngine)store).RunUnitAsync(async (tx, ct) =>
            await tx.Insert(new Product { Id = "p1", Title = "Widget", Price = 1m }, cancellationToken: ct), default);

        Assert.Equal("Widget", (await store.Get<Product>("p1"))!.Title);
        this.tenant = "tenant-b";
        Assert.Null(await store.Get<Product>("p1"));
    }

    // ── Auto-generated numeric ids ──────────────────────────────────────

    [Fact]
    public async Task AutoIntId_UniqueIndexViolation_SurfacesWithoutRetrying()
    {
        if (!fixture.CreateProvider().SupportsUniqueIndexes)
        {
            Assert.Skip("Provider has no unique indexes.");
            return;
        }

        var sql = new List<string>();
        using var store = this.CreateStore(o =>
        {
            o.ConfigureDocument<IntIdModel>(cfg => cfg.MapUniqueIndex(x => x.Name));
            o.Logging = s => { lock (sql) sql.Add(s); };
        });
        await store.Insert(new IntIdModel { Name = "taken" });
        lock (sql) sql.Clear();

        await Assert.ThrowsAsync<UniqueConstraintException>(() => store.Insert(new IntIdModel { Name = "taken" }));

        int inserts;
        lock (sql) inserts = sql.Count(s => s.Contains("INSERT", StringComparison.OrdinalIgnoreCase));
        Assert.InRange(inserts, 1, 3);
    }

    // ── Transaction lifecycle ───────────────────────────────────────────

    [Fact]
    public async Task FailedCommit_ClosesTheTransaction_AndFreesTheStore()
    {
        using var store = this.CreateStore();
        await using var session = store.OpenSession();
        var tx = await session.BeginTransaction();
        session.Add(new User { Id = "u1", Name = "A" });
        await session.SaveChanges();

        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        try
        {
            await tx.Commit(cancelled.Token);
        }
        catch (OperationCanceledException)
        {
            // The point is what happens afterwards.
        }

        Assert.False(tx.IsActive);
        Assert.Null(session.CurrentTransaction);

        // The session can start over, and the store (on shared-connection providers: its single connection) is free.
        await using (var next = await session.BeginTransaction())
        {
            session.Add(new User { Id = "u2", Name = "B" });
            await session.SaveChanges();
            await next.Commit();
        }
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        Assert.NotNull(await store.Get<User>("u2", cancellationToken: timeout.Token));
    }

    // ── SetProperty / RemoveProperty ────────────────────────────────────

    [Fact]
    public async Task SetPropertyAndRemoveProperty_RunUpdateInterceptors()
    {
        var operations = new List<DocumentOperation>();
        using var store = this.CreateStore(o => o.ConfigureDocument<User>(cfg => cfg.OnBeforeWrite((ctx, _) =>
        {
            lock (operations) operations.Add(ctx.Operation);
            return Task.CompletedTask;
        })));
        await store.Insert(new User { Id = "u1", Name = "Before", Email = "a@x.test" });
        lock (operations) operations.Clear();

        Assert.True(await store.SetProperty<User>("u1", x => x.Name, "After"));
        Assert.True(await store.RemoveProperty<User>("u1", x => x.Email!));
        Assert.False(await store.SetProperty<User>("missing", x => x.Name, "x"));

        var stored = await store.Get<User>("u1");
        Assert.Equal("After", stored!.Name);
        Assert.Null(stored.Email);
        Assert.Equal([DocumentOperation.Update, DocumentOperation.Update], operations);
    }

    [Fact]
    public async Task SetProperty_OnVersionedType_LeavesTheVersionAlone()
    {
        // The in-place partial write is outside optimistic concurrency on every provider (Orleans membership
        // heartbeats depend on it not moving the row etag).
        using var store = this.CreateStore(Versioned);
        await store.Insert(new VersionedUser { Id = "v1", Name = "Before", Age = 1 });

        Assert.True(await store.SetProperty<VersionedUser>("v1", x => x.Age, 2));

        var stored = await store.Get<VersionedUser>("v1");
        Assert.Equal(2, stored!.Age);
        Assert.Equal(1, stored.Version);
    }

    // ── JSON collections ────────────────────────────────────────────────

    [Fact]
    public async Task JsonCollection_BatchRemoveAndClear_AreTenantScoped()
    {
        using var store = this.CreateStore(multiTenant: true);
        await store.Insert(new User { Id = "a1", Name = "A" });
        this.tenant = "tenant-b";
        await store.Insert(new User { Id = "b1", Name = "B" });

        Assert.Equal(0, await store.Collection(typeof(User)).BatchRemove(["a1"]));
        Assert.Equal(1, await store.Collection(typeof(User)).Clear());

        this.tenant = "tenant-a";
        Assert.NotNull(await store.Get<User>("a1"));
    }

    [Fact]
    public async Task JsonCollection_Removes_RunInterceptors_AndGlobalFilters()
    {
        using var store = this.CreateStore(o => o.ConfigureDocument<SoftDoc>(cfg => cfg.AddSoftDelete(x => x.IsDeleted)));
        await store.Insert(new SoftDoc { Id = "s1", Name = "One" });
        await store.Insert(new SoftDoc { Id = "s2", Name = "Two" });
        await store.Insert(new SoftDoc { Id = "s3", Name = "Three" });
        var collection = store.Collection(typeof(SoftDoc));

        Assert.True(await collection.Remove("s1"));
        Assert.Equal(1, await collection.BatchRemove(["s2"]));
        // Already soft-deleted documents are hidden by the filter, so removing them again matches nothing.
        Assert.False(await collection.Remove("s1"));
        Assert.Equal(1, await collection.Clear());

        var all = await store.Query<SoftDoc>().IncludeDeleted().ToList();
        Assert.Equal(3, all.Count);
        Assert.All(all, x => Assert.True(x.IsDeleted));
    }

    // ── OnCommitted ─────────────────────────────────────────────────────

    DocumentStore StoreWithCommitHook(List<string> fired)
    {
        DocumentStore? store = null;
        store = this.CreateStore(o => o.ConfigureDocument<User>(cfg => cfg.OnAfterWrite((ctx, ct) =>
            ctx.OnCommitted(async token =>
            {
                // Runs once the write is durable: a fresh, non-transactional read sees it.
                var visible = await store!.Get<User>(ctx.Id!, cancellationToken: token) != null;
                lock (fired) fired.Add($"{ctx.Id}:{visible}");
            }, ct))));
        return store;
    }

    [Fact]
    public async Task OnCommitted_RunsAfterCommit_AndNeverOnRollback()
    {
        var fired = new List<string>();
        using var store = this.StoreWithCommitHook(fired);
        var engine = (IUnitOfWorkEngine)store;

        await Assert.ThrowsAsync<InvalidOperationException>(() => engine.RunUnitAsync(async (tx, ct) =>
        {
            await tx.Insert(new User { Id = "rolled", Name = "R" }, cancellationToken: ct);
            throw new InvalidOperationException("abort");
        }, default));
        Assert.Empty(fired);

        // A single write is an implicit one-op unit.
        await store.Insert(new User { Id = "single", Name = "S" });
        Assert.Equal(["single:True"], fired);

        await using (var session = store.OpenSession())
        {
            await using (var tx = await session.BeginTransaction())
            {
                session.Add(new User { Id = "discarded", Name = "D" });
                await session.SaveChanges();
                await tx.Rollback();
            }

            await using (var tx = await session.BeginTransaction())
            {
                session.Add(new User { Id = "kept", Name = "K" });
                await session.SaveChanges();
                Assert.Equal(["single:True"], fired);   // still pending until the explicit commit
                await tx.Commit();
            }
        }
        Assert.Equal(["single:True", "kept:True"], fired);
    }

    [Fact]
    public async Task OnCommitted_WithoutAPendingTransaction_RunsImmediately()
    {
        var fired = new List<string>();
        var inHook = false;
        using var store = this.CreateStore(o => o.ConfigureDocument<User>(cfg => cfg.OnAfterWrite(async (ctx, ct) =>
        {
            inHook = true;
            await ctx.OnCommitted(_ =>
            {
                // Inline: still inside the AfterWrite call.
                lock (fired) fired.Add($"{ctx.Id}:{inHook}");
                return Task.CompletedTask;
            }, ct);
            inHook = false;
        })));

        // The late-bound JSON lane commits each write as it happens, so there is nothing to wait for.
        await store.Collection(typeof(User)).Insert(new System.Text.Json.Nodes.JsonObject { ["id"] = "json", ["name"] = "J" });

        Assert.Equal(["json:True"], fired);
    }

    // ── Backup ──────────────────────────────────────────────────────────

    [Fact]
    public async Task Backup_RoundTrip_PreservesTenant_AndSingleTransactionImportsMappedTables()
    {
        var table = $"m{Guid.NewGuid():N}";
        void Configure(DocumentStoreOptions o) => o.ConfigureDocument<Product>(cfg => cfg.Table = table);

        using var source = this.CreateStore(Configure, multiTenant: true);
        await source.Insert(new User { Id = "a1", Name = "A" });
        await source.Insert(new Product { Id = "p1", Title = "Widget" });
        this.tenant = "tenant-b";
        await source.Insert(new User { Id = "b1", Name = "B" });

        using var ms = new MemoryStream();
        await source.ExportAsync(ms);
        ms.Position = 0;
        Assert.Contains("\"tenantId\":\"tenant-a\"", Encoding.UTF8.GetString(ms.ToArray()));

        var targetTable = $"r{Guid.NewGuid():N}";
        using var target = this.CreateStore(o => o.ConfigureDocument<Product>(cfg => cfg.Table = targetTable), multiTenant: true);
        var result = await target.RestoreAsync(ms, new BulkRestoreOptions { SingleTransaction = true });
        Assert.Equal(3, result.DocumentsWritten);

        Assert.NotNull(await target.Get<User>("b1"));
        Assert.Null(await target.Get<User>("a1"));
        this.tenant = "tenant-a";
        Assert.NotNull(await target.Get<User>("a1"));
        Assert.Equal("Widget", (await target.Get<Product>("p1"))!.Title);
    }
}

[Collection("SQLite")]
public class SqliteWriteSafetyConformanceTests(SqliteDatabaseFixture db) : WriteSafetyConformanceTestsBase(db);

[Collection("PostgreSQL")]
public class PostgreSqlWriteSafetyConformanceTests(PostgreSqlDatabaseFixture db) : WriteSafetyConformanceTestsBase(db);

[Collection("MySQL")]
public class MySqlWriteSafetyConformanceTests(MySqlDatabaseFixture db) : WriteSafetyConformanceTestsBase(db);

[Collection("MariaDB")]
public class MariaDbWriteSafetyConformanceTests(MariaDbDatabaseFixture db) : WriteSafetyConformanceTestsBase(db);

[Collection("MSSQL")]
public class SqlServerWriteSafetyConformanceTests(MsSqlDatabaseFixture db) : WriteSafetyConformanceTestsBase(db);

[Collection("Oracle")]
public class OracleWriteSafetyConformanceTests(OracleDatabaseFixture db) : WriteSafetyConformanceTestsBase(db);

[Collection("DuckDB")]
public class DuckDbWriteSafetyConformanceTests(DuckDbDatabaseFixture db) : WriteSafetyConformanceTestsBase(db);

[Collection("CockroachDB")]
public class CockroachDbWriteSafetyConformanceTests(CockroachDbDatabaseFixture db) : WriteSafetyConformanceTestsBase(db)
{
    protected override bool RetryableContentionErrors => true;
}
