using System.Text;
using Microsoft.Data.Sqlite;
using Shiny.DocumentDb.Sqlite;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests.Sqlite;

/// <summary>
/// SQLite coverage for write-safety fixes that need a provider-specific surface: tenant scoping of the store-level
/// search primitives and blob reads, shared-connection init recovery, and single-write atomicity with history.
/// </summary>
[Collection("SQLite")]
public sealed class SqliteWriteSafetyTests : IDisposable
{
    public sealed class Place
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public GeoPoint Location { get; set; }
    }

    public sealed class Article
    {
        public string Id { get; set; } = "";
        public string Title { get; set; } = "";
    }

    readonly string connectionString = $"Data Source=ws_{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
    readonly SqliteConnection holdOpen;
    readonly List<string> files = [];
    string tenant = "tenant-a";

    public SqliteWriteSafetyTests()
    {
        this.holdOpen = new SqliteConnection(this.connectionString);
        this.holdOpen.Open();
    }

    public void Dispose()
    {
        this.holdOpen.Dispose();
        foreach (var file in this.files.Where(File.Exists))
            File.Delete(file);
    }

    DocumentStore TenantStore(Action<DocumentStoreOptions> configure, IDatabaseProvider? provider = null)
    {
        var options = new DocumentStoreOptions
        {
            DatabaseProvider = provider ?? new SqliteDatabaseProvider(this.connectionString),
            TableName = $"t{Guid.NewGuid():N}",
            TenantIdAccessor = () => this.tenant
        };
        configure(options);
        return new DocumentStore(options);
    }

    static readonly GeoPoint TimesSquare = new(40.7580, -73.9855);

    [Fact]
    public async Task SpatialSearches_AreTenantScoped()
    {
        using var store = this.TenantStore(o => o.ConfigureDocument<Place>(cfg => cfg.MapSpatialProperty(p => p.Location)));
        await store.Insert(new Place { Id = "a", Name = "A", Location = TimesSquare });
        this.tenant = "tenant-b";
        await store.Insert(new Place { Id = "b", Name = "B", Location = new GeoPoint(40.7581, -73.9856) });

        Assert.Equal(["b"], (await store.WithinRadius<Place>(TimesSquare, 5_000)).Select(r => r.Document.Id));
        Assert.Equal(["b"], (await store.WithinBoundingBox<Place>(new GeoBoundingBox(40.65, -74.10, 40.80, -73.90))).Select(r => r.Id));
        Assert.Equal(["b"], (await store.NearestNeighbors<Place>(TimesSquare, 5)).Select(r => r.Document.Id));
        // A caller filter still combines with the tenant predicate.
        Assert.Empty(await store.WithinRadius<Place>(TimesSquare, 5_000, x => x.Name == "A"));
    }

    [Fact]
    public async Task SetProperty_OnSpatialProperty_ResyncsTheIndex()
    {
        using var store = this.TenantStore(o => o.ConfigureDocument<Place>(cfg => cfg.MapSpatialProperty(p => p.Location)));
        await store.Insert(new Place { Id = "p", Name = "P", Location = new GeoPoint(33.9416, -118.4085) });
        Assert.Empty(await store.WithinRadius<Place>(TimesSquare, 5_000));

        Assert.True(await store.SetProperty<Place>("p", x => x.Location, TimesSquare));

        Assert.Equal(["p"], (await store.WithinRadius<Place>(TimesSquare, 5_000)).Select(r => r.Document.Id));
    }

    [Fact]
    public async Task FullTextSearch_IsTenantScoped()
    {
        using var store = this.TenantStore(o => o.ConfigureDocument<Article>(cfg => cfg.MapFullTextProperty([a => a.Title])));
        await store.Insert(new Article { Id = "a", Title = "orleans storage" });
        this.tenant = "tenant-b";
        await store.Insert(new Article { Id = "b", Title = "orleans actors" });

        Assert.Equal(["b"], (await store.FullTextSearch<Article>("orleans")).Select(r => r.Document.Id));
    }

    [Fact]
    public async Task NearestVectors_IsTenantScoped()
    {
        var binary = SqliteDatabaseFixture.FindVec0BinaryPath();
        if (binary == null)
        {
            Assert.Skip("sqlite-vec native binary not present next to test assembly.");
            return;
        }

        var provider = new SqliteDatabaseProvider(this.connectionString) { EnableVectorExtension = true, VectorExtensionPath = binary };
        using var store = this.TenantStore(o => o.ConfigureDocument<VectorDoc>(cfg => cfg.MapVectorProperty(x => x.Embedding, 4, VectorDistance.Cosine)), provider);
        await store.Insert(new VectorDoc { Id = "a", Embedding = VectorDoc.V(1, 0, 0, 0) });
        this.tenant = "tenant-b";
        await store.Insert(new VectorDoc { Id = "b", Embedding = VectorDoc.V(0, 1, 0, 0) });

        Assert.Equal(["b"], (await store.NearestVectors<VectorDoc>(VectorDoc.V(1, 0, 0, 0), 5)).Select(r => r.Document.Id));
    }

    [Fact]
    public async Task GetBlob_OfAnotherTenantsDocument_ReturnsNull()
    {
        using var store = this.TenantStore(o => o.ConfigureDocument<BlobDoc>(cfg => cfg.MapBlob(x => x.Pdf)));
        await store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Encoding.UTF8.GetBytes("secret")) });
        var blobs = (IBlobDocumentStore)store;
        Assert.NotNull(await blobs.GetBlob<BlobDoc>("b1", "Pdf"));

        this.tenant = "tenant-b";
        Assert.Null(await blobs.GetBlob<BlobDoc>("b1", "Pdf"));
    }

    [Fact]
    public async Task SharedConnectionInit_Failure_IsRetriedFromScratch()
    {
        var path = Path.Combine(Path.GetTempPath(), $"init_{Guid.NewGuid():N}.db");
        this.files.Add(path);
        var options = new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider($"Data Source={path}")
            {
                EnableVectorExtension = true,
                VectorExtensionPath = Path.Combine(Path.GetTempPath(), $"missing_{Guid.NewGuid():N}")
            }
        };
        options.ConfigureDocument<VectorDoc>(cfg => cfg.MapVectorProperty(x => x.Embedding, 4, VectorDistance.Cosine));
        using var store = new DocumentStore(options);

        var first = await Assert.ThrowsAnyAsync<Exception>(() => store.Get<VectorDoc>("x"));
        // Regression: the connection was left open after the failed extension load, so the retry failed with
        // "connection already open" instead of re-running (and re-reporting) the real init failure.
        var second = await Assert.ThrowsAnyAsync<Exception>(() => store.Get<VectorDoc>("x"));
        Assert.Equal(first.GetType(), second.GetType());
        Assert.Equal(first.Message, second.Message);
    }

    [Fact]
    public async Task SingleWrite_WithHistory_IsAtomic()
    {
        var options = new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider(this.connectionString),
            TableName = $"t{Guid.NewGuid():N}"
        };
        options.ConfigureDocument<User>(cfg => cfg.MapTemporal());
        using var store = new DocumentStore(options);
        await store.Insert(new User { Id = "u1", Name = "Before" });

        // Break the history sidecar behind the store's back: the body write succeeds, the history write fails.
        await using (var cmd = this.holdOpen.CreateCommand())
        {
            cmd.CommandText = $"DROP TABLE \"{options.TableName}_history\";";
            await cmd.ExecuteNonQueryAsync();
        }

        await Assert.ThrowsAnyAsync<Exception>(() => store.Update(new User { Id = "u1", Name = "After" }));
        Assert.Equal("Before", (await store.Get<User>("u1"))!.Name);
    }
}
