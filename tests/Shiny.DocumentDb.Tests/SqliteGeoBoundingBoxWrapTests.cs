using Microsoft.Data.Sqlite;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Sqlite;
using Xunit;

namespace Shiny.DocumentDb.Tests.Sqlite;

/// <summary>
/// Regression: the radius/distance candidate boxes never wrapped at the antimeridian nor clamped at the
/// poles, so matches across ±180° longitude (or over a pole) were pruned by the bbox prefilter.
/// </summary>
public class SqliteGeoBoundingBoxWrapTests : IDisposable
{
    sealed class Place
    {
        public string Id { get; set; } = "";
        public GeoPoint Location { get; set; }
    }

    sealed class Zone
    {
        public string Id { get; set; } = "";
        public Geometry? Area { get; set; }
    }

    readonly SqliteConnection holdOpen;
    readonly DocumentStore store;

    public SqliteGeoBoundingBoxWrapTests()
    {
        var cs = $"Data Source=geowrap_{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        this.holdOpen = new SqliteConnection(cs);
        this.holdOpen.Open();

        var opts = new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider(cs),
            TableName = $"t{Guid.NewGuid():N}"
        };
        opts.ConfigureDocument<Place>(cfg => cfg.MapSpatialProperty(p => p.Location));
        opts.ConfigureDocument<Zone>(cfg => cfg.MapSpatialProperty(z => z.Area));
        this.store = new DocumentStore(opts);
    }

    public void Dispose()
    {
        this.store.Dispose();
        this.holdOpen.Dispose();
    }

    [Fact]
    public async Task WithinRadius_FindsPointAcrossAntimeridian()
    {
        await this.store.Insert(new Place { Id = "west", Location = new GeoPoint(0, -179.9) });
        await this.store.Insert(new Place { Id = "far", Location = new GeoPoint(0, 0) });

        // (0,179.9) → (0,-179.9) is ~22 km across the antimeridian.
        var results = await this.store.WithinRadius<Place>(new GeoPoint(0, 179.9), 50_000);

        Assert.Equal(new[] { "west" }, results.Select(r => r.Document.Id).ToArray());
    }

    [Fact]
    public async Task WithinRadius_FindsPointOverThePole()
    {
        // Both points are ~110 km from the north pole on opposite meridians (~220 km apart over the pole).
        await this.store.Insert(new Place { Id = "other-side", Location = new GeoPoint(89.0, -170.0) });

        var results = await this.store.WithinRadius<Place>(new GeoPoint(89.0, 10.0), 300_000);

        Assert.Equal(new[] { "other-side" }, results.Select(r => r.Document.Id).ToArray());
    }

    [Fact]
    public async Task NearestNeighbors_FindsPointAcrossAntimeridian()
    {
        await this.store.Insert(new Place { Id = "west", Location = new GeoPoint(0, -179.95) });

        var results = await this.store.NearestNeighbors<Place>(new GeoPoint(0, 179.95), 1);

        Assert.Equal("west", Assert.Single(results).Document.Id);
    }

    [Fact]
    public async Task GeoWithinDistance_FindsGeometryAcrossAntimeridian()
    {
        await this.store.Upsert(new Zone { Id = "west", Area = new GeoPoint(0, -179.9) });
        await this.store.Upsert(new Zone { Id = "far", Area = new GeoPoint(0, 0) });

        Geometry probe = new GeoPoint(0, 179.9);
        var results = await this.store.GeoWithinDistance<Zone>(probe, 50_000);

        Assert.Equal(new[] { "west" }, results.Select(r => r.Document.Id).ToArray());
    }

    [Fact]
    public void BoundingBox_IsNormalized()
    {
        var antimeridian = GeoMath.BoundingBox(new GeoPoint(0, 179.9), 50_000);
        Assert.Equal(-180.0, antimeridian.MinLongitude);
        Assert.Equal(180.0, antimeridian.MaxLongitude);

        var pole = GeoMath.BoundingBox(new GeoPoint(89.9, 0), 50_000);
        Assert.Equal(90.0, pole.MaxLatitude);
        Assert.Equal(-180.0, pole.MinLongitude);
        Assert.Equal(180.0, pole.MaxLongitude);

        var expanded = new GeoBoundingBox(89.9, 0, 89.9, 0).ExpandByMeters(50_000);
        Assert.Equal(90.0, expanded.MaxLatitude);
        Assert.Equal(-180.0, expanded.MinLongitude);

        var local = GeoMath.BoundingBox(new GeoPoint(40, -74), 5_000);
        Assert.True(local.MinLongitude > -75 && local.MaxLongitude < -73);
    }
}
