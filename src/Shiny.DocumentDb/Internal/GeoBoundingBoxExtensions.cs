namespace Shiny.DocumentDb.Internal;

static class GeoBoundingBoxExtensions
{
    public static bool Contains(this GeoBoundingBox box, GeoPoint p)
        => p.Latitude >= box.MinLatitude && p.Latitude <= box.MaxLatitude &&
           p.Longitude >= box.MinLongitude && p.Longitude <= box.MaxLongitude;

    public static bool Intersects(this GeoBoundingBox a, GeoBoundingBox b)
        => a.MinLatitude <= b.MaxLatitude && a.MaxLatitude >= b.MinLatitude &&
           a.MinLongitude <= b.MaxLongitude && a.MaxLongitude >= b.MinLongitude;

    /// <summary>
    /// Expands the box by an approximate metric distance (degrees derived from meters). The result is
    /// normalized (see <see cref="GeoMath.Normalize"/>): latitude clamped, longitude widened to the full
    /// range when the expansion reaches a pole or crosses the antimeridian.
    /// </summary>
    public static GeoBoundingBox ExpandByMeters(this GeoBoundingBox box, double meters)
    {
        const double metersPerDegLat = 111_320.0;
        var latExpand = meters / metersPerDegLat;
        // Use the latitude furthest from the equator: meridians converge there, so it needs the widest
        // longitude expansion (the mid-latitude would under-expand tall or near-polar boxes).
        var extremeLat = Math.Min(90.0, Math.Max(Math.Abs(box.MinLatitude - latExpand), Math.Abs(box.MaxLatitude + latExpand)));
        var cos = Math.Cos(extremeLat * Math.PI / 180.0);
        var lngExpand = cos <= 1e-12 ? 180.0 : meters / (metersPerDegLat * cos);

        return GeoMath.Normalize(
            box.MinLatitude - latExpand,
            box.MinLongitude - lngExpand,
            box.MaxLatitude + latExpand,
            box.MaxLongitude + lngExpand);
    }
}
