namespace Shiny.DocumentDb.Internal;

static class GeoMath
{
    const double EarthRadiusMeters = 6_371_000.0;

    /// <summary>
    /// Calculates the Haversine distance in meters between two geographic points.
    /// </summary>
    public static double HaversineDistance(GeoPoint a, GeoPoint b)
    {
        var dLat = ToRadians(b.Latitude - a.Latitude);
        var dLon = ToRadians(b.Longitude - a.Longitude);

        var aLat = ToRadians(a.Latitude);
        var bLat = ToRadians(b.Latitude);

        var h = Math.Sin(dLat / 2) * Math.Sin(dLat / 2) +
                Math.Cos(aLat) * Math.Cos(bLat) *
                Math.Sin(dLon / 2) * Math.Sin(dLon / 2);

        var c = 2 * Math.Atan2(Math.Sqrt(h), Math.Sqrt(1 - h));
        return EarthRadiusMeters * c;
    }

    /// <summary>
    /// Calculates a bounding box that contains all points within the given radius of the center.
    /// The box is a candidate pre-filter only (callers refine with an exact distance), so it is
    /// normalized to valid coordinates and widened to the full longitude range whenever it would
    /// cross the antimeridian or reach a pole.
    /// </summary>
    public static GeoBoundingBox BoundingBox(GeoPoint center, double radiusMeters)
    {
        var angular = radiusMeters / EarthRadiusMeters;
        var latDelta = angular * (180.0 / Math.PI);

        // Exact longitude half-width of a spherical cap (asin(sin d / cos φ)); when the ratio reaches 1
        // the cap covers every meridian.
        var cos = Math.Cos(ToRadians(center.Latitude));
        var ratio = cos <= 1e-12 ? 2.0 : Math.Sin(Math.Min(angular, Math.PI / 2)) / cos;
        var lngDelta = angular >= Math.PI / 2 || ratio >= 1.0 ? 360.0 : Math.Asin(ratio) * (180.0 / Math.PI);

        return Normalize(
            center.Latitude - latDelta,
            center.Longitude - lngDelta,
            center.Latitude + latDelta,
            center.Longitude + lngDelta);
    }

    /// <summary>
    /// Normalizes a (possibly overflowing) candidate box: latitude is clamped to [-90, 90]; when the box
    /// reaches a pole, spans 180° or more of longitude, or crosses the antimeridian, the longitude range is
    /// widened to the full [-180, 180]. A safe over-approximation — the exact refine filters the candidates —
    /// that keeps the single-box SQL prefilter correct without split-box support.
    /// </summary>
    public static GeoBoundingBox Normalize(double minLat, double minLng, double maxLat, double maxLng)
    {
        var reachesPole = minLat <= -90.0 || maxLat >= 90.0;
        var clampedMinLat = Math.Max(minLat, -90.0);
        var clampedMaxLat = Math.Min(maxLat, 90.0);
        var fullLongitude = reachesPole || maxLng - minLng >= 360.0 || minLng < -180.0 || maxLng > 180.0;

        return fullLongitude
            ? new GeoBoundingBox(clampedMinLat, -180.0, clampedMaxLat, 180.0)
            : new GeoBoundingBox(clampedMinLat, minLng, clampedMaxLat, maxLng);
    }

    static double ToRadians(double degrees) => degrees * (Math.PI / 180.0);
}
