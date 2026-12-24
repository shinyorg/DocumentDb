using System.Text.Json;
using System.Text.Json.Serialization;

namespace Shiny.DocumentDb.Internal;

/// <summary>
/// Serializes GeoPoint as GeoJSON: {"type":"Point","coordinates":[longitude,latitude]}
/// </summary>
/// <remarks>
/// Public so <c>DocumentSerialization.Generated</c> can emit <c>new GeoPointJsonConverter()</c> into the
/// consuming assembly's metadata resolver.
/// </remarks>
public sealed class GeoPointJsonConverter : JsonConverter<GeoPoint>
{
    public override GeoPoint Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.StartObject)
            throw new JsonException("Expected StartObject for GeoPoint.");

        double lat = 0, lng = 0;

        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
                return new GeoPoint(lat, lng);

            if (reader.TokenType == JsonTokenType.PropertyName)
            {
                var propertyName = reader.GetString();
                reader.Read();

                if (string.Equals(propertyName, "coordinates", StringComparison.OrdinalIgnoreCase))
                    (lng, lat) = ReadCoordinates(ref reader);
                else
                    reader.Skip(); // "type", "crs", "bbox", foreign members — skip whole values, nested or not
            }
        }

        throw new JsonException("Unexpected end of JSON for GeoPoint.");
    }

    // [longitude, latitude, (altitude...)] — extra positions (altitude, measure) are skipped.
    static (double Longitude, double Latitude) ReadCoordinates(ref Utf8JsonReader reader)
    {
        if (reader.TokenType != JsonTokenType.StartArray)
            throw new JsonException("Expected array for coordinates.");

        reader.Read();
        var lng = reader.GetDouble();
        reader.Read();
        var lat = reader.GetDouble();
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
            reader.Skip();
        return (lng, lat);
    }

    public override void Write(Utf8JsonWriter writer, GeoPoint value, JsonSerializerOptions options)
    {
        writer.WriteStartObject();
        writer.WriteString("type", "Point");
        writer.WriteStartArray("coordinates");
        writer.WriteNumberValue(value.Longitude);
        writer.WriteNumberValue(value.Latitude);
        writer.WriteEndArray();
        writer.WriteEndObject();
    }
}
