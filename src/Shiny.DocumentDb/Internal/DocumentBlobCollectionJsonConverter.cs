using System.Text.Json;
using System.Text.Json.Serialization;

namespace Shiny.DocumentDb.Internal;

/// <summary>
/// Serializes a <see cref="DocumentBlobCollection"/> as a JSON array of blob <b>metadata</b> — each element
/// goes through <see cref="DocumentBlobJsonConverter"/>, so payloads never reach the document body.
/// </summary>
/// <remarks>
/// <para>
/// Elements are written with the store's own <see cref="JsonSerializerOptions"/> (naming policy, null
/// handling) — exactly like a single <see cref="DocumentBlob"/> property — so a query over
/// <c>x.Files.Any(f =&gt; f.Length &gt; n)</c> targets the stored member names. Reads are case-insensitive,
/// so bodies written before this (PascalCase element members) still load.
/// </para>
/// <para>
/// Public with a public parameterless constructor because <c>DocumentSerialization.Generated</c> emits
/// <c>new DocumentBlobCollectionJsonConverter()</c> into the consuming assembly's metadata resolver — where,
/// without the type-level converter, a non-<c>List&lt;T&gt;</c> collection would otherwise be rejected outright.
/// </para>
/// </remarks>
public sealed class DocumentBlobCollectionJsonConverter : JsonConverter<DocumentBlobCollection>
{
    static readonly DocumentBlobJsonConverter BlobConverter = new();

    public override DocumentBlobCollection? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.Null)
            return null;
        if (reader.TokenType != JsonTokenType.StartArray)
            throw new JsonException("Expected StartArray for DocumentBlobCollection.");

        var collection = new DocumentBlobCollection();
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
        {
            var blob = BlobConverter.Read(ref reader, typeof(DocumentBlob), options);
            if (blob != null)
                collection.Add(blob);
        }
        return collection;
    }

    public override void Write(Utf8JsonWriter writer, DocumentBlobCollection value, JsonSerializerOptions options)
    {
        writer.WriteStartArray();
        foreach (var blob in value)
            BlobConverter.Write(writer, blob, options);
        writer.WriteEndArray();
    }
}
