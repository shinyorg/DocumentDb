using System.Text.Json;

namespace Shiny.DocumentDb;

/// <summary>
/// App-wide defaults for document stores.
/// </summary>
public static class DocumentStoreDefaults
{
    static JsonSerializerOptions jsonSerializerOptions = CreateJsonSerializerOptions();


    /// <summary>
    /// The JSON options a store starts from when its own options class has no <c>JsonSerializerOptions</c> set:
    /// camel case, not indented, unless you replace them. Set this once at startup, before any store is built.
    /// Each store takes a copy, so what one store adds (converters, encryption modifiers) never reaches another.
    /// It is also what <see cref="IDocumentStore.JsonSerializerOptions"/> returns for a store that doesn't say
    /// which options it uses.
    /// </summary>
    public static JsonSerializerOptions JsonSerializerOptions
    {
        get => jsonSerializerOptions;
        set => jsonSerializerOptions = value ?? throw new ArgumentNullException(nameof(value));
    }


    static JsonSerializerOptions CreateJsonSerializerOptions() => new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false
    };
}
