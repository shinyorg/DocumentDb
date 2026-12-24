using System.Text.Json;
using System.Text.Json.Serialization;
using Shiny.DocumentDb.Extensions.AI;
using ShinyDocDbMyAdmin.Providers;

namespace ShinyDocDbMcp;

/// <summary>
/// What the server was asked to expose. Assembled from the command line, optionally from a JSON config file,
/// and — for a saved connection — from the admin tool's profile store.
/// </summary>
sealed class McpToolConfig
{
    public string? Profile { get; set; }
    public ProviderKind? Provider { get; set; }
    public string? ConnectionString { get; set; }
    public string? Password { get; set; }
    public string Table { get; set; } = "documents";
    public bool AllowWrites { get; set; }
    public int MaxPageSize { get; set; } = 100;

    /// <summary>
    /// The collections to expose. Empty means "discover them" — every stored <c>TypeName</c> becomes an
    /// open-field collection.
    /// </summary>
    public List<McpCollectionConfig> Collections { get; set; } = new();

    public static McpToolConfig Parse(string[] args)
    {
        var config = new McpToolConfig();
        string? configPath = null;
        string? types = null;
        string? writable = null;
        string? table = null;
        int? maxPageSize = null;

        for (var i = 0; i < args.Length; i++)
        {
            var value = i + 1 < args.Length ? args[i + 1] : null;
            switch (args[i])
            {
                case "--profile":
                    config.Profile = Require(value, "--profile");
                    i++;
                    break;
                case "--provider":
                    config.Provider = ParseProvider(Require(value, "--provider"));
                    i++;
                    break;
                case "--connection":
                    config.ConnectionString = Require(value, "--connection");
                    i++;
                    break;
                case "--password":
                    config.Password = Require(value, "--password");
                    i++;
                    break;
                case "--table":
                    table = Require(value, "--table");
                    i++;
                    break;
                case "--types":
                    types = Require(value, "--types");
                    i++;
                    break;
                case "--writable":
                    writable = Require(value, "--writable");
                    i++;
                    break;
                case "--max-page-size":
                    maxPageSize = ParsePositiveInt(Require(value, "--max-page-size"), "--max-page-size");
                    i++;
                    break;
                case "--config":
                    configPath = Require(value, "--config");
                    i++;
                    break;
                case "--allow-writes":
                    config.AllowWrites = true;
                    break;
                case "--help" or "-h":
                    throw new UsageException(null);
                default:
                    throw new UsageException($"Unknown argument '{args[i]}'.");
            }
        }

        if (configPath != null)
        {
            var file = JsonSerializer.Deserialize(
                File.ReadAllText(configPath),
                McpToolJsonContext.Default.McpToolConfig)
                ?? throw new UsageException($"'{configPath}' is empty or not a JSON object.");

            // Command-line arguments win over the file — the file is the shape of the exposure, the command
            // line is which database you pointed it at today.
            file.Profile = config.Profile ?? file.Profile;
            file.Provider = config.Provider ?? file.Provider;
            file.ConnectionString = config.ConnectionString ?? file.ConnectionString;
            file.Password = config.Password ?? file.Password;
            file.AllowWrites |= config.AllowWrites;
            config = file;
        }

        // Applied after the file for the same reason: an explicit command-line value always wins.
        if (table != null)
            config.Table = table;

        if (maxPageSize != null)
            config.MaxPageSize = maxPageSize.Value;

        if (types != null)
            config.Collections = Narrow(config.Collections, SplitList(types));

        if (writable != null)
            config.Collections = OptIntoWrites(config.Collections, SplitList(writable));

        if (config.Profile is null && (config.Provider is null || string.IsNullOrWhiteSpace(config.ConnectionString)))
            throw new UsageException("Supply either --profile <name>, or --provider <kind> --connection <string>.");

        if (config.MaxPageSize <= 0)
            throw new UsageException("--max-page-size must be positive.");

        return config;
    }

    /// <summary>
    /// What one collection may do. Reads always; writes only when BOTH locks are open — the server-wide
    /// <see cref="AllowWrites"/> and the collection's own <see cref="McpCollectionConfig.Writes"/> — and never
    /// on a scoped collection (a raw body on the schema-free lane cannot be checked against its scope).
    /// </summary>
    public DocumentAICapabilities CapabilitiesFor(McpCollectionConfig? declared)
    {
        var scoped = !string.IsNullOrWhiteSpace(declared?.Where);
        if (!this.AllowWrites || scoped || declared is null)
            return DocumentAICapabilities.ReadOnly;

        return DocumentAICapabilities.ReadOnly | declared.WriteCapabilities();
    }

    /// <summary>
    /// <c>--types</c> narrows the exposure; it does not redefine it. A name the config file already declares
    /// keeps its declaration (scope, fields, write opt-in); a name it does not gets an open-field collection.
    /// </summary>
    static List<McpCollectionConfig> Narrow(List<McpCollectionConfig> declared, IReadOnlyList<string> names)
        => names
            .Select(name => declared.FirstOrDefault(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase))
                            ?? new McpCollectionConfig { Name = name })
            .ToList();

    /// <summary><c>--writable A,B</c>: the per-collection write opt-in, from the command line.</summary>
    static List<McpCollectionConfig> OptIntoWrites(List<McpCollectionConfig> declared, IReadOnlyList<string> names)
    {
        var result = declared.ToList();
        var missing = names.Where(name => !result.Any(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase)));
        result.AddRange(missing.Select(name => new McpCollectionConfig { Name = name }).ToList());

        var optedIn = result.Where(c => names.Contains(c.Name, StringComparer.OrdinalIgnoreCase));
        foreach (var collection in optedIn)
            collection.Writes = [.. McpCollectionConfig.AllWrites];

        return result;
    }

    static string[] SplitList(string value)
        => value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    static int ParsePositiveInt(string value, string name)
        => int.TryParse(value, out var parsed)
            ? parsed
            : throw new UsageException($"{name} must be a whole number (got '{value}').");

    static string Require(string? value, string name)
        => value is null || value.StartsWith("--", StringComparison.Ordinal)
            ? throw new UsageException($"{name} needs a value.")
            : value;

    static ProviderKind ParseProvider(string name)
        => Enum.TryParse<ProviderKind>(name, ignoreCase: true, out var kind)
            ? kind
            : throw new UsageException(
                $"Unknown provider '{name}'. Known: {string.Join(", ", Enum.GetNames<ProviderKind>())}.");
}

sealed class McpCollectionConfig
{
    /// <summary>The stored <c>TypeName</c> discriminator, which is also the tool slug.</summary>
    public string Name { get; set; } = "";

    public string IdProperty { get; set; } = "id";
    public string? Description { get; set; }

    /// <summary>A non-removable string-grammar clause, e.g. <c>tenantId == 'acme'</c>. Read-only by nature.</summary>
    public string? Where { get; set; }

    /// <summary>Declared fields. Empty means open-field mode (the model may name any path).</summary>
    public List<McpFieldConfig> Fields { get; set; } = new();

    /// <summary>
    /// The write operations this collection opts into — any of <c>insert</c>, <c>update</c>, <c>delete</c>.
    /// Empty (the default) keeps it read-only even under <c>--allow-writes</c>; both locks must be open.
    /// </summary>
    public List<string> Writes { get; set; } = new();

    internal static readonly string[] AllWrites = ["insert", "update", "delete"];

    internal DocumentAICapabilities WriteCapabilities()
        => this.Writes.Aggregate(DocumentAICapabilities.None, (caps, write) => caps | ParseWrite(write));

    DocumentAICapabilities ParseWrite(string write) => write.Trim().ToLowerInvariant() switch
    {
        "insert" => DocumentAICapabilities.Insert,
        "update" => DocumentAICapabilities.Update,
        "delete" => DocumentAICapabilities.Delete,
        _ => throw new UsageException(
            $"Collection '{this.Name}' lists unknown write '{write}'. Known: {string.Join(", ", AllWrites)}.")
    };
}

sealed class McpFieldConfig
{
    public string Path { get; set; } = "";
    public string Type { get; set; } = "string";
    public string? Description { get; set; }
}

sealed class UsageException(string? message) : Exception(message ?? "");

[JsonSourceGenerationOptions(PropertyNameCaseInsensitive = true, PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(McpToolConfig))]
partial class McpToolJsonContext : JsonSerializerContext;
