using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;

namespace Shiny.DocumentDb;

public sealed class JsonPatchDocument<T> where T : class
{
    readonly JsonSerializerOptions? options;

    public IReadOnlyList<JsonPatchOperation> Operations { get; }

    public JsonPatchDocument(IReadOnlyList<JsonPatchOperation> operations, JsonSerializerOptions? options = null)
    {
        Operations = operations;
        this.options = options;
    }

    public T ApplyTo(T target, JsonTypeInfo<T> typeInfo)
    {
        var node = JsonSerializer.SerializeToNode(target, typeInfo)
            ?? throw new InvalidOperationException("Serialization produced null.");
        node = ApplyOperations(node);
        return JsonSerializer.Deserialize(node, typeInfo)
            ?? throw new InvalidOperationException("Deserialization produced null.");
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when JsonTypeInfo is not provided.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when JsonTypeInfo is not provided.")]
    public T ApplyTo(T target, JsonSerializerOptions? options = null)
    {
        var opts = options ?? this.options;
        var node = JsonSerializer.SerializeToNode(target, opts)
            ?? throw new InvalidOperationException("Serialization produced null.");
        node = ApplyOperations(node);
        return JsonSerializer.Deserialize<T>(node, opts!)
            ?? throw new InvalidOperationException("Deserialization produced null.");
    }

    /// <summary>
    /// Applies the operations with RFC 6902 semantics: <c>add</c> inserts into arrays (with <c>-</c> appending)
    /// and adds-or-sets object members; <c>remove</c>, <c>replace</c>, <c>move</c>/<c>copy</c> sources and
    /// <c>test</c> require the target to exist. An invalid target throws <see cref="InvalidOperationException"/>.
    /// </summary>
    JsonNode ApplyOperations(JsonNode root)
    {
        JsonNode? current = root;
        foreach (var op in Operations)
            current = ApplyOp(current, op);

        return current ?? throw new InvalidOperationException("The patch replaced the document with null.");
    }

    static JsonNode? ApplyOp(JsonNode? root, JsonPatchOperation op)
    {
        var segments = ParsePath(op.Path);
        switch (op.Op)
        {
            case "add":
                return Add(root, segments, ToNode(op.Value), op.Path);

            case "replace":
                return Replace(root, segments, ToNode(op.Value), op.Path);

            case "remove":
                Remove(root, segments, op.Path);
                return root;

            case "copy":
            {
                var from = RequireFrom(op);
                var copied = Resolve(root, ParsePath(from), from)?.DeepClone();
                return Add(root, segments, copied, op.Path);
            }

            case "move":
            {
                var from = RequireFrom(op);
                if (op.Path.StartsWith(from + "/", StringComparison.Ordinal))
                    throw new InvalidOperationException($"Cannot move '{from}' into its own child '{op.Path}'.");

                if (from == op.Path)
                    return root;

                var fromSegments = ParsePath(from);
                var moved = Resolve(root, fromSegments, from)?.DeepClone();
                Remove(root, fromSegments, from);
                return Add(root, segments, moved, op.Path);
            }

            case "test":
            {
                var actual = Resolve(root, segments, op.Path);
                if (!JsonNode.DeepEquals(actual, ToNode(op.Value)))
                    throw new InvalidOperationException($"Test operation failed for path '{op.Path}'.");
                return root;
            }

            default:
                throw new NotSupportedException($"Unsupported patch operation: {op.Op}");
        }
    }

    static string RequireFrom(JsonPatchOperation op)
        => op.From ?? throw new InvalidOperationException($"The '{op.Op}' operation requires a 'from' path.");

    static JsonNode? ToNode(JsonElement? value)
        => value.HasValue ? JsonNode.Parse(value.Value.GetRawText()) : null;

    static string[] ParsePath(string path)
    {
        // RFC 6901: "" is the whole document; every other pointer starts with '/'.
        if (string.IsNullOrEmpty(path))
            return [];

        if (path[0] != '/')
            throw new InvalidOperationException($"Invalid JSON Pointer '{path}': it must be empty or start with '/'.");

        // Split on '/', then un-escape each reference token ('~1' → '/' and '~0' → '~', in that order —
        // the reverse of escaping).
        var segments = path[1..].Split('/');
        for (var i = 0; i < segments.Length; i++)
            segments[i] = segments[i].Replace("~1", "/").Replace("~0", "~");
        return segments;
    }

    // RFC 6901 array index: "0" or a digit sequence without a leading zero.
    static bool TryParseIndex(string token, out int index)
    {
        index = -1;
        var wellFormed = token.Length > 0
            && token.All(char.IsAsciiDigit)
            && (token.Length == 1 || token[0] != '0');
        return wellFormed && int.TryParse(token, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out index);
    }

    static JsonNode? Resolve(JsonNode? root, string[] segments, string path)
    {
        var current = root;
        foreach (var seg in segments)
            current = Child(current, seg, path);
        return current;
    }

    static JsonNode? Child(JsonNode? current, string seg, string path)
    {
        if (current is JsonObject obj)
        {
            if (!obj.TryGetPropertyValue(seg, out var value))
                throw new InvalidOperationException($"Path '{path}' not found: member '{seg}' does not exist.");
            return value;
        }

        if (current is JsonArray arr)
        {
            if (!TryParseIndex(seg, out var idx) || idx >= arr.Count)
                throw new InvalidOperationException($"Path '{path}' not found: '{seg}' is not a valid index into an array of {arr.Count}.");
            return arr[idx];
        }

        throw new InvalidOperationException($"Path '{path}' not found: cannot navigate '{seg}' into a scalar.");
    }

    static JsonNode? Add(JsonNode? root, string[] segments, JsonNode? value, string path)
    {
        if (segments.Length == 0)
            return value;

        var parent = Resolve(root, segments[..^1], path);
        var key = segments[^1];

        if (parent is JsonObject obj)
        {
            obj[key] = value;
        }
        else if (parent is JsonArray arr)
        {
            if (key == "-")
            {
                arr.Add(value);
            }
            else
            {
                if (!TryParseIndex(key, out var idx) || idx > arr.Count)
                    throw new InvalidOperationException($"Cannot add at '{path}': '{key}' is not a valid insertion index into an array of {arr.Count}.");
                arr.Insert(idx, value);
            }
        }
        else
        {
            throw new InvalidOperationException($"Cannot add at '{path}': the parent is not an object or array.");
        }

        return root;
    }

    static JsonNode? Replace(JsonNode? root, string[] segments, JsonNode? value, string path)
    {
        if (segments.Length == 0)
            return value;

        var parent = Resolve(root, segments[..^1], path);
        var key = segments[^1];

        // Child() throws when the target does not exist — replace never creates.
        Child(parent, key, path);
        if (parent is JsonObject obj)
        {
            obj[key] = value;
        }
        else
        {
            TryParseIndex(key, out var idx);
            ((JsonArray)parent!)[idx] = value;
        }

        return root;
    }

    static void Remove(JsonNode? root, string[] segments, string path)
    {
        if (segments.Length == 0)
            throw new InvalidOperationException("Cannot remove the root node.");

        var parent = Resolve(root, segments[..^1], path);
        var key = segments[^1];

        Child(parent, key, path);
        if (parent is JsonObject obj)
        {
            obj.Remove(key);
        }
        else
        {
            TryParseIndex(key, out var idx);
            ((JsonArray)parent!).RemoveAt(idx);
        }
    }
}
