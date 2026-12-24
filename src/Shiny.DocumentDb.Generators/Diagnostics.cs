using Microsoft.CodeAnalysis;

namespace Shiny.DocumentDb.Generators;

static class Diagnostics
{
    const string Category = "Shiny.DocumentDb";

    public static readonly DiagnosticDescriptor NotPartial = new(
        "DDB001",
        "DocumentContext must be partial",
        "'{0}' is decorated with [Document] but is not declared 'partial'; the source generator cannot extend it",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor NotDocumentContext = new(
        "DDB002",
        "Type must derive from DocumentContext",
        "'{0}' is decorated with [Document] but does not derive from Shiny.DocumentDb.DocumentContext",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor DuplicateSetName = new(
        "DDB003",
        "Duplicate document set name",
        "Two [Document] declarations on '{0}' resolve to the same set name '{1}'; set 'Set =' on one of them to disambiguate",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UnsupportedContextShape = new(
        "DDB004",
        "Unsupported DocumentContext declaration",
        "'{0}' cannot be extended by the DocumentContext generator: {1}",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UnsupportedGeneratedType = new(
        "DDB005",
        "Type not supported by Generated serialization",
        "'{0}' cannot use DocumentSerialization.Generated ({1}); set JsonContext = typeof(YourJsonContext) on the [Document] instead",
        Category,
        DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    // ── String-grammar filters (FilterStringAnalyzer) ───────────────────────
    // Warnings rather than errors: the analyzer mirrors the runtime grammar, and a mirror should never be what stops a
    // build. Raise them with .editorconfig (dotnet_diagnostic.DDB010.severity = error) to fail the build instead.

    public static readonly DiagnosticDescriptor UnknownFilterField = new(
        "DDB010",
        "Unknown field in a filter string",
        "'{0}' is not a property of '{1}'; this filter will throw when the query is built",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor FilterSyntax = new(
        "DDB011",
        "Filter string does not parse",
        "Filter syntax error: {0}",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UnknownFilterFunction = new(
        "DDB012",
        "Unknown function in a filter string",
        "'{0}' is not a filter function",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor PlaceholderOutOfRange = new(
        "DDB013",
        "Compiled filter placeholder out of range",
        "Placeholder {0} is out of range; this compiled filter takes {1} argument(s)",
        Category,
        DiagnosticSeverity.Warning,
        isEnabledByDefault: true);
}
