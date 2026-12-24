using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Shiny.DocumentDb.Internal;

namespace Shiny.DocumentDb.AzureTable;

/// <summary>A promoted/indexed property — a scalar written as a native top-level Table column
/// alongside <c>Data</c> so OData <c>$filter</c> pushdown and secondary lookups can target it.</summary>
internal sealed class IndexedMapping
{
    public required string ClrPath { get; init; }        // e.g. "Status" or "Address.City"
    public required string[] JsonSegments { get; init; } // resolved via naming policy
    public required string ColumnName { get; init; }     // e.g. "idx_status"
}

/// <summary>A single translatable comparison over a promoted column (<c>column op value</c>). <c>Floating</c> marks a
/// comparison against a floating-point property, whose stored column type follows the value (an integral value is
/// written as Int64, a fractional one as Double).</summary>
internal readonly record struct PromotedClause(string Column, string Op, object? Value, bool Floating = false);

internal static class AzureTablePromoted
{
    /// <summary>The envelope columns every document row carries — what a <see cref="DocumentMetadata"/> filter targets.</summary>
    public const string CreatedAtColumn = "CreatedAt";
    public const string UpdatedAtColumn = "UpdatedAt";

    /// <summary>
    /// The stored text of an envelope timestamp — fixed-width round-trip ISO-8601 at UTC, so it keeps every tick and
    /// its string order is instant order (which is what lets a metadata comparison push down as a string compare).
    /// </summary>
    public static string FormatTimestamp(DateTimeOffset value)
        => value.ToUniversalTime().ToString("o", CultureInfo.InvariantCulture);

    /// <summary>Extracts the CLR member path (outer→inner) from a <c>x =&gt; x.A.B</c> expression.</summary>
    public static string[] ExtractPath(LambdaExpression property)
    {
        var body = property.Body;
        if (body is UnaryExpression { NodeType: ExpressionType.Convert } u)
            body = u.Operand;

        var segments = new List<string>();
        while (body is MemberExpression m)
        {
            segments.Add(m.Member.Name);
            body = m.Expression!;
        }
        if (segments.Count == 0)
            throw new ArgumentException("MapIndexedProperty requires a property access expression (e.g. x => x.Status).");
        segments.Reverse();
        return segments.ToArray();
    }

    public static IndexedMapping Build(string[] clrSegments, JsonSerializerOptions jsonOptions)
    {
        var jsonSegs = clrSegments
            .Select(s => jsonOptions.PropertyNamingPolicy?.ConvertName(s) ?? s)
            .ToArray();
        return new IndexedMapping
        {
            ClrPath = string.Join('.', clrSegments),
            JsonSegments = jsonSegs,
            ColumnName = "idx_" + string.Join('_', jsonSegs).Replace('-', '_')
        };
    }

    /// <summary>Reads the promoted value out of the serialized body so it can be written as a native column.</summary>
    public static object? ReadValue(JsonObject data, IndexedMapping mapping)
    {
        JsonNode? node = data;
        foreach (var seg in mapping.JsonSegments)
        {
            if (node is not JsonObject obj || obj[seg] is not { } next)
                return null;
            node = next;
        }
        if (node is not JsonValue v)
            return null;

        if (v.TryGetValue<long>(out var l)) return l;
        if (v.TryGetValue<double>(out var d)) return d;
        if (v.TryGetValue<bool>(out var b)) return b;
        if (v.TryGetValue<string>(out var s)) return s;
        return v.ToJsonString();
    }

    /// <summary>Pulls the AND-conjoined comparisons on promoted columns — and on the <see cref="DocumentMetadata"/>
    /// timestamps, which read the envelope columns — out of the predicates. The
    /// caller still evaluates the full predicate client-side, so an incomplete translation only
    /// widens the candidate set — it never drops a matching document.</summary>
    public static List<PromotedClause> ExtractClauses<T>(
        IEnumerable<Expression<Func<T, bool>>> predicates,
        IReadOnlyDictionary<string, IndexedMapping> byClrPath)
    {
        var clauses = new List<PromotedClause>();
        foreach (var p in predicates)
            Walk(p.Body, p.Parameters[0], byClrPath, clauses);
        return clauses;
    }

    static void Walk(Expression body, ParameterExpression param, IReadOnlyDictionary<string, IndexedMapping> byClrPath, List<PromotedClause> acc)
    {
        if (body is BinaryExpression { NodeType: ExpressionType.AndAlso } and)
        {
            Walk(and.Left, param, byClrPath, acc);
            Walk(and.Right, param, byClrPath, acc);
            return;
        }

        // != is never pushed down: a document whose property is null has no promoted column at all, and an OData
        // comparison against a missing property is false — so `ne` would drop documents the predicate keeps.
        if (body is BinaryExpression cmp && cmp.NodeType != ExpressionType.NotEqual && TryOp(cmp.NodeType, out var op))
        {
            if (TryClause(cmp.Left, cmp.Right, op, param, byClrPath, out var c) ||
                TryClause(cmp.Right, cmp.Left, Flip(op), param, byClrPath, out c))
                acc.Add(c);
        }
    }

    static bool TryClause(Expression memberSide, Expression valueSide, string op, ParameterExpression param, IReadOnlyDictionary<string, IndexedMapping> byClrPath, out PromotedClause clause)
    {
        clause = default;
        var envelope = EnvelopeColumn(memberSide, param);
        var column = envelope;
        if (column == null)
        {
            var path = MemberPath(memberSide, param);
            if (path == null || !byClrPath.TryGetValue(path, out var mapping))
                return false;
            column = mapping.ColumnName;
        }
        if (!TryEval(valueSide, out var value) || value == null)
            return false;
        // An enum comparison compiles to Convert(x.Prop, int) == 1, so the comparand arrives as the underlying
        // number. Turn it back into the enum so it renders the way the property is stored (number or name).
        var memberType = MemberType(memberSide);
        if (memberType.IsEnum && value is not Enum)
            value = Enum.ToObject(memberType, value);
        if (envelope != null)
        {
            // The envelope holds ISO text, so the comparand is rendered the same way.
            if (MetadataSupport.FromValue(value) is not { } instant)
                return false;
            value = FormatTimestamp(instant);
        }
        var floating = memberType == typeof(double) || memberType == typeof(float) || memberType == typeof(decimal);
        clause = new PromotedClause(column, op, value, floating);
        return true;
    }

    // x.Metadata.CreatedAt / UpdatedAt → the envelope column; null for any other member. The metadata never lives
    // in the body, so it must never be treated as a body path.
    static string? EnvelopeColumn(Expression e, ParameterExpression param)
    {
        if (e is UnaryExpression { NodeType: ExpressionType.Convert } u)
            e = u.Operand;
        if (e is not MemberExpression { Expression: MemberExpression owner } leaf
            || owner.Type != typeof(DocumentMetadata)
            || owner.Expression != param)
            return null;

        return leaf.Member.Name switch
        {
            nameof(DocumentMetadata.CreatedAt) => CreatedAtColumn,
            nameof(DocumentMetadata.UpdatedAt) => UpdatedAtColumn,
            _ => null
        };
    }

    static Type MemberType(Expression e)
    {
        if (e is UnaryExpression { NodeType: ExpressionType.Convert } u)
            e = u.Operand;
        return Nullable.GetUnderlyingType(e.Type) ?? e.Type;
    }

    static string? MemberPath(Expression e, ParameterExpression param)
    {
        if (e is UnaryExpression { NodeType: ExpressionType.Convert } u)
            e = u.Operand;
        var segs = new List<string>();
        while (e is MemberExpression m)
        {
            segs.Add(m.Member.Name);
            e = m.Expression!;
        }
        if (e != param || segs.Count == 0)
            return null;
        segs.Reverse();
        return string.Join('.', segs);
    }

    static bool TryEval(Expression e, out object? value)
    {
        value = null;
        try
        {
            if (e is UnaryExpression { NodeType: ExpressionType.Convert } u)
                e = u.Operand;
            switch (e)
            {
                case ConstantExpression c:
                    value = c.Value;
                    return true;
                case MemberExpression m:
                    if (!TryEval(m.Expression!, out var target) && m.Expression != null)
                        return false;
                    value = m.Member switch
                    {
                        FieldInfo f => f.GetValue(target),
                        PropertyInfo p => p.GetValue(target),
                        _ => null
                    };
                    return true;
                default:
                    return false;
            }
        }
        catch
        {
            return false;
        }
    }

    static bool TryOp(ExpressionType t, out string op)
    {
        op = t switch
        {
            ExpressionType.Equal => "eq",
            ExpressionType.NotEqual => "ne",
            ExpressionType.GreaterThan => "gt",
            ExpressionType.GreaterThanOrEqual => "ge",
            ExpressionType.LessThan => "lt",
            ExpressionType.LessThanOrEqual => "le",
            _ => ""
        };
        return op.Length > 0;
    }

    static string Flip(string op) => op switch
    {
        "gt" => "lt",
        "ge" => "le",
        "lt" => "gt",
        "le" => "ge",
        _ => op
    };

    /// <summary>Renders an OData <c>$filter</c> fragment for the extracted clauses (null when none).</summary>
    public static string? ToODataFilter(IReadOnlyList<PromotedClause> clauses, JsonSerializerOptions jsonOptions)
    {
        var fragments = clauses
            .Select(c => ClauseFilter(c, jsonOptions))
            .Where(f => f != null)
            .ToList();
        return fragments.Count == 0 ? null : string.Join(" and ", fragments);
    }

    // A clause typed exactly like the column ReadValue wrote: the comparand goes through the same JSON formatting as
    // the document body, then the same scalar typing (Int64, Double, Boolean or String). Azure Table never matches a
    // comparison across types, so an Int32 literal against an Int64 column — or a datetime literal against the ISO
    // string a date is stored as — would match nothing.
    //
    // A floating-point property is stored as Int64 when its value is integral and as Double otherwise, so no single
    // typed literal reaches every row; such comparisons (and any fractional comparand) are left to the client-side
    // predicate rather than pushed down.
    static string? ClauseFilter(PromotedClause clause, JsonSerializerOptions jsonOptions)
    {
        var stored = StoredValue(clause.Value, jsonOptions);
        // An enum stored by name compares alphabetically, not in declaration order: only its equality pushes down.
        var nameOrdered = clause.Value is Enum && stored is string && clause.Op != "eq";
        var pushable = !nameOrdered && (stored is string or bool || (stored is long && !clause.Floating));
        return pushable ? $"{clause.Column} {clause.Op} {Literal(stored)}" : null;
    }

    // The CLR value ReadValue would have produced for the comparand had it been stored.
    static object? StoredValue(object? value, JsonSerializerOptions jsonOptions)
    {
        if (value is string or bool or null)
            return value;
        var node = JsonUpdateApplier.ToNode(value, jsonOptions);
        if (node is not JsonValue v)
            return null;
        if (v.GetValueKind() == JsonValueKind.Number)
        {
            if (long.TryParse(v.ToJsonString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var l))
                return l;
            return double.TryParse(v.ToJsonString(), NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? d : null;
        }
        return v.GetValueKind() switch
        {
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.String => v.GetValue<string>(),
            _ => null
        };
    }

    static string DoubleLiteral(double d)
    {
        var text = d.ToString("R", CultureInfo.InvariantCulture);
        return text.Contains('.') || text.Contains('E') ? text : text + ".0";
    }

    /// <summary>
    /// An OData literal for a bound value. Integers are Int64 literals (<c>30L</c>) — every whole number is stored as
    /// an Int64 column — and dates are <c>datetime'…'</c> literals for the built-in <c>Timestamp</c> column (a promoted
    /// date is stored as ISO text: compare it with the ISO string instead).
    /// </summary>
    public static string Literal(object? value) => value switch
    {
        null => "null",
        bool b => b ? "true" : "false",
        string s => "'" + s.Replace("'", "''") + "'",
        Guid g => "'" + g + "'",
        DateTime dt => "datetime'" + dt.ToUniversalTime().ToString("o", CultureInfo.InvariantCulture) + "'",
        DateTimeOffset dto => "datetime'" + dto.UtcDateTime.ToString("o", CultureInfo.InvariantCulture) + "'",
        int or long or short or byte or sbyte or ushort or uint => Convert.ToInt64(value, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture) + "L",
        double d => DoubleLiteral(d),
        float f => DoubleLiteral(f),
        decimal m => DoubleLiteral((double)m),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "null"
    };
}
