using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Amazon.DynamoDBv2.Model;
using Shiny.DocumentDb.Internal;

namespace Shiny.DocumentDb.DynamoDb;

/// <summary>A promoted/indexed property — a scalar written as a native top-level DynamoDB attribute
/// alongside <c>Data</c> so <c>FilterExpression</c> pushdown, PartiQL, and GSIs can target it.</summary>
internal sealed class IndexedMapping
{
    public required string ClrPath { get; init; }        // e.g. "Status" or "Address.City"
    public required string[] JsonSegments { get; init; } // resolved via naming policy
    public required string AttributeName { get; init; }  // e.g. "idx_status"
}

/// <summary>A single translatable comparison over a promoted attribute (<c>attr op value</c>).</summary>
internal readonly record struct PromotedClause(string Attribute, string Op, object? Value);

internal static class DynamoDbPromoted
{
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
            AttributeName = "idx_" + string.Join('_', jsonSegs).Replace('-', '_')
        };
    }

    public static AttributeValue? ReadValue(JsonObject data, IndexedMapping mapping)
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

        if (v.TryGetValue<bool>(out var b)) return new AttributeValue { BOOL = b };
        if (v.TryGetValue<long>(out var l)) return new AttributeValue { N = l.ToString(CultureInfo.InvariantCulture) };
        if (v.TryGetValue<double>(out var d)) return new AttributeValue { N = d.ToString(CultureInfo.InvariantCulture) };
        if (v.TryGetValue<string>(out var s)) return new AttributeValue { S = s };
        return new AttributeValue { S = v.ToJsonString() };
    }

    /// <summary>
    /// A comparand as the attribute <see cref="ReadValue"/> would have promoted for it: the value is formatted the
    /// way the document write formats it (dates as ISO text, enums per the store's enum handling, custom
    /// converters honoured) and then typed exactly as <see cref="ReadValue"/> types a stored JSON scalar.
    /// </summary>
    public static AttributeValue ToAttributeValue(object value, JsonSerializerOptions jsonOptions) => value switch
    {
        bool b => new AttributeValue { BOOL = b },
        string s => new AttributeValue { S = s },
        int or long or short or byte or sbyte or ushort or uint => new AttributeValue { N = Convert.ToInt64(value).ToString(CultureInfo.InvariantCulture) },
        float or double or decimal => new AttributeValue { N = Convert.ToDecimal(value).ToString(CultureInfo.InvariantCulture) },
        _ => FromJsonScalar(JsonUpdateApplier.ToNode(value, jsonOptions))
    };

    static AttributeValue FromJsonScalar(JsonNode? node)
    {
        if (node is not JsonValue v)
            return new AttributeValue { S = node?.ToJsonString() ?? "" };
        return v.GetValueKind() switch
        {
            JsonValueKind.True => new AttributeValue { BOOL = true },
            JsonValueKind.False => new AttributeValue { BOOL = false },
            JsonValueKind.Number => new AttributeValue { N = v.ToJsonString() },
            JsonValueKind.String => new AttributeValue { S = v.GetValue<string>() },
            _ => new AttributeValue { S = v.ToJsonString() }
        };
    }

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

        // != is never pushed down: a document whose property is null has no promoted attribute at all, and a
        // DynamoDB comparison against an absent attribute is false — so `<>` would drop documents the predicate keeps.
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
        var envelope = EnvelopeAttribute(memberSide, param);
        var attribute = envelope;
        if (attribute == null)
        {
            var path = MemberPath(memberSide, param);
            if (path == null || !byClrPath.TryGetValue(path, out var mapping))
                return false;
            attribute = mapping.AttributeName;
        }
        if (!TryEval(valueSide, out var value) || value == null)
            return false;
        // An enum comparison compiles to Convert(x.Prop, int) == 1, so the comparand arrives as the underlying
        // number. Turn it back into the enum so it renders the way the property is stored (number or name).
        if (MemberEnumType(memberSide) is { } enumType && value is not Enum)
            value = Enum.ToObject(enumType, value);
        if (envelope != null)
        {
            // The envelope holds ISO text, so the comparand is rendered the same way.
            if (MetadataSupport.FromValue(value) is not { } instant)
                return false;
            value = DynamoDbDocument.FormatTimestamp(instant);
        }
        clause = new PromotedClause(attribute, op, value);
        return true;
    }

    // x.Metadata.CreatedAt / UpdatedAt → the envelope attribute; null for any other member. The metadata never lives
    // in the body, so it must never be treated as a body path.
    static string? EnvelopeAttribute(Expression e, ParameterExpression param)
    {
        if (e is UnaryExpression { NodeType: ExpressionType.Convert } u)
            e = u.Operand;
        if (e is not MemberExpression { Expression: MemberExpression owner } leaf
            || owner.Type != typeof(DocumentMetadata)
            || owner.Expression != param)
            return null;

        return leaf.Member.Name switch
        {
            nameof(DocumentMetadata.CreatedAt) => DynamoDbDocument.CreatedAtAttr,
            nameof(DocumentMetadata.UpdatedAt) => DynamoDbDocument.UpdatedAtAttr,
            _ => null
        };
    }

    static Type? MemberEnumType(Expression e)
    {
        if (e is UnaryExpression { NodeType: ExpressionType.Convert } u)
            e = u.Operand;
        var type = Nullable.GetUnderlyingType(e.Type) ?? e.Type;
        return type.IsEnum ? type : null;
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
            ExpressionType.Equal => "=",
            ExpressionType.NotEqual => "<>",
            ExpressionType.GreaterThan => ">",
            ExpressionType.GreaterThanOrEqual => ">=",
            ExpressionType.LessThan => "<",
            ExpressionType.LessThanOrEqual => "<=",
            _ => ""
        };
        return op.Length > 0;
    }

    static string Flip(string op) => op switch
    {
        ">" => "<",
        ">=" => "<=",
        "<" => ">",
        "<=" => ">=",
        _ => op
    };

    /// <summary>Builds a DynamoDB <c>FilterExpression</c> for the clauses (null when none).</summary>
    public static (string Expression, Dictionary<string, string> Names, Dictionary<string, AttributeValue> Values)? ToFilterExpression(IReadOnlyList<PromotedClause> clauses, JsonSerializerOptions jsonOptions)
    {
        // An enum stored by name compares alphabetically, not in declaration order — only its equality pushes down;
        // a range over it stays with the client-side predicate.
        var typed = clauses
            .Select(c => (Clause: c, Value: ToAttributeValue(c.Value!, jsonOptions)))
            .Where(t => !(t.Clause.Value is Enum && t.Value.S != null && t.Clause.Op != "="))
            .ToList();
        if (typed.Count == 0)
            return null;

        var sb = new StringBuilder();
        var names = new Dictionary<string, string>();
        var values = new Dictionary<string, AttributeValue>();
        for (var i = 0; i < typed.Count; i++)
        {
            if (i > 0) sb.Append(" AND ");
            var nk = $"#f{i}";
            var vk = $":f{i}";
            names[nk] = typed[i].Clause.Attribute;
            values[vk] = typed[i].Value;
            sb.Append(nk).Append(' ').Append(typed[i].Clause.Op).Append(' ').Append(vk);
        }
        return (sb.ToString(), names, values);
    }
}
