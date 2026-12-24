using Shiny.DocumentDb.Internal.Query;
using System.Collections;
using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using MongoDB.Bson;
using MongoDB.Driver;
using Shiny.DocumentDb.Internal;

namespace Shiny.DocumentDb.MongoDb;

/// <summary>
/// Translates LINQ expression trees into MongoDB FilterDefinition&lt;BsonDocument&gt; trees.
/// Property access is mapped to fields under the "data." prefix so it lines up with the envelope schema.
/// </summary>
internal static class MongoExpressionVisitor
{
    internal static FilterDefinition<BsonDocument> Translate<T>(
        Expression<Func<T, bool>> expression,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo<T>? typeInfo,
        IReadOnlySet<string>? spatialPaths) where T : class
        => Visit(Shiny.DocumentDb.Internal.Query.SpanContainsRewriter.Rewrite(expression.Body), jsonOptions, typeInfo, MongoFields.Data, spatialPaths);

    /// <summary>
    /// Translates a predicate body over one document whose fields live under <paramref name="fieldPrefix"/> — a join's
    /// right document sits under the lookup's output field once it has been unwound.
    /// </summary>
    internal static FilterDefinition<BsonDocument> TranslateBody(
        Expression body,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? typeInfo,
        string fieldPrefix)
        => Visit(Shiny.DocumentDb.Internal.Query.SpanContainsRewriter.Rewrite(body), jsonOptions, typeInfo, fieldPrefix, null);

    static FilterDefinition<BsonDocument> Visit(
        Expression expr,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? typeInfo,
        string fieldPrefix,
        IReadOnlySet<string>? spatialPaths)
    {
        return expr switch
        {
            BinaryExpression binary => VisitBinary(binary, jsonOptions, typeInfo, fieldPrefix, spatialPaths),
            UnaryExpression { NodeType: ExpressionType.Not } unary
                => Builders<BsonDocument>.Filter.Not(Visit(unary.Operand, jsonOptions, typeInfo, fieldPrefix, spatialPaths)),
            UnaryExpression { NodeType: ExpressionType.Convert } unary
                => Visit(unary.Operand, jsonOptions, typeInfo, fieldPrefix, spatialPaths),
            MethodCallExpression method => VisitMethodCall(method, jsonOptions, typeInfo, fieldPrefix, spatialPaths),
            MemberExpression member when member.Type == typeof(bool)
                => Builders<BsonDocument>.Filter.Eq(ResolveField(member, jsonOptions, typeInfo, fieldPrefix), true),
            ConstantExpression { Value: bool b }
                => b ? Builders<BsonDocument>.Filter.Empty : Builders<BsonDocument>.Filter.Where(_ => false),
            TypeBinaryExpression { NodeType: ExpressionType.TypeIs } typeIs => VisitUnionCaseTest(typeIs, jsonOptions, typeInfo, fieldPrefix),
            _ => throw new NotSupportedException($"Expression type '{expr.NodeType}' ({expr.GetType().Name}) is not supported in MongoDB queries.")
        };
    }

    // x.Pet.Value is Dog — the case's BSON type, or for one of several object cases a property only that case has.
    static FilterDefinition<BsonDocument> VisitUnionCaseTest(TypeBinaryExpression node, JsonSerializerOptions jsonOptions, JsonTypeInfo? typeInfo, string fieldPrefix)
    {
        if (ClosureValueExtractor.StripConvert(node.Expression) is not MemberExpression member || !UnionSupport.IsUnionValue(member))
            throw new NotSupportedException($"Type test '{node}' is not supported in MongoDB queries. Only a C# union's value can be tested (x.Pet.Value is Dog).");

        var fb = Builders<BsonDocument>.Filter;
        var field = ResolveField(member, jsonOptions, typeInfo, fieldPrefix);
        var test = UnionSupport.CaseTest(member.Expression!.Type, node.TypeOperand, jsonOptions);
        if (test.DistinctProperty != null)
        {
            var property = $"{field}.{test.DistinctProperty}";
            return fb.And(fb.Exists(property), fb.Ne(property, BsonNull.Value));
        }

        return test.Kind switch
        {
            JsonValueKind.String => fb.Type(field, BsonType.String),
            JsonValueKind.Number => fb.Or(fb.Type(field, BsonType.Int32), fb.Type(field, BsonType.Int64), fb.Type(field, BsonType.Double), fb.Type(field, BsonType.Decimal128)),
            JsonValueKind.True or JsonValueKind.False => fb.Type(field, BsonType.Boolean),
            JsonValueKind.Object => fb.Type(field, BsonType.Document),
            JsonValueKind.Array => fb.Type(field, BsonType.Array),
            _ => throw new NotSupportedException($"JSON kind '{test.Kind}' cannot be tested.")
        };
    }

    static FilterDefinition<BsonDocument> VisitBinary(
        BinaryExpression expr,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? typeInfo,
        string fieldPrefix,
        IReadOnlySet<string>? spatialPaths)
    {
        var fb = Builders<BsonDocument>.Filter;

        if (expr.NodeType == ExpressionType.AndAlso)
            return fb.And(
                Visit(expr.Left, jsonOptions, typeInfo, fieldPrefix, spatialPaths),
                Visit(expr.Right, jsonOptions, typeInfo, fieldPrefix, spatialPaths));

        if (expr.NodeType == ExpressionType.OrElse)
            return fb.Or(
                Visit(expr.Left, jsonOptions, typeInfo, fieldPrefix, spatialPaths),
                Visit(expr.Right, jsonOptions, typeInfo, fieldPrefix, spatialPaths));

        // Scalar functions / computed operands (ToLower, string Length, Math.*, date parts, …) → $expr
        // aggregation. Checked before size comparison so string.Length routes here, not to collection $size.
        if (IsScalarExpr(expr.Left) || IsScalarExpr(expr.Right))
            return BuildExprComparison(expr, jsonOptions, typeInfo, fieldPrefix);

        // Collection size: x.Items.Count / x.Items.Length compared to a constant → $size operators.
        if (TryResolveSizeComparison(expr, jsonOptions, typeInfo, fieldPrefix, out var sizeFilter))
            return sizeFilter!;

        // Comparisons. Field is always the side that resolves to a member access.
        string field;
        object? value;
        bool reversed;
        Expression fieldExpr;
        if (TryResolveField(expr.Left, jsonOptions, typeInfo, fieldPrefix, out field!))
        {
            fieldExpr = expr.Left;
            value = EvaluateExpression(expr.Right);
            reversed = false;
        }
        else if (TryResolveField(expr.Right, jsonOptions, typeInfo, fieldPrefix, out field!))
        {
            fieldExpr = expr.Right;
            value = EvaluateExpression(expr.Left);
            reversed = true;
        }
        else
        {
            throw new NotSupportedException($"Cannot resolve field for binary expression: {expr}");
        }

        value = NormalizeEnumValue(value, StringStoredEnumType(fieldExpr, jsonOptions), jsonOptions);

        // The envelope timestamps are BSON dates: bind the constant as one (by instant, whatever its offset or
        // shape — the string grammar can hand over text), never as the ISO string a body field would compare to.
        if (EnvelopeMember(fieldExpr) != null && MetadataSupport.FromValue(value) is { } timestamp)
            value = timestamp;
        // A body field holds the date as the serializer wrote it — an ISO-8601 string — so compare against that
        // string. Bound as a BSON date it would never equal, or order against, a string.
        else if (value is DateTime or DateTimeOffset)
            value = BodyDateString(value);

        // An ordering comparison against null is false for every row in C# (a lifted int? > null is never true), so it
        // matches nothing — never MongoDB's type-bracketed $gt/$lte null, which would match null or missing fields.
        if (value == null && expr.NodeType is ExpressionType.GreaterThan or ExpressionType.GreaterThanOrEqual or ExpressionType.LessThan or ExpressionType.LessThanOrEqual)
            return fb.In(MongoFields.Id, Array.Empty<BsonValue>());

        var bsonValue = ToBsonValue(value);

        return expr.NodeType switch
        {
            ExpressionType.Equal => fb.Eq(field, bsonValue),
            ExpressionType.NotEqual => fb.Ne(field, bsonValue),
            ExpressionType.GreaterThan => reversed ? fb.Lt(field, bsonValue) : fb.Gt(field, bsonValue),
            ExpressionType.GreaterThanOrEqual => reversed ? fb.Lte(field, bsonValue) : fb.Gte(field, bsonValue),
            ExpressionType.LessThan => reversed ? fb.Gt(field, bsonValue) : fb.Lt(field, bsonValue),
            ExpressionType.LessThanOrEqual => reversed ? fb.Gte(field, bsonValue) : fb.Lte(field, bsonValue),
            _ => throw new NotSupportedException($"Binary operator '{expr.NodeType}' is not supported.")
        };
    }

    static FilterDefinition<BsonDocument> VisitMethodCall(
        MethodCallExpression expr,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? typeInfo,
        string fieldPrefix,
        IReadOnlySet<string>? spatialPaths)
    {
        var fb = Builders<BsonDocument>.Filter;
        var methodName = expr.Method.Name;
        var declaringType = expr.Method.DeclaringType;

        // DocumentFunctions spatial — MongoDB find filters natively support $geoIntersects / $geoWithin
        // (and $centerSphere for a point distance). The finer predicates have no filter operator; use the
        // dedicated store.Geo* methods for those.
        if (declaringType == typeof(DocumentFunctions))
        {
            // Composable full-text isn't expressible with MongoDB's $text (single top-level clause, OR-only) —
            // use store.FullTextSearch(...) / query.FullTextMatch(...) for ranked full-text on MongoDB.
            if (methodName is nameof(DocumentFunctions.LuceneMatch) or nameof(DocumentFunctions.LuceneScore))
                throw new NotSupportedException(
                    $"DocumentFunctions.{methodName} is not supported inside a MongoDB query — use store.FullTextSearch(...) for full-text search on MongoDB.");

            Expression fieldExpr = expr.Arguments[0];
            while (fieldExpr is UnaryExpression { NodeType: ExpressionType.Convert } c) fieldExpr = c.Operand;
            var field = ResolveField(fieldExpr, jsonOptions, typeInfo, fieldPrefix);
            // Same rule as every other provider: the geometry argument must be a mapped spatial property, so
            // a query that works here doesn't silently mean something else on a sidecar-backed backend.
            SpatialPathGuard.Require(field[(fieldPrefix.Length + 1)..], spatialPaths, typeInfo?.Type);
            var query = EvaluateExpression(expr.Arguments[1]) switch
            {
                Geometry g => g,
                GeoPoint p => (Geometry)p,
                _ => throw new NotSupportedException("A DocumentFunctions spatial query must be a constant Geometry.")
            };
            var geoJson = BsonDocument.Parse(Shiny.DocumentDb.Internal.Spatial.SpatialJson.ToGeoJson(query));

            switch (methodName)
            {
                case nameof(DocumentFunctions.Intersects):
                    return new BsonDocument(field, new BsonDocument("$geoIntersects", new BsonDocument("$geometry", geoJson)));
                case nameof(DocumentFunctions.Within):
                    return new BsonDocument(field, new BsonDocument("$geoWithin", new BsonDocument("$geometry", geoJson)));
                case nameof(DocumentFunctions.WithinDistance) when query is GeoPointGeometry pt:
                    var meters = Convert.ToDouble(EvaluateExpression(expr.Arguments[2]));
                    return new BsonDocument(field, new BsonDocument("$geoWithin",
                        new BsonDocument("$centerSphere", new BsonArray
                        {
                            new BsonArray { pt.Point.Longitude, pt.Point.Latitude },
                            meters / 6_378_137.0
                        })));
                default:
                    throw new NotSupportedException(
                        $"DocumentFunctions.{methodName} in a Where is not translatable on MongoDB — use store.Geo{methodName}(...).");
            }
        }

        if (declaringType == typeof(string))
        {
            var field = ResolveField(expr.Object!, jsonOptions, typeInfo, fieldPrefix);
            var argValue = EvaluateExpression(expr.Arguments[0])?.ToString() ?? string.Empty;
            var escaped = System.Text.RegularExpressions.Regex.Escape(argValue);
            // Contains/StartsWith/EndsWith(value, StringComparison.*IgnoreCase) and StartsWith/EndsWith(value, true,
            // culture) match case-insensitively — the regex's 'i' option — as they do in C# and on every provider.
            var options = IgnoresCase(expr) ? "i" : "";
            return methodName switch
            {
                "Contains" => fb.Regex(field, new BsonRegularExpression(escaped, options)),
                "StartsWith" => fb.Regex(field, new BsonRegularExpression("^" + escaped, options)),
                "EndsWith" => fb.Regex(field, new BsonRegularExpression(escaped + "$", options)),
                _ => throw new NotSupportedException($"String method '{methodName}' is not supported in MongoDB queries.")
            };
        }

        // Enumerable.Contains(source, item) for "in" queries
        if (declaringType != null && methodName == "Contains" && IsEnumerableMethod(expr))
        {
            var collection = EvaluateExpression(expr.Arguments[0]);
            if (collection is IEnumerable enumerable)
            {
                var field = ResolveField(expr.Arguments[1], jsonOptions, typeInfo, fieldPrefix);
                var enumType = StringStoredEnumType(expr.Arguments[1], jsonOptions);
                var values = new BsonArray();
                foreach (var item in enumerable)
                    values.Add(ToBsonValue(NormalizeEnumValue(item, enumType, jsonOptions)));
                return fb.In(field, values.Cast<BsonValue>());
            }
        }

        // List<T>.Contains(item) for "in" queries on the in-memory list
        if (declaringType != null && methodName == "Contains" && expr.Object != null)
        {
            var collection = EvaluateExpression(expr.Object);
            if (collection is IEnumerable enumerable)
            {
                var field = ResolveField(expr.Arguments[0], jsonOptions, typeInfo, fieldPrefix);
                var enumType = StringStoredEnumType(expr.Arguments[0], jsonOptions);
                var values = new BsonArray();
                foreach (var item in enumerable)
                    values.Add(ToBsonValue(NormalizeEnumValue(item, enumType, jsonOptions)));
                return fb.In(field, values.Cast<BsonValue>());
            }
        }

        // Collection.Any() — at least one element
        if (methodName == "Any" && IsEnumerableMethod(expr))
        {
            var field = ResolveField(expr.Arguments[0], jsonOptions, typeInfo, fieldPrefix);

            if (expr.Arguments.Count == 1)
                return fb.SizeGt(field, 0);

            // .Any(predicate): build $elemMatch
            var lambda = (LambdaExpression)StripQuotes(expr.Arguments[1]);
            var inner = Visit(lambda.Body, jsonOptions, null, string.Empty, null);
            return fb.ElemMatch<BsonDocument>(field, inner);
        }

        if (methodName == "Count" && IsEnumerableMethod(expr))
        {
            var field = ResolveField(expr.Arguments[0], jsonOptions, typeInfo, fieldPrefix);
            // Standalone Count() in a predicate isn't natively comparable; surface to the binary visitor instead.
            // We can't return a numeric here — only filters. So only support count compared via outer binary.
            throw new NotSupportedException("Count() is only supported in projections, not predicates.");
        }

        // Flag-enum test: enumValue.HasFlag(flag) → { field: { $bitsAllSet: mask } }.
        if (methodName == "HasFlag" && declaringType == typeof(Enum) && expr.Object != null)
        {
            var field = ResolveField(expr.Object, jsonOptions, typeInfo, fieldPrefix);
            var mask = Convert.ToInt64(EvaluateExpression(expr.Arguments[0]));
            return fb.BitsAllSet(field, mask);
        }

        throw new NotSupportedException($"Method '{declaringType?.Name}.{methodName}' is not supported in MongoDB queries.");
    }

    static bool TryResolveField(
        Expression expr,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? typeInfo,
        string fieldPrefix,
        out string? field)
    {
        var current = expr;
        while (current is UnaryExpression { NodeType: ExpressionType.Convert } convert)
            current = convert.Operand;

        if (current is not MemberExpression)
        {
            field = null;
            return false;
        }

        field = ResolveField(current, jsonOptions, typeInfo, fieldPrefix);
        return true;
    }

    internal static string ResolveField(
        Expression expr,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? typeInfo,
        string fieldPrefix)
    {
        var current = expr;
        while (current is UnaryExpression { NodeType: ExpressionType.Convert } convert)
            current = convert.Operand;

        if (TryResolveEnvelopeField(current, fieldPrefix, out var envelopeField))
            return envelopeField!;

        // Through casts, skipping a C# union's .Value hop: a union is stored as its bare case value, so
        // ((Dog)x.Pet.Value).GoodBoy is data.pet.goodBoy.
        var (members, _) = UnionSupport.WalkMembers(current);
        var parts = members.Select(m => ResolveJsonPropertyName(m, jsonOptions, typeInfo)).Reverse().ToList();

        if (parts.Count == 0)
            throw new NotSupportedException($"Cannot resolve field for expression: {expr}");

        return string.IsNullOrEmpty(fieldPrefix)
            ? string.Join(".", parts)
            : $"{fieldPrefix}.{string.Join(".", parts)}";
    }

    /// <summary>
    /// <c>x.Metadata.CreatedAt</c> / <c>x.Metadata.UpdatedAt</c> — a <see cref="DocumentMetadata"/> member read off
    /// the document parameter — resolves to the envelope's top-level timestamp field, a sibling of the body under
    /// <paramref name="fieldPrefix"/> (<c>data</c> → <c>createdAt</c>, a join's <c>__join.data</c> →
    /// <c>__join.createdAt</c>). The body never carries the metadata, so a body path would match nothing.
    /// </summary>
    /// <exception cref="NotSupportedException">A metadata member other than CreatedAt/UpdatedAt.</exception>
    internal static bool TryResolveEnvelopeField(Expression expr, string fieldPrefix, out string? field)
    {
        field = null;
        var member = EnvelopeMember(expr);
        var isBody = fieldPrefix == MongoFields.Data || fieldPrefix.EndsWith("." + MongoFields.Data, StringComparison.Ordinal);
        if (member == null || !isBody)
            return false;

        var name = member.Member.Name switch
        {
            nameof(DocumentMetadata.CreatedAt) => MongoFields.CreatedAt,
            nameof(DocumentMetadata.UpdatedAt) => MongoFields.UpdatedAt,
            _ => throw new NotSupportedException(
                $"DocumentMetadata.{member.Member.Name} is not queryable — only CreatedAt and UpdatedAt are, from the stored envelope.")
        };
        field = fieldPrefix[..^MongoFields.Data.Length] + name;
        return true;
    }

    // The member access on a DocumentMetadata property of the lambda parameter, or null for anything else.
    static MemberExpression? EnvelopeMember(Expression expr)
    {
        while (expr is UnaryExpression { NodeType: ExpressionType.Convert } convert)
            expr = convert.Operand;
        return expr is MemberExpression { Expression: MemberExpression { Expression: ParameterExpression } owner } member
               && owner.Type == typeof(DocumentMetadata)
            ? member
            : null;
    }

    static string ResolveJsonPropertyName(MemberExpression member, JsonSerializerOptions jsonOptions, JsonTypeInfo? typeInfo)
    {
        var propertyName = member.Member.Name;

        // The type info of the member's owner: the root's for a top-level member, otherwise the nested type's
        // (when the options can resolve it), so a [JsonPropertyName] on a nested property is honoured too.
        var ownerType = member.Expression?.Type;
        var ownerInfo = typeInfo;
        if (ownerType != null && typeInfo?.Type != ownerType)
            ownerInfo = jsonOptions.TryGetTypeInfo(ownerType, out var nested) ? nested : typeInfo;

        if (ownerInfo != null)
        {
            foreach (var prop in ownerInfo.Properties)
            {
                if (prop.AttributeProvider is System.Reflection.MemberInfo mi && mi.Name == propertyName)
                    return prop.Name;
            }
        }

        if (jsonOptions.PropertyNamingPolicy != null)
            return jsonOptions.PropertyNamingPolicy.ConvertName(propertyName);

        return propertyName;
    }

    static object? EvaluateExpression(Expression expr)
    {
        while (expr is UnaryExpression { NodeType: ExpressionType.Convert } unary)
            expr = unary.Operand;

        if (expr is ConstantExpression constant)
            return constant.Value;

        return ExpressionInterpreter.EvaluateClosed(expr);
    }

    // ── $expr aggregation for scalar functions ──────────────────────────────

    static Expression Strip(Expression e)
    {
        while (e is UnaryExpression { NodeType: ExpressionType.Convert } u)
            e = u.Operand;
        return e;
    }

    /// <summary>True when the operand is a computed value (scalar function / string length / date part /
    /// concat) that can't be a plain Mongo field and must go through <c>$expr</c>.</summary>
    static bool IsScalarExpr(Expression expr)
    {
        expr = Strip(expr);
        switch (expr)
        {
            case MethodCallExpression m when m.Method.DeclaringType == typeof(string)
                && m.Method.Name is "ToLower" or "ToLowerInvariant" or "ToUpper" or "ToUpperInvariant"
                    or "Trim" or "TrimStart" or "TrimEnd" or "Substring" or "Replace" or "IndexOf":
                return true;
            case MethodCallExpression m when m.Method.DeclaringType == typeof(Math):
                return true;
            case MemberExpression { Member.Name: "Length" } me when (me.Expression?.Type) == typeof(string):
                return true;
            case MemberExpression me when IsDateComponent(me):
                return true;
            case BinaryExpression { NodeType: ExpressionType.Add } b when b.Type == typeof(string):
                return true;
            default:
                return false;
        }
    }

    static bool IsDateComponent(MemberExpression me)
    {
        var t = me.Expression == null ? null : Nullable.GetUnderlyingType(me.Expression.Type) ?? me.Expression.Type;
        return (t == typeof(DateTime) || t == typeof(DateTimeOffset))
            && me.Member.Name is "Year" or "Month" or "Day" or "Hour" or "Minute" or "Second";
    }

    static FilterDefinition<BsonDocument> BuildExprComparison(
        BinaryExpression expr, JsonSerializerOptions jsonOptions, JsonTypeInfo? typeInfo, string fieldPrefix)
    {
        var op = expr.NodeType switch
        {
            ExpressionType.Equal => "$eq",
            ExpressionType.NotEqual => "$ne",
            ExpressionType.GreaterThan => "$gt",
            ExpressionType.GreaterThanOrEqual => "$gte",
            ExpressionType.LessThan => "$lt",
            ExpressionType.LessThanOrEqual => "$lte",
            _ => throw new NotSupportedException($"Operator '{expr.NodeType}' is not supported in a Mongo $expr.")
        };
        var left = BuildAggExpr(expr.Left, jsonOptions, typeInfo, fieldPrefix);
        var right = BuildAggExpr(expr.Right, jsonOptions, typeInfo, fieldPrefix);
        return new BsonDocument("$expr", new BsonDocument(op, new BsonArray { left, right }));
    }

    static BsonValue BuildAggExpr(Expression expr, JsonSerializerOptions jsonOptions, JsonTypeInfo? typeInfo, string fieldPrefix)
    {
        expr = Strip(expr);

        switch (expr)
        {
            case MemberExpression { Member.Name: "Length" } sl when (sl.Expression?.Type) == typeof(string):
                return new BsonDocument("$strLenCP", BuildAggExpr(sl.Expression!, jsonOptions, typeInfo, fieldPrefix));

            case MemberExpression dc when IsDateComponent(dc):
            {
                // A body date is ISO text and needs parsing; an envelope timestamp is already a BSON date (read in UTC).
                BsonValue inner = TryResolveEnvelopeField(dc.Expression!, fieldPrefix, out var envelopeField)
                    ? new BsonString("$" + envelopeField)
                    : new BsonDocument("$dateFromString", new BsonDocument("dateString", BuildAggExpr(dc.Expression!, jsonOptions, typeInfo, fieldPrefix)));
                var dop = dc.Member.Name switch
                {
                    "Year" => "$year", "Month" => "$month", "Day" => "$dayOfMonth",
                    "Hour" => "$hour", "Minute" => "$minute", _ => "$second"
                };
                return new BsonDocument(dop, inner);
            }

            // Plain field reference.
            case MemberExpression when !IsCaptured(expr):
                return new BsonString("$" + ResolveField(expr, jsonOptions, typeInfo, fieldPrefix));

            case MethodCallExpression m when m.Method.DeclaringType == typeof(string):
                return BuildStringAgg(m, jsonOptions, typeInfo, fieldPrefix);

            case MethodCallExpression m when m.Method.DeclaringType == typeof(Math):
                return BuildMathAgg(m, jsonOptions, typeInfo, fieldPrefix);

            case BinaryExpression { NodeType: ExpressionType.Add } b when b.Type == typeof(string):
                return new BsonDocument("$concat", new BsonArray
                {
                    BuildAggExpr(b.Left, jsonOptions, typeInfo, fieldPrefix),
                    BuildAggExpr(b.Right, jsonOptions, typeInfo, fieldPrefix)
                });

            default:
            {
                // Constant / captured value → literal (wrapped so a leading '$' isn't read as a field path).
                var value = EvaluateExpression(expr);
                if (value != null && value.GetType().IsEnum)
                    value = Convert.ToInt64(value);
                return new BsonDocument("$literal", ToBsonValue(value));
            }
        }
    }

    static BsonValue BuildStringAgg(MethodCallExpression m, JsonSerializerOptions jsonOptions, JsonTypeInfo? typeInfo, string fieldPrefix)
    {
        var target = BuildAggExpr(m.Object!, jsonOptions, typeInfo, fieldPrefix);
        BsonValue Arg(int i) => BuildAggExpr(m.Arguments[i], jsonOptions, typeInfo, fieldPrefix);
        return m.Method.Name switch
        {
            "ToLower" or "ToLowerInvariant" => new BsonDocument("$toLower", target),
            "ToUpper" or "ToUpperInvariant" => new BsonDocument("$toUpper", target),
            "Trim" => new BsonDocument("$trim", new BsonDocument("input", target)),
            "TrimStart" => new BsonDocument("$ltrim", new BsonDocument("input", target)),
            "TrimEnd" => new BsonDocument("$rtrim", new BsonDocument("input", target)),
            "Replace" => new BsonDocument("$replaceAll", new BsonDocument { { "input", target }, { "find", Arg(0) }, { "replacement", Arg(1) } }),
            "IndexOf" => new BsonDocument("$indexOfCP", new BsonArray { target, Arg(0) }),
            "Substring" => new BsonDocument("$substrCP", new BsonArray
            {
                target,
                Arg(0),
                m.Arguments.Count == 2 ? Arg(1) : new BsonDocument("$subtract", new BsonArray { new BsonDocument("$strLenCP", target), Arg(0) })
            }),
            _ => throw new NotSupportedException($"String method '{m.Method.Name}' is not supported in a Mongo $expr.")
        };
    }

    static BsonValue BuildMathAgg(MethodCallExpression m, JsonSerializerOptions jsonOptions, JsonTypeInfo? typeInfo, string fieldPrefix)
    {
        var a0 = BuildAggExpr(m.Arguments[0], jsonOptions, typeInfo, fieldPrefix);
        return m.Method.Name switch
        {
            "Abs" => new BsonDocument("$abs", a0),
            "Ceiling" => new BsonDocument("$ceil", a0),
            "Floor" => new BsonDocument("$floor", a0),
            "Round" => new BsonDocument("$round", a0),
            "Sqrt" => new BsonDocument("$sqrt", a0),
            "Pow" => new BsonDocument("$pow", new BsonArray { a0, BuildAggExpr(m.Arguments[1], jsonOptions, typeInfo, fieldPrefix) }),
            _ => throw new NotSupportedException($"Math.{m.Method.Name} is not supported in a Mongo $expr.")
        };
    }

    static bool IsCaptured(Expression expr)
    {
        // A member chain bottoming out in a constant (closure/display class) is a captured value, not a field.
        var current = expr;
        while (current is MemberExpression m)
            current = m.Expression;
        return current is ConstantExpression;
    }

    // The CLR enum type of a string-stored enum field operand (a member access, unwrapping the compiler's
    // Convert-to-underlying), or null. Mirrors the relational lowerer's handling.
    static Type? StringStoredEnumType(Expression fieldExpr, JsonSerializerOptions jsonOptions)
    {
        var e = fieldExpr;
        while (e is UnaryExpression { NodeType: ExpressionType.Convert } u)
            e = u.Operand;
        if (e is MemberExpression m)
        {
            var t = Nullable.GetUnderlyingType(m.Type) ?? m.Type;
            if (t.IsEnum && EnumJsonStorage.SerializesAsString(t, jsonOptions))
                return t;
        }
        return null;
    }

    // Binds an enum comparison value the same way the write path serialized it: the JSON member name when the
    // field's enum is string-stored (BSON string), otherwise the underlying number.
    static object? NormalizeEnumValue(object? value, Type? stringEnumType, JsonSerializerOptions jsonOptions)
    {
        if (value == null)
            return null;
        if (stringEnumType != null && ToEnumJsonString(value, stringEnumType, jsonOptions) is { } s)
            return s;
        if (value.GetType().IsEnum)
            return Convert.ToInt32(value);
        return value;
    }

    // The comparison argument of a string Contains / StartsWith / EndsWith: a StringComparison, or the ignoreCase flag
    // of the (value, bool, CultureInfo) overload. It must be a constant (or a captured value) — it picks the operator.
    static bool IgnoresCase(MethodCallExpression expr)
    {
        if (expr.Arguments.Count < 2)
            return false;

        var arg = expr.Arguments[1];
        if (arg.Type != typeof(StringComparison) && arg.Type != typeof(bool))
            return false;

        object? value;
        try
        {
            value = EvaluateExpression(arg);
        }
        catch (Exception ex) when (ex is not NotSupportedException)
        {
            throw new NotSupportedException($"The comparison argument of string.{expr.Method.Name} must be a constant: {arg}", ex);
        }
        return value switch
        {
            StringComparison c => c is StringComparison.OrdinalIgnoreCase or StringComparison.CurrentCultureIgnoreCase or StringComparison.InvariantCultureIgnoreCase,
            bool b => b,
            _ => false
        };
    }

    static string? ToEnumJsonString(object? value, Type enumType, JsonSerializerOptions jsonOptions)
    {
        if (value == null)
            return null;
        Enum e;
        if (value is Enum en)
            e = en;
        else
        {
            try { e = (Enum)Enum.ToObject(enumType, value); }
            catch (ArgumentException) { return null; }
        }
        return EnumJsonStorage.TryGetJsonString(e, jsonOptions, out var s) ? s : null;
    }

    static string BodyDateString(object value)
        => System.Text.Json.JsonSerializer.Deserialize(DocumentStore.ToJsonLiteral(value), DocumentDbJsonContext.Default.String)!;

    static BsonValue ToBsonValue(object? value) => value switch
    {
        null => BsonNull.Value,
        bool b => BsonBoolean.Create(b),
        int i => new BsonInt32(i),
        long l => new BsonInt64(l),
        double d => new BsonDouble(d),
        float f => new BsonDouble(f),
        // A document body is stored through BsonDocument.Parse(json), which reads every JSON number with a fraction
        // as a BSON double — so a decimal constant binds as a double too. Bound as Decimal128 it would compare against
        // the double's binary expansion (0.1m != 0.1d) and never match.
        decimal m => new BsonDouble((double)m),
        DateTime dt => new BsonDateTime(dt),
        DateTimeOffset dto => new BsonDateTime(dto.UtcDateTime),
        Guid g => new BsonString(g.ToString()),
        string s => new BsonString(s),
        _ => BsonValue.Create(value)
    };

    static bool TryResolveSizeComparison(
        BinaryExpression expr,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? typeInfo,
        string fieldPrefix,
        out FilterDefinition<BsonDocument>? filter)
    {
        filter = null;

        Expression collection;
        Expression valueSide;
        bool reversed;
        if (TryGetSizeAccess(expr.Left, out var leftCollection))
        {
            collection = leftCollection;
            valueSide = expr.Right;
            reversed = false;
        }
        else if (TryGetSizeAccess(expr.Right, out var rightCollection))
        {
            collection = rightCollection;
            valueSide = expr.Left;
            reversed = true;
        }
        else
        {
            return false;
        }

        var rawValue = EvaluateExpression(valueSide);
        if (rawValue is not (int or long or short or byte))
            throw new NotSupportedException("Collection size comparisons require an integer constant.");

        var n = Convert.ToInt32(rawValue);
        var field = ResolveField(collection, jsonOptions, typeInfo, fieldPrefix);
        var op = reversed ? Flip(expr.NodeType) : expr.NodeType;
        var fb = Builders<BsonDocument>.Filter;

        filter = op switch
        {
            ExpressionType.Equal => fb.Size(field, n),
            ExpressionType.NotEqual => fb.Not(fb.Size(field, n)),
            ExpressionType.GreaterThan => fb.SizeGt(field, n),
            ExpressionType.GreaterThanOrEqual => fb.SizeGt(field, n - 1),
            ExpressionType.LessThan => fb.SizeLt(field, n),
            ExpressionType.LessThanOrEqual => fb.SizeLt(field, n + 1),
            _ => throw new NotSupportedException($"Operator '{op}' is not supported for collection size comparisons.")
        };
        return true;
    }

    static bool TryGetSizeAccess(Expression expr, out Expression collection)
    {
        collection = null!;

        var current = expr;
        while (current is UnaryExpression { NodeType: ExpressionType.Convert } convert)
            current = convert.Operand;

        if (current is MemberExpression member)
        {
            var kind = CollectionMember.Classify(member, out var coll);
            if (kind == CollectionSizeKind.ArrayLength)
            {
                collection = coll;
                return true;
            }

            if (kind == CollectionSizeKind.Unsupported)
                throw new NotSupportedException(
                    $"'{member.Member.DeclaringType?.Name}.{member.Member.Name}' is not supported in MongoDB queries. " +
                    "Use '.Count()' or '.Any()' for collection length.");
        }

        return false;
    }

    static ExpressionType Flip(ExpressionType op) => op switch
    {
        ExpressionType.GreaterThan => ExpressionType.LessThan,
        ExpressionType.GreaterThanOrEqual => ExpressionType.LessThanOrEqual,
        ExpressionType.LessThan => ExpressionType.GreaterThan,
        ExpressionType.LessThanOrEqual => ExpressionType.GreaterThanOrEqual,
        _ => op
    };

    static bool IsEnumerableMethod(MethodCallExpression expr)
        => expr.Method.DeclaringType == typeof(Enumerable) || expr.Method.DeclaringType == typeof(Queryable);

    static Expression StripQuotes(Expression expr)
        => expr is UnaryExpression { NodeType: ExpressionType.Quote } unary ? unary.Operand : expr;
}
