using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Shiny.DocumentDb.Internal;

static class ProjectionTranslator
{
    public static (string Projection, Dictionary<string, object?> Parameters) Translate<T, TResult>(
        Expression<Func<T, TResult>> selector,
        JsonTypeInfo<T> sourceTypeInfo,
        JsonTypeInfo<TResult> resultTypeInfo,
        IDatabaseProvider provider)
    {
        if (selector.Body is not MemberInitExpression memberInit)
            throw new NotSupportedException(
                "Projection selector must be a member initialization expression (e.g. x => new Result { A = x.A }).");

        var parameter = selector.Parameters[0];
        var ctx = new TranslationContext(sourceTypeInfo.Options, sourceTypeInfo, provider);
        var pairs = new List<string>(memberInit.Bindings.Count * 2);

        foreach (var binding in memberInit.Bindings)
        {
            if (binding is not MemberAssignment assignment)
                throw new NotSupportedException(
                    $"Only property assignment bindings are supported in projections. '{binding.Member.Name}' uses '{binding.BindingType}'.");

            var (resultKey, _) = JsonPropertyNameResolver.ResolveProperty(resultTypeInfo, assignment.Member.Name);

            pairs.Add($"'{resultKey}'");
            pairs.Add(TranslateValueExpression(assignment.Expression, parameter, ctx));
        }

        return (provider.JsonObject(pairs), ctx.Parameters);
    }

    static string TranslateValueExpression(Expression expr, ParameterExpression parameter, TranslationContext ctx)
    {
        // Method call: Count(), Any(), etc.
        if (expr is MethodCallExpression methodCall)
            return TranslateMethodCall(methodCall, parameter, ctx);

        // Collection size property form: x.Items.Count / x.Items.Length → json_array_length(...).
        // Mirrors the Where-predicate path (JsonExpressionVisitor.VisitMember) so a projection doesn't
        // silently extract a non-existent '$.Items.Count' path and return null/0.
        var memberExpr = expr is UnaryExpression { NodeType: ExpressionType.Convert } convert
            ? convert.Operand as MemberExpression
            : expr as MemberExpression;
        if (memberExpr != null)
        {
            var sizeKind = CollectionMember.Classify(memberExpr, out var sizeCollection);
            if (sizeKind == CollectionSizeKind.ArrayLength)
            {
                var sizeChain = BuildMemberChainFromRoot(sizeCollection, parameter);
                if (sizeChain != null)
                {
                    var sizePath = JsonPropertyNameResolver.BuildJsonPath(ctx.JsonOptions, ctx.SourceTypeInfo, sizeChain);
                    return ctx.Provider.JsonArrayLength("Data", sizePath);
                }
            }
            else if (sizeKind == CollectionSizeKind.Unsupported)
            {
                throw new NotSupportedException(
                    $"'{memberExpr.Member.DeclaringType?.Name}.{memberExpr.Member.Name}' is not supported in projections. " +
                    "Use '.Count()' or '.Any()' for collection length.");
            }
        }

        // Simple member access chain: x.Prop or x.Nav.Prop
        var sourceChain = BuildMemberChainFromRoot(expr, parameter);
        if (sourceChain != null)
        {
            var sourcePath = JsonPropertyNameResolver.BuildJsonPath(ctx.JsonOptions, ctx.SourceTypeInfo, sourceChain);
            return ctx.Provider.JsonExtract("Data", sourcePath);
        }

        throw new NotSupportedException(
            $"Projection binding expression '{expr}' must be a simple member access or a supported method call (Count, Any, Sum, Min, Max, Average).");
    }

    static string TranslateMethodCall(MethodCallExpression node, ParameterExpression parameter, TranslationContext ctx)
    {
        if (node.Method.DeclaringType != typeof(Enumerable))
            throw new NotSupportedException(
                $"Method '{node.Method.Name}' on '{node.Method.DeclaringType?.Name}' is not supported in projections.");

        var collectionChain = BuildMemberChainFromRoot(node.Arguments[0], parameter);
        if (collectionChain == null)
            throw new NotSupportedException(
                $"Collection expression '{node.Arguments[0]}' must be a member access from the source parameter.");

        var collectionPath = JsonPropertyNameResolver.BuildJsonPath(ctx.JsonOptions, ctx.SourceTypeInfo, collectionChain);

        return (node.Method.Name, node.Arguments.Count) switch
        {
            ("Count", 1) => ctx.Provider.JsonArrayLength("Data", collectionPath),
            ("Count", 2) => TranslateCountWithPredicate(node, ctx),
            ("Any", 1) => $"CASE WHEN {ctx.Provider.JsonArrayLength("Data", collectionPath)} > 0 THEN {ctx.Provider.JsonTrue()} ELSE {ctx.Provider.JsonFalse()} END",
            ("Any", 2) => TranslateAnyWithPredicate(node, ctx),
            ("Sum", 1) => TranslateSimpleAggregate("SUM", node, collectionPath, ctx),
            ("Sum", 2) => TranslateAggregateWithSelector("SUM", node, collectionPath, ctx),
            ("Min", 1) => TranslateSimpleAggregate("MIN", node, collectionPath, ctx),
            ("Min", 2) => TranslateAggregateWithSelector("MIN", node, collectionPath, ctx),
            ("Max", 1) => TranslateSimpleAggregate("MAX", node, collectionPath, ctx),
            ("Max", 2) => TranslateAggregateWithSelector("MAX", node, collectionPath, ctx),
            ("Average", 1) => TranslateSimpleAggregate("AVG", node, collectionPath, ctx),
            ("Average", 2) => TranslateAggregateWithSelector("AVG", node, collectionPath, ctx),
            _ => throw new NotSupportedException(
                $"Method '{node.Method.Name}' with {node.Arguments.Count} arguments is not supported in projections.")
        };
    }

    static string TranslateSimpleAggregate(string sqlFunc, MethodCallExpression node, string collectionPath, TranslationContext ctx)
    {
        var valueExpr = sqlFunc is "SUM" or "AVG" or "MAX" or "MIN"
            ? ctx.Provider.JsonEachPrimitiveNumericValue
            : ctx.Provider.JsonEachPrimitiveValue;
        var sql = $"(SELECT {sqlFunc}({valueExpr}) FROM {ctx.Provider.JsonEachFrom("Data", collectionPath)})";
        if (sqlFunc is "SUM" or "MAX" or "MIN" && IsIntegerType(node.Type))
            sql = ctx.Provider.CastIntegerAggregate(sql);
        return sql;
    }

    static string TranslateAggregateWithSelector(string sqlFunc, MethodCallExpression node, string collectionPath, TranslationContext ctx)
    {
        var lambda = (LambdaExpression)node.Arguments[1];
        var collectionType = node.Arguments[0].Type;
        var elementType = GetCollectionElementType(collectionType);
        var isPrimitive = IsPrimitiveType(elementType);

        if (isPrimitive)
        {
            var valueExpr = sqlFunc is "SUM" or "AVG" or "MAX" or "MIN"
                ? ctx.Provider.JsonEachPrimitiveNumericValue
                : ctx.Provider.JsonEachPrimitiveValue;
            var sql = $"(SELECT {sqlFunc}({valueExpr}) FROM {ctx.Provider.JsonEachFrom("Data", collectionPath)})";
            if (sqlFunc is "SUM" or "MAX" or "MIN" && IsIntegerType(node.Type))
                sql = ctx.Provider.CastIntegerAggregate(sql);
            return sql;
        }

        var selectorBody = lambda.Body;
        if (selectorBody is UnaryExpression { NodeType: ExpressionType.Convert } unary)
            selectorBody = unary.Operand;

        var memberChain = BuildMemberChain(selectorBody, lambda.Parameters[0]);
        var elementTypeInfo = ctx.JsonOptions.GetTypeInfo(elementType);
        var propPath = JsonPropertyNameResolver.BuildJsonPath(ctx.JsonOptions, elementTypeInfo, memberChain);

        var extractExpr = sqlFunc is "SUM" or "AVG" or "MAX" or "MIN"
            ? ctx.Provider.JsonExtractElementNumeric(propPath)
            : ctx.Provider.JsonExtractElement(propPath);
        var result = $"(SELECT {sqlFunc}({extractExpr}) FROM {ctx.Provider.JsonEachFrom("Data", collectionPath)})";
        if (sqlFunc is "SUM" or "MAX" or "MIN" && IsIntegerType(node.Type))
            result = ctx.Provider.CastIntegerAggregate(result);
        return result;
    }

    // Count(pred) / Any(pred) lower through the same IR as a Where predicate, so a projection's sub-query binds
    // constants (string-stored enums, dates, LIKE patterns) and treats != / null exactly as the WHERE clause does.
    static string TranslateCountWithPredicate(MethodCallExpression node, TranslationContext ctx)
    {
        var value = Query.ExpressionLowerer.LowerValue(node, ctx.JsonOptions, ctx.SourceTypeInfo);
        var (sql, parameters) = Query.SqlPredicateEmitter.EmitValue(value, ctx.Provider, ctx.NextParameterPrefix());
        ctx.AddParameters(parameters);
        return sql;
    }

    static string TranslateAnyWithPredicate(MethodCallExpression node, TranslationContext ctx)
    {
        var predicate = Query.ExpressionLowerer.Lower(node, ctx.JsonOptions, ctx.SourceTypeInfo);
        var (sql, parameters) = Query.SqlPredicateEmitter.EmitPredicate(predicate, ctx.Provider, ctx.NextParameterPrefix());
        ctx.AddParameters(parameters);
        return $"CASE WHEN {sql} THEN {ctx.Provider.JsonTrue()} ELSE {ctx.Provider.JsonFalse()} END";
    }

    // ── Helpers ──────────────────────────────────────────────────────

    static List<string>? BuildMemberChainFromRoot(Expression node, ParameterExpression parameter)
    {
        var chain = new List<string>();
        var current = node;

        while (current is MemberExpression m)
        {
            chain.Insert(0, m.Member.Name);
            current = m.Expression;
        }

        if (current == parameter)
            return chain;

        return null;
    }

    static List<string> BuildMemberChain(Expression node, ParameterExpression stopAt)
    {
        var chain = new List<string>();
        var current = node;
        while (current is MemberExpression m)
        {
            chain.Insert(0, m.Member.Name);
            current = m.Expression;
            if (current == stopAt)
                break;
        }
        return chain;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "Collection types come from expression trees referencing known model types; interfaces are always preserved.")]
    static Type GetCollectionElementType(Type collectionType)
    {
        if (collectionType.IsGenericType)
        {
            var genArgs = collectionType.GetGenericArguments();
            if (genArgs.Length == 1)
                return genArgs[0];
        }

        foreach (var iface in collectionType.GetInterfaces())
        {
            if (iface.IsGenericType && iface.GetGenericTypeDefinition() == typeof(System.Collections.Generic.IEnumerable<>))
                return iface.GetGenericArguments()[0];
        }

        return typeof(object);
    }

    static bool IsPrimitiveType(Type type)
    {
        var t = Nullable.GetUnderlyingType(type) ?? type;
        return t.IsPrimitive
            || t == typeof(string)
            || t == typeof(decimal)
            || t == typeof(DateTime)
            || t == typeof(DateTimeOffset)
            || t == typeof(Guid);
    }

    static bool IsIntegerType(Type type)
    {
        var t = Nullable.GetUnderlyingType(type) ?? type;
        return t == typeof(int) || t == typeof(long) || t == typeof(short) || t == typeof(byte);
    }

    // ── Context ─────────────────────────────────────────────────────

    sealed class TranslationContext
    {
        int subQueryIndex;

        public JsonSerializerOptions JsonOptions { get; }
        public JsonTypeInfo SourceTypeInfo { get; }
        public IDatabaseProvider Provider { get; }
        public Dictionary<string, object?> Parameters { get; } = new();

        public TranslationContext(JsonSerializerOptions jsonOptions, JsonTypeInfo sourceTypeInfo, IDatabaseProvider provider)
        {
            this.JsonOptions = jsonOptions;
            this.SourceTypeInfo = sourceTypeInfo;
            this.Provider = provider;
        }

        /// <summary>A distinct parameter prefix per emitted sub-query, so their parameters never collide.</summary>
        public string NextParameterPrefix() => $"@pp{this.subQueryIndex++}x";

        public void AddParameters(Dictionary<string, object?> parameters)
        {
            foreach (var kv in parameters)
                this.Parameters[kv.Key] = kv.Value;
        }
    }
}
