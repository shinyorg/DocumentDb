using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Shiny.DocumentDb.Internal.FullText;

namespace Shiny.DocumentDb.Internal.Query;

/// <summary>
/// Lowers a <c>Where</c> predicate expression tree into the backend-agnostic <see cref="QueryNode"/> IR.
/// This is the shared recognition layer: it resolves JSON paths (root and <c>json_each</c> element),
/// extracts captured values compile-free, and classifies method calls / operators — without emitting any
/// SQL. Emitters consume the resulting <see cref="PredicateNode"/>.
/// </summary>
static class ExpressionLowerer
{
    /// <param name="rootTypeInfo">
    /// The document type's metadata, or <c>null</c> for a schema-free (name-keyed) collection, where fields
    /// arrive as <see cref="DocumentFieldExpression"/> and there is no CLR member chain to resolve.
    /// </param>
    /// <param name="spatialPaths">
    /// The JSON paths a <c>DocumentFunctions</c> geometry argument may address for this type (see
    /// <see cref="DocumentMappingRegistry.SpatialJsonPathsFor"/>). <c>null</c> means the caller cannot
    /// determine them and the check is skipped.
    /// </param>
    public static PredicateNode Lower(
        Expression body,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? rootTypeInfo,
        FunctionTranslationRegistry? registry = null,
        IReadOnlyDictionary<string, ComputedMapping>? computed = null,
        IReadOnlySet<string>? spatialPaths = null)
        => new Lowerer(jsonOptions, rootTypeInfo, registry, computed, spatialPaths).LowerPredicate(SpanContainsRewriter.Rewrite(body), ElementScope.Root);

    /// <summary>
    /// Lowers a filter template once for reuse: <paramref name="slots"/> are the template's argument parameters, which
    /// lower to <see cref="ParameterNode"/> (and the slot-aware IN / null-comparison nodes) instead of captured values.
    /// <see cref="TemplateBinder"/> turns the result back into exactly the IR <see cref="Lower"/> produces for the same
    /// predicate with the argument values captured. Throws <see cref="TemplateNotLowerableException"/> when a slot sits
    /// where lowering needs its value (a geometry, a Lucene query, folded arithmetic); any other exception means the
    /// predicate itself is unsupported, which the caller surfaces by lowering the bound expression normally.
    /// </summary>
    public static PredicateNode LowerTemplate(
        Expression body,
        IReadOnlyDictionary<ParameterExpression, int> slots,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? rootTypeInfo,
        FunctionTranslationRegistry? registry = null,
        IReadOnlyDictionary<string, ComputedMapping>? computed = null,
        IReadOnlySet<string>? spatialPaths = null)
        => new Lowerer(jsonOptions, rootTypeInfo, registry, computed, spatialPaths, slots: slots).LowerPredicate(SpanContainsRewriter.Rewrite(body), ElementScope.Root);

    /// <summary>
    /// The value lowering binds for a captured constant: an enum whose property serializes as a string becomes that
    /// member name, everything else passes through (the emitter normalizes the rest).
    /// </summary>
    internal static object? NormalizeConstant(object? value, JsonSerializerOptions jsonOptions)
        => value is Enum e && EnumJsonStorage.TryGetJsonString(e, jsonOptions, out var s) ? s : value;

    /// <summary>A raw enum or numeric value as the JSON member name of <paramref name="enumType"/>, or null when it has none.</summary>
    internal static string? ToEnumJsonString(object? raw, Type enumType, JsonSerializerOptions jsonOptions)
    {
        if (raw == null)
            return null;
        Enum e;
        if (raw is Enum en)
        {
            e = en;
        }
        else
        {
            try { e = (Enum)Enum.ToObject(enumType, raw); }
            catch (ArgumentException) { return null; }
        }
        return EnumJsonStorage.TryGetJsonString(e, jsonOptions, out var s) ? s : null;
    }

    /// <summary>Lowers a scalar value expression (e.g. a projected field or function) into a <see cref="ValueNode"/>.</summary>
    public static ValueNode LowerValue(
        Expression body,
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? rootTypeInfo,
        IReadOnlyDictionary<string, ComputedMapping>? computed = null,
        IReadOnlySet<string>? spatialPaths = null)
        => new Lowerer(jsonOptions, rootTypeInfo, null, computed, spatialPaths).LowerValue(body, ElementScope.Root);

    /// <summary>
    /// Lowers a predicate over two joined documents. Each lambda parameter maps to its <see cref="JoinSide"/>, so a
    /// field resolves through that side's metadata and is qualified with its table alias. Anything bound to a single
    /// document — computed properties, spatial and full-text functions, schema-free fields — is rejected.
    /// </summary>
    public static PredicateNode LowerJoin(
        Expression body,
        JsonSerializerOptions jsonOptions,
        IReadOnlyDictionary<ParameterExpression, JoinSide> sides,
        FunctionTranslationRegistry? registry = null)
        => new Lowerer(jsonOptions, null, registry, sides: sides).LowerPredicate(SpanContainsRewriter.Rewrite(body), ElementScope.Root);

    /// <summary>Value form of <see cref="LowerJoin"/>, for an ordering key over two joined documents.</summary>
    public static ValueNode LowerJoinValue(
        Expression body,
        JsonSerializerOptions jsonOptions,
        IReadOnlyDictionary<ParameterExpression, JoinSide> sides,
        FunctionTranslationRegistry? registry = null)
        => new Lowerer(jsonOptions, null, registry, sides: sides).LowerValue(body, ElementScope.Root);

    /// <summary>Tracks the active <c>json_each</c> element binding while lowering an <c>Any</c>/<c>Count</c> body.</summary>
    readonly record struct ElementScope(ParameterExpression? Param, JsonTypeInfo? ElementTypeInfo, bool IsPrimitive)
    {
        public static readonly ElementScope Root = new(null, null, false);
        public bool InElement => this.Param != null;
    }

    sealed class Lowerer(
        JsonSerializerOptions jsonOptions,
        JsonTypeInfo? rootTypeInfo,
        FunctionTranslationRegistry? registry,
        IReadOnlyDictionary<string, ComputedMapping>? computed = null,
        IReadOnlySet<string>? spatialPaths = null,
        IReadOnlyDictionary<ParameterExpression, JoinSide>? sides = null,
        IReadOnlyDictionary<ParameterExpression, int>? slots = null)
    {
        readonly HashSet<string> expandingComputed = new(StringComparer.Ordinal);

        // A member chain (possibly empty) rooted at a template argument, through any casts: the argument's value, read
        // at bind time. Null outside template lowering, and for anything not rooted at a slot.
        ParameterNode? Slot(Expression expr)
        {
            if (slots == null)
                return null;

            var members = new List<System.Reflection.MemberInfo>();
            var current = ClosureValueExtractor.StripConvert(expr);
            while (current is MemberExpression { Expression: { } inner } m)
            {
                members.Add(m.Member);
                current = ClosureValueExtractor.StripConvert(inner);
            }
            if (current is not ParameterExpression p || !slots.TryGetValue(p, out var slot))
                return null;

            members.Reverse();
            return new ParameterNode(slot, [.. members]);
        }

        // Lowering collapses a comparison with a captured null into a null test only when the operand is the bare
        // captured member (ClosureValueExtractor.IsNullConstant does not look through a cast) — mirror that exactly.
        ParameterNode? CollapsibleSlot(Expression operand)
            => operand is ParameterExpression or MemberExpression ? this.Slot(operand) : null;

        static TemplateNotLowerableException NotLowerable(string reason) => new(reason);

        // A typed member chain (x.Address.City, x.Items.Count, Enumerable.Any(x.Items, …)) can only be
        // resolved to a JSON path through the document type's metadata. A schema-free collection has none —
        // its fields arrive pre-resolved as DocumentFieldExpression — so anything that walks CLR members is
        // a programming error rather than a user error, and says so.
        JsonTypeInfo RootTypeInfo => rootTypeInfo ?? throw new NotSupportedException(
            "A typed member chain requires a JsonTypeInfo. Schema-free collections address fields by string " +
            "path only — use the string grammar (Where(\"customer.name == 'bob'\")), or Query<T>() for a " +
            "registered document type.");

        // A join lowers two documents at once: the parameter a member chain is rooted on picks the metadata it
        // resolves through and the table alias its column is qualified with. A single-document query has no sides,
        // and every field keeps the unqualified Data column.
        (JsonTypeInfo TypeInfo, string? Source) Root(ParameterExpression? root, string? firstMember = null)
        {
            if (sides is null)
                return (this.RootTypeInfo, null);

            if (root == null || !sides.TryGetValue(root, out var side))
                throw new NotSupportedException("A join expression can only reference the two joined documents and captured values.");

            if (firstMember != null && side.Computed != null && side.Computed.ContainsKey(firstMember))
                throw new NotSupportedException(
                    $"Computed property '{side.TypeInfo.Type.Name}.{firstMember}' is not supported in a join. Filter on the stored properties it is derived from.");

            return (side.TypeInfo, side.Source);
        }

        void RequireSingleDocument(string feature)
        {
            if (sides != null)
                throw new NotSupportedException($"{feature} is not supported in a join.");
        }

        // When an enum property serializes as a string (a JsonStringEnumConverter is in effect), the stored JSON
        // holds the member name — so bind the enum constant as that same string, and extract the field as text
        // instead of letting the provider cast it to an integer. Numeric-stored enums are untouched.
        object? NormalizeConstant(object? value) => ExpressionLowerer.NormalizeConstant(value, jsonOptions);

        Type FieldClrType(Type clrType)
            => EnumJsonStorage.SerializesAsString(clrType, jsonOptions) ? typeof(string) : clrType;

        public PredicateNode LowerPredicate(Expression expr, ElementScope scope)
        {
            switch (expr)
            {
                case BinaryExpression { NodeType: ExpressionType.AndAlso } b:
                    return new LogicalNode(LogicalOp.And, this.LowerPredicate(b.Left, scope), this.LowerPredicate(b.Right, scope));

                case BinaryExpression { NodeType: ExpressionType.OrElse } b:
                    return new LogicalNode(LogicalOp.Or, this.LowerPredicate(b.Left, scope), this.LowerPredicate(b.Right, scope));

                case BinaryExpression b when IsComparison(b.NodeType):
                    return this.LowerComparison(b, scope);

                case UnaryExpression { NodeType: ExpressionType.Not } u:
                    return new NotNode(this.LowerPredicate(u.Operand, scope));

                case UnaryExpression { NodeType: ExpressionType.Convert } u:
                    return this.LowerPredicate(u.Operand, scope);

                case TypeBinaryExpression { NodeType: ExpressionType.TypeIs } typeIs:
                    return this.LowerUnionCaseTest(typeIs, scope);

                case MethodCallExpression m:
                    return this.LowerPredicateMethod(m, scope);

                // A bare bool template argument.
                case ParameterExpression when this.Slot(expr) is { } boolSlot:
                    return new BoolValueNode(boolSlot);

                // Bare bool member / constant / schema-free field used directly as a predicate.
                case MemberExpression or ConstantExpression or DocumentFieldExpression:
                    return new BoolValueNode(this.LowerValue(expr, scope));

                default:
                    throw new NotSupportedException($"Expression '{expr}' is not supported in a query predicate.");
            }
        }

        // x.Pet.Value is Dog — answered from the stored JSON: the case's JSON kind, or for one of several object cases a
        // property only that case has (present and not null).
        PredicateNode LowerUnionCaseTest(TypeBinaryExpression node, ElementScope scope)
        {
            if (ClosureValueExtractor.StripConvert(node.Expression) is not MemberExpression member || !UnionSupport.IsUnionValue(member))
                throw new NotSupportedException($"Type test '{node}' is not supported in a query predicate. Only a C# union's value can be tested (x.Pet.Value is Dog).");

            var test = UnionSupport.CaseTest(member.Expression!.Type, node.TypeOperand, jsonOptions);
            return this.LowerValue(member, scope) switch
            {
                RootFieldNode root when test.DistinctProperty != null => new NullCheckRootNode($"{root.JsonPath}.{test.DistinctProperty}", false, root.Source),
                RootFieldNode root => new JsonKindNode(root.JsonPath, test.Kind, root.Source),
                _ => throw new NotSupportedException($"Type test '{node}' is only supported on a union property of the document, not inside a collection element.")
            };
        }

        PredicateNode LowerComparison(BinaryExpression node, ElementScope scope)
        {
            // null comparisons collapse to a null check on the non-null side (or to false for an ordering operator).
            if (ClosureValueExtractor.IsNullConstant(node.Right))
                return this.LowerNullComparison(node.Left, node.NodeType, scope);
            if (ClosureValueExtractor.IsNullConstant(node.Left))
                return this.LowerNullComparison(node.Right, node.NodeType, scope);

            // A template argument may be null at bind time: keep both outcomes, and let the binder pick.
            if (slots != null)
            {
                var rightSlot = this.CollapsibleSlot(node.Right);
                var leftSlot = this.CollapsibleSlot(node.Left);
                if (rightSlot != null && leftSlot != null)
                    throw NotLowerable("a comparison between two template arguments");
                if (rightSlot != null || leftSlot != null)
                {
                    var other = rightSlot != null ? node.Left : node.Right;
                    var nonNull = this.LowerNonNullComparison(node, scope);
                    var whenNull = this.LowerNullComparison(other, node.NodeType, scope);
                    return new SlotNullableCompareNode((rightSlot ?? leftSlot)!, nonNull, whenNull);
                }
            }

            return this.LowerNonNullComparison(node, scope);
        }

        // A comparison against null: == / != are null tests, while an ordering operator (> >= < <=) over a lifted
        // nullable is always false in C# — `x.Age > min` with a null min matches nothing, never "Age IS NOT NULL".
        // The empty IN is the IR's portable "matches nothing" (every emitter renders it as 1 = 0).
        PredicateNode LowerNullComparison(Expression other, ExpressionType op, ElementScope scope) => op switch
        {
            ExpressionType.Equal => this.LowerNullCheck(other, true, scope),
            ExpressionType.NotEqual => this.LowerNullCheck(other, false, scope),
            _ => MatchesNothing
        };

        static readonly PredicateNode MatchesNothing = new InNode(new ConstantNode(null), []);

        PredicateNode LowerNonNullComparison(BinaryExpression node, ElementScope scope)
        {
            // Enum-as-string: when one operand is a string-stored enum property, the C# compiler has already
            // folded the other operand (an enum literal) to its underlying numeric constant, so bind that
            // constant as the enum's JSON member name instead — and the field lowers to text extraction via
            // FieldClrType. Covers both the LINQ path (numeric-folded constant) and the string grammar (which
            // produces a typed enum constant).
            var enumType = this.StringStoredEnumFieldType(node.Left) ?? this.StringStoredEnumFieldType(node.Right);
            ValueNode left, right;
            if (enumType != null)
            {
                left = this.StringStoredEnumFieldType(node.Left) != null
                    ? this.LowerValue(node.Left, scope) : this.LowerEnumConstant(node.Left, enumType, scope);
                right = this.StringStoredEnumFieldType(node.Right) != null
                    ? this.LowerValue(node.Right, scope) : this.LowerEnumConstant(node.Right, enumType, scope);
            }
            else
            {
                left = this.LowerValue(node.Left, scope);
                right = this.LowerValue(node.Right, scope);
            }

            if (node.NodeType == ExpressionType.NotEqual)
            {
                // SQL `col <> x` is UNKNOWN when col is NULL, so a NULL field would be dropped — but C# (and the
                // in-memory interpreter) treat `null != x` as true. Add an explicit IS NULL so a `!=` predicate
                // includes NULL-valued rows on every provider, matching the in-memory oracle.
                var nullBranch = left is RootFieldNode rf
                    ? (PredicateNode)new NullCheckRootNode(rf.JsonPath, true, rf.Source)
                    : new NullCheckExprNode(left, true);
                return new LogicalNode(LogicalOp.Or, new CompareNode(CompareOp.NotEqual, left, right), nullBranch);
            }
            return new CompareNode(ToCompareOp(node.NodeType), left, right);
        }

        // The CLR enum type of a document-property operand that serializes as a string, or null. Only genuine
        // field accesses (parameter-rooted, not a captured closure value) qualify.
        Type? StringStoredEnumFieldType(Expression operand)
        {
            var e = ClosureValueExtractor.StripConvert(operand);
            if (e is MemberExpression m && !ClosureValueExtractor.TryExtractCapturedValue(m, out _) && this.Slot(m) == null)
            {
                var t = Nullable.GetUnderlyingType(m.Type) ?? m.Type;
                if (t.IsEnum && EnumJsonStorage.SerializesAsString(t, jsonOptions))
                    return t;
            }
            return null;
        }

        // Lowers a constant operand compared against a string-stored enum field, converting its numeric/enum
        // value to the enum's JSON member name. Falls back to normal lowering when the operand isn't a
        // convertible constant (e.g. another field).
        ValueNode LowerEnumConstant(Expression operand, Type enumType, ElementScope scope)
        {
            var e = ClosureValueExtractor.StripConvert(operand);
            if (this.Slot(e) is { } slot)
                return slot with { EnumType = enumType };
            if (TryExtractConstantValue(e, out var raw) && ToEnumJsonString(raw, enumType) is { } s)
                return new ConstantNode(s);
            return this.LowerValue(operand, scope);
        }

        string? ToEnumJsonString(object? raw, Type enumType) => ExpressionLowerer.ToEnumJsonString(raw, enumType, jsonOptions);

        PredicateNode LowerNullCheck(Expression target, bool isNull, ElementScope scope)
        {
            var stripped = ClosureValueExtractor.StripConvert(target);

            // `c == null` in a join asks whether that side matched at all — a left join's unmatched row.
            if (sides != null && stripped is ParameterExpression p && sides.TryGetValue(p, out var side))
                return new SideMissingNode(side.Source, isNull);

            var value = this.LowerValue(stripped, scope);
            return value is RootFieldNode root
                ? new NullCheckRootNode(root.JsonPath, isNull, root.Source)
                : new NullCheckExprNode(value, isNull);
        }

        PredicateNode LowerPredicateMethod(MethodCallExpression node, ElementScope scope)
        {
            // DocumentFunctions spatial predicates — checked FIRST because names like Contains collide with
            // the string/Enumerable Contains handling below.
            if (node.Method.DeclaringType == typeof(DocumentFunctions) && TryMapSpatialOp(node.Method.Name, out var spatialOp))
            {
                this.RequireSingleDocument("A DocumentFunctions spatial predicate");
                double? meters = spatialOp == SpatialOp.WithinDistance ? Convert.ToDouble(ExtractValue(Unwrap(node.Arguments[2]))) : null;
                var aExpr = Unwrap(node.Arguments[0]);
                var bExpr = Unwrap(node.Arguments[1]);
                var aField = IsParameterRooted(aExpr);
                var bField = IsParameterRooted(bExpr);

                if (aField && !bField)
                    return new SpatialPredicateNode(spatialOp, this.GeometryFieldJsonPath(aExpr, scope), AsGeometry(ExtractValue(bExpr)), meters);
                if (bField && !aField)
                    return new SpatialPredicateNode(InvertSpatialOp(spatialOp), this.GeometryFieldJsonPath(bExpr, scope), AsGeometry(ExtractValue(aExpr)), meters);

                throw new NotSupportedException(
                    "A DocumentFunctions spatial call needs exactly one mapped geometry property and one constant Geometry argument.");
            }

            // DocumentFunctions.LuceneMatch(field, query) — a composable full-text predicate.
            if (node.Method.DeclaringType == typeof(DocumentFunctions) && node.Method.Name == nameof(DocumentFunctions.LuceneMatch))
            {
                this.RequireSingleDocument("DocumentFunctions.LuceneMatch");
                return new FullTextMatchNode(this.LuceneField(node.Arguments[0], scope), ParseLucene(node.Arguments[1]));
            }

            // Flag-enum test: enumValue.HasFlag(flag).
            if (node.Object != null && node.Method.Name == "HasFlag" && node.Method.DeclaringType == typeof(Enum))
                return new HasFlagNode(this.LowerValue(node.Object, scope), this.LowerValue(node.Arguments[0], scope));

            // string.IsNullOrEmpty(s) → (s IS NULL OR s = '').
            if (node.Method.DeclaringType == typeof(string) && node.Method.Name == "IsNullOrEmpty")
            {
                var s = this.LowerValue(node.Arguments[0], scope);
                return new LogicalNode(LogicalOp.Or, new NullCheckExprNode(s, true), new CompareNode(CompareOp.Equal, s, new ConstantNode("")));
            }

            // String LIKE methods.
            if (node.Object != null && node.Method.DeclaringType == typeof(string)
                && node.Method.Name is "Contains" or "StartsWith" or "EndsWith")
            {
                var kind = node.Method.Name switch
                {
                    "Contains" => LikeKind.Contains,
                    "StartsWith" => LikeKind.StartsWith,
                    _ => LikeKind.EndsWith
                };
                var target = this.LowerValue(node.Object, scope);
                if (IgnoresCase(node))
                {
                    // Case-insensitive overload: LOWER(target) LIKE lower(argument). The argument is folded here, so
                    // a template slot can't stay a parameter — the compiled filter binds by substitution instead.
                    if (this.Slot(node.Arguments[0]) != null)
                        throw NotLowerable("a case-insensitive string comparison");
                    var folded = ExtractValue(node.Arguments[0]) switch
                    {
                        string str => str.ToLowerInvariant(),
                        char ch => char.ToLowerInvariant(ch).ToString(),
                        var other => other
                    };
                    return new LikeNode(new ScalarFnNode(ScalarFn.Lower, [target], typeof(string)), folded, kind);
                }
                // A template argument rides in the LikeNode as its ParameterNode; the binder swaps in the value.
                var arg = (object?)this.Slot(node.Arguments[0]) ?? ExtractValue(node.Arguments[0]);
                return new LikeNode(target, arg, kind);
            }

            // Enumerable.Contains(source, item) / collection.Contains(item) → IN (...).
            if (node.Method.Name == "Contains" && TryGetInOperands(node, out var inCollection, out var inItem))
                return this.LowerIn(inCollection, inItem, scope);

            // Enumerable.Any(collection[, predicate]).
            if (node.Method.Name == "Any" && node.Method.DeclaringType == typeof(Enumerable))
            {
                var (collectionPath, collectionSource) = this.ResolveCollectionJsonPath(node.Arguments[0], scope);
                if (node.Arguments.Count == 1)
                    return new AnyNode(collectionPath, null, collectionSource);

                var (lambda, childScope) = this.OpenElementScope(node.Arguments[0], node.Arguments[1]);
                return new AnyNode(collectionPath, this.LowerPredicate(lambda.Body, childScope), collectionSource);
            }

            throw new NotSupportedException($"Method '{node.Method.Name}' on '{node.Method.DeclaringType?.Name}' is not supported.");
        }

        // Whether a string Contains/StartsWith/EndsWith call asks for a case-insensitive match: a StringComparison
        // argument (…IgnoreCase) or StartsWith/EndsWith(value, ignoreCase, culture). The comparison must be a
        // constant — a member of the document can't drive it. Overloads beyond these are rejected rather than having
        // an argument silently dropped.
        static bool IgnoresCase(MethodCallExpression node)
        {
            if (node.Arguments.Count == 1)
                return false;

            var second = node.Arguments[1];
            if (second.Type == typeof(StringComparison) && TryExtractConstantValue(ClosureValueExtractor.StripConvert(second), out var comparison) && comparison is StringComparison sc)
                return sc is StringComparison.OrdinalIgnoreCase or StringComparison.CurrentCultureIgnoreCase or StringComparison.InvariantCultureIgnoreCase;

            if (second.Type == typeof(bool) && TryExtractConstantValue(second, out var flag) && flag is bool ignoreCase)
                return ignoreCase;

            throw new NotSupportedException(
                $"'{node.Method.Name}' with these arguments is not supported in a query predicate. Pass a constant StringComparison (or ignoreCase flag).");
        }

        string FieldJsonPath(Expression fieldExpr, ElementScope scope) => this.LowerValue(fieldExpr, scope) switch
        {
            RootFieldNode r => r.JsonPath,
            ElementFieldNode e => e.JsonPath,
            _ => throw new NotSupportedException("A DocumentFunctions call's field argument must be a mapped document property.")
        };

        // The geometry argument of a spatial predicate / Distance — must name a mapped spatial property
        // (see SpatialPathGuard for why an unmapped one cannot be allowed through).
        string GeometryFieldJsonPath(Expression fieldExpr, ElementScope scope)
        {
            var path = this.FieldJsonPath(fieldExpr, scope);
            SpatialPathGuard.Require(path, spatialPaths, rootTypeInfo?.Type);
            return path;
        }

        // The full-text field argument (Unwraps the compiler's string cast) — must be a mapped property.
        string LuceneField(Expression fieldExpr, ElementScope scope)
        {
            var expr = Unwrap(fieldExpr);
            if (!IsParameterRooted(expr))
                throw new NotSupportedException("DocumentFunctions.LuceneMatch/LuceneScore's first argument must be a mapped full-text property.");
            return this.FieldJsonPath(expr, scope);
        }

        static FtQuery ParseLucene(Expression queryExpr)
        {
            var text = ExtractValue(Unwrap(queryExpr)) as string
                ?? throw new NotSupportedException("The Lucene query argument must be a constant, non-null string.");
            return LuceneQueryParser.Parse(text);
        }

        static bool TryMapSpatialOp(string methodName, out SpatialOp op)
        {
            op = methodName switch
            {
                nameof(DocumentFunctions.Intersects) => SpatialOp.Intersects,
                nameof(DocumentFunctions.Disjoint) => SpatialOp.Disjoint,
                nameof(DocumentFunctions.Contains) => SpatialOp.Contains,
                nameof(DocumentFunctions.Within) => SpatialOp.Within,
                nameof(DocumentFunctions.Covers) => SpatialOp.Covers,
                nameof(DocumentFunctions.CoveredBy) => SpatialOp.CoveredBy,
                nameof(DocumentFunctions.Touches) => SpatialOp.Touches,
                nameof(DocumentFunctions.Crosses) => SpatialOp.Crosses,
                nameof(DocumentFunctions.Overlaps) => SpatialOp.Overlaps,
                nameof(DocumentFunctions.GeoEquals) => SpatialOp.Equals,
                nameof(DocumentFunctions.WithinDistance) => SpatialOp.WithinDistance,
                _ => (SpatialOp)(-1)
            };
            return (int)op >= 0;
        }

        // Flip the argument order for asymmetric predicates when the field is the second argument.
        static SpatialOp InvertSpatialOp(SpatialOp op) => op switch
        {
            SpatialOp.Contains => SpatialOp.Within,
            SpatialOp.Within => SpatialOp.Contains,
            SpatialOp.Covers => SpatialOp.CoveredBy,
            SpatialOp.CoveredBy => SpatialOp.Covers,
            _ => op // Intersects/Disjoint/Touches/Crosses/Overlaps/Equals/WithinDistance are symmetric
        };

        // Strip Convert/upcast wrappers the compiler inserts (e.g. GeoPolygon → Geometry) so extraction/
        // field-detection see the underlying member or closure.
        static Expression Unwrap(Expression e)
        {
            while (e is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } u)
                e = u.Operand;
            return e;
        }

        static bool IsParameterRooted(Expression e)
        {
            while (true)
            {
                switch (e)
                {
                    case MemberExpression { Expression: { } inner }: e = inner; break;
                    case UnaryExpression u: e = u.Operand; break;
                    case ParameterExpression: return true;
                    // A path-resolved field IS the document field — this is what lets the geo and full-text
                    // functions work on a type-keyed JSON collection, whose fields never become member access.
                    case DocumentFieldExpression: return true;
                    default: return false;
                }
            }
        }

        static Geometry AsGeometry(object? value) => value switch
        {
            Geometry g => g,
            GeoPoint p => p,
            null => throw new NotSupportedException("A DocumentFunctions spatial query geometry cannot be null."),
            _ => throw new NotSupportedException($"'{value.GetType().Name}' is not a Geometry.")
        };

        PredicateNode LowerIn(Expression collectionExpr, Expression itemExpr, ElementScope scope)
        {
            if (this.Slot(collectionExpr) is { } slot)
                return new SlotInNode(this.LowerValue(itemExpr, scope), slot, collectionExpr.ToString());

            if (ExtractValue(collectionExpr) is not System.Collections.IEnumerable enumerable || enumerable is string)
                throw new NotSupportedException($"'Contains' requires a constant collection of values, found '{collectionExpr}'.");

            var items = new List<object?>();
            foreach (var item in enumerable)
                items.Add(this.NormalizeConstant(item));

            return new InNode(this.LowerValue(itemExpr, scope), items);
        }

        public ValueNode LowerValue(Expression expr, ElementScope scope)
        {
            // A template argument (or a member of one) is a value bound later — never a document path, which is what
            // the member-chain resolution below would otherwise make of a parameter-rooted chain.
            if (this.Slot(expr) is { } slot)
                return slot;

            // (int)x.Ref.Value — a cast of a C# union's value to one of its cases: the union property's own path,
            // typed as the case so it compares (and extracts) as that type rather than as object.
            if (UnionSupport.CastCaseType(expr) is { } caseType)
            {
                var unionType = ((MemberExpression)ClosureValueExtractor.StripConvert(expr)).Expression!.Type;
                var guard = UnionSupport.ScalarGuardKind(unionType, caseType, jsonOptions);
                return this.LowerValue(ClosureValueExtractor.StripConvert(expr), scope) switch
                {
                    RootFieldNode root when guard is { } kind => new GuardedFieldNode(root with { ClrType = this.FieldClrType(caseType) }, kind),
                    RootFieldNode root => root with { ClrType = this.FieldClrType(caseType) },
                    ElementFieldNode element => element with { ClrType = this.FieldClrType(caseType) },
                    var other => other
                };
            }

            expr = ClosureValueExtractor.StripConvert(expr);

            switch (expr)
            {
                // A path-resolved field is already a (path, type) pair — no member chain to walk. FieldClrType
                // still applies so a string-stored enum extracts as text, matching the member-access path.
                case DocumentFieldExpression field:
                    this.RequireSingleDocument("A schema-free field");
                    return new RootFieldNode(field.JsonPath, this.FieldClrType(field.ClrType));

                case ConstantExpression c:
                    return new ConstantNode(this.NormalizeConstant(c.Value));

                case MemberExpression member:
                    return this.LowerMember(member, scope);

                case ParameterExpression p when scope.InElement && p == scope.Param && scope.IsPrimitive:
                    return new ElementValueNode();

                case MethodCallExpression m:
                    return this.LowerValueMethod(m, scope);

                case BinaryExpression { NodeType: ExpressionType.And } b:
                    return new BitAndNode(this.LowerValue(b.Left, scope), this.LowerValue(b.Right, scope));

                case BinaryExpression { NodeType: ExpressionType.Add } b when b.Type == typeof(string):
                    return new ScalarFnNode(ScalarFn.Concat, [this.LowerValue(b.Left, scope), this.LowerValue(b.Right, scope)], typeof(string));

                case BinaryExpression b when TryArithOp(b.NodeType, out var arith):
                {
                    var left = this.LowerValue(b.Left, scope);
                    var right = this.LowerValue(b.Right, scope);
                    if (left is ConstantNode or ParameterNode && right is ConstantNode or ParameterNode && (left is ParameterNode || right is ParameterNode))
                        throw NotLowerable("arithmetic over template arguments, which lowering folds to a constant");
                    // Arithmetic over captured values alone (year - 1) is a constant the caller could have computed —
                    // fold it, so a provider without arithmetic support never sees an ArithmeticNode it didn't need.
                    return left is ConstantNode && right is ConstantNode
                        ? new ConstantNode(this.NormalizeConstant(ExpressionInterpreter.EvaluateClosed(b)))
                        : new ArithmeticNode(arith, left, right, b.Type);
                }

                default:
                    throw new NotSupportedException($"Expression '{expr}' is not supported as a query value.");
            }
        }

        ValueNode LowerMember(MemberExpression node, ElementScope scope)
        {
            // Captured variable (closure access) — bind as a parameter.
            if (ClosureValueExtractor.TryExtractCapturedValue(node, out var captured))
                return new ConstantNode(this.NormalizeConstant(captured));

            // x.Metadata.CreatedAt / UpdatedAt → the store's envelope timestamp, not a body path.
            if (node.Expression is MemberExpression { Type: var metadataType } metadataMember && metadataType == typeof(DocumentMetadata))
                return this.LowerEnvelope(node, metadataMember, scope);

            // string.Length → LENGTH(...).
            if (node.Member.Name == "Length" && node.Expression?.Type == typeof(string))
                return new ScalarFnNode(ScalarFn.Length, [this.LowerValue(node.Expression, scope)], typeof(int));

            // DateTime / DateTimeOffset component access → date-part functions.
            if (node.Expression != null)
            {
                var exprType = Nullable.GetUnderlyingType(node.Expression.Type) ?? node.Expression.Type;
                if (exprType == typeof(DateTime) || exprType == typeof(DateTimeOffset))
                {
                    ScalarFn? part = node.Member.Name switch
                    {
                        "Year" => ScalarFn.Year,
                        "Month" => ScalarFn.Month,
                        "Day" => ScalarFn.Day,
                        "Hour" => ScalarFn.Hour,
                        "Minute" => ScalarFn.Minute,
                        "Second" => ScalarFn.Second,
                        _ => null
                    };
                    if (part != null)
                        return new ScalarFnNode(part.Value, [this.LowerValue(node.Expression, scope)], typeof(int));
                }
            }

            // Element property inside a json_each body.
            if (scope.InElement && IsParameterAccess(node, scope.Param!))
            {
                if (scope.IsPrimitive)
                    return new ElementValueNode();

                var chain = BuildMemberChain(node, scope.Param!);
                var jsonPath = scope.ElementTypeInfo != null
                    ? JsonPropertyNameResolver.BuildJsonPath(jsonOptions, scope.ElementTypeInfo, chain)
                    : string.Join('.', chain);
                return new ElementFieldNode(jsonPath, this.FieldClrType(node.Type));
            }

            // Collection size: x.Items.Count / x.Items.Length → array length.
            var sizeKind = CollectionMember.Classify(node, out var sizeCollection);
            if (sizeKind == CollectionSizeKind.ArrayLength)
            {
                var sizeChain = BuildMemberChainFromRoot(sizeCollection, out var sizeRoot);
                if (sizeChain != null)
                {
                    var (sizeTypeInfo, sizeSource) = this.Root(sizeRoot, sizeChain[0]);
                    return new ArrayLengthNode(JsonPropertyNameResolver.BuildJsonPath(jsonOptions, sizeTypeInfo, sizeChain), sizeSource);
                }
            }
            else if (sizeKind == CollectionSizeKind.Unsupported)
            {
                throw new NotSupportedException(
                    $"'{node.Member.DeclaringType?.Name}.{node.Member.Name}' is not supported in queries. " +
                    "Use '.Count()' or '.Any()' for collection length.");
            }

            // Root document property — or a computed property, whose definition is lowered inline.
            var rootChain = BuildMemberChainFromRoot(node, out var root);
            if (rootChain != null)
            {
                if (computed != null && rootChain.Count == 1 && computed.TryGetValue(rootChain[0], out var mapping))
                    return this.LowerComputed(rootChain[0], mapping, scope);

                var (typeInfo, source) = this.Root(root, rootChain[0]);
                return new RootFieldNode(JsonPropertyNameResolver.BuildJsonPath(jsonOptions, typeInfo, rootChain), this.FieldClrType(node.Type), source);
            }

            throw new NotSupportedException($"Member expression '{node}' is not supported.");
        }

        ValueNode LowerEnvelope(MemberExpression node, MemberExpression metadataMember, ElementScope scope)
        {
            if (metadataMember.Expression is not ParameterExpression root || (scope.InElement && root == scope.Param))
                throw new NotSupportedException(
                    $"'{metadataMember}' is not a document's own DocumentMetadata property. Only the root document carries " +
                    "envelope metadata — a nested object's DocumentMetadata is plain data and cannot be queried.");

            var field = node.Member.Name switch
            {
                nameof(DocumentMetadata.CreatedAt) => EnvelopeField.CreatedAt,
                nameof(DocumentMetadata.UpdatedAt) => EnvelopeField.UpdatedAt,
                nameof(DocumentMetadata.TenantId) => throw new NotSupportedException(
                    "DocumentMetadata.TenantId cannot be queried — every query is already scoped to the current tenant."),
                _ => throw new NotSupportedException(
                    $"DocumentMetadata.{node.Member.Name} is not stored and cannot be queried — filter or order on CreatedAt or UpdatedAt.")
            };
            var (_, source) = this.Root(root);
            return new EnvelopeFieldNode(field, source);
        }

        ValueNode LowerComputed(string name, ComputedMapping mapping, ElementScope scope)
        {
            // Materialized → reference the real column; otherwise inline the definition (alias mode).
            if (mapping.MaterializedColumn != null)
                return new ComputedColumnNode(mapping.MaterializedColumn, mapping.ResultType);

            if (!this.expandingComputed.Add(name))
                throw new NotSupportedException($"Computed property '{name}' on '{mapping.DocumentType.Name}' references itself.");
            try
            {
                return this.LowerValue(mapping.Definition.Body, scope);
            }
            finally
            {
                this.expandingComputed.Remove(name);
            }
        }

        ValueNode LowerValueMethod(MethodCallExpression node, ElementScope scope)
        {
            // DocumentFunctions.Distance(field, query) — a spatial distance value (for OrderBy).
            if (node.Method.DeclaringType == typeof(DocumentFunctions) && node.Method.Name == nameof(DocumentFunctions.Distance))
            {
                this.RequireSingleDocument("DocumentFunctions.Distance");
                var aExpr = Unwrap(node.Arguments[0]);
                var bExpr = Unwrap(node.Arguments[1]);
                if (IsParameterRooted(aExpr) && !IsParameterRooted(bExpr))
                    return new SpatialDistanceNode(this.GeometryFieldJsonPath(aExpr, scope), AsGeometry(ExtractValue(bExpr)));
                if (IsParameterRooted(bExpr) && !IsParameterRooted(aExpr))
                    return new SpatialDistanceNode(this.GeometryFieldJsonPath(bExpr, scope), AsGeometry(ExtractValue(aExpr)));
                throw new NotSupportedException("DocumentFunctions.Distance needs one mapped geometry property and one constant Geometry.");
            }

            // DocumentFunctions.LuceneScore(field, query) — a full-text relevance value (for OrderBy / projection).
            if (node.Method.DeclaringType == typeof(DocumentFunctions) && node.Method.Name == nameof(DocumentFunctions.LuceneScore))
            {
                this.RequireSingleDocument("DocumentFunctions.LuceneScore");
                return new FullTextScoreNode(this.LuceneField(node.Arguments[0], scope), ParseLucene(node.Arguments[1]));
            }

            // Library functions with no BCL equivalent (DocumentFunctions.*).
            if (node.Method.DeclaringType == typeof(DocumentFunctions))
            {
                var fn = node.Method.Name switch
                {
                    nameof(DocumentFunctions.Soundex) => ScalarFn.Soundex,
                    _ => throw new NotSupportedException($"DocumentFunctions.{node.Method.Name} is not translatable.")
                };
                return new ScalarFnNode(fn, [.. node.Arguments.Select(a => this.LowerValue(a, scope))], node.Method.ReturnType);
            }

            // String value-producing methods.
            if (node.Object != null && node.Method.DeclaringType == typeof(string))
            {
                var target = this.LowerValue(node.Object, scope);
                switch (node.Method.Name)
                {
                    case "ToLower" or "ToLowerInvariant":
                        return new ScalarFnNode(ScalarFn.Lower, [target], typeof(string));
                    case "ToUpper" or "ToUpperInvariant":
                        return new ScalarFnNode(ScalarFn.Upper, [target], typeof(string));
                    case "Trim" when node.Arguments.Count == 0:
                        return new ScalarFnNode(ScalarFn.Trim, [target], typeof(string));
                    case "TrimStart" when node.Arguments.Count == 0:
                        return new ScalarFnNode(ScalarFn.TrimStart, [target], typeof(string));
                    case "TrimEnd" when node.Arguments.Count == 0:
                        return new ScalarFnNode(ScalarFn.TrimEnd, [target], typeof(string));
                    case "Substring":
                        return new ScalarFnNode(ScalarFn.Substring, this.WithArgs(target, node.Arguments, scope), typeof(string));
                    case "Replace" when node.Arguments.Count == 2:
                        return new ScalarFnNode(ScalarFn.Replace, this.WithArgs(target, node.Arguments, scope), typeof(string));
                    case "IndexOf" when node.Arguments.Count == 1:
                        return new ScalarFnNode(ScalarFn.IndexOf, this.WithArgs(target, node.Arguments, scope), typeof(int));
                    default:
                        throw new NotSupportedException($"String method '{node.Method.Name}' is not supported in a query value.");
                }
            }

            // Math.* functions.
            if (node.Method.DeclaringType == typeof(Math))
            {
                var fn = node.Method.Name switch
                {
                    "Abs" => ScalarFn.Abs,
                    "Ceiling" => ScalarFn.Ceiling,
                    "Floor" => ScalarFn.Floor,
                    "Round" => ScalarFn.Round,
                    "Sqrt" => ScalarFn.Sqrt,
                    "Pow" => ScalarFn.Pow,
                    "Sign" => ScalarFn.Sign,
                    _ => throw new NotSupportedException($"Math.{node.Method.Name} is not supported in a query.")
                };
                return new ScalarFnNode(fn, [.. node.Arguments.Select(a => this.LowerValue(a, scope))], node.Method.ReturnType);
            }

            if (node.Method.Name == "Count" && node.Method.DeclaringType == typeof(Enumerable))
            {
                var (collectionPath, collectionSource) = this.ResolveCollectionJsonPath(node.Arguments[0], scope);
                if (node.Arguments.Count == 1)
                    return new ArrayLengthNode(collectionPath, collectionSource);

                var (lambda, childScope) = this.OpenElementScope(node.Arguments[0], node.Arguments[1]);
                return new CountSubqueryNode(collectionPath, this.LowerPredicate(lambda.Body, childScope), collectionSource);
            }

            // User-registered custom translation (MapFunctionTranslation).
            if (registry != null && registry.TryGet(node.Method, out var sqlName))
                return new CustomFnNode(sqlName, [.. node.Arguments.Select(a => this.LowerValue(a, scope))]);

            throw new NotSupportedException($"Method '{node.Method.Name}' on '{node.Method.DeclaringType?.Name}' is not supported as a query value.");
        }

        ValueNode[] WithArgs(ValueNode target, IReadOnlyList<Expression> args, ElementScope scope)
        {
            var result = new ValueNode[args.Count + 1];
            result[0] = target;
            for (var i = 0; i < args.Count; i++)
                result[i + 1] = this.LowerValue(args[i], scope);
            return result;
        }

        (LambdaExpression Lambda, ElementScope Scope) OpenElementScope(Expression collectionExpr, Expression lambdaArg)
        {
            var lambda = (LambdaExpression)StripQuotes(lambdaArg);
            var elementType = GetCollectionElementType(collectionExpr.Type);
            var isPrimitive = IsPrimitiveType(elementType);
            var elementTypeInfo = isPrimitive ? null : jsonOptions.GetTypeInfo(elementType);
            return (lambda, new ElementScope(lambda.Parameters[0], elementTypeInfo, isPrimitive));
        }

        (string JsonPath, string? Source) ResolveCollectionJsonPath(Expression collectionExpr, ElementScope scope)
        {
            // Collections referenced inside an element body are not supported (no nested-root context),
            // matching the original visitor; resolve against the root document.
            var chain = BuildMemberChainFromRoot(collectionExpr, out var root);
            if (chain == null || (root != null && slots != null && slots.ContainsKey(root)))
                throw new NotSupportedException($"Collection expression '{collectionExpr}' is not supported.");
            var (typeInfo, source) = this.Root(root, chain[0]);
            return (JsonPropertyNameResolver.BuildJsonPath(jsonOptions, typeInfo, chain), source);
        }
    }

    // ── Static helpers (ported from JsonExpressionVisitor) ──────────────────

    static bool TryArithOp(ExpressionType t, out ArithOp op)
    {
        switch (t)
        {
            case ExpressionType.Add or ExpressionType.AddChecked: op = ArithOp.Add; return true;
            case ExpressionType.Subtract or ExpressionType.SubtractChecked: op = ArithOp.Subtract; return true;
            case ExpressionType.Multiply or ExpressionType.MultiplyChecked: op = ArithOp.Multiply; return true;
            case ExpressionType.Divide: op = ArithOp.Divide; return true;
            default: op = default; return false;
        }
    }

    static bool IsComparison(ExpressionType t) => t is ExpressionType.Equal or ExpressionType.NotEqual
        or ExpressionType.GreaterThan or ExpressionType.GreaterThanOrEqual
        or ExpressionType.LessThan or ExpressionType.LessThanOrEqual;

    static CompareOp ToCompareOp(ExpressionType t) => t switch
    {
        ExpressionType.Equal => CompareOp.Equal,
        ExpressionType.NotEqual => CompareOp.NotEqual,
        ExpressionType.GreaterThan => CompareOp.GreaterThan,
        ExpressionType.GreaterThanOrEqual => CompareOp.GreaterThanOrEqual,
        ExpressionType.LessThan => CompareOp.LessThan,
        ExpressionType.LessThanOrEqual => CompareOp.LessThanOrEqual,
        _ => throw new NotSupportedException($"Binary operator '{t}' is not supported.")
    };

    static bool TryGetInOperands(MethodCallExpression node, out Expression collection, out Expression item)
    {
        if (node.Object == null && node.Arguments.Count == 2)
        {
            collection = node.Arguments[0];
            item = node.Arguments[1];
            return true;
        }

        if (node.Object != null && node.Arguments.Count == 1)
        {
            collection = node.Object;
            item = node.Arguments[0];
            return true;
        }

        collection = null!;
        item = null!;
        return false;
    }

    static object? ExtractValue(Expression expr)
    {
        if (expr is ConstantExpression c)
            return c.Value;
        if (expr is MemberExpression m && ClosureValueExtractor.TryExtractCapturedValue(m, out var val))
            return val;
        throw new NotSupportedException($"Cannot extract value from expression '{expr}'.");
    }

    // Non-throwing form of ExtractValue: true (with the value) for a literal or captured-closure constant,
    // false for anything else (e.g. a field access).
    static bool TryExtractConstantValue(Expression expr, out object? value)
    {
        if (expr is ConstantExpression c)
        {
            value = c.Value;
            return true;
        }
        if (expr is MemberExpression m && ClosureValueExtractor.TryExtractCapturedValue(m, out value))
            return true;
        value = null;
        return false;
    }

    static bool IsParameterAccess(Expression node, ParameterExpression param)
    {
        var current = node;
        while (current is MemberExpression m)
            current = m.Expression;
        return current == param;
    }

    // Both chain builders pass through casts and skip a C# union's .Value hop (UnionSupport): a union is stored as its
    // bare case value, so ((Dog)x.Pet.Value).GoodBoy is the path pet.goodBoy.
    static List<string> BuildMemberChain(Expression node, ParameterExpression stopAt)
    {
        var (members, _) = UnionSupport.WalkMembers(node);
        var chain = new List<string>(members.Count);
        foreach (var m in members)
        {
            chain.Insert(0, m.Member.Name);
            if (UnionSupport.StripCastsAndUnionValues(m.Expression!) == stopAt)
                break;
        }
        return chain;
    }

    static List<string>? BuildMemberChainFromRoot(Expression node, out ParameterExpression? root)
    {
        var (members, end) = UnionSupport.WalkMembers(node);
        root = end as ParameterExpression;
        if (root == null)
            return null;
        var chain = new List<string>(members.Count);
        for (var i = members.Count - 1; i >= 0; i--)
            chain.Add(members[i].Member.Name);
        return chain;
    }

    static Expression StripQuotes(Expression expr)
        => expr is UnaryExpression { NodeType: ExpressionType.Quote } u ? u.Operand : expr;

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
            if (iface.IsGenericType && iface.GetGenericTypeDefinition() == typeof(IEnumerable<>))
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
}

/// <summary>
/// One side of a join, as the lowerer sees it: the table alias its columns are qualified with, the metadata its
/// member chains resolve through, and its computed properties (which a join cannot address).
/// </summary>
sealed record JoinSide(string Source, JsonTypeInfo TypeInfo, IReadOnlyDictionary<string, ComputedMapping>? Computed = null);
