namespace Shiny.DocumentDb.Internal.Query;

/// <summary>
/// Backend-agnostic intermediate representation for a <c>Where</c> predicate. The recognition layer
/// (<see cref="ExpressionLowerer"/>) lowers a LINQ expression tree — or, in future, a parsed filter
/// string — into this node set; each backend emits from it (relational SQL via
/// <see cref="SqlPredicateEmitter"/>, and later Cosmos SQL / Mongo BSON / in-memory interpretation).
/// </summary>
/// <remarks>
/// All JSON paths carried by <see cref="RootFieldNode"/> / <see cref="ElementFieldNode"/> are already
/// resolved (naming policy + nested type info applied), so emitters stay stateless walks that only
/// allocate parameters in visit order.
/// </remarks>
abstract record QueryNode;

// ── Values (produce a scalar SQL fragment) ──────────────────────────────────

abstract record ValueNode : QueryNode;

/// <summary>
/// A document property: <c>json_extract(Data, '$.path')</c>, typed by <see cref="ClrType"/>. <see cref="Source"/> is the
/// table alias the column is qualified with when the query joins two documents, and <c>null</c> otherwise.
/// </summary>
sealed record RootFieldNode(string JsonPath, Type ClrType, string? Source = null) : ValueNode;

/// <summary>An object-element property inside a <c>json_each</c> body: <c>json_extract(value, '$.path')</c>.</summary>
sealed record ElementFieldNode(string JsonPath, Type ClrType) : ValueNode;

/// <summary><paramref name="Field"/>, read only when its JSON value is of <paramref name="Kind"/> (null otherwise) — a C#
/// union value cast to one of its scalar cases.</summary>
sealed record GuardedFieldNode(RootFieldNode Field, System.Text.Json.JsonValueKind Kind) : ValueNode;

/// <summary>The scalar value of a primitive-collection element inside a <c>json_each</c> body.</summary>
sealed record ElementValueNode : ValueNode;

/// <summary>A captured/literal value, bound as a parameter at emit time (value normalized then).</summary>
sealed record ConstantNode(object? Value) : ValueNode;

/// <summary>Collection length: <c>json_array_length(Data, '$.path')</c> — from <c>.Count</c>/<c>.Length</c>/<c>.Count()</c>.</summary>
sealed record ArrayLengthNode(string JsonPath, string? Source = null) : ValueNode;

/// <summary>Filtered collection count: <c>(SELECT COUNT(*) FROM json_each(...) WHERE pred)</c> — from <c>.Count(pred)</c>.</summary>
sealed record CountSubqueryNode(string CollectionJsonPath, PredicateNode Predicate, string? Source = null) : ValueNode;

/// <summary>A scalar function applied to argument values (string/math/date/phonetic), rendered via the provider dialect.</summary>
sealed record ScalarFnNode(ScalarFn Fn, IReadOnlyList<ValueNode> Args, Type ResultType) : ValueNode;

/// <summary>Bitwise AND of two integer-valued operands — backs flag-enum tests.</summary>
sealed record BitAndNode(ValueNode Left, ValueNode Right) : ValueNode;

/// <summary>A materialized computed property: a real generated/computed column referenced by name.</summary>
sealed record ComputedColumnNode(string Column, Type ClrType) : ValueNode;

/// <summary>A store-owned envelope timestamp, surfaced on the document through <see cref="DocumentMetadata"/>.</summary>
enum EnvelopeField { CreatedAt, UpdatedAt }

/// <summary>
/// <c>x.Metadata.CreatedAt</c> / <c>x.Metadata.UpdatedAt</c> — the envelope column (relational) or field (document
/// providers), never the body. <see cref="Source"/> is the join alias, null on a single-document query.
/// </summary>
sealed record EnvelopeFieldNode(EnvelopeField Field, string? Source = null) : ValueNode;

/// <summary>
/// The envelope <c>Id</c> column, standing in for the document's id property in an equality or <c>IN</c> test so the
/// primary key serves the lookup instead of a scan of <c>json_extract(Data, '$.id')</c>. Produced only by
/// <see cref="IdColumnRewriter"/> on the relational path, for string ids the column stores verbatim.
/// </summary>
sealed record IdColumnNode : ValueNode;

enum ArithOp { Add, Subtract, Multiply, Divide }

/// <summary>Numeric arithmetic (<c>+ - * /</c>) over two value operands, rendered as a SQL infix expression.</summary>
sealed record ArithmeticNode(ArithOp Op, ValueNode Left, ValueNode Right, Type ResultType) : ValueNode;

/// <summary>A user-registered custom function, emitted as <c>SqlFunctionName(arg0, …)</c>.</summary>
sealed record CustomFnNode(string SqlFunctionName, IReadOnlyList<ValueNode> Args) : ValueNode;

// ── Predicates (produce a boolean SQL fragment) ─────────────────────────────

abstract record PredicateNode : QueryNode;

enum LogicalOp { And, Or }

sealed record LogicalNode(LogicalOp Op, PredicateNode Left, PredicateNode Right) : PredicateNode;

sealed record NotNode(PredicateNode Operand) : PredicateNode;

enum CompareOp { Equal, NotEqual, GreaterThan, GreaterThanOrEqual, LessThan, LessThanOrEqual }

sealed record CompareNode(CompareOp Op, ValueNode Left, ValueNode Right) : PredicateNode;

/// <summary>Root-property null test, emitted via the provider's JSON null check.</summary>
sealed record NullCheckRootNode(string JsonPath, bool IsNull, string? Source = null) : PredicateNode;

/// <summary>The JSON value at a root path is of <paramref name="Kind"/> (<see cref="System.Text.Json.JsonValueKind.True"/>
/// meaning any boolean) — a C# union case test.</summary>
sealed record JsonKindNode(string JsonPath, System.Text.Json.JsonValueKind Kind, string? Source = null) : PredicateNode;

/// <summary>Null test on an arbitrary value expression: <c>(expr IS [NOT] NULL)</c>.</summary>
sealed record NullCheckExprNode(ValueNode Target, bool IsNull) : PredicateNode;

/// <summary>
/// Whether one side of a join matched at all — <c>c == null</c> over a left join's right document. Emitted as a test
/// on that side's <c>Id</c> column, which is null exactly when the outer join found no row.
/// </summary>
sealed record SideMissingNode(string Source, bool IsMissing) : PredicateNode;

enum LikeKind { Contains, StartsWith, EndsWith }

sealed record LikeNode(ValueNode Target, object? Argument, LikeKind Kind) : PredicateNode;

/// <summary>Membership test lowered to native <c>IN (...)</c>. An empty value set emits <c>(1 = 0)</c>.</summary>
sealed record InNode(ValueNode Item, IReadOnlyList<object?> Values) : PredicateNode;

/// <summary>
/// <c>Enumerable.Any</c> over a collection. <see cref="Predicate"/> null ⇒ non-empty test
/// (<c>json_array_length(...) &gt; 0</c>); otherwise <c>(SELECT COUNT(*) FROM json_each(...) WHERE pred) &gt; 0</c>.
/// </summary>
sealed record AnyNode(string CollectionJsonPath, PredicateNode? Predicate, string? Source = null) : PredicateNode;

/// <summary>A value used directly as a boolean predicate (a bare bool member / constant).</summary>
sealed record BoolValueNode(ValueNode Value) : PredicateNode;

/// <summary>
/// Flag-enum "has all bits" test (<c>Enum.HasFlag</c> / <c>(x &amp; f) == f</c>). Emitted as
/// <c>(BitAnd(field, mask) = mask)</c> on relational/Cosmos and <c>$bitsAllSet</c> on Mongo.
/// </summary>
sealed record HasFlagNode(ValueNode Field, ValueNode Mask) : PredicateNode;

enum SpatialOp { Intersects, Disjoint, Contains, Within, Covers, CoveredBy, Touches, Crosses, Overlaps, Equals, WithinDistance }

/// <summary>
/// A spatial predicate between a mapped geometry field (<see cref="JsonPath"/>) and a constant query
/// <see cref="Geometry"/>. Emitted by the provider's spatial dialect seam — a native <c>ST_*</c>/<c>SDO</c>
/// predicate or an R*Tree-pruned UDF refine (SQLite). Throws on providers without spatial support.
/// </summary>
sealed record SpatialPredicateNode(SpatialOp Op, string JsonPath, Geometry Query, double? Meters) : PredicateNode;

/// <summary>Distance from a mapped geometry field to a constant query geometry — <c>DocumentFunctions.Distance</c>,
/// for use in <c>OrderBy</c>. Rendered by the provider's spatial distance seam.</summary>
sealed record SpatialDistanceNode(string JsonPath, Geometry Query) : ValueNode;

/// <summary>
/// A composable full-text predicate — <c>DocumentFunctions.LuceneMatch</c> — over a mapped full-text field
/// (<see cref="JsonPath"/> identifies the mapping) against a parsed Lucene <see cref="FullText.FtQuery"/>.
/// Emitted by the provider's full-text seam as a native MATCH/CONTAINS/@@ subquery; throws on providers
/// without full-text support, or for operators outside the provider's <see cref="FullText.FtCapabilities"/>.
/// </summary>
sealed record FullTextMatchNode(string JsonPath, FullText.FtQuery Query) : PredicateNode;

/// <summary>Relevance score of a mapped full-text field against a Lucene query — <c>DocumentFunctions.LuceneScore</c>,
/// for use in <c>OrderBy</c>/projections. Rendered by the provider's full-text score seam (BM25, ts_rank, …).</summary>
sealed record FullTextScoreNode(string JsonPath, FullText.FtQuery Query) : ValueNode;

// ── Template slots (compiled filters) ───────────────────────────────────────
// Produced only when a filter template is lowered once for reuse (FilterTemplate). Every slot node is replaced by
// TemplateBinder before an emitter sees the tree, so the bound IR is exactly what lowering the same predicate with
// those values captured would have produced — no emitter knows these nodes exist.

/// <summary>
/// A template argument: slot <see cref="Slot"/>'s value, read through <see cref="Path"/> (members of the argument,
/// outermost last — <c>f.Range.Min</c> is <c>[Range, Min]</c>). <see cref="EnumType"/> is set when the value is
/// compared against a string-stored enum field, and binds as that enum's JSON member name.
/// </summary>
sealed record ParameterNode(int Slot, System.Reflection.MemberInfo[] Path, Type? EnumType = null) : ValueNode;

/// <summary>
/// A comparison with a template argument that lowering collapses to a null test when the captured value is null.
/// Binds to <see cref="WhenNull"/> for a null argument and to <see cref="NonNull"/> otherwise.
/// </summary>
sealed record SlotNullableCompareNode(ParameterNode Argument, PredicateNode NonNull, PredicateNode WhenNull) : PredicateNode;

/// <summary>An <c>IN</c> test whose value set is a template argument, expanded into an <see cref="InNode"/> at bind time.</summary>
sealed record SlotInNode(ValueNode Item, ParameterNode Values, string CollectionText) : PredicateNode;
