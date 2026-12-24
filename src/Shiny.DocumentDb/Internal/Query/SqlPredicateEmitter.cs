using System.Globalization;
using Shiny.DocumentDb.Internal.FullText;

namespace Shiny.DocumentDb.Internal.Query;

/// <summary>
/// Emits a relational SQL <c>WHERE</c> fragment (plus its bound parameters) from the <see cref="QueryNode"/>
/// IR, using an <see cref="IDatabaseProvider"/> for dialect spelling. Each node renders to a SQL string;
/// parameters are allocated in visit order (<c>@p0</c>, <c>@p1</c>, …) so output matches the original
/// direct-visitor translation exactly.
/// </summary>
sealed class SqlPredicateEmitter
{
    readonly Dictionary<string, object?> parameters = new();
    readonly IDatabaseProvider provider;
    readonly string paramPrefix;
    readonly bool inlineConstants;
    readonly string? tableName;
    readonly string? fullTextTypeName;
    readonly FullTextMapping? fullTextMapping;
    int paramIndex;

    SqlPredicateEmitter(IDatabaseProvider provider, string paramPrefix = "@p", bool inlineConstants = false, string? tableName = null,
        string? fullTextTypeName = null, FullTextMapping? fullTextMapping = null)
    {
        this.provider = provider;
        this.paramPrefix = paramPrefix;
        this.inlineConstants = inlineConstants;
        this.tableName = tableName;
        this.fullTextTypeName = fullTextTypeName;
        this.fullTextMapping = fullTextMapping;
    }

    public static (string Sql, Dictionary<string, object?> Parameters) Emit(PredicateNode root, IDatabaseProvider provider, string? tableName = null,
        string? fullTextTypeName = null, FullTextMapping? fullTextMapping = null)
    {
        var emitter = new SqlPredicateEmitter(provider, tableName: tableName, fullTextTypeName: fullTextTypeName, fullTextMapping: fullTextMapping);
        var sql = emitter.Predicate(root);
        return (sql, emitter.parameters);
    }

    /// <summary>Emits a predicate with a custom parameter prefix so its parameters don't collide with a
    /// separately-emitted WHERE clause (used by the keyset seek predicate in cursor pagination).</summary>
    public static (string Sql, Dictionary<string, object?> Parameters) EmitPredicate(PredicateNode root, IDatabaseProvider provider, string paramPrefix, string? tableName = null)
    {
        var emitter = new SqlPredicateEmitter(provider, paramPrefix, tableName: tableName);
        var sql = emitter.Predicate(root);
        return (sql, emitter.parameters);
    }

    /// <summary>Emits a single scalar value (for projections) with a custom parameter prefix to avoid
    /// collisions with the WHERE clause's <c>@p</c> parameters.</summary>
    public static (string Sql, Dictionary<string, object?> Parameters) EmitValue(ValueNode root, IDatabaseProvider provider, string paramPrefix, string? tableName = null,
        string? fullTextTypeName = null, FullTextMapping? fullTextMapping = null)
    {
        var emitter = new SqlPredicateEmitter(provider, paramPrefix, tableName: tableName, fullTextTypeName: fullTextTypeName, fullTextMapping: fullTextMapping);
        var sql = emitter.Value(root);
        return (sql, emitter.parameters);
    }

    /// <summary>Emits a scalar value with constants inlined as SQL literals (no parameters) — for contexts
    /// that cannot bind parameters, such as a generated/computed column definition.</summary>
    public static string EmitValueInline(ValueNode root, IDatabaseProvider provider)
        => new SqlPredicateEmitter(provider, inlineConstants: true).Value(root);

    /// <summary>Emits a predicate with constants inlined as SQL literals (no parameters) — for contexts that
    /// cannot bind parameters, such as a partial index's <c>WHERE</c> clause.</summary>
    public static string EmitPredicateInline(PredicateNode root, IDatabaseProvider provider)
        => new SqlPredicateEmitter(provider, inlineConstants: true).Predicate(root);

    string Predicate(PredicateNode node) => node switch
    {
        LogicalNode l => $"({this.Predicate(l.Left)}{(l.Op == LogicalOp.And ? " AND " : " OR ")}{this.Predicate(l.Right)})",
        NotNode n => $"NOT ({this.Predicate(n.Operand)})",
        CompareNode c => this.Compare(c),
        NullCheckRootNode nr => $"({this.provider.JsonNullCheck(Column(nr.Source), nr.JsonPath, nr.IsNull)})",
        JsonKindNode jk => $"({this.provider.JsonKindCheck(Column(jk.Source), jk.JsonPath, jk.Kind)})",
        NullCheckExprNode ne => $"({this.Value(ne.Target)}{(ne.IsNull ? " IS NULL" : " IS NOT NULL")})",
        LikeNode like => this.Like(like),
        InNode @in => this.In(@in),
        AnyNode any => this.Any(any),
        HasFlagNode hf => this.HasFlag(hf),
        BoolValueNode b => this.provider.BoolCondition(this.Value(b.Value)),
        SpatialPredicateNode sp => this.Spatial(sp),
        FullTextMatchNode ft => this.FullTextMatch(ft),
        SideMissingNode sm => $"({sm.Source}.Id IS {(sm.IsMissing ? "NULL" : "NOT NULL")})",
        _ => throw new NotSupportedException($"Predicate node '{node.GetType().Name}' is not supported.")
    };

    string FullTextMatch(FullTextMatchNode node)
    {
        this.RequireFullTextContext();
        FtCapabilityCheck.EnsureSupported(node.Query, this.provider.FullTextQueryCapabilities, ProviderName(this.provider), forScore: false);
        var sql = this.provider.BuildFullTextMatchSql(this.tableName!, this.fullTextTypeName!, this.fullTextMapping!, node.Query, this.AddParameter);
        return sql ?? throw new NotSupportedException(
            "DocumentFunctions.LuceneMatch in a LINQ Where is not supported on this provider — use store.FullTextSearch(...), " +
            "or map a full-text property (MapFullTextProperty) on a full-text-capable provider.");
    }

    void RequireFullTextContext()
    {
        if (this.tableName is null || this.fullTextTypeName is null || this.fullTextMapping is null)
            throw new NotSupportedException(
                "DocumentFunctions.LuceneMatch/LuceneScore require a full-text-mapped type queried via store.Query<T>() — " +
                "map the type with MapFullTextProperty first.");
    }

    string Spatial(SpatialPredicateNode node)
    {
        if (this.tableName is null)
            throw new NotSupportedException("Spatial predicates require a table-scoped query.");

        // Matches of a distance-band query can lie outside the raw envelope, so expand the bbox prefilter.
        var env = node.Meters is { } d
            ? global::Shiny.DocumentDb.Internal.GeoBoundingBoxExtensions.ExpandByMeters(node.Query.GetEnvelope(), d)
            : node.Query.GetEnvelope();
        var geo = this.AddParameter(global::Shiny.DocumentDb.Internal.Spatial.SpatialJson.ToGeoJson(node.Query));
        var wkt = this.AddParameter(global::Shiny.DocumentDb.Internal.Spatial.WktWriter.ToWkt(node.Query));
        var minLat = this.AddParameter(env.MinLatitude);
        var maxLat = this.AddParameter(env.MaxLatitude);
        var minLng = this.AddParameter(env.MinLongitude);
        var maxLng = this.AddParameter(env.MaxLongitude);
        var meters = node.Meters is { } m ? this.AddParameter(m) : null;

        var sql = this.provider.BuildSpatialFilterSql(this.tableName, node.JsonPath, node.Op.ToString(), geo, wkt, minLat, maxLat, minLng, maxLng, meters);
        return sql ?? throw new NotSupportedException(
            $"DocumentFunctions spatial predicates in a LINQ Where are not supported on this provider — use store.Geo{node.Op}(...), or enable native spatial.");
    }

    string Value(ValueNode node) => node switch
    {
        RootFieldNode f => this.provider.JsonExtractTyped(Column(f.Source), f.JsonPath, f.ClrType),
        GuardedFieldNode g => $"(CASE WHEN {this.provider.JsonKindCheck(Column(g.Field.Source), g.Field.JsonPath, g.Kind)} THEN {this.Value(g.Field)} END)",
        ComputedColumnNode c => c.Column,
        EnvelopeFieldNode e => e.Source is null ? e.Field.ToString() : $"{e.Source}.{e.Field}",
        IdColumnNode => "Id",
        ElementFieldNode f => this.provider.JsonExtractElementTyped(f.JsonPath, f.ClrType),
        ElementValueNode => this.provider.JsonEachPrimitiveValue,
        ConstantNode c => this.AddParameter(c.Value),
        ArrayLengthNode a => this.provider.JsonArrayLength(Column(a.Source), a.JsonPath),
        CountSubqueryNode cs => $"(SELECT COUNT(*) FROM {this.provider.JsonEachFrom(Column(cs.Source), cs.CollectionJsonPath)} WHERE {this.Predicate(cs.Predicate)})",
        ScalarFnNode { Args: [EnvelopeFieldNode envelope] } s when ScalarSqlDefaults.IsDatePart(s.Fn) => this.provider.TranslateTimestampPart(s.Fn, this.Value(envelope)),
        ScalarFnNode s => this.provider.TranslateScalar(s.Fn, [.. s.Args.Select(this.Value)], s.ResultType),
        BitAndNode b => this.provider.BitAnd(this.provider.CastInteger(this.Value(b.Left)), this.Value(b.Right)),
        ArithmeticNode a => $"({this.Value(a.Left)} {ArithOpSql(a.Op)} {this.Value(a.Right)})",
        CustomFnNode cf => $"{cf.SqlFunctionName}({string.Join(", ", cf.Args.Select(this.Value))})",
        SpatialDistanceNode sd => this.SpatialDistance(sd),
        FullTextScoreNode ft => this.FullTextScore(ft),
        _ => throw new NotSupportedException($"Value node '{node.GetType().Name}' is not supported.")
    };

    string FullTextScore(FullTextScoreNode node)
    {
        this.RequireFullTextContext();
        FtCapabilityCheck.EnsureSupported(node.Query, this.provider.FullTextQueryCapabilities, ProviderName(this.provider), forScore: true);
        var sql = this.provider.BuildFullTextScoreSql(this.tableName!, this.fullTextTypeName!, this.fullTextMapping!, node.Query, this.AddParameter);
        return sql ?? throw new NotSupportedException(
            "DocumentFunctions.LuceneScore is not supported on this provider — use store.FullTextSearch(...) for ranked results.");
    }

    static string ProviderName(IDatabaseProvider provider)
    {
        var name = provider.GetType().Name;
        return name.EndsWith("DatabaseProvider", StringComparison.Ordinal)
            ? name[..^"DatabaseProvider".Length]
            : name;
    }

    string SpatialDistance(SpatialDistanceNode node)
    {
        var geo = this.AddParameter(global::Shiny.DocumentDb.Internal.Spatial.SpatialJson.ToGeoJson(node.Query));
        var wkt = this.AddParameter(global::Shiny.DocumentDb.Internal.Spatial.WktWriter.ToWkt(node.Query));
        var sql = this.provider.BuildSpatialDistanceSql(this.tableName, node.JsonPath, geo, wkt);
        return sql ?? throw new NotSupportedException(
            "DocumentFunctions.Distance is not supported on this provider — enable native spatial, or use store.NearestNeighbors(...).");
    }

    string Like(LikeNode node)
    {
        // Escape LIKE metacharacters in the search literal so Contains("10%") matches literal "10%", not "10"
        // followed by any suffix — and so results match the in-memory providers' literal String.Contains.
        var arg = node.Argument switch
        {
            string s => this.provider.EscapeLikePattern(s),
            char ch => this.provider.EscapeLikePattern(ch.ToString()),
            var other => other
        };
        // Match the original visitor: allocate the argument parameter before emitting the target.
        var paramName = this.AddParameter(arg);
        var target = this.Value(node.Target);
        var esc = this.provider.LikeEscapeClause;
        var op = node.Kind switch
        {
            LikeKind.Contains => $" LIKE {this.provider.ConcatStrings("'%'", paramName, "'%'")}{esc}",
            LikeKind.StartsWith => $" LIKE {this.provider.ConcatStrings(paramName, "'%'")}{esc}",
            LikeKind.EndsWith => $" LIKE {this.provider.ConcatStrings("'%'", paramName)}{esc}",
            _ => throw new NotSupportedException($"LIKE kind '{node.Kind}' is not supported.")
        };
        return $"({target}{op})";
    }

    string In(InNode node)
    {
        // x IN () is invalid SQL; an empty set matches nothing.
        if (node.Values.Count == 0)
            return "(1 = 0)";

        var item = this.Value(node.Item);
        var values = node.Item is EnvelopeFieldNode
            ? string.Join(", ", node.Values.Select(v => this.AddEnvelopeParameter(v)))
            : string.Join(", ", node.Values.Select(this.AddParameter));
        return $"({item} IN ({values}))";
    }

    string Any(AnyNode node)
    {
        if (node.Predicate == null)
            return $"{this.provider.JsonArrayLength(Column(node.Source), node.CollectionJsonPath)} > 0";

        return $"(SELECT COUNT(*) FROM {this.provider.JsonEachFrom(Column(node.Source), node.CollectionJsonPath)} WHERE {this.Predicate(node.Predicate)}) > 0";
    }

    string HasFlag(HasFlagNode node)
    {
        // Allocate the mask once and reuse it on both sides: (BitAnd(field, mask) = mask).
        var mask = this.Value(node.Mask);
        var field = this.provider.CastInteger(this.Value(node.Field));
        return $"({this.provider.BitAnd(field, mask)} = {mask})";
    }

    // One side of a comparison. A constant compared against an envelope timestamp binds as a native UTC
    // DateTimeOffset — the column is a real timestamp (or, on SQLite, text written by the same driver binding),
    // not the ISO string a JSON body holds — so it gets the same binding the write used.
    string Operand(ValueNode node, ValueNode other)
        => other is EnvelopeFieldNode && node is ConstantNode c
            ? this.AddEnvelopeParameter(c.Value)
            : this.Value(node);

    string AddEnvelopeParameter(object? value)
    {
        var utc = value switch
        {
            DateTimeOffset dto => (object)dto.ToUniversalTime(),
            DateTime dt => new DateTimeOffset(dt.Kind == DateTimeKind.Unspecified ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : dt).ToUniversalTime(),
            null => null,
            _ => throw new NotSupportedException(
                $"DocumentMetadata timestamps compare against DateTimeOffset or DateTime values, not '{value.GetType().Name}'.")
        };

        if (this.inlineConstants)
            throw new NotSupportedException("DocumentMetadata timestamps cannot be referenced where parameters cannot be bound (an index or computed-column definition).");

        var name = $"{this.paramPrefix}{this.paramIndex++}";
        this.parameters[name] = utc;
        return name;
    }

    // The document body column — qualified with the side's table alias when the query joins two documents.
    static string Column(string? source) => source is null ? "Data" : $"{source}.Data";

    string AddParameter(object? value)
    {
        if (this.inlineConstants)
            return SqlLiteral(NormalizeValue(value));

        var name = $"{this.paramPrefix}{this.paramIndex++}";
        this.parameters[name] = this.provider.NormalizeParameterValue(NormalizeValue(value));
        return name;
    }

    static string SqlLiteral(object? value) => value switch
    {
        null => "NULL",
        string s => $"'{s.Replace("'", "''")}'",
        bool b => b ? "1" : "0",
        Guid g => $"'{g}'",
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => $"'{value.ToString()!.Replace("'", "''")}'"
    };

    static string ArithOpSql(ArithOp op) => op switch
    {
        ArithOp.Add => "+",
        ArithOp.Subtract => "-",
        ArithOp.Multiply => "*",
        ArithOp.Divide => "/",
        _ => throw new NotSupportedException($"Arithmetic operator '{op}' is not supported.")
    };

    string Compare(CompareNode node)
    {
        var emptyCheck = this.EmptyStringCheck(node);
        return emptyCheck != null
            ? $"({emptyCheck})"
            : $"({this.Operand(node.Left, node.Right)}{CompareOpSql(node.Op)}{this.Operand(node.Right, node.Left)})";
    }

    // field == "" / field != "" on a provider that needs an exact empty-string test (Oracle: '' is NULL).
    string? EmptyStringCheck(CompareNode node)
    {
        if (node.Op is not (CompareOp.Equal or CompareOp.NotEqual))
            return null;

        var (field, constant) = node switch
        {
            { Left: RootFieldNode f, Right: ConstantNode k } => (f, k),
            { Left: ConstantNode k, Right: RootFieldNode f } => (f, k),
            _ => ((RootFieldNode?)null, (ConstantNode?)null)
        };
        return field != null && constant?.Value is ""
            ? this.provider.JsonEmptyStringCheck(Column(field.Source), field.JsonPath, node.Op == CompareOp.Equal)
            : null;
    }

    static string CompareOpSql(CompareOp op) => op switch
    {
        CompareOp.Equal => " = ",
        CompareOp.NotEqual => " <> ",
        CompareOp.GreaterThan => " > ",
        CompareOp.GreaterThanOrEqual => " >= ",
        CompareOp.LessThan => " < ",
        CompareOp.LessThanOrEqual => " <= ",
        _ => throw new NotSupportedException($"Compare operator '{op}' is not supported.")
    };

    // ── Value normalization (moved from JsonExpressionVisitor) ──────────────

    internal static object? NormalizeValue(object? value) => value switch
    {
        DateTime dt => FormatDateTime(dt),
        DateTimeOffset dto => FormatDateTimeOffset(dto),
        // Box enums to their underlying numeric value so providers bind them the same way a
        // compiler-lifted `== EnumValue` constant does, matching the numeric JSON representation.
        Enum e => Convert.ChangeType(e, Enum.GetUnderlyingType(e.GetType()), CultureInfo.InvariantCulture),
        // Bind Guids as the string System.Text.Json wrote into the JSON blob (lowercase "D").
        Guid g => g.ToString(),
        _ => value
    };

    // Every literal separator is quoted and the invariant culture is used, so the bound string matches the
    // ISO-8601 text System.Text.Json wrote regardless of the current culture (th-TH would otherwise format a
    // Buddhist-calendar year; a culture with a non-':' time separator would change the "HH:mm" separators).
    const string IsoSeconds = "yyyy'-'MM'-'dd'T'HH':'mm':'ss";
    const string IsoFraction = "yyyy'-'MM'-'dd'T'HH':'mm':'ss'.'FFFFFFF";
    const string IsoOffset = "zzz";

    static string FormatDateTime(DateTime dt)
    {
        var fractional = dt.Ticks % TimeSpan.TicksPerSecond;
        var baseFmt = dt.ToString(fractional != 0 ? IsoFraction : IsoSeconds, CultureInfo.InvariantCulture);

        return dt.Kind switch
        {
            DateTimeKind.Utc => baseFmt + "Z",
            DateTimeKind.Local => baseFmt + dt.ToString(IsoOffset, CultureInfo.InvariantCulture),
            _ => baseFmt
        };
    }

    static string FormatDateTimeOffset(DateTimeOffset dto)
    {
        var fractional = dto.Ticks % TimeSpan.TicksPerSecond;
        var baseFmt = dto.ToString(fractional != 0 ? IsoFraction : IsoSeconds, CultureInfo.InvariantCulture);

        return baseFmt + dto.ToString(IsoOffset, CultureInfo.InvariantCulture);
    }
}
