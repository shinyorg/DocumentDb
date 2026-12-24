using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;

namespace Shiny.DocumentDb.Internal;

internal sealed class ProjectedDocumentQuery<TSource, TResult> : IDocumentQuery<TResult>
    where TSource : class
    where TResult : class
{
    readonly IQueryExecutor executor;
    readonly JsonTypeInfo<TSource>? sourceTypeInfo;
    readonly List<Expression<Func<TSource, bool>>> wheres;
    readonly Func<(string Clause, Dictionary<string, object?>? Parameters)> buildOrderBy;
    readonly Expression<Func<TSource, TResult>> selector;
    readonly JsonTypeInfo<TResult>? resultTypeInfo;
    readonly int? paginateOffset;
    readonly int? paginateTake;
    bool ignoreAllFilters;
    HashSet<string>? ignoredFilterNames;

    internal ProjectedDocumentQuery(
        IQueryExecutor executor,
        JsonTypeInfo<TSource>? sourceTypeInfo,
        List<Expression<Func<TSource, bool>>> wheres,
        Func<(string Clause, Dictionary<string, object?>? Parameters)> buildOrderBy,
        Expression<Func<TSource, TResult>> selector,
        JsonTypeInfo<TResult>? resultTypeInfo,
        int? paginateOffset,
        int? paginateTake,
        bool ignoreAllFilters = false,
        HashSet<string>? ignoredFilterNames = null)
    {
        this.executor = executor;
        this.sourceTypeInfo = sourceTypeInfo;
        this.wheres = new List<Expression<Func<TSource, bool>>>(wheres);
        this.buildOrderBy = buildOrderBy;
        this.selector = selector;
        this.resultTypeInfo = resultTypeInfo;
        this.paginateOffset = paginateOffset;
        this.paginateTake = paginateTake;
        this.ignoreAllFilters = ignoreAllFilters;
        this.ignoredFilterNames = ignoredFilterNames is null ? null : new HashSet<string>(ignoredFilterNames, StringComparer.Ordinal);
    }

    public IDocumentQuery<TResult> Where(Expression<Func<TResult, bool>> predicate)
        => throw new NotSupportedException("Cannot modify query after Select.");

    public IDocumentQuery<TResult> IgnoreQueryFilters()
        => throw new NotSupportedException(
            "Cannot call IgnoreQueryFilters after Select. Call it on the source query before projecting.");

    public IDocumentQuery<TResult> IgnoreQueryFilters(params string[] filterNames)
        => throw new NotSupportedException(
            "Cannot call IgnoreQueryFilters after Select. Call it on the source query before projecting.");

    List<Expression<Func<TSource, bool>>> GetEffectivePredicates()
    {
        var effective = new List<Expression<Func<TSource, bool>>>();
        var applied = this.executor.Options.ResolveQueryFilters(typeof(TSource))
            .Where(f => !QueryFilter.IsLifted(f.Name, this.ignoreAllFilters, this.ignoredFilterNames));
        foreach (var f in applied)
            effective.Add((Expression<Func<TSource, bool>>)f.Predicate);
        effective.AddRange(this.wheres);
        return effective;
    }

    public IDocumentQuery<TResult> OrderBy(Expression<Func<TResult, object>> selector)
        => throw new NotSupportedException("Cannot modify query after Select.");

    public IDocumentQuery<TResult> OrderByDescending(Expression<Func<TResult, object>> selector)
        => throw new NotSupportedException("Cannot modify query after Select.");

    public IGroupedDocumentQuery<TResult, TKey> GroupBy<TKey>(Expression<Func<TResult, TKey>> keySelector)
        => throw new NotSupportedException("Cannot modify query after Select.");

    public IDocumentQuery<TResult> Paginate(int offset, int take)
        => throw new NotSupportedException("Cannot modify query after Select.");

    public IDocumentQuery<TNewResult> Select<TNewResult>(
        Expression<Func<TResult, TNewResult>> selector,
        JsonTypeInfo<TNewResult>? resultTypeInfo = null) where TNewResult : class
        => throw new NotSupportedException("Cannot apply Select twice.");

    public IDocumentQuery<JsonObject> Project(string fields, JsonTypeInfo<TResult>? jsonTypeInfo = null)
        => throw new NotSupportedException("Cannot project after Select.");

    public DocumentQueryString ToQueryString()
    {
        var srcTypeInfo = RequireSourceTypeInfo();
        var (whereClause, whereParams) = BuildWhereClause(srcTypeInfo);
        var paginationClause = BuildPaginationClause();
        var (orderByClause, orderByParams) = this.BuildOrderByClause(paginationClause);
        var typeName = this.executor.ResolveTypeName<TSource>();
        var tableName = this.executor.ResolveTableName<TSource>();
        var useAggregate = ContainsSqlAggregates(this.selector.Body);
        var provider = this.executor.Provider;
        var qt = provider.QuoteTable(tableName);

        string sql;
        Dictionary<string, object?> projParams;
        if (useAggregate)
        {
            var (selectClause, groupByClause, aggParams) = AggregateTranslator.Translate(this.selector, srcTypeInfo, RequireResultTypeInfo(), provider);
            projParams = aggParams;
            sql = $"SELECT {selectClause} FROM {qt} WHERE TypeName = @typeName";
            sql += this.executor.TenantFilter ?? "";
            if (whereClause != null)
                sql += $" AND ({whereClause})";
            if (groupByClause != null)
                sql += $" GROUP BY {groupByClause}";
        }
        else
        {
            var (projection, parms) = ProjectionTranslator.Translate(this.selector, srcTypeInfo, RequireResultTypeInfo(), provider);
            projParams = parms;
            sql = $"SELECT {projection} FROM {qt} WHERE TypeName = @typeName";
            sql += this.executor.TenantFilter ?? "";
            if (whereClause != null)
                sql += $" AND ({whereClause})";
        }
        sql += orderByClause + paginationClause + ";";

        var parameters = new Dictionary<string, object?>(StringComparer.Ordinal) { ["@typeName"] = typeName };
        this.executor.CollectTenantParameter(parameters);
        if (whereParams != null)
            foreach (var kv in whereParams)
                parameters[kv.Key] = kv.Value;
        foreach (var kv in projParams)
            parameters[kv.Key] = kv.Value;
        if (orderByParams != null)
            foreach (var kv in orderByParams)
                parameters[kv.Key] = kv.Value;

        return new DocumentQueryString(sql, parameters);
    }

    public Task<IReadOnlyList<TResult>> ToList(CancellationToken ct = default)
    {
        var srcTypeInfo = RequireSourceTypeInfo();
        var (whereClause, whereParams) = BuildWhereClause(srcTypeInfo);
        var paginationClause = BuildPaginationClause();
        var (orderByClause, orderByParams) = this.BuildOrderByClause(paginationClause);
        var typeName = this.executor.ResolveTypeName<TSource>();
        var tableName = this.executor.ResolveTableName<TSource>();
        var useAggregate = ContainsSqlAggregates(this.selector.Body);
        var provider = this.executor.Provider;
        var qt = provider.QuoteTable(tableName);

        return this.executor.ExecuteReadAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            string sql;
            Dictionary<string, object?> projParams;

            if (useAggregate)
            {
                var (selectClause, groupByClause, aggParams) = AggregateTranslator.Translate(this.selector, srcTypeInfo, RequireResultTypeInfo(), provider);
                projParams = aggParams;
                sql = $"SELECT {selectClause} FROM {qt} WHERE TypeName = @typeName";
                sql += this.executor.TenantFilter ?? "";
                if (whereClause != null)
                    sql += $" AND ({whereClause})";
                if (groupByClause != null)
                    sql += $" GROUP BY {groupByClause}";
            }
            else
            {
                var (projection, parms) = ProjectionTranslator.Translate(this.selector, srcTypeInfo, RequireResultTypeInfo(), provider);
                projParams = parms;
                sql = $"SELECT {projection} FROM {qt} WHERE TypeName = @typeName";
                sql += this.executor.TenantFilter ?? "";
                if (whereClause != null)
                    sql += $" AND ({whereClause})";
            }

            sql += orderByClause + paginationClause + ";";
            cmd.CommandText = sql;
            DocumentQuery<TSource>.AddParameter(cmd, "@typeName", typeName);
            this.executor.AddTenantParameter(cmd);
            if (whereParams != null)
                DocumentQuery<TSource>.BindDictionaryParameters(cmd, whereParams);
            DocumentQuery<TSource>.BindDictionaryParameters(cmd, projParams);
            if (orderByParams != null)
                DocumentQuery<TSource>.BindDictionaryParameters(cmd, orderByParams);

            this.executor.Logging?.Invoke(cmd.CommandText);
            return await DocumentQuery<TSource>.ReadListAsync(cmd, this.DeserializeResult, ct).ConfigureAwait(false);
        }, ct);
    }

    public IAsyncEnumerable<TResult> ToAsyncEnumerable(CancellationToken ct = default)
    {
        var srcTypeInfo = RequireSourceTypeInfo();
        var (whereClause, whereParams) = BuildWhereClause(srcTypeInfo);
        var paginationClause = BuildPaginationClause();
        var (orderByClause, orderByParams) = this.BuildOrderByClause(paginationClause);
        var typeName = this.executor.ResolveTypeName<TSource>();
        var tableName = this.executor.ResolveTableName<TSource>();
        var useAggregate = ContainsSqlAggregates(this.selector.Body);
        var provider = this.executor.Provider;
        var qt = provider.QuoteTable(tableName);

        string selectSql;
        Dictionary<string, object?> projParams;
        string? groupByStr = null;

        if (useAggregate)
        {
            var (selectClause, groupByClause, aggParams) = AggregateTranslator.Translate(this.selector, srcTypeInfo, RequireResultTypeInfo(), provider);
            selectSql = selectClause;
            projParams = aggParams;
            groupByStr = groupByClause;
        }
        else
        {
            var (projection, parms) = ProjectionTranslator.Translate(this.selector, srcTypeInfo, RequireResultTypeInfo(), provider);
            selectSql = projection;
            projParams = parms;
        }

        return this.executor.ReadStreamAsync<TResult>(
            tableName,
            cmd =>
            {
                var sql = $"SELECT {selectSql} FROM {qt} WHERE TypeName = @typeName";
                sql += this.executor.TenantFilter ?? "";
                if (whereClause != null)
                    sql += $" AND ({whereClause})";
                if (groupByStr != null)
                    sql += $" GROUP BY {groupByStr}";
                sql += orderByClause + paginationClause + ";";
                cmd.CommandText = sql;
                DocumentQuery<TSource>.AddParameter(cmd, "@typeName", typeName);
                this.executor.AddTenantParameter(cmd);
                if (whereParams != null)
                    DocumentQuery<TSource>.BindDictionaryParameters(cmd, whereParams);
                DocumentQuery<TSource>.BindDictionaryParameters(cmd, projParams);
                if (orderByParams != null)
                    DocumentQuery<TSource>.BindDictionaryParameters(cmd, orderByParams);
            },
            this.DeserializeResult,
            ct);
    }

    public Task<long> Count(CancellationToken ct = default)
    {
        var srcTypeInfo = RequireSourceTypeInfo();
        var (whereClause, whereParams) = BuildWhereClause(srcTypeInfo);
        var typeName = this.executor.ResolveTypeName<TSource>();
        var tableName = this.executor.ResolveTableName<TSource>();
        var qt = this.executor.Provider.QuoteTable(tableName);

        return this.executor.ExecuteReadAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            var sql = $"SELECT COUNT(*) FROM {qt} WHERE TypeName = @typeName";
            sql += this.executor.TenantFilter ?? "";
            if (whereClause != null)
                sql += $" AND ({whereClause})";
            cmd.CommandText = sql + ";";
            DocumentQuery<TSource>.AddParameter(cmd, "@typeName", typeName);
            this.executor.AddTenantParameter(cmd);
            if (whereParams != null)
                DocumentQuery<TSource>.BindDictionaryParameters(cmd, whereParams);

            this.executor.Logging?.Invoke(cmd.CommandText);
            var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return Convert.ToInt64(result);
        }, ct);
    }

    public Task<int> ExecuteDelete(CancellationToken ct = default)
        => throw new NotSupportedException("Cannot execute delete after Select.");

    public Task<int> ExecuteUpdate(Expression<Func<TResult, object>> property, object? value, CancellationToken ct = default)
        => throw new NotSupportedException("Cannot execute update after Select.");

    public Task<bool> Any(CancellationToken ct = default)
    {
        var srcTypeInfo = RequireSourceTypeInfo();
        var (whereClause, whereParams) = BuildWhereClause(srcTypeInfo);
        var typeName = this.executor.ResolveTypeName<TSource>();
        var tableName = this.executor.ResolveTableName<TSource>();
        var qt = this.executor.Provider.QuoteTable(tableName);

        return this.executor.ExecuteReadAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            var sql = $"SELECT CASE WHEN EXISTS(SELECT 1 FROM {qt} WHERE TypeName = @typeName";
            sql += this.executor.TenantFilter ?? "";
            if (whereClause != null)
                sql += $" AND ({whereClause})";
            cmd.CommandText = sql + ") THEN 1 ELSE 0 END;";
            DocumentQuery<TSource>.AddParameter(cmd, "@typeName", typeName);
            this.executor.AddTenantParameter(cmd);
            if (whereParams != null)
                DocumentQuery<TSource>.BindDictionaryParameters(cmd, whereParams);

            this.executor.Logging?.Invoke(cmd.CommandText);
            var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return Convert.ToInt64(result) == 1;
        }, ct);
    }

    public Task<TValue> Max<TValue>(Expression<Func<TResult, TValue>> selector, CancellationToken ct = default)
        => throw new NotSupportedException("Aggregate terminals are not supported after Select.");

    public Task<TValue> Min<TValue>(Expression<Func<TResult, TValue>> selector, CancellationToken ct = default)
        => throw new NotSupportedException("Aggregate terminals are not supported after Select.");

    public Task<TValue> Sum<TValue>(Expression<Func<TResult, TValue>> selector, CancellationToken ct = default)
        => throw new NotSupportedException("Aggregate terminals are not supported after Select.");

    public Task<double> Average(Expression<Func<TResult, object>> selector, CancellationToken ct = default)
        => throw new NotSupportedException("Aggregate terminals are not supported after Select.");

    public IAsyncEnumerable<DocumentChange<TResult>> NotifyOnChange(CancellationToken ct = default)
        => throw new NotSupportedException(
            "NotifyOnChange is not supported after Select. Subscribe before projecting, " +
            "or use IObservableDocumentStore.NotifyOnChange<T>() and project in the consumer.");

    public Task<IReadOnlyList<VectorResult<TResult>>> NearestVectors(ReadOnlyMemory<float> query, int k, CancellationToken ct = default)
        => throw new NotSupportedException(
            "NearestVectors is not supported after Select. Run the vector search first, then project the results in the consumer.");

    public Task<IReadOnlyList<FullTextResult<TResult>>> FullTextMatch(string searchText, int maxResults = 50, CancellationToken ct = default)
        => throw new NotSupportedException(
            "FullTextMatch is not supported after Select. Run the full-text search first, then project the results in the consumer.");

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when resultTypeInfo is null (reflection fallback).")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when resultTypeInfo is null (reflection fallback).")]
    TResult DeserializeResult(string json)
    {
        return this.resultTypeInfo != null
            ? JsonSerializer.Deserialize(json, this.resultTypeInfo)!
            : JsonSerializer.Deserialize<TResult>(json, this.executor.JsonOptions)!;
    }

    JsonTypeInfo<TSource> RequireSourceTypeInfo()
    {
        return this.sourceTypeInfo ?? throw new InvalidOperationException(
            $"This operation requires a JsonTypeInfo<{typeof(TSource).Name}>. Use the Query<T>(JsonTypeInfo<T>) overload.");
    }

    JsonTypeInfo<TResult> RequireResultTypeInfo()
    {
        return this.resultTypeInfo ?? throw new InvalidOperationException(
            $"This operation requires a JsonTypeInfo<{typeof(TResult).Name}>. Pass it to the Select() call.");
    }

    (string? WhereClause, Dictionary<string, object?>? Parameters) BuildWhereClause(JsonTypeInfo<TSource> typeInfo)
    {
        var effective = this.GetEffectivePredicates();
        if (effective.Count == 0)
            return (null, null);

        var combined = DocumentQuery<TSource>.CombinePredicates(effective);
        var (clause, parms) = JsonExpressionVisitor.Translate(combined, typeInfo, this.executor.Provider, spatialPaths: this.executor.Options.Mappings.SpatialJsonPathsFor(typeof(TSource)));
        return (clause, parms);
    }

    string BuildPaginationClause()
    {
        if (this.paginateTake == null)
            return "";

        return " " + this.executor.Provider.BuildPaginationClause(this.paginateOffset ?? 0, this.paginateTake.Value);
    }

    // The source query's ORDER BY (typed extraction, so numbers sort numerically on every provider; computed and
    // function keys included). Paging with no ordering still needs one — SQL Server rejects OFFSET/FETCH without
    // it — so it gets the same no-op order the source query uses (the Oracle dialect strips it).
    (string Clause, Dictionary<string, object?>? Parameters) BuildOrderByClause(string paginationClause)
    {
        var (clause, parameters) = this.buildOrderBy();
        if (clause == "" && paginationClause != "")
            clause = " ORDER BY (SELECT NULL)";
        return (clause, parameters);
    }

    static bool ContainsSqlAggregates(Expression body)
    {
        if (body is not MemberInitExpression memberInit)
            return false;

        foreach (var binding in memberInit.Bindings)
        {
            if (binding is MemberAssignment assignment && HasSqlMethodCall(assignment.Expression))
                return true;
        }
        return false;
    }

    static bool HasSqlMethodCall(Expression expr)
    {
        if (expr is MethodCallExpression mc && mc.Method.DeclaringType == typeof(Sql))
            return true;
        return false;
    }
}
