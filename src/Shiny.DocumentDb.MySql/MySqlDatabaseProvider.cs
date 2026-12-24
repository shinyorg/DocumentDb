using System.Data.Common;
using MySqlConnector;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.FullText;

namespace Shiny.DocumentDb.MySql;

public class MySqlDatabaseProvider : IDatabaseProvider
{
    readonly string connectionString;

    public MySqlDatabaseProvider(string connectionString)
    {
        this.connectionString = connectionString;
    }

    public DbConnection CreateConnection() => new MySqlConnection(this.connectionString);

    public async Task InitializeConnectionAsync(DbConnection connection, CancellationToken ct)
    {
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = "SET SESSION sql_mode = REPLACE(@@sql_mode, 'ONLY_FULL_GROUP_BY', '');";
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    public string BuildCreateTableSql(string tableName) => $"""
        CREATE TABLE IF NOT EXISTS `{tableName}` (
            Id VARCHAR(255) NOT NULL,
            TypeName VARCHAR(255) NOT NULL,
            Data JSON NOT NULL,
            CreatedAt DATETIME(6) NOT NULL,
            UpdatedAt DATETIME(6) NOT NULL,
            PRIMARY KEY (Id, TypeName)
        );
        """;

    public string BuildCreateTypenameIndexSql(string tableName)
        => $"CREATE INDEX idx_{tableName}_typename ON `{tableName}` (TypeName);";

    // A VARCHAR so the column can be an index key (a TEXT key needs a prefix length).
    public string BuildAddTenantColumnSql(string tableName)
        => $"ALTER TABLE `{tableName}` ADD COLUMN TenantId VARCHAR(255) NULL;";

    // MySQL has no CREATE INDEX IF NOT EXISTS; a re-run fails on the duplicate name and the caller ignores that. The
    // MODIFY rides along in the same statement to repair a table whose TenantId an earlier version added as TEXT,
    // which can't be indexed — so the index is created exactly when it is missing, and the column fixed with it.
    public string BuildCreateTenantIndexSql(string tableName)
        => $"ALTER TABLE `{tableName}` MODIFY COLUMN TenantId VARCHAR(255) NULL, " +
           $"ADD INDEX {IDatabaseProvider.IndexName("IX_", tableName, "_TenantId")} (TenantId, TypeName);";

    // ── Spatial (generic envelope sidecar; bbox prune + C# refine, no ST_*) ──
    public bool SupportsSpatial => true;

    public string? BuildSpatialDistanceSql(string? tableName, string jsonPath, string geoJsonParam, string wktParam)
        => this.PortableSpatialMode ? null
            : $"ST_Distance(ST_GeomFromGeoJSON(JSON_EXTRACT(Data, '$.{jsonPath}'), 1, 4326), ST_GeomFromGeoJSON({geoJsonParam}, 1, 4326))";

    /// <summary>Forces the dependency-free envelope tier (dedicated Geo* methods only; no native ST_* pushdown
    /// for DocumentFunctions-in-Where). Default false → native ST_* over a SPATIAL-indexed column.</summary>
    public bool PortableSpatial { get; init; }

    /// <summary>
    /// The effective spatial tier consulted by every spatial builder. Defaults to <see cref="PortableSpatial"/>
    /// so the public opt-in flag still drives MySQL. Derived providers whose engine lacks MySQL's SRID-aware
    /// native spatial (e.g. MariaDB, whose <c>ST_Distance</c> is not metric for SRID 4326 and whose geometry
    /// column syntax differs) override this to force the portable envelope tier.
    /// </summary>
    protected virtual bool PortableSpatialMode => this.PortableSpatial;

    public bool RequiresSpatialGeoJson => !this.PortableSpatialMode;

    // Predicates run over the sidecar's SPATIAL-indexed geom column (SRID 4326), so MySQL uses the real 2-D
    // spatial index for ST_Intersects/Contains/Within.
    public string? BuildSpatialFilterSql(
        string tableName, string jsonPath, string predicate,
        string geoJsonParam, string wktParam, string minLatParam, string maxLatParam, string minLngParam, string maxLngParam,
        string? metersParam)
    {
        if (this.PortableSpatialMode)
            return null;

        var query = $"ST_GeomFromGeoJSON({geoJsonParam}, 1, 4326)";
        var pred = predicate switch
        {
            "Intersects" => $"ST_Intersects(geom, {query})",
            "Disjoint" => $"ST_Disjoint(geom, {query})",
            "Contains" => $"ST_Contains(geom, {query})",
            "Within" => $"ST_Within(geom, {query})",
            "Covers" => $"ST_Contains(geom, {query})",     // MySQL has no ST_Covers — boundary-inclusive approx
            "CoveredBy" => $"ST_Within(geom, {query})",
            "Touches" => $"ST_Touches(geom, {query})",
            "Crosses" => $"ST_Crosses(geom, {query})",
            "Overlaps" => $"ST_Overlaps(geom, {query})",
            "Equals" => $"ST_Equals(geom, {query})",
            "WithinDistance" => $"ST_Distance(geom, {query}) <= {metersParam}",  // 4326 → meters
            _ => null
        };
        if (pred == null)
            return null;

        return $"Id IN (SELECT docId FROM `{tableName}_spatial` WHERE typeName = @typeName AND {pred})";
    }

    // Index inlined into CREATE TABLE (MySQL has no CREATE INDEX IF NOT EXISTS). The SPATIAL index requires a
    // NOT NULL, SRID-restricted geometry column.
    public string? BuildCreateSpatialTablesSql(string tableName)
    {
        var geomCol = this.PortableSpatialMode ? "" : "geom GEOMETRY NOT NULL SRID 4326,\n            ";
        var spatialIdx = this.PortableSpatialMode ? "" : $",\n            SPATIAL INDEX sidx_{tableName}_spatial (geom)";
        return $"""
        CREATE TABLE IF NOT EXISTS `{tableName}_spatial` (
            docId VARCHAR(255) NOT NULL,
            typeName VARCHAR(255) NOT NULL,
            minLat DOUBLE NOT NULL, maxLat DOUBLE NOT NULL,
            minLng DOUBLE NOT NULL, maxLng DOUBLE NOT NULL,
            {geomCol}PRIMARY KEY (docId, typeName),
            INDEX idx_{tableName}_spatial (typeName, minLat, maxLat, minLng, maxLng){spatialIdx}
        );
        """;
    }

    public string? BuildSpatialUpsertSql(string tableName)
    {
        var geomIns = this.PortableSpatialMode ? "" : ", geom";
        var geomVal = this.PortableSpatialMode ? "" : ", ST_GeomFromGeoJSON(@spatialGeoJson, 1, 4326)";
        var geomUpd = this.PortableSpatialMode ? "" : ", geom = VALUES(geom)";
        return $"""
        INSERT INTO `{tableName}_spatial` (docId, typeName, minLat, maxLat, minLng, maxLng{geomIns})
        VALUES (@spatialDocId, @spatialTypeName, @spatialMinLat, @spatialMaxLat, @spatialMinLng, @spatialMaxLng{geomVal})
        ON DUPLICATE KEY UPDATE
            minLat = VALUES(minLat), maxLat = VALUES(maxLat), minLng = VALUES(minLng), maxLng = VALUES(maxLng){geomUpd};
        """;
    }

    public string? BuildSpatialDeleteSql(string tableName)
        => $"DELETE FROM `{tableName}_spatial` WHERE docId = @spatialDocId AND typeName = @spatialTypeName;";

    public string? BuildSpatialClearSql(string tableName)
        => $"DELETE FROM `{tableName}_spatial` WHERE typeName = @typeName;";

    public string? BuildSpatialBoundingBoxQuerySql(string tableName, string? additionalWhere) => $"""
        SELECT d.Data FROM `{tableName}` d
        INNER JOIN `{tableName}_spatial` r ON r.docId = d.Id AND r.typeName = d.TypeName
        WHERE d.TypeName = @typeName
          AND r.maxLat >= @minLat AND r.minLat <= @maxLat
          AND r.maxLng >= @minLng AND r.minLng <= @maxLng
          {(additionalWhere != null ? $"AND ({additionalWhere})" : "")}
        """;

    // ── Temporal (system-time history sidecar) ──────────────────────────
    // Portable DML defaults apply, except count-pruning: MySQL forbids referencing the delete
    // target inside a subquery, so the cutoff subquery is wrapped in a derived table.

    public bool SupportsTemporal => true;

    public string BuildCreateHistoryTableSql(string tableName) => $"""
        CREATE TABLE IF NOT EXISTS `{tableName}_history` (
            Id VARCHAR(255) NOT NULL,
            TypeName VARCHAR(255) NOT NULL,
            Version BIGINT NOT NULL,
            ValidFrom DATETIME(6) NOT NULL,
            ValidTo DATETIME(6) NULL,
            Operation VARCHAR(20) NOT NULL,
            Actor VARCHAR(255) NULL,
            Data JSON NULL,
            TenantId VARCHAR(255) NULL,
            PRIMARY KEY (Id, TypeName, Version)
        );
        """;

    public string BuildHistoryPruneByCountSql(string tableName)
        => $"DELETE FROM `{tableName}_history` WHERE Id = @id AND TypeName = @typeName AND Version <= " +
           $"(SELECT m - @keep FROM (SELECT MAX(Version) AS m FROM `{tableName}_history` WHERE Id = @id AND TypeName = @typeName) t)";

    public string BuildInsertSql(string tableName) => $"""
        INSERT INTO `{tableName}` (Id, TypeName, Data, CreatedAt, UpdatedAt)
        VALUES (@id, @typeName, @data, @now, @now);
        """;

    // Row-locking SELECT for the read-modify-write merge/replace fallback. MySQL pools connections (no
    // process-wide serialization), so without FOR UPDATE two concurrent Update(patch)/Upsert(patchIfUpdate:
    // false) calls on the same row would each read a stale snapshot and lose the other's write.
    public string BuildSelectDataForUpdateSql(string tableName)
        => $"SELECT Data FROM `{tableName}` WHERE Id = @id AND TypeName = @typeName FOR UPDATE";

    // FOR SHARE is MySQL 8.0 syntax; MariaDB overrides it with LOCK IN SHARE MODE.
    public virtual string BuildLockClause(LockMode mode) => mode switch
    {
        LockMode.Update => " FOR UPDATE",
        LockMode.Share => " FOR SHARE",
        _ => string.Empty
    };

    public string BuildUpdateSql(string tableName) => $"""
        UPDATE `{tableName}`
        SET Data = @data, UpdatedAt = @now
        WHERE Id = @id AND TypeName = @typeName;
        """;

    public string BuildUpsertMergeSql(string tableName) => $"""
        INSERT INTO `{tableName}` (Id, TypeName, Data, CreatedAt, UpdatedAt)
        VALUES (@id, @typeName, @data, @now, @now)
        ON DUPLICATE KEY UPDATE
            Data = JSON_MERGE_PATCH(Data, VALUES(Data)),
            UpdatedAt = VALUES(UpdatedAt);
        """;

    // ── Bulk import (IDocumentBackup) collision modes ──────────────────────
    // Insert mode reuses the default BuildBatchInsertSql (backticked, @data_i bound directly into the
    // JSON column). Replace / SkipExisting use MySQL's native upsert dialect instead of ANSI ON CONFLICT.

    public string BuildBatchReplaceSql(string tableName, int batchSize)
    {
        var sb = new System.Text.StringBuilder($"INSERT INTO `{tableName}` (Id, TypeName, Data, CreatedAt, UpdatedAt) VALUES ");
        for (var i = 0; i < batchSize; i++)
        {
            if (i > 0) sb.Append(", ");
            sb.Append($"(@id_{i}, @typeName, @data_{i}, @now, @now)");
        }
        sb.Append(" ON DUPLICATE KEY UPDATE Data = VALUES(Data), UpdatedAt = @now;");
        return sb.ToString();
    }

    public string BuildBatchSkipExistingSql(string tableName, int batchSize)
    {
        var sb = new System.Text.StringBuilder($"INSERT IGNORE INTO `{tableName}` (Id, TypeName, Data, CreatedAt, UpdatedAt) VALUES ");
        for (var i = 0; i < batchSize; i++)
        {
            if (i > 0) sb.Append(", ");
            sb.Append($"(@id_{i}, @typeName, @data_{i}, @now, @now)");
        }
        sb.Append(';');
        return sb.ToString();
    }

    // MySQL/MariaDB treat backslash as a string-literal escape, so `ESCAPE '\'` would be a malformed literal —
    // and LIKE already uses '\' as its default escape character, so no explicit ESCAPE clause is needed. The
    // inherited EscapeLikePattern (which backslash-escapes %/_/\) lines up with that default.
    public string LikeEscapeClause => "";

    // virtual: MariaDB rejects CAST(... AS JSON) and overrides these to use JSON_COMPACT instead.
    public virtual string BuildSetPropertySql(string tableName) => $"""
        UPDATE `{tableName}`
        SET Data = JSON_SET(Data, @path, CAST(@value AS JSON)), UpdatedAt = @now
        WHERE Id = @id AND TypeName = @typeName;
        """;

    public string BuildRemovePropertySql(string tableName) => $"""
        UPDATE `{tableName}`
        SET Data = JSON_REMOVE(Data, @path), UpdatedAt = @now
        WHERE Id = @id AND TypeName = @typeName;
        """;

    public string BuildMaxIdSql(string tableName)
        => $"SELECT MAX(CAST(Id AS SIGNED)) FROM `{tableName}` WHERE TypeName = @typeName;";

    public string BuildCreateJsonIndexSql(string indexName, string tableName, string jsonPath, string typeName)
        => $"CREATE INDEX {indexName} ON `{tableName}` ((CAST(JSON_EXTRACT(Data, '$.{jsonPath}') AS CHAR(255))));";

    public string BuildCreateJsonIndexSql(string indexName, string tableName, IReadOnlyList<string> jsonPaths, string typeName)
    {
        if (jsonPaths.Count == 1)
            return this.BuildCreateJsonIndexSql(indexName, tableName, jsonPaths[0], typeName);
        var exprs = string.Join(", ", jsonPaths.Select(p => $"(CAST(JSON_EXTRACT(Data, '$.{p}') AS CHAR(255)))"));
        return $"CREATE INDEX {indexName} ON `{tableName}` ({exprs});";
    }

    public string BuildDropIndexSql(string indexName, string tableName)
        => $"DROP INDEX {indexName} ON `{tableName}`;";

    public string BuildListJsonIndexesSql(string tableName, string prefix)
        => $"SELECT INDEX_NAME FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_NAME = '{tableName}' AND INDEX_NAME LIKE @prefix GROUP BY INDEX_NAME;";

    // COLUMN_NAME is null for a functional index, where EXPRESSION carries the definition instead — which
    // is precisely the shape every index this library creates takes, so the coalesce is the normal path
    // rather than the edge case. No per-index size or scan counters in information_schema.
    public virtual string BuildListAllIndexesSql(string tableName)
        => $"""
            SELECT INDEX_NAME,
                   GROUP_CONCAT(COALESCE(COLUMN_NAME, EXPRESSION) ORDER BY SEQ_IN_INDEX SEPARATOR ', '),
                   NULL,
                   NULL
            FROM INFORMATION_SCHEMA.STATISTICS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '{tableName}'
            GROUP BY INDEX_NAME
            ORDER BY INDEX_NAME;
            """;

    public virtual IReadOnlyList<string> BuildExplainSql(string sql) => ["EXPLAIN " + sql];

    public string BuildFullTextProbeSql(string tableName, string typeName)
        => $"SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE() " +
           $"AND TABLE_NAME = '{tableName}' AND COLUMN_NAME = '{FtsColumn(typeName)}';";

    // MySQL's information_schema.tables is server-wide — it lists every schema's tables (including
    // information_schema/performance_schema system tables). Scope to the current database so ClearAll
    // only wipes this store's tables, not unrelated/system tables (e.g. information_schema.processlist).
    public string BuildListTablesSql()
        => "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = DATABASE();";

    // JSON_TYPE names (MySQL and MariaDB): STRING, INTEGER, UNSIGNED INTEGER, DOUBLE, DECIMAL, BOOLEAN, OBJECT, ARRAY, NULL.
    public string JsonKindCheck(string column, string jsonPath, System.Text.Json.JsonValueKind kind)
        => $"JSON_TYPE(JSON_EXTRACT({column}, '$.{jsonPath}')) IN ({kind switch
        {
            System.Text.Json.JsonValueKind.String => "'STRING'",
            System.Text.Json.JsonValueKind.Number => "'INTEGER', 'UNSIGNED INTEGER', 'DOUBLE', 'DECIMAL'",
            System.Text.Json.JsonValueKind.True or System.Text.Json.JsonValueKind.False => "'BOOLEAN'",
            System.Text.Json.JsonValueKind.Object => "'OBJECT'",
            System.Text.Json.JsonValueKind.Array => "'ARRAY'",
            _ => throw new NotSupportedException($"JSON kind '{kind}' cannot be tested.")
        }})";

    // A JSON null reads as SQL NULL. It is told apart by its JSON type rather than by its text, which would also turn
    // a real string "null" into NULL. A missing member is SQL NULL already (JSON_TYPE(NULL) is NULL → the ELSE branch).
    public string JsonExtract(string column, string jsonPath)
        => UnquotedScalar($"JSON_EXTRACT({column}, '$.{jsonPath}')");

    public string JsonExtractElement(string jsonPath)
        => UnquotedScalar($"JSON_EXTRACT(value, '$.{jsonPath}')");

    static string UnquotedScalar(string extract)
        => $"(CASE WHEN JSON_TYPE({extract}) = 'NULL' THEN NULL ELSE JSON_UNQUOTE({extract}) END)";

    public string JsonExtractElementNumeric(string jsonPath)
        => $"({UnquotedScalar($"JSON_EXTRACT(value, '$.{jsonPath}')")} + 0)";
    public string CastIntegerAggregate(string expression)
        => $"CAST({expression} AS SIGNED)";
    public string JsonExtractNumeric(string column, string jsonPath)
        => $"({UnquotedScalar($"JSON_EXTRACT({column}, '$.{jsonPath}')")} + 0)";

    // Typed extraction so grouped SUM/AVG of a decimal keeps its scale and MIN/MAX of a date/string compares
    // by that type rather than a lossy numeric cast. Falls back to the plain (unquoted text) extract for
    // string/date/guid, which orders correctly (ISO-8601 dates sort lexically).
    public string JsonExtractTyped(string column, string jsonPath, Type clrType)
    {
        var t = Nullable.GetUnderlyingType(clrType) ?? clrType;
        if (t.IsEnum) t = Enum.GetUnderlyingType(t);
        // A JSON null must stay NULL here too: its text 'null' would otherwise cast to 0, and compare as false.
        var raw = UnquotedScalar($"JSON_EXTRACT({column}, '$.{jsonPath}')");
        if (t == typeof(int) || t == typeof(long) || t == typeof(short) || t == typeof(byte))
            return $"CAST({raw} AS SIGNED)";
        if (t == typeof(double) || t == typeof(float))
            return $"({raw} + 0)";
        if (t == typeof(decimal))
            return $"CAST({raw} AS DECIMAL(38,10))";
        // Without this a bool compares as the *text* 'true'/'false' against 1/0 — MySQL then raises
        // "Truncated incorrect DOUBLE value". Normalize to 1/0, which reads as a condition on its own too.
        if (t == typeof(bool))
            return $"({raw} = 'true')";
        return JsonExtract(column, jsonPath);
    }

    // JSON_LENGTH of a scalar is 1, so a null collection would count one element (and Any() be true); anything that is
    // not an array counts as empty.
    public string JsonArrayLength(string column, string jsonPath)
        => $"(CASE WHEN JSON_TYPE(JSON_EXTRACT({column}, '$.{jsonPath}')) = 'ARRAY' THEN JSON_LENGTH({column}, '$.{jsonPath}') ELSE 0 END)";

    // virtual: MariaDB has no JSON_TABLE and overrides this to fail loud (it can't unnest a correlated array).
    public virtual string JsonEachFrom(string column, string jsonPath)
        => $"JSON_TABLE({column}, '$.{jsonPath}[*]' COLUMNS(value JSON PATH '$')) AS jt";

    public string JsonObject(IEnumerable<string> keyValuePairs)
        => $"JSON_OBJECT({string.Join(", ", keyValuePairs)})";

    public virtual string JsonTrue() => "CAST('true' AS JSON)";

    public virtual string JsonFalse() => "CAST('false' AS JSON)";

    public string JsonNullCheck(string column, string jsonPath, bool isNull)
    {
        var raw = $"JSON_EXTRACT({column}, '$.{jsonPath}')";
        return isNull
            ? $"({raw} IS NULL OR JSON_TYPE({raw}) = 'NULL')"
            : $"({raw} IS NOT NULL AND JSON_TYPE({raw}) <> 'NULL')";
    }

    public string JsonEachPrimitiveValue => "JSON_UNQUOTE(value)";
    public string JsonEachPrimitiveNumericValue => "(JSON_UNQUOTE(value) + 0)";
    public string QuoteTable(string tableName) => $"`{tableName}`";

    public string ConcatStrings(params string[] parts) => $"CONCAT({string.Join(", ", parts)})";

    public bool SupportsSoundex => true;
    public string CastInteger(string expr) => $"CAST({expr} AS SIGNED)";

    public string TranslateScalar(ScalarFn fn, IReadOnlyList<string> args, Type resultType) => fn switch
    {
        ScalarFn.Length => $"CHAR_LENGTH({args[0]})",
        ScalarFn.IndexOf => $"(LOCATE({args[1]}, {args[0]}) - 1)",
        // MySQL DATETIME wants a space separator, not the stored ISO-8601 'T'.
        ScalarFn.Year => $"EXTRACT(YEAR FROM CAST(REPLACE({args[0]}, 'T', ' ') AS DATETIME))",
        ScalarFn.Month => $"EXTRACT(MONTH FROM CAST(REPLACE({args[0]}, 'T', ' ') AS DATETIME))",
        ScalarFn.Day => $"EXTRACT(DAY FROM CAST(REPLACE({args[0]}, 'T', ' ') AS DATETIME))",
        ScalarFn.Hour => $"EXTRACT(HOUR FROM CAST(REPLACE({args[0]}, 'T', ' ') AS DATETIME))",
        ScalarFn.Minute => $"EXTRACT(MINUTE FROM CAST(REPLACE({args[0]}, 'T', ' ') AS DATETIME))",
        ScalarFn.Second => $"EXTRACT(SECOND FROM CAST(REPLACE({args[0]}, 'T', ' ') AS DATETIME))",
        _ => Internal.Query.ScalarSqlDefaults.Translate(this, fn, args, resultType)
    };

    public virtual string BuildJsonSetExpression(string sourceExpression, string pathParameter, string valueParameter)
        => $"JSON_SET({sourceExpression}, {pathParameter}, CAST({valueParameter} AS JSON))";

    public object FormatPropertyValue(object? value) => DocumentStore.ToJsonLiteral(value);

    public string BuildPaginationClause(int offset, int take)
        => $"LIMIT {take} OFFSET {offset}";

    public bool IsDuplicateKeyException(Exception ex)
        => ex is MySqlException mysqlEx && mysqlEx.Number == 1062;

    // MySQL has no partial index, so each key part folds a row the index must not constrain — another type or a
    // filtered-out document — to NULL, which a unique index never compares equal (a missing or JSON-null part is NULL
    // already). The extracted JSON text is SHA-256 hashed so a long value can neither exceed the index-key limit nor be
    // truncated into a false collision. MariaDB has no functional key parts and overrides the DDL.
    public bool SupportsUniqueIndexes => true;

    public bool UpsertConflictsOnAnyUniqueKey => true;

    public virtual IReadOnlyList<string> BuildCreateUniqueIndexSql(string tableName, string typeName, UniqueIndexSql index)
        => [$"CREATE UNIQUE INDEX {index.Name} ON `{tableName}` ({string.Join(", ", UniqueIndexKeyParts(typeName, index).Select(p => $"({p})"))});"];

    public string? BuildIndexExistsSql(string tableName, string indexName)
        => $"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = '{tableName}' AND index_name = '{indexName}';";

    protected static IReadOnlyList<string> UniqueIndexKeyParts(string typeName, UniqueIndexSql index)
    {
        // The JSON text rather than the unquoted value, so a JSON null ('null') is told apart from the string "null".
        var included = $"TypeName = '{typeName.Replace("'", "''")}'" + (index.FilterSql == null ? "" : $" AND ({index.FilterSql})");
        var parts = index.JsonPaths
            .Select(p => $"CASE WHEN {included} THEN SHA2(NULLIF(CAST(JSON_EXTRACT(Data, '$.{p}') AS CHAR), 'null'), 256) END")
            .ToList();
        if (index.TenantScoped)
            parts.Insert(0, $"CASE WHEN {included} THEN SHA2(COALESCE(TenantId, ''), 256) END");
        return parts;
    }

    public bool SupportsComputedColumns => true;

    public IReadOnlyList<string> BuildCreateComputedColumnSql(string tableName, string typeName, ComputedMapping mapping, string expressionSql)
    {
        var col = mapping.ColumnName;
        var statements = new List<string>
        {
            // MySQL VIRTUAL generated columns are recomputed on read but are indexable; the type is declared. The
            // expression only runs for its own type: the table is shared, and another type with a same-named property
            // of a different kind would otherwise fail the typed cast (on every INSERT once the column is indexed).
            $"ALTER TABLE `{tableName}` ADD COLUMN {col} {MySqlComputedType(mapping.ResultType, mapping.Indexed)} " +
            $"AS (CASE WHEN TypeName = '{typeName.Replace("'", "''")}' THEN {expressionSql} END) VIRTUAL;"
        };
        if (mapping.Indexed)
            // MySQL has no partial (filtered) index; the column is NULL for other types' rows.
            statements.Add($"CREATE INDEX idx_{col} ON `{tableName}` ({col});");
        return statements;
    }

    // A string is VARCHAR(768) when indexed — the longest utf8mb4 key InnoDB accepts (3072 bytes) — and TEXT
    // otherwise. CHAR would pad the value and reject anything past its length.
    static string MySqlComputedType(Type clrType, bool indexed)
    {
        var t = Nullable.GetUnderlyingType(clrType) ?? clrType;
        if (t.IsEnum) t = Enum.GetUnderlyingType(t);
        if (t == typeof(int) || t == typeof(long) || t == typeof(short) || t == typeof(byte)) return "BIGINT";
        if (t == typeof(double) || t == typeof(float)) return "DOUBLE";
        if (t == typeof(decimal)) return "DECIMAL(38,10)";
        if (t == typeof(bool)) return "TINYINT(1)";
        return indexed ? "VARCHAR(768)" : "TEXT";
    }

    // ── Full-text search (generated STORED column + FULLTEXT index) ───────
    // MySQL cannot FULLTEXT-index a JSON column, so a stored generated column concatenates the mapped
    // paths and the FULLTEXT index covers that. Natural-language mode is inherently OR + relevance-ranked.

    public bool SupportsFullText => true;

    static string FtsColumn(string typeName) => "fts_" + IDatabaseProvider.SanitizeTypeSuffix(typeName);

    /// <summary>A collection's element field comes from a <c>[*]</c> wildcard path, which a generated column may use.</summary>
    public bool SupportsFullTextElementPaths => true;

    // The mapped text: a scalar property's value, or one field of each element of a collection as the JSON array the
    // wildcard path yields (its brackets and quotes are word separators to the FULLTEXT parser). CONCAT_WS skips NULLs.
    static string FtsTextExpression(FullTextMapping mapping)
    {
        var parts = mapping.JsonPaths.Select((path, i) => mapping.ElementJsonPaths?[i] is { } element
            ? $"JSON_EXTRACT(Data, '$.{path}[*].{element}')"
            : $"JSON_UNQUOTE(JSON_EXTRACT(Data, '$.{path}'))");
        return "CONCAT_WS(' ', " + string.Join(", ", parts) + ")";
    }

    public string? GetFullTextDefinition(string tableName, string typeName, FullTextMapping mapping)
        => IDatabaseProvider.FullTextDefinitionHash(FtsTextExpression(mapping));

    // recorded as the generated column's COMMENT
    public string? BuildReadFullTextDefinitionSql(string tableName, string typeName)
        => $"SELECT COLUMN_COMMENT FROM information_schema.COLUMNS " +
           $"WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '{tableName}' AND COLUMN_NAME = '{FtsColumn(typeName)}';";

    // Dropping the column drops the FULLTEXT index over it.
    public IReadOnlyList<string> BuildDropFullTextSql(string tableName, string typeName)
        => [$"ALTER TABLE `{tableName}` DROP COLUMN {FtsColumn(typeName)};"];

    public IReadOnlyList<string> BuildCreateFullTextSql(string tableName, string typeName, FullTextMapping mapping)
    {
        var col = FtsColumn(typeName);
        var idx = "ft_" + IDatabaseProvider.SanitizeTypeSuffix(typeName);
        var definition = this.GetFullTextDefinition(tableName, typeName, mapping);

        // ADD COLUMN / ADD FULLTEXT have no IF NOT EXISTS in MySQL — re-runs throw and the caller
        // swallows "already exists", so each statement stays idempotent in practice.
        return new[]
        {
            $"ALTER TABLE `{tableName}` ADD COLUMN {col} TEXT GENERATED ALWAYS AS ({FtsTextExpression(mapping)}) STORED COMMENT '{definition}';",
            $"ALTER TABLE `{tableName}` ADD FULLTEXT INDEX {idx} ({col});"
        };
    }

    public (string Sql, IReadOnlyDictionary<string, object> Parameters) BuildFullTextSearchSql(
        string tableName, string typeName, FullTextMapping mapping,
        string searchText, int maxResults, string? additionalWhere)
    {
        var col = FtsColumn(typeName);
        var match = $"MATCH(d.{col}) AGAINST(@ftsQuery IN NATURAL LANGUAGE MODE)";
        var sql = $"""
            SELECT d.Data, {match} AS score
            FROM `{tableName}` d
            WHERE d.TypeName = @typeName AND {match}
              {(additionalWhere != null ? $"AND ({additionalWhere})" : "")}
            ORDER BY score DESC
            LIMIT {maxResults};
            """;

        return (sql, new Dictionary<string, object> { ["@ftsQuery"] = searchText });
    }

    // ── Composable Lucene queries (DocumentFunctions.LuceneMatch / LuceneScore) ───────────────────────
    // MySQL full-text uses IN BOOLEAN MODE, whose +/- prefix syntax expresses required / optional /
    // excluded terms, phrases ("a b"), grouping, prefixes (foo*) and proximity ("a b"@N) — but not fuzzy,
    // per-term boost, or field scoping.

    public virtual FtCapabilities FullTextQueryCapabilities => FtCapabilities.Prefix | FtCapabilities.Proximity;

    public string? BuildFullTextMatchSql(string tableName, string typeName, FullTextMapping mapping, FtQuery query, Func<string, string> bindParam)
    {
        var col = FtsColumn(typeName);
        var p = bindParam(new MySqlBooleanTranslator().Write(query.Root));
        return $"(MATCH({col}) AGAINST({p} IN BOOLEAN MODE))";
    }

    public string? BuildFullTextScoreSql(string tableName, string typeName, FullTextMapping mapping, FtQuery query, Func<string, string> bindParam)
    {
        var col = FtsColumn(typeName);
        var p = bindParam(new MySqlBooleanTranslator().Write(query.Root));
        return $"MATCH({col}) AGAINST({p} IN BOOLEAN MODE)";
    }

    // Renders the AST to MySQL BOOLEAN MODE syntax. Boolean mode has no infix AND/OR; instead a leading
    // '+' makes a term required and '-' excludes it, so the Lucene Must/Should/MustNot occur maps directly.
    sealed class MySqlBooleanTranslator
    {
        public string Write(FtNode node) => this.Render(node);

        string Render(FtNode node) => node switch
        {
            FtBool b => this.RenderBool(b),
            FtBoost bo => this.Render(bo.Node),
            _ => this.Atom(node)
        };

        string RenderBool(FtBool node)
        {
            var parts = new List<string>(node.Clauses.Count);
            foreach (var clause in node.Clauses)
            {
                var inner = this.Render(clause.Node);
                // Parenthesize a nested multi-clause boolean group so a leading +/- (required/excluded) applies
                // to the whole group, not just its first term — otherwise `(a OR b) AND c` collapses to
                // `+"a" "b" +"c"`, silently demoting b to optional. A single term/phrase needs no grouping.
                if (NeedsGroup(clause.Node))
                    inner = "(" + inner + ")";
                parts.Add(clause.Occur switch
                {
                    FtOccur.Must => "+" + inner,
                    FtOccur.MustNot => "-" + inner,
                    _ => inner
                });
            }
            return string.Join(" ", parts);
        }

        // A nested boolean group with more than one clause must be parenthesized when placed under an occur;
        // an FtBoost is transparent to grouping so unwrap it first.
        static bool NeedsGroup(FtNode node) => node switch
        {
            FtBoost b => NeedsGroup(b.Node),
            FtBool { Clauses.Count: > 1 } => true,
            _ => false
        };

        string Atom(FtNode node) => node switch
        {
            FtTerm t => Quote(t.Text),
            FtPrefix p => Alnum(p.Text) + "*",
            FtPhrase ph => "\"" + string.Join(' ', ph.Terms) + "\"",
            FtProximity pr => "\"" + string.Join(' ', pr.Terms) + "\"@" + pr.Slop,
            _ => throw new NotSupportedException($"Full-text node '{node.GetType().Name}' cannot be translated for MySQL.")
        };

        static string Quote(string term) => "\"" + term.Replace("\"", " ") + "\"";
        static string Alnum(string term) => new string(term.Where(char.IsLetterOrDigit).ToArray());
    }

    // ── Blobs ──────────────────────────────────────────────────────────
    // MySQL/MariaDB have no ON CONFLICT — the upsert is ON DUPLICATE KEY UPDATE.

    /// <summary>LONGBLOB holds 4 GB, but a single packet is bounded by max_allowed_packet (1 GB max).</summary>
    public virtual long MaxBlobSize => 1024L * 1024 * 1024;

    public virtual string BuildCreateBlobTableSql(string tableName) => $"""
        CREATE TABLE IF NOT EXISTS `{tableName}_blobs` (
            Id VARCHAR(255) NOT NULL,
            TypeName VARCHAR(255) NOT NULL,
            BlobKey VARCHAR(255) NOT NULL,
            Data LONGBLOB NOT NULL,
            Length BIGINT NOT NULL,
            ContentType VARCHAR(255) NULL,
            FileName VARCHAR(1024) NULL,
            Hash VARCHAR(64) NULL,
            CreatedAt DATETIME(6) NOT NULL,
            UpdatedAt DATETIME(6) NOT NULL,
            PRIMARY KEY (Id, TypeName, BlobKey)
        );
        """;

    public virtual string BuildBlobUpsertSql(string tableName)
        => $"INSERT INTO `{tableName}_blobs` (Id, TypeName, BlobKey, Data, Length, ContentType, FileName, Hash, CreatedAt, UpdatedAt) " +
           "VALUES (@id, @typeName, @blobKey, @data, @length, @contentType, @fileName, @hash, @createdAt, @updatedAt) " +
           "ON DUPLICATE KEY UPDATE Data = VALUES(Data), Length = VALUES(Length), ContentType = VALUES(ContentType), " +
           "FileName = VALUES(FileName), Hash = VALUES(Hash), UpdatedAt = VALUES(UpdatedAt)";

}
