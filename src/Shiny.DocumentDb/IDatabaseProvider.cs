using System.Data.Common;
using System.Text;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.FullText;
using Shiny.DocumentDb.Internal.Query;

namespace Shiny.DocumentDb;

public interface IDatabaseProvider
{
    // Connection
    DbConnection CreateConnection();
    Task InitializeConnectionAsync(DbConnection connection, CancellationToken ct);

    /// <summary>
    /// When true, the document store keeps a single long-lived connection and serializes every
    /// operation through a semaphore. Use for engines that lock the entire database on writes or
    /// don't tolerate multiple concurrent connections (e.g. file-based SQLite). When false, the
    /// store opens a fresh connection per operation and relies on the ADO.NET driver's built-in
    /// connection pool to multiplex concurrent callers — the default for server SQL providers.
    /// </summary>
    bool RequiresSingleConnection => false;

    /// <summary>
    /// Asked once, right after a <see cref="RequiresSingleConnection"/> store has initialized its writer connection:
    /// may reads run on separate read-only connections (<see cref="CreateReadConnection"/>) beside it? SQLite says yes
    /// for a file database in WAL mode when the provider opts in, where readers neither block on nor block the writer.
    /// Defaults to no, which keeps every operation on the single connection.
    /// </summary>
    Task<bool> SupportsConcurrentReadsAsync(DbConnection writer, CancellationToken ct) => Task.FromResult(false);

    /// <summary>A new, unopened read-only connection for the concurrent read lane. Only called when <see cref="SupportsConcurrentReadsAsync"/> said yes.</summary>
    DbConnection CreateReadConnection() => throw new NotSupportedException("This provider has no concurrent read lane.");

    /// <summary>Prepares an opened read-lane connection (functions and settings, nothing that writes). Defaults to <see cref="InitializeConnectionAsync"/>.</summary>
    Task InitializeReadConnectionAsync(DbConnection connection, CancellationToken ct) => this.InitializeConnectionAsync(connection, ct);

    // Schema DDL
    string BuildCreateTableSql(string tableName);
    string BuildCreateTypenameIndexSql(string tableName);

    // Multi-tenancy DDL (idempotent — safe to call on existing tables)
    string BuildAddTenantColumnSql(string tableName)
        => $"ALTER TABLE {QuoteTable(tableName)} ADD COLUMN TenantId TEXT;";

    string BuildCreateTenantIndexSql(string tableName)
        => $"CREATE INDEX IF NOT EXISTS {IndexName("IX_", tableName, "_TenantId")} ON {QuoteTable(tableName)} (TenantId, TypeName);";

    /// <summary>
    /// Builds an index identifier from a table name that is valid unquoted on every engine: characters other than
    /// letters, digits and <c>_</c> become <c>_</c>, and a name longer than 63 characters (PostgreSQL's identifier
    /// limit, which silently truncates and so can make two long names collide) is cut short and suffixed with a hash
    /// of the full name, so distinct indexes keep distinct names.
    /// </summary>
    static string IndexName(string prefix, string tableName, string suffix)
    {
        const int maxLength = 63;
        var full = prefix + tableName + suffix;
        var sanitized = SanitizeTypeSuffix(full);
        if (sanitized.Length <= maxLength)
            return sanitized;

        var hash = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(full)), 0, 4).ToLowerInvariant();
        return sanitized[..(maxLength - hash.Length - 1)] + "_" + hash;
    }

    // CRUD SQL builders
    string BuildInsertSql(string tableName);

    // Batch insert – multi-row VALUES for single round-trip
    string BuildBatchInsertSql(string tableName, int batchSize)
    {
        var qt = QuoteTable(tableName);
        var sb = new StringBuilder();
        sb.Append($"INSERT INTO {qt} (Id, TypeName, Data, CreatedAt, UpdatedAt) VALUES ");
        for (var i = 0; i < batchSize; i++)
        {
            if (i > 0) sb.Append(", ");
            sb.Append($"(@id_{i}, @typeName, {JsonInsertValueExpr($"@data_{i}")}, @now, @now)");
        }
        sb.Append(';');
        return sb.ToString();
    }

    /// <summary>
    /// The per-row <c>Data</c> value expression for a multi-row INSERT — the point where a provider wraps the
    /// bound JSON parameter in its own cast (PostgreSQL <c>CAST(… AS JSONB)</c>, DuckDB <c>CAST(… AS JSON)</c>).
    /// The default binds the parameter directly (SQLite / SQL Server / MySQL / Oracle).
    /// </summary>
    string JsonInsertValueExpr(string dataParam) => dataParam;

    /// <summary>
    /// Multi-row INSERT for the backup <c>Insert</c> restore path — identical to
    /// <see cref="BuildBatchInsertSql"/> except <c>CreatedAt</c> / <c>UpdatedAt</c> are bound per row
    /// (<c>@ca_i</c> / <c>@ua_i</c>) so a v2 backup restore preserves the exported timestamps (a v1 row binds
    /// the current time as both). Shared parameter: <c>@typeName</c>; per-row: <c>@id_i</c>, <c>@data_i</c>,
    /// <c>@ca_i</c>, <c>@ua_i</c>. Providers whose statement dialect differs (Oracle omits the terminating
    /// <c>;</c>) override this.
    /// </summary>
    string BuildBackupInsertSql(string tableName, int batchSize)
    {
        var qt = QuoteTable(tableName);
        var sb = new StringBuilder();
        sb.Append($"INSERT INTO {qt} (Id, TypeName, Data, CreatedAt, UpdatedAt) VALUES ");
        for (var i = 0; i < batchSize; i++)
        {
            if (i > 0) sb.Append(", ");
            sb.Append($"(@id_{i}, @typeName, {JsonInsertValueExpr($"@data_{i}")}, @ca_{i}, @ua_{i})");
        }
        sb.Append(';');
        return sb.ToString();
    }

    /// <summary>
    /// True when the provider implements <see cref="BuildBatchUpsertSql"/> — a single multi-row
    /// INSERT … ON CONFLICT … DO UPDATE that deep-merges (RFC 7396) every row in one round-trip.
    /// Only SQLite and DuckDB qualify (native <c>json_patch</c> / <c>json_merge_patch</c> plus
    /// <c>excluded</c> reference support). Providers that return false take the per-document upsert
    /// loop inside one transaction instead.
    /// </summary>
    bool SupportsBatchUpsert => false;

    /// <summary>
    /// Multi-row upsert (deep merge) for a single round-trip — only consulted when
    /// <see cref="SupportsBatchUpsert"/> is true. Shared parameters: <c>@typeName</c>, <c>@now</c>;
    /// per-row: <c>@id_i</c>, <c>@data_i</c>. The ON CONFLICT update path must reference the conflicting
    /// row's payload (SQLite/DuckDB <c>excluded.Data</c>) so one clause serves every row.
    /// </summary>
    string BuildBatchUpsertSql(string tableName, int batchSize)
        => throw new NotSupportedException("This provider does not support batch upsert.");

    /// <summary>
    /// Delete-by-id-list for a single round-trip: <c>DELETE … WHERE TypeName=@typeName AND Id IN (…)</c>.
    /// Shared parameter: <c>@typeName</c>; per-row: <c>@id_i</c>. The default ANSI form is correct for
    /// every relational provider (the <c>@id_i</c> convention matches <see cref="BuildBatchInsertSql"/>).
    /// </summary>
    string BuildBatchDeleteByIdsSql(string tableName, int count)
    {
        var sb = new StringBuilder();
        sb.Append($"DELETE FROM {QuoteTable(tableName)} WHERE TypeName = @typeName AND Id IN (");
        for (var i = 0; i < count; i++)
        {
            if (i > 0) sb.Append(", ");
            sb.Append($"@id_{i}");
        }
        sb.Append(");");
        return sb.ToString();
    }

    /// <summary>
    /// Builds a single statement that deletes the rows matching <paramref name="predicate"/> and returns their
    /// <c>Id</c>s (<c>DELETE … RETURNING</c> / <c>OUTPUT DELETED</c>), so a scoped delete can purge exactly those
    /// documents' sidecar rows. Null when the database has no such form; the store then reads the ids first and
    /// deletes exactly those rows.
    /// </summary>
    /// <param name="tableName">The document table.</param>
    /// <param name="predicate">A parameterized predicate that already includes the type and tenant restrictions.</param>
    string? BuildDeleteReturningIdsSql(string tableName, string predicate) => null;

    // ── Bulk import (IDocumentBackup) collision modes ──────────────────────
    // Insert mode reuses BuildBatchInsertSql (universal). The two below back Replace / SkipExisting.
    // Merge mode reuses BuildBatchUpsertSql (gated by SupportsBatchUpsert). The default ANSI ON CONFLICT
    // form is correct for SQLite / PostgreSQL / DuckDB; MySQL (ON DUPLICATE KEY), SQL Server and Oracle
    // (MERGE) override these. Shared parameters: @typeName, @now; per-row: @id_i, @data_i — matching
    // BuildBatchInsertSql so a provider that casts @data_i there must cast here too.

    /// <summary>True when this provider implements <see cref="BuildBatchReplaceSql"/> and
    /// <see cref="BuildBatchSkipExistingSql"/> for a single multi-row round-trip. False routes those bulk
    /// modes through a per-row fallback inside one transaction.</summary>
    bool SupportsBulkReplace => true;

    /// <summary>Multi-row insert that overwrites the body wholesale on an Id+TypeName conflict.</summary>
    string BuildBatchReplaceSql(string tableName, int batchSize)
    {
        var qt = QuoteTable(tableName);
        var sb = new StringBuilder();
        sb.Append($"INSERT INTO {qt} (Id, TypeName, Data, CreatedAt, UpdatedAt) VALUES ");
        for (var i = 0; i < batchSize; i++)
        {
            if (i > 0) sb.Append(", ");
            sb.Append($"(@id_{i}, @typeName, @data_{i}, @now, @now)");
        }
        sb.Append(" ON CONFLICT(Id, TypeName) DO UPDATE SET Data = excluded.Data, UpdatedAt = @now;");
        return sb.ToString();
    }

    /// <summary>Multi-row insert that silently skips rows whose Id+TypeName already exists.</summary>
    string BuildBatchSkipExistingSql(string tableName, int batchSize)
    {
        var qt = QuoteTable(tableName);
        var sb = new StringBuilder();
        sb.Append($"INSERT INTO {qt} (Id, TypeName, Data, CreatedAt, UpdatedAt) VALUES ");
        for (var i = 0; i < batchSize; i++)
        {
            if (i > 0) sb.Append(", ");
            sb.Append($"(@id_{i}, @typeName, @data_{i}, @now, @now)");
        }
        sb.Append(" ON CONFLICT(Id, TypeName) DO NOTHING;");
        return sb.ToString();
    }

    /// <summary>
    /// True when the provider can stream an <see cref="BulkWriteMode.Insert"/> chunk via a native bulk-copy
    /// API (PostgreSQL binary <c>COPY</c>, <c>SqlBulkCopy</c>, the DuckDB appender) instead of a multi-row
    /// INSERT — the 10-100× path for mass inserts. Only consulted for Insert mode; Replace/Merge/SkipExisting
    /// continue to use the multi-row VALUES builders.
    /// </summary>
    bool SupportsBulkCopy => false;

    /// <summary>
    /// Whether <see cref="BulkCopyInsertAsync"/> tolerates a shared-table multi-tenancy <c>TenantId</c> column
    /// on the target table. The PostgreSQL (<c>COPY … (Id, TypeName, Data, CreatedAt, UpdatedAt)</c>) and SQL
    /// Server (named <c>ColumnMappings</c>) bulk paths name their columns, so an extra nullable <c>TenantId</c>
    /// is simply left NULL. DuckDB's appender is positional and requires a value for every column, so it returns
    /// false — the store then falls back to the multi-row INSERT (which also NULLs <c>TenantId</c>), matching the
    /// other providers instead of throwing. Only consulted when a <c>TenantIdAccessor</c> is configured.
    /// </summary>
    bool SupportsBulkCopyWithTenant => true;

    /// <summary>
    /// Streams an Insert chunk into <paramref name="tableName"/> using the provider's native bulk-copy API.
    /// Columns: <c>Id</c> = <see cref="RawBulkRow.Id"/>, <c>TypeName</c> = <paramref name="typeName"/>,
    /// <c>Data</c> = <see cref="RawBulkRow.Data"/> (raw JSON), <c>CreatedAt</c>/<c>UpdatedAt</c> =
    /// <paramref name="timestamp"/>. Runs within <paramref name="transaction"/> when supplied. Returns the
    /// number of rows written. Only called when <see cref="SupportsBulkCopy"/> is true.
    /// </summary>
    Task<long> BulkCopyInsertAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string tableName,
        string typeName,
        IReadOnlyList<RawBulkRow> rows,
        DateTimeOffset timestamp,
        CancellationToken cancellationToken)
        => throw new NotSupportedException("This provider does not support native bulk copy.");

    string BuildUpdateSql(string tableName);
    string BuildUpsertMergeSql(string tableName);
    string BuildSetPropertySql(string tableName);
    string BuildRemovePropertySql(string tableName);
    string BuildMaxIdSql(string tableName);

    // Index management
    string BuildCreateJsonIndexSql(string indexName, string tableName, string jsonPath, string typeName);

    /// <summary>
    /// Builds DDL for a composite (multi-column) JSON expression index over the given paths.
    /// Default implementation throws — providers that support composite indexes override this.
    /// Single-path callers continue to use <see cref="BuildCreateJsonIndexSql(string, string, string, string)"/>.
    /// </summary>
    string BuildCreateJsonIndexSql(string indexName, string tableName, IReadOnlyList<string> jsonPaths, string typeName)
        => jsonPaths.Count == 1
            ? BuildCreateJsonIndexSql(indexName, tableName, jsonPaths[0], typeName)
            : throw new NotSupportedException("This provider does not support composite (multi-column) JSON indexes.");

    string BuildDropIndexSql(string indexName, string tableName);
    string BuildListJsonIndexesSql(string tableName, string prefix);

    /// <summary>
    /// Lists <b>every</b> index on a table, not only the ones this library created, so a tool can
    /// explain why a query is fast rather than only showing what it has built itself. Must select four
    /// columns in order: <c>name</c>, <c>definition</c> (the DDL or column list, null when the catalog
    /// does not keep one), <c>sizeBytes</c> and <c>scans</c> (both null where the engine does not track
    /// them). Returns null when the provider has no catalog view for this.
    /// </summary>
    string? BuildListAllIndexesSql(string tableName) => null;

    /// <summary>
    /// Statements that produce a query plan for <paramref name="sql"/>, executed in order on one
    /// connection; the plan is the <b>last result set that returns rows</b>. A list rather than a single
    /// statement because two providers need more than one: Oracle populates a plan table and then
    /// selects from it, and SQL Server toggles a session setting around the statement. Empty when the
    /// provider has no supported form.
    /// </summary>
    /// <remarks>
    /// The statement is <b>not executed</b> — every form here either plans without running (SQLite,
    /// PostgreSQL, MySQL, DuckDB, SQL Server's <c>SHOWPLAN_TEXT</c>) or writes to a plan table (Oracle).
    /// That matters: an admin tool must be able to explain a query on a read-only connection.
    /// </remarks>
    IReadOnlyList<string> BuildExplainSql(string sql) => [];

    /// <summary>
    /// Lists the user tables in the current database as a single column of names — used by
    /// <see cref="IDocumentMaintenance.ClearAll"/> to wipe every document table and sidecar. The default
    /// queries the ANSI <c>information_schema.tables</c> and excludes the system schemas
    /// (<c>pg_catalog</c>, <c>information_schema</c>) — critical on PostgreSQL, where those are listed as
    /// <c>BASE TABLE</c> and <c>ClearAll</c> would otherwise issue <c>DELETE</c> against system catalogs
    /// (harmless on SQL Server / DuckDB, which don't surface those as base tables). SQLite and Oracle
    /// override with their catalog views; MySQL overrides to scope to the current database (its
    /// <c>information_schema</c> is server-wide).
    /// </summary>
    string BuildListTablesSql()
        => "SELECT table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE' " +
           "AND table_schema NOT IN ('pg_catalog', 'information_schema');";

    // RFC 7396 JSON Merge Patch support.
    // Providers that lack a native deep-merge function (PostgreSQL, SQL Server) return false;
    // DocumentStore then performs a read-merge-write fallback inside a row-locked transaction.
    bool SupportsJsonMergePatch => true;

    // Returns a row-locking SELECT for the fallback merge path. Only consulted when
    // SupportsJsonMergePatch is false.
    string BuildSelectDataForUpdateSql(string tableName)
        => $"SELECT Data FROM {QuoteTable(tableName)} WHERE Id = @id AND TypeName = @typeName";

    // ── Pessimistic locking (LockMode) ────────────────────────────────────
    // Two hooks because the engines disagree about where the lock goes: most append a clause after the
    // WHERE (FOR UPDATE / FOR SHARE), SQL Server splices a table hint after the table reference instead.
    // A provider implements whichever one it needs and leaves the other empty.

    /// <summary>
    /// Row-locking clause appended <b>after</b> the WHERE (and after any global query filters) for a read
    /// issued with a <see cref="LockMode"/> — PostgreSQL/MySQL/Oracle <c>FOR UPDATE</c>, MySQL
    /// <c>FOR SHARE</c>. Returning empty means the transaction boundary alone is the lock, which is correct
    /// for SQLite and DuckDB (an explicit write transaction already locks the whole database).
    /// </summary>
    /// <remarks>
    /// Throw <see cref="NotSupportedException"/> for a mode the engine cannot express rather than silently
    /// returning empty — a lock that quietly does nothing is the failure mode this hook exists to prevent.
    /// </remarks>
    string BuildLockClause(LockMode mode) => string.Empty;

    /// <summary>
    /// Locking table hint spliced immediately after the table reference — SQL Server
    /// <c>WITH (UPDLOCK, HOLDLOCK)</c>. Empty for every engine that expresses locking as a trailing clause
    /// (see <see cref="BuildLockClause"/>). Include the leading space when non-empty.
    /// </summary>
    string BuildLockTableHint(LockMode mode) => string.Empty;

    // Normalizes a CLR value just before it is bound as a query parameter, letting a provider adapt
    // values its ADO.NET driver would otherwise bind with the wrong storage type. Default is identity;
    // SQLite overrides it to bind decimals as REAL (Microsoft.Data.Sqlite binds decimal as TEXT, and
    // SQLite type affinity ranks TEXT above REAL, so numeric comparisons would never match).
    object? NormalizeParameterValue(object? value) => value;

    // Escapes LIKE metacharacters (the escape char, %, _) in a Contains/StartsWith/EndsWith search literal so
    // they match literally rather than as wildcards. Paired with LikeEscapeClause. SQL Server also treats
    // '[' as a metacharacter and overrides this.
    string EscapeLikePattern(string literal)
        => literal.Replace("\\", "\\\\").Replace("%", "\\%").Replace("_", "\\_");

    // ESCAPE clause appended to a generated LIKE so EscapeLikePattern's backslash escapes are honored.
    string LikeEscapeClause => " ESCAPE '\\'";

    // JSON SQL dialect fragments (used by expression visitors)
    string JsonExtract(string column, string jsonPath);
    string JsonExtractTyped(string column, string jsonPath, Type clrType) => JsonExtract(column, jsonPath);

    /// <summary>
    /// Wraps a boolean-valued expression so it can stand alone as a SQL condition (<c>WHERE x.IsDeleted</c>,
    /// <c>NOT (…)</c>). Most engines accept the value directly — SQLite/DuckDB treat 1/0 as truthy, PostgreSQL
    /// has a real BOOLEAN — but SQL Server has no boolean expression type, so it must compare to 1.
    /// </summary>
    string BoolCondition(string valueExpression) => valueExpression;
    string JsonExtractElement(string jsonPath);
    string JsonExtractElementTyped(string jsonPath, Type clrType) => JsonExtractElement(jsonPath);
    string JsonExtractElementNumeric(string jsonPath);
    string CastIntegerAggregate(string expression);
    string JsonExtractNumeric(string column, string jsonPath);
    string JsonArrayLength(string column, string jsonPath);
    string JsonEachFrom(string column, string jsonPath);
    string JsonObject(IEnumerable<string> keyValuePairs);
    string JsonTrue();
    string JsonFalse();
    string JsonNullCheck(string column, string jsonPath, bool isNull);

    /// <summary>
    /// An exact test that the string at <paramref name="jsonPath"/> is (or, with <paramref name="isEmpty"/> false, is
    /// not) the empty string, for engines where a plain comparison with <c>''</c> cannot work — Oracle binds and
    /// extracts <c>''</c> as NULL. Return null (the default) to emit the ordinary comparison.
    /// </summary>
    string? JsonEmptyStringCheck(string column, string jsonPath, bool isEmpty) => null;

    /// <summary>
    /// A predicate that is true when the JSON value at <paramref name="jsonPath"/> is of <paramref name="kind"/> —
    /// <see cref="System.Text.Json.JsonValueKind.String"/>, <c>Number</c>, <c>True</c> (meaning any boolean), <c>Object</c>
    /// or <c>Array</c>. Used to test which case a C# union holds (<c>x.Ref.Value is int</c>). The default throws, so a
    /// provider that cannot inspect JSON kinds reports it instead of returning wrong rows.
    /// </summary>
    string JsonKindCheck(string column, string jsonPath, System.Text.Json.JsonValueKind kind)
        => throw new NotSupportedException("Testing which case a union holds is not supported by this provider.");
    string JsonEachPrimitiveValue { get; }
    string JsonEachPrimitiveNumericValue { get; }

    // ── Scalar function dialect (used by SqlPredicateEmitter / Cosmos) ──
    // Default implementations are ANSI-portable (and correct for SQLite/DuckDB); providers override only
    // the entries whose spelling differs. Arguments arrive as already-emitted SQL fragments.

    /// <summary>Casts an expression to an integer type for bitwise operations.</summary>
    string CastInteger(string expr) => $"CAST({expr} AS INTEGER)";

    /// <summary>Bitwise AND — backs flag-enum tests. Oracle overrides to <c>BITAND</c> (no <c>&amp;</c> operator).</summary>
    string BitAnd(string left, string right) => $"({left} & {right})";

    /// <summary>True when a native/registered <c>soundex</c> function is callable on this provider.</summary>
    bool SupportsSoundex => false;

    /// <summary>True when the provider can register CLR user-defined functions per connection (SQLite, DuckDB).</summary>
    bool SupportsUserFunctions => false;

    string TranslateScalar(ScalarFn fn, IReadOnlyList<string> args, Type resultType)
        => ScalarSqlDefaults.Translate(this, fn, args, resultType);

    /// <summary>
    /// A date part (<see cref="ScalarFn.Year"/> … <see cref="ScalarFn.Second"/>) of an envelope timestamp column —
    /// <c>x.Metadata.CreatedAt.Year</c>. Unlike <see cref="TranslateScalar"/>'s date parts, which parse the ISO text a
    /// JSON body holds, <paramref name="column"/> is the provider's native timestamp column, and the part is taken in UTC.
    /// The default is ANSI <c>EXTRACT</c> (correct for MySQL <c>DATETIME</c> holding UTC and Oracle
    /// <c>TIMESTAMP WITH TIME ZONE</c>, whose <c>EXTRACT</c> reads UTC fields); floored so seconds compare as whole numbers.
    /// </summary>
    string TranslateTimestampPart(ScalarFn part, string column)
        => $"FLOOR(EXTRACT({ScalarSqlDefaults.DatePartName(part)} FROM {column}))";

    // SQL dialect helpers
    string QuoteTable(string tableName);
    string ConcatStrings(params string[] parts);
    /// <summary>
    /// A JSON document expression that is <paramref name="sourceExpression"/> with the path in
    /// <paramref name="pathParameter"/> set to the value in <paramref name="valueParameter"/>. Taking the source
    /// as an expression rather than assuming the <c>Data</c> column is what lets a multi-property
    /// <c>ExecuteUpdate</c> nest N of these into one statement, so the predicate runs once and the write is
    /// atomic on its own.
    /// </summary>
    /// <param name="sourceExpression">The document to set into — <c>"Data"</c>, or another call to this method.</param>
    /// <param name="pathParameter">Bound parameter holding the <c>$.path</c> to set.</param>
    /// <param name="valueParameter">Bound parameter holding the JSON literal to set it to.</param>
    string BuildJsonSetExpression(string sourceExpression, string pathParameter, string valueParameter);
    object FormatPropertyValue(object? value);

    // Pagination
    string BuildPaginationClause(int offset, int take);

    /// <summary>
    /// An offset-less row limit for cursor/keyset pagination — the seek predicate is carried in the WHERE
    /// clause, so no rows are skipped. The default ANSI-portable <c>LIMIT n</c> is correct for
    /// SQLite / PostgreSQL / MySQL / DuckDB; SQL Server and Oracle override with
    /// <c>OFFSET 0 ROWS FETCH NEXT n ROWS ONLY</c> (they have no bare <c>LIMIT</c>).
    /// </summary>
    string BuildLimitClause(int take) => $"LIMIT {take}";

    // Error classification
    bool IsDuplicateKeyException(Exception ex);

    // ---- Unique indexes ----------------------------------------------------------------------------
    // A MapUniqueIndex is enforced by a native unique index the store creates once at table init, so the engine
    // checks every write — including set-based ExecuteUpdate — atomically. The index must be scoped to its
    // document type (the table is shared), must not constrain a row whose key has a NULL part, and must not
    // constrain a row the filter rejects: a partial index where the engine has one, otherwise a key that folds
    // excluded rows to NULL. Engines with a short index-key limit hash the extracted text so long values
    // never falsely collide.

    /// <summary>True when the provider can create unique indexes over JSON values.</summary>
    bool SupportsUniqueIndexes => false;

    /// <summary>
    /// True when the provider's native upsert statements (<see cref="BuildUpsertMergeSql"/>, the batch replace and
    /// skip-existing SQL) treat a collision on ANY unique key as the upsert conflict — MySQL's
    /// <c>ON DUPLICATE KEY UPDATE</c> / <c>INSERT IGNORE</c> — rather than only (Id, TypeName). The store then routes
    /// types with unique indexes through read-modify-write, so a taken unique value raises instead of silently merging
    /// into the other document.
    /// </summary>
    bool UpsertConflictsOnAnyUniqueKey => false;

    /// <summary>
    /// The DDL statements (executed in order, once per table per process) that create the unique index described
    /// by <paramref name="index"/> on <paramref name="tableName"/>, scoped to <paramref name="typeName"/>. They must
    /// be idempotent — use <c>IF NOT EXISTS</c>, or pair them with <see cref="BuildIndexExistsSql"/>.
    /// </summary>
    IReadOnlyList<string> BuildCreateUniqueIndexSql(string tableName, string typeName, UniqueIndexSql index)
        => Array.Empty<string>();

    /// <summary>
    /// A scalar query returning a positive count when <paramref name="indexName"/> already exists on
    /// <paramref name="tableName"/> — for engines whose <c>CREATE INDEX</c> has no <c>IF NOT EXISTS</c>. Null (the
    /// default) when the create statements are idempotent on their own.
    /// </summary>
    string? BuildIndexExistsSql(string tableName, string indexName) => null;

    /// <summary>
    /// True when <paramref name="ex"/> is the engine rejecting a write because of the unique index named
    /// <paramref name="indexName"/>. The default recognizes a duplicate-key error whose message names the index,
    /// which is how every engine but DuckDB reports it.
    /// </summary>
    bool IsUniqueIndexViolation(Exception ex, string indexName)
        => this.IsDuplicateKeyException(ex) && MentionsIdentifier(ex.Message, indexName);

    /// <summary>
    /// True when <paramref name="message"/> contains <paramref name="identifier"/> as a whole identifier — not as the
    /// prefix of a longer one, so <c>uq_User_Email</c> does not match an error about <c>uq_User_Email__Region</c>.
    /// Case-insensitive, because some engines fold identifier case in their messages.
    /// </summary>
    static bool MentionsIdentifier(string message, string identifier)
    {
        static bool IsIdentifierChar(char c) => char.IsLetterOrDigit(c) || c == '_';

        var start = 0;
        while ((start = message.IndexOf(identifier, start, StringComparison.OrdinalIgnoreCase)) >= 0)
        {
            var end = start + identifier.Length;
            var boundedBefore = start == 0 || !IsIdentifierChar(message[start - 1]);
            var boundedAfter = end == message.Length || !IsIdentifierChar(message[end]);
            if (boundedBefore && boundedAfter)
                return true;
            start = end;
        }
        return false;
    }

    // Native change feed (optional — PostgreSQL and SQL Server implement these)
    bool SupportsChangeFeed => false;

    /// <summary>
    /// Begins a native change-feed subscription against <paramref name="tableName"/>, delivering
    /// changes for the given <paramref name="typeName"/>. The provider owns its own connection(s)
    /// and any required provisioning (triggers, change tracking). Returns a handle that stops the
    /// subscription when disposed.
    /// </summary>
    Task<IAsyncDisposable> SubscribeChangesAsync(
        string tableName,
        string typeName,
        Func<RawDocumentChange, CancellationToken, Task> onChange,
        CancellationToken cancellationToken)
        => throw new NotSupportedException("This provider does not support native change feeds.");

    // Temporal / system-versioned history (optional — relational providers implement these).
    // A sidecar "{tableName}_history" table records every version of a document. The DML below is
    // portable ANSI SQL with default implementations; a provider only needs to set
    // SupportsTemporal => true and override BuildCreateHistoryTableSql with its column types.
    // PostgreSQL/DuckDB additionally override BuildHistoryInsertSql to cast the JSON payload, and
    // MySQL overrides BuildHistoryPruneByCountSql (it forbids self-referencing DELETE subqueries).
    bool SupportsTemporal => false;

    /// <summary>The sidecar history table name for a given documents table.</summary>
    string HistoryTableName(string tableName) => tableName + "_history";

    /// <summary>DDL that creates the per-table history sidecar (idempotent). Returns null when unsupported.</summary>
    string? BuildCreateHistoryTableSql(string tableName) => null;

    /// <summary>
    /// Secondary indexes on the history sidecar that back the fleet-wide queries (AsOfAll /
    /// ChangesByActor / ChangesBetween). Each is executed as its own statement, idempotently — the
    /// caller swallows "already exists". The default builds a (TypeName, ValidFrom, ValidTo) index
    /// for time-range / point-in-time scans and a (TypeName, Actor) index for by-actor lookups.
    /// </summary>
    IReadOnlyList<string> BuildCreateHistoryIndexesSql(string tableName)
    {
        var h = QuoteTable(HistoryTableName(tableName));
        return new[]
        {
            $"CREATE INDEX {IndexName("idx_", tableName, "_history_time")} ON {h} (TypeName, ValidFrom, ValidTo)",
            $"CREATE INDEX {IndexName("idx_", tableName, "_history_actor")} ON {h} (TypeName, Actor)"
        };
    }

    /// <summary>
    /// Closes the currently-open version of a document by stamping its <c>ValidTo</c>.
    /// Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@validTo</c>.
    /// </summary>
    string BuildHistoryCloseSql(string tableName)
        => $"UPDATE {QuoteTable(HistoryTableName(tableName))} SET ValidTo = @validTo " +
           "WHERE Id = @id AND TypeName = @typeName AND ValidTo IS NULL";

    /// <summary>
    /// Appends a new open version, computing the next version number atomically.
    /// Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@validFrom</c>, <c>@operation</c>, <c>@actor</c>, <c>@data</c>.
    /// </summary>
    string BuildHistoryInsertSql(string tableName)
    {
        var h = QuoteTable(HistoryTableName(tableName));
        return $"INSERT INTO {h} (Id, TypeName, Version, ValidFrom, ValidTo, Operation, Actor, Data) " +
               "SELECT @id, @typeName, COALESCE(MAX(Version), 0) + 1, @validFrom, NULL, @operation, @actor, @data " +
               $"FROM {h} WHERE Id = @id AND TypeName = @typeName";
    }

    // All version-row reads yield the same 7 columns in this order:
    //   0 Id, 1 Version, 2 ValidFrom, 3 ValidTo, 4 Operation, 5 Actor, 6 Data
    const string HistoryVersionColumns = "Id, Version, ValidFrom, ValidTo, Operation, Actor, Data";

    /// <summary>
    /// Selects every version of one document ordered by version ascending.
    /// Yields the standard 7 version columns. Bound parameters: <c>@id</c>, <c>@typeName</c>.
    /// </summary>
    string BuildHistorySelectSql(string tableName)
        => $"SELECT {HistoryVersionColumns} FROM {QuoteTable(HistoryTableName(tableName))} " +
           "WHERE Id = @id AND TypeName = @typeName ORDER BY Version ASC";

    /// <summary>
    /// Selects the live (non-tombstone) Data of every document of the type as of <c>@asOf</c> — a
    /// fleet-wide point-in-time snapshot. Bound parameters: <c>@typeName</c>, <c>@asOf</c>.
    /// </summary>
    string BuildHistoryAsOfAllSql(string tableName)
        => $"SELECT Data FROM {QuoteTable(HistoryTableName(tableName))} " +
           "WHERE TypeName = @typeName AND ValidFrom <= @asOf AND (ValidTo IS NULL OR ValidTo > @asOf) AND Data IS NOT NULL";

    /// <summary>
    /// Selects every version authored by <c>@actor</c> across all documents of the type, oldest
    /// first. Yields the standard 7 version columns. Bound parameters: <c>@typeName</c>, <c>@actor</c>.
    /// </summary>
    string BuildHistoryByActorSql(string tableName)
        => $"SELECT {HistoryVersionColumns} FROM {QuoteTable(HistoryTableName(tableName))} " +
           "WHERE TypeName = @typeName AND Actor = @actor ORDER BY ValidFrom ASC, Id ASC, Version ASC";

    /// <summary>
    /// Selects every version whose <c>ValidFrom</c> falls in <c>[@from, @to)</c> across all documents
    /// of the type, oldest first — an audit log. Yields the standard 7 version columns.
    /// Bound parameters: <c>@typeName</c>, <c>@fromTs</c>, <c>@toTs</c> (named to avoid the Oracle reserved
    /// words <c>FROM</c>/<c>TO</c>, which are rejected as bind-variable names with ORA-01745).
    /// </summary>
    string BuildHistoryBetweenSql(string tableName)
        => $"SELECT {HistoryVersionColumns} FROM {QuoteTable(HistoryTableName(tableName))} " +
           "WHERE TypeName = @typeName AND ValidFrom >= @fromTs AND ValidFrom < @toTs ORDER BY ValidFrom ASC, Id ASC, Version ASC";

    /// <summary>
    /// Selects the version(s) current as of <c>@asOf</c> (Data, Operation), newest first — the caller
    /// reads only the first row. Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@asOf</c>.
    /// </summary>
    string BuildHistoryAsOfSql(string tableName)
        => $"SELECT Data, Operation FROM {QuoteTable(HistoryTableName(tableName))} " +
           "WHERE Id = @id AND TypeName = @typeName AND ValidFrom <= @asOf AND (ValidTo IS NULL OR ValidTo > @asOf) " +
           "ORDER BY Version DESC";

    /// <summary>Selects the Data of one specific version. Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@version</c>.</summary>
    string BuildHistoryVersionSql(string tableName)
        => $"SELECT Data FROM {QuoteTable(HistoryTableName(tableName))} " +
           "WHERE Id = @id AND TypeName = @typeName AND Version = @version";

    /// <summary>Prunes closed versions whose <c>ValidTo</c> precedes <c>@cutoff</c>. Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@cutoff</c>.</summary>
    string BuildHistoryPruneByAgeSql(string tableName)
        => $"DELETE FROM {QuoteTable(HistoryTableName(tableName))} " +
           "WHERE Id = @id AND TypeName = @typeName AND ValidTo IS NOT NULL AND ValidTo < @cutoff";

    /// <summary>
    /// Prunes all but the newest <c>@keep</c> versions. Versions are monotonic per document, so the
    /// cutoff is <c>MAX(Version) - @keep</c>. Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@keep</c>.
    /// </summary>
    string BuildHistoryPruneByCountSql(string tableName)
    {
        var h = QuoteTable(HistoryTableName(tableName));
        return $"DELETE FROM {h} WHERE Id = @id AND TypeName = @typeName AND Version <= " +
               $"(SELECT MAX(Version) FROM {h} WHERE Id = @id AND TypeName = @typeName) - @keep";
    }

    // Spatial (optional — only SQLite implements these)
    bool SupportsSpatial => false;
    string? BuildCreateSpatialTablesSql(string tableName) => null;

    /// <summary>
    /// Inspects a failure from <see cref="BuildCreateSpatialTablesSql"/> and returns the remedy when it is
    /// the provider's spatial extension that's missing or unprovisionable (PostGIS, DuckDB <c>spatial</c>)
    /// — turning a raw driver error ("extension postgis is not available") into something actionable.
    /// Returns null for anything else (connection drops, genuine DDL errors), which rethrows untouched.
    /// </summary>
    string? DescribeSpatialInitFailure(Exception exception) => null;
    string? BuildSpatialUpsertSql(string tableName) => null;
    string? BuildSpatialDeleteSql(string tableName) => null;
    string? BuildSpatialClearSql(string tableName) => null;
    string? BuildSpatialBoundingBoxQuerySql(string tableName, string? additionalWhere) => null;

    /// <summary>
    /// Renders a boolean SQL fragment for a <c>DocumentFunctions</c> spatial predicate used inside a
    /// <c>Where</c> — the stored geometry at <paramref name="jsonPath"/> vs a query geometry (bound as the
    /// supplied parameters). <paramref name="predicate"/> is the op name ("Intersects", "Contains", …,
    /// "WithinDistance"). Returns <c>null</c> when the provider can't translate spatial predicates (the
    /// query layer then throws a clear "use store.Geo*" message). SQLite emits an R*Tree-pruned UDF refine.
    /// </summary>
    string? BuildSpatialFilterSql(
        string tableName, string jsonPath, string predicate,
        string geoJsonParam, string wktParam, string minLatParam, string maxLatParam, string minLngParam, string maxLngParam,
        string? metersParam) => null;

    /// <summary>True when the provider stores geometry as a native column ingested from WKT (SQL Server) — the
    /// write path then binds <c>@spatialWkt</c> alongside the envelope.</summary>
    bool RequiresSpatialWkt => false;

    /// <summary>True when the provider stores geometry in a native spatial column ingested from GeoJSON
    /// (PostGIS/MySQL/DuckDB/Oracle native) — the write path binds <c>@spatialGeoJson</c> alongside the
    /// envelope so the sidecar's spatial-indexed geometry column can be populated.</summary>
    bool RequiresSpatialGeoJson => false;

    /// <summary>SQL for a scalar distance (meters or a monotonic proxy) from the stored geometry to the query
    /// geometry — backs <c>DocumentFunctions.Distance</c> in <c>OrderBy</c>. Most providers compute it on the
    /// fly from the JSON body at <paramref name="jsonPath"/>; providers with a native geometry column
    /// (SQL Server) use a correlated subquery to the sidecar keyed off <paramref name="tableName"/> with the
    /// query as WKT. Null when unsupported.</summary>
    string? BuildSpatialDistanceSql(string? tableName, string jsonPath, string geoJsonParam, string wktParam) => null;

    // Vector (optional)
    bool SupportsVector => false;

    /// <summary>
    /// The bare (unquoted) name of the per-type vector sidecar. Every provider follows the same
    /// <c>{table}_vec_{type}</c> convention and differs only in how it quotes the result, so the
    /// convention is defined once here — the counterpart to <see cref="HistoryTableName"/> and
    /// <see cref="BlobTableName"/>, and what lets a tool locate the sidecar without a mapping.
    /// </summary>
    string VectorTableName(string tableName, string typeName)
        => $"{tableName}_vec_{SanitizeTypeSuffix(typeName)}";

    /// <summary>
    /// Selects the document ids currently held in the vector sidecar, so a caller can reconcile it
    /// against the documents table. Null when unsupported. May bind <c>@vecTypeName</c>.
    /// </summary>
    /// <remarks>
    /// Separate from a plain <c>SELECT docId FROM {VectorTableName}</c> because not every backend keeps
    /// the ids there: sqlite-vec's <c>vec0</c> table is keyed by rowid and the document ids live in a
    /// companion map table, which is also the only half readable without the extension loaded.
    /// </remarks>
    string? BuildVectorDocIdsSql(string tableName, string typeName) => null;

    /// <summary>
    /// Folds a type name into an identifier-safe table suffix. Shared so every sidecar that is named
    /// after a type lands on the same spelling.
    /// </summary>
    static string SanitizeTypeSuffix(string typeName)
    {
        var sb = new StringBuilder(typeName.Length);
        foreach (var c in typeName)
            sb.Append(char.IsLetterOrDigit(c) || c == '_' ? c : '_');

        return sb.ToString();
    }

    /// <summary>
    /// Called on every freshly opened connection when at least one vector mapping is registered.
    /// Implementations may load extensions (SQLite vec0, DuckDB vss).
    /// </summary>
    Task LoadVectorExtensionAsync(DbConnection connection, CancellationToken ct) => Task.CompletedTask;

    /// <summary>Returns DDL that creates the per-type sidecar vector storage + index.</summary>
    string? BuildCreateVectorTablesSql(string tableName, string typeName, VectorMapping mapping) => null;

    /// <summary>Upsert SQL — bound parameters: <c>@vecDocId</c>, <c>@vecTypeName</c>, <c>@embedding</c>.</summary>
    string? BuildVectorUpsertSql(string tableName, string typeName, VectorMapping mapping) => null;

    /// <summary>Delete SQL — bound parameters: <c>@vecDocId</c>, <c>@vecTypeName</c>.</summary>
    string? BuildVectorDeleteSql(string tableName, string typeName) => null;

    /// <summary>Clear SQL — bound parameters: <c>@vecTypeName</c>.</summary>
    string? BuildVectorClearSql(string tableName, string typeName) => null;

    /// <summary>
    /// Converts the vector value into the form expected by this provider's parameter binder.
    /// Default returns the raw <c>float[]</c>; pgvector returns a string literal, vec0 packs
    /// to a byte[] of float32, etc.
    /// </summary>
    object FormatVectorParameter(ReadOnlyMemory<float> vector, VectorMapping mapping) => vector.ToArray();

    /// <summary>
    /// Builds the ANN search SQL. Returns the SQL plus the parameter dictionary used to
    /// bind the query vector — provider-specific because each backend's literal syntax differs.
    /// The returned SELECT must yield two columns: the document <c>Data</c> JSON, and the
    /// numeric score.
    /// </summary>
    (string Sql, IReadOnlyDictionary<string, object> Parameters) BuildVectorSearchSql(
        string tableName,
        string typeName,
        VectorMapping mapping,
        ReadOnlyMemory<float> query,
        int k,
        string? additionalWhere)
        => throw new NotSupportedException("Vector queries are not supported by this provider.");

    // Full-text search (optional). Unlike vectors, the per-provider full-text index is maintained by
    // the database engine itself — SQLite via triggers, PostgreSQL/MySQL/SQL Server via generated or
    // computed columns, Oracle via an on-commit CONTEXT index — so there are no write-path sync hooks.
    // Everything the engine needs is created once by BuildCreateFullTextSql at table init.
    bool SupportsFullText => false;

    /// <summary>
    /// Returns the DDL statements (executed individually, idempotently) that create the full-text index
    /// for one mapped type in <paramref name="tableName"/>: the FTS virtual table + triggers (SQLite),
    /// the generated/computed text column + index (PostgreSQL/MySQL/SQL Server), or the domain index
    /// (Oracle). Each statement is run on its own and "already exists" failures are swallowed by the
    /// caller. Returns an empty list when unsupported.
    /// </summary>
    IReadOnlyList<string> BuildCreateFullTextSql(string tableName, string typeName, FullTextMapping mapping)
        => Array.Empty<string>();

    /// <summary>
    /// A catalog query returning <b>at least one row</b> when the full-text index for one type exists and
    /// <b>no rows</b> when it does not — so a caller with no registered mapping can still find out
    /// whether a type is indexed. Null when unsupported.
    /// </summary>
    /// <remarks>
    /// Where the index lives differs per provider — an FTS5 trigger, a source table, or a generated
    /// column on the documents table — which is exactly why this is a probe rather than a name: the
    /// caller needs to know whether it is there, not what shape it takes. Deliberately a row count
    /// rather than a statement that throws, because a failed statement poisons an open transaction on
    /// PostgreSQL and a caller should not have to know that to ask a yes/no question.
    /// </remarks>
    string? BuildFullTextProbeSql(string tableName, string typeName) => null;

    /// <summary>
    /// True when <see cref="BuildCreateFullTextSql"/> must be re-run after writes because the index is a
    /// snapshot rather than incrementally maintained (DuckDB's <c>fts</c> extension). The store rebuilds
    /// the index immediately before each full-text query for these providers.
    /// </summary>
    bool FullTextIndexRequiresRebuild => false;

    /// <summary>True when <see cref="BuildCreateFullTextSql"/> honors <see cref="FullTextTokenizer.Trigram"/>.</summary>
    bool SupportsFullTextTrigram => false;

    /// <summary>
    /// True when <see cref="BuildCreateFullTextSql"/> indexes <see cref="FullTextMapping.ElementJsonPaths"/> (one field
    /// of each element of a collection) rather than the whole collection.
    /// </summary>
    bool SupportsFullTextElementPaths => false;

    /// <summary>
    /// The definition a full-text index records next to itself (see <see cref="FullTextDefinitionHash"/>), for a
    /// provider whose <see cref="BuildCreateFullTextSql"/> builds the index once and leaves existing objects alone
    /// on later runs. Null opts out: SQLite tracks its definition in its own DDL, and DuckDB rebuilds before every query.
    /// </summary>
    string? GetFullTextDefinition(string tableName, string typeName, FullTextMapping mapping) => null;

    /// <summary>
    /// SQL selecting the definition recorded for the type's full-text index: one scalar, with no row, NULL or an
    /// empty string meaning none was recorded (an index from an earlier version, or none at all). When it differs
    /// from <see cref="GetFullTextDefinition"/>, the store runs <see cref="BuildDropFullTextSql"/> before
    /// <see cref="BuildCreateFullTextSql"/>, so a changed mapping rebuilds the index instead of serving stale text.
    /// </summary>
    string? BuildReadFullTextDefinitionSql(string tableName, string typeName) => null;

    /// <summary>Removes the type's full-text index and its backing column so <see cref="BuildCreateFullTextSql"/> recreates them. Each statement may fail harmlessly when there is nothing to drop.</summary>
    IReadOnlyList<string> BuildDropFullTextSql(string tableName, string typeName) => [];

    /// <summary>
    /// A short, stable fingerprint of a full-text definition (the index expression, tokenizer and language) that
    /// fits in a column comment or extended property on every engine.
    /// </summary>
    static string FullTextDefinitionHash(string definition)
        => "shiny-fts1:" + Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(definition)), 0, 16).ToLowerInvariant();

    /// <summary>
    /// Builds the ranked full-text query. Returns the SQL plus the parameter dictionary binding the
    /// search terms. The SELECT must yield two columns: the document <c>Data</c> JSON and a numeric
    /// relevance score where <b>higher is more relevant</b> (negate BM25, etc.), ordered by score
    /// descending. <c>@typeName</c> is bound by the caller; <paramref name="additionalWhere"/> is an
    /// already-emitted predicate over the document alias to AND in as a pre-filter (may be null).
    /// </summary>
    (string Sql, IReadOnlyDictionary<string, object> Parameters) BuildFullTextSearchSql(
        string tableName,
        string typeName,
        FullTextMapping mapping,
        string searchText,
        int maxResults,
        string? additionalWhere)
        => throw new NotSupportedException("Full-text queries are not supported by this provider.");

    /// <summary>
    /// The advanced Lucene operators this provider's full-text engine can express beyond the
    /// term/phrase/AND-OR-NOT/grouping baseline. The query layer validates a parsed query against this set
    /// and throws a clear <see cref="NotSupportedException"/> before emitting for any operator not present.
    /// </summary>
    FtCapabilities FullTextQueryCapabilities => FtCapabilities.None;

    /// <summary>
    /// Renders a boolean SQL fragment for <c>DocumentFunctions.LuceneMatch</c> inside a <c>Where</c> — a
    /// native full-text predicate over the mapped index for <paramref name="typeName"/> (a
    /// <c>col @@ to_tsquery(…)</c>, <c>CONTAINS(col, …)</c>, or <c>Id IN (SELECT … MATCH …)</c> subquery)
    /// built by translating <paramref name="query"/> to the engine's dialect. Columns must be referenced
    /// unqualified (the outer query has no table alias). <paramref name="bindParam"/> binds a value and
    /// returns its parameter placeholder. Returns <c>null</c> when the provider can't translate full-text
    /// predicates (the query layer then throws "use store.FullTextSearch"). <c>@typeName</c> is already
    /// bound by the caller.
    /// </summary>
    string? BuildFullTextMatchSql(string tableName, string typeName, FullTextMapping mapping, FtQuery query, Func<string, string> bindParam) => null;

    /// <summary>
    /// Renders a scalar relevance expression for <c>DocumentFunctions.LuceneScore</c> (higher = more
    /// relevant) — <c>ts_rank(col, …)</c>, a correlated <c>CONTAINSTABLE</c>/BM25 subquery, etc. Returns
    /// <c>null</c> when the provider can't produce a standalone score (the query layer then throws
    /// "use store.FullTextSearch for ranking").
    /// </summary>
    string? BuildFullTextScoreSql(string tableName, string typeName, FullTextMapping mapping, FtQuery query, Func<string, string> bindParam) => null;

    // Computed columns (optional). When the provider can materialize a derived value as a native
    // generated/computed column, the store creates it once at table init and the query layer references
    // the column directly (instead of inlining the definition expression). Providers that report false
    // fall back to the always-available alias mode, where the definition is inlined into each query.
    bool SupportsComputedColumns => false;

    /// <summary>
    /// Returns the DDL statements (executed individually, idempotently) that materialize a computed
    /// property as a native generated/computed column on <paramref name="tableName"/>, plus its index when
    /// <see cref="ComputedMapping.Indexed"/> is set. <paramref name="expressionSql"/> is the definition
    /// already lowered to this provider's JSON dialect with literals inlined (a generated-column definition
    /// cannot bind parameters). The index, where created, is scoped to <paramref name="typeName"/> because
    /// the document table is shared across types. Returns an empty list when unsupported.
    /// </summary>
    IReadOnlyList<string> BuildCreateComputedColumnSql(string tableName, string typeName, ComputedMapping mapping, string expressionSql)
        => Array.Empty<string>();

    // ---- Blobs -------------------------------------------------------------------------------------
    // Binary payloads attached to a document, held in a per-table sidecar so document reads never
    // materialize them. As with temporal, the portable ANSI SQL lives here and a provider only needs to
    // report a non-zero MaxBlobSize and override BuildCreateBlobTableSql with its binary column type.

    /// <summary>
    /// Largest single blob payload this provider accepts, in bytes. <c>0</c> — the default — means blobs are
    /// not supported at all and any mapped blob write throws.
    /// </summary>
    /// <remarks>
    /// Every provider reports a real ceiling (SQLite 1 GB, SQL Server 2 GB, Mongo 16 MB, Cosmos 2 MB,
    /// DynamoDB 390 KB, …) so callers can pre-flight a payload instead of discovering the limit as an opaque
    /// provider error.
    /// </remarks>
    long MaxBlobSize => 0;

    /// <summary>The sidecar blob table name for a given documents table.</summary>
    string BlobTableName(string tableName) => tableName + "_blobs";

    /// <summary>DDL that creates the per-table blob sidecar (idempotent). Returns null when unsupported.</summary>
    string? BuildCreateBlobTableSql(string tableName) => null;

    /// <summary>
    /// Inserts or replaces one payload.
    /// Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@blobKey</c>, <c>@data</c>, <c>@length</c>,
    /// <c>@contentType</c>, <c>@fileName</c>, <c>@hash</c>, <c>@createdAt</c>, <c>@updatedAt</c>.
    /// </summary>
    string BuildBlobUpsertSql(string tableName)
    {
        var b = QuoteTable(BlobTableName(tableName));
        return $"INSERT INTO {b} (Id, TypeName, BlobKey, Data, Length, ContentType, FileName, Hash, CreatedAt, UpdatedAt) " +
               "VALUES (@id, @typeName, @blobKey, @data, @length, @contentType, @fileName, @hash, @createdAt, @updatedAt) " +
               "ON CONFLICT (Id, TypeName, BlobKey) DO UPDATE SET " +
               "Data = EXCLUDED.Data, Length = EXCLUDED.Length, ContentType = EXCLUDED.ContentType, " +
               "FileName = EXCLUDED.FileName, Hash = EXCLUDED.Hash, UpdatedAt = EXCLUDED.UpdatedAt";
    }

    /// <summary>
    /// Reads one payload. Yields a single <c>Data</c> column.
    /// Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@blobKey</c>.
    /// </summary>
    string BuildBlobReadSql(string tableName)
        => $"SELECT Data FROM {QuoteTable(BlobTableName(tableName))} " +
           "WHERE Id = @id AND TypeName = @typeName AND BlobKey = @blobKey";

    /// <summary>
    /// Reads every payload belonging to one document, so a whole document's blobs load in one round trip.
    /// Yields <c>BlobKey, Data</c>. Bound parameters: <c>@id</c>, <c>@typeName</c>.
    /// </summary>
    string BuildBlobReadAllSql(string tableName)
        => $"SELECT BlobKey, Data FROM {QuoteTable(BlobTableName(tableName))} " +
           "WHERE Id = @id AND TypeName = @typeName";

    /// <summary>
    /// Reads payloads for a batch of documents in one round trip — the N+1 guard when loading blobs across a
    /// page of query results. <paramref name="idParameterNames"/> are the bound <c>@id0…@idN</c> placeholders.
    /// Yields <c>Id, BlobKey, Data</c>. Bound parameters: <c>@typeName</c> plus the supplied id parameters.
    /// </summary>
    string BuildBlobReadBatchSql(string tableName, IReadOnlyList<string> idParameterNames)
        => $"SELECT Id, BlobKey, Data FROM {QuoteTable(BlobTableName(tableName))} " +
           $"WHERE TypeName = @typeName AND Id IN ({string.Join(", ", idParameterNames)})";

    /// <summary>
    /// Reads a specific set of payloads for one document in one round trip — backs
    /// <c>DocumentBlobCollection.LoadAllAsync</c>, so a collection load does not over-fetch a sibling single
    /// blob. Yields <c>BlobKey, Data</c>. Bound parameters: <c>@id</c>, <c>@typeName</c> plus the supplied keys.
    /// </summary>
    string BuildBlobReadForKeysSql(string tableName, IReadOnlyList<string> keyParameterNames)
        => $"SELECT BlobKey, Data FROM {QuoteTable(BlobTableName(tableName))} " +
           $"WHERE Id = @id AND TypeName = @typeName AND BlobKey IN ({string.Join(", ", keyParameterNames)})";

    /// <summary>
    /// Deletes one payload. Bound parameters: <c>@id</c>, <c>@typeName</c>, <c>@blobKey</c>.
    /// </summary>
    string BuildBlobDeleteSql(string tableName)
        => $"DELETE FROM {QuoteTable(BlobTableName(tableName))} " +
           "WHERE Id = @id AND TypeName = @typeName AND BlobKey = @blobKey";

    /// <summary>
    /// Deletes every payload for a document — the cascade behind a document delete.
    /// Bound parameters: <c>@id</c>, <c>@typeName</c>.
    /// </summary>
    string BuildBlobDeleteAllSql(string tableName)
        => $"DELETE FROM {QuoteTable(BlobTableName(tableName))} WHERE Id = @id AND TypeName = @typeName";

    /// <summary>
    /// Deletes payloads for a document whose keys are <b>not</b> in the supplied set — reconciles a blob
    /// collection after items were removed from it. An empty <paramref name="keptKeyParameterNames"/> means
    /// every row for the document goes. Bound parameters: <c>@id</c>, <c>@typeName</c> plus the supplied keys.
    /// </summary>
    string BuildBlobDeleteMissingSql(string tableName, IReadOnlyList<string> keptKeyParameterNames)
    {
        var sql = $"DELETE FROM {QuoteTable(BlobTableName(tableName))} WHERE Id = @id AND TypeName = @typeName";
        return keptKeyParameterNames.Count == 0
            ? sql
            : sql + $" AND BlobKey NOT IN ({string.Join(", ", keptKeyParameterNames)})";
    }

    /// <summary>
    /// Deletes blob rows whose parent document no longer exists. Only reachable on providers that cannot write
    /// the document and its payloads atomically, plus those with provider-level TTL expiry.
    /// Bound parameter: <c>@typeName</c>.
    /// </summary>
    string BuildBlobSweepOrphansSql(string tableName)
    {
        var b = QuoteTable(BlobTableName(tableName));
        var d = QuoteTable(tableName);
        return $"DELETE FROM {b} WHERE TypeName = @typeName AND NOT EXISTS (" +
               $"SELECT 1 FROM {d} WHERE {d}.Id = {b}.Id AND {d}.TypeName = {b}.TypeName)";
    }
}
