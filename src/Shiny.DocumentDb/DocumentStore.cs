using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Shiny.DocumentDb.Internal;

namespace Shiny.DocumentDb;

public partial class DocumentStore : IDocumentStore, ITemporalDocumentStore, IObservableDocumentStore, IChangeFeedDocumentStore, IDocumentMaintenance, IQueryExecutor, IUnitOfWorkEngine, IDisposable
{
    /// <inheritdoc />
    public JsonSerializerOptions JsonSerializerOptions => this.jsonOptions;

    // Shared-connection mode (SQLite-style): one long-lived connection serialized by the semaphore.
    // Pooled mode (server SQL / DuckDB): per-op connections, no semaphore.
    readonly bool sharedMode;
    readonly SemaphoreSlim? sharedSemaphore;
    readonly DbConnection? sharedConnection;
    bool sharedConnectionInitialized;

    // The read lane: read-only connections beside the single writer, for providers that allow it (SQLite with
    // ConcurrentReads on a WAL file database). Decided once the writer is initialized; off otherwise.
    const int MaxReaders = 4;
    volatile bool readLaneEnabled;
    volatile bool disposed;
    readonly ConcurrentBag<DbConnection> idleReaders = new();
    readonly SemaphoreSlim readGate = new(MaxReaders, MaxReaders);

    readonly DocumentStoreOptions options;
    readonly IDatabaseProvider provider;
    readonly JsonSerializerOptions jsonOptions;
    // Not readonly: the SP-taking ctor recomposes it to fan out to ILogger. The container-free ctor leaves it as
    // the raw options callback. Everything downstream (TransactionalDocumentStore, static helpers, IQueryExecutor)
    // is threaded this single delegate, so composing here routes ALL SQL logging through ILogger for free.
    Action<string>? logging;
    readonly ILogger? logger;
    readonly Func<string>? tenantIdAccessor;
    readonly IdAccessorCache idCache;
    // Fallback-only: opens a fresh child scope per unit when DI interceptors are registered and no ambient
    // DocumentContext scope is flowing. Null on the container-free `new DocumentStore(options)` path.
    readonly IServiceScopeFactory? scopeFactory;
    // Embedded OpenTelemetry: always present, zero-cost when unobserved (see Diagnostics/DocumentStoreMetrics).
    readonly Diagnostics.OperationTracker tracker;
    readonly ChangeBroadcaster broadcaster = new();
    // Lazy<Task> guarantees table init runs exactly once per table per process, lock-free on the hot path.
    readonly ConcurrentDictionary<string, Lazy<Task>> tableInitTasks = new(StringComparer.OrdinalIgnoreCase);

    public IDatabaseProvider DatabaseProvider => this.provider;

    /// <inheritdoc />
    public IAsyncEnumerable<DocumentChange<T>> NotifyOnChange<T>(CancellationToken cancellationToken = default) where T : class
        => this.broadcaster.Observe<T>(cancellationToken);

    void PublishChange<T>(DocumentChangeType changeType, string id, T? document) where T : class
    {
        if (this.broadcaster.HasSubscribers<T>())
            this.broadcaster.Publish(new DocumentChange<T> { ChangeType = changeType, Id = id, Document = document });
    }

    /// <inheritdoc />
    public async Task<IAsyncDisposable> SubscribeChanges<T>(
        Func<DocumentChange<T>, CancellationToken, Task> onChange,
        CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(onChange);
        if (!this.provider.SupportsChangeFeed)
            throw new NotSupportedException(
                $"The configured provider '{this.provider.GetType().Name}' does not support native change feeds.");

        var typeInfo = FindTypeInfo<T>(null);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();

        // Ensure the backing table exists before the provider provisions triggers / change tracking.
        await this.ExecuteAsync(tableName, _ => Task.CompletedTask, cancellationToken).ConfigureAwait(false);

        return await this.provider.SubscribeChangesAsync(
            tableName,
            typeName,
            async (raw, ct) =>
            {
                var document = raw.Json != null
                    ? DeserializeDocument(raw.Json, typeInfo, this.jsonOptions)
                    : null;
                // A native change carries only the body, so there are no envelope timestamps to stamp — but the
                // metadata property is still never null on a document the store hands back.
                if (document != null)
                    this.MetadataFor(typeInfo)?.EnsureInstance(document);
                await onChange(
                    new DocumentChange<T> { ChangeType = raw.ChangeType, Id = raw.Id, Document = document },
                    ct).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public DocumentStore(DocumentStoreOptions options)
    {
        this.options = options;
        this.provider = options.DatabaseProvider;
        this.jsonOptions = options.JsonSerializerOptions ?? CreateDefaultJsonOptions(options.UseReflectionFallback);
        this.logging = options.Logging;
        this.tenantIdAccessor = options.TenantIdAccessor;
        this.sharedMode = this.provider.RequiresSingleConnection;
        if (this.sharedMode)
        {
            this.sharedSemaphore = new SemaphoreSlim(1, 1);
            this.sharedConnection = this.provider.CreateConnection();
        }
        this.idCache = new IdAccessorCache(options.ResolveIdPropertyName, options.IdConverters);
        this.tracker = new Diagnostics.OperationTracker(Diagnostics.OperationTracker.SystemName(this.provider), options.StoreName);
        options.ResolveVersionJsonPaths(this.jsonOptions);
        options.ResolveSpatialJsonPaths(this.jsonOptions);
        options.ResolveVectorJsonPaths(this.jsonOptions);
        options.Mappings.ResolveVectorIndexKinds(VectorIndexKind.Hnsw);
        options.ResolveFullTextJsonPaths(this.jsonOptions);
        options.ResolveComputedJsonNames(this.jsonOptions);
        options.ResolveComputedColumns(this.provider);
        DocumentConfigurationValidator.Validate(options);
    }

    /// <summary>
    /// Constructs the store and wires DI-registered interceptors. Resolves
    /// <c>IEnumerable&lt;IDocumentInterceptor&gt;</c> / <c>IEnumerable&lt;IDocumentBulkInterceptor&gt;</c> from
    /// <paramref name="serviceProvider"/> so container-registered interceptors run alongside the ones registered
    /// on <see cref="DocumentStoreOptions"/> (options-registered first, DI-registered after).
    /// </summary>
    public DocumentStore(DocumentStoreOptions options, IServiceProvider serviceProvider) : this(options)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        options.Interceptors.AttachServiceProvider(serviceProvider);
        this.scopeFactory = serviceProvider.GetService(typeof(IServiceScopeFactory)) as IServiceScopeFactory;

        // Structured logging: resolve an ILogger from the container and fan the SQL log out to it (Debug), in
        // addition to the raw options.Logging callback. Controlled by the "Shiny.DocumentDb" log category — no
        // logging factory registered (or Debug disabled) ⇒ the callback-only behavior is unchanged.
        this.logger = DocumentStoreLogging.CreateLogger(serviceProvider);
        if (this.logger != null)
        {
            this.logging = DocumentStoreLogging.Compose(options.Logging, this.logger);
            if (this.logger.IsEnabled(LogLevel.Debug))
                this.logger.LogDebug("Shiny.DocumentDb store initialized (provider {Provider}, shared-connection {SharedMode})",
                    this.provider.GetType().Name, this.sharedMode);
        }
    }

    public bool SupportsSpatial => this.provider.SupportsSpatial;
    public bool SupportsVector => this.provider.SupportsVector;

    /// <summary>Every relational backend runs a unit of work inside a real database transaction.</summary>
    public bool SupportsTransactions => true;

    /// <summary>
    /// Derived from the provider rather than declared: a backend has real row locking exactly when it emits
    /// locking syntax. That keeps the capability honest — a provider cannot claim the guarantee without also
    /// producing the SQL that delivers it.
    /// </summary>
    public bool SupportsPessimisticLocking
        => this.provider.BuildLockClause(LockMode.Update).Length > 0
        || this.provider.BuildLockTableHint(LockMode.Update).Length > 0;

    void Log(string sql) => this.logging?.Invoke(sql);

    string ResolveTypeName<T>() => TypeNameResolver.Resolve(typeof(T), this.options.TypeNameResolution);

    string ResolveTableName<T>() => this.options.ResolveTableName(this.ResolveTypeName<T>());

    string Qt(string tableName) => this.provider.QuoteTable(tableName);

    Internal.VersionMapping? ResolveVersionMapping<T>() => this.options.ResolveVersionMapping(typeof(T));

    string? GetTenantFilter() => this.tenantIdAccessor != null ? " AND TenantId = @tenantId" : null;

    void AddTenantParam(DbCommand cmd)
    {
        if (this.tenantIdAccessor != null)
            AddParameter(cmd, "@tenantId", this.tenantIdAccessor());
    }

    // Injects the tenant predicate into a history-sidecar query (both the per-id WHERE and the fleet-wide
    // WHERE TypeName forms) so temporal reads are tenant-scoped like the main-table reads. No-op when
    // multi-tenancy isn't configured. Callers must also AddTenantParam.
    string ApplyTenantToHistorySql(string sql)
        => this.tenantIdAccessor == null
            ? sql
            : sql
                .Replace("WHERE Id = @id AND TypeName = @typeName", "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId")
                .Replace("WHERE TypeName = @typeName", "WHERE TypeName = @typeName AND TenantId = @tenantId");

    /// <summary>
    /// Translates registered global query filters for <typeparamref name="T"/> and appends them
    /// to <paramref name="cmd"/>'s <c>CommandText</c> as <c>AND ({filter})</c>. No-op when no
    /// filters are registered. Trims a trailing semicolon and re-appends it.
    /// </summary>
    void AppendGlobalFilters<T>(DbCommand cmd, JsonTypeInfo<T>? typeInfo) where T : class
    {
        var clause = this.BindGlobalFilters(cmd, typeInfo);
        if (clause == null)
            return;

        var sql = cmd.CommandText.TrimEnd();
        var hasTrailingSemicolon = sql.EndsWith(';');
        if (hasTrailingSemicolon)
            sql = sql.Substring(0, sql.Length - 1).TrimEnd();
        cmd.CommandText = sql + $" AND ({clause})" + (hasTrailingSemicolon ? ";" : "");
    }

    /// <summary>
    /// Appends a provider's row-locking clause (<c>FOR UPDATE</c> / <c>FOR SHARE</c>) to a finished statement.
    /// Must run after every WHERE fragment — the lock clause is the tail of the statement, so anything that
    /// splices conditions on (global query filters, tenant predicates) has to have run first.
    /// </summary>
    static void AppendLockClause(DbCommand cmd, string clause)
    {
        if (clause.Length == 0)
            return;

        var sql = cmd.CommandText.TrimEnd();
        var hasTrailingSemicolon = sql.EndsWith(';');
        if (hasTrailingSemicolon)
            sql = sql.Substring(0, sql.Length - 1).TrimEnd();
        cmd.CommandText = sql + clause + (hasTrailingSemicolon ? ";" : "");
    }

    JsonTypeInfo<T>? FindTypeInfo<T>(JsonTypeInfo<T>? provided)
        => FindTypeInfo(provided, this.jsonOptions, this.options.UseReflectionFallback);

    async Task EnsureSharedConnectionInitializedAsync(CancellationToken ct)
    {
        if (this.sharedConnectionInitialized)
            return;

        await this.sharedConnection!.OpenAsync(ct).ConfigureAwait(false);
        try
        {
            await this.provider.InitializeConnectionAsync(this.sharedConnection, ct).ConfigureAwait(false);
            if (this.provider.SupportsVector && this.options.Mappings.VectorMappings.Count > 0)
                await this.provider.LoadVectorExtensionAsync(this.sharedConnection, ct).ConfigureAwait(false);
            this.readLaneEnabled = await this.provider.SupportsConcurrentReadsAsync(this.sharedConnection, ct).ConfigureAwait(false);
        }
        catch
        {
            // Leave the connection closed so the next call retries the whole init rather than re-opening an open
            // connection (which throws) or running on a half-initialized one.
            await this.sharedConnection.CloseAsync().ConfigureAwait(false);
            throw;
        }
        this.sharedConnectionInitialized = true;
    }

    /// <summary>
    /// Runs a read-only operation: on a read-lane connection when the provider allows concurrent reads, so it doesn't
    /// queue behind writes on the single connection, and exactly like <see cref="ExecuteAsync{TResult}"/> otherwise.
    /// The operation must not write - read-lane connections are opened read-only, so a write fails rather than races.
    /// </summary>
    async Task<TResult> ExecuteReadAsync<TResult>(string tableName, Func<DocumentStoreSession, Task<TResult>> operation, CancellationToken ct)
    {
        if (!await this.ReadLaneReadyAsync(tableName, ct).ConfigureAwait(false))
            return await this.ExecuteAsync(tableName, operation, ct).ConfigureAwait(false);

        var reader = await this.RentReaderAsync(ct).ConfigureAwait(false);
        try
        {
            return await operation(new DocumentStoreSession(reader)).ConfigureAwait(false);
        }
        finally
        {
            this.ReturnReader(reader);
        }
    }

    // The writer opens the database, puts it in WAL and creates the table; until it has done that for this table, a
    // read takes one trip through the writer path, which does all of it.
    async ValueTask<bool> ReadLaneReadyAsync(string tableName, CancellationToken ct)
    {
        if (!this.sharedMode || (this.sharedConnectionInitialized && !this.readLaneEnabled))
            return false;

        if (!this.sharedConnectionInitialized || !this.IsTableInitialized(tableName))
            await this.ExecuteCoreAsync(tableName, static _ => Task.FromResult(true), ct).ConfigureAwait(false);

        return this.readLaneEnabled;
    }

    bool IsTableInitialized(string tableName)
        => this.options.SkipTableInitialization
           || (this.tableInitTasks.TryGetValue(tableName, out var lazy) && lazy.IsValueCreated && lazy.Value.IsCompletedSuccessfully);

    async Task<DbConnection> RentReaderAsync(CancellationToken ct)
    {
        await this.readGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (this.idleReaders.TryTake(out var idle))
                return idle;

            var conn = this.provider.CreateReadConnection();
            try
            {
                await conn.OpenAsync(ct).ConfigureAwait(false);
                await this.provider.InitializeReadConnectionAsync(conn, ct).ConfigureAwait(false);
                if (this.provider.SupportsVector && this.options.Mappings.VectorMappings.Count > 0)
                    await this.provider.LoadVectorExtensionAsync(conn, ct).ConfigureAwait(false);
                return conn;
            }
            catch
            {
                await conn.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        catch
        {
            this.readGate.Release();
            throw;
        }
    }

    void ReturnReader(DbConnection conn)
    {
        if (!this.disposed && conn.State == System.Data.ConnectionState.Open)
            this.idleReaders.Add(conn);
        else
            conn.Dispose();

        // a reader returned after Dispose has nothing to release into
        if (!this.disposed)
            this.readGate.Release();
    }

    async Task EnsureTableInitializedAsync(DocumentStoreSession session, string tableName, CancellationToken ct)
    {
        if (this.options.SkipTableInitialization)
            return;

        Lazy<Task>? lazy = null;
        try
        {
            lazy = this.tableInitTasks.GetOrAdd(tableName,
                _ => new Lazy<Task>(() => InitAsync(), LazyThreadSafetyMode.ExecutionAndPublication));
            await lazy.Value.ConfigureAwait(false);
        }
        catch
        {
            // Drop the cached failed task so the next call gets a clean retry.
            if (lazy != null)
                ((ICollection<KeyValuePair<string, Lazy<Task>>>)this.tableInitTasks)
                    .Remove(new KeyValuePair<string, Lazy<Task>>(tableName, lazy));
            throw;
        }

        async Task InitAsync()
        {
            await using var createCmd = session.CreateCommand();
            createCmd.CommandText = this.provider.BuildCreateTableSql(tableName);
            this.Log(createCmd.CommandText);
            await createCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            await using var indexCmd = session.CreateCommand();
            indexCmd.CommandText = this.provider.BuildCreateTypenameIndexSql(tableName);
            this.Log(indexCmd.CommandText);
            try
            {
                await indexCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Index may already exist — safe to ignore
            }

            // Create tenant column and index if multi-tenancy is enabled
            if (this.tenantIdAccessor != null)
            {
                try
                {
                    await using var tenantColCmd = session.CreateCommand();
                    tenantColCmd.CommandText = this.provider.BuildAddTenantColumnSql(tableName);
                    this.Log(tenantColCmd.CommandText);
                    await tenantColCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Column may already exist — safe to ignore
                }

                await using var tenantIdxCmd = session.CreateCommand();
                tenantIdxCmd.CommandText = this.provider.BuildCreateTenantIndexSql(tableName);
                this.Log(tenantIdxCmd.CommandText);
                try
                {
                    await tenantIdxCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Index may already exist — safe to ignore
                }
            }

            // Create spatial sidecar tables if provider supports it and any spatial mappings exist
            var spatialSql = this.provider.BuildCreateSpatialTablesSql(tableName);
            if (spatialSql != null && this.options.Mappings.SpatialMappings.Count > 0)
            {
                await using var spatialCmd = session.CreateCommand();
                spatialCmd.CommandText = spatialSql;
                this.Log(spatialCmd.CommandText);
                try
                {
                    await spatialCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    // Providers whose native tier needs a server-side extension fail here with a driver-level
                    // error that says nothing about the remedy — restate it with the provider's guidance.
                    // Everything the provider doesn't recognize rethrows untouched.
                    var hint = this.provider.DescribeSpatialInitFailure(ex);
                    if (hint == null)
                        throw;

                    throw new DocumentConfigurationException(
                        $"Failed to initialize spatial storage for table '{tableName}'. {hint}",
                        ex
                    );
                }
            }

            await this.CreateVectorTablesAsync(session, tableName, ct).ConfigureAwait(false);

            // Create the full-text index (FTS virtual table + triggers, generated column + index, …)
            // for every mapped full-text type using this documents table. The engine maintains it
            // automatically thereafter, so there are no write-path sync hooks.
            if (this.provider.SupportsFullText)
            {
                foreach (var mapping in this.options.Mappings.FullTextMappings.Values)
                {
                    var typeName = TypeNameResolver.Resolve(mapping.DocumentType, this.options.TypeNameResolution);
                    if (this.options.ResolveTableName(typeName) != tableName)
                        continue;

                    EnsureFullTextMappingSupported(this.provider, mapping);
                    await this.DropStaleFullTextAsync(session, tableName, typeName, mapping, ct).ConfigureAwait(false);
                    foreach (var ftsSql in this.provider.BuildCreateFullTextSql(tableName, typeName, mapping))
                    {
                        await using var ftsCmd = session.CreateCommand();
                        ftsCmd.CommandText = ftsSql;
                        this.Log(ftsCmd.CommandText);
                        try
                        {
                            await ftsCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        }
                        catch (Exception)
                        {
                            // Index / column / trigger may already exist — safe to ignore.
                        }
                    }
                }
            }

            // Materialize computed columns (native generated/computed column + optional index) for every
            // mapped type stored in this table that requested it, where the provider supports it. The
            // engine maintains the value thereafter, so there are no write-path sync hooks.
            if (this.provider.SupportsComputedColumns)
            {
                foreach (var mapping in this.options.Mappings.Computed.All())
                {
                    if (mapping.MaterializedColumn == null)
                        continue;

                    var typeName = TypeNameResolver.Resolve(mapping.DocumentType, this.options.TypeNameResolution);
                    if (this.options.ResolveTableName(typeName) != tableName)
                        continue;

                    var typeInfo = this.jsonOptions.GetTypeInfo(mapping.DocumentType);
                    var node = Internal.Query.ExpressionLowerer.LowerValue(mapping.Definition.Body, this.jsonOptions, typeInfo);
                    var expressionSql = Internal.Query.SqlPredicateEmitter.EmitValueInline(node, this.provider);

                    foreach (var ccSql in this.provider.BuildCreateComputedColumnSql(tableName, typeName, mapping, expressionSql))
                    {
                        await using var ccCmd = session.CreateCommand();
                        ccCmd.CommandText = ccSql;
                        this.Log(ccSql);
                        try
                        {
                            await ccCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        }
                        catch (Exception)
                        {
                            // Column / index may already exist — safe to ignore.
                        }
                    }
                }
            }

            await this.CreateUniqueIndexesAsync(session, tableName, ct).ConfigureAwait(false);

            // Create the temporal history sidecar if the provider supports it and any temporal type
            // is stored in this table.
            var historySql = this.provider.SupportsTemporal && TableHasTemporalMapping(this.options, tableName)
                ? this.provider.BuildCreateHistoryTableSql(tableName)
                : null;
            if (historySql != null)
            {
                await using var historyCmd = session.CreateCommand();
                historyCmd.CommandText = historySql;
                this.Log(historyCmd.CommandText);
                await historyCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                foreach (var indexSql in this.provider.BuildCreateHistoryIndexesSql(tableName))
                {
                    await using var idxCmd = session.CreateCommand();
                    idxCmd.CommandText = indexSql;
                    this.Log(idxCmd.CommandText);
                    try
                    {
                        await idxCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                        // Index may already exist — safe to ignore
                    }
                }
            }

            // Create the blob sidecar if the provider supports blobs and any blob-mapped type lands here.
            var blobSql = this.provider.MaxBlobSize > 0 && TableHasBlobMapping(this.options, tableName)
                ? this.provider.BuildCreateBlobTableSql(tableName)
                : null;
            if (blobSql != null)
            {
                await using var blobCmd = session.CreateCommand();
                blobCmd.CommandText = blobSql;
                this.Log(blobCmd.CommandText);
                await blobCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }
    }

    // True when any temporal-mapped type resolves to this table — gates history sidecar creation.
    static bool TableHasTemporalMapping(DocumentStoreOptions options, string tableName)
    {
        foreach (var mapping in options.Mappings.TemporalMappings)
        {
            var typeName = TypeNameResolver.Resolve(mapping.DocumentType, options.TypeNameResolution);
            if (options.ResolveTableName(typeName) == tableName)
                return true;
        }
        return false;
    }

    static bool TableHasBlobMapping(DocumentStoreOptions options, string tableName)
    {
        foreach (var documentType in options.Mappings.BlobMappings.Keys)
        {
            var typeName = TypeNameResolver.Resolve(documentType, options.TypeNameResolution);
            if (options.ResolveTableName(typeName) == tableName)
                return true;
        }
        return false;
    }

    /// <summary>
    /// Acquires a session (per-op connection in pooled mode, shared connection under the semaphore
    /// in shared mode), runs the operation, then releases. The session must not be used after the
    /// callback returns.
    /// </summary>
    async Task<TResult> ExecuteAsync<TResult>(string tableName, Func<DocumentStoreSession, Task<TResult>> operation, CancellationToken ct)
    {
        try
        {
            return await this.ExecuteCoreAsync(tableName, operation, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (this.MatchUniqueViolation(ex, null) is { } unique)
        {
            // Every write — single, batch, set-based, or a whole unit of work — surfaces here, so a unique index
            // violation is translated once rather than at each statement.
            throw unique;
        }
    }

    // The create statements leave an existing index alone, so a changed mapping (other properties, a collection
    // element, another tokenizer or language) would keep serving the old text. Where the provider records the
    // definition, a mismatch - or nothing recorded, as on an index built by an earlier version - drops the index
    // first so the create statements rebuild it from current data.
    async Task DropStaleFullTextAsync(DocumentStoreSession session, string tableName, string typeName, FullTextMapping mapping, CancellationToken ct)
    {
        var expected = this.provider.GetFullTextDefinition(tableName, typeName, mapping);
        var readSql = this.provider.BuildReadFullTextDefinitionSql(tableName, typeName);
        if (expected == null || readSql == null)
            return;

        string? recorded;
        await using (var read = session.CreateCommand())
        {
            read.CommandText = readSql;
            this.Log(read.CommandText);
            recorded = await read.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
        }

        if (String.Equals(recorded?.Trim(), expected, StringComparison.Ordinal))
            return;

        foreach (var dropSql in this.provider.BuildDropFullTextSql(tableName, typeName))
        {
            await using var drop = session.CreateCommand();
            drop.CommandText = dropSql;
            this.Log(drop.CommandText);
            try
            {
                await drop.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // nothing to drop (a first run) - the create statements build it either way
            }
        }
    }

    // A mapping asking for an index shape the provider can't build fails loudly at init rather than silently
    // indexing something else (the whole collection, or whole words instead of substrings).
    static void EnsureFullTextMappingSupported(IDatabaseProvider provider, FullTextMapping mapping)
    {
        if (mapping.Tokenizer == FullTextTokenizer.Trigram && !provider.SupportsFullTextTrigram)
            throw new NotSupportedException(
                $"The trigram full-text tokenizer on '{mapping.DocumentType.Name}' is not supported by {provider.GetType().Name} - use FullTextTokenizer.Word.");

        if (mapping.ElementPropertyNames != null && !provider.SupportsFullTextElementPaths)
            throw new NotSupportedException(
                $"MapFullTextCollection on '{mapping.DocumentType.Name}' is not supported by {provider.GetType().Name} - map a string property instead.");
    }

    async Task<TResult> ExecuteCoreAsync<TResult>(string tableName, Func<DocumentStoreSession, Task<TResult>> operation, CancellationToken ct)
    {
        if (this.sharedMode)
        {
            await this.sharedSemaphore!.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await this.EnsureSharedConnectionInitializedAsync(ct).ConfigureAwait(false);
                var session = new DocumentStoreSession(this.sharedConnection!);
                await this.EnsureTableInitializedAsync(session, tableName, ct).ConfigureAwait(false);
                return await operation(session).ConfigureAwait(false);
            }
            finally
            {
                this.sharedSemaphore.Release();
            }
        }
        else
        {
            await using var conn = this.provider.CreateConnection();
            await conn.OpenAsync(ct).ConfigureAwait(false);
            await this.provider.InitializeConnectionAsync(conn, ct).ConfigureAwait(false);
            if (this.provider.SupportsVector && this.options.Mappings.VectorMappings.Count > 0)
                await this.provider.LoadVectorExtensionAsync(conn, ct).ConfigureAwait(false);
            var session = new DocumentStoreSession(conn);
            await this.EnsureTableInitializedAsync(session, tableName, ct).ConfigureAwait(false);
            return await operation(session).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// <see cref="ExecuteAsync{TResult}"/> for a single write outside a unit of work. When the document type keeps rows
    /// beside its body — spatial, vector or blob sidecars, or temporal history — the body and those rows are written
    /// in one transaction, so a failure part-way can't leave a body without its index rows (or history without its
    /// body). A plain type keeps the single auto-committed statement.
    /// </summary>
    Task<TResult> ExecuteWriteAsync<TResult>(string tableName, Type? documentType, Func<DocumentStoreSession, Task<TResult>> operation, CancellationToken ct)
    {
        if (documentType == null || !this.WritesBesideBody(documentType))
            return this.ExecuteAsync(tableName, operation, ct);

        return this.ExecuteAsync(tableName, async session =>
        {
            await using var transaction = await session.Connection.BeginTransactionAsync(ct).ConfigureAwait(false);
            try
            {
                var result = await operation(new DocumentStoreSession(session.Connection, transaction)).ConfigureAwait(false);
                await transaction.CommitAsync(ct).ConfigureAwait(false);
                return result;
            }
            catch
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }, ct);
    }

    Task ExecuteWriteAsync(string tableName, Type documentType, Func<DocumentStoreSession, Task> operation, CancellationToken ct)
        => this.ExecuteWriteAsync<object?>(tableName, documentType, async session =>
        {
            await operation(session).ConfigureAwait(false);
            return null;
        }, ct);

    bool WritesBesideBody(Type documentType)
        => this.HasSidecars(documentType)
            || (this.provider.SupportsTemporal && this.options.ResolveTemporalMapping(documentType) != null);

    Task ExecuteAsync(string tableName, Func<DocumentStoreSession, Task> operation, CancellationToken ct)
        => this.ExecuteAsync<object?>(tableName, async session =>
        {
            await operation(session).ConfigureAwait(false);
            return null;
        }, ct);

    async Task<DateTimeOffset> InsertCoreAsync(DocumentStoreSession session, string tableName, string id, string typeName, string json, CancellationToken ct)
    {
        var now = MetadataSupport.UtcNowMicroseconds();

        await using var cmd = session.CreateCommand();
        if (this.tenantIdAccessor != null)
        {
            var insertSql = this.provider.BuildInsertSql(tableName);
            cmd.CommandText = insertSql
                .Replace("(Id, TypeName, Data, CreatedAt, UpdatedAt)", "(Id, TypeName, TenantId, Data, CreatedAt, UpdatedAt)")
                // Match only the leading "(@id, @typeName," so the substitution survives providers
                // that wrap @data in a cast (Postgres → CAST(@data AS JSONB), DuckDB → CAST(@data AS JSON)).
                .Replace("(@id, @typeName,", "(@id, @typeName, @tenantId,");
            AddParameter(cmd, "@tenantId", this.tenantIdAccessor());
        }
        else
        {
            cmd.CommandText = this.provider.BuildInsertSql(tableName);
        }
        AddParameter(cmd, "@id", id);
        AddParameter(cmd, "@typeName", typeName);
        AddParameter(cmd, "@data", json);
        AddParameter(cmd, "@now", now);

        this.Log(cmd.CommandText);
        try
        {
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (this.provider.IsDuplicateKeyException(ex))
        {
            throw this.DuplicateInsertException(ex, typeName, id);
        }
        return now;
    }

    const int BatchChunkSize = 500;

    static async Task<int> BatchInsertCoreAsync<T>(
        string tableName,
        string typeName,
        IEnumerable<T> documents,
        IdAccessor<T> accessor,
        JsonTypeInfo<T>? typeInfo,
        JsonSerializerOptions jsonOptions,
        Action<string>? log,
        IDatabaseProvider provider,
        Func<DbCommand> createCommand,
        Func<IdKind, string, string, CancellationToken, Task<string>> generateId,
        Internal.VersionMapping? versionMapping,
        IReadOnlyList<UniqueIndexMapping> uniqueIndexes,
        CancellationToken ct) where T : class
    {
        // Phase 1: resolve IDs and serialize all documents
        var rows = new List<(string id, string data)>();
        long nextInt = -1;

        foreach (var document in documents)
        {
            string id;
            if (accessor.IsDefaultId(document))
            {
                if (accessor.Kind == IdKind.Custom)
                {
                    id = accessor.GenerateOrThrow();
                }
                else if (accessor.Kind == IdKind.String)
                {
                    throw new InvalidOperationException(
                        $"Insert requires a non-empty string Id on '{typeof(T).Name}'. " +
                        "String Id properties are not auto-generated during Insert.");
                }
                else if (accessor.Kind is IdKind.Int or IdKind.Long)
                {
                    if (nextInt < 0)
                    {
                        var seed = await generateId(accessor.Kind, tableName, typeName, ct).ConfigureAwait(false);
                        nextInt = long.Parse(seed, CultureInfo.InvariantCulture);
                    }
                    else
                    {
                        nextInt++;
                    }
                    id = nextInt.ToString(CultureInfo.InvariantCulture);
                }
                else
                {
                    id = await generateId(accessor.Kind, tableName, typeName, ct).ConfigureAwait(false);
                }
                accessor.SetId(document, id);
            }
            else
            {
                id = accessor.GetIdAsString(document);
            }

            versionMapping?.SetVersion(document, 1);
            rows.Add((id, SerializeDocument(document, typeInfo, jsonOptions)));
        }

        if (rows.Count == 0)
            return 0;

        // Phase 2: chunk into batches and execute multi-row INSERTs
        var now = MetadataSupport.UtcNowMicroseconds();
        var totalInserted = 0;

        for (var offset = 0; offset < rows.Count; offset += BatchChunkSize)
        {
            var chunkSize = Math.Min(BatchChunkSize, rows.Count - offset);

            await using var cmd = createCommand();
            cmd.CommandText = provider.BuildBatchInsertSql(tableName, chunkSize);
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@now", now);

            for (var i = 0; i < chunkSize; i++)
            {
                var row = rows[offset + i];
                AddParameter(cmd, $"@id_{i}", row.id);
                AddParameter(cmd, $"@data_{i}", row.data);
            }

            log?.Invoke(cmd.CommandText);
            try
            {
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (provider.IsDuplicateKeyException(ex))
            {
                throw (Exception?)MatchUniqueViolation(ex, provider, uniqueIndexes, _ => typeName, _ => tableName, null)
                    ?? new InvalidOperationException($"A document of type '{typeName}' has a duplicate Id in the batch.", ex);
            }
            totalInserted += chunkSize;
        }

        var metadata = MetadataSupport.For(typeInfo, jsonOptions);
        if (metadata != null)
            foreach (var document in documents)
                metadata.StampWrite(document, now, now);

        return totalInserted;
    }

    // A batch operation may use the provider's fast multi-row / delete-by-id-list path only for a "plain"
    // type: no version mapping, no spatial/vector/temporal sidecar, no tenant scoping, no global query
    // filters, and no per-doc interceptors. Anything else routes through the per-document loop (inside one
    // transaction) so the existing single-doc cores apply that behavior correctly.
    static bool IsBatchFastEligible(DocumentStoreOptions options, Type documentType)
        => options.TenantIdAccessor == null
        && options.ResolveVersionMapping(documentType) == null
        && options.ResolveSpatialMapping(documentType) == null
        && options.ResolveVectorMapping(documentType) == null
        && options.ResolveTemporalMapping(documentType) == null
        // Blob payloads have to be split out to the sidecar per document, so blob-mapped types take the
        // per-document loop (still inside one unit of work) rather than the set-based fast path.
        && options.ResolveBlobMappings(documentType).Count == 0
        && options.ResolveQueryFilters(documentType).Count == 0
        // Per-doc interceptors normally force the per-document loop so each row fires Before/AfterWrite.
        // But under a suppression scope no interceptor will run anyway, so the fast path is safe again
        // (e.g. Shiny.DocumentDb.AppDataSync inbound applies, bulk import).
        && (!options.Interceptors.HasPerDoc || DocumentOperationScope.Suppressed);

    // Multi-row deep-merge upsert (RFC 7396) in chunked single round-trips. Only called for fast-eligible
    // types on providers where SupportsBatchUpsert is true (SQLite, DuckDB).
    static async Task BatchUpsertFastCoreAsync<T>(
        string tableName,
        string typeName,
        IReadOnlyList<T> patches,
        IdAccessor<T> accessor,
        JsonTypeInfo<T>? typeInfo,
        JsonSerializerOptions jsonOptions,
        Action<string>? log,
        IDatabaseProvider provider,
        Func<DbCommand> createCommand,
        CancellationToken ct) where T : class
    {
        var rows = new List<(string id, string data)>(patches.Count);
        foreach (var patch in patches)
            rows.Add((accessor.GetIdAsString(patch), StripNullProperties(SerializeDocument(patch, typeInfo, jsonOptions))));

        var now = MetadataSupport.UtcNowMicroseconds();
        for (var offset = 0; offset < rows.Count; offset += BatchChunkSize)
        {
            var chunkSize = Math.Min(BatchChunkSize, rows.Count - offset);

            await using var cmd = createCommand();
            cmd.CommandText = provider.BuildBatchUpsertSql(tableName, chunkSize);
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@now", now);
            for (var i = 0; i < chunkSize; i++)
            {
                var row = rows[offset + i];
                AddParameter(cmd, $"@id_{i}", row.id);
                AddParameter(cmd, $"@data_{i}", row.data);
            }
            log?.Invoke(cmd.CommandText);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        var metadata = MetadataSupport.For(typeInfo, jsonOptions);
        if (metadata != null)
            foreach (var patch in patches)
                metadata.StampWrite(patch, now, null);
    }

    // Delete-by-id-list in chunked single round-trips. Returns the total rows actually deleted.
    static async Task<int> BatchDeleteByIdsCoreAsync(
        string tableName,
        string typeName,
        IReadOnlyList<string> ids,
        Func<DbCommand> createCommand,
        IDatabaseProvider provider,
        Action<string>? log,
        CancellationToken ct)
    {
        var total = 0;
        for (var offset = 0; offset < ids.Count; offset += BatchChunkSize)
        {
            var chunkSize = Math.Min(BatchChunkSize, ids.Count - offset);

            await using var cmd = createCommand();
            cmd.CommandText = provider.BuildBatchDeleteByIdsSql(tableName, chunkSize);
            AddParameter(cmd, "@typeName", typeName);
            for (var i = 0; i < chunkSize; i++)
                AddParameter(cmd, $"@id_{i}", ids[offset + i]);
            log?.Invoke(cmd.CommandText);
            total += await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        return total;
    }

    async Task<DateTimeOffset> UpdateCoreAsync(DocumentStoreSession session, string tableName, string id, string typeName, string json, int? expectedVersion, string? versionJsonPath, Action<DbCommand>? appendFilters, CancellationToken ct)
    {
        var now = MetadataSupport.UtcNowMicroseconds();

        await using var cmd = session.CreateCommand();
        cmd.CommandText = this.provider.BuildUpdateSql(tableName);
        if (this.tenantIdAccessor != null)
        {
            cmd.CommandText = cmd.CommandText.Replace(
                "WHERE Id = @id AND TypeName = @typeName",
                "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
            AddParameter(cmd, "@tenantId", this.tenantIdAccessor());
        }
        if (expectedVersion != null && versionJsonPath != null)
        {
            cmd.CommandText = cmd.CommandText.TrimEnd().TrimEnd(';')
                // Use JsonExtractTyped so providers like PostgreSQL emit an explicit cast on the
                // extracted text (Data #>> '{Version}'::BIGINT); a bare extract returns text and
                // PG rejects "text = integer" with a 42883 operator-not-exist error.
                + $" AND {this.provider.JsonExtractTyped("Data", versionJsonPath, typeof(int))} = @expectedVersion;";
            AddParameter(cmd, "@expectedVersion", expectedVersion.Value);
        }
        AddParameter(cmd, "@id", id);
        AddParameter(cmd, "@typeName", typeName);
        AddParameter(cmd, "@data", json);
        AddParameter(cmd, "@now", now);
        appendFilters?.Invoke(cmd);

        this.Log(cmd.CommandText);
        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        if (rows == 0)
        {
            if (expectedVersion != null)
                throw new ConcurrencyException(typeName, id, expectedVersion.Value);

            throw new InvalidOperationException(
                $"No document of type '{typeName}' with Id '{id}' was found to update.");
        }
        return now;
    }

    // The native single-statement upsert conflicts on the (Id, TypeName) primary key alone and updates whatever row it
    // hits: it can neither compare a version (a trailing "AND version = …" lands inside its SET list) nor tell whose
    // tenant owns the row. Versioned and tenant-scoped upserts therefore take the read-merge-write path, which checks
    // both and reports a stale version as a ConcurrencyException.
    internal bool UseNativeUpsert(string typeName, int? expectedVersion)
        => this.provider.SupportsJsonMergePatch
            && expectedVersion == null
            && this.tenantIdAccessor == null
            && !this.MustAvoidNativeUpsert(typeName);

    async Task<DateTimeOffset> UpsertMergeCoreAsync(DocumentStoreSession session, string tableName, string id, string typeName, string json, int? expectedVersion, string? versionJsonPath, CancellationToken ct)
    {
        json = StripNullProperties(json);
        var now = MetadataSupport.UtcNowMicroseconds();

        if (this.UseNativeUpsert(typeName, expectedVersion))
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = this.provider.BuildUpsertMergeSql(tableName);
            AddParameter(cmd, "@id", id);
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@data", json);
            AddParameter(cmd, "@now", now);

            this.Log(cmd.CommandText);
            try
            {
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (this.provider.IsDuplicateKeyException(ex))
            {
                // Oracle's MERGE can lose the race for a row that doesn't exist yet: two sessions both take the insert
                // branch and one hits the primary key. The row exists now, so the retry takes the update branch.
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            return now;
        }

        // Read-merge-write: providers (PostgreSQL, SQL Server) that lack a native RFC 7396 deep-merge function,
        // and every versioned or tenant-scoped upsert (see UseNativeUpsert). Runs inside a transaction so the row
        // lock taken by BuildSelectDataForUpdateSql blocks concurrent writers until UPDATE/INSERT commits.
        //
        // When the session already carries a transaction — a batch of merge writes, which the caller wraps so
        // the whole batch is atomic — join it. Opening a second one on the same connection is an error on
        // every pooled provider ("a transaction is already in progress").
        if (session.Transaction != null)
        {
            await UpsertMergeFallbackAsync(
                session.Connection, session.Transaction, this.provider, this.tenantIdAccessor,
                tableName, id, typeName, json, now, expectedVersion, versionJsonPath,
                this.Log, ct).ConfigureAwait(false);
            return now;
        }

        await using var ownTx = await session.Connection.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            await UpsertMergeFallbackAsync(
                session.Connection, ownTx, this.provider, this.tenantIdAccessor,
                tableName, id, typeName, json, now, expectedVersion, versionJsonPath,
                this.Log, ct).ConfigureAwait(false);
            await ownTx.CommitAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            await ownTx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
        return now;
    }

    // Backs the opt-in write modes — Update(patch: true) [merge, update-only] and
    // Upsert(patchIfUpdate: false) [replace, insert-or-update]. Always a read-modify-write so it works
    // uniformly on every relational provider (one extra round-trip on these opt-in calls); reuses the
    // ambient UnitOfWork transaction when present, otherwise takes its own.
    async Task<DateTimeOffset> MergeOrReplaceCoreAsync(DocumentStoreSession session, string tableName, string id, string typeName, string json, int? expectedVersion, string? versionJsonPath, bool merge, bool insertIfMissing, CancellationToken ct)
    {
        if (merge)
            json = StripNullProperties(json);
        var now = MetadataSupport.UtcNowMicroseconds();

        if (session.Transaction != null)
        {
            await UpsertMergeFallbackAsync(
                session.Connection, session.Transaction, this.provider, this.tenantIdAccessor,
                tableName, id, typeName, json, now, expectedVersion, versionJsonPath,
                this.Log, ct, merge: merge, insertIfMissing: insertIfMissing).ConfigureAwait(false);
            return now;
        }

        await using var ownTx = await session.Connection.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            await UpsertMergeFallbackAsync(
                session.Connection, ownTx, this.provider, this.tenantIdAccessor,
                tableName, id, typeName, json, now, expectedVersion, versionJsonPath,
                this.Log, ct, merge: merge, insertIfMissing: insertIfMissing).ConfigureAwait(false);
            await ownTx.CommitAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            await ownTx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
        return now;
    }

    // Read-modify-write inside a caller-owned transaction, generalized over the two write axes:
    //   merge=true  → RFC 7396 deep-merge the incoming json into the existing document;
    //   merge=false → replace the document body wholesale with the incoming json;
    //   insertIfMissing=true  → INSERT the incoming json when the row doesn't exist (upsert);
    //   insertIfMissing=false → throw "no document found" when it doesn't exist (update-only).
    static async Task UpsertMergeFallbackAsync(
        DbConnection connection,
        DbTransaction? transaction,
        IDatabaseProvider provider,
        Func<string>? tenantIdAccessor,
        string tableName,
        string id,
        string typeName,
        string json,
        DateTimeOffset now,
        int? expectedVersion,
        string? versionJsonPath,
        Action<string>? log,
        CancellationToken ct,
        bool merge = true,
        bool insertIfMissing = true)
    {
        var existingJson = await SelectDataForUpdateAsync(connection, transaction, provider, tenantIdAccessor, tableName, id, typeName, log, ct).ConfigureAwait(false);
        if (existingJson == null)
        {
            if (!insertIfMissing)
            {
                if (expectedVersion != null)
                    throw new ConcurrencyException(typeName, id, expectedVersion.Value);
                throw new InvalidOperationException(
                    $"No document of type '{typeName}' with Id '{id}' was found to update.");
            }

            // SELECT … FOR UPDATE locks nothing when the row doesn't exist yet, so two first upserts of the same id
            // can both get here. The loser's INSERT hits the primary key; it then re-reads (now blocking on, and
            // seeing, the winner's row) and merges into it instead of surfacing a raw duplicate-key error.
            if (await TryInsertRowAsync(connection, transaction, provider, tenantIdAccessor, tableName, id, typeName, json, now, log, ct).ConfigureAwait(false))
                return;

            existingJson = await SelectDataForUpdateAsync(connection, transaction, provider, tenantIdAccessor, tableName, id, typeName, log, ct).ConfigureAwait(false)
                // The id is taken but not visible: it belongs to another tenant.
                ?? throw new InvalidOperationException($"A document of type '{typeName}' with Id '{id}' already exists.");
        }

        if (expectedVersion != null && versionJsonPath != null)
        {
            var actual = ReadIntAtJsonPath(existingJson, versionJsonPath);
            if (actual != expectedVersion)
                throw new ConcurrencyException(typeName, id, expectedVersion.Value);
        }

        var merged = merge ? Internal.JsonMergePatch.Merge(existingJson, json) : json;

        await using var updateCmd = connection.CreateCommand();
        updateCmd.Transaction = transaction;
        var updateSql = provider.BuildUpdateSql(tableName);
        if (tenantIdAccessor != null)
        {
            updateSql = updateSql.Replace(
                "WHERE Id = @id AND TypeName = @typeName",
                "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
            AddParameter(updateCmd, "@tenantId", tenantIdAccessor());
        }
        updateCmd.CommandText = updateSql;
        AddParameter(updateCmd, "@id", id);
        AddParameter(updateCmd, "@typeName", typeName);
        AddParameter(updateCmd, "@data", merged);
        AddParameter(updateCmd, "@now", now);
        log?.Invoke(updateCmd.CommandText);
        await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    static async Task<string?> SelectDataForUpdateAsync(
        DbConnection connection,
        DbTransaction? transaction,
        IDatabaseProvider provider,
        Func<string>? tenantIdAccessor,
        string tableName,
        string id,
        string typeName,
        Action<string>? log,
        CancellationToken ct)
    {
        await using var selectCmd = connection.CreateCommand();
        selectCmd.Transaction = transaction;
        var selectSql = provider.BuildSelectDataForUpdateSql(tableName);
        if (tenantIdAccessor != null)
        {
            selectSql = selectSql.Replace(
                "WHERE Id = @id AND TypeName = @typeName",
                "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
            AddParameter(selectCmd, "@tenantId", tenantIdAccessor());
        }
        selectCmd.CommandText = selectSql;
        AddParameter(selectCmd, "@id", id);
        AddParameter(selectCmd, "@typeName", typeName);
        log?.Invoke(selectCmd.CommandText);
        var result = await selectCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result == null || result == DBNull.Value ? null : result.ToString();
    }

    /// <summary>
    /// Inserts the row and returns true, or returns false when the (Id, TypeName) primary key is already taken. The
    /// insert runs under a savepoint where the transaction supports one, so the failed statement can't poison the
    /// transaction (PostgreSQL aborts it on any error). A unique index violation is a real conflict and propagates.
    /// </summary>
    static async Task<bool> TryInsertRowAsync(
        DbConnection connection,
        DbTransaction? transaction,
        IDatabaseProvider provider,
        Func<string>? tenantIdAccessor,
        string tableName,
        string id,
        string typeName,
        string json,
        DateTimeOffset now,
        Action<string>? log,
        CancellationToken ct)
    {
        var savepoint = transaction is { SupportsSavepoints: true }
            ? "docdb_ins_" + Guid.NewGuid().ToString("N")[..16]
            : null;
        if (savepoint != null)
            await transaction!.SaveAsync(savepoint, ct).ConfigureAwait(false);

        await using var insertCmd = connection.CreateCommand();
        insertCmd.Transaction = transaction;
        var insertSql = provider.BuildInsertSql(tableName);
        if (tenantIdAccessor != null)
        {
            insertSql = insertSql
                .Replace("(Id, TypeName, Data, CreatedAt, UpdatedAt)", "(Id, TypeName, TenantId, Data, CreatedAt, UpdatedAt)")
                // Match only the leading "(@id, @typeName," so the substitution survives providers
                // that wrap @data in a cast (Postgres → CAST(@data AS JSONB), DuckDB → CAST(@data AS JSON)).
                .Replace("(@id, @typeName,", "(@id, @typeName, @tenantId,");
            AddParameter(insertCmd, "@tenantId", tenantIdAccessor());
        }
        insertCmd.CommandText = insertSql;
        AddParameter(insertCmd, "@id", id);
        AddParameter(insertCmd, "@typeName", typeName);
        AddParameter(insertCmd, "@data", json);
        AddParameter(insertCmd, "@now", now);
        log?.Invoke(insertCmd.CommandText);
        try
        {
            await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (provider.IsDuplicateKeyException(ex))
        {
            bool taken;
            try
            {
                taken = await IdIsTakenAsync(connection, transaction, provider, tableName, id, typeName, savepoint, log).ConfigureAwait(false);
            }
            catch (Exception probeError) when (probeError is not OperationCanceledException)
            {
                // No savepoint, and the engine aborted the transaction on the error (DuckDB), so the probe can't run
                // and the merge can't be retried in this transaction. Report the collision itself.
                throw new InvalidOperationException($"A document of type '{typeName}' with Id '{id}' already exists.", ex);
            }
            if (taken)
                return false;
            throw;
        }

        if (savepoint != null)
            await transaction!.ReleaseAsync(savepoint, ct).ConfigureAwait(false);
        return true;
    }

    // After a duplicate-key error: undo the failed insert (to the savepoint, when there is one) and report whether the
    // primary key is what collided. False means a unique index rejected the row, which the caller must surface.
    static async Task<bool> IdIsTakenAsync(
        DbConnection connection,
        DbTransaction? transaction,
        IDatabaseProvider provider,
        string tableName,
        string id,
        string typeName,
        string? savepoint,
        Action<string>? log)
    {
        if (savepoint != null)
            await transaction!.RollbackAsync(savepoint, CancellationToken.None).ConfigureAwait(false);

        await using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = $"SELECT COUNT(*) FROM {provider.QuoteTable(tableName)} WHERE Id = @id AND TypeName = @typeName";
        AddParameter(cmd, "@id", id);
        AddParameter(cmd, "@typeName", typeName);
        log?.Invoke(cmd.CommandText);
        var count = await cmd.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
        return count is not null and not DBNull && Convert.ToInt64(count, CultureInfo.InvariantCulture) > 0;
    }

    static int? ReadIntAtJsonPath(string json, string jsonPath)
    {
        JsonNode? node = JsonNode.Parse(json);
        foreach (var segment in jsonPath.Split('.'))
        {
            if (node is not JsonObject obj || !obj.TryGetPropertyValue(segment, out var next))
                return null;
            node = next;
        }
        return node is JsonValue v && v.TryGetValue<int>(out var i) ? i : null;
    }

    async Task<bool> SetPropertyCoreAsync(DocumentStoreSession session, string tableName, string id, string typeName, string jsonPath, object? value, Action<DbCommand>? appendFilters, CancellationToken ct)
    {
        var now = MetadataSupport.UtcNowMicroseconds();

        await using var cmd = session.CreateCommand();
        cmd.CommandText = this.provider.BuildSetPropertySql(tableName);
        if (this.tenantIdAccessor != null)
        {
            cmd.CommandText = cmd.CommandText.Replace(
                "WHERE Id = @id AND TypeName = @typeName",
                "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
            AddParameter(cmd, "@tenantId", this.tenantIdAccessor());
        }
        AddParameter(cmd, "@path", "$." + jsonPath);
        AddParameter(cmd, "@value", this.provider.FormatPropertyValue(NormalizeUpdateValue(value, this.jsonOptions)));
        AddParameter(cmd, "@now", now);
        AddParameter(cmd, "@id", id);
        AddParameter(cmd, "@typeName", typeName);
        appendFilters?.Invoke(cmd);

        this.Log(cmd.CommandText);
        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows > 0;
    }

    async Task<bool> RemovePropertyCoreAsync(DocumentStoreSession session, string tableName, string id, string typeName, string jsonPath, Action<DbCommand>? appendFilters, CancellationToken ct)
    {
        var now = MetadataSupport.UtcNowMicroseconds();

        await using var cmd = session.CreateCommand();
        cmd.CommandText = this.provider.BuildRemovePropertySql(tableName);
        if (this.tenantIdAccessor != null)
        {
            cmd.CommandText = cmd.CommandText.Replace(
                "WHERE Id = @id AND TypeName = @typeName",
                "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
            AddParameter(cmd, "@tenantId", this.tenantIdAccessor());
        }
        AddParameter(cmd, "@path", "$." + jsonPath);
        AddParameter(cmd, "@now", now);
        AddParameter(cmd, "@id", id);
        AddParameter(cmd, "@typeName", typeName);
        appendFilters?.Invoke(cmd);

        this.Log(cmd.CommandText);
        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows > 0;
    }

    async Task<string> GenerateIdAsync(DocumentStoreSession session, IdKind kind, string tableName, string typeName, CancellationToken ct)
        => await GenerateIdCoreAsync(kind, tableName, typeName, session.CreateCommand, this.provider, s => this.Log(s), ct).ConfigureAwait(false);

    static async Task<string> GenerateIdCoreAsync(IdKind kind, string tableName, string typeName, Func<DbCommand> createCommand, IDatabaseProvider provider, Action<string>? log, CancellationToken ct)
    {
        switch (kind)
        {
            case IdKind.Guid:
                return Guid.NewGuid().ToString("N");

            case IdKind.String:
                return Guid.NewGuid().ToString();

            case IdKind.Int:
            case IdKind.Long:
                await using (var cmd = createCommand())
                {
                    cmd.CommandText = provider.BuildMaxIdSql(tableName);
                    AddParameter(cmd, "@typeName", typeName);
                    log?.Invoke(cmd.CommandText);
                    var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                    var max = result is DBNull || result is null ? 0L : Convert.ToInt64(result);
                    return (max + 1).ToString();
                }

            default:
                throw new InvalidOperationException($"Unsupported Id kind: {kind}");
        }
    }

    // ── IQueryExecutor explicit implementation ──────────────────────────

    Task<TResult> IQueryExecutor.ExecuteAsync<TResult>(string tableName, Func<DocumentStoreSession, Task<TResult>> operation, CancellationToken ct)
        => this.ExecuteAsync(tableName, operation, ct);

    Task<TResult> IQueryExecutor.ExecuteReadAsync<TResult>(string tableName, Func<DocumentStoreSession, Task<TResult>> operation, CancellationToken ct)
        => this.ExecuteReadAsync(tableName, operation, ct);

    IAsyncEnumerable<T> IQueryExecutor.ReadStreamAsync<T>(string tableName, Action<DbCommand> configure, Func<string, T> deserialize, CancellationToken ct)
        => this.ReadStreamAsync(tableName, configure, deserialize, ct);

    IAsyncEnumerable<T> IQueryExecutor.ReadRowsAsync<T>(string tableName, Action<DbCommand> configure, Func<DbDataReader, T> read, CancellationToken ct)
        => this.ReadRowsAsync(tableName, configure, read, ct);

    string IQueryExecutor.ResolveTypeName<T>()
        => this.ResolveTypeName<T>();

    IdAccessor<T> IQueryExecutor.GetIdAccessor<T>(JsonTypeInfo<T>? typeInfo)
        => this.idCache.GetOrCreate(typeInfo);

    void IQueryExecutor.AttachBlobLoaders<T>(T document)
        => this.AttachBlobLoaders(document);

    string IQueryExecutor.ResolveTableName<T>()
        => this.ResolveTableName<T>();

    JsonSerializerOptions IQueryExecutor.JsonOptions
        => this.jsonOptions;

    Action<string>? IQueryExecutor.Logging
        => this.logging;

    IDatabaseProvider IQueryExecutor.Provider
        => this.provider;

    string? IQueryExecutor.TenantFilter
        => this.GetTenantFilter();

    void IQueryExecutor.AddTenantParameter(DbCommand cmd)
        => this.AddTenantParam(cmd);

    void IQueryExecutor.CollectTenantParameter(IDictionary<string, object?> parameters)
    {
        if (this.tenantIdAccessor != null)
            parameters["@tenantId"] = this.tenantIdAccessor();
    }

    string? IQueryExecutor.CurrentTenantId => this.CurrentTenantId;

    /// <summary>The tenant every read and write is scoped to; null when multi-tenancy is not enabled.</summary>
    string? CurrentTenantId => this.tenantIdAccessor?.Invoke();

    ChangeBroadcaster? IQueryExecutor.Broadcaster => this.broadcaster;

    DocumentStoreOptions IQueryExecutor.Options => this.options;

    bool IQueryExecutor.HasSidecars(Type documentType) => this.HasSidecars(documentType);

    Task<int> IQueryExecutor.DeleteWithSidecarsAsync(DocumentStoreSession session, Type documentType, string tableName, string typeName, Func<DbCommand, string> bindPredicate, CancellationToken ct)
        => this.DeleteWithSidecarsAsync(session, documentType, tableName, typeName, bindPredicate, ct);

    Task<IReadOnlyList<VectorResult<T>>> IQueryExecutor.NearestVectorsAsync<T>(
        ReadOnlyMemory<float> query, int k, Expression<Func<T, bool>>? filter, CancellationToken ct)
        => this.NearestVectors<T>(query, k, filter, ct);

    Task<IReadOnlyList<FullTextResult<T>>> IQueryExecutor.FullTextSearchAsync<T>(
        string searchText, int maxResults, Expression<Func<T, bool>>? filter, CancellationToken ct)
        => this.FullTextSearch<T>(searchText, maxResults, filter, ct);

    // ── Spatial sync helpers ──────────────────────────────────────────────

    /// <param name="pruneWhenAbsent">
    /// Whether a document with no mapped geometry should drop the stored index row. True for writes that
    /// carry the whole document (insert, replace), where an absent geometry genuinely means "no location".
    /// False for RFC 7396 merge writes: the patch only carries the fields it changes, and
    /// <see cref="StripNullProperties"/> means an absent geometry leaves the stored one untouched in the
    /// body — so dropping the index row would hide a document that still has a location. Mirrors the
    /// <c>prune</c> flag on <see cref="BlobSyncAsync"/>.
    /// </param>
    async Task SpatialUpsertAsync<T>(DocumentStoreSession session, string tableName, string id, string typeName, T document, bool pruneWhenAbsent, CancellationToken ct)
    {
        var mapping = this.options.ResolveSpatialMapping(typeof(T));
        var sql = mapping != null ? this.provider.BuildSpatialUpsertSql(tableName) : null;
        if (sql == null || mapping == null)
            return;

        var geometry = mapping.ResolveGeometry(document!);
        if (geometry is null)
        {
            // No location on this document (nullable spatial property set to null). Skip indexing it, and
            // purge any stale R*Tree row from a prior version that did have a location — but only when this
            // write replaces the whole document. On a merge the geometry is merely absent from the patch.
            if (pruneWhenAbsent)
                await this.SpatialDeleteAsync(session, typeof(T), tableName, id, typeName, ct).ConfigureAwait(false);
            return;
        }

        var envelope = geometry.GetEnvelope();
        await using var cmd = session.CreateCommand();
        cmd.CommandText = sql;
        AddParameter(cmd, "@spatialDocId", id);
        AddParameter(cmd, "@spatialTypeName", typeName);
        AddParameter(cmd, "@spatialMinLat", envelope.MinLatitude);
        AddParameter(cmd, "@spatialMaxLat", envelope.MaxLatitude);
        AddParameter(cmd, "@spatialMinLng", envelope.MinLongitude);
        AddParameter(cmd, "@spatialMaxLng", envelope.MaxLongitude);
        if (this.provider.RequiresSpatialWkt)
            AddParameter(cmd, "@spatialWkt", Internal.Spatial.WktWriter.ToWkt(geometry));
        if (this.provider.RequiresSpatialGeoJson)
            AddParameter(cmd, "@spatialGeoJson", Internal.Spatial.SpatialJson.ToGeoJson(geometry));
        this.Log(cmd.CommandText);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    async Task SpatialDeleteAsync(DocumentStoreSession session, Type documentType, string tableName, string id, string typeName, CancellationToken ct)
    {
        var mapping = this.options.ResolveSpatialMapping(documentType);
        var sql = mapping != null ? this.provider.BuildSpatialDeleteSql(tableName) : null;
        if (sql == null)
            return;

        await using var cmd = session.CreateCommand();
        cmd.CommandText = sql;
        AddParameter(cmd, "@spatialDocId", id);
        AddParameter(cmd, "@spatialTypeName", typeName);
        this.Log(cmd.CommandText);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    async Task SpatialClearAsync(DocumentStoreSession session, Type documentType, string tableName, string typeName, CancellationToken ct)
    {
        var mapping = this.options.ResolveSpatialMapping(documentType);
        var sql = mapping != null ? this.provider.BuildSpatialClearSql(tableName) : null;
        if (sql == null)
            return;

        await using var cmd = session.CreateCommand();
        cmd.CommandText = sql;
        AddParameter(cmd, "@typeName", typeName);
        this.Log(cmd.CommandText);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    // ── Temporal history helpers ───────────────────────────────────────────

    Task AppendHistoryAsync(DocumentStoreSession session, Type documentType, string tableName, string id, string typeName, TemporalOperation operation, string? providedJson, CancellationToken ct)
    {
        var mapping = this.options.ResolveTemporalMapping(documentType);
        return mapping == null
            ? Task.CompletedTask
            : AppendHistoryCoreAsync(session.CreateCommand, this.provider, mapping, tableName, id, typeName, operation, providedJson, this.logging, ct, this.tenantIdAccessor?.Invoke());
    }

    /// <summary>
    /// Closes the current open version and appends a new one to the history sidecar, then applies
    /// retention. For Update-style writes that don't carry the full post-image (Upsert merges,
    /// SetProperty/RemoveProperty), <paramref name="providedJson"/> is null and the post-image is
    /// read back from the main table. Removed writes store a null-body tombstone. No-op when the
    /// provider doesn't support temporal history.
    /// </summary>
    static async Task AppendHistoryCoreAsync(
        Func<DbCommand> createCommand,
        IDatabaseProvider provider,
        Internal.TemporalMapping mapping,
        string tableName,
        string id,
        string typeName,
        TemporalOperation operation,
        string? providedJson,
        Action<string>? log,
        CancellationToken ct,
        string? tenantId = null)
    {
        if (!provider.SupportsTemporal)
            return;

        var closeSql = provider.BuildHistoryCloseSql(tableName);
        var insertSql = provider.BuildHistoryInsertSql(tableName);
        if (closeSql == null || insertSql == null)
            return;

        // Multi-tenancy: scope every history statement to the current tenant so a tenant can neither read nor
        // overwrite another tenant's version rows. The history sidecar carries a TenantId column for this.
        if (tenantId != null)
        {
            closeSql = closeSql.Replace(
                "WHERE Id = @id AND TypeName = @typeName",
                "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
            insertSql = insertSql
                .Replace("(Id, TypeName, Version,", "(Id, TypeName, TenantId, Version,")
                .Replace("SELECT @id, @typeName, COALESCE(MAX(Version), 0) + 1", "SELECT @id, @typeName, @tenantId, COALESCE(MAX(Version), 0) + 1")
                .Replace("WHERE Id = @id AND TypeName = @typeName", "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
        }

        // The full post-image is only handed in for Insert/Update. Upsert (merge) and the
        // property-level paths read back the resulting document so history stores the true state.
        var data = providedJson;
        if (data == null && operation != TemporalOperation.Removed)
        {
            await using var selectCmd = createCommand();
            var tf = tenantId != null ? " AND TenantId = @tenantId" : "";
            selectCmd.CommandText = $"SELECT Data FROM {provider.QuoteTable(tableName)} WHERE Id = @id AND TypeName = @typeName{tf};";
            AddParameter(selectCmd, "@id", id);
            AddParameter(selectCmd, "@typeName", typeName);
            if (tenantId != null)
                AddParameter(selectCmd, "@tenantId", tenantId);
            log?.Invoke(selectCmd.CommandText);
            var result = await selectCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            data = result as string;
        }

        var now = MetadataSupport.UtcNowMicroseconds();
        // Scope-aware actor: resolve from the flowing session scope when one is present (a write through a
        // scoped IDocumentSession); otherwise fall back to the plain unscoped accessor.
        var scope = DocumentOperationScope.CurrentServices;
        var actor = mapping.ResolveActor != null && scope != null
            ? mapping.ResolveActor(scope)
            : mapping.CaptureActor?.Invoke();

        await using (var closeCmd = createCommand())
        {
            closeCmd.CommandText = closeSql;
            AddParameter(closeCmd, "@id", id);
            AddParameter(closeCmd, "@typeName", typeName);
            AddParameter(closeCmd, "@validTo", now);
            if (tenantId != null)
                AddParameter(closeCmd, "@tenantId", tenantId);
            log?.Invoke(closeCmd.CommandText);
            await closeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (var insertCmd = createCommand())
        {
            insertCmd.CommandText = insertSql;
            AddParameter(insertCmd, "@id", id);
            AddParameter(insertCmd, "@typeName", typeName);
            AddParameter(insertCmd, "@validFrom", now);
            AddParameter(insertCmd, "@operation", operation.ToString());
            AddParameter(insertCmd, "@actor", (object?)actor ?? DBNull.Value);
            AddParameter(insertCmd, "@data", (object?)data ?? DBNull.Value);
            if (tenantId != null)
                AddParameter(insertCmd, "@tenantId", tenantId);
            log?.Invoke(insertCmd.CommandText);
            await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (mapping.Retention != null)
        {
            var pruneSql = provider.BuildHistoryPruneByAgeSql(tableName);
            if (pruneSql != null)
            {
                await using var pruneCmd = createCommand();
                pruneCmd.CommandText = pruneSql;
                AddParameter(pruneCmd, "@id", id);
                AddParameter(pruneCmd, "@typeName", typeName);
                AddParameter(pruneCmd, "@cutoff", now - mapping.Retention.Value);
                log?.Invoke(pruneCmd.CommandText);
                await pruneCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }

        if (mapping.MaxVersions != null)
        {
            var pruneSql = provider.BuildHistoryPruneByCountSql(tableName);
            if (pruneSql != null)
            {
                await using var pruneCmd = createCommand();
                pruneCmd.CommandText = pruneSql;
                AddParameter(pruneCmd, "@id", id);
                AddParameter(pruneCmd, "@typeName", typeName);
                AddParameter(pruneCmd, "@keep", mapping.MaxVersions.Value);
                log?.Invoke(pruneCmd.CommandText);
                await pruneCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }
    }

    // ── Vector sync helpers ───────────────────────────────────────────────

    /// <param name="pruneWhenAbsent">
    /// Whether a document with no embedding should drop the stored index row. True for writes that carry the
    /// whole document (insert, replace), where an empty embedding genuinely means "no vector". False for
    /// RFC 7396 merge writes, where it only means the patch didn't carry one. Mirrors the same flag on
    /// <see cref="SpatialUpsertAsync"/> and <c>prune</c> on <see cref="BlobSyncAsync"/>.
    /// </param>
    async Task VectorUpsertAsync<T>(DocumentStoreSession session, string tableName, string typeName, string id, T document, bool pruneWhenAbsent, CancellationToken ct) where T : class
    {
        if (!this.provider.SupportsVector) return;
        var mapping = this.options.ResolveVectorMapping(typeof(T));
        if (mapping == null) return;

        var vec = mapping.GetVector(document);
        if (vec.Length == 0)
        {
            // No embedding — explicit population only. On a write that carries the whole document that means
            // the vector was cleared, so drop any stale index row; on a merge it was merely not supplied.
            if (pruneWhenAbsent)
                await this.VectorDeleteAsync(session, typeof(T), tableName, typeName, id, ct).ConfigureAwait(false);
            return;
        }

        if (vec.Length != mapping.Dimensions)
            throw new ArgumentException(
                $"Vector for document '{id}' of type '{typeName}' has {vec.Length} elements; expected {mapping.Dimensions}.");

        var sql = this.provider.BuildVectorUpsertSql(tableName, typeName, mapping);
        if (sql == null) return;

        await using var cmd = session.CreateCommand();
        cmd.CommandText = sql;
        AddParameter(cmd, "@vecDocId", id);
        AddParameter(cmd, "@vecTypeName", typeName);
        AddParameter(cmd, "@embedding", this.provider.FormatVectorParameter(vec, mapping));
        this.Log(cmd.CommandText);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    async Task VectorDeleteAsync(DocumentStoreSession session, Type documentType, string tableName, string typeName, string id, CancellationToken ct)
    {
        if (!this.provider.SupportsVector) return;
        var mapping = this.options.ResolveVectorMapping(documentType);
        if (mapping == null) return;

        var sql = this.provider.BuildVectorDeleteSql(tableName, typeName);
        if (sql == null) return;

        await using var cmd = session.CreateCommand();
        cmd.CommandText = sql;
        AddParameter(cmd, "@vecDocId", id);
        AddParameter(cmd, "@vecTypeName", typeName);
        this.Log(cmd.CommandText);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    async Task VectorClearAsync(DocumentStoreSession session, Type documentType, string tableName, string typeName, CancellationToken ct)
    {
        if (!this.provider.SupportsVector) return;
        var mapping = this.options.ResolveVectorMapping(documentType);
        if (mapping == null) return;

        var sql = this.provider.BuildVectorClearSql(tableName, typeName);
        if (sql == null) return;

        await using var cmd = session.CreateCommand();
        cmd.CommandText = sql;
        AddParameter(cmd, "@vecTypeName", typeName);
        this.Log(cmd.CommandText);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <summary>Creates the vector sidecar tables of every vector-mapped type stored in <paramref name="tableName"/>.</summary>
    async Task CreateVectorTablesAsync(DocumentStoreSession session, string tableName, CancellationToken ct)
    {
        if (!this.provider.SupportsVector)
            return;

        var statements = this.options.Mappings.VectorMappings.Values
            .Select(mapping => (Mapping: mapping, TypeName: TypeNameResolver.Resolve(mapping.DocumentType, this.options.TypeNameResolution)))
            .Where(x => this.options.ResolveTableName(x.TypeName) == tableName)
            .Select(x => this.provider.BuildCreateVectorTablesSql(tableName, x.TypeName, x.Mapping))
            .OfType<string>();

        foreach (var sql in statements)
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql;
            this.Log(cmd.CommandText);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    // ── Scoped sidecar cleanup ─────────────────────────────────────────────
    // The by-type sidecar clears drop every row a type owns. A delete narrowed by a tenant, a query filter or a
    // WHERE clause would take the surviving documents' rows with them, so it captures the ids it removed and
    // purges exactly those instead.

    /// <summary>True when documents of the type carry spatial, vector or blob rows that a delete has to purge.</summary>
    internal bool HasSidecars(Type documentType)
        => (this.provider.SupportsSpatial && this.options.ResolveSpatialMapping(documentType) != null)
            || (this.provider.SupportsVector && this.options.ResolveVectorMapping(documentType) != null)
            || (this.provider.MaxBlobSize > 0 && this.HasBlobMappings(documentType));

    /// <summary>Drops every sidecar row of a type — only for a clear that deleted all of the type's documents.</summary>
    internal async Task ClearSidecarsAsync(DocumentStoreSession session, Type documentType, string tableName, string typeName, CancellationToken ct)
    {
        await this.SpatialClearAsync(session, documentType, tableName, typeName, ct).ConfigureAwait(false);
        await this.VectorClearAsync(session, documentType, tableName, typeName, ct).ConfigureAwait(false);
        await this.BlobClearAsync(session, documentType, tableName, typeName, ct).ConfigureAwait(false);
    }

    internal async Task DeleteSidecarsAsync(DocumentStoreSession session, Type documentType, string tableName, string typeName, string id, CancellationToken ct)
    {
        await this.BlobDeleteAllAsync(session, documentType, tableName, id, typeName, ct).ConfigureAwait(false);
        await this.SpatialDeleteAsync(session, documentType, tableName, id, typeName, ct).ConfigureAwait(false);
        await this.VectorDeleteAsync(session, documentType, tableName, typeName, id, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes the documents matching a predicate together with their sidecar rows, atomically: in a transaction
    /// of its own, or under a savepoint of the caller's. <paramref name="bindPredicate"/> binds every parameter
    /// the predicate uses onto the command and returns the predicate.
    /// </summary>
    internal async Task<int> DeleteWithSidecarsAsync(
        DocumentStoreSession session,
        Type documentType,
        string tableName,
        string typeName,
        Func<DbCommand, string> bindPredicate,
        CancellationToken ct)
    {
        var owned = session.Transaction == null
            ? await session.Connection.BeginTransactionAsync(ct).ConfigureAwait(false)
            : null;
        var transaction = owned ?? session.Transaction!;
        // Without savepoint support a failed cleanup still propagates, and the caller's unit rolls back as a whole.
        var savepoint = owned == null && transaction.SupportsSavepoints
            ? "docdb_del_" + Guid.NewGuid().ToString("N")[..16]
            : null;
        try
        {
            if (savepoint != null)
                await transaction.SaveAsync(savepoint, ct).ConfigureAwait(false);

            var scoped = new DocumentStoreSession(session.Connection, transaction);
            var ids = await this.DeleteCapturingIdsAsync(scoped, tableName, typeName, bindPredicate, ct).ConfigureAwait(false);
            foreach (var id in ids)
                await this.DeleteSidecarsAsync(scoped, documentType, tableName, typeName, id, ct).ConfigureAwait(false);

            if (owned != null)
                await owned.CommitAsync(ct).ConfigureAwait(false);
            else if (savepoint != null)
                await transaction.ReleaseAsync(savepoint, ct).ConfigureAwait(false);
            return ids.Count;
        }
        catch
        {
            if (owned != null)
                await owned.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            else if (savepoint != null)
                await transaction.RollbackAsync(savepoint, CancellationToken.None).ConfigureAwait(false);
            throw;
        }
        finally
        {
            if (owned != null)
                await owned.DisposeAsync().ConfigureAwait(false);
        }
    }

    async Task<List<string>> DeleteCapturingIdsAsync(
        DocumentStoreSession session, string tableName, string typeName, Func<DbCommand, string> bindPredicate, CancellationToken ct)
    {
        var ids = new List<string>();
        string? returning;
        await using (var cmd = session.CreateCommand())
        {
            var predicate = bindPredicate(cmd);
            // Without DELETE … RETURNING the ids are read first and exactly those rows deleted, so a row that
            // starts matching in between is left in place rather than deleted without its sidecars.
            returning = this.provider.BuildDeleteReturningIdsSql(tableName, predicate);
            cmd.CommandText = returning ?? $"SELECT Id FROM {Qt(tableName)} WHERE {predicate};";
            this.Log(cmd.CommandText);
            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
                ids.Add(reader.GetString(0));
        }
        if (returning == null && ids.Count > 0)
            await BatchDeleteByIdsCoreAsync(tableName, typeName, ids, session.CreateCommand, this.provider, this.logging, ct).ConfigureAwait(false);
        return ids;
    }

    /// <summary>
    /// Translates the type's global query filters into a WHERE fragment and binds its parameters onto
    /// <paramref name="cmd"/>; null when the type has none.
    /// </summary>
    string? BindGlobalFilters<T>(DbCommand cmd, JsonTypeInfo<T>? typeInfo) where T : class
    {
        var filters = this.options.ResolveQueryFilters(typeof(T));
        if (filters.Count == 0)
            return null;

        var info = this.FindTypeInfo(typeInfo)
            ?? throw new InvalidOperationException(
                $"Global query filters for '{typeof(T).Name}' require a JsonTypeInfo<{typeof(T).Name}>. " +
                "Configure a JsonSerializerContext via DocumentStoreOptions.JsonSerializerOptions, " +
                "or pass JsonTypeInfo<T> explicitly.");

        var predicates = filters.Select(f => (Expression<Func<T, bool>>)f.Predicate).ToList();
        var combined = DocumentQuery<T>.CombinePredicates(predicates);
        var (clause, parms) = JsonExpressionVisitor.Translate(combined, info, this.provider, spatialPaths: this.options.Mappings.SpatialJsonPathsFor(typeof(T)));
        foreach (var kv in parms)
            AddParameter(cmd, kv.Key, kv.Value);
        return clause;
    }

    /// <summary>The predicate a typed <c>Clear&lt;T&gt;</c> deletes by: type, tenant and global query filters.</summary>
    string BindClearPredicate<T>(DbCommand cmd) where T : class
    {
        AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
        this.AddTenantParam(cmd);
        var predicate = "TypeName = @typeName" + (GetTenantFilter() ?? "");
        return this.BindGlobalFilters<T>(cmd, null) is { } filter ? $"{predicate} AND ({filter})" : predicate;
    }

    // ── Write-interceptor helpers (thin delegators to the shared pipeline) ──
    // A single write with per-document interceptors runs as an implicit one-operation unit of work so its
    // ctx.Store is the transaction-bound TransactionalDocumentStore (uncommitted-row visibility, atomic
    // side-effects, and — critically — no shared-connection deadlock when a hook reads/writes through ctx.Store).
    // Lazy: false when nothing is registered (or suppressed), so the non-transactional fast path is untouched.
    bool RequiresImplicitUnit() => this.options.Interceptors.HasPerDoc && !DocumentOperationScope.Suppressed;

    DocumentWriteContext? NewWriteContext<T>(DocumentOperation op, string typeName, object? id, T? document, JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
    {
        var pipeline = this.options.Interceptors;
        if (!pipeline.HasPerDoc || DocumentOperationScope.Suppressed)
            return null;
        // Lazy serialize delegate so an interceptor can read the exact JSON about to be written
        // (ctx.GetJson()). FindTypeInfo runs only when GetJson() is called, keeping AOT/throw behaviour
        // identical to the real write path.
        Func<object, string>? factory = document == null
            ? null
            : doc => SerializeDocument((T)doc, FindTypeInfo(jsonTypeInfo), this.jsonOptions);
        // ctx.Store on the top-level store is the committed-state fallback (used by the JSON lane and any write
        // that isn't routed through the implicit one-op unit). Typed single writes with per-doc interceptors are
        // re-routed through RunUnitAsync, where ctx.Store becomes the transaction-bound TransactionalDocumentStore.
        return pipeline.NewWrite(op, typeName, id, document, this, DocumentOperationScope.CurrentServices, factory);
    }

    // Returns false when an interceptor cancelled the write: the caller skips its write entirely and reports
    // ctx.CancelResult (the interceptor performed a replacement write of its own).
    Task<bool> RunBeforeWriteAsync(DocumentWriteContext? ctx, CancellationToken ct)
        => this.options.Interceptors.BeforeWrite(ctx, ct);

    Task RunAfterWriteAsync(DocumentWriteContext? ctx, object? id, int? version, CancellationToken ct)
        => this.options.Interceptors.AfterWrite(ctx, id, version, ct);

    DocumentBulkContext? NewBulkContext<T>(DocumentOperation op, string typeName, string? whereClause, IReadOnlyList<(string Property, object? Value)>? assignments, IDocumentQuery<T>? sourceQuery = null) where T : class
    {
        var ctx = this.options.Interceptors.NewBulk(op, typeName, whereClause, assignments, sourceQuery);
        // Store lets a cancelling interceptor re-issue the write itself — the only handle it has for a Clear,
        // which has no source query.
        if (ctx != null)
            ctx.Store = this;
        return ctx;
    }

    // Returns false when an interceptor cancelled the set-based write; the caller reports ctx.CancelAffected.
    Task<bool> RunBeforeBulkAsync(DocumentBulkContext? ctx, CancellationToken ct)
        => this.options.Interceptors.BeforeBulk(ctx, ct);

    Task RunAfterBulkAsync(DocumentBulkContext? ctx, int affected, CancellationToken ct)
        => this.options.Interceptors.AfterBulk(ctx, affected, ct);

    /// <summary>
    /// Validates the vector field length up front so dimension errors surface before any
    /// connection / extension-load work runs. The actual sidecar write still happens inside
    /// <see cref="VectorUpsertAsync"/> and re-checks defensively.
    /// </summary>
    void ValidateVectorDimensions<T>(T document) where T : class
    {
        var mapping = this.options.ResolveVectorMapping(typeof(T));
        if (mapping == null) return;
        var vec = mapping.GetVector(document!);
        if (vec.Length == 0) return; // unset is fine
        if (vec.Length != mapping.Dimensions)
            throw new ArgumentException(
                $"Vector for type '{typeof(T).Name}' has {vec.Length} elements; mapping expects {mapping.Dimensions}.",
                nameof(document));
    }

    // ── Query<T>() entry point ──────────────────────────────────────────

    public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
    {
        return new DocumentQuery<T>(this, FindTypeInfo(jsonTypeInfo));
    }

    // ── CRUD ────────────────────────────────────────────────────────────

    public Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("insert", typeof(T).Name, () => this.InsertImpl(document, jsonTypeInfo, cancellationToken));

    async Task InsertImpl<T>(T document, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        if (this.RequiresImplicitUnit())
        {
            await ((IUnitOfWorkEngine)this).RunUnitAsync((s, ct) => s.Insert(document, jsonTypeInfo, ct), cancellationToken).ConfigureAwait(false);
            return;
        }
        var typeNameForCtx = this.ResolveTypeName<T>();
        var ctx = this.NewWriteContext(DocumentOperation.Insert, typeNameForCtx, null, document, jsonTypeInfo);
        if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
            return;
        if (ctx?.Document is T mutated)
            document = mutated;
        this.ValidateVectorDimensions(document);
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var tableName = this.ResolveTableName<T>();
        var versionMapping = this.ResolveVersionMapping<T>();
        var insertedId = "";
        var capturedDoc = document;
        await this.ExecuteWriteAsync(tableName, typeof(T), async session =>
        {
            var typeName2 = this.ResolveTypeName<T>();
            var isDefaultId = accessor.IsDefaultId(capturedDoc);
            // Auto-generated int/long ids come from SELECT MAX(Id)+1, which races on pooled providers (two
            // concurrent inserts pick the same id). Retry on a duplicate-key collision: regenerating re-reads
            // MAX over the now-committed conflicting row and yields a fresh id. Guid/custom ids never collide,
            // and a user-supplied duplicate must surface, not silently mutate — so only auto-gen int/long retry.
            var autoGenNumeric = isDefaultId && accessor.Kind is IdKind.Int or IdKind.Long;
            string id;
            if (isDefaultId)
            {
                if (accessor.Kind == IdKind.Custom)
                    id = accessor.GenerateOrThrow();
                else if (accessor.Kind == IdKind.String)
                    throw new InvalidOperationException(
                        $"Insert requires a non-empty string Id on '{typeof(T).Name}'. " +
                        "String Id properties are not auto-generated during Insert.");
                else
                    id = await this.GenerateIdAsync(session, accessor.Kind, tableName, typeName2, cancellationToken).ConfigureAwait(false);
                accessor.SetId(capturedDoc, id);
            }
            else
            {
                id = accessor.GetIdAsString(capturedDoc);
            }
            // Stamp blob keys/lengths/hashes before serializing — the metadata persisted in the document body
            // has to describe the rows BlobSyncAsync is about to write.
            var preparedBlobs = this.PrepareBlobs(typeof(T), capturedDoc);
            // Retrying needs the failed INSERT undone without losing the transaction around it (sidecar and history
            // writes share one): a savepoint does that, and without one — or on an engine that aborts the whole
            // transaction on error — there is nothing to retry into, so the collision surfaces.
            var canRetry = autoGenNumeric && (session.Transaction == null || session.Transaction.SupportsSavepoints);
            var attempt = 0;
            var inserted = false;
            while (!inserted)
            {
                versionMapping?.SetVersion(capturedDoc, 1);
                var jsonAttempt = SerializeDocument(capturedDoc, typeInfo, this.jsonOptions);
                var savepoint = canRetry && session.Transaction != null
                    ? "docdb_id_" + Guid.NewGuid().ToString("N")[..16]
                    : null;
                if (savepoint != null)
                    await session.Transaction!.SaveAsync(savepoint, cancellationToken).ConfigureAwait(false);
                try
                {
                    var written = await this.InsertCoreAsync(session, tableName, id, typeName2, jsonAttempt, cancellationToken).ConfigureAwait(false);
                    if (savepoint != null)
                        await session.Transaction!.ReleaseAsync(savepoint, cancellationToken).ConfigureAwait(false);
                    this.StampWritten(capturedDoc, typeInfo, written, inserted: true);
                    inserted = true;
                }
                // Only the primary key colliding means the generated id was taken; a unique index violation
                // (UniqueConstraintException) is the caller's conflict and must surface on the first attempt.
                catch (InvalidOperationException ex) when (ex is not UniqueConstraintException && ex.InnerException != null && canRetry && ++attempt < 10_000)
                {
                    if (savepoint != null)
                        await session.Transaction!.RollbackAsync(savepoint, CancellationToken.None).ConfigureAwait(false);
                    // MAX(Id)+1 races on pooled providers. Linear-probe the next id: under contention each
                    // concurrent insert walks up to a distinct free slot, which converges far more reliably
                    // than re-running MAX (which would just re-collide with the same peers).
                    id = (long.Parse(id, CultureInfo.InvariantCulture) + 1).ToString(CultureInfo.InvariantCulture);
                    accessor.SetId(capturedDoc, id);
                }
            }
            var json = SerializeDocument(capturedDoc, typeInfo, this.jsonOptions);
            await this.BlobSyncAsync(session, typeof(T), tableName, id, typeName2, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
            await this.SpatialUpsertAsync(session, tableName, id, typeName2, capturedDoc, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.VectorUpsertAsync(session, tableName, typeName2, id, capturedDoc, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.AppendHistoryAsync(session, typeof(T), tableName, id, typeName2, TemporalOperation.Inserted, json, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(capturedDoc) ?? 1, cancellationToken).ConfigureAwait(false);
            insertedId = id;
        }, cancellationToken).ConfigureAwait(false);
        this.PublishChange(DocumentChangeType.Inserted, insertedId, document);
    }

    public Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("batch_insert", typeof(T).Name, () => this.BatchInsertImpl(documents, jsonTypeInfo, cancellationToken), r => r);

    async Task<int> BatchInsertImpl<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var versionMapping = this.ResolveVersionMapping<T>();
        // Materialize so we can replay the inserted documents to observers after commit.
        var docList = documents as IReadOnlyList<T> ?? documents.ToList();

        if (docList.Count == 0)
            return 0;

        // Types that need tenant scoping / a version column / spatial|vector|temporal sidecars / global query
        // filters / per-doc interceptors are NOT eligible for the fast multi-row insert (which has none of that
        // plumbing) — they fall back to a per-document loop reusing the single-doc Insert, which handles tenant
        // injection, spatial + vector sidecars, temporal history, filters, interceptors and auto-embed, all in
        // one transaction. Historically BatchInsert skipped the tenant column and the spatial sidecar entirely.
        if (!IsBatchFastEligible(this.options, typeof(T)))
        {
            await ((IUnitOfWorkEngine)this).RunUnitAsync(async (tx, ct) =>
            {
                foreach (var document in docList)
                    await tx.Insert(document, typeInfo, ct).ConfigureAwait(false);
            }, cancellationToken).ConfigureAwait(false);
            return docList.Count;
        }

        // Fast eligible path: no interceptors/sidecars (auto-embed types carry a vector mapping and so are never
        // fast-eligible — they take the per-document loop above, where their interceptor fires per doc).
        foreach (var doc in docList)
            this.ValidateVectorDimensions(doc);

        List<DocumentWriteContext>? ctxs = null;
        var count = await this.ExecuteAsync(tableName, async session =>
        {
            await using var transaction = await session.Connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                DbCommand txCreateCommand() { var c = session.Connection.CreateCommand(); c.Transaction = transaction; return c; }
                var inserted = await BatchInsertCoreAsync(
                    tableName, typeName, docList, accessor, typeInfo,
                    this.jsonOptions, this.logging, this.provider,
                    txCreateCommand,
                    (kind, tbl, tn, ct) => GenerateIdCoreAsync(kind, tbl, tn, txCreateCommand, this.provider, this.logging, ct),
                    versionMapping,
                    this.options.Mappings.ResolveUniqueIndexes(typeof(T)),
                    cancellationToken
                ).ConfigureAwait(false);

                // Vector sidecar inserts — once per doc inside the same txn so a vector write
                // failure rolls the whole batch back.
                if (this.provider.SupportsVector && this.options.ResolveVectorMapping(typeof(T)) != null)
                {
                    var txSession = new DocumentStoreSession(session.Connection, transaction);
                    foreach (var doc in docList)
                    {
                        var id = accessor.GetIdAsString(doc);
                        await this.VectorUpsertAsync(txSession, tableName, typeName, id, doc, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
                    }
                }

                // Temporal history — one Inserted version per doc inside the same txn. The post-image
                // is read back from the freshly inserted rows.
                var temporalMapping = this.options.ResolveTemporalMapping(typeof(T));
                if (temporalMapping != null && this.provider.SupportsTemporal)
                {
                    foreach (var doc in docList)
                    {
                        var id = accessor.GetIdAsString(doc);
                        await AppendHistoryCoreAsync(txCreateCommand, this.provider, temporalMapping, tableName, id, typeName, TemporalOperation.Inserted, null, this.logging, cancellationToken).ConfigureAwait(false);
                    }
                }

                // Per-doc AfterWrite — inside the txn, with generated ids populated.
                if (ctxs != null)
                {
                    for (var i = 0; i < docList.Count; i++)
                    {
                        var doc = docList[i];
                        await this.RunAfterWriteAsync(ctxs[i], accessor.GetIdAsString(doc), versionMapping?.GetVersion(doc) ?? 1, cancellationToken).ConfigureAwait(false);
                    }
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return inserted;
            }
            catch
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }, cancellationToken).ConfigureAwait(false);

        if (count > 0 && this.broadcaster.HasSubscribers<T>())
        {
            foreach (var document in docList)
                this.broadcaster.Publish(new DocumentChange<T>
                {
                    ChangeType = DocumentChangeType.Inserted,
                    Id = accessor.GetIdAsString(document),
                    Document = document
                });
        }
        return count;
    }

    public Task Update<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("update", typeof(T).Name, () => this.UpdateImpl(document, jsonTypeInfo, cancellationToken));

    async Task UpdateImpl<T>(T document, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        if (this.RequiresImplicitUnit())
        {
            await ((IUnitOfWorkEngine)this).RunUnitAsync((s, ct) => s.Update(document, jsonTypeInfo, ct), cancellationToken).ConfigureAwait(false);
            return;
        }
        var typeNameForCtx = this.ResolveTypeName<T>();
        var ctx = this.NewWriteContext(DocumentOperation.Update, typeNameForCtx, null, document, jsonTypeInfo);
        if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
            return;
        if (ctx?.Document is T mutated)
            document = mutated;
        this.ValidateVectorDimensions(document);
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var tableName = this.ResolveTableName<T>();
        var versionMapping = this.ResolveVersionMapping<T>();
        var updatedId = "";
        var capturedDoc = document;
        await this.ExecuteWriteAsync(tableName, typeof(T), async session =>
        {
            if (accessor.IsDefaultId(capturedDoc))
                throw new InvalidOperationException(
                    $"Update requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling Update.");

            var id = accessor.GetIdAsString(capturedDoc);
            var typeName = this.ResolveTypeName<T>();

            int? expectedVersion = null;
            if (versionMapping != null)
            {
                expectedVersion = versionMapping.GetVersion(capturedDoc);
                versionMapping.SetVersion(capturedDoc, expectedVersion.Value + 1);
            }

            var preparedBlobs = this.PrepareBlobs(typeof(T), capturedDoc);
            var json = SerializeDocument(capturedDoc, typeInfo, this.jsonOptions);
            try
            {
                var written = await this.UpdateCoreAsync(session, tableName, id, typeName, json, expectedVersion, versionMapping?.JsonPath, cmd => this.AppendGlobalFilters(cmd, typeInfo), cancellationToken).ConfigureAwait(false);
                this.StampWritten(capturedDoc, typeInfo, written, inserted: false);
            }
            catch (ConcurrencyException)
            {
                // The CAS failed — restore the caller's in-memory version so a naive retry with the same object
                // doesn't send a doubly-bumped version (and so the object isn't left inconsistent with storage).
                if (versionMapping != null && expectedVersion != null)
                    versionMapping.SetVersion(capturedDoc, expectedVersion.Value);
                throw;
            }
            await this.BlobSyncAsync(session, typeof(T), tableName, id, typeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
            await this.SpatialUpsertAsync(session, tableName, id, typeName, capturedDoc, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.VectorUpsertAsync(session, tableName, typeName, id, capturedDoc, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.AppendHistoryAsync(session, typeof(T), tableName, id, typeName, TemporalOperation.Updated, json, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(capturedDoc), cancellationToken).ConfigureAwait(false);
            updatedId = id;
        }, cancellationToken).ConfigureAwait(false);
        this.PublishChange(DocumentChangeType.Updated, updatedId, document);
    }

    public Task Upsert<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("upsert", typeof(T).Name, () => this.UpsertImpl(patch, jsonTypeInfo, cancellationToken));

    async Task UpsertImpl<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        if (this.RequiresImplicitUnit())
        {
            await ((IUnitOfWorkEngine)this).RunUnitAsync((s, ct) => s.Upsert(patch, jsonTypeInfo, ct), cancellationToken).ConfigureAwait(false);
            return;
        }
        var typeNameForCtx = this.ResolveTypeName<T>();
        var ctx = this.NewWriteContext(DocumentOperation.Upsert, typeNameForCtx, null, patch, jsonTypeInfo);
        if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
            return;
        if (ctx?.Document is T mutated)
            patch = mutated;
        this.ValidateVectorDimensions(patch);
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var tableName = this.ResolveTableName<T>();
        var versionMapping = this.ResolveVersionMapping<T>();
        var upsertedId = "";
        var capturedPatch = patch;
        await this.ExecuteWriteAsync(tableName, typeof(T), async session =>
        {
            if (accessor.IsDefaultId(capturedPatch))
                throw new InvalidOperationException(
                    $"Upsert requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling Upsert.");

            var id = accessor.GetIdAsString(capturedPatch);
            var typeName = this.ResolveTypeName<T>();

            int? expectedVersion = null;
            if (versionMapping != null)
            {
                expectedVersion = versionMapping.GetVersion(capturedPatch);
                if (expectedVersion > 0)
                    versionMapping.SetVersion(capturedPatch, expectedVersion.Value + 1);
                else
                    versionMapping.SetVersion(capturedPatch, 1);
            }

            var preparedBlobs = this.PrepareBlobs(typeof(T), capturedPatch);
            var json = this.StripUnsetVector<T>(SerializeDocument(capturedPatch, typeInfo, this.jsonOptions));
            var written = await this.UpsertMergeCoreAsync(session, tableName, id, typeName, json, expectedVersion > 0 ? expectedVersion : null, versionMapping?.JsonPath, cancellationToken).ConfigureAwait(false);
            this.StampWritten(capturedPatch, typeInfo, written, inserted: false);
            // Upsert is a merge, so blobs absent from the patch stay put — prune would delete rows the merged
            // document still references.
            await this.BlobSyncAsync(session, typeof(T), tableName, id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
            await this.SpatialUpsertAsync(session, tableName, id, typeName, capturedPatch, pruneWhenAbsent: false, cancellationToken).ConfigureAwait(false);
            await this.VectorUpsertAsync(session, tableName, typeName, id, capturedPatch, pruneWhenAbsent: false, cancellationToken).ConfigureAwait(false);
            // Upsert merges (RFC 7396); read back the post-merge document for the history snapshot.
            await this.AppendHistoryAsync(session, typeof(T), tableName, id, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(capturedPatch), cancellationToken).ConfigureAwait(false);
            upsertedId = id;
        }, cancellationToken).ConfigureAwait(false);
        this.PublishChange(DocumentChangeType.Updated, upsertedId, patch);
    }

    public async Task Update<T>(T document, bool patch, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        if (!patch)
        {
            // Full-document replace — the existing, optimized single-statement path.
            await this.Update(document, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (this.RequiresImplicitUnit())
        {
            await ((IUnitOfWorkEngine)this).RunUnitAsync((s, ct) => ((TransactionalDocumentStore)s).UpdateMerge(document, jsonTypeInfo, ct), cancellationToken).ConfigureAwait(false);
            return;
        }

        // patch: true → RFC 7396 deep-merge into the existing document (the row must already exist).
        var typeNameForCtx = this.ResolveTypeName<T>();
        var ctx = this.NewWriteContext(DocumentOperation.Update, typeNameForCtx, null, document, jsonTypeInfo);
        if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
            return;
        if (ctx?.Document is T mutated)
            document = mutated;
        this.ValidateVectorDimensions(document);
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var tableName = this.ResolveTableName<T>();
        var versionMapping = this.ResolveVersionMapping<T>();
        var updatedId = "";
        var capturedDoc = document;
        await this.ExecuteWriteAsync(tableName, typeof(T), async session =>
        {
            if (accessor.IsDefaultId(capturedDoc))
                throw new InvalidOperationException(
                    $"Update requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling Update.");

            var id = accessor.GetIdAsString(capturedDoc);
            var typeName = this.ResolveTypeName<T>();

            int? expectedVersion = null;
            if (versionMapping != null)
            {
                // Explicit optimistic concurrency (a loaded doc carries version > 0): CAS on it and bump.
                // A partial patch leaves the version unset (0) — don't CAS, and (below) don't let the patch's
                // 0 clobber the stored version through the merge.
                expectedVersion = versionMapping.GetVersion(capturedDoc);
                if (expectedVersion > 0)
                    versionMapping.SetVersion(capturedDoc, expectedVersion.Value + 1);
            }

            // Stamp blob keys/lengths before serializing — the metadata in the body has to describe the rows
            // BlobSyncAsync is about to write.
            var preparedBlobs = this.PrepareBlobs(typeof(T), capturedDoc);
            var json = this.StripUnsetVector<T>(SerializeDocument(capturedDoc, typeInfo, this.jsonOptions));
            if (versionMapping != null && !(expectedVersion > 0))
                json = RemoveJsonProperty(json, versionMapping.JsonPath);
            var written = await this.MergeOrReplaceCoreAsync(session, tableName, id, typeName, json, expectedVersion > 0 ? expectedVersion : null, versionMapping?.JsonPath, merge: true, insertIfMissing: false, cancellationToken).ConfigureAwait(false);
            this.StampWritten(capturedDoc, typeInfo, written, inserted: false);
            // Merge, so blobs absent from the patch stay put — prune would delete rows the merged document
            // still references.
            await this.BlobSyncAsync(session, typeof(T), tableName, id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
            await this.SpatialUpsertAsync(session, tableName, id, typeName, capturedDoc, pruneWhenAbsent: false, cancellationToken).ConfigureAwait(false);
            await this.VectorUpsertAsync(session, tableName, typeName, id, capturedDoc, pruneWhenAbsent: false, cancellationToken).ConfigureAwait(false);
            // Merge changed the row; read back the post-merge document for the history snapshot.
            await this.AppendHistoryAsync(session, typeof(T), tableName, id, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(capturedDoc), cancellationToken).ConfigureAwait(false);
            updatedId = id;
        }, cancellationToken).ConfigureAwait(false);
        this.PublishChange(DocumentChangeType.Updated, updatedId, document);
    }

    public async Task Upsert<T>(T patch, bool patchIfUpdate, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        if (patchIfUpdate)
        {
            // RFC 7396 merge-on-update — the existing default behavior.
            await this.Upsert(patch, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (this.RequiresImplicitUnit())
        {
            await ((IUnitOfWorkEngine)this).RunUnitAsync((s, ct) => ((TransactionalDocumentStore)s).UpsertReplace(patch, jsonTypeInfo, ct), cancellationToken).ConfigureAwait(false);
            return;
        }

        // patchIfUpdate: false → replace the document body wholesale if it exists, insert-as-is otherwise.
        var typeNameForCtx = this.ResolveTypeName<T>();
        var ctx = this.NewWriteContext(DocumentOperation.Upsert, typeNameForCtx, null, patch, jsonTypeInfo);
        if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
            return;
        if (ctx?.Document is T mutated)
            patch = mutated;
        this.ValidateVectorDimensions(patch);
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var tableName = this.ResolveTableName<T>();
        var versionMapping = this.ResolveVersionMapping<T>();
        var upsertedId = "";
        var capturedPatch = patch;
        await this.ExecuteWriteAsync(tableName, typeof(T), async session =>
        {
            if (accessor.IsDefaultId(capturedPatch))
                throw new InvalidOperationException(
                    $"Upsert requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling Upsert.");

            var id = accessor.GetIdAsString(capturedPatch);
            var typeName = this.ResolveTypeName<T>();

            int? expectedVersion = null;
            if (versionMapping != null)
            {
                expectedVersion = versionMapping.GetVersion(capturedPatch);
                if (expectedVersion > 0)
                    versionMapping.SetVersion(capturedPatch, expectedVersion.Value + 1);
                else
                    versionMapping.SetVersion(capturedPatch, 1);
            }

            var preparedBlobs = this.PrepareBlobs(typeof(T), capturedPatch);
            var json = SerializeDocument(capturedPatch, typeInfo, this.jsonOptions);
            var written = await this.MergeOrReplaceCoreAsync(session, tableName, id, typeName, json, expectedVersion > 0 ? expectedVersion : null, versionMapping?.JsonPath, merge: false, insertIfMissing: true, cancellationToken).ConfigureAwait(false);
            this.StampWritten(capturedPatch, typeInfo, written, inserted: false);
            // Replace wrote the body wholesale, so it is authoritative: drop sidecar rows it no longer claims.
            await this.BlobSyncAsync(session, typeof(T), tableName, id, typeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
            await this.SpatialUpsertAsync(session, tableName, id, typeName, capturedPatch, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.VectorUpsertAsync(session, tableName, typeName, id, capturedPatch, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            // Replace wrote the body verbatim; snapshot that exact json.
            await this.AppendHistoryAsync(session, typeof(T), tableName, id, typeName, TemporalOperation.Updated, json, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(capturedPatch), cancellationToken).ConfigureAwait(false);
            upsertedId = id;
        }, cancellationToken).ConfigureAwait(false);
        this.PublishChange(DocumentChangeType.Updated, upsertedId, patch);
    }

    public async Task<int> BatchUpsert<T>(IEnumerable<T> patches, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var list = patches as IReadOnlyList<T> ?? patches.ToList();
        if (list.Count == 0)
            return 0;

        if (this.provider.SupportsBatchUpsert && IsBatchFastEligible(this.options, typeof(T)))
        {
            foreach (var patch in list)
                if (accessor.IsDefaultId(patch))
                    throw new InvalidOperationException(
                        $"Upsert requires a non-default Id on the document. " +
                        $"Set the Id property on '{typeof(T).Name}' before calling BatchUpsert.");

            await this.ExecuteAsync(tableName, async session =>
            {
                await using var transaction = await session.Connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    DbCommand txCreateCommand() { var c = session.Connection.CreateCommand(); c.Transaction = transaction; return c; }
                    await BatchUpsertFastCoreAsync(tableName, typeName, list, accessor, typeInfo, this.jsonOptions, this.logging, this.provider, txCreateCommand, cancellationToken).ConfigureAwait(false);
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
            }, cancellationToken).ConfigureAwait(false);

            foreach (var patch in list)
                this.PublishChange(DocumentChangeType.Updated, accessor.GetIdAsString(patch), patch);
            return list.Count;
        }

        // Fallback: atomic per-document loop reusing the single-doc Upsert (version / sidecar / tenant /
        // filters / interceptors all handled there). One transaction → all-or-nothing.
        await ((IUnitOfWorkEngine)this).RunUnitAsync(async (tx, ct) =>
        {
            foreach (var patch in list)
                await tx.Upsert(patch, typeInfo, ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
        return list.Count;
    }

    public async Task<int> BatchUpdate<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var list = documents as IReadOnlyList<T> ?? documents.ToList();
        if (list.Count == 0)
            return 0;

        // Heterogeneous-value updates have no clean multi-row form; loop the single-doc Update inside one
        // transaction (round-trip + commit batching, all-or-nothing on a missing row or version conflict).
        await ((IUnitOfWorkEngine)this).RunUnitAsync(async (tx, ct) =>
        {
            foreach (var document in list)
                await tx.Update(document, typeInfo, ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
        return list.Count;
    }

    public async Task<int> BatchRemove<T>(IEnumerable<object> ids, CancellationToken cancellationToken = default) where T : class
    {
        var accessor = this.idCache.GetOrCreate<T>(null);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var idList = ids as IReadOnlyList<object> ?? ids.ToList();
        if (idList.Count == 0)
            return 0;

        if (IsBatchFastEligible(this.options, typeof(T)))
        {
            var resolved = new List<string>(idList.Count);
            foreach (var id in idList)
                resolved.Add(accessor.ResolveId(id));

            var deleted = await this.ExecuteAsync(tableName, async session =>
            {
                await using var transaction = await session.Connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    DbCommand txCreateCommand() { var c = session.Connection.CreateCommand(); c.Transaction = transaction; return c; }
                    var n = await BatchDeleteByIdsCoreAsync(tableName, typeName, resolved, txCreateCommand, this.provider, this.logging, cancellationToken).ConfigureAwait(false);
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return n;
                }
                catch
                {
                    await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
            }, cancellationToken).ConfigureAwait(false);

            // A bulk delete can't report which specific ids matched; publish Removed for every requested id.
            if (deleted > 0)
                foreach (var id in resolved)
                    this.PublishChange<T>(DocumentChangeType.Removed, id, null);
            return deleted;
        }

        // Fallback: atomic per-id loop reusing the single-doc Remove (sidecar cleanup / history / filters).
        var removed = 0;
        await ((IUnitOfWorkEngine)this).RunUnitAsync(async (tx, ct) =>
        {
            foreach (var id in idList)
                if (await tx.Remove<T>(id, ct).ConfigureAwait(false))
                    removed++;
        }, cancellationToken).ConfigureAwait(false);
        return removed;
    }

    public async Task<bool> SetProperty<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        if (this.PropertyWriteNeedsDocument(typeof(T)))
        {
            var changed = false;
            await ((IUnitOfWorkEngine)this).RunUnitAsync(async (s, ct) => changed = await s.SetProperty(id, property, value, jsonTypeInfo, ct).ConfigureAwait(false), cancellationToken).ConfigureAwait(false);
            return changed;
        }

        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var updated = await this.ExecuteWriteAsync(tableName, typeof(T), async session =>
        {
            var ok = await this.SetPropertyCoreAsync(session, tableName, resolvedId, typeName, jsonPath, value, cmd => this.AppendGlobalFilters(cmd, typeInfo), cancellationToken).ConfigureAwait(false);
            if (ok)
                await this.AppendHistoryAsync(session, typeof(T), tableName, resolvedId, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
            return ok;
        }, cancellationToken).ConfigureAwait(false);
        if (updated)
            this.PublishChange<T>(DocumentChangeType.Updated, resolvedId, null);
        return updated;
    }

    public async Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        if (this.PropertyWriteNeedsDocument(typeof(T)))
        {
            var changed = false;
            await ((IUnitOfWorkEngine)this).RunUnitAsync(async (s, ct) => changed = await s.RemoveProperty(id, property, jsonTypeInfo, ct).ConfigureAwait(false), cancellationToken).ConfigureAwait(false);
            return changed;
        }

        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var updated = await this.ExecuteWriteAsync(tableName, typeof(T), async session =>
        {
            var ok = await this.RemovePropertyCoreAsync(session, tableName, resolvedId, typeName, jsonPath, cmd => this.AppendGlobalFilters(cmd, typeInfo), cancellationToken).ConfigureAwait(false);
            if (ok)
                await this.AppendHistoryAsync(session, typeof(T), tableName, resolvedId, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
            return ok;
        }, cancellationToken).ConfigureAwait(false);
        if (updated)
            this.PublishChange<T>(DocumentChangeType.Updated, resolvedId, null);
        return updated;
    }

    /// <summary>
    /// True when a property-level write has to go through the whole document rather than a single in-place JSON
    /// statement: a spatial or vector sidecar derived from the body, or per-document interceptors that expect an
    /// ordinary Update. Such writes read the document under a row lock, change the property and save it with Update —
    /// inside a unit of work so the read and the write are atomic (Update also bumps a mapped version there).
    /// A version mapping alone does not: the in-place write neither checks nor bumps the version, as on every other
    /// provider — Orleans' membership heartbeat relies on SetProperty leaving the row's etag alone.
    /// </summary>
    internal bool PropertyWriteNeedsDocument(Type documentType)
        => (this.provider.SupportsSpatial && this.options.ResolveSpatialMapping(documentType) != null)
            || (this.provider.SupportsVector && this.options.ResolveVectorMapping(documentType) != null)
            || this.RequiresImplicitUnit();

    /// <summary>Applies a SetProperty (<paramref name="remove"/> false) or RemoveProperty to a serialized document.</summary>
    static string ApplyPropertyWrite(string json, string jsonPath, bool remove, object? value, JsonSerializerOptions options)
    {
        if (JsonNode.Parse(json) is not JsonObject root)
            return json;

        var segments = jsonPath.Split('.');
        var cursor = root;
        for (var i = 0; i < segments.Length - 1 && cursor != null; i++)
        {
            var next = cursor[segments[i]] as JsonObject;
            if (next == null && !remove)
            {
                next = new JsonObject();
                cursor[segments[i]] = next;
            }
            cursor = next;
        }

        if (cursor != null)
        {
            if (remove)
                cursor.Remove(segments[^1]);
            else
                cursor[segments[^1]] = ToPropertyNode(NormalizeUpdateValue(value, options), options);
        }
        return root.ToJsonString();
    }

    // The value as the document's serializer writes it — complex values (a GeoPoint, a nested object) included —
    // falling back to the scalar literal form when the options carry no metadata for the type.
    static JsonNode? ToPropertyNode(object? value, JsonSerializerOptions options)
    {
        if (value != null && options.TryGetTypeInfo(value.GetType(), out var info))
            return JsonSerializer.SerializeToNode(value, info);
        return JsonNode.Parse(ToJsonLiteral(value));
    }

    public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("get", typeof(T).Name, () => this.GetImpl(id, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    Task<T?> GetImpl<T>(object id, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var tableName = this.ResolveTableName<T>();
        var metadata = this.MetadataFor(typeInfo);
        return this.ExecuteReadAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            var sql = $"SELECT {MetadataSupport.SelectColumns(metadata)} FROM {Qt(tableName)} WHERE Id = @id AND TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            this.AppendGlobalFilters(cmd, typeInfo);

            this.Log(cmd.CommandText);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) && !reader.IsDBNull(0)
                ? this.MaterializeRow(reader, typeInfo, metadata)
                : null;
        }, cancellationToken);
    }

    public Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var tableName = this.ResolveTableName<T>();
        return this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            var sql = $"SELECT Data FROM {Qt(tableName)} WHERE Id = @id AND TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            this.AppendGlobalFilters(cmd, typeInfo);

            this.Log(cmd.CommandText);
            var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is not string originalJson)
                return null;

            var modifiedJson = SerializeDocument(modified, typeInfo, this.jsonOptions);
            return JsonDiff.CreatePatch<T>(originalJson, modifiedJson, this.jsonOptions);
        }, cancellationToken);
    }

    // ── String-based query ──────────────────────────────────────────────

    public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("query", typeof(T).Name, () => this.QueryImpl(whereClause, jsonTypeInfo, parameters, cancellationToken), r => r.Count);

    Task<IReadOnlyList<T>> QueryImpl<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo, object? parameters, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var tableName = this.ResolveTableName<T>();
        var metadata = this.MetadataFor(typeInfo);
        return this.ExecuteReadAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            var sql = $"SELECT {MetadataSupport.SelectColumns(metadata)} FROM {Qt(tableName)} WHERE TypeName = @typeName{GetTenantFilter() ?? ""} AND ({whereClause})";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            BindParameters(cmd, parameters);
            this.AppendGlobalFilters(cmd, typeInfo);

            this.Log(cmd.CommandText);
            return await ReadRowListAsync<T>(cmd, reader => this.MaterializeRow(reader, typeInfo, metadata)!, cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    // ── String-based streaming ──────────────────────────────────────────

    IAsyncEnumerable<T> ReadStreamAsync<T>(
        string tableName,
        Action<DbCommand> configureCommand,
        Func<string, T> deserialize,
        CancellationToken ct = default)
        => this.ReadRowsAsync(tableName, configureCommand, reader => deserialize(reader.GetString(0)), ct);

    async IAsyncEnumerable<T> ReadRowsAsync<T>(
        string tableName,
        Action<DbCommand> configureCommand,
        Func<DbDataReader, T> read,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        if (await this.ReadLaneReadyAsync(tableName, ct).ConfigureAwait(false))
        {
            var laneReader = await this.RentReaderAsync(ct).ConfigureAwait(false);
            try
            {
                await using var laneCmd = new DocumentStoreSession(laneReader).CreateCommand();
                configureCommand(laneCmd);
                this.Log(laneCmd.CommandText);
                await using var rows = await laneCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await rows.ReadAsync(ct).ConfigureAwait(false))
                    yield return read(rows);
            }
            finally
            {
                this.ReturnReader(laneReader);
            }
        }
        else if (this.sharedMode)
        {
            await this.sharedSemaphore!.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await this.EnsureSharedConnectionInitializedAsync(ct).ConfigureAwait(false);
                var session = new DocumentStoreSession(this.sharedConnection!);
                await this.EnsureTableInitializedAsync(session, tableName, ct).ConfigureAwait(false);

                await using var cmd = session.CreateCommand();
                configureCommand(cmd);
                this.Log(cmd.CommandText);
                await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    yield return read(reader);
            }
            finally
            {
                this.sharedSemaphore.Release();
            }
        }
        else
        {
            await using var conn = this.provider.CreateConnection();
            await conn.OpenAsync(ct).ConfigureAwait(false);
            await this.provider.InitializeConnectionAsync(conn, ct).ConfigureAwait(false);
            var session = new DocumentStoreSession(conn);
            await this.EnsureTableInitializedAsync(session, tableName, ct).ConfigureAwait(false);

            await using var cmd = session.CreateCommand();
            configureCommand(cmd);
            this.Log(cmd.CommandText);
            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
                yield return read(reader);
        }
    }

    public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.TrackStream("query_stream", typeof(T).Name, this.QueryStreamImpl(whereClause, jsonTypeInfo, parameters, cancellationToken), cancellationToken);

    IAsyncEnumerable<T> QueryStreamImpl<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo, object? parameters, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var typeName = this.ResolveTypeName<T>();
        var tableName = this.ResolveTableName<T>();
        var metadata = this.MetadataFor(typeInfo);
        return this.ReadRowsAsync<T>(
            tableName,
            cmd =>
            {
                var sql = $"SELECT {MetadataSupport.SelectColumns(metadata)} FROM {Qt(tableName)} WHERE TypeName = @typeName{GetTenantFilter() ?? ""} AND ({whereClause})";
                cmd.CommandText = sql + ";";
                AddParameter(cmd, "@typeName", typeName);
                this.AddTenantParam(cmd);
                BindParameters(cmd, parameters);
                this.AppendGlobalFilters(cmd, typeInfo);
            },
            reader => this.MaterializeRow(reader, typeInfo, metadata)!,
            cancellationToken);
    }

    // ── Count / Remove / Clear ──────────────────────────────────────────

    public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("count", typeof(T).Name, () => this.CountImpl<T>(whereClause, parameters, cancellationToken), r => r);

    Task<int> CountImpl<T>(string? whereClause, object? parameters, CancellationToken cancellationToken) where T : class
    {
        var tableName = this.ResolveTableName<T>();
        return this.ExecuteReadAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            var sql = $"SELECT COUNT(*) FROM {Qt(tableName)} WHERE TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            if (!string.IsNullOrWhiteSpace(whereClause))
                sql += $" AND ({whereClause})";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            BindParameters(cmd, parameters);
            this.AppendGlobalFilters<T>(cmd, null);

            this.Log(cmd.CommandText);
            var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return Convert.ToInt32(result);
        }, cancellationToken);
    }

    public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("remove", typeof(T).Name, () => this.RemoveImpl<T>(id, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemoveImpl<T>(object id, CancellationToken cancellationToken) where T : class
    {
        if (this.RequiresImplicitUnit())
        {
            var deleted = false;
            await ((IUnitOfWorkEngine)this).RunUnitAsync(async (s, ct) => deleted = await s.Remove<T>(id, ct).ConfigureAwait(false), cancellationToken).ConfigureAwait(false);
            return deleted;
        }
        var resolvedId = this.idCache.GetOrCreate<T>(null).ResolveId(id);
        var typeNameForCtx = this.ResolveTypeName<T>();
        var ctx = this.NewWriteContext<T>(DocumentOperation.Delete, typeNameForCtx, id, null);
        if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
            return ctx!.CancelResult;

        // The SQL, sidecar cleanup and history append are shared with the JSON-collection surface; only the
        // typed id resolution, interceptor context and change publication stay here.
        var removed = await this.RemoveRowCoreAsync(
            this.BuildTarget(typeof(T)),
            resolvedId,
            cmd => this.AppendGlobalFilters<T>(cmd, null),
            () => this.RunAfterWriteAsync(ctx, id, null, cancellationToken),
            cancellationToken).ConfigureAwait(false);

        if (removed)
            this.PublishChange<T>(DocumentChangeType.Removed, resolvedId, null);
        return removed;
    }

    public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("clear", typeof(T).Name, () => this.ClearImpl<T>(cancellationToken), r => r);

    async Task<int> ClearImpl<T>(CancellationToken cancellationToken) where T : class
    {
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        // A tenant or a global query filter narrows the delete, which the by-type sidecar clears can't follow.
        var scoped = (this.tenantIdAccessor != null || this.options.ResolveQueryFilters(typeof(T)).Count > 0)
            && this.HasSidecars(typeof(T));

        var bulkCtx = this.NewBulkContext<T>(DocumentOperation.Clear, typeName, null, null);
        if (!await this.RunBeforeBulkAsync(bulkCtx, cancellationToken).ConfigureAwait(false))
            return bulkCtx!.CancelAffected;
        var deleted = await this.ExecuteAsync(tableName, async session =>
        {
            if (scoped)
                return await this.DeleteWithSidecarsAsync(session, typeof(T), tableName, typeName, this.BindClearPredicate<T>, cancellationToken).ConfigureAwait(false);

            await using var cmd = session.CreateCommand();
            var sql = $"DELETE FROM {Qt(tableName)} WHERE TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", typeName);
            this.AddTenantParam(cmd);
            this.AppendGlobalFilters<T>(cmd, null);

            this.Log(cmd.CommandText);
            var rows = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            if (rows > 0)
                await this.ClearSidecarsAsync(session, typeof(T), tableName, typeName, cancellationToken).ConfigureAwait(false);
            return rows;
        }, cancellationToken).ConfigureAwait(false);
        await this.RunAfterBulkAsync(bulkCtx, deleted, cancellationToken).ConfigureAwait(false);
        if (deleted > 0)
            this.PublishChange<T>(DocumentChangeType.Cleared, "", null);
        return deleted;
    }

    /// <inheritdoc />
    public async Task ClearAll(CancellationToken cancellationToken = default)
    {
        await this.ExecuteAsync(this.options.TableName, async session =>
        {
            var tables = new List<string>();
            await using (var listCmd = session.CreateCommand())
            {
                listCmd.CommandText = this.provider.BuildListTablesSql();
                this.Log(listCmd.CommandText);
                await using var reader = await listCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    tables.Add(reader.GetString(0));
            }

            foreach (var table in tables)
            {
                // Skip FTS5 shadow tables — they are managed by their virtual table and DELETE on them errors
                // ("database disk image is malformed"). Clearing the FTS virtual table (or the underlying
                // document table) maintains them automatically.
                if (IsFtsShadowTable(table))
                    continue;
                await using var deleteCmd = session.CreateCommand();
                deleteCmd.CommandText = $"DELETE FROM {Qt(table)};";
                this.Log(deleteCmd.CommandText);
                await deleteCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }, cancellationToken).ConfigureAwait(false);
    }

    static bool IsFtsShadowTable(string table)
        => table.EndsWith("_data", StringComparison.Ordinal)
        || table.EndsWith("_idx", StringComparison.Ordinal)
        || table.EndsWith("_docsize", StringComparison.Ordinal)
        || table.EndsWith("_content", StringComparison.Ordinal)
        || table.EndsWith("_config", StringComparison.Ordinal);

    // ── Transaction ─────────────────────────────────────────────────────
    // The unit of work is now IDocumentSession (store.OpenSession()). Explicit transactions are provided by
    // IExplicitTransactionEngine (DocumentStore.Session.cs). Concrete methods (not just the IDocumentStore
    // default) so `concreteStore.OpenSession()` resolves without an interface cast.

    /// <inheritdoc />
    public IDocumentSession OpenSession() => new DocumentSession(this, null, null);
    /// <inheritdoc />
    public IDocumentSession OpenSession(IServiceProvider scope) => new DocumentSession(this, scope, null);

    // Internal transaction engine. The single place a transaction opens — every write that needs
    // grouping (UnitOfWork.SaveChanges) and the convenience methods route their atomic work through
    // here. Not public: see IUnitOfWorkEngine.
    // A user-initiated UnitOfWork emits one "transaction" span; the guard makes the inner writes span-free (an
    // implicit one-op unit nested inside a public op emits nothing at all — the public op already recorded it).
    Task IUnitOfWorkEngine.RunUnitAsync(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
        => this.tracker.Track("transaction", "(transaction)", () => this.RunUnitImpl(work, cancellationToken));

    async Task RunUnitImpl(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
    {
        // When a scoped interceptor is registered but no ambient scope is flowing (raw singleton store, Orleans
        // grain write, background worker), open ONE fresh child scope for the whole unit and flow it as the
        // ambient DI scope — so every write in the unit shares it (not one scope per row). If a DocumentContext
        // already flowed a scope, honor it. No-op entirely when nothing needs a scope (hot path untouched).
        Microsoft.Extensions.DependencyInjection.IServiceScope? fallbackScope = null;
        IDisposable? servicesFlow = null;
        if (DocumentOperationScope.CurrentServices == null && this.scopeFactory != null && this.options.Interceptors.HasDiInterceptors)
        {
            fallbackScope = this.scopeFactory.CreateScope();
            servicesFlow = DocumentOperationScope.EnterServices(fallbackScope.ServiceProvider);
        }
        try
        {
            // Buffer change notifications and only emit them once the transaction commits.
            var pendingChanges = new List<Action>();
            TransactionalDocumentStore? committed = null;
            await this.ExecuteAsync(this.options.TableName, async session =>
            {
                await this.EnsureDocumentTablesAsync(session, cancellationToken).ConfigureAwait(false);

                // Pin the session's connection/transaction for the duration of the work so every
                // op runs on the same physical connection.
                await using var transaction = await session.Connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    var txStore = new TransactionalDocumentStore(session.Connection, transaction, this.options, this.provider, this.jsonOptions, this.logging, this.idCache, this.broadcaster, pendingChanges, this);
                    await work(txStore, cancellationToken).ConfigureAwait(false);
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    committed = txStore;
                }
                catch
                {
                    pendingChanges.Clear();
                    await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
            }, cancellationToken).ConfigureAwait(false);

            // Emit outside the store lock so observer callbacks can re-enter the store safely.
            foreach (var emit in pendingChanges)
                emit();

            // OnCommitted callbacks likewise run outside the lock, after the commit and the change notifications.
            if (committed != null)
                await committed.RunCommitCallbacksAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            servicesFlow?.Dispose();
            if (fallbackScope is IAsyncDisposable asyncScope)
                await asyncScope.DisposeAsync().ConfigureAwait(false);
            else
                fallbackScope?.Dispose();
        }
    }

    // ── Index management ────────────────────────────────────────────────

    public Task CreateIndexAsync<T>(Expression<Func<T, object>> expression, JsonTypeInfo<T> jsonTypeInfo, CancellationToken cancellationToken = default) where T : class
    {
        var jsonPath = IndexExpressionHelper.ResolveJsonPath(expression, this.jsonOptions, jsonTypeInfo);
        var typeName = this.ResolveTypeName<T>();
        var tableName = this.ResolveTableName<T>();
        var indexName = IndexExpressionHelper.BuildIndexName(typeName, jsonPath);

        return this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = this.provider.BuildCreateJsonIndexSql(indexName, tableName, jsonPath, typeName);
            this.Log(cmd.CommandText);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    /// <summary>
    /// Creates a composite (multi-column) JSON expression index over the given property chains.
    /// Pass a single expression for a normal single-column index.
    /// </summary>
    public Task CreateIndexAsync<T>(
        JsonTypeInfo<T> jsonTypeInfo,
        params IEnumerable<Expression<Func<T, object>>> expressions) where T : class
        => this.CreateIndexAsync(jsonTypeInfo, CancellationToken.None, expressions);

    public Task CreateIndexAsync<T>(
        JsonTypeInfo<T> jsonTypeInfo,
        CancellationToken cancellationToken,
        params IEnumerable<Expression<Func<T, object>>> expressions) where T : class
    {
        var paths = expressions
            .Select(e => IndexExpressionHelper.ResolveJsonPath(e, this.jsonOptions, jsonTypeInfo))
            .ToList();
        if (paths.Count == 0)
            throw new ArgumentException("At least one indexed expression is required.", nameof(expressions));

        var typeName = this.ResolveTypeName<T>();
        var tableName = this.ResolveTableName<T>();
        var indexName = IndexExpressionHelper.BuildIndexName(typeName, paths);

        return this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = this.provider.BuildCreateJsonIndexSql(indexName, tableName, paths, typeName);
            this.Log(cmd.CommandText);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    public Task DropIndexAsync<T>(Expression<Func<T, object>> expression, JsonTypeInfo<T> jsonTypeInfo, CancellationToken cancellationToken = default) where T : class
    {
        var jsonPath = IndexExpressionHelper.ResolveJsonPath(expression, this.jsonOptions, jsonTypeInfo);
        var typeName = this.ResolveTypeName<T>();
        var tableName = this.ResolveTableName<T>();
        var indexName = IndexExpressionHelper.BuildIndexName(typeName, jsonPath);

        return this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = this.provider.BuildDropIndexSql(indexName, tableName);
            this.Log(cmd.CommandText);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    /// <summary>
    /// Drops the composite (multi-column) JSON index whose key matches the given expressions, in order.
    /// </summary>
    public Task DropIndexAsync<T>(
        JsonTypeInfo<T> jsonTypeInfo,
        params IEnumerable<Expression<Func<T, object>>> expressions) where T : class
        => this.DropIndexAsync(jsonTypeInfo, CancellationToken.None, expressions);

    public Task DropIndexAsync<T>(
        JsonTypeInfo<T> jsonTypeInfo,
        CancellationToken cancellationToken,
        params IEnumerable<Expression<Func<T, object>>> expressions) where T : class
    {
        var paths = expressions
            .Select(e => IndexExpressionHelper.ResolveJsonPath(e, this.jsonOptions, jsonTypeInfo))
            .ToList();
        if (paths.Count == 0)
            throw new ArgumentException("At least one indexed expression is required.", nameof(expressions));

        var typeName = this.ResolveTypeName<T>();
        var tableName = this.ResolveTableName<T>();
        var indexName = IndexExpressionHelper.BuildIndexName(typeName, paths);

        return this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = this.provider.BuildDropIndexSql(indexName, tableName);
            this.Log(cmd.CommandText);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    public Task DropAllIndexesAsync<T>(CancellationToken cancellationToken = default) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var tableName = this.ResolveTableName<T>();
        var sanitizedType = typeName.Replace('.', '_');
        var prefix = $"idx_json_{sanitizedType}_%";

        return this.ExecuteAsync(tableName, async session =>
        {
            await using var queryCmd = session.CreateCommand();
            queryCmd.CommandText = this.provider.BuildListJsonIndexesSql(tableName, prefix);
            AddParameter(queryCmd, "@prefix", prefix);

            this.Log(queryCmd.CommandText);
            var indexNames = new List<string>();
            await using (var reader = await queryCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    indexNames.Add(reader.GetString(0));
            }

            foreach (var indexName in indexNames)
            {
                await using var dropCmd = session.CreateCommand();
                dropCmd.CommandText = this.provider.BuildDropIndexSql(indexName, tableName);
                this.Log(dropCmd.CommandText);
                await dropCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }, cancellationToken);
    }

    // ── Static helpers ──────────────────────────────────────────────────

    // The default options used when the caller supplies no JsonSerializerOptions. In reflection mode we
    // attach a DefaultJsonTypeInfoResolver up front so metadata is available immediately (e.g. when
    // materializing a computed column at table init) rather than only after the first JsonSerializer call
    // lazily attaches one. In strict mode (UseReflectionFallback = false) we leave the resolver null so a
    // query against an unregistered type still fails fast with a clear error. Both start from
    // DocumentStoreDefaults, and a resolver the app put there stays first in the chain.
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The reflection resolver is only attached when UseReflectionFallback is true (the non-AOT path).")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "The reflection resolver is only attached when UseReflectionFallback is true (the non-AOT path).")]
    internal static JsonSerializerOptions CreateDefaultJsonOptions(bool useReflectionFallback)
    {
        var options = new JsonSerializerOptions(DocumentStoreDefaults.JsonSerializerOptions);
        if (useReflectionFallback)
        {
            options.TypeInfoResolver = options.TypeInfoResolver is null
                ? new DefaultJsonTypeInfoResolver()
                : JsonTypeInfoResolver.Combine(options.TypeInfoResolver, new DefaultJsonTypeInfoResolver());
        }
        return options;
    }

    static JsonTypeInfo<T>? FindTypeInfo<T>(JsonTypeInfo<T>? provided, JsonSerializerOptions options, bool useReflectionFallback)
    {
        if (provided != null)
            return provided;

        if (options.TryGetTypeInfo(typeof(T), out var info) && info is JsonTypeInfo<T> typed)
            return typed;

        if (!useReflectionFallback)
            throw new InvalidOperationException(
                $"No JsonTypeInfo registered for type '{typeof(T).FullName}'. " +
                $"Register it in your JsonSerializerContext or pass a JsonTypeInfo<{typeof(T).Name}> explicitly.");

        return null;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null (reflection fallback).")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null (reflection fallback).")]
    static string SerializeDocument<T>(T value, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => MetadataSupport.StripFromBody(DocumentShapes.Serialize(value, typeInfo, options), MetadataSupport.For(typeInfo, options));

    /// <summary>
    /// Stamps a <see cref="DocumentMetadata"/> property on the instance the caller just wrote. <paramref name="inserted"/>
    /// is true only when this write is known to have created the row — an upsert's insert branch isn't observable, so
    /// it leaves <c>CreatedAt</c> as the caller had it.
    /// </summary>
    void StampWritten<T>(T document, JsonTypeInfo<T>? typeInfo, DateTimeOffset now, bool inserted) where T : class
        => MetadataSupport.For(typeInfo, this.jsonOptions)?.StampWrite(document, now, inserted ? now : null, this.CurrentTenantId);

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null (reflection fallback).")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null (reflection fallback).")]
    static T? DeserializeDocument<T>(string json, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => DocumentShapes.Deserialize(json, typeInfo, options);

    /// <summary>
    /// Deserialize a document and stamp blob loaders onto it, so metadata-only blobs can self-load. The
    /// single materialization seam for the store's non-LINQ read paths (LINQ goes through
    /// <c>DocumentQuery&lt;T&gt;.Deserialize</c>, which stamps identically). No-op stamping for non-blob types.
    /// </summary>
    T? Materialize<T>(string json, JsonTypeInfo<T>? typeInfo) where T : class
    {
        var document = DeserializeDocument(json, typeInfo, this.jsonOptions);
        if (document != null)
            this.AttachBlobLoaders(document);
        return document;
    }

    /// <summary>
    /// <see cref="Materialize{T}(string, JsonTypeInfo{T}?)"/> over a row read with
    /// <see cref="MetadataSupport.SelectColumns"/> — stamps the envelope timestamps (columns 1 and 2) onto a
    /// <see cref="DocumentMetadata"/> property when <paramref name="metadata"/> is non-null.
    /// </summary>
    T? MaterializeRow<T>(DbDataReader reader, JsonTypeInfo<T>? typeInfo, DocumentMetadataAccessor? metadata) where T : class
    {
        var document = this.Materialize(reader.GetString(0), typeInfo);
        MetadataSupport.StampFromReader(metadata, document, reader, 1, this.CurrentTenantId);
        return document;
    }

    DocumentMetadataAccessor? MetadataFor<T>(JsonTypeInfo<T>? typeInfo) => MetadataSupport.For(typeInfo, this.jsonOptions);

    /// <summary>
    /// Materializes a temporal snapshot. History rows carry no envelope, so a <see cref="DocumentMetadata"/>
    /// property is newed up but left unstamped (<see cref="DocumentMetadata.IsPersisted"/> false).
    /// </summary>
    T? MaterializeSnapshot<T>(string json, JsonTypeInfo<T>? typeInfo) where T : class
    {
        var document = this.Materialize(json, typeInfo);
        if (document != null)
            this.MetadataFor(typeInfo)?.EnsureInstance(document);
        return document;
    }

    /// <summary>
    /// Stamps envelope timestamps onto documents read by a statement that returns only the body — the
    /// provider-owned spatial / vector / full-text search SQL. One extra <c>IN</c> lookup, issued only when the
    /// type declares a <see cref="DocumentMetadata"/> property; everything else returns before touching the database.
    /// </summary>
    async Task StampFromEnvelopeAsync<T>(DocumentStoreSession session, string tableName, string typeName, JsonTypeInfo<T>? typeInfo, IEnumerable<T> documents, CancellationToken ct) where T : class
    {
        var metadata = this.MetadataFor(typeInfo);
        if (metadata == null)
            return;

        var idAccessor = this.idCache.GetOrCreate(typeInfo);
        var byId = new Dictionary<string, List<T>>(StringComparer.Ordinal);
        foreach (var document in documents)
        {
            var id = idAccessor.GetIdAsString(document);
            if (!byId.TryGetValue(id, out var list))
                byId[id] = list = new List<T>(1);
            list.Add(document);
        }

        var ids = byId.Keys.ToList();
        var tenantId = this.CurrentTenantId;
        for (var offset = 0; offset < ids.Count; offset += BatchChunkSize)
        {
            var chunk = Math.Min(BatchChunkSize, ids.Count - offset);
            await using var cmd = session.CreateCommand();
            var names = new string[chunk];
            for (var i = 0; i < chunk; i++)
            {
                names[i] = "@mid_" + i.ToString(CultureInfo.InvariantCulture);
                AddParameter(cmd, names[i], ids[offset + i]);
            }
            cmd.CommandText = $"SELECT Id, CreatedAt, UpdatedAt FROM {Qt(tableName)} WHERE TypeName = @typeName AND Id IN ({string.Join(", ", names)});";
            AddParameter(cmd, "@typeName", typeName);
            this.Log(cmd.CommandText);

            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                if (byId.TryGetValue(Convert.ToString(reader.GetValue(0), CultureInfo.InvariantCulture)!, out var matched))
                {
                    var created = MetadataSupport.ReadTimestamp(reader, 1) ?? default;
                    var updated = MetadataSupport.ReadTimestamp(reader, 2) ?? default;
                    foreach (var document in matched)
                        metadata.Stamp(document, created, updated, tenantId);
                }
            }
        }
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null (reflection fallback).")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null (reflection fallback).")]
    static string ResolvePropertyPath<T>(Expression<Func<T, object>> property, JsonSerializerOptions options, JsonTypeInfo<T>? typeInfo)
        => typeInfo != null
            ? IndexExpressionHelper.ResolveJsonPath(property, options, typeInfo)
            : IndexExpressionHelper.ResolveJsonPath(property, options);

    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "Reflection over an anonymous-type parameter bag. DAM cannot be applied to an object "
                      + "parameter (IL2098), so this branch is genuinely not trim-safe: under trimming/AOT pass the "
                      + "IDictionary<string, object?> overload, which takes the fully-analyzable path above.")]
    static void BindParameters(DbCommand cmd, object? parameters)
    {
        if (parameters is null)
            return;

        if (parameters is IDictionary<string, object?> dict)
        {
            foreach (var kvp in dict)
            {
                var paramName = kvp.Key.StartsWith('@') ? kvp.Key : "@" + kvp.Key;
                AddParameter(cmd, paramName, kvp.Value ?? DBNull.Value);
            }
            return;
        }

        foreach (var prop in parameters.GetType().GetProperties())
        {
            var value = prop.GetValue(parameters);
            AddParameter(cmd, "@" + prop.Name, value ?? DBNull.Value);
        }
    }

    static void AddParameter(DbCommand cmd, string name, object? value)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.Value = value ?? DBNull.Value;
        cmd.Parameters.Add(p);
    }

    public static string ToJsonLiteral(object? value) => value switch
    {
        null => "null",
        bool b => b ? "true" : "false",
        // Every quoted scalar goes through DocumentDbJsonContext: the built-in converters, so the output is what a
        // normal document write produces, but no reflection-based serialization, which an AOT or trimmed app has
        // switched off (JsonSerializer.Serialize(value) without type info throws there, even for a string).
        string s => JsonSerializer.Serialize(s, DocumentDbJsonContext.Default.String),
        // Scalars that live in the document as JSON *strings* have to be quoted and formatted exactly the way a
        // normal document write serializes them — an invariant ToString() here yields malformed JSON (the whole
        // json_set statement is then rejected) and, where it doesn't, a format the ISO-8601 string comparisons
        // used for date predicates cannot match.
        DateTime dt => JsonSerializer.Serialize(dt, DocumentDbJsonContext.Default.DateTime),
        DateTimeOffset dto => JsonSerializer.Serialize(dto, DocumentDbJsonContext.Default.DateTimeOffset),
        DateOnly d => JsonSerializer.Serialize(d, DocumentDbJsonContext.Default.DateOnly),
        TimeOnly t => JsonSerializer.Serialize(t, DocumentDbJsonContext.Default.TimeOnly),
        TimeSpan ts => JsonSerializer.Serialize(ts, DocumentDbJsonContext.Default.TimeSpan),
        Guid g => JsonSerializer.Serialize(g, DocumentDbJsonContext.Default.Guid),
        char c => JsonSerializer.Serialize(c, DocumentDbJsonContext.Default.Char),
        // Enums, chars and non-finite floats are IFormattable too, but their invariant ToString() is a bare word
        // (Active, a, NaN) rather than JSON. Without the store's options an enum is written the System.Text.Json
        // default way, as its number; NormalizeUpdateValue applies a string-enum converter before this is reached.
        Enum e => ToJsonLiteral(EnumUnderlyingValue(e)),
        double d when !double.IsFinite(d) => throw NonFiniteNumber(d),
        float f when !float.IsFinite(f) => throw NonFiniteNumber(f),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "null"
    };

    /// <summary>
    /// Brings an <c>ExecuteUpdate</c> / <c>SetProperty</c> value into the form the store's serializer would have
    /// written into the document, before the provider formats it: an enum becomes its member name when a string
    /// enum converter is in effect (its number otherwise), a char becomes a one-character string, and NaN/Infinity
    /// become the named literal when <see cref="JsonNumberHandling.AllowNamedFloatingPointLiterals"/> is on and
    /// are rejected otherwise, as a document write rejects them.
    /// </summary>
    internal static object? NormalizeUpdateValue(object? value, JsonSerializerOptions options) => value switch
    {
        Enum e when EnumJsonStorage.TryGetJsonString(e, options, out var name) => name,
        Enum e => EnumUnderlyingValue(e),
        char c => c.ToString(),
        double d when !double.IsFinite(d) => AllowsNamedFloatingPointLiterals(options) ? d.ToString(CultureInfo.InvariantCulture) : throw NonFiniteNumber(d),
        float f when !float.IsFinite(f) => AllowsNamedFloatingPointLiterals(options) ? f.ToString(CultureInfo.InvariantCulture) : throw NonFiniteNumber(f),
        _ => value
    };

    static object EnumUnderlyingValue(Enum value)
        => Convert.ChangeType(value, Enum.GetUnderlyingType(value.GetType()), CultureInfo.InvariantCulture);

    static bool AllowsNamedFloatingPointLiterals(JsonSerializerOptions options)
        => (options.NumberHandling & JsonNumberHandling.AllowNamedFloatingPointLiterals) != 0;

    static ArgumentException NonFiniteNumber(object value)
        => new($"'{Convert.ToString(value, CultureInfo.InvariantCulture)}' cannot be written as a JSON number. Enable JsonNumberHandling.AllowNamedFloatingPointLiterals to store it as a string.");

    static string StripNullProperties(string json)
    {
        var node = JsonNode.Parse(json);
        if (node is not JsonObject obj)
            return json;

        StripNullsRecursive(obj);
        return obj.ToJsonString();
    }

    // Drops a (dotted) property from a serialized JSON object — used to keep an unset version field out of a
    // partial merge patch so the merge preserves the stored version rather than clobbering it.
    static string RemoveJsonProperty(string json, string dottedPath)
    {
        if (JsonNode.Parse(json) is not JsonObject obj)
            return json;

        var segments = dottedPath.Split('.');
        JsonObject? cursor = obj;
        for (var i = 0; i < segments.Length - 1 && cursor != null; i++)
            cursor = cursor[segments[i]] as JsonObject;
        cursor?.Remove(segments[^1]);
        return obj.ToJsonString();
    }

    // One implementation of the unset-vector rule for every surface (typed, session, JSON lane, providers).
    string StripUnsetVector<T>(string json) where T : class
        => JsonMergePatch.StripUnsetVector(json, this.options.ResolveVectorMapping(typeof(T))?.JsonPath);

    // Recursive: a null at any depth gets dropped before the patch reaches the merge step.
    // Otherwise RFC 7396 deep-merge providers (SQLite json_patch, MySQL JSON_MERGE_PATCH) would
    // treat the null as "delete this field" and silently wipe nested defaults the user did not
    // intend to clear (e.g. `new Patch { Inner = new InnerType { City = "X" } }` would null out
    // Inner.Street/State because their C# defaults serialized as null).
    static void StripNullsRecursive(JsonObject obj)
    {
        foreach (var key in obj.Where(kv => kv.Value is null).Select(kv => kv.Key).ToList())
            obj.Remove(key);

        foreach (var kv in obj)
            if (kv.Value is JsonObject child)
                StripNullsRecursive(child);
    }

    static async Task<IReadOnlyList<T>> ReadRowListAsync<T>(DbCommand cmd, Func<DbDataReader, T> read, CancellationToken ct)
    {
        var list = new List<T>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
            list.Add(read(reader));
        return list;
    }

    static async Task<IReadOnlyList<T>> ReadListAsync<T>(DbCommand cmd, Func<string, T> deserialize, CancellationToken ct)
    {
        var list = new List<T>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var json = reader.GetString(0);
            list.Add(deserialize(json));
        }
        return list;
    }

    // ── Spatial queries ──────────────────────────────────────────────────

    public Task<IReadOnlyList<SpatialResult<T>>> WithinRadius<T>(
        GeoPoint center,
        double radiusMeters,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
    {
        if (!this.provider.SupportsSpatial)
            throw new NotSupportedException("Spatial queries are not supported by this provider.");

        var typeInfo = FindTypeInfo<T>(null);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var box = GeoMath.BoundingBox(center, radiusMeters);

        return this.ExecuteAsync(tableName, async session =>
        {
            var (additionalWhere, filterParams) = this.TranslateSearchFilter(filter, typeInfo);

            var sql = this.provider.BuildSpatialBoundingBoxQuerySql(tableName, additionalWhere)!;
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@minLat", box.MinLatitude);
            AddParameter(cmd, "@maxLat", box.MaxLatitude);
            AddParameter(cmd, "@minLng", box.MinLongitude);
            AddParameter(cmd, "@maxLng", box.MaxLongitude);

            if (filterParams != null)
            {
                foreach (var kvp in filterParams)
                    AddParameter(cmd, kvp.Key, kvp.Value ?? DBNull.Value);
            }

            this.Log(cmd.CommandText);
            var candidates = await ReadListAsync(cmd, json => this.Materialize(json, typeInfo)!, cancellationToken).ConfigureAwait(false);

            var mapping = this.options.ResolveSpatialMapping(typeof(T))!;
            var results = new List<SpatialResult<T>>();
            foreach (var doc in candidates)
            {
                var stored = mapping.ResolveGeometry(doc);
                if (stored is not null)
                {
                    var distance = Internal.Spatial.GeoDistance.PointToGeometry(center, stored);
                    if (distance <= radiusMeters)
                        results.Add(new SpatialResult<T> { Document = doc, DistanceMeters = distance });
                }
            }

            results.Sort((a, b) => a.DistanceMeters.CompareTo(b.DistanceMeters));
            await this.StampFromEnvelopeAsync(session, tableName, typeName, typeInfo, results.Select(r => r.Document), cancellationToken).ConfigureAwait(false);
            return (IReadOnlyList<SpatialResult<T>>)results;
        }, cancellationToken);
    }

    public Task<IReadOnlyList<T>> WithinBoundingBox<T>(
        GeoBoundingBox box,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
    {
        if (!this.provider.SupportsSpatial)
            throw new NotSupportedException("Spatial queries are not supported by this provider.");

        var typeInfo = FindTypeInfo<T>(null);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();

        return this.ExecuteAsync(tableName, async session =>
        {
            var (additionalWhere, filterParams) = this.TranslateSearchFilter(filter, typeInfo);

            var sql = this.provider.BuildSpatialBoundingBoxQuerySql(tableName, additionalWhere)!;
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@minLat", box.MinLatitude);
            AddParameter(cmd, "@maxLat", box.MaxLatitude);
            AddParameter(cmd, "@minLng", box.MinLongitude);
            AddParameter(cmd, "@maxLng", box.MaxLongitude);

            if (filterParams != null)
            {
                foreach (var kvp in filterParams)
                    AddParameter(cmd, kvp.Key, kvp.Value ?? DBNull.Value);
            }

            this.Log(cmd.CommandText);
            var found = await ReadListAsync(cmd, json => this.Materialize(json, typeInfo)!, cancellationToken).ConfigureAwait(false);
            await this.StampFromEnvelopeAsync(session, tableName, typeName, typeInfo, found, cancellationToken).ConfigureAwait(false);
            return found;
        }, cancellationToken);
    }

    public Task<IReadOnlyList<SpatialResult<T>>> NearestNeighbors<T>(
        GeoPoint center,
        int count,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
    {
        if (!this.provider.SupportsSpatial)
            throw new NotSupportedException("Spatial queries are not supported by this provider.");

        var typeInfo = FindTypeInfo<T>(null);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();

        return this.ExecuteAsync(tableName, async session =>
        {
            var radiusMeters = 10_000.0;
            List<SpatialResult<T>> results;

            var (additionalWhere, filterParams) = this.TranslateSearchFilter(filter, typeInfo);

            var mapping = this.options.ResolveSpatialMapping(typeof(T))!;
            var sql = this.provider.BuildSpatialBoundingBoxQuerySql(tableName, additionalWhere)!;

            do
            {
                var box = GeoMath.BoundingBox(center, radiusMeters);

                await using var cmd = session.CreateCommand();
                cmd.CommandText = sql + ";";
                AddParameter(cmd, "@typeName", typeName);
                AddParameter(cmd, "@minLat", box.MinLatitude);
                AddParameter(cmd, "@maxLat", box.MaxLatitude);
                AddParameter(cmd, "@minLng", box.MinLongitude);
                AddParameter(cmd, "@maxLng", box.MaxLongitude);

                if (filterParams != null)
                {
                    foreach (var kvp in filterParams)
                        AddParameter(cmd, kvp.Key, kvp.Value ?? DBNull.Value);
                }

                this.Log(cmd.CommandText);
                var candidates = await ReadListAsync(cmd, json => this.Materialize(json, typeInfo)!, cancellationToken).ConfigureAwait(false);

                results = new List<SpatialResult<T>>();
                foreach (var doc in candidates)
                {
                    var stored = mapping.ResolveGeometry(doc);
                    if (stored is not null)
                    {
                        var distance = Internal.Spatial.GeoDistance.PointToGeometry(center, stored);
                        results.Add(new SpatialResult<T> { Document = doc, DistanceMeters = distance });
                    }
                }

                if (results.Count >= count)
                    break;

                radiusMeters *= 2;
            }
            while (radiusMeters <= 20_000_000);

            results.Sort((a, b) => a.DistanceMeters.CompareTo(b.DistanceMeters));
            if (results.Count > count)
                results.RemoveRange(count, results.Count - count);

            await this.StampFromEnvelopeAsync(session, tableName, typeName, typeInfo, results.Select(r => r.Document), cancellationToken).ConfigureAwait(false);
            return (IReadOnlyList<SpatialResult<T>>)results;
        }, cancellationToken);
    }

    /// <summary>
    /// The extra WHERE text a store-level search primitive (spatial, geometry, vector, full-text) splices into the
    /// provider's search SQL: the caller's filter plus the tenant predicate, so a search never returns another
    /// tenant's documents. Global query filters are not added here: the fluent query folds them into the filter it
    /// hands these primitives (store.Query&lt;T&gt;().NearestVectors / FullTextMatch, honoring IgnoreQueryFilters), the
    /// same contract the document-database providers follow.
    /// </summary>
    internal (string? Where, Dictionary<string, object?>? Parameters) TranslateSearchFilter<T>(Expression<Func<T, bool>>? filter, JsonTypeInfo<T>? typeInfo) where T : class
    {
        string? where = null;
        Dictionary<string, object?>? parameters = null;
        if (filter != null)
        {
            var translated = JsonExpressionVisitor.Translate(filter, typeInfo!, this.provider, spatialPaths: this.options.Mappings.SpatialJsonPathsFor(typeof(T)));
            where = translated.WhereClause;
            parameters = translated.Parameters;
        }

        if (this.tenantIdAccessor != null)
        {
            where = where == null ? "TenantId = @tenantId" : $"({where}) AND TenantId = @tenantId";
            (parameters ??= new Dictionary<string, object?>())["@tenantId"] = this.tenantIdAccessor();
        }
        return (where, parameters);
    }

    // ── Vector queries ────────────────────────────────────────────────────

    public Task<IReadOnlyList<VectorResult<T>>> NearestVectors<T>(
        ReadOnlyMemory<float> query,
        int k,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
    {
        if (!this.provider.SupportsVector)
            throw new NotSupportedException("Vector queries are not supported by this provider.");

        var mapping = this.options.ResolveVectorMapping(typeof(T))
            ?? throw new InvalidOperationException(
                $"No vector mapping is registered for '{typeof(T).Name}'. " +
                "Call DocumentStoreOptions.MapVectorProperty<T>(...) at startup.");

        if (query.Length != mapping.Dimensions)
            throw new ArgumentException(
                $"Query vector has {query.Length} dimensions; mapping expects {mapping.Dimensions}.",
                nameof(query));

        if (k <= 0)
            throw new ArgumentOutOfRangeException(nameof(k), "k must be > 0.");

        var typeInfo = FindTypeInfo<T>(null);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();

        return this.ExecuteAsync(tableName, async session =>
        {
            var (additionalWhere, filterParams) = this.TranslateSearchFilter(filter, typeInfo);

            var (sql, vecParams) = this.provider.BuildVectorSearchSql(tableName, typeName, mapping, query, k, additionalWhere);
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql;
            AddParameter(cmd, "@typeName", typeName);
            foreach (var kv in vecParams)
                AddParameter(cmd, kv.Key, kv.Value);
            if (filterParams != null)
            {
                foreach (var kvp in filterParams)
                    AddParameter(cmd, kvp.Key, kvp.Value ?? DBNull.Value);
            }
            this.Log(cmd.CommandText);

            var results = new List<VectorResult<T>>();
            await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var json = reader.GetString(0);
                    var score = reader.IsDBNull(1) ? float.NaN : Convert.ToSingle(reader.GetValue(1));
                    // Relational providers rank DotProduct with the DB's negated inner-product "distance" operator
                    // (so ascending order = nearest). VectorResult.Score is documented as the raw inner product
                    // (higher = closer), so negate it back — the result order is unchanged.
                    if (mapping.Metric == VectorDistance.DotProduct)
                        score = -score;
                    var doc = this.Materialize(json, typeInfo)!;
                    results.Add(new VectorResult<T> { Document = doc, Score = score });
                }
            }
            await this.StampFromEnvelopeAsync(session, tableName, typeName, typeInfo, results.Select(r => r.Document), cancellationToken).ConfigureAwait(false);
            return (IReadOnlyList<VectorResult<T>>)results;
        }, cancellationToken);
    }

    // ── Full-text queries ─────────────────────────────────────────────────

    public bool SupportsFullText => this.provider.SupportsFullText;

    public Task<IReadOnlyList<FullTextResult<T>>> FullTextSearch<T>(
        string searchText,
        int maxResults = 50,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
    {
        if (!this.provider.SupportsFullText)
            throw new NotSupportedException("Full-text queries are not supported by this provider.");

        var mapping = this.options.ResolveFullTextMapping(typeof(T))
            ?? throw new InvalidOperationException(
                $"No full-text mapping is registered for '{typeof(T).Name}'. " +
                $"Call DocumentStoreOptions.MapFullTextProperty<{typeof(T).Name}>(...) at startup.");

        ArgumentException.ThrowIfNullOrEmpty(searchText);
        if (maxResults <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxResults), "maxResults must be > 0.");

        var typeInfo = FindTypeInfo<T>(null);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();

        // a snapshot index rebuilds (writes) before each query, so it stays on the writer
        Func<string, Func<DocumentStoreSession, Task<IReadOnlyList<FullTextResult<T>>>>, CancellationToken, Task<IReadOnlyList<FullTextResult<T>>>> execute =
            this.provider.FullTextIndexRequiresRebuild ? this.ExecuteAsync : this.ExecuteReadAsync;
        return execute(tableName, async session =>
        {
            // Snapshot-index providers (DuckDB fts) must rebuild before each query.
            if (this.provider.FullTextIndexRequiresRebuild)
            {
                foreach (var ddl in this.provider.BuildCreateFullTextSql(tableName, typeName, mapping))
                {
                    await using var rebuild = session.CreateCommand();
                    rebuild.CommandText = ddl;
                    this.Log(rebuild.CommandText);
                    await rebuild.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }
            }

            var (additionalWhere, filterParams) = this.TranslateSearchFilter(filter, typeInfo);

            var (sql, ftsParams) = this.provider.BuildFullTextSearchSql(tableName, typeName, mapping, searchText, maxResults, additionalWhere);
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql;
            AddParameter(cmd, "@typeName", typeName);
            foreach (var kv in ftsParams)
                AddParameter(cmd, kv.Key, kv.Value);
            if (filterParams != null)
            {
                foreach (var kvp in filterParams)
                    AddParameter(cmd, kvp.Key, kvp.Value ?? DBNull.Value);
            }
            this.Log(cmd.CommandText);

            var results = new List<FullTextResult<T>>();
            await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var json = reader.GetString(0);
                    var score = reader.IsDBNull(1) ? double.NaN : Convert.ToDouble(reader.GetValue(1));
                    var doc = this.Materialize(json, typeInfo)!;
                    results.Add(new FullTextResult<T> { Document = doc, Score = score });
                }
            }
            await this.StampFromEnvelopeAsync(session, tableName, typeName, typeInfo, results.Select(r => r.Document), cancellationToken).ConfigureAwait(false);
            return (IReadOnlyList<FullTextResult<T>>)results;
        }, cancellationToken);
    }

    // ── Temporal history queries ────────────────────────────────────────
    // These live on the concrete DocumentStore (not IDocumentStore), matching the Backup /
    // ClearAllAsync precedent for provider-specific surface.

    void EnsureTemporal<T>()
    {
        if (!this.provider.SupportsTemporal)
            throw new NotSupportedException(
                $"The configured provider '{this.provider.GetType().Name}' does not support temporal history.");
        if (this.options.ResolveTemporalMapping(typeof(T)) == null)
            throw new InvalidOperationException(
                $"Type '{typeof(T).Name}' is not configured for temporal history. " +
                $"Call options.MapTemporal<{typeof(T).Name}>() during setup.");
    }

    /// <summary>
    /// Returns every recorded version of a document, oldest first. Requires
    /// <see cref="DocumentStoreOptions.MapTemporal{T}"/> for <typeparamref name="T"/>.
    /// </summary>
    public Task<IReadOnlyList<DocumentVersion<T>>> History<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("history", typeof(T).Name, () => this.HistoryImpl(id, jsonTypeInfo, cancellationToken), r => r.Count);

    Task<IReadOnlyList<DocumentVersion<T>>> HistoryImpl<T>(object id, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        this.EnsureTemporal<T>();
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        return this.ReadVersionsAsync(tableName, this.ApplyTenantToHistorySql(this.provider.BuildHistorySelectSql(tableName)), cmd =>
        {
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", typeName);
            this.AddTenantParam(cmd);
        }, typeInfo, cancellationToken);
    }

    /// <summary>
    /// Returns every version authored by <paramref name="actor"/> across all documents of the type,
    /// oldest first — a per-user audit trail. Requires <see cref="DocumentStoreOptions.MapTemporal{T}"/>
    /// and a configured <see cref="TemporalOptions.CaptureActor"/>.
    /// </summary>
    public Task<IReadOnlyList<DocumentVersion<T>>> ChangesByActor<T>(string actor, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("changes_by_actor", typeof(T).Name, () => this.ChangesByActorImpl(actor, jsonTypeInfo, cancellationToken), r => r.Count);

    Task<IReadOnlyList<DocumentVersion<T>>> ChangesByActorImpl<T>(string actor, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        ArgumentNullException.ThrowIfNull(actor);
        this.EnsureTemporal<T>();
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        return this.ReadVersionsAsync(tableName, this.ApplyTenantToHistorySql(this.provider.BuildHistoryByActorSql(tableName)), cmd =>
        {
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@actor", actor);
            this.AddTenantParam(cmd);
        }, typeInfo, cancellationToken);
    }

    /// <summary>
    /// Returns every version whose <see cref="DocumentVersion{T}.ValidFrom"/> falls in
    /// <c>[from, to)</c> across all documents of the type, oldest first — an audit log over a time
    /// window. Requires <see cref="DocumentStoreOptions.MapTemporal{T}"/>.
    /// </summary>
    public Task<IReadOnlyList<DocumentVersion<T>>> ChangesBetween<T>(DateTimeOffset from, DateTimeOffset to, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.tracker.Track("changes_between", typeof(T).Name, () => this.ChangesBetweenImpl(from, to, jsonTypeInfo, cancellationToken), r => r.Count);

    Task<IReadOnlyList<DocumentVersion<T>>> ChangesBetweenImpl<T>(DateTimeOffset from, DateTimeOffset to, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        this.EnsureTemporal<T>();
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var fromUtc = from.ToUniversalTime();
        var toUtc = to.ToUniversalTime();
        return this.ReadVersionsAsync(tableName, this.ApplyTenantToHistorySql(this.provider.BuildHistoryBetweenSql(tableName)), cmd =>
        {
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@fromTs", fromUtc);
            AddParameter(cmd, "@toTs", toUtc);
            this.AddTenantParam(cmd);
        }, typeInfo, cancellationToken);
    }

    /// <summary>
    /// Returns the live state of every document of the type as of <paramref name="asOf"/> — a
    /// fleet-wide point-in-time snapshot. Documents that did not yet exist, or had been removed, at
    /// that instant are excluded. Requires <see cref="DocumentStoreOptions.MapTemporal{T}"/>.
    /// </summary>
    public Task<IReadOnlyList<T>> AsOfAll<T>(DateTimeOffset asOf, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        this.EnsureTemporal<T>();
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var sql = this.ApplyTenantToHistorySql(this.provider.BuildHistoryAsOfAllSql(tableName));
        var asOfUtc = asOf.ToUniversalTime();
        return this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql;
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@asOf", asOfUtc);
            this.AddTenantParam(cmd);
            this.Log(cmd.CommandText);
            return await ReadListAsync(cmd, json => this.MaterializeSnapshot(json, typeInfo)!, cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    // Reads the standard 7-column version-row shape into DocumentVersion<T>:
    //   0 Id, 1 Version, 2 ValidFrom, 3 ValidTo, 4 Operation, 5 Actor, 6 Data
    Task<IReadOnlyList<DocumentVersion<T>>> ReadVersionsAsync<T>(string tableName, string sql, Action<DbCommand> bind, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
        => this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql;
            bind(cmd);
            this.Log(cmd.CommandText);

            var list = new List<DocumentVersion<T>>();
            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var doc = reader.IsDBNull(6) ? null : this.MaterializeSnapshot(reader.GetString(6), typeInfo);
                list.Add(new DocumentVersion<T>
                {
                    Id = reader.GetString(0),
                    Version = ReadInt64(reader, 1),
                    ValidFrom = ReadDateTimeOffset(reader, 2),
                    ValidTo = reader.IsDBNull(3) ? null : ReadDateTimeOffset(reader, 3),
                    Operation = Enum.Parse<TemporalOperation>(reader.GetString(4)),
                    Actor = reader.IsDBNull(5) ? null : reader.GetString(5),
                    Document = doc
                });
            }
            return (IReadOnlyList<DocumentVersion<T>>)list;
        }, ct);

    // History columns vary in CLR type across providers: Version comes back as Int64 on most engines but
    // Decimal on Oracle (NUMBER); ValidFrom/ValidTo come back as DateTimeOffset on SQLite/PostgreSQL/
    // MySQL/DuckDB but DateTime on SQL Server (DATETIME2). These coerce either shape uniformly. All
    // history timestamps are written in UTC, so an offset-less DateTime is interpreted as UTC.
    static long ReadInt64(DbDataReader reader, int ordinal)
        => Convert.ToInt64(reader.GetValue(ordinal), CultureInfo.InvariantCulture);

    static DateTimeOffset ReadDateTimeOffset(DbDataReader reader, int ordinal)
        => reader.GetValue(ordinal) switch
        {
            DateTimeOffset dto => dto,
            DateTime { Kind: DateTimeKind.Utc } dt => new DateTimeOffset(dt),
            DateTime { Kind: DateTimeKind.Local } dt => new DateTimeOffset(dt.ToUniversalTime()),
            DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
            var other => DateTimeOffset.Parse(Convert.ToString(other, CultureInfo.InvariantCulture)!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)
        };

    /// <summary>
    /// Returns the document's state as of <paramref name="asOf"/>, or null if it did not exist (or
    /// had been removed) at that instant. Requires <see cref="DocumentStoreOptions.MapTemporal{T}"/>.
    /// </summary>
    public Task<T?> AsOf<T>(object id, DateTimeOffset asOf, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        this.EnsureTemporal<T>();
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();
        var sql = this.ApplyTenantToHistorySql(this.provider.BuildHistoryAsOfSql(tableName)!);
        var asOfUtc = asOf.ToUniversalTime();
        return this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql;
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@asOf", asOfUtc);
            this.AddTenantParam(cmd);
            this.Log(cmd.CommandText);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                return null;
            return reader.IsDBNull(0) ? null : this.MaterializeSnapshot(reader.GetString(0), typeInfo);
        }, cancellationToken);
    }

    /// <summary>
    /// Restores a prior version as the current document state. This writes a new current version
    /// (it does not rewrite history): the document is re-inserted if it had been removed, otherwise
    /// overwritten. Returns the restored document, or null if the version does not exist (or was a
    /// removal tombstone). Requires <see cref="DocumentStoreOptions.MapTemporal{T}"/>.
    /// <para>
    /// <b>Contract when the live document had been removed:</b> the restore re-creates it as a fresh live
    /// row — its <c>CreatedAt</c> is stamped to the restore time and, if a version property is mapped, its
    /// version counter restarts at 1. Restoring is treated as beginning a new live lifecycle; the append-only
    /// history (including the original creation and the removal tombstone) is preserved and continues its own
    /// monotonic version sequence. When the live document still exists, the restore is an overwrite and the
    /// version bumps forward from the current value as a normal update would.
    /// </para>
    /// </summary>
    public async Task<T?> Restore<T>(object id, long version, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        this.EnsureTemporal<T>();
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();

        var json = await this.ReadVersionDataAsync(tableName, resolvedId, typeName, version, cancellationToken).ConfigureAwait(false);
        var doc = json != null ? this.MaterializeSnapshot(json, typeInfo) : null;
        if (doc == null)
            return null;

        var versionMapping = this.options.ResolveVersionMapping(typeof(T));
        var current = await this.Get(id, typeInfo, cancellationToken).ConfigureAwait(false);
        // The restored body replaces the live one, but the document was still created when it was — carry the
        // live CreatedAt over; the write below stamps UpdatedAt.
        if (current != null && this.MetadataFor(typeInfo) is { } metadata)
        {
            var live = metadata.GetOrCreate(current);
            metadata.Stamp(doc, live.CreatedAt, live.UpdatedAt, live.TenantId);
        }
        // Blobs are not versioned — restore the fields from history but keep blobs as they are now, so the
        // persisted blob metadata never describes a superseded payload.
        this.RestampBlobsFromCurrent(doc, current);
        // A restore is a real document change; interceptors fire but are flagged Temporal so they can
        // distinguish it from a direct write.
        using (DocumentOperationScope.Push(DocumentOperationSource.Temporal))
        {
            if (current == null)
            {
                await this.Insert(doc, typeInfo, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                // Align the optimistic-concurrency token to the live row so the restore (a deliberate
                // overwrite) isn't rejected as a stale write; Update then bumps it forward.
                versionMapping?.SetVersion(doc, versionMapping.GetVersion(current));
                await this.Update(doc, typeInfo, cancellationToken).ConfigureAwait(false);
            }
        }
        return doc;
    }

    /// <summary>
    /// Returns an RFC 6902 <see cref="JsonPatchDocument{T}"/> describing the change from
    /// <paramref name="fromVersion"/> to <paramref name="toVersion"/> of a document — the temporal
    /// analogue of <see cref="GetDiff{T}"/>. Returns null if either version is missing or is a
    /// removal tombstone (no body to diff). Requires <see cref="DocumentStoreOptions.MapTemporal{T}"/>.
    /// </summary>
    public async Task<JsonPatchDocument<T>?> GetDiffBetween<T>(object id, long fromVersion, long toVersion, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        this.EnsureTemporal<T>();
        var typeInfo = FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var tableName = this.ResolveTableName<T>();
        var typeName = this.ResolveTypeName<T>();

        var fromJson = await this.ReadVersionDataAsync(tableName, resolvedId, typeName, fromVersion, cancellationToken).ConfigureAwait(false);
        var toJson = await this.ReadVersionDataAsync(tableName, resolvedId, typeName, toVersion, cancellationToken).ConfigureAwait(false);
        if (fromJson == null || toJson == null)
            return null;
        return JsonDiff.CreatePatch<T>(fromJson, toJson, this.jsonOptions);
    }

    Task<string?> ReadVersionDataAsync(string tableName, string id, string typeName, long version, CancellationToken ct)
    {
        var sql = this.ApplyTenantToHistorySql(this.provider.BuildHistoryVersionSql(tableName)!);
        return this.ExecuteAsync(tableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = sql;
            AddParameter(cmd, "@id", id);
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@version", version);
            this.AddTenantParam(cmd);
            this.Log(cmd.CommandText);
            // null row -> null; tombstone (NULL Data column) -> DBNull -> null.
            var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return result as string;
        }, ct);
    }

    /// <summary>
    /// True when an external owner (the tenant-per-database store cache) owns this store's lifetime, in which
    /// case <see cref="Dispose"/> is a no-op — see <c>TenantStoreOwnership</c>.
    /// </summary>
    internal bool DisposeSuppressed { get; set; }

    public void Dispose()
    {
        if (!this.DisposeSuppressed)
        {
            this.disposed = true;
            while (this.idleReaders.TryTake(out var reader))
                reader.Dispose();
            this.sharedConnection?.Dispose();
            this.sharedSemaphore?.Dispose();
            GC.SuppressFinalize(this);
        }
    }

    // ── TransactionalDocumentStore ──────────────────────────────────────

    sealed class TransactionalDocumentStore : IDocumentStore, IQueryExecutor, ILockingReadStore, ICommitCallbackSink
    {
        readonly DbConnection connection;
        readonly DbTransaction transaction;
        readonly DocumentStoreOptions options;
        readonly IDatabaseProvider provider;
        readonly JsonSerializerOptions jsonOptions;
        readonly Action<string>? logging;
        readonly IdAccessorCache idCache;
        readonly ChangeBroadcaster broadcaster;
        readonly List<Action> pendingChanges;
        readonly List<Func<CancellationToken, Task>> commitCallbacks = new();

        public void AddCommitCallback(Func<CancellationToken, Task> callback)
        {
            lock (this.commitCallbacks)
                this.commitCallbacks.Add(callback);
        }

        public async Task RunCommitCallbacksAsync(CancellationToken cancellationToken)
        {
            // A callback may register another (it can write through a fresh unit, but not this one): drain until empty.
            var batch = this.TakeCommitCallbacks();
            while (batch.Count > 0)
            {
                foreach (var callback in batch)
                    await callback(cancellationToken).ConfigureAwait(false);
                batch = this.TakeCommitCallbacks();
            }
        }

        List<Func<CancellationToken, Task>> TakeCommitCallbacks()
        {
            lock (this.commitCallbacks)
            {
                var taken = this.commitCallbacks.ToList();
                this.commitCallbacks.Clear();
                return taken;
            }
        }
        readonly DocumentStore parent;

        public JsonSerializerOptions JsonSerializerOptions => this.jsonOptions;

        public TransactionalDocumentStore(
            DbConnection connection,
            DbTransaction transaction,
            DocumentStoreOptions options,
            IDatabaseProvider provider,
            JsonSerializerOptions jsonOptions,
            Action<string>? logging,
            IdAccessorCache idCache,
            ChangeBroadcaster broadcaster,
            List<Action> pendingChanges,
            DocumentStore parent)
        {
            this.connection = connection;
            this.transaction = transaction;
            this.options = options;
            this.provider = provider;
            this.jsonOptions = jsonOptions;
            this.logging = logging;
            this.idCache = idCache;
            this.broadcaster = broadcaster;
            this.pendingChanges = pendingChanges;
            this.parent = parent;
        }

        // Spatial/vector sidecars live on the parent store; a unit-of-work write must maintain them too, using
        // this unit's connection + transaction so the sidecar row commits atomically with the document.
        DocumentStoreSession SidecarSession() => new(this.connection, this.transaction);
        Task SpatialSync<T>(string tableName, string id, string typeName, T document, bool pruneWhenAbsent, CancellationToken ct) where T : class
            => this.parent.SpatialUpsertAsync(this.SidecarSession(), tableName, id, typeName, document, pruneWhenAbsent, ct);
        Task VectorSync<T>(string tableName, string typeName, string id, T document, bool pruneWhenAbsent, CancellationToken ct) where T : class
            => this.parent.VectorUpsertAsync(this.SidecarSession(), tableName, typeName, id, document, pruneWhenAbsent, ct);

        IReadOnlyList<PreparedBlob> PrepareBlobs<T>(T document) where T : class
            => this.parent.PrepareBlobs(typeof(T), document);
        Task BlobSync<T>(string tableName, string id, string typeName, IReadOnlyList<PreparedBlob> blobs, bool prune, CancellationToken ct) where T : class
            => this.parent.BlobSyncAsync(this.SidecarSession(), typeof(T), tableName, id, typeName, blobs, prune, ct);

        void QueueChange<T>(DocumentChangeType changeType, string id, T? document) where T : class
            => this.pendingChanges.Add(() => this.broadcaster.Publish(new DocumentChange<T> { ChangeType = changeType, Id = id, Document = document }));

        // Write-interceptor helpers — mirror DocumentStore so interceptors fire for writes inside a unit.
        DocumentWriteContext? NewWriteContext<T>(DocumentOperation op, string typeName, object? id, T? document, JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
        {
            var pipeline = this.options.Interceptors;
            if (!pipeline.HasPerDoc || DocumentOperationScope.Suppressed)
                return null;
            Func<object, string>? factory = document == null
                ? null
                : doc => SerializeDocument((T)doc, this.FindTypeInfo(jsonTypeInfo), this.jsonOptions);
            // ctx.Store = this transaction-bound store, so a hook's reads/writes ride the unit's connection+txn
            // (uncommitted-row visibility, atomic side effects). ctx.Services = the ambient scope (a request scope
            // via DocumentContext, or the unit's fallback child scope opened in RunUnitAsync).
            return pipeline.NewWrite(op, typeName, id, document, this, DocumentOperationScope.CurrentServices, factory);
        }

        // False when an interceptor cancelled the write — the caller skips it and reports ctx.CancelResult.
        Task<bool> RunBeforeWriteAsync(DocumentWriteContext? ctx, CancellationToken ct)
            => this.options.Interceptors.BeforeWrite(ctx, ct);

        Task RunAfterWriteAsync(DocumentWriteContext? ctx, object? id, int? version, CancellationToken ct)
            => this.options.Interceptors.AfterWrite(ctx, id, version, ct);

        Task AppendHistory(Type documentType, string tableName, string id, string typeName, TemporalOperation operation, string? providedJson, CancellationToken ct)
        {
            var mapping = this.options.ResolveTemporalMapping(documentType);
            return mapping == null
                ? Task.CompletedTask
                : AppendHistoryCoreAsync(this.CreateCommand, this.provider, mapping, tableName, id, typeName, operation, providedJson, this.logging, ct, this.options.TenantIdAccessor?.Invoke());
        }

        void Log(string sql) => this.logging?.Invoke(sql);

        string Qt(string tableName) => this.provider.QuoteTable(tableName);

        string ResolveTypeName<T>() => TypeNameResolver.Resolve(typeof(T), this.options.TypeNameResolution);

        string ResolveTableName<T>() => this.options.ResolveTableName(this.ResolveTypeName<T>());

        JsonTypeInfo<T>? FindTypeInfo<T>(JsonTypeInfo<T>? provided)
            => DocumentStore.FindTypeInfo(provided, this.jsonOptions, this.options.UseReflectionFallback);

        void StampWritten<T>(T document, JsonTypeInfo<T>? typeInfo, DateTimeOffset now, bool inserted) where T : class
            => MetadataSupport.For(typeInfo, this.jsonOptions)?.StampWrite(document, now, inserted ? now : null, this.CurrentTenantId);

        // A body read with MetadataSupport.SelectColumns: deserialize column 0, stamp the envelope timestamps.
        T? ReadDocument<T>(DbDataReader reader, JsonTypeInfo<T>? typeInfo, DocumentMetadataAccessor? metadata) where T : class
        {
            var document = DeserializeDocument(reader.GetString(0), typeInfo, this.jsonOptions);
            MetadataSupport.StampFromReader(metadata, document, reader, 1, this.CurrentTenantId);
            return document;
        }

        DbCommand CreateCommand()
        {
            var cmd = this.connection.CreateCommand();
            cmd.Transaction = this.transaction;
            return cmd;
        }

        // ── IQueryExecutor ──────────────────────────────────────────────

        Task<TResult> IQueryExecutor.ExecuteAsync<TResult>(string tableName, Func<DocumentStoreSession, Task<TResult>> operation, CancellationToken ct)
        {
            return RunAsync();

            async Task<TResult> RunAsync()
            {
                var session = new DocumentStoreSession(this.connection, this.transaction);
                try
                {
                    return await operation(session).ConfigureAwait(false);
                }
                catch (Exception ex) when (this.parent.MatchUniqueViolation(ex, null) is { } unique)
                {
                    throw unique;
                }
            }
        }

        // inside a unit every read uses the unit's own connection, so it sees the unit's uncommitted writes
        Task<TResult> IQueryExecutor.ExecuteReadAsync<TResult>(string tableName, Func<DocumentStoreSession, Task<TResult>> operation, CancellationToken ct)
            => ((IQueryExecutor)this).ExecuteAsync(tableName, operation, ct);

        IAsyncEnumerable<T> IQueryExecutor.ReadStreamAsync<T>(string tableName, Action<DbCommand> configure, Func<string, T> deserialize, CancellationToken ct)
            => ReadRowsInternalAsync(tableName, configure, reader => deserialize(reader.GetString(0)), ct);

        IAsyncEnumerable<T> IQueryExecutor.ReadRowsAsync<T>(string tableName, Action<DbCommand> configure, Func<DbDataReader, T> read, CancellationToken ct)
            => ReadRowsInternalAsync(tableName, configure, read, ct);

        string IQueryExecutor.ResolveTypeName<T>() => this.ResolveTypeName<T>();

        string IQueryExecutor.ResolveTableName<T>() => this.ResolveTableName<T>();

        IdAccessor<T> IQueryExecutor.GetIdAccessor<T>(JsonTypeInfo<T>? typeInfo) => this.idCache.GetOrCreate(typeInfo);

        void IQueryExecutor.AttachBlobLoaders<T>(T document) => this.parent.AttachBlobLoaders(document);

        JsonSerializerOptions IQueryExecutor.JsonOptions => this.jsonOptions;

        Action<string>? IQueryExecutor.Logging => this.logging;

        IDatabaseProvider IQueryExecutor.Provider => this.provider;

        string? IQueryExecutor.TenantFilter => this.options.TenantIdAccessor != null ? " AND TenantId = @tenantId" : null;

        void IQueryExecutor.AddTenantParameter(DbCommand cmd)
        {
            if (this.options.TenantIdAccessor != null)
                AddParameter(cmd, "@tenantId", this.options.TenantIdAccessor());
        }

        void IQueryExecutor.CollectTenantParameter(IDictionary<string, object?> parameters)
        {
            if (this.options.TenantIdAccessor != null)
                parameters["@tenantId"] = this.options.TenantIdAccessor();
        }

        string? IQueryExecutor.CurrentTenantId => this.CurrentTenantId;

        string? CurrentTenantId => this.options.TenantIdAccessor?.Invoke();

        ChangeBroadcaster? IQueryExecutor.Broadcaster => this.broadcaster;

        DocumentStoreOptions IQueryExecutor.Options => this.options;

        bool IQueryExecutor.HasSidecars(Type documentType) => this.parent.HasSidecars(documentType);

        Task<int> IQueryExecutor.DeleteWithSidecarsAsync(DocumentStoreSession session, Type documentType, string tableName, string typeName, Func<DbCommand, string> bindPredicate, CancellationToken ct)
            => this.parent.DeleteWithSidecarsAsync(session, documentType, tableName, typeName, bindPredicate, ct);

        Task<IReadOnlyList<VectorResult<T>>> IQueryExecutor.NearestVectorsAsync<T>(
            ReadOnlyMemory<float> query, int k, Expression<Func<T, bool>>? filter, CancellationToken ct)
            => throw new NotSupportedException(
                "Vector search inside a transaction is not supported. Run NearestVectors against the outer store.");

        Task<IReadOnlyList<FullTextResult<T>>> IQueryExecutor.FullTextSearchAsync<T>(
            string searchText, int maxResults, Expression<Func<T, bool>>? filter, CancellationToken ct)
            => throw new NotSupportedException(
                "Full-text search inside a transaction is not supported. Run FullTextSearch against the outer store.");

        string? GetTenantFilter() => this.options.TenantIdAccessor != null ? " AND TenantId = @tenantId" : null;

        void AppendGlobalFilters<T>(DbCommand cmd, JsonTypeInfo<T>? typeInfo) where T : class
        {
            var filters = this.options.ResolveQueryFilters(typeof(T));
            if (filters.Count == 0)
                return;

            var info = this.FindTypeInfo(typeInfo)
                ?? throw new InvalidOperationException(
                    $"Global query filters for '{typeof(T).Name}' require a JsonTypeInfo<{typeof(T).Name}>.");

            var predicates = filters.Select(f => (Expression<Func<T, bool>>)f.Predicate).ToList();
            var combined = DocumentQuery<T>.CombinePredicates(predicates);
            var (clause, parms) = JsonExpressionVisitor.Translate(combined, info, this.provider, spatialPaths: this.options.Mappings.SpatialJsonPathsFor(typeof(T)));

            var sql = cmd.CommandText.TrimEnd();
            var hasTrailingSemicolon = sql.EndsWith(';');
            if (hasTrailingSemicolon)
                sql = sql.Substring(0, sql.Length - 1).TrimEnd();
            cmd.CommandText = sql + $" AND ({clause})" + (hasTrailingSemicolon ? ";" : "");
            foreach (var kv in parms)
                AddParameter(cmd, kv.Key, kv.Value);
        }

        void AddTenantParam(DbCommand cmd)
        {
            if (this.options.TenantIdAccessor != null)
                AddParameter(cmd, "@tenantId", this.options.TenantIdAccessor());
        }

        async IAsyncEnumerable<T> ReadRowsInternalAsync<T>(
            string tableName,
            Action<DbCommand> configure,
            Func<DbDataReader, T> read,
            [EnumeratorCancellation] CancellationToken ct)
        {
            await using var cmd = this.CreateCommand();
            configure(cmd);
            this.Log(cmd.CommandText);
            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
                yield return read(reader);
        }

        // ── Query<T>() ─────────────────────────────────────────────────

        public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
        {
            return new DocumentQuery<T>(this, FindTypeInfo(jsonTypeInfo));
        }

        // ── CRUD ────────────────────────────────────────────────────────

        async Task<DateTimeOffset> InsertCoreAsync(string tableName, string id, string typeName, string json, CancellationToken ct)
        {
            var now = MetadataSupport.UtcNowMicroseconds();
            await using var cmd = this.CreateCommand();
            if (this.options.TenantIdAccessor != null)
            {
                var insertSql = this.provider.BuildInsertSql(tableName);
                cmd.CommandText = insertSql
                    .Replace("(Id, TypeName, Data, CreatedAt, UpdatedAt)", "(Id, TypeName, TenantId, Data, CreatedAt, UpdatedAt)")
                    // Match only the leading "(@id, @typeName," so the substitution survives providers
                // that wrap @data in a cast (Postgres → CAST(@data AS JSONB), DuckDB → CAST(@data AS JSON)).
                .Replace("(@id, @typeName,", "(@id, @typeName, @tenantId,");
                AddParameter(cmd, "@tenantId", this.options.TenantIdAccessor());
            }
            else
            {
                cmd.CommandText = this.provider.BuildInsertSql(tableName);
            }
            AddParameter(cmd, "@id", id);
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@data", json);
            AddParameter(cmd, "@now", now);
            this.Log(cmd.CommandText);
            try
            {
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (this.provider.IsDuplicateKeyException(ex))
            {
                throw this.parent.DuplicateInsertException(ex, typeName, id);
            }
            return now;
        }

        async Task<DateTimeOffset> UpdateCoreAsync(string tableName, string id, string typeName, string json, int? expectedVersion, string? versionJsonPath, Action<DbCommand>? appendFilters, CancellationToken ct)
        {
            var now = MetadataSupport.UtcNowMicroseconds();
            await using var cmd = this.CreateCommand();
            cmd.CommandText = this.provider.BuildUpdateSql(tableName);
            if (this.options.TenantIdAccessor != null)
            {
                cmd.CommandText = cmd.CommandText.Replace(
                    "WHERE Id = @id AND TypeName = @typeName",
                    "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
                AddParameter(cmd, "@tenantId", this.options.TenantIdAccessor());
            }
            if (expectedVersion != null && versionJsonPath != null)
            {
                cmd.CommandText = cmd.CommandText.TrimEnd().TrimEnd(';')
                    // Use JsonExtractTyped so providers like PostgreSQL emit an explicit cast on the
                // extracted text (Data #>> '{Version}'::BIGINT); a bare extract returns text and
                // PG rejects "text = integer" with a 42883 operator-not-exist error.
                + $" AND {this.provider.JsonExtractTyped("Data", versionJsonPath, typeof(int))} = @expectedVersion;";
                AddParameter(cmd, "@expectedVersion", expectedVersion.Value);
            }
            AddParameter(cmd, "@id", id);
            AddParameter(cmd, "@typeName", typeName);
            AddParameter(cmd, "@data", json);
            AddParameter(cmd, "@now", now);
            appendFilters?.Invoke(cmd);
            this.Log(cmd.CommandText);
            var rows = await this.ExecuteWriteAsync(cmd, id, ct).ConfigureAwait(false);
            if (rows == 0)
            {
                if (expectedVersion != null)
                    throw new ConcurrencyException(typeName, id, expectedVersion.Value);

                throw new InvalidOperationException(
                    $"No document of type '{typeName}' with Id '{id}' was found to update.");
            }
            return now;
        }

        // An explicit transaction's store is called directly by the caller rather than through the parent's
        // ExecuteAsync, so its write statements translate a unique index violation themselves.
        async Task<int> ExecuteWriteAsync(DbCommand cmd, string? id, CancellationToken ct)
        {
            try
            {
                return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (this.parent.MatchUniqueViolation(ex, id) is { } unique)
            {
                throw unique;
            }
        }

        async Task<DateTimeOffset> UpsertMergeCoreAsync(string tableName, string id, string typeName, string json, int? expectedVersion, string? versionJsonPath, CancellationToken ct)
        {
            json = StripNullProperties(json);
            var now = MetadataSupport.UtcNowMicroseconds();

            if (this.parent.UseNativeUpsert(typeName, expectedVersion))
            {
                await using var cmd = this.CreateCommand();
                cmd.CommandText = this.provider.BuildUpsertMergeSql(tableName);
                AddParameter(cmd, "@id", id);
                AddParameter(cmd, "@typeName", typeName);
                AddParameter(cmd, "@data", json);
                AddParameter(cmd, "@now", now);
                this.Log(cmd.CommandText);
                try
                {
                    await this.ExecuteWriteAsync(cmd, id, ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (this.provider.IsDuplicateKeyException(ex))
                {
                    // A lost MERGE insert race (see the root store); the statement failed alone, so retry it.
                    await this.ExecuteWriteAsync(cmd, id, ct).ConfigureAwait(false);
                }
                return now;
            }

            // Read-merge-write (PG / SQL Server, and versioned or tenant-scoped upserts). The outer transaction already
            // provides isolation; the row lock from BuildSelectDataForUpdateSql blocks
            // concurrent writers within that transaction's scope.
            try
            {
                await UpsertMergeFallbackAsync(
                    this.connection, this.transaction, this.provider, this.options.TenantIdAccessor,
                    tableName, id, typeName, json, now, expectedVersion, versionJsonPath,
                    this.Log, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (this.parent.MatchUniqueViolation(ex, id) is { } unique)
            {
                throw unique;
            }
            return now;
        }

        async Task<bool> SetPropertyCoreAsync(string tableName, string id, string typeName, string jsonPath, object? value, Action<DbCommand>? appendFilters, CancellationToken ct)
        {
            var now = MetadataSupport.UtcNowMicroseconds();
            await using var cmd = this.CreateCommand();
            cmd.CommandText = this.provider.BuildSetPropertySql(tableName);
            if (this.options.TenantIdAccessor != null)
            {
                cmd.CommandText = cmd.CommandText.Replace(
                    "WHERE Id = @id AND TypeName = @typeName",
                    "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
                AddParameter(cmd, "@tenantId", this.options.TenantIdAccessor());
            }
            AddParameter(cmd, "@path", "$." + jsonPath);
            AddParameter(cmd, "@value", this.provider.FormatPropertyValue(NormalizeUpdateValue(value, this.jsonOptions)));
            AddParameter(cmd, "@now", now);
            AddParameter(cmd, "@id", id);
            AddParameter(cmd, "@typeName", typeName);
            appendFilters?.Invoke(cmd);
            this.Log(cmd.CommandText);
            var rows = await this.ExecuteWriteAsync(cmd, id, ct).ConfigureAwait(false);
            return rows > 0;
        }

        async Task<bool> RemovePropertyCoreAsync(string tableName, string id, string typeName, string jsonPath, Action<DbCommand>? appendFilters, CancellationToken ct)
        {
            var now = MetadataSupport.UtcNowMicroseconds();
            await using var cmd = this.CreateCommand();
            cmd.CommandText = this.provider.BuildRemovePropertySql(tableName);
            if (this.options.TenantIdAccessor != null)
            {
                cmd.CommandText = cmd.CommandText.Replace(
                    "WHERE Id = @id AND TypeName = @typeName",
                    "WHERE Id = @id AND TypeName = @typeName AND TenantId = @tenantId");
                AddParameter(cmd, "@tenantId", this.options.TenantIdAccessor());
            }
            AddParameter(cmd, "@path", "$." + jsonPath);
            AddParameter(cmd, "@now", now);
            AddParameter(cmd, "@id", id);
            AddParameter(cmd, "@typeName", typeName);
            appendFilters?.Invoke(cmd);
            this.Log(cmd.CommandText);
            var rows = await this.ExecuteWriteAsync(cmd, id, ct).ConfigureAwait(false);
            return rows > 0;
        }

        async Task<string> GenerateIdAsync(IdKind kind, string tableName, string typeName, CancellationToken ct)
        {
            switch (kind)
            {
                case IdKind.Guid:
                    return Guid.NewGuid().ToString("N");

                case IdKind.String:
                    return Guid.NewGuid().ToString();

                case IdKind.Int:
                case IdKind.Long:
                    await using (var cmd = this.CreateCommand())
                    {
                        cmd.CommandText = this.provider.BuildMaxIdSql(tableName);
                        AddParameter(cmd, "@typeName", typeName);
                        this.Log(cmd.CommandText);
                        var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                        var max = result is DBNull || result is null ? 0L : Convert.ToInt64(result);
                        return (max + 1).ToString();
                    }

                default:
                    throw new InvalidOperationException($"Unsupported Id kind: {kind}");
            }
        }

        Internal.VersionMapping? ResolveVersionMapping<T>() => this.options.ResolveVersionMapping(typeof(T));

        public async Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var accessor = this.idCache.GetOrCreate(typeInfo);
            var tableName = this.ResolveTableName<T>();
            var versionMapping = this.ResolveVersionMapping<T>();

            var insertTypeName = this.ResolveTypeName<T>();
            // The BeforeWrite interceptor runs here (same order as the non-tx Insert), so a unit-of-work /
            // batch-fallback insert of a vector type still generates its auto-embed embedding.
            var ctx = this.NewWriteContext(DocumentOperation.Insert, insertTypeName, null, document, jsonTypeInfo);
            if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
                return;
            if (ctx?.Document is T mutated)
                document = mutated;

            string id;
            if (accessor.IsDefaultId(document))
            {
                if (accessor.Kind == IdKind.Custom)
                {
                    id = accessor.GenerateOrThrow();
                }
                else if (accessor.Kind == IdKind.String)
                {
                    throw new InvalidOperationException(
                        $"Insert requires a non-empty string Id on '{typeof(T).Name}'. " +
                        "String Id properties are not auto-generated during Insert.");
                }
                else
                {
                    var typeName = this.ResolveTypeName<T>();
                    id = await this.GenerateIdAsync(accessor.Kind, tableName, typeName, cancellationToken).ConfigureAwait(false);
                }
                accessor.SetId(document, id);
            }
            else
            {
                id = accessor.GetIdAsString(document);
            }
            versionMapping?.SetVersion(document, 1);
            var preparedBlobs = this.PrepareBlobs(document);
            var json = SerializeDocument(document, typeInfo, this.jsonOptions);
            var written = await this.InsertCoreAsync(tableName, id, insertTypeName, json, cancellationToken).ConfigureAwait(false);
            this.StampWritten(document, typeInfo, written, inserted: true);
            await this.BlobSync<T>(tableName, id, insertTypeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
            await this.SpatialSync(tableName, id, insertTypeName, document, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.VectorSync(tableName, insertTypeName, id, document, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.AppendHistory(typeof(T), tableName, id, insertTypeName, TemporalOperation.Inserted, json, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(document) ?? 1, cancellationToken).ConfigureAwait(false);
            this.QueueChange(DocumentChangeType.Inserted, id, document);
        }

        public async Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var docList = documents as IReadOnlyList<T> ?? documents.ToList();
            if (docList.Count == 0)
                return 0;

            // Same gate as the root store: the multi-row insert carries no tenant column, sidecar sync, temporal
            // history or per-document interceptors, so any type needing one of those inserts document by document.
            if (!IsBatchFastEligible(this.options, typeof(T)))
            {
                foreach (var document in docList)
                    await this.Insert(document, typeInfo, cancellationToken).ConfigureAwait(false);
                return docList.Count;
            }

            var accessor = this.idCache.GetOrCreate(typeInfo);
            var tableName = this.ResolveTableName<T>();
            var typeName = this.ResolveTypeName<T>();
            var count = await BatchInsertCoreAsync(
                tableName, typeName, docList, accessor, typeInfo,
                this.jsonOptions, this.logging, this.provider,
                this.CreateCommand,
                this.GenerateIdAsync,
                null,
                this.options.Mappings.ResolveUniqueIndexes(typeof(T)),
                cancellationToken
            ).ConfigureAwait(false);

            foreach (var document in docList)
                this.QueueChange(DocumentChangeType.Inserted, accessor.GetIdAsString(document), document);
            return count;
        }

        public async Task Update<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var accessor = this.idCache.GetOrCreate(typeInfo);
            var versionMapping = this.ResolveVersionMapping<T>();
            var typeName = this.ResolveTypeName<T>();

            var ctx = this.NewWriteContext(DocumentOperation.Update, typeName, null, document, jsonTypeInfo);
            if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
                return;
            if (ctx?.Document is T mutated)
                document = mutated;

            if (accessor.IsDefaultId(document))
                throw new InvalidOperationException(
                    $"Update requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling Update.");

            var id = accessor.GetIdAsString(document);

            int? expectedVersion = null;
            if (versionMapping != null)
            {
                expectedVersion = versionMapping.GetVersion(document);
                versionMapping.SetVersion(document, expectedVersion.Value + 1);
            }

            var preparedBlobs = this.PrepareBlobs(document);
            var json = SerializeDocument(document, typeInfo, this.jsonOptions);
            var updateTableName = this.ResolveTableName<T>();
            var written = await this.UpdateCoreAsync(updateTableName, id, typeName, json, expectedVersion, versionMapping?.JsonPath, cmd => this.AppendGlobalFilters(cmd, typeInfo), cancellationToken).ConfigureAwait(false);
            this.StampWritten(document, typeInfo, written, inserted: false);
            await this.BlobSync<T>(updateTableName, id, typeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
            await this.SpatialSync(updateTableName, id, typeName, document, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.VectorSync(updateTableName, typeName, id, document, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.AppendHistory(typeof(T), updateTableName, id, typeName, TemporalOperation.Updated, json, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(document), cancellationToken).ConfigureAwait(false);
            this.QueueChange(DocumentChangeType.Updated, id, document);
        }

        public async Task Upsert<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var accessor = this.idCache.GetOrCreate(typeInfo);
            var versionMapping = this.ResolveVersionMapping<T>();
            var typeName = this.ResolveTypeName<T>();

            // The BeforeWrite interceptor runs here (same order as the non-tx Upsert), so an upsert of a vector
            // type inside a unit (or via the implicit one-op unit) still auto-embeds.
            var ctx = this.NewWriteContext(DocumentOperation.Upsert, typeName, null, patch, jsonTypeInfo);
            if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
                return;
            if (ctx?.Document is T mutated)
                patch = mutated;

            if (accessor.IsDefaultId(patch))
                throw new InvalidOperationException(
                    $"Upsert requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling Upsert.");

            var id = accessor.GetIdAsString(patch);

            int? expectedVersion = null;
            if (versionMapping != null)
            {
                expectedVersion = versionMapping.GetVersion(patch);
                if (expectedVersion > 0)
                    versionMapping.SetVersion(patch, expectedVersion.Value + 1);
                else
                    versionMapping.SetVersion(patch, 1);
            }

            var preparedBlobs = this.PrepareBlobs(patch);
            var json = this.parent.StripUnsetVector<T>(SerializeDocument(patch, typeInfo, this.jsonOptions));
            var upsertTableName = this.ResolveTableName<T>();
            var written = await this.UpsertMergeCoreAsync(upsertTableName, id, typeName, json, expectedVersion > 0 ? expectedVersion : null, versionMapping?.JsonPath, cancellationToken).ConfigureAwait(false);
            this.StampWritten(patch, typeInfo, written, inserted: false);
            await this.BlobSync<T>(upsertTableName, id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
            await this.SpatialSync(upsertTableName, id, typeName, patch, pruneWhenAbsent: false, cancellationToken).ConfigureAwait(false);
            await this.VectorSync(upsertTableName, typeName, id, patch, pruneWhenAbsent: false, cancellationToken).ConfigureAwait(false);
            await this.AppendHistory(typeof(T), upsertTableName, id, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(patch), cancellationToken).ConfigureAwait(false);
            this.QueueChange(DocumentChangeType.Updated, id, patch);
        }

        // RFC 7396 merge-update (Update(patch: true)) on the unit's pinned connection — the transaction-bound
        // twin of DocumentStore.Update(patch: true). Lets a single merge-update with per-doc interceptors run as
        // an implicit one-op unit so ctx.Store is transaction-visible. Reuses the parent's merge/replace core.
        internal async Task UpdateMerge<T>(T document, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var accessor = this.idCache.GetOrCreate(typeInfo);
            var versionMapping = this.ResolveVersionMapping<T>();
            var typeName = this.ResolveTypeName<T>();

            var ctx = this.NewWriteContext(DocumentOperation.Update, typeName, null, document, jsonTypeInfo);
            if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
                return;
            if (ctx?.Document is T mutated)
                document = mutated;
            this.parent.ValidateVectorDimensions(document);

            if (accessor.IsDefaultId(document))
                throw new InvalidOperationException(
                    $"Update requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling Update.");
            var id = accessor.GetIdAsString(document);
            var tableName = this.ResolveTableName<T>();

            int? expectedVersion = null;
            if (versionMapping != null)
            {
                expectedVersion = versionMapping.GetVersion(document);
                if (expectedVersion > 0)
                    versionMapping.SetVersion(document, expectedVersion.Value + 1);
            }
            var preparedBlobs = this.PrepareBlobs(document);
            var json = this.parent.StripUnsetVector<T>(SerializeDocument(document, typeInfo, this.jsonOptions));
            if (versionMapping != null && !(expectedVersion > 0))
                json = RemoveJsonProperty(json, versionMapping.JsonPath);
            var written = await this.parent.MergeOrReplaceCoreAsync(this.SidecarSession(), tableName, id, typeName, json, expectedVersion > 0 ? expectedVersion : null, versionMapping?.JsonPath, merge: true, insertIfMissing: false, cancellationToken).ConfigureAwait(false);
            this.StampWritten(document, typeInfo, written, inserted: false);
            await this.BlobSync<T>(tableName, id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
            await this.SpatialSync(tableName, id, typeName, document, pruneWhenAbsent: false, cancellationToken).ConfigureAwait(false);
            await this.VectorSync(tableName, typeName, id, document, pruneWhenAbsent: false, cancellationToken).ConfigureAwait(false);
            await this.AppendHistory(typeof(T), tableName, id, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(document), cancellationToken).ConfigureAwait(false);
            this.QueueChange(DocumentChangeType.Updated, id, document);
        }

        // Wholesale replace-on-upsert (Upsert(patchIfUpdate: false)) on the unit's pinned connection — the
        // transaction-bound twin of DocumentStore.Upsert(patchIfUpdate: false).
        internal async Task UpsertReplace<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var accessor = this.idCache.GetOrCreate(typeInfo);
            var versionMapping = this.ResolveVersionMapping<T>();
            var typeName = this.ResolveTypeName<T>();

            var ctx = this.NewWriteContext(DocumentOperation.Upsert, typeName, null, patch, jsonTypeInfo);
            if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
                return;
            if (ctx?.Document is T mutated)
                patch = mutated;
            this.parent.ValidateVectorDimensions(patch);

            if (accessor.IsDefaultId(patch))
                throw new InvalidOperationException(
                    $"Upsert requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling Upsert.");
            var id = accessor.GetIdAsString(patch);
            var tableName = this.ResolveTableName<T>();

            int? expectedVersion = null;
            if (versionMapping != null)
            {
                expectedVersion = versionMapping.GetVersion(patch);
                if (expectedVersion > 0)
                    versionMapping.SetVersion(patch, expectedVersion.Value + 1);
                else
                    versionMapping.SetVersion(patch, 1);
            }
            var preparedBlobs = this.PrepareBlobs(patch);
            var json = SerializeDocument(patch, typeInfo, this.jsonOptions);
            var written = await this.parent.MergeOrReplaceCoreAsync(this.SidecarSession(), tableName, id, typeName, json, expectedVersion > 0 ? expectedVersion : null, versionMapping?.JsonPath, merge: false, insertIfMissing: true, cancellationToken).ConfigureAwait(false);
            this.StampWritten(patch, typeInfo, written, inserted: false);
            await this.BlobSync<T>(tableName, id, typeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
            await this.SpatialSync(tableName, id, typeName, patch, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.VectorSync(tableName, typeName, id, patch, pruneWhenAbsent: true, cancellationToken).ConfigureAwait(false);
            await this.AppendHistory(typeof(T), tableName, id, typeName, TemporalOperation.Updated, json, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(ctx, id, versionMapping?.GetVersion(patch), cancellationToken).ConfigureAwait(false);
            this.QueueChange(DocumentChangeType.Updated, id, patch);
        }

        public async Task<int> BatchUpsert<T>(IEnumerable<T> patches, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var accessor = this.idCache.GetOrCreate(typeInfo);
            var tableName = this.ResolveTableName<T>();
            var typeName = this.ResolveTypeName<T>();
            var list = patches as IReadOnlyList<T> ?? patches.ToList();
            if (list.Count == 0)
                return 0;

            if (this.provider.SupportsBatchUpsert && IsBatchFastEligible(this.options, typeof(T)))
            {
                foreach (var patch in list)
                    if (accessor.IsDefaultId(patch))
                        throw new InvalidOperationException(
                            $"Upsert requires a non-default Id on the document. " +
                            $"Set the Id property on '{typeof(T).Name}' before calling BatchUpsert.");
                await BatchUpsertFastCoreAsync(tableName, typeName, list, accessor, typeInfo, this.jsonOptions, this.logging, this.provider, this.CreateCommand, cancellationToken).ConfigureAwait(false);
                foreach (var patch in list)
                    this.QueueChange(DocumentChangeType.Updated, accessor.GetIdAsString(patch), patch);
                return list.Count;
            }

            foreach (var patch in list)
                await this.Upsert(patch, typeInfo, cancellationToken).ConfigureAwait(false);
            return list.Count;
        }

        public async Task<int> BatchUpdate<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var list = documents as IReadOnlyList<T> ?? documents.ToList();
            if (list.Count == 0)
                return 0;
            foreach (var document in list)
                await this.Update(document, typeInfo, cancellationToken).ConfigureAwait(false);
            return list.Count;
        }

        public async Task<int> BatchRemove<T>(IEnumerable<object> ids, CancellationToken cancellationToken = default) where T : class
        {
            var accessor = this.idCache.GetOrCreate<T>(null);
            var tableName = this.ResolveTableName<T>();
            var typeName = this.ResolveTypeName<T>();
            var idList = ids as IReadOnlyList<object> ?? ids.ToList();
            if (idList.Count == 0)
                return 0;

            if (IsBatchFastEligible(this.options, typeof(T)))
            {
                var resolved = new List<string>(idList.Count);
                foreach (var id in idList)
                    resolved.Add(accessor.ResolveId(id));
                var n = await BatchDeleteByIdsCoreAsync(tableName, typeName, resolved, this.CreateCommand, this.provider, this.logging, cancellationToken).ConfigureAwait(false);
                if (n > 0)
                    foreach (var id in resolved)
                        this.QueueChange<T>(DocumentChangeType.Removed, id, null);
                return n;
            }

            var removed = 0;
            foreach (var id in idList)
                if (await this.Remove<T>(id, cancellationToken).ConfigureAwait(false))
                    removed++;
            return removed;
        }

        public async Task<bool> SetProperty<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
            if (this.parent.PropertyWriteNeedsDocument(typeof(T)))
                return await this.RewritePropertyAsync(id, jsonPath, remove: false, value, typeInfo, cancellationToken).ConfigureAwait(false);

            var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
            var tableName = this.ResolveTableName<T>();
            var typeName = this.ResolveTypeName<T>();
            var updated = await this.SetPropertyCoreAsync(tableName, resolvedId, typeName, jsonPath, value, cmd => this.AppendGlobalFilters(cmd, typeInfo), cancellationToken).ConfigureAwait(false);
            if (updated)
            {
                await this.AppendHistory(typeof(T), tableName, resolvedId, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
                this.QueueChange<T>(DocumentChangeType.Updated, resolvedId, null);
            }
            return updated;
        }

        public async Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
            if (this.parent.PropertyWriteNeedsDocument(typeof(T)))
                return await this.RewritePropertyAsync(id, jsonPath, remove: true, null, typeInfo, cancellationToken).ConfigureAwait(false);

            var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
            var tableName = this.ResolveTableName<T>();
            var typeName = this.ResolveTypeName<T>();
            var updated = await this.RemovePropertyCoreAsync(tableName, resolvedId, typeName, jsonPath, cmd => this.AppendGlobalFilters(cmd, typeInfo), cancellationToken).ConfigureAwait(false);
            if (updated)
            {
                await this.AppendHistory(typeof(T), tableName, resolvedId, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
                this.QueueChange<T>(DocumentChangeType.Updated, resolvedId, null);
            }
            return updated;
        }

        // The whole-document form of SetProperty/RemoveProperty (see PropertyWriteNeedsDocument): read under a row
        // lock — tenant and global query filters apply, so a hidden document reports false — change the property, and
        // save through Update, which checks and bumps the version, re-syncs spatial/vector sidecars, appends history
        // and runs the write interceptors.
        async Task<bool> RewritePropertyAsync<T>(object id, string jsonPath, bool remove, object? value, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
        {
            var current = await this.GetWithLock(id, LockMode.Update, typeInfo, ct).ConfigureAwait(false);
            if (current == null)
                return false;

            var json = ApplyPropertyWrite(SerializeDocument(current, typeInfo, this.jsonOptions), jsonPath, remove, value, this.jsonOptions);
            var changed = DeserializeDocument(json, typeInfo, this.jsonOptions)!;
            await this.Update(changed, typeInfo, ct).ConfigureAwait(false);
            return true;
        }

        public async Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
            var tableName = this.ResolveTableName<T>();
            var metadata = MetadataSupport.For(typeInfo, this.jsonOptions);
            await using var cmd = this.CreateCommand();
            var sql = $"SELECT {MetadataSupport.SelectColumns(metadata)} FROM {Qt(tableName)} WHERE Id = @id AND TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            this.AppendGlobalFilters(cmd, typeInfo);

            this.Log(cmd.CommandText);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) && !reader.IsDBNull(0)
                ? this.ReadDocument(reader, typeInfo, metadata)
                : null;
        }

        /// <summary>
        /// The <see cref="LockMode"/> read. Identical to <see cref="Get{T}"/> except for the provider's
        /// locking syntax: a table hint spliced after the FROM (SQL Server) or a clause appended after
        /// everything else (<c>FOR UPDATE</c> elsewhere). Both are empty on engines where the transaction
        /// boundary is already the lock, which makes this a no-op read there rather than a broken one.
        /// </summary>
        public async Task<T?> GetWithLock<T>(object id, LockMode lockMode, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
            var tableName = this.ResolveTableName<T>();
            var metadata = MetadataSupport.For(typeInfo, this.jsonOptions);
            await using var cmd = this.CreateCommand();
            var sql = $"SELECT {MetadataSupport.SelectColumns(metadata)} FROM {Qt(tableName)}{this.provider.BuildLockTableHint(lockMode)} WHERE Id = @id AND TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            this.AppendGlobalFilters(cmd, typeInfo);
            // Last, and only after the filters: AppendGlobalFilters splices ` AND (…)` onto the end of the
            // statement, so a lock clause added any earlier would end up in front of a WHERE fragment.
            AppendLockClause(cmd, this.provider.BuildLockClause(lockMode));

            this.Log(cmd.CommandText);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) && !reader.IsDBNull(0)
                ? this.ReadDocument(reader, typeInfo, metadata)
                : null;
        }

        public async Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
            var tableName = this.ResolveTableName<T>();
            await using var cmd = this.CreateCommand();
            var sql = $"SELECT Data FROM {Qt(tableName)} WHERE Id = @id AND TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            this.AppendGlobalFilters(cmd, typeInfo);

            this.Log(cmd.CommandText);
            var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is not string originalJson)
                return null;

            var modifiedJson = SerializeDocument(modified, typeInfo, this.jsonOptions);
            return JsonDiff.CreatePatch<T>(originalJson, modifiedJson, this.jsonOptions);
        }

        // ── String-based query ──────────────────────────────────────────

        public async Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var tableName = this.ResolveTableName<T>();
            var metadata = MetadataSupport.For(typeInfo, this.jsonOptions);
            await using var cmd = this.CreateCommand();
            var sql = $"SELECT {MetadataSupport.SelectColumns(metadata)} FROM {Qt(tableName)} WHERE TypeName = @typeName{GetTenantFilter() ?? ""} AND ({whereClause})";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            BindParameters(cmd, parameters);
            this.AppendGlobalFilters(cmd, typeInfo);
            this.Log(cmd.CommandText);
            return await ReadRowListAsync<T>(cmd, reader => this.ReadDocument(reader, typeInfo, metadata)!, cancellationToken).ConfigureAwait(false);
        }

        // ── String-based streaming ──────────────────────────────────────

        public async IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, [EnumeratorCancellation] CancellationToken cancellationToken = default) where T : class
        {
            var typeInfo = FindTypeInfo(jsonTypeInfo);
            var tableName = this.ResolveTableName<T>();
            var metadata = MetadataSupport.For(typeInfo, this.jsonOptions);
            await using var cmd = this.CreateCommand();
            var sql = $"SELECT {MetadataSupport.SelectColumns(metadata)} FROM {Qt(tableName)} WHERE TypeName = @typeName{GetTenantFilter() ?? ""} AND ({whereClause})";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            BindParameters(cmd, parameters);
            this.AppendGlobalFilters(cmd, typeInfo);

            this.Log(cmd.CommandText);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                yield return this.ReadDocument(reader, typeInfo, metadata)!;
        }

        // ── Count / Remove / Clear ──────────────────────────────────────

        public async Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        {
            var tableName = this.ResolveTableName<T>();
            await using var cmd = this.CreateCommand();
            var sql = $"SELECT COUNT(*) FROM {Qt(tableName)} WHERE TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            if (!string.IsNullOrWhiteSpace(whereClause))
                sql += $" AND ({whereClause})";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", this.ResolveTypeName<T>());
            this.AddTenantParam(cmd);
            BindParameters(cmd, parameters);
            this.AppendGlobalFilters<T>(cmd, null);

            this.Log(cmd.CommandText);
            var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return Convert.ToInt32(result);
        }

        public async Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
        {
            var resolvedId = this.idCache.GetOrCreate<T>(null).ResolveId(id);
            var tableName = this.ResolveTableName<T>();
            var typeName = this.ResolveTypeName<T>();
            var ctx = this.NewWriteContext<T>(DocumentOperation.Delete, typeName, id, null);
            if (!await this.RunBeforeWriteAsync(ctx, cancellationToken).ConfigureAwait(false))
                return ctx!.CancelResult;
            int rows;
            await using (var cmd = this.CreateCommand())
            {
                var sql = $"DELETE FROM {Qt(tableName)} WHERE Id = @id AND TypeName = @typeName";
                sql += GetTenantFilter() ?? "";
                cmd.CommandText = sql + ";";
                AddParameter(cmd, "@id", resolvedId);
                AddParameter(cmd, "@typeName", typeName);
                this.AddTenantParam(cmd);
                this.AppendGlobalFilters<T>(cmd, null);
                this.Log(cmd.CommandText);
                rows = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
            if (rows > 0)
            {
                await this.parent.DeleteSidecarsAsync(this.SidecarSession(), typeof(T), tableName, typeName, resolvedId, cancellationToken).ConfigureAwait(false);
                await this.AppendHistory(typeof(T), tableName, resolvedId, typeName, TemporalOperation.Removed, null, cancellationToken).ConfigureAwait(false);
                await this.RunAfterWriteAsync(ctx, id, null, cancellationToken).ConfigureAwait(false);
                this.QueueChange<T>(DocumentChangeType.Removed, resolvedId, null);
            }
            return rows > 0;
        }

        public async Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
        {
            var tableName = this.ResolveTableName<T>();
            var typeName = this.ResolveTypeName<T>();

            // Bulk interceptors run here as on the root store — soft delete turns this Clear into a flag update — with
            // ctx.Store bound to this transaction so a replacement write commits (or rolls back) with the unit.
            var pipeline = this.options.Interceptors;
            var bulkCtx = pipeline.NewBulk<T>(DocumentOperation.Clear, typeName);
            if (bulkCtx != null)
                bulkCtx.Store = this;
            if (!await pipeline.BeforeBulk(bulkCtx, cancellationToken).ConfigureAwait(false))
                return bulkCtx!.CancelAffected;

            // A tenant or a global query filter narrows the delete, which the by-type sidecar clears can't follow.
            var scoped = (this.options.TenantIdAccessor != null || this.options.ResolveQueryFilters(typeof(T)).Count > 0)
                && this.parent.HasSidecars(typeof(T));
            int rows;
            if (scoped)
            {
                rows = await this.parent.DeleteWithSidecarsAsync(this.SidecarSession(), typeof(T), tableName, typeName, this.parent.BindClearPredicate<T>, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await using var cmd = this.CreateCommand();
                var sql = $"DELETE FROM {Qt(tableName)} WHERE TypeName = @typeName";
                sql += GetTenantFilter() ?? "";
                cmd.CommandText = sql + ";";
                AddParameter(cmd, "@typeName", typeName);
                this.AppendGlobalFilters<T>(cmd, null);
                this.AddTenantParam(cmd);
                this.Log(cmd.CommandText);
                rows = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                if (rows > 0)
                    await this.parent.ClearSidecarsAsync(this.SidecarSession(), typeof(T), tableName, typeName, cancellationToken).ConfigureAwait(false);
            }
            await pipeline.AfterBulk(bulkCtx, rows, cancellationToken).ConfigureAwait(false);
            if (rows > 0)
                this.QueueChange<T>(DocumentChangeType.Cleared, "", null);
            return rows;
        }

        public IDocumentSession OpenSession()
            => throw new InvalidOperationException("Nested sessions / units of work are not supported inside a transaction.");
        public IDocumentSession OpenSession(IServiceProvider scope)
            => throw new InvalidOperationException("Nested sessions / units of work are not supported inside a transaction.");

        // ── JSON collections — not supported inside a unit of work ──────
        // These are a store-level feature; UnitOfWork buffers typed operations only.

        const string JsonLaneInUnitError =
            "JSON collections (store.Collection) are not available inside a UnitOfWork. Use session.Store.Collection(...).";

        public IJsonDocumentCollection Collection(string name, string idProperty = "id")
            => throw new NotSupportedException(JsonLaneInUnitError);

        public IJsonDocumentCollection Collection(Type type)
            => throw new NotSupportedException(JsonLaneInUnitError);
    }
}
