using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using Azure;
using Azure.Data.Tables;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.Query;

namespace Shiny.DocumentDb.AzureTable;

/// <summary>
/// Azure Table Storage (and Cosmos DB Table API) implementation of <see cref="IDocumentStore"/>.
/// Documents are stored in a single table with <c>PartitionKey = typeName</c> and <c>RowKey = id</c>.
/// Rich queries evaluate client-side (LiteDB model) after a single-partition native query; optimistic
/// concurrency is backed by the Table <c>ETag</c> (If-Match).
/// </summary>
public partial class AzureTableDocumentStore : DocumentProviderBase, IDocumentStore, IDocumentMaintenance, IObservableDocumentStore, IUnitOfWorkEngine, IDisposable, IAsyncDisposable
{
    /// <inheritdoc />
    public JsonSerializerOptions JsonSerializerOptions => this.jsonOptions;

    // Azure Table caps a single String property at 64 KiB (32 K UTF-16 chars) and a whole entity at 1 MB.
    // Guard the serialized body against the per-property cap with a clear error instead of a raw storage 413.
    const int MaxBodyChars = 32 * 1024;
    const int TransactionChunkSize = 100;

    readonly AzureTableDocumentStoreOptions options;
    readonly TableClient table;
    readonly TableClient blobTable;
    readonly JsonSerializerOptions jsonOptions;
    readonly IdAccessorCache idCache;
    Action<string>? logging;
    readonly SemaphoreSlim initSemaphore = new(1, 1);
    readonly Dictionary<Type, IReadOnlyList<IndexedMapping>> indexedMappings = new();
    // AsyncLocal (not a plain field) so concurrent units of work and direct writes each buffer change
    // notifications independently and don't clobber one another.
    bool tableInitialized;

    /// <summary>Constructs the store and wires DI-registered interceptors from <paramref name="serviceProvider"/>
    /// (so container-registered <see cref="IDocumentInterceptor"/>s fire alongside options-registered ones, and a
    /// scoped interceptor can resolve <see cref="DocumentWriteContext.Services"/>).</summary>
    public AzureTableDocumentStore(AzureTableDocumentStoreOptions options, IServiceProvider serviceProvider) : this(options)
    {
        this.AttachServiceProvider(serviceProvider);
        this.logging = DocumentStoreLogging.Compose(this.logging, this.Logger);
    }

    public AzureTableDocumentStore(AzureTableDocumentStoreOptions options)
    {
        this.options = options;
        this.jsonOptions = options.JsonSerializerOptions ?? new JsonSerializerOptions(DocumentStoreDefaults.JsonSerializerOptions);
        this.logging = options.Logging;
        this.idCache = new IdAccessorCache(options.ResolveIdPropertyName, options.IdConverters);

        var serviceClient = ResolveServiceClient(options);
        this.table = serviceClient.GetTableClient(options.TableName);
        this.blobTable = serviceClient.GetTableClient(options.TableName + "blobs");

        options.ResolveVersionJsonPaths(this.jsonOptions);
        DocumentConfigurationValidator.Validate(options);

        foreach (var group in options.IndexedSpecs.GroupBy(s => s.Type))
            this.indexedMappings[group.Key] = group
                .Select(s => AzureTablePromoted.Build(s.Segments, this.jsonOptions))
                .ToList();
    }

    internal IReadOnlyList<IndexedMapping> ResolveIndexed(Type type)
        => this.indexedMappings.TryGetValue(type, out var m) ? m : Array.Empty<IndexedMapping>();


    /// <inheritdoc />
    public IAsyncEnumerable<DocumentChange<T>> NotifyOnChange<T>(CancellationToken cancellationToken = default) where T : class
        => this.Broadcaster.Observe<T>(cancellationToken);

    static TableServiceClient ResolveServiceClient(AzureTableDocumentStoreOptions options)
    {
        if (options.TableServiceClient != null)
            return options.TableServiceClient;

        if (!string.IsNullOrWhiteSpace(options.ConnectionString))
            return new TableServiceClient(options.ConnectionString);

        if (options.ServiceUri == null)
            throw new InvalidOperationException(
                "Azure Table store requires a ConnectionString, a ServiceUri + credential, or a TableServiceClient.");

        if (options.TokenCredential != null)
            return new TableServiceClient(options.ServiceUri, options.TokenCredential);
        if (options.SharedKeyCredential != null)
            return new TableServiceClient(options.ServiceUri, options.SharedKeyCredential);
        if (options.SasCredential != null)
            return new TableServiceClient(options.ServiceUri, options.SasCredential);

        throw new InvalidOperationException(
            "A ServiceUri was supplied without a credential. Set TokenCredential, SharedKeyCredential, or SasCredential.");
    }

    public void Dispose()
    {
        if (!this.DisposeSuppressed)
            this.initSemaphore.Dispose();
    }

    public ValueTask DisposeAsync()
    {
        this.Dispose();
        return ValueTask.CompletedTask;
    }

    void Log(string message) => this.logging?.Invoke(message);

    protected override InterceptorPipeline Interceptors => this.options.Interceptors;
    protected override DocumentMappingRegistry Mappings => this.options.Mappings;
    protected override IdAccessorCache IdCache => this.idCache;
    protected override JsonTypeInfo<T>? ResolveTypeInfo<T>(JsonTypeInfo<T>? provided) where T : class => this.FindTypeInfo(provided);
    protected override string ResolveDocumentTypeName<T>() where T : class => this.ResolveTypeName<T>();

    string ResolveTypeName<T>() => TypeNameResolver.Resolve(typeof(T), this.options.TypeNameResolution);
    string ResolvePartitionKey<T>() => this.options.ResolvePartitionKey(typeof(T), this.ResolveTypeName<T>());

    async Task<TableClient> GetTableAsync(CancellationToken ct)
    {
        if (this.tableInitialized || !this.options.AutoCreateTable)
            return this.table;

        await this.initSemaphore.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!this.tableInitialized)
            {
                await this.table.CreateIfNotExistsAsync(ct).ConfigureAwait(false);
                this.tableInitialized = true;
            }
        }
        finally
        {
            this.initSemaphore.Release();
        }
        return this.table;
    }

    JsonTypeInfo<T>? FindTypeInfo<T>(JsonTypeInfo<T>? provided)
    {
        if (provided != null)
            return provided;

        if (this.jsonOptions.TryGetTypeInfo(typeof(T), out var info) && info is JsonTypeInfo<T> typed)
            return typed;

        if (!this.options.UseReflectionFallback)
            throw new InvalidOperationException(
                $"No JsonTypeInfo registered for type '{typeof(T).FullName}'. " +
                $"Register it in your JsonSerializerContext or pass a JsonTypeInfo<{typeof(T).Name}> explicitly.");

        return null;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static string Serialize<T>(T value, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => MetadataSupport.StripFromBody(
            Shiny.DocumentDb.Internal.DocumentShapes.Serialize(value, typeInfo, options),
            MetadataSupport.For(typeInfo, options));

    /// <summary>
    /// Stamps a <see cref="DocumentMetadata"/> property on the instance a caller just wrote, with the exact envelope
    /// timestamp stored. <paramref name="inserted"/> is true only when the write is known to have created the row.
    /// </summary>
    void StampWritten<T>(T document, JsonTypeInfo<T>? typeInfo, DateTimeOffset writtenAt, bool inserted) where T : class
        => MetadataSupport.For(typeInfo, this.jsonOptions)?.StampWrite(document, writtenAt, inserted ? writtenAt : null);

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static T? Deserialize<T>(string json, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => Shiny.DocumentDb.Internal.DocumentShapes.Deserialize(json, typeInfo, options);

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static string ResolvePropertyPath<T>(Expression<Func<T, object>> property, JsonSerializerOptions options, JsonTypeInfo<T>? typeInfo)
        => typeInfo != null
            ? IndexExpressionHelper.ResolveJsonPath(property, options, typeInfo)
            : IndexExpressionHelper.ResolveJsonPath(property, options);

    static string GuardBodySize(string json, string typeName, string id)
    {
        if (json.Length > MaxBodyChars)
            throw new NotSupportedException(
                $"Document '{typeName}' Id '{id}' serializes to {json.Length:N0} characters, exceeding the Azure Table " +
                $"64 KB per-property limit (~{MaxBodyChars:N0} chars). Split the document, store the large field externally, " +
                "or use a provider without the per-property cap (e.g. Cosmos, MongoDB).");
        return json;
    }

    string GenerateId<T>(IdAccessor<T> accessor) where T : class
        => accessor.Kind switch
        {
            IdKind.Guid => Guid.NewGuid().ToString("N"),
            IdKind.String => Guid.NewGuid().ToString(),
            IdKind.Custom => accessor.GenerateOrThrow(),
            IdKind.Int or IdKind.Long => throw new NotSupportedException(
                $"Azure Table cannot auto-generate Int/Long Ids for '{typeof(T).Name}' (no cheap MAX). " +
                "Use a Guid or string Id, or assign the Int/Long Id explicitly before Insert."),
            _ => throw new InvalidOperationException($"Unsupported Id kind: {accessor.Kind}")
        };

    TableEntity CreateEntity(Type docType, string partitionKey, string id, string json, string createdAt, string updatedAt)
    {
        var entity = new TableEntity(partitionKey, AzureTableKey.Encode(id))
        {
            ["Data"] = json,
            [AzureTablePromoted.CreatedAtColumn] = createdAt,
            [AzureTablePromoted.UpdatedAtColumn] = updatedAt
        };
        var mappings = this.ResolveIndexed(docType);
        if (mappings.Count > 0)
        {
            var data = JsonNode.Parse(json)!.AsObject();
            foreach (var m in mappings)
            {
                var value = AzureTablePromoted.ReadValue(data, m);
                if (value != null)
                    entity[m.ColumnName] = value;
            }
        }
        return entity;
    }

    // ── IDocumentStore ──────────────────────────────────────────────────

    public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        return new AzureTableDocumentQuery<T>(this, typeInfo);
    }

    public Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("insert", typeof(T).Name, () => this.InsertImpl(document, jsonTypeInfo, cancellationToken));

    async Task InsertImpl<T>(T document, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var write = await this.BeginWriteAsync(DocumentOperation.Insert, document, null, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return;
        var (typeInfo, typeName, versionMapping) = (write.TypeInfo, write.TypeName, write.VersionMapping);
        var accessor = write.Accessor;
        document = write.Doc;
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        var id = this.ResolveInsertId(write, accessor => this.GenerateId(accessor));

        versionMapping?.SetVersion(document, 1);
        var now = DateTimeOffset.UtcNow;
        var stamp = AzureTablePromoted.FormatTimestamp(now);
        var preparedBlobs = this.PrepareBlobs(document);
        var json = GuardBodySize(Serialize(document, typeInfo, this.jsonOptions), typeName, id);
        var entity = this.CreateEntity(typeof(T), partitionKey, id, json, stamp, stamp);

        this.Log($"AzureTable INSERT {this.options.TableName} PK={partitionKey} RK={id}");
        await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
        try
        {
            await this.AddDocumentAsync(table, entity, typeName, typeInfo, document, cancellationToken).ConfigureAwait(false);
        }
        catch (RequestFailedException ex) when (ex.Status == 409)
        {
            throw new InvalidOperationException(
                $"A document of type '{typeName}' with Id '{id}' already exists.", ex);
        }
        this.StampWritten(document, typeInfo, now, inserted: true);
        await this.CompleteWriteAsync(write, id, versionMapping?.GetVersion(document) ?? 1, DocumentChangeType.Inserted, document, cancellationToken).ConfigureAwait(false);
    }

    public Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_insert", typeof(T).Name, () => this.BatchInsertImpl(documents, jsonTypeInfo, cancellationToken), r => r);

    async Task<int> BatchInsertImpl<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var versionMapping = this.options.ResolveVersionMapping(typeof(T));
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        var srcList = documents as IReadOnlyList<T> ?? documents.ToList();

        DocumentWriteContext[]? ctxs = null;
        if (this.HasPerDocInterceptors)
        {
            var mutable = srcList.ToList();
            ctxs = await this.RunBeforeWriteBatchAsync(mutable, typeName, cancellationToken).ConfigureAwait(false);
            srcList = mutable;
        }

        var now = DateTimeOffset.UtcNow;
        var stamp = AzureTablePromoted.FormatTimestamp(now);
        var entities = new List<TableEntity>(srcList.Count);
        foreach (var document in srcList)
        {
            string id;
            if (accessor.IsDefaultId(document))
            {
                if (accessor.Kind == IdKind.String)
                    throw new InvalidOperationException(
                        $"Insert requires a non-empty string Id on '{typeof(T).Name}'.");
                id = this.GenerateId(accessor);
                accessor.SetId(document, id);
            }
            else
            {
                id = accessor.GetIdAsString(document);
            }

            versionMapping?.SetVersion(document, 1);
            var json = GuardBodySize(Serialize(document, typeInfo, this.jsonOptions), typeName, id);
            entities.Add(this.CreateEntity(typeof(T), partitionKey, id, json, stamp, stamp));
        }

        if (entities.Count == 0)
            return 0;

        this.Log($"AzureTable BATCH INSERT {entities.Count} docs into {this.options.TableName} PK={partitionKey}");
        try
        {
            if (this.UniqueIndexesFor(typeof(T)).Count == 0)
            {
                foreach (var chunk in ChunkForTransaction(entities))
                {
                    var actions = chunk.Select(e => new TableTransactionAction(TableTransactionActionType.Add, e));
                    await table.SubmitTransactionAsync(actions, cancellationToken).ConfigureAwait(false);
                }
            }
            else
            {
                await this.BatchInsertWithReservationsAsync(table, typeName, srcList, entities, typeInfo, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (TableTransactionFailedException ex) when (ex.Status == 409)
        {
            throw new InvalidOperationException(
                $"Batch insert failed for type '{typeName}': a document has a duplicate Id.", ex);
        }

        foreach (var document in srcList)
            this.StampWritten(document, typeInfo, now, inserted: true);
        for (var i = 0; i < srcList.Count; i++)
        {
            if (ctxs != null)
                await this.RunAfterWriteAsync(ctxs[i], accessor.GetIdAsString(srcList[i]), versionMapping?.GetVersion(srcList[i]) ?? 1, cancellationToken).ConfigureAwait(false);
        }
        foreach (var document in srcList)
            this.PublishChange(DocumentChangeType.Inserted, accessor.GetIdAsString(document), document);
        return entities.Count;
    }

    // An entity-group transaction holds at most 100 actions and a 4 MB payload. Bodies are capped at ~64 KB each, so
    // 100 of them can exceed the payload limit: close a chunk on whichever bound it would cross first.
    const long MaxTransactionPayloadBytes = 3_500_000;

    static IEnumerable<List<TableEntity>> ChunkForTransaction(IReadOnlyList<TableEntity> entities)
    {
        var chunk = new List<TableEntity>();
        long bytes = 0;
        foreach (var entity in entities)
        {
            var size = EstimatePayloadBytes(entity);
            if (chunk.Count > 0 && (chunk.Count >= TransactionChunkSize || bytes + size > MaxTransactionPayloadBytes))
            {
                yield return chunk;
                chunk = new List<TableEntity>();
                bytes = 0;
            }
            chunk.Add(entity);
            bytes += size;
        }
        if (chunk.Count > 0)
            yield return chunk;
    }

    // The wire size of an entity in a batch request: its properties as escaped JSON text (a quote or backslash costs
    // two bytes, a control or non-ASCII character up to six as \uXXXX) plus a per-property and per-entity overhead.
    static long EstimatePayloadBytes(TableEntity entity)
        => 1024 + entity.Sum(kv => 64L + JsonTextBytes(kv.Key) + (kv.Value is string text ? JsonTextBytes(text) : 32));

    static long JsonTextBytes(string text)
    {
        long bytes = 0;
        foreach (var c in text)
            bytes += c is '"' or '\\' ? 2 : c < ' ' || c > '~' ? 6 : 1;
        return bytes;
    }

    public Task Update<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("update", typeof(T).Name, () => this.UpdateImpl(document, jsonTypeInfo, cancellationToken));

    async Task UpdateImpl<T>(T document, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var write = await this.BeginWriteAsync(DocumentOperation.Update, document, null, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return;
        var (typeInfo, typeName, versionMapping) = (write.TypeInfo, write.TypeName, write.VersionMapping);
        var accessor = write.Accessor;
        document = write.Doc;
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        var id = this.RequireDocumentId(write);
        var existing = await this.GetEntityAsync(table, partitionKey, AzureTableKey.Encode(id), cancellationToken).ConfigureAwait(false);
        if (existing == null || !this.PassesFiltersForStored<T>(existing, typeInfo))
            throw new InvalidOperationException(
                $"No document of type '{typeName}' with Id '{id}' was found to update.");

        var etag = ETag.All;
        int? expectedVersion = null;
        if (versionMapping != null)
        {
            var ev = versionMapping.GetVersion(document);
            var storedVersion = ReadStoredVersion(existing, versionMapping);
            if (storedVersion != ev)
                throw new ConcurrencyException(typeName, id, ev, storedVersion);
            versionMapping.SetVersion(document, ev + 1);
            expectedVersion = ev;
            etag = existing.ETag;
        }

        var now = DateTimeOffset.UtcNow;
        var preparedBlobs = this.PrepareBlobs(document);
        var json = GuardBodySize(Serialize(document, typeInfo, this.jsonOptions), typeName, id);
        var entity = this.CreateEntity(typeof(T), partitionKey, id, json, (string)existing[AzureTablePromoted.CreatedAtColumn], AzureTablePromoted.FormatTimestamp(now));

        this.Log($"AzureTable UPDATE {this.options.TableName} PK={partitionKey} RK={id}");
        await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
        try
        {
            await this.ReplaceDocumentAsync(table, existing, entity, etag, typeName, typeInfo, () => document, cancellationToken).ConfigureAwait(false);
        }
        catch (RequestFailedException ex) when (ex.Status == 412 && expectedVersion != null)
        {
            throw new ConcurrencyException(typeName, id, expectedVersion.Value);
        }
        this.StampWritten(document, typeInfo, now, inserted: false);
        await this.CompleteWriteAsync(write, id, versionMapping?.GetVersion(document), DocumentChangeType.Updated, document, cancellationToken).ConfigureAwait(false);
    }

    public Task Upsert<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("upsert", typeof(T).Name, () => this.UpsertImpl(patch, jsonTypeInfo, cancellationToken));

    async Task UpsertImpl<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var write = await this.BeginWriteAsync(DocumentOperation.Upsert, patch, null, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return;
        var (typeInfo, typeName, versionMapping) = (write.TypeInfo, write.TypeName, write.VersionMapping);
        var accessor = write.Accessor;
        patch = write.Doc;
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        if (accessor.IsDefaultId(patch))
            throw new InvalidOperationException(
                $"Upsert requires a non-default Id on the document. " +
                $"Set the Id property on '{typeof(T).Name}' before calling Upsert.");

        var id = accessor.GetIdAsString(patch);
        var existing = await this.GetEntityAsync(table, partitionKey, AzureTableKey.Encode(id), cancellationToken).ConfigureAwait(false);
        var now = DateTimeOffset.UtcNow;
        var inserted = false;
        await this.SyncBlobsAsync<T>(id, typeName, this.PrepareBlobs(patch), prune: false, cancellationToken).ConfigureAwait(false);

        if (existing == null)
        {
            versionMapping?.SetVersion(patch, 1);
            var patchJson = StripNullProperties(Serialize(patch, typeInfo, this.jsonOptions));
            patchJson = GuardBodySize(patchJson, typeName, id);
            var stamp = AzureTablePromoted.FormatTimestamp(now);
            var entity = this.CreateEntity(typeof(T), partitionKey, id, patchJson, stamp, stamp);

            this.Log($"AzureTable UPSERT (insert) {this.options.TableName} PK={partitionKey} RK={id}");
            try
            {
                await this.AddDocumentAsync(table, entity, typeName, typeInfo, patch, cancellationToken).ConfigureAwait(false);
                inserted = true;
            }
            catch (RequestFailedException ex) when (ex.Status == 409)
            {
                // Lost the insert race — fall through to a merge on the now-present row.
                await this.MergeUpsert(table, partitionKey, typeName, id, patch, typeInfo, versionMapping, now, cancellationToken).ConfigureAwait(false);
            }
        }
        else
        {
            await this.MergeUpsertExisting(table, partitionKey, typeName, id, patch, typeInfo, versionMapping, existing, now, cancellationToken).ConfigureAwait(false);
        }

        this.StampWritten(patch, typeInfo, now, inserted);
        await this.CompleteWriteAsync(write, id, versionMapping?.GetVersion(patch), DocumentChangeType.Updated, patch, cancellationToken).ConfigureAwait(false);
    }

    async Task MergeUpsert<T>(TableClient table, string partitionKey, string typeName, string id, T patch, JsonTypeInfo<T>? typeInfo, VersionMapping? versionMapping, DateTimeOffset now, CancellationToken ct) where T : class
    {
        var existing = await this.GetEntityAsync(table, partitionKey, AzureTableKey.Encode(id), ct).ConfigureAwait(false);
        if (existing == null)
            throw new InvalidOperationException($"Upsert race could not be resolved for type '{typeName}' Id '{id}'.");
        await this.MergeUpsertExisting(table, partitionKey, typeName, id, patch, typeInfo, versionMapping, existing, now, ct).ConfigureAwait(false);
    }

    async Task MergeUpsertExisting<T>(TableClient table, string partitionKey, string typeName, string id, T patch, JsonTypeInfo<T>? typeInfo, VersionMapping? versionMapping, TableEntity existing, DateTimeOffset now, CancellationToken ct) where T : class
    {
        var etag = ETag.All;
        int? guardVersion = null;
        if (versionMapping != null)
        {
            var expectedVersion = versionMapping.GetVersion(patch);
            var storedVersion = ReadStoredVersion(existing, versionMapping);
            if (expectedVersion > 0 && storedVersion != expectedVersion)
                throw new ConcurrencyException(typeName, id, expectedVersion, storedVersion);
            versionMapping.SetVersion(patch, storedVersion + 1);
            if (expectedVersion > 0)
            {
                guardVersion = expectedVersion;
                etag = existing.ETag;
            }
        }

        var patchJson = StripNullProperties(Serialize(patch, typeInfo, this.jsonOptions));
        var merged = GuardBodySize(MergeJson((string)existing["Data"], patchJson), typeName, id);
        var entity = this.CreateEntity(typeof(T), partitionKey, id, merged, (string)existing[AzureTablePromoted.CreatedAtColumn], AzureTablePromoted.FormatTimestamp(now));

        this.Log($"AzureTable UPSERT (merge) {this.options.TableName} PK={partitionKey} RK={id}");
        try
        {
            await this.ReplaceDocumentAsync(table, existing, entity, etag, typeName, typeInfo, null, ct).ConfigureAwait(false);
        }
        catch (RequestFailedException ex) when (ex.Status == 412 && guardVersion != null)
        {
            throw new ConcurrencyException(typeName, id, guardVersion.Value);
        }
    }

    public Task<bool> SetProperty<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("set_property", typeof(T).Name, () => this.SetPropertyImpl(id, property, value, jsonTypeInfo, cancellationToken), r => r ? 1 : 0);

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Value serialization uses reflection when type is unknown.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Value serialization uses reflection when type is unknown.")]
    async Task<bool> SetPropertyImpl<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        this.Log($"AzureTable SET PROPERTY {this.options.TableName} RK={resolvedId} Path={jsonPath}");
        var updated = await this.MutateStoredAsync(table, typeName, partitionKey, resolvedId, null, this.PassesGlobalFilters,
            node => Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(node, jsonPath, value, this.jsonOptions),
            typeInfo, cancellationToken).ConfigureAwait(false);
        if (updated)
            this.PublishChange<T>(DocumentChangeType.Updated, resolvedId, null);
        return updated;
    }

    public Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove_property", typeof(T).Name, () => this.RemovePropertyImpl(id, property, jsonTypeInfo, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemovePropertyImpl<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        this.Log($"AzureTable REMOVE PROPERTY {this.options.TableName} RK={resolvedId} Path={jsonPath}");
        var updated = await this.MutateStoredAsync(table, typeName, partitionKey, resolvedId, null, this.PassesGlobalFilters,
            node => RemoveNestedProperty(node, jsonPath),
            typeInfo, cancellationToken).ConfigureAwait(false);
        if (updated)
            this.PublishChange<T>(DocumentChangeType.Updated, resolvedId, null);
        return updated;
    }

    const int MaxMutateAttempts = 16;

    /// <summary>
    /// Read-modify-write of one stored body, guarded by the ETag of the row that was read: a write landing in
    /// between fails the replace with 412 and the mutation is re-applied to a fresh read instead of overwriting it.
    /// <paramref name="first"/> is an already-read row to start from (or null to read). Returns false when the row
    /// is absent or <paramref name="eligible"/> rejects it.
    /// </summary>
    async Task<bool> MutateStoredAsync<T>(TableClient table, string typeName, string partitionKey, string id, TableEntity? first,
        Func<T, bool> eligible, Action<JsonObject> mutate, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
    {
        var existing = first;
        for (var attempt = 1; ; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            existing ??= await this.GetEntityAsync(table, partitionKey, AzureTableKey.Encode(id), ct).ConfigureAwait(false);
            var current = existing == null ? null : this.Materialize(existing, typeInfo);
            if (current == null || !eligible(current))
                return false;

            var node = JsonNode.Parse((string)existing!["Data"])!.AsObject();
            mutate(node);
            var entity = this.CreateEntity(typeof(T), partitionKey, id, GuardBodySize(node.ToJsonString(), typeName, id),
                (string)existing[AzureTablePromoted.CreatedAtColumn], AzureTablePromoted.FormatTimestamp(DateTimeOffset.UtcNow));
            try
            {
                await this.ReplaceDocumentAsync(table, existing, entity, existing.ETag, typeName, typeInfo, null, ct).ConfigureAwait(false);
                return true;
            }
            catch (RequestFailedException ex) when (ex.Status is 412 or 404)
            {
                if (attempt >= MaxMutateAttempts)
                    throw new ConcurrencyException(typeName, id, 0);
                existing = null;
                // A randomized pause so writers that collided don't collide again in lockstep.
                await Task.Delay(Random.Shared.Next(1, 10 * Math.Min(attempt, 8)), ct).ConfigureAwait(false);
            }
        }
    }

    public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get", typeof(T).Name, () => this.GetImpl(id, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    async Task<T?> GetImpl<T>(object id, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        this.Log($"AzureTable GET {this.options.TableName} PK={partitionKey} RK={resolvedId}");
        var existing = await this.GetEntityAsync(table, partitionKey, AzureTableKey.Encode(resolvedId), cancellationToken).ConfigureAwait(false);
        if (existing == null)
            return null;

        var doc = this.Materialize(existing, typeInfo);
        if (doc != null && !this.PassesGlobalFilters(doc))
            return null;
        return doc;
    }

    public Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get_diff", typeof(T).Name, () => this.GetDiffImpl(id, modified, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    async Task<JsonPatchDocument<T>?> GetDiffImpl<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        var existing = await this.GetEntityAsync(table, partitionKey, AzureTableKey.Encode(resolvedId), cancellationToken).ConfigureAwait(false);
        if (existing == null || !this.PassesFiltersForStored<T>(existing, typeInfo))
            return null;

        var modifiedJson = Serialize(modified, typeInfo, this.jsonOptions);
        return JsonDiff.CreatePatch<T>((string)existing["Data"], modifiedJson, this.jsonOptions);
    }

    /// <summary>
    /// Runs a raw <b>OData</b> <c>$filter</c> fragment (Azure Table's native query language) scoped to
    /// the type's partition. The filter targets native columns — the promoted columns declared with
    /// <c>MapIndexedProperty&lt;T&gt;</c> (referenced by their CLR/JSON property name) and the built-in
    /// <c>PartitionKey</c>/<c>RowKey</c>/<c>Timestamp</c> — not fields inside the opaque JSON body.
    /// <c>parameters</c> supplies <c>@name</c> token substitutions.
    /// </summary>
    public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("query", typeof(T).Name, () => this.QueryImpl(whereClause, jsonTypeInfo, parameters, cancellationToken), r => r.Count);

    async Task<IReadOnlyList<T>> QueryImpl<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo, object? parameters, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var results = new List<T>();
        await foreach (var doc in this.QueryStreamImpl(whereClause, typeInfo, parameters, cancellationToken).ConfigureAwait(false))
            results.Add(doc);
        return results;
    }

    public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.TrackStream("query_stream", typeof(T).Name, this.QueryStreamImpl(whereClause, jsonTypeInfo, parameters, cancellationToken), cancellationToken);

    async IAsyncEnumerable<T> QueryStreamImpl<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo, object? parameters, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken) where T : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(whereClause);
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var partitionKey = this.ResolvePartitionKey<T>();
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        var userFilter = this.RewriteFilter<T>(whereClause, parameters);
        var filter = $"PartitionKey eq {AzureTablePromoted.Literal(partitionKey)} and ({userFilter})";
        this.Log($"AzureTable QUERY {this.options.TableName} filter={filter}");

        await foreach (var entity in table.QueryAsync<TableEntity>(filter, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            if (!IsReservation(entity))
            {
                var doc = this.Materialize(entity, typeInfo);
                if (doc != null && this.PassesGlobalFilters(doc))
                    yield return doc;
            }
        }
    }

    // Rewrites bare promoted-property names in a user OData filter to their native idx_ column names and substitutes
    // @name parameters with literals — in one pass, so a bound literal is never rescanned (a value that happens to
    // spell a property name stays a value) and @id never eats the front of @idx.
    string RewriteFilter<T>(string filter, object? parameters) where T : class
    {
        var identifiers = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var m in this.ResolveIndexed(typeof(T)))
        {
            var clrLeaf = m.ClrPath.Contains('.') ? m.ClrPath[(m.ClrPath.LastIndexOf('.') + 1)..] : m.ClrPath;
            identifiers[clrLeaf] = m.ColumnName;
        }

        var literals = new Dictionary<string, string>(StringComparer.Ordinal);
        if (parameters != null)
        {
            foreach (var (key, value) in EnumerateParameters(parameters))
                literals[key] = AzureTablePromoted.Literal(value);
        }
        return QueryTextRewriter.Rewrite(filter, identifiers, literals, '\'', '\0');
    }

    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "Reflection over an anonymous-type parameter bag. DAM cannot be applied to an object "
                      + "parameter (IL2098), so this branch is genuinely not trim-safe: under trimming/AOT pass the "
                      + "IDictionary<string, object?> overload, which takes the fully-analyzable path above.")]
    static IEnumerable<(string Key, object? Value)> EnumerateParameters(object parameters)
    {
        if (parameters is IDictionary<string, object?> dict)
        {
            foreach (var kv in dict)
                yield return (kv.Key, kv.Value);
            yield break;
        }
        foreach (var prop in parameters.GetType().GetProperties())
            yield return (prop.Name, prop.GetValue(parameters));
    }

    public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("count", typeof(T).Name, () => this.CountImpl<T>(whereClause, parameters, cancellationToken), r => r);

    async Task<int> CountImpl<T>(string? whereClause, object? parameters, CancellationToken cancellationToken) where T : class
    {
        if (!string.IsNullOrWhiteSpace(whereClause))
        {
            var n = 0;
            await foreach (var _ in this.QueryStreamImpl<T>(whereClause, null, parameters, cancellationToken).ConfigureAwait(false))
                n++;
            return n;
        }

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;

        this.Log($"AzureTable COUNT {this.options.TableName} PK={partitionKey}");
        var filter = TableClient.CreateQueryFilter($"PartitionKey eq {partitionKey}");
        var select = hasFilters ? new[] { "Data", AzureTablePromoted.CreatedAtColumn, AzureTablePromoted.UpdatedAtColumn, OwnerColumn } : new[] { "RowKey", OwnerColumn };
        var count = 0;
        await foreach (var entity in table.QueryAsync<TableEntity>(filter, select: select, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            if (!IsReservation(entity) && this.PassesFiltersForStored(entity, typeInfo))
                count++;
        }
        return count;
    }

    public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove", typeof(T).Name, () => this.RemoveImpl<T>(id, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemoveImpl<T>(object id, CancellationToken cancellationToken) where T : class
    {
        var resolvedId = this.idCache.GetOrCreate<T>(null).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        var write = await this.BeginWriteAsync<T>(DocumentOperation.Delete, null, id, null, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return write.CancelResult;

        // A unique-indexed document's reservations are released with it, which needs the stored keys.
        var hasUniques = this.UniqueIndexesFor(typeof(T)).Count > 0;
        TableEntity? existing = null;
        if (hasUniques || this.options.ResolveQueryFilters(typeof(T)).Count > 0)
        {
            existing = await this.GetEntityAsync(table, partitionKey, AzureTableKey.Encode(resolvedId), cancellationToken).ConfigureAwait(false);
            if (existing == null || !this.PassesFiltersForStored<T>(existing, null))
                return false;
        }

        this.Log($"AzureTable DELETE {this.options.TableName} PK={partitionKey} RK={resolvedId}");
        if (hasUniques)
        {
            if (!await this.DeleteDocumentAsync(table, existing!, typeName, this.FindTypeInfo<T>(null), cancellationToken).ConfigureAwait(false))
                return false;
        }
        else
        {
            Response response;
            try
            {
                response = await table.DeleteEntityAsync(partitionKey, AzureTableKey.Encode(resolvedId), ETag.All, cancellationToken).ConfigureAwait(false);
            }
            catch (RequestFailedException ex) when (ex.Status == 404)
            {
                return false;
            }
            if (response.Status == 404)
                return false;
        }

        await this.DeleteBlobsAsync<T>(resolvedId, typeName, cancellationToken).ConfigureAwait(false);
        await this.RunAfterWriteAsync(write.Context, id, null, cancellationToken).ConfigureAwait(false);
        this.PublishChange<T>(DocumentChangeType.Removed, resolvedId, null);
        return true;
    }

    public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("clear", typeof(T).Name, () => this.ClearImpl<T>(cancellationToken), r => r);

    async Task<int> ClearImpl<T>(CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;

        var bulkCtx = this.NewBulkContext<T>(DocumentOperation.Clear, typeName);
        if (!await this.RunBeforeBulkAsync(bulkCtx, cancellationToken).ConfigureAwait(false))
            return bulkCtx!.CancelAffected;

        this.Log($"AzureTable CLEAR {this.options.TableName} PK={partitionKey}");
        var filter = TableClient.CreateQueryFilter($"PartitionKey eq {partitionKey}");
        var select = hasFilters || this.UniqueIndexesFor(typeof(T)).Count > 0
            ? new[] { "RowKey", "Data", AzureTablePromoted.CreatedAtColumn, AzureTablePromoted.UpdatedAtColumn, OwnerColumn }
            : new[] { "RowKey", OwnerColumn };
        var documents = new List<TableEntity>();
        await foreach (var entity in table.QueryAsync<TableEntity>(filter, select: select, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            if (!IsReservation(entity) && this.PassesFiltersForStored(entity, typeInfo))
                documents.Add(entity);
        }

        var count = await this.DeleteDocumentsAsync(table, partitionKey, typeName, documents, typeInfo, cancellationToken).ConfigureAwait(false);
        foreach (var document in documents)
            await this.DeleteBlobsAsync<T>(AzureTableKey.Decode(document.RowKey), typeName, cancellationToken).ConfigureAwait(false);
        await this.RunAfterBulkAsync(bulkCtx, count, cancellationToken).ConfigureAwait(false);
        if (count > 0)
            this.PublishChange<T>(DocumentChangeType.Cleared, "", null);
        return count;
    }

    /// <inheritdoc />
    public async Task ClearAll(CancellationToken cancellationToken = default)
    {
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);
        this.Log($"AzureTable CLEAR ALL {this.options.TableName}");

        // Scan every partition and delete grouped by PartitionKey (each transaction is single-partition).
        var byPartition = new Dictionary<string, List<string>>();
        await foreach (var entity in table.QueryAsync<TableEntity>(select: new[] { "PartitionKey", "RowKey" }, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            if (!byPartition.TryGetValue(entity.PartitionKey, out var list))
                byPartition[entity.PartitionKey] = list = new List<string>();
            list.Add(entity.RowKey);
        }

        foreach (var (partitionKey, rowKeys) in byPartition)
            await this.DeleteRowKeysAsync(table, partitionKey, rowKeys, cancellationToken).ConfigureAwait(false);
    }

    async Task<int> DeleteRowKeysAsync(TableClient table, string partitionKey, IReadOnlyList<string> rowKeys, CancellationToken ct)
    {
        var deleted = 0;
        foreach (var chunk in rowKeys.Chunk(TransactionChunkSize))
        {
            var actions = chunk.Select(rk =>
                new TableTransactionAction(TableTransactionActionType.Delete, new TableEntity(partitionKey, rk) { ETag = ETag.All }));
            await table.SubmitTransactionAsync(actions, ct).ConfigureAwait(false);
            deleted += chunk.Length;
        }
        return deleted;
    }

    // ── Batch overrides (native transactions per partition) ──────────────

    public Task<int> BatchRemove<T>(IEnumerable<object> ids, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_remove", typeof(T).Name, () => this.BatchRemoveImpl<T>(ids, cancellationToken), r => r);

    async Task<int> BatchRemoveImpl<T>(IEnumerable<object> ids, CancellationToken cancellationToken) where T : class
    {
        var accessor = this.idCache.GetOrCreate<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.options.ResolvePartitionKey(typeof(T), typeName);
        var table = await this.GetTableAsync(cancellationToken).ConfigureAwait(false);

        if (!this.IsBatchRemoveFastEligible<T>())
        {
            // Filters, interceptors and blob sidecars all live in the single-document Remove.
            var removed = 0;
            foreach (var id in ids)
            {
                if (await this.Remove<T>(id, cancellationToken).ConfigureAwait(false))
                    removed++;
            }
            return removed;
        }

        // Only delete ids that exist (BatchRemove ignores missing ids and returns the actual delete count).
        var existing = new List<TableEntity>();
        var resolvedIds = new List<string>();
        foreach (var id in ids)
        {
            var resolved = accessor.ResolveId(id);
            var entity = await this.GetEntityAsync(table, partitionKey, AzureTableKey.Encode(resolved), cancellationToken).ConfigureAwait(false);
            if (entity != null)
            {
                existing.Add(entity);
                resolvedIds.Add(resolved);
            }
        }
        var count = await this.DeleteDocumentsAsync(table, partitionKey, typeName, existing, this.FindTypeInfo<T>(null), cancellationToken).ConfigureAwait(false);
        foreach (var resolved in resolvedIds)
            this.PublishChange<T>(DocumentChangeType.Removed, resolved, null);
        return count;
    }

    // The native batch delete is only equivalent to Remove for a plain type: no global query filters to honour, no
    // per-document interceptor to run (or a suppression scope silencing them), and no blob sidecar to cascade.
    bool IsBatchRemoveFastEligible<T>() where T : class
        => this.options.ResolveQueryFilters(typeof(T)).Count == 0
        && this.options.ResolveBlobMappings(typeof(T)).Count == 0
        && (!this.HasPerDocInterceptors || DocumentOperationScope.Suppressed);

    /// <inheritdoc />

    Task IUnitOfWorkEngine.RunUnitAsync(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
        => this.Tracker.Track("transaction", "(transaction)", () => this.RunUnitAsyncImpl(work, cancellationToken));

    async Task RunUnitAsyncImpl(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
    {
        var tracker = new AzureTableTransactionalStore(this);
        var buffer = new List<Action>();
        this.PendingChanges.Value = buffer;
        try
        {
            await work(tracker, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await tracker.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
        finally
        {
            this.PendingChanges.Value = null;
        }
        foreach (var emit in buffer)
            emit();
    }

    // ── Internal helpers used by AzureTableDocumentQuery ────────────────

    internal IAsyncEnumerable<T> LoadDocumentsAsync<T>(JsonTypeInfo<T>? typeInfo, CancellationToken ct = default) where T : class
        => this.LoadDocumentsAsync(typeInfo, null, ct);

    // Optional pushdownFilter is an OData fragment over promoted columns that shrinks the candidate set;
    // the query still re-applies the full predicate client-side, so it need only be a superset.
    internal async IAsyncEnumerable<T> LoadDocumentsAsync<T>(JsonTypeInfo<T>? typeInfo, string? pushdownFilter, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default) where T : class
    {
        var partitionKey = this.ResolvePartitionKey<T>();
        var table = await this.GetTableAsync(ct).ConfigureAwait(false);
        var filter = $"PartitionKey eq {AzureTablePromoted.Literal(partitionKey)}";
        if (!string.IsNullOrEmpty(pushdownFilter))
            filter += $" and ({pushdownFilter})";
        this.Log($"AzureTable LOAD {this.options.TableName} filter={filter}");
        await foreach (var entity in table.QueryAsync<TableEntity>(filter, select: new[] { "Data", AzureTablePromoted.CreatedAtColumn, AzureTablePromoted.UpdatedAtColumn, OwnerColumn }, cancellationToken: ct).ConfigureAwait(false))
        {
            if (!IsReservation(entity))
            {
                var doc = this.Materialize(entity, typeInfo);
                if (doc != null)
                    yield return doc;
            }
        }
    }

    // Builds the OData pushdown fragment (or null) for a set of predicates using the promoted columns and the
    // envelope timestamp columns (DocumentMetadata).
    internal string? BuildPushdownFilter<T>(IEnumerable<Expression<Func<T, bool>>> predicates) where T : class
    {
        var byPath = this.ResolveIndexed(typeof(T)).ToDictionary(m => m.ClrPath, m => m);
        var clauses = AzureTablePromoted.ExtractClauses(predicates, byPath);
        return AzureTablePromoted.ToODataFilter(clauses, this.jsonOptions);
    }

    internal async Task<int> DeleteWhereAsync<T>(Func<T, bool> predicate, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.ResolvePartitionKey<T>();
        var table = await this.GetTableAsync(ct).ConfigureAwait(false);
        var filter = TableClient.CreateQueryFilter($"PartitionKey eq {partitionKey}");
        var toDelete = new List<TableEntity>();
        await foreach (var entity in table.QueryAsync<TableEntity>(filter, select: new[] { "RowKey", "Data", AzureTablePromoted.CreatedAtColumn, AzureTablePromoted.UpdatedAtColumn, OwnerColumn }, cancellationToken: ct).ConfigureAwait(false))
        {
            var doc = IsReservation(entity) ? null : this.Materialize(entity, typeInfo);
            if (doc != null && predicate(doc))
                toDelete.Add(entity);
        }
        var count = await this.DeleteDocumentsAsync(table, partitionKey, typeName, toDelete, typeInfo, ct).ConfigureAwait(false);
        foreach (var document in toDelete)
            await this.DeleteBlobsAsync<T>(AzureTableKey.Decode(document.RowKey), typeName, ct).ConfigureAwait(false);
        return count;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Value serialization uses reflection when type is unknown.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Value serialization uses reflection when type is unknown.")]
    internal async Task<int> UpdatePropertyWhereAsync<T>(Func<T, bool> predicate, string jsonPath, object? value, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var partitionKey = this.ResolvePartitionKey<T>();
        var table = await this.GetTableAsync(ct).ConfigureAwait(false);
        var filter = TableClient.CreateQueryFilter($"PartitionKey eq {partitionKey}");
        var matched = new List<TableEntity>();
        await foreach (var entity in table.QueryAsync<TableEntity>(filter, cancellationToken: ct).ConfigureAwait(false))
        {
            var doc = IsReservation(entity) ? null : this.Materialize(entity, typeInfo);
            if (doc != null && predicate(doc))
                matched.Add(entity);
        }

        // Each replace is guarded by the ETag of the row as scanned; if it changed meanwhile it is re-read and the
        // predicate re-checked, so a concurrent write is neither overwritten nor updated after it stopped matching.
        var updated = 0;
        foreach (var entity in matched)
        {
            if (await this.MutateStoredAsync(table, typeName, partitionKey, AzureTableKey.Decode(entity.RowKey), entity, predicate,
                    node => Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(node, jsonPath, value, this.jsonOptions),
                    typeInfo, ct).ConfigureAwait(false))
                updated++;
        }
        return updated;
    }

    internal AzureTableDocumentStoreOptions Options => this.options;
    internal JsonSerializerOptions JsonOptions => this.jsonOptions;
    internal InterceptorPipeline InterceptorPipeline => this.options.Interceptors;
    /// <summary>Everything the shared query base needs from this store, built once per root query.</summary>
    internal DocumentQueryContext<T> BuildQueryContext<T>(JsonTypeInfo<T>? typeInfo) where T : class
        => new()
        {
            Store = this,
            TypeName = this.ResolveTypeName<T>(),
            Tracker = this.Tracker,
            Interceptors = this.options.Interceptors,
            JsonOptions = this.jsonOptions,
            TypeInfo = typeInfo,
            Filters = QueryContextFilters.Resolve<T>(this.options.ResolveQueryFilters(typeof(T))),
            GetId = this.idCache.GetOrCreate(typeInfo).GetIdAsString
        };

    internal string ResolveTypeNameFor<T>() => this.ResolveTypeName<T>();
    internal string ResolvePartitionKeyFor<T>() => this.ResolvePartitionKey<T>();

    // ── Private helpers ─────────────────────────────────────────────────

    async Task<TableEntity?> GetEntityAsync(TableClient table, string partitionKey, string rowKey, CancellationToken ct)
    {
        var response = await table.GetEntityIfExistsAsync<TableEntity>(partitionKey, rowKey, cancellationToken: ct).ConfigureAwait(false);
        return response.HasValue && !IsReservation(response.Value!) ? response.Value : null;
    }

    static int ReadStoredVersion(TableEntity existing, VersionMapping mapping)
    {
        var node = JsonNode.Parse((string)existing["Data"])!.AsObject();
        return node[mapping.JsonPath]?.GetValue<int>() ?? 0;
    }

    bool PassesGlobalFilters<T>(T document) where T : class
    {
        var filters = this.options.ResolveQueryFilters(typeof(T));
        if (filters.Count == 0)
            return true;
        foreach (var f in filters)
        {
            var compiled = ExpressionInterpreter.Interpret((Expression<Func<T, bool>>)f.Predicate);
            if (!compiled(document))
                return false;
        }
        return true;
    }

    bool PassesFiltersForStored<T>(TableEntity existing, JsonTypeInfo<T>? typeInfo) where T : class
    {
        if (this.options.ResolveQueryFilters(typeof(T)).Count == 0)
            return true;
        var doc = this.Materialize(existing, typeInfo);
        return doc != null && this.PassesGlobalFilters(doc);
    }

    static string StripNullProperties(string json) => JsonMergePatch.StripNullsRecursive(json);

    static string MergeJson(string originalJson, string patchJson)
    {
        var original = JsonNode.Parse(originalJson)?.AsObject();
        var patch = JsonNode.Parse(patchJson)?.AsObject();
        if (original == null || patch == null)
            return patchJson;

        foreach (var prop in patch)
        {
            if (prop.Value is JsonObject patchObj && original[prop.Key] is JsonObject origObj)
                original[prop.Key] = JsonNode.Parse(MergeJson(origObj.ToJsonString(), patchObj.ToJsonString()));
            else
                original[prop.Key] = prop.Value?.DeepClone();
        }
        return original.ToJsonString();
    }


    static void RemoveNestedProperty(JsonObject node, string path)
    {
        var parts = path.Split('.');
        var current = node;
        for (var i = 0; i < parts.Length - 1; i++)
        {
            if (current[parts[i]] is not JsonObject child)
                return;
            current = child;
        }
        current.Remove(parts[^1]);
    }

    // ── Compensating transaction wrapper ────────────────────────────────

    sealed class AzureTableTransactionalStore(AzureTableDocumentStore inner) : CompensatingStore
    {
        protected override IDocumentStore Inner => inner;

        public override async Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default)
        {
            await inner.Insert(document, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            var accessor = inner.idCache.GetOrCreate(inner.FindTypeInfo(jsonTypeInfo));
            this.TrackInsert(inner.ResolvePartitionKey<T>(), accessor.GetIdAsString(document));
        }

        protected override async Task DeleteTrackedAsync(string partitionKey, string id, CancellationToken ct)
        {
            var table = await inner.GetTableAsync(ct).ConfigureAwait(false);
            await inner.DeleteOwnedAsync(table, partitionKey, AzureTableKey.Encode(id), ct).ConfigureAwait(false);
        }
    }
}
